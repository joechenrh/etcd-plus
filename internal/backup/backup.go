package backup

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/raft/v3/raftpb"
)

type Store interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
}

type localStore string

func LocalStore(dir string) Store { return localStore(dir) }

func (s localStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !fs.ValidPath(key) {
		return nil, fs.ErrInvalid
	}
	return os.ReadFile(filepath.Join(string(s), key))
}

func (s localStore) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !fs.ValidPath(key) {
		return fs.ErrInvalid
	}
	dest := filepath.Join(string(s), key)
	dir := filepath.Dir(dest)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".backup-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), dest)
}

type Manifest struct {
	Version   int          `json:"version"`
	Shards    uint32       `json:"shards"`
	CreatedAt time.Time    `json:"created_at"`
	Items     []ShardEntry `json:"items"`
}

type ShardEntry struct {
	Shard    uint32 `json:"shard"`
	Revision int64  `json:"revision"`
	Size     int    `json:"size"`
	SHA256   string `json:"sha256"`
	Object   string `json:"object"`
}

func fetch(ctx context.Context, addr string) ([]byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("GET %s: %s", addr, resp.Status)
	}
	data, err := io.ReadAll(resp.Body)
	return data, resp.Header, err
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

// Backup publishes independent linearizable shard reads. Quiesce writes for a single cluster-wide cut.
func Backup(ctx context.Context, adminAddr string, store Store, prefix string) (*Manifest, error) {
	addr := strings.TrimRight(adminAddr, "/")
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	data, _, err := fetch(ctx, addr+"/admin/info")
	if err != nil {
		return nil, err
	}
	var info struct {
		Shards uint32 `json:"shards"`
	}
	if err = json.Unmarshal(data, &info); err != nil {
		return nil, err
	}
	if info.Shards == 0 {
		return nil, fmt.Errorf("empty shard set")
	}
	m := &Manifest{Version: 1, Shards: info.Shards, CreatedAt: time.Now().UTC()}
	// Separate generations keep the previous manifest readable until the new one commits.
	generation := m.CreatedAt.Format("20060102T150405.000000000Z")
	for i := range m.Shards {
		data, h, err := fetch(ctx, fmt.Sprintf("%s/admin/snapshot?shard=%d", addr, i))
		if err != nil {
			return nil, err
		}
		rev, err := strconv.ParseInt(h.Get("X-Meta-Revision"), 10, 64)
		if err != nil || rev < 1 || len(data) == 0 {
			return nil, fmt.Errorf("invalid snapshot for shard %d", i)
		}
		key := path.Join(prefix, generation, fmt.Sprintf("shard-%d.snap", i))
		if err := store.Put(ctx, key, data); err != nil {
			return nil, fmt.Errorf("put %s: %w", key, err)
		}
		m.Items = append(m.Items, ShardEntry{Shard: i, Revision: rev, Size: len(data), SHA256: digest(data), Object: key})
	}
	data, err = json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if err = store.Put(ctx, path.Join(prefix, "manifest.json"), data); err != nil {
		return nil, err
	}
	return m, nil
}

func Restore(ctx context.Context, store Store, prefix string, dataDirs []string, voters []uint64) (*Manifest, error) {
	if len(dataDirs) == 0 || len(voters) == 0 {
		return nil, fmt.Errorf("data directories and voters required")
	}
	seen := make(map[uint64]bool)
	for _, id := range voters {
		if id == 0 || seen[id] {
			return nil, fmt.Errorf("invalid voter %d", id)
		}
		seen[id] = true
	}
	data, err := store.Get(ctx, path.Join(prefix, "manifest.json"))
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err = json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Version != 1 || m.Shards == 0 || len(m.Items) != int(m.Shards) {
		return nil, fmt.Errorf("invalid manifest version or shard count")
	}
	var stages []string
	for _, dir := range dataDirs {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		if len(files) != 0 {
			return nil, fmt.Errorf("non-empty data directory %s", dir)
		}
		stage, err := os.MkdirTemp(dir, ".restore-*")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(stage)
		stages = append(stages, stage)
	}
	meta := raftpb.SnapshotMetadata{Index: 1, Term: 1, ConfState: raftpb.ConfState{Voters: voters}}
	for i, item := range m.Items {
		if item.Shard != uint32(i) || item.Revision < 1 || item.Size <= 0 || !fs.ValidPath(item.Object) ||
			path.Base(item.Object) != fmt.Sprintf("shard-%d.snap", i) {
			return nil, fmt.Errorf("invalid manifest entry for shard %d", i)
		}
		raw, err := store.Get(ctx, item.Object)
		if err != nil {
			return nil, fmt.Errorf("get shard %d: %w", i, err)
		}
		if len(raw) != item.Size || digest(raw) != item.SHA256 {
			return nil, fmt.Errorf("size or SHA-256 mismatch for shard %d", i)
		}
		snap := raftpb.Snapshot{Metadata: meta, Data: raw}
		buf, err := snap.Marshal()
		if err != nil {
			return nil, err
		}
		for _, stage := range stages {
			if err := LocalStore(stage).Put(ctx, fmt.Sprintf("%d.snap", i), buf); err != nil {
				return nil, err
			}
		}
	}
	for i, stage := range stages {
		if err := os.Rename(stage, filepath.Join(dataDirs[i], "snap")); err != nil {
			return nil, err
		}
	}
	return &m, nil
}

package backup

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/raft/v3/raftpb"
)

func TestRestore(t *testing.T) {
	ctx := context.Background()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/info":
			fmt.Fprint(w, `{"shards":2}`)
		case "/admin/snapshot":
			w.Header().Set("X-Meta-Revision", "9")
			fmt.Fprint(w, "data"+r.URL.Query().Get("shard"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	root := t.TempDir()
	store := LocalStore(root)
	m, err := Backup(ctx, server.URL, store, "run")
	if err != nil {
		t.Fatal(err)
	}
	dirs := []string{t.TempDir(), t.TempDir()}
	voters := []uint64{2, 3}
	restore := func() error { _, err := Restore(ctx, store, "run", dirs, voters); return err }
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	for _, dir := range dirs {
		for i := range 2 {
			name := fmt.Sprintf("%d.snap", i)
			buf, err := os.ReadFile(filepath.Join(dir, "snap", name))
			if err != nil {
				t.Fatal(err)
			}
			var snap raftpb.Snapshot
			if err = snap.Unmarshal(buf); err != nil {
				t.Fatal(err)
			}
			meta := snap.Metadata
			if meta.Index != 1 || meta.Term != 1 || !slices.Equal(meta.ConfState.Voters, voters) || string(snap.Data) != fmt.Sprintf("data%d", i) {
				t.Fatalf("bad snapshot: %v", snap)
			}
		}
	}
	dirs[0] = t.TempDir()
	if err := restore(); err == nil || !strings.Contains(err.Error(), "non-empty") {
		t.Fatalf("overwrite: %v", err)
	}
	dirs[1] = t.TempDir()
	key := m.Items[1].Object
	if err := store.Put(ctx, key, []byte("wrong")); err != nil {
		t.Fatal(err)
	}
	if err := restore(); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("corruption: %v", err)
	}
	if err := os.Remove(filepath.Join(root, key)); err != nil {
		t.Fatal(err)
	}
	if err := restore(); err == nil {
		t.Fatal("accepted missing shard")
	}
	for _, dir := range dirs {
		if files, err := os.ReadDir(dir); err != nil || len(files) > 0 {
			t.Fatalf("partial restore: %v %v", files, err)
		}
	}
}

func TestSigV4(t *testing.T) {
	s := s3Store{region: "us-east-1", access: "access", secret: "secret"}
	req := httptest.NewRequest("PUT", "https://example.org/bucket/key%20x", nil)
	s.sign(req, []byte("body"), time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC))
	const want = "AWS4-HMAC-SHA256 Credential=access/20250102/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;x-amz-content-sha256;x-amz-date, " +
		"Signature=fc8a2a93f9d1b28c241a9bf13a83e34cf2513c19b9a393c69b41976292fdd86a"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatal(got)
	}
	if req.Header.Get("X-Amz-Date") != "20250102T030405Z" || req.Header.Get("X-Amz-Content-Sha256") != digest([]byte("body")) {
		t.Fatal(req.Header)
	}
}

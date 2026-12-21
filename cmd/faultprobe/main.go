// Command faultprobe exercises one destructive scenario in a fresh working directory.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	v3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const root = "/keyspaces/tidb/"
const peers = "1=127.0.0.1:24801,2=127.0.0.1:24802,3=127.0.0.1:24803"
const clients = "1=127.0.0.1:24791,2=127.0.0.1:24792,3=127.0.0.1:24793"

type cluster struct {
	nodes  [3]*exec.Cmd
	client [3]*v3.Client
	result map[string]any
}

func addr(i int) string { return fmt.Sprintf("127.0.0.1:2479%d", i+1) }

func (c *cluster) start(i int) error {
	id := strconv.Itoa(i + 1)
	cpus := fmt.Sprintf("%d-%d", 2*i, 2*i+1)
	cmd := exec.Command("taskset", "-c", cpus, filepath.Join(filepath.Dir(os.Args[0]), "etcd-plus"), "-id", id,
		"-peers", peers, "-client-peers", clients, "-listen-client", addr(i), "-listen-peer", "127.0.0.1:2480"+id,
		"-data-dir", "node"+id, "-shards", "16", "-max-inflight-per-ks", "64")
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
	if err := cmd.Start(); err != nil {
		return err
	}
	c.nodes[i] = cmd
	return nil
}

func (c *cluster) stop(ids ...int) error {
	var failure error
	for _, i := range ids {
		if cmd := c.nodes[i]; cmd != nil {
			if err := cmd.Process.Kill(); err != nil {
				failure = err
			}
		}
	}
	for _, i := range ids {
		if cmd := c.nodes[i]; cmd != nil {
			cmd.Wait()
			if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				failure = fmt.Errorf("node %d exited early", i+1)
			}
			c.nodes[i] = nil
		}
	}
	return failure
}

func (c *cluster) boot(ctx context.Context) error {
	for i := range c.nodes {
		if err := c.start(i); err != nil {
			return err
		}
	}
	for i := range c.client {
		cl, err := v3.New(v3.Config{Endpoints: []string{addr(i)}, Logger: zap.NewNop(), DialTimeout: 3 * time.Second})
		if err != nil {
			return err
		}
		c.client[i] = cl
	}
	time.Sleep(2 * time.Second)
	for i, cl := range c.client {
		if c.nodes[i].Process.Signal(syscall.Signal(0)) != nil {
			return fmt.Errorf("node %d failed", i+1)
		}
		if _, err := cl.Get(ctx, root); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) closeClients() {
	for _, cl := range c.client {
		if cl != nil {
			cl.Close()
		}
	}
	c.client = [3]*v3.Client{}
}

type record struct {
	key   string
	rev   int64
	lease v3.LeaseID
}

func key(i int) string      { return fmt.Sprintf("%s%d/test", root, i) }
func shard(k string) uint32 { return shardForKey([]byte(k), 16) }

func seed(ctx context.Context, cl *v3.Client, n int, leased bool) ([]record, error) {
	var rows []record
	groups := map[uint32]bool{}
	for i := range n {
		k := key(i)
		groups[shard(k)] = true
		var id v3.LeaseID
		if leased && i%3 == 0 {
			l, err := cl.Grant(ctx, 120)
			if err != nil {
				return nil, err
			}
			id = l.ID
		}
		r, err := cl.Put(ctx, k, k, v3.WithLease(id))
		if err != nil {
			return nil, err
		}
		rows = append(rows, record{k, r.Header.Revision, id})
	}
	if len(groups) != 16 {
		return nil, fmt.Errorf("only %d shards", len(groups))
	}
	return rows, nil
}

func (c *cluster) verify(ctx context.Context, rows []record) error {
	for i, cl := range c.client {
		for _, row := range rows {
			// Serializable reads force each replica to answer from its own state.
			r, err := cl.Get(ctx, row.key, v3.WithSerializable())
			if err != nil {
				return err
			}
			if len(r.Kvs) != 1 {
				return fmt.Errorf("node %d missing %s", i+1, row.key)
			}
			kv := r.Kvs[0]
			if string(kv.Value) != row.key || kv.ModRevision != row.rev || kv.CreateRevision != row.rev || kv.Lease != int64(row.lease) {
				return fmt.Errorf("node %d mismatch for %+v: %v", i+1, row, kv)
			}
		}
	}
	c.result["verified_per_node"] = len(rows)
	return nil
}

func (c *cluster) crash(ctx context.Context) error {
	rows, err := seed(ctx, c.client[0], 500, true)
	if err != nil {
		return err
	}
	c.result["leased"] = (len(rows) + 2) / 3
	if err = c.stop(0, 1, 2); err != nil {
		return err
	}
	c.closeClients()
	if err = c.boot(ctx); err != nil {
		return err
	}
	return c.verify(ctx, rows)
}

func watch(ctx context.Context, cl *v3.Client, prefix string) (v3.WatchChan, error) {
	ch := cl.Watch(ctx, prefix, v3.WithPrefix(), v3.WithCreatedNotify())
	if r := <-ch; !r.Created {
		return nil, fmt.Errorf("watch not created: %v", r.Err())
	}
	return ch, nil
}

// Retrying a create-only CAS is safe even if the old leader committed
// before the connection broke. The local watch still owes exactly one event.
func cycle(ctx context.Context, cl *v3.Client, ch v3.WatchChan, k string, retries *int) (record, error) {
	for {
		r, err := cl.Txn(ctx).If(v3.Compare(v3.Version(k), "=", 0)).Then(v3.OpPut(k, k)).Commit()
		if err == nil {
			var g *v3.GetResponse
			g, err = cl.Get(ctx, k)
			if err == nil {
				if len(g.Kvs) != 1 || string(g.Kvs[0].Value) != k {
					return record{}, fmt.Errorf("read mismatch %s", k)
				}
				rev := g.Kvs[0].ModRevision
				if r.Succeeded && r.Header.Revision != rev {
					return record{}, fmt.Errorf("revision mismatch %s", k)
				}
				w := <-ch
				if len(w.Events) != 1 || string(w.Events[0].Kv.Key) != k || w.Events[0].Kv.ModRevision != rev {
					return record{}, fmt.Errorf("watch mismatch %s: %v", k, w.Err())
				}
				return record{k, rev, 0}, nil
			}
		}
		if ctx.Err() != nil {
			return record{}, err
		}
		*retries++
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *cluster) rolling(ctx context.Context) error {
	rows, err := seed(ctx, c.client[0], 128, false)
	if err != nil {
		return err
	}
	var counts []int64
	var retries int
	for i := range c.nodes {
		// Keep the stream on a survivor while the target loses and regains its leaders.
		cl := c.client[(i+1)%3]
		prefix := key(1000+i) + "/"
		phase, cancel := context.WithCancel(ctx)
		ch, err := watch(phase, cl, prefix)
		if err != nil {
			cancel()
			return err
		}
		var progress atomic.Int64
		done := make(chan error, 1)
		stop := make(chan struct{})
		go func() {
			for j := 0; ; j++ {
				k := prefix + strconv.Itoa(j)
				row, err := cycle(phase, cl, ch, k, &retries)
				if err != nil {
					done <- err
					return
				}
				rows = append(rows, row)
				progress.Add(1)
				select {
				case <-stop:
					done <- nil
					return
				case <-time.After(15 * time.Millisecond):
				}
			}
		}()
		time.Sleep(150 * time.Millisecond)
		before := progress.Load()
		err = c.stop(i)
		time.Sleep(3 * time.Second)
		down := progress.Load() - before
		if err == nil {
			err = c.start(i)
		}
		time.Sleep(3 * time.Second)
		close(stop)
		clientErr := <-done
		cancel()
		if err != nil {
			return err
		}
		if clientErr != nil {
			return clientErr
		}
		if before == 0 || down == 0 || progress.Load() <= before+down {
			return fmt.Errorf("no progress during restart of %d", i+1)
		}
		counts = append(counts, down)
	}
	c.result["retries"] = retries
	c.result["cycles_while_down"] = counts
	time.Sleep(300 * time.Millisecond)
	return c.verify(ctx, rows)
}

func (c *cluster) isolation(ctx context.Context) error {
	a, b := key(1), key(2)
	for i := 3; shard(a) != shard(b); i++ {
		b = key(i)
	}
	c.result["shard"] = shard(a)
	c.result["tenants"] = []string{a, b}
	var wg sync.WaitGroup
	var rejected, accepted, other atomic.Int64
	flood, cancel := context.WithCancel(ctx)
	defer func() { cancel(); wg.Wait() }()
	for range 128 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for flood.Err() == nil {
				_, err := c.client[0].Put(flood, a, "hot")
				switch {
				case err == nil:
					accepted.Add(1)
				case status.Code(err) == codes.ResourceExhausted:
					rejected.Add(1)
				case flood.Err() == nil:
					other.Add(1)
				}
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	var samples []time.Duration
	cl := c.client[1]
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		start := time.Now()
		v := strconv.Itoa(len(samples))
		r, err := cl.Txn(ctx).If(v3.Compare(v3.Version(b), "=", len(samples))).Then(v3.OpPut(b, v)).Commit()
		if err != nil || !r.Succeeded {
			return fmt.Errorf("tenant B CAS: %v", err)
		}
		g, err := cl.Get(ctx, b)
		if err != nil || len(g.Kvs) != 1 || string(g.Kvs[0].Value) != v {
			return fmt.Errorf("tenant B get: %v", err)
		}
		samples = append(samples, time.Since(start))
	}
	cancel()
	wg.Wait()
	slices.Sort(samples)
	p99 := samples[(len(samples)*99-1)/100]
	c.result["b_p50_ms"] = float64(samples[(len(samples)-1)/2]) / 1e6
	c.result["b_p95_ms"] = float64(samples[(len(samples)*95-1)/100]) / 1e6
	c.result["b_p99_ms"] = float64(p99) / 1e6
	c.result["b_errors"] = 0
	c.result["b_cycles"] = len(samples)
	c.result["a_rejected"] = rejected.Load()
	c.result["a_accepted"] = accepted.Load()
	c.result["a_other_errors"] = other.Load()
	if rejected.Load() == 0 || accepted.Load() == 0 || other.Load() != 0 || p99 > 100*time.Millisecond {
		return fmt.Errorf("quota or latency gate failed")
	}
	return nil
}

func (c *cluster) expiry(ctx context.Context) error {
	cl := c.client[0]
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	errs := make(chan error, 500)
	pending := map[string]bool{}
	groups := map[uint32]bool{}
	for i := range 500 {
		k := key(i)
		pending[k] = true
		groups[shard(k)] = true
		go func() {
			l, err := cl.Grant(ctx, 2)
			if err == nil {
				_, err = cl.Put(ctx, k, k, v3.WithLease(l.ID))
			}
			errs <- err
		}()
	}
	for range 500 {
		if err := <-errs; err != nil {
			return err
		}
	}
	c.result["attached_ms"] = time.Since(start).Milliseconds()
	ch, err := watch(ctx, cl, root)
	if err != nil {
		return err
	}
	batches := map[[2]int64]bool{}
	for len(pending) > 0 {
		r, ok := <-ch
		if !ok || r.Err() != nil {
			return fmt.Errorf("%d missing deletes: %v, %v", len(pending), r.Err(), ctx.Err())
		}
		for _, ev := range r.Events {
			if ev.Type != v3.EventTypeDelete {
				continue
			}
			k := string(ev.Kv.Key)
			if !pending[k] {
				return fmt.Errorf("unexpected delete %q", k)
			}
			delete(pending, k)
			batches[[2]int64{int64(shard(k)), ev.Kv.ModRevision}] = true
		}
	}
	c.result["deletes"] = 500
	c.result["last_delete_ms"] = time.Since(start).Milliseconds()
	c.result["shard_revision_batches"] = len(batches)
	if len(groups) != 16 || len(batches) >= 500 {
		return fmt.Errorf("missing shard coverage or batching")
	}
	for i := range 500 {
		g, err := cl.Get(ctx, key(i))
		if err != nil || len(g.Kvs) != 0 {
			return fmt.Errorf("check deletion %d: %v", i, err)
		}
	}
	return nil
}

func main() {
	name := os.Args[1]
	c := cluster{result: map[string]any{"scenario": name}}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	start := time.Now()
	err := c.boot(ctx)
	if err == nil {
		run := map[string]func(context.Context) error{"rolling": c.rolling, "crash": c.crash, "expiry": c.expiry, "isolation": c.isolation}
		err = run[name](ctx)
	}
	c.closeClients()
	if stopErr := c.stop(0, 1, 2); err == nil {
		err = stopErr
	}
	c.result["elapsed_ms"] = time.Since(start).Milliseconds()
	c.result["pass"] = err == nil
	if err != nil {
		c.result["error"] = err.Error()
	}
	if err := json.NewEncoder(os.Stdout).Encode(c.result); err != nil {
		panic(err)
	}
}

func shardForKey(key []byte, numShards int) uint32 {
	rest, ok := bytes.CutPrefix(key, []byte("/keyspaces/tidb/"))
	ks, _, _ := bytes.Cut(rest, []byte("/"))
	if !ok || len(ks) == 0 {
		return 0
	}
	h := fnv.New32a()
	h.Write(ks)
	return h.Sum32() % uint32(numShards)
}

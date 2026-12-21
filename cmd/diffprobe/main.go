// diffprobe compares real clientv3 responses from a local candidate and an
// isolated embedded etcd of the same pinned protocol version.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	client "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc/status"
)

// Historical watches must stay in one keyspace. Keyspace 5 maps to the compaction shard (0) with 16 shards.
const diffPrefix = "/keyspaces/tidb/5/diff/"

func address() (url.URL, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return url.URL{}, err
	}
	a := l.Addr().String()
	_ = l.Close()
	u, err := url.Parse("http://" + a)
	return *u, err
}
func normalize(value any, base int64) any {
	switch v := value.(type) {
	case map[string]any:
		for k, x := range v {
			if k == "cluster_id" || k == "member_id" || k == "raft_term" {
				delete(v, k)
				continue
			}
			if k == "revision" || k == "create_revision" || k == "mod_revision" || k == "compact_revision" {
				var n int64
				switch raw := x.(type) {
				case float64:
					n = int64(raw)
				case string:
					n, _ = strconv.ParseInt(raw, 10, 64)
				}
				if n > 0 {
					v[k] = float64(n - base)
				} else {
					v[k] = float64(0)
				}
			} else {
				v[k] = normalize(x, base)
				if k == "header" {
					if h, ok := v[k].(map[string]any); ok {
						if _, present := h["revision"]; !present {
							h["revision"] = float64(0)
						}
					}
				}
			}
		}
	case []any:
		for i, x := range v {
			v[i] = normalize(x, base)
		}
	}
	return value
}
func canonical(v any, err error, base int64) any {
	if err != nil {
		return map[string]any{"error": status.Code(err).String(), "message": status.Convert(err).Message()}
	}
	data, _ := json.Marshal(v)
	var raw any
	_ = json.Unmarshal(data, &raw)
	return normalize(raw, base)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	endpoint := flag.String("endpoint", "127.0.0.1:23841", "fresh candidate service")
	flag.Parse()
	cfg := embed.NewConfig()
	dir, err := os.MkdirTemp("", "etcd-plus-etcd-diff-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	cfg.Dir = dir
	cfg.Logger = "zap"
	cfg.LogLevel = "error"
	cu, err := address()
	if err != nil {
		return err
	}
	pu, err := address()
	if err != nil {
		return err
	}
	cfg.ListenClientUrls = []url.URL{cu}
	cfg.AdvertiseClientUrls = []url.URL{cu}
	cfg.ListenPeerUrls = []url.URL{pu}
	cfg.AdvertisePeerUrls = []url.URL{pu}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		return err
	}
	defer etcd.Close()
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(15 * time.Second):
		return fmt.Errorf("reference etcd startup timed out")
	}
	candidate, err := client.New(client.Config{Endpoints: strings.Split(*endpoint, ","), DialTimeout: 3 * time.Second})
	if err != nil {
		return err
	}
	defer candidate.Close()
	reference, err := client.New(client.Config{Endpoints: []string{cu.String()}, DialTimeout: 3 * time.Second})
	if err != nil {
		return err
	}
	defer reference.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	a, err := candidate.Get(ctx, diffPrefix, client.WithPrefix())
	if err != nil {
		return err
	}
	if len(a.Kvs) > 0 {
		return fmt.Errorf("candidate diff/ namespace must be empty")
	}
	b, err := reference.Get(ctx, diffPrefix, client.WithPrefix())
	if err != nil {
		return err
	}
	bases := []int64{a.Header.Revision, b.Header.Revision}
	clients := []*client.Client{candidate, reference}
	type step struct {
		name string
		op   func(*client.Client) (any, error)
	}
	steps := []step{}
	add := func(name string, op func(*client.Client) (any, error)) { steps = append(steps, step{name, op}) }
	add("absent_get", func(c *client.Client) (any, error) { return c.Get(ctx, diffPrefix+"absent") })
	for _, cmp := range []string{"=", "!=", ">", "<"} {
		cmp := cmp
		add("missing_value_"+cmp, func(c *client.Client) (any, error) {
			return c.Txn(ctx).If(client.Compare(client.Value(diffPrefix+"absent"), cmp, "")).Then(client.OpGet(diffPrefix + "then")).Else(client.OpGet(diffPrefix + "else")).Commit()
		})
	}
	add("put_a", func(c *client.Client) (any, error) { return c.Put(ctx, diffPrefix+"a", "one") })
	add("put_b", func(c *client.Client) (any, error) { return c.Put(ctx, diffPrefix+"b", "two") })
	add("put_prev", func(c *client.Client) (any, error) { return c.Put(ctx, diffPrefix+"a", "updated", client.WithPrevKV()) })
	for _, target := range []client.SortTarget{client.SortByKey, client.SortByCreateRevision, client.SortByModRevision, client.SortByVersion, client.SortByValue} {
		target := target
		add(fmt.Sprintf("sort_%d", target), func(c *client.Client) (any, error) {
			return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithSort(target, client.SortAscend), client.WithLimit(1))
		})
	}
	add("key_descending_page", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithSort(client.SortByKey, client.SortDescend), client.WithLimit(1))
	})
	add("keys_only", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithKeysOnly())
	})
	add("count_only", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithCountOnly(), client.WithLimit(1))
	})
	add("txn_read_own_write", func(c *client.Client) (any, error) {
		return c.Txn(ctx).Then(client.OpPut(diffPrefix+"c", "three"), client.OpGet(diffPrefix+"c"), client.OpGet(diffPrefix, client.WithPrefix())).Commit()
	})
	add("conditional_else", func(c *client.Client) (any, error) {
		return c.Txn(ctx).If(client.Compare(client.Version(diffPrefix+"a"), "=", 999)).Then(client.OpDelete(diffPrefix + "a")).Else(client.OpGet(diffPrefix + "b")).Commit()
	})
	add("delete_prev", func(c *client.Client) (any, error) { return c.Delete(ctx, diffPrefix+"b", client.WithPrevKV()) })
	add("delete_absent", func(c *client.Client) (any, error) { return c.Delete(ctx, diffPrefix+"absent") })
	add("recreate", func(c *client.Client) (any, error) { return c.Put(ctx, diffPrefix+"b", "again") })
	add("delete_prefix", func(c *client.Client) (any, error) {
		return c.Delete(ctx, diffPrefix, client.WithPrefix(), client.WithPrevKV())
	})
	add("empty_prefix", func(c *client.Client) (any, error) { return c.Get(ctx, diffPrefix, client.WithPrefix()) })
	baseOf := func(c *client.Client) int64 {
		if c == candidate {
			return bases[0]
		}
		return bases[1]
	}
	add("historical_range", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+3))
	})
	add("historical_point", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix+"a", client.WithRev(baseOf(c)+2))
	})
	add("historical_absent", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix+"absent", client.WithRev(baseOf(c)+3))
	})
	add("historical_deleted", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix+"b", client.WithRev(baseOf(c)+5))
	})
	add("historical_recreated", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix+"b", client.WithRev(baseOf(c)+6))
	})
	add("historical_filtered_page", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+4),
			client.WithMinModRev(baseOf(c)+3), client.WithSort(client.SortByValue, client.SortDescend),
			client.WithLimit(1), client.WithKeysOnly())
	})
	add("historical_txn", func(c *client.Client) (any, error) {
		return c.Txn(ctx).Then(client.OpGet(diffPrefix+"a", client.WithRev(baseOf(c)+1)),
			client.OpGet(diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+5), client.WithCountOnly())).Commit()
	})
	add("historical_future", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+100))
	})
	add("watch_replay", func(c *client.Client) (any, error) {
		watchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		watch := c.Watch(watchCtx, diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+1), client.WithPrevKV())
		events := []any{}
		for len(events) < 9 {
			select {
			case response, ok := <-watch:
				if !ok {
					return nil, fmt.Errorf("watch closed after %d events", len(events))
				}
				if response.Err() != nil {
					return nil, response.Err()
				}
				for _, e := range response.Events {
					events = append(events, e)
				}
			case <-watchCtx.Done():
				return nil, watchCtx.Err()
			}
		}
		return map[string]any{"events": events}, nil
	})
	add("logical_compact", func(c *client.Client) (any, error) { return c.Compact(ctx, baseOf(c)+6) })
	add("compacted_range", func(c *client.Client) (any, error) { return c.Get(ctx, diffPrefix+"a", client.WithRev(baseOf(c)+3)) })
	add("compacted_watch", func(c *client.Client) (any, error) {
		watchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		response, ok := <-c.Watch(watchCtx, diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+3))
		if !ok {
			return nil, fmt.Errorf("watch closed")
		}
		return nil, response.Err()
	})
	add("at_compact_boundary", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix, client.WithPrefix(), client.WithRev(baseOf(c)+6))
	})
	for i := 0; i < 64; i++ {
		i := i
		key := fmt.Sprintf(diffPrefix+"random/%d", (i*17)%13)
		switch i % 4 {
		case 0:
			add(fmt.Sprintf("seeded_put_%d", i), func(c *client.Client) (any, error) { return c.Put(ctx, key, fmt.Sprint(i), client.WithPrevKV()) })
		case 1:
			add(fmt.Sprintf("seeded_get_%d", i), func(c *client.Client) (any, error) {
				return c.Get(ctx, diffPrefix+"random/", client.WithPrefix(), client.WithLimit(3), client.WithSort(client.SortByValue, client.SortDescend))
			})
		case 2:
			add(fmt.Sprintf("seeded_delete_%d", i), func(c *client.Client) (any, error) { return c.Delete(ctx, key, client.WithPrevKV()) })
		case 3:
			add(fmt.Sprintf("seeded_conditional_%d", i), func(c *client.Client) (any, error) {
				return c.Txn(ctx).If(client.Compare(client.Version(key), "=", 0)).Then(client.OpPut(key, "created")).Else(client.OpGet(key)).Commit()
			})
		}
	}
	add("filtered_point", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix+"random/0", client.WithMinModRev(baseOf(c)+1000))
	})
	add("filtered_count", func(c *client.Client) (any, error) {
		return c.Get(ctx, diffPrefix+"random/", client.WithPrefix(), client.WithMinCreateRev(baseOf(c)+1000), client.WithCountOnly())
	})
	add("filtered_txn", func(c *client.Client) (any, error) {
		return c.Txn(ctx).Then(client.OpGet(diffPrefix+"random/", client.WithPrefix(), client.WithMaxModRev(baseOf(c)+1))).Commit()
	})
	add("ignore_value_missing", func(c *client.Client) (any, error) {
		return c.Put(ctx, diffPrefix+"missing", "", client.WithIgnoreValue())
	})
	add("binary_keys", func(c *client.Client) (any, error) {
		return c.Txn(ctx).Then(client.OpPut(diffPrefix+"k", "one"), client.OpPut(diffPrefix+"k\x00", "two"),
			client.OpPut(diffPrefix+"k\xff", "three")).Commit()
	})
	add("ignore_lease", func(c *client.Client) (any, error) {
		return c.Put(ctx, diffPrefix+"k", "updated", client.WithIgnoreLease(), client.WithPrevKV())
	})
	add("ignore_value", func(c *client.Client) (any, error) {
		return c.Put(ctx, diffPrefix+"k", "", client.WithIgnoreValue(), client.WithPrevKV())
	})
	add("historical_binary_interval", func(c *client.Client) (any, error) {
		head, err := c.Get(ctx, diffPrefix+"k")
		if err != nil {
			return nil, err
		}
		return c.Get(ctx, diffPrefix+"k", client.WithRange(diffPrefix+"k\xff"), client.WithRev(head.Header.Revision-2))
	})
	add("cas_missing_create", func(c *client.Client) (any, error) {
		return c.Txn(ctx).If(client.Compare(client.Version(diffPrefix+"cas"), "=", 0)).
			Then(client.OpPut(diffPrefix+"cas", "initial", client.WithPrevKV())).Commit()
	})
	add("cas_update_prev", func(c *client.Client) (any, error) {
		return c.Txn(ctx).If(client.Compare(client.Value(diffPrefix+"cas"), "=", "initial")).
			Then(client.OpPut(diffPrefix+"cas", "updated", client.WithPrevKV()), client.OpGet(diffPrefix+"cas")).Commit()
	})
	add("cas_else_prev", func(c *client.Client) (any, error) {
		return c.Txn(ctx).If(client.Compare(client.Version(diffPrefix+"cas"), "=", 0)).
			Then(client.OpGet(diffPrefix+"cas")).
			Else(client.OpPut(diffPrefix+"cas", "fallback", client.WithPrevKV()), client.OpGet(diffPrefix+"cas")).Commit()
	})
	add("cas_other_key_prev", func(c *client.Client) (any, error) {
		return c.Txn(ctx).If(client.Compare(client.Value(diffPrefix+"cas"), "=", "fallback")).
			Then(client.OpPut(diffPrefix+"k", "changed", client.WithPrevKV())).Commit()
	})
	add("cas_ignore_value", func(c *client.Client) (any, error) {
		return c.Txn(ctx).If(client.Compare(client.Version(diffPrefix+"cas"), "=", 3)).
			Then(client.OpPut(diffPrefix+"cas", "", client.WithIgnoreValue(), client.WithPrevKV())).Commit()
	})
	failures := []map[string]any{}
	for _, s := range steps {
		values := []any{}
		for i, c := range clients {
			value, err := s.op(c)
			values = append(values, canonical(value, err, bases[i]))
		}
		if !reflect.DeepEqual(values[0], values[1]) {
			failures = append(failures, map[string]any{"step": s.name, "candidate": values[0], "etcd": values[1]})
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"reference": "etcd v3.5.10", "steps": len(steps), "differences": failures, "passed": len(failures) == 0}); err != nil {
		return err
	}
	if len(failures) > 0 {
		return fmt.Errorf("%d differential mismatches", len(failures))
	}
	return nil
}

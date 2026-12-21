package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"time"

	client "go.etcd.io/etcd/client/v3"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

type record struct {
	Key, Value  string
	Create, Mod int64
	Lease       client.LeaseID
}

func seed(ctx context.Context, c *client.Client) {
	shards := map[uint32]bool{}
	enc := json.NewEncoder(os.Stdout)
	for i := range 400 {
		r := record{Key: fmt.Sprintf("/keyspaces/tidb/%d/test", i), Value: fmt.Sprintf("value-%d", i)}
		shards[shardForKey([]byte(r.Key), 16)] = true
		if i >= 300 {
			l, err := c.Grant(ctx, 600)
			check(err)
			r.Lease = l.ID
		}
		p, err := c.Put(ctx, r.Key, r.Value, client.WithLease(r.Lease))
		check(err)
		r.Create = p.Header.Revision
		if i < 300 {
			r.Value += "-updated"
			p, err = c.Put(ctx, r.Key, r.Value)
			check(err)
		}
		r.Mod = p.Header.Revision
		check(enc.Encode(r))
	}
	if len(shards) != 16 {
		log.Fatal("incomplete shard coverage")
	}
}

func verify(ctx context.Context, c *client.Client) {
	dec := json.NewDecoder(os.Stdin)
	var r record
	leases := map[client.LeaseID]bool{}
	for range 400 {
		check(dec.Decode(&r))
		g, err := c.Get(ctx, r.Key)
		check(err)
		if len(g.Kvs) != 1 {
			log.Fatal("missing ", r.Key)
		}
		kv := g.Kvs[0]
		if string(kv.Value) != r.Value || kv.CreateRevision != r.Create || kv.ModRevision != r.Mod || kv.Lease != int64(r.Lease) {
			log.Fatalf("want %+v, got %v", r, kv)
		}
		if r.Lease != 0 {
			ttl, err := c.TimeToLive(ctx, r.Lease, client.WithAttachedKeys())
			check(err)
			if ttl.TTL <= 0 || ttl.GrantedTTL != 600 || len(ttl.Keys) != 1 || string(ttl.Keys[0]) != r.Key {
				log.Fatalf("invalid lease %v", ttl)
			}
			leases[r.Lease] = true
		}
	}
	if len(leases) != 100 {
		log.Fatal("missing leases")
	}
	watch := c.Watch(ctx, r.Key, client.WithCreatedNotify())
	if !(<-watch).Created {
		log.Fatal("watch not created")
	}
	tx, err := c.Txn(ctx).If(client.Compare(client.ModRevision(r.Key), "=", r.Mod)).Then(client.OpPut(r.Key, "cas")).Commit()
	check(err)
	if !tx.Succeeded || tx.Header.Revision <= r.Mod {
		log.Fatal("CAS failed")
	}
	w := <-watch
	if len(w.Events) != 1 || string(w.Events[0].Kv.Value) != "cas" || w.Events[0].Kv.ModRevision != tx.Header.Revision {
		log.Fatalf("watch failed: %v", w)
	}
	fmt.Println("300 keys + 100 leased keys, revisions, leases, CAS and Watch passed")
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := client.New(client.Config{Endpoints: []string{os.Args[2]}, DialTimeout: 5 * time.Second})
	check(err)
	defer c.Close()
	if os.Args[1] == "seed" {
		seed(ctx, c)
		return
	}
	verify(ctx, c)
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

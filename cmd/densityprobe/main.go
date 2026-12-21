package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const root = "/keyspaces/tidb/"

const rpcTimeout = 5 * time.Second

type keyspace struct {
	client   *clientv3.Client
	prefix   string
	lease    clientv3.LeaseID
	mu       sync.Mutex
	revision int64
}

func (k *keyspace) setup(ctx context.Context, ttl int64, demux bool, m *metrics, streams *sync.WaitGroup) error {
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	grant, err := k.client.Grant(setup, ttl)
	if err != nil {
		return err
	}
	k.lease = grant.ID
	keep, err := k.client.KeepAlive(ctx, k.lease)
	if err != nil {
		return err
	}
	streams.Add(1)
	go func() {
		defer streams.Done()
		for range keep {
		}
	}()
	lease := clientv3.WithLease(k.lease)
	if _, err = k.client.Put(setup, k.prefix+"server/info/node1", strings.Repeat("x", 256), lease); err != nil {
		return err
	}
	if _, err = k.client.Put(setup, k.prefix+"store/gcworker/saved_safe_point", "450000000000000000"); err != nil {
		return err
	}
	put, err := k.client.Put(setup, k.prefix+"ddl/ver", "0", lease)
	if err != nil {
		return err
	}
	k.revision = put.Header.Revision
	if demux {
		return nil
	}
	return startWatch(ctx, k.client, k.prefix+"ddl/", map[string]bool{k.prefix + "ddl/ver": true}, m, streams)
}

func startWatch(ctx context.Context, client *clientv3.Client, prefix string, keys map[string]bool, m *metrics, streams *sync.WaitGroup) error {
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	watchCtx, stopWatch := context.WithCancel(ctx)
	stopTimeout := context.AfterFunc(setup, stopWatch)
	defer stopTimeout()
	watch := client.Watch(watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	select {
	case <-setup.Done():
		stopWatch()
		return setup.Err()
	case first := <-watch:
		if !first.Created {
			stopWatch()
			if err := first.Err(); err != nil {
				return err
			}
			return errors.New("watch closed before creation")
		}
	}
	streams.Add(1)
	go func() {
		defer stopWatch()
		defer streams.Done()
		for response := range watch {
			received := time.Now()
			if err := response.Err(); err != nil && ctx.Err() == nil {
				m.Lock()
				m.recordError(err)
				m.Unlock()
			}
			for _, event := range response.Events {
				if event.Type != clientv3.EventTypePut || !keys[string(event.Kv.Key)] {
					continue
				}
				stamp, err := strconv.ParseInt(string(event.Kv.Value), 10, 64)
				if err != nil || stamp <= 0 {
					continue
				}
				m.Lock()
				m.watches = append(m.watches, received.Sub(time.Unix(0, stamp)))
				m.Unlock()
			}
		}
	}()
	return nil
}

func (k *keyspace) read(ctx context.Context, m *metrics) {
	for _, suffix := range []string{"server/info", "store/gcworker/saved_safe_point"} {
		var opts []clientv3.OpOption
		if suffix == "server/info" {
			opts = append(opts, clientv3.WithPrefix())
		}
		call, cancel := context.WithTimeout(ctx, rpcTimeout)
		start := time.Now()
		_, err := k.client.Get(call, k.prefix+suffix, opts...)
		m.record(&m.reads, &m.ReadErrors, start, err)
		cancel()
	}
}

func (k *keyspace) write(ctx context.Context, m *metrics) {
	k.mu.Lock()
	defer k.mu.Unlock()
	call, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	key := k.prefix + "ddl/ver"
	start := time.Now()
	value := strconv.FormatInt(start.UnixNano(), 10)
	resp, err := k.client.Txn(call).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", k.revision)).
		Then(clientv3.OpPut(key, value, clientv3.WithLease(k.lease))).
		Else(clientv3.OpGet(key)).Commit()
	if err == nil {
		if resp.Succeeded {
			k.revision = resp.Header.Revision
		} else {
			err = errors.New("revision mismatch")
			kvs := resp.Responses[0].GetResponseRange().Kvs
			if len(kvs) > 0 {
				k.revision = kvs[0].ModRevision
			}
		}
	}
	m.record(&m.writes, &m.CASErrors, start, err)
}

// Compute each offset from the start so fractional nanoseconds don't accumulate.
// Split off whole seconds to avoid overflow on long runs.
func writeOffset(i, rate int) time.Duration {
	return time.Duration(i/rate)*time.Second + time.Duration(i%rate)*time.Second/time.Duration(rate)
}

func steady(ctx context.Context, spaces []*keyspace, duration, interval time.Duration, rate int, drain bool, m *metrics) {
	start := time.Now()
	end := start.Add(duration)
	var ops sync.WaitGroup
	for i, k := range spaces {
		ops.Add(1)
		go func() {
			defer ops.Done()
			offset := interval * time.Duration(i) / time.Duration(len(spaces))
			for next := start.Add(offset); next.Before(end); next = next.Add(interval) {
				time.Sleep(time.Until(next))
				if !drain && !time.Now().Before(end) {
					return
				}
				k.read(ctx, m)
			}
		}()
	}
	if rate > 0 && len(spaces) > 0 {
		for i := 0; drain || time.Now().Before(end); i++ {
			k := spaces[i%len(spaces)]
			ops.Add(1)
			go func() {
				defer ops.Done()
				k.write(ctx, m)
			}()
			next := start.Add(writeOffset(i+1, rate))
			if !next.Before(end) {
				break
			}
			time.Sleep(time.Until(next))
		}
	}
	time.Sleep(time.Until(end))
	ops.Wait()
}

func revoke(ctx context.Context, spaces []*keyspace, m *metrics) {
	start := time.Now()
	var wg sync.WaitGroup
	for _, k := range spaces {
		wg.Add(1)
		go func() {
			defer wg.Done()
			call, cancel := context.WithTimeout(ctx, rpcTimeout)
			defer cancel()
			if _, err := k.client.Revoke(call, k.lease); err != nil {
				m.Lock()
				m.RevokeErrors++
				m.recordError(err)
				m.Unlock()
			}
		}()
	}
	wg.Wait()
	m.RevokeStormMs = time.Since(start).Seconds() * 1000
}

func main() {
	endpoints := flag.String("endpoints", "", "comma-separated etcd endpoints")
	n := flag.Int("keyspaces", 500, "keyspace count")
	conns := flag.Int("conns", 0, "shared clients (0 for one per keyspace)")
	duration := flag.Duration("duration", 15*time.Second, "steady state duration")
	ttl := flag.Int64("ttl", 30, "lease TTL in seconds")
	interval := flag.Duration("read-interval", 2*time.Second, "read interval per keyspace")
	rate := flag.Int("write-rate", 500, "total CAS operations per second")
	burst := flag.Int("burst-revoke", 0, "leases to revoke concurrently")
	servers := flag.String("server-pids", "", "comma-separated server PIDs")
	stats := flag.String("server-stats", "", "comma-separated stats addresses")
	drain := flag.Bool("drain-scheduled", false, "finish every slot scheduled within the duration even if timers wake late")
	demux := flag.Bool("demux-watch", false, "share one TiDB prefix watch per client")
	flag.Parse()
	if *endpoints == "" || *n <= 0 || *conns < 0 || *duration <= 0 || *ttl <= 0 || *interval <= 0 ||
		*rate < 0 || *rate > int(time.Second) || *burst < 0 || *burst > *n {
		log.Fatal("required endpoints missing or invalid workload parameters")
	}
	var pids []int
	if *servers != "" {
		for _, s := range strings.Split(*servers, ",") {
			pid, err := strconv.Atoi(s)
			if err != nil || pid <= 0 {
				log.Fatalf("invalid PID %q", s)
			}
			pids = append(pids, pid)
		}
	}
	var addresses []string
	if *stats != "" {
		addresses = strings.Split(*stats, ",")
	}
	m := &metrics{result: result{Keyspaces: *n, Conns: *conns, DurationS: duration.Seconds()}}
	done := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			if err := m.sample(pids, addresses); err != nil {
				log.Print(err)
			}
			select {
			case <-done:
				return
			case <-ticker.C:
			}
		}
	}()
	start := time.Now()
	count := *conns
	if count == 0 {
		count = *n
	}
	cfg := clientv3.Config{Endpoints: strings.Split(*endpoints, ","), DialTimeout: rpcTimeout}
	clients := make([]func() (*clientv3.Client, error), count)
	for i := range clients {
		clients[i] = sync.OnceValues(func() (*clientv3.Client, error) { return clientv3.New(cfg) })
	}
	ctx, cancel := context.WithCancel(context.Background())
	var setup, streams sync.WaitGroup

	spaces := make([]*keyspace, *n)
	slots := make(chan struct{}, 64)
	for i := range spaces {
		slots <- struct{}{}
		setup.Add(1)
		go func() {
			defer setup.Done()
			defer func() { <-slots }()
			client, err := clients[i%count]()
			k := &keyspace{client: client, prefix: fmt.Sprintf(root+"%d/tidb/", 100000+i)}
			if err == nil {
				err = k.setup(ctx, *ttl, *demux, m, &streams)
			}
			if err != nil {
				m.Lock()
				m.SetupErrors++
				m.recordError(err)
				m.Unlock()
				return
			}
			spaces[i] = k
		}()
	}
	setup.Wait()
	spaces = slices.DeleteFunc(spaces, func(k *keyspace) bool { return k == nil })
	if *demux {
		groups := make(map[*clientv3.Client]map[string]bool)
		for _, k := range spaces {
			if groups[k.client] == nil {
				groups[k.client] = make(map[string]bool)
			}
			groups[k.client][k.prefix+"ddl/ver"] = true
		}
		for client, keys := range groups {
			if err := startWatch(ctx, client, root, keys, m, &streams); err != nil {
				log.Fatalf("demux watch creation: %v", err)
			}
		}
	}
	m.SetupMs = time.Since(start).Seconds() * 1000
	before, startErr := cpuSeconds(pids)
	if startErr != nil {
		log.Print(startErr)
	}
	log.Print("starting steady state")
	steadyStart := time.Now()
	steady(ctx, spaces, *duration, *interval, *rate, *drain, m)
	if *drain {
		m.SteadyElapsedS = time.Since(steadyStart).Seconds()
	}
	after, err := cpuSeconds(pids)
	if err != nil {
		log.Print(err)
	}
	if err == nil && startErr == nil {
		m.ServerCPUSec = after - before
	}
	// A committed transaction can return before its watch event arrives.
	for deadline := time.Now().Add(rpcTimeout); time.Now().Before(deadline); {
		m.Lock()
		caughtUp := len(m.watches) >= len(m.writes)
		m.Unlock()
		if caughtUp {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if *burst > 0 {
		revoke(ctx, spaces[:min(*burst, len(spaces))], m)
	}
	close(done)
	<-sampled
	cancel()
	streams.Wait()
	for _, getClient := range clients[:min(count, *n)] {
		if client, err := getClient(); err == nil {
			client.Close()
		}
	}
	m.ReadOps = len(m.reads)
	m.CASOps = len(m.writes)
	m.WatchEvents = len(m.watches)
	m.ReadP50Ms, m.ReadP99Ms = percentiles(m.reads)
	m.CASP50Ms, m.CASP99Ms = percentiles(m.writes)
	m.WatchP50Ms, m.WatchP99Ms = percentiles(m.watches)
	if ops := m.ReadOps + m.CASOps; ops > 0 {
		m.ServerCPUUsPerOp = m.ServerCPUSec * 1e6 / float64(ops)
	}
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	if err := out.Encode(m.result); err != nil {
		log.Print(err)
	}
}

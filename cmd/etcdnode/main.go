package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"go.etcd.io/etcd/server/v3/embed"
)

func address(raw string) []url.URL {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Scheme != "http" {
		log.Fatalf("invalid HTTP URL %q", raw)
	}
	return []url.URL{*u}
}

func main() {
	cfg := embed.NewConfig()
	flag.StringVar(&cfg.Name, "name", "node1", "member name")
	flag.StringVar(&cfg.Dir, "data-dir", "", "member data directory")
	client := flag.String("listen-client", "http://127.0.0.1:23791", "client URL")
	peer := flag.String("listen-peer", "http://127.0.0.1:23801", "peer URL")
	flag.StringVar(&cfg.InitialCluster, "initial-cluster", "", "initial name=peer URL list")
	stats := flag.String("stats-addr", "", "optional runtime stats host:port")
	flag.Parse()
	if cfg.Dir == "" {
		log.Fatal("-data-dir is required")
	}
	cfg.ListenClientUrls = address(*client)
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.ListenPeerUrls = address(*peer)
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	if cfg.InitialCluster == "" {
		cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	}
	cfg.Logger = "zap"
	cfg.LogLevel = "error"
	cfg.QuotaBackendBytes = 2 << 30
	cfg.AutoCompactionMode = "periodic"
	cfg.AutoCompactionRetention = "1m"

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var listener net.Listener
	if *stats != "" {
		var err error
		listener, err = net.Listen("tcp", *stats)
		if err != nil {
			log.Fatal(err)
		}
	}
	node, err := embed.StartEtcd(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer node.Close()
	if listener != nil {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"goroutines": runtime.NumGoroutine(), "heap_alloc_bytes": mem.HeapAlloc})
		})
		srv := &http.Server{Handler: mux}
		defer srv.Close()
		go func() {
			if err := srv.Serve(listener); err != http.ErrServerClosed {
				log.Print(err)
			}
		}()
	}
	select {
	case <-ctx.Done():
	case err := <-node.Err():
		log.Print(err)
	}
}

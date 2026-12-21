package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/joechenrh/etcd-plus/internal/backup"
)

func main() {
	if len(os.Args) < 2 || (os.Args[1] != "backup" && os.Args[1] != "restore") {
		log.Fatal("usage: metabackup backup|restore [flags]")
	}
	f := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	local := f.String("local-dir", "", "local backup directory")
	endpoint := f.String("s3-endpoint", "", "S3 endpoint URL")
	bucket := f.String("s3-bucket", "", "bucket name")
	region := f.String("s3-region", "us-east-1", "AWS region")
	access := f.String("s3-access", os.Getenv("AWS_ACCESS_KEY_ID"), "AWS access key ID")
	secret := f.String("s3-secret", os.Getenv("AWS_SECRET_ACCESS_KEY"), "AWS secret access key")
	prefix := f.String("prefix", "", "backup object prefix")
	addr := f.String("admin-addr", "", "etcd-plus stats URL")
	dirs := f.String("data-dirs", "", "comma-separated empty data directories")
	ids := f.String("voters", "", "comma-separated voter IDs")
	f.Parse(os.Args[2:])
	if (*local == "") == (*endpoint == "") || f.NArg() != 0 {
		log.Fatal("specify exactly one of -local-dir or -s3-endpoint and no positional arguments")
	}
	store := backup.LocalStore(*local)
	if *endpoint != "" {
		if *bucket == "" || *access == "" || *secret == "" || *region == "" {
			log.Fatal("S3 bucket, region and credentials required")
		}
		store = backup.S3Store(*endpoint, *region, *bucket, *access, *secret)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var m *backup.Manifest
	var err error
	if f.Name() == "backup" {
		if *addr == "" {
			log.Fatal("-admin-addr required")
		}
		m, err = backup.Backup(ctx, *addr, store, *prefix)
	} else {
		if *dirs == "" || *ids == "" {
			log.Fatal("-data-dirs and -voters required")
		}
		var voters []uint64
		for _, raw := range strings.Split(*ids, ",") {
			id, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				log.Fatal(err)
			}
			voters = append(voters, id)
		}
		m, err = backup.Restore(ctx, store, *prefix, strings.Split(*dirs, ","), voters)
	}
	if err != nil {
		log.Fatal(err)
	}
	if err = json.NewEncoder(os.Stdout).Encode(m); err != nil {
		log.Fatal(err)
	}
}

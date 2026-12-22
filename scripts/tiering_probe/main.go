package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	client "go.etcd.io/etcd/client/v3"
)

func main() {
	mode := os.Args[1]
	c, err := client.New(client.Config{Endpoints: []string{os.Args[2]}, DialTimeout: 5 * time.Second})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	for i := range 128 {
		key := fmt.Sprintf("/keyspaces/tidb/%d/test", i)
		value := fmt.Sprintf("value-%d", i)
		check := func(want string) {
			r, err := c.Get(ctx, key, client.WithSerializable())
			if err != nil {
				log.Fatal(err)
			}
			if len(r.Kvs) != 1 || string(r.Kvs[0].Value) != want {
				log.Fatalf("%s: want %q, got %v", key, want, r.Kvs)
			}
		}
		switch mode {
		case "seed":
		case "update":
			check(value)
			value += "-updated"
		case "verify":
			check(value + "-updated")
			continue
		default:
			log.Fatal("unknown mode ", mode)
		}
		if _, err := c.Put(ctx, key, value); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("%s 128 keyspaces on %s passed\n", mode, os.Args[2])
}

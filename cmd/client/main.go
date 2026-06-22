// Command client is a simple CLI for interacting with a RaftKV cluster.
//
// Usage:
//
//	client [--nodes node1:7000,node2:7000,node3:7000] <command> [args...]
//
// Commands:
//
//	put <key> <value>
//	get <key>
//	delete <key>
//
// The client uses consistent hashing to pick an initial node, then follows
// redirect_addr responses to reach the current leader automatically.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/saurav-1907/raftkv/hash"
	"github.com/saurav-1907/raftkv/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	nodesFlag := flag.String("nodes", "localhost:7001,localhost:7002,localhost:7003", "comma-separated cluster node addresses")
	flag.Parse()

	args := flag.Args()
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: client [--nodes ...] <put|get|delete> [key] [value]")
		os.Exit(1)
	}

	nodes := parseNodes(*nodesFlag)
	ring := hash.NewRing(nodes)
	command := args[0]
	key := args[1]

	initialNode := ring.Lookup(key)
	if initialNode == "" {
		log.Fatal("no nodes available")
	}

	switch command {
	case "put":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "usage: client put <key> <value>")
			os.Exit(1)
		}
		value := args[2]
		if err := doPut(initialNode, key, value); err != nil {
			log.Fatalf("put failed: %v", err)
		}
		fmt.Println("OK")

	case "get":
		val, found, err := doGet(initialNode, key)
		if err != nil {
			log.Fatalf("get failed: %v", err)
		}
		if !found {
			fmt.Printf("(not found)\n")
		} else {
			fmt.Println(val)
		}

	case "delete":
		if err := doDelete(initialNode, key); err != nil {
			log.Fatalf("delete failed: %v", err)
		}
		fmt.Println("OK")

	default:
		log.Fatalf("unknown command %q; use put, get, or delete", command)
	}
}

func doPut(addr, key, value string) error {
	for retry := 0; retry < 5; retry++ {
		conn, err := dial(addr)
		if err != nil {
			return err
		}
		defer conn.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := pb.NewKVClient(conn).Put(ctx, &pb.PutRequest{Key: key, Value: value})
		cancel()
		if err != nil {
			return err
		}
		if resp.RedirectAddr != "" {
			addr = resp.RedirectAddr
			continue
		}
		if resp.Error != "" {
			return fmt.Errorf("%s", resp.Error)
		}
		return nil
	}
	return fmt.Errorf("too many redirects")
}

func doGet(addr, key string) (string, bool, error) {
	for retry := 0; retry < 5; retry++ {
		conn, err := dial(addr)
		if err != nil {
			return "", false, err
		}
		defer conn.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := pb.NewKVClient(conn).Get(ctx, &pb.GetRequest{Key: key})
		cancel()
		if err != nil {
			return "", false, err
		}
		if resp.RedirectAddr != "" {
			addr = resp.RedirectAddr
			continue
		}
		if resp.Error != "" {
			return "", false, fmt.Errorf("%s", resp.Error)
		}
		return resp.Value, resp.Found, nil
	}
	return "", false, fmt.Errorf("too many redirects")
}

func doDelete(addr, key string) error {
	for retry := 0; retry < 5; retry++ {
		conn, err := dial(addr)
		if err != nil {
			return err
		}
		defer conn.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := pb.NewKVClient(conn).Delete(ctx, &pb.DeleteRequest{Key: key})
		cancel()
		if err != nil {
			return err
		}
		if resp.RedirectAddr != "" {
			addr = resp.RedirectAddr
			continue
		}
		if resp.Error != "" {
			return fmt.Errorf("%s", resp.Error)
		}
		return nil
	}
	return fmt.Errorf("too many redirects")
}

func dial(addr string) (*grpc.ClientConn, error) {
	target := fmt.Sprintf("passthrough:///%s", addr)
	return grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func parseNodes(s string) []string {
	var nodes []string
	for _, n := range strings.Split(s, ",") {
		n = strings.TrimSpace(n)
		if n != "" {
			nodes = append(nodes, n)
		}
	}
	return nodes
}

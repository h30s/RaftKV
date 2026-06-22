// Command node is the main entrypoint for a single RaftKV node.
//
// Configuration is entirely via environment variables:
//
//	NODE_ID                  — unique identifier for this Raft peer (required)
//	NODE_ADDR                — host:port this node binds on (required)
//	ADVERTISE_ADDR           — client-reachable address used in redirects (default: NODE_ADDR)
//	PEERS                    — comma-separated peer addresses, not including self (required)
//	DATA_DIR                 — directory for Raft log / snapshot persistence (required)
//	RAFT_SNAPSHOT_THRESHOLD  — log entries before triggering a snapshot (default: 10000)
package main

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/saurav-1907/raftkv/pb"
	"github.com/saurav-1907/raftkv/raft"
	"github.com/saurav-1907/raftkv/server"
	"github.com/saurav-1907/raftkv/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := configFromEnv()
	if err != nil {
		logger.Error("configuration error", "err", err)
		os.Exit(1)
	}

	logger.Info("starting node",
		"id", cfg.nodeID,
		"addr", cfg.nodeAddr,
		"advertiseAddr", cfg.advertiseAddr,
		"peers", cfg.peers,
		"dataDir", cfg.dataDir,
	)

	storage, err := raft.NewDiskStorage(cfg.dataDir)
	if err != nil {
		logger.Error("failed to init storage", "err", err)
		os.Exit(1)
	}

	node, err := raft.NewNode(cfg.nodeID, cfg.advertiseAddr, cfg.peers, storage)
	if err != nil {
		logger.Error("failed to create Raft node", "err", err)
		os.Exit(1)
	}

	kvStore := store.NewStore(node, cfg.snapshotThreshold)

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(16*1024*1024),
		grpc.MaxSendMsgSize(16*1024*1024),
	)

	pb.RegisterRaftServer(grpcServer, server.NewRaftServer(node))
	pb.RegisterKVServer(grpcServer, server.NewKVServer(kvStore, node, cfg.advertiseAddr))

	healthSrv := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcServer, healthSrv)
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)

	reflection.Register(grpcServer)

	listener, err := net.Listen("tcp", cfg.nodeAddr)
	if err != nil {
		logger.Error("failed to listen", "addr", cfg.nodeAddr, "err", err)
		os.Exit(1)
	}

	node.Start()
	kvStore.Start()

	go func() {
		logger.Info("gRPC server listening", "addr", cfg.nodeAddr)
		if err := grpcServer.Serve(listener); err != nil {
			logger.Error("gRPC server exited", "err", err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	logger.Info("shutting down")
	grpcServer.GracefulStop()
	node.Stop()
}

type config struct {
	nodeID            string
	nodeAddr          string
	advertiseAddr     string
	peers             []string
	dataDir           string
	snapshotThreshold int
}

func configFromEnv() (config, error) {
	cfg := config{}

	cfg.nodeID = os.Getenv("NODE_ID")
	if cfg.nodeID == "" {
		return cfg, fmt.Errorf("NODE_ID must be set")
	}

	cfg.nodeAddr = os.Getenv("NODE_ADDR")
	if cfg.nodeAddr == "" {
		return cfg, fmt.Errorf("NODE_ADDR must be set")
	}
	cfg.advertiseAddr = os.Getenv("ADVERTISE_ADDR")
	if cfg.advertiseAddr == "" {
		cfg.advertiseAddr = cfg.nodeAddr
	}

	peersEnv := os.Getenv("PEERS")
	if peersEnv == "" {
		return cfg, fmt.Errorf("PEERS must be set (comma-separated peer addresses)")
	}
	for _, p := range strings.Split(peersEnv, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			cfg.peers = append(cfg.peers, p)
		}
	}

	cfg.dataDir = os.Getenv("DATA_DIR")
	if cfg.dataDir == "" {
		return cfg, fmt.Errorf("DATA_DIR must be set")
	}

	cfg.snapshotThreshold = 10000
	if v := os.Getenv("RAFT_SNAPSHOT_THRESHOLD"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return cfg, fmt.Errorf("RAFT_SNAPSHOT_THRESHOLD must be a positive integer")
		}
		cfg.snapshotThreshold = n
	}

	return cfg, nil
}

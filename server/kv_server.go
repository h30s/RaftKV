package server

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/saurav-1907/raftkv/pb"
	"github.com/saurav-1907/raftkv/raft"
	"github.com/saurav-1907/raftkv/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// KVServer implements the client-facing KV gRPC service.
//
// All write operations go through Raft via the Store. If this node isn't the
// leader, we return a redirect_addr so the client can retry against the right
// node. We don't proxy internally — that would hide latency and make failure
// modes harder to reason about.
type KVServer struct {
	pb.UnimplementedKVServer
	store    *store.Store
	node     *raft.Node
	nodeAddr string
	logger   *slog.Logger
}

func NewKVServer(s *store.Store, node *raft.Node, nodeAddr string) *KVServer {
	return &KVServer{
		store:    s,
		node:     node,
		nodeAddr: nodeAddr,
		logger:   slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})).With("component", "kv-server"),
	}
}

func (srv *KVServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key must not be empty")
	}

	value, found, err := srv.store.Get(ctx, req.Key)
	if err != nil {

		leaderAddr := srv.node.LeaderAddr()
		if leaderAddr != "" && leaderAddr != srv.nodeAddr {
			return &pb.GetResponse{RedirectAddr: leaderAddr}, nil
		}
		return &pb.GetResponse{Error: fmt.Sprintf("get failed: %v", err)}, nil
	}

	return &pb.GetResponse{Value: value, Found: found}, nil
}

func (srv *KVServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key must not be empty")
	}

	err := srv.store.Put(ctx, req.Key, req.Value)
	if err != nil {
		leaderAddr := srv.node.LeaderAddr()
		if leaderAddr != "" && leaderAddr != srv.nodeAddr {
			return &pb.PutResponse{RedirectAddr: leaderAddr}, nil
		}
		return &pb.PutResponse{Error: fmt.Sprintf("put failed: %v", err)}, nil
	}

	return &pb.PutResponse{}, nil
}

func (srv *KVServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key must not be empty")
	}

	err := srv.store.Delete(ctx, req.Key)
	if err != nil {
		leaderAddr := srv.node.LeaderAddr()
		if leaderAddr != "" && leaderAddr != srv.nodeAddr {
			return &pb.DeleteResponse{RedirectAddr: leaderAddr}, nil
		}
		return &pb.DeleteResponse{Error: fmt.Sprintf("delete failed: %v", err)}, nil
	}

	return &pb.DeleteResponse{}, nil
}

package server

import (
	"context"

	"github.com/saurav-1907/raftkv/pb"
	"github.com/saurav-1907/raftkv/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RaftServer exposes the Raft node's RPC handlers over gRPC.
// It is the server-side counterpart of the peer clients in raft.go.
type RaftServer struct {
	pb.UnimplementedRaftServer
	node *raft.Node
}

func NewRaftServer(node *raft.Node) *RaftServer {
	return &RaftServer{node: node}
}

func (s *RaftServer) RequestVote(_ context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "nil request")
	}
	return s.node.HandleRequestVote(req), nil
}

func (s *RaftServer) AppendEntries(_ context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "nil request")
	}
	return s.node.HandleAppendEntries(req), nil
}

func (s *RaftServer) InstallSnapshot(_ context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "nil request")
	}
	return s.node.HandleInstallSnapshot(req), nil
}

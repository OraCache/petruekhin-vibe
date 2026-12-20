package node

import (
	"context"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"github.com/OraCache/oracache/shardraft"
)

// borrowedGateway is the storage node's own CacheGateway registration. It is
// the only place that opts in to Instance.GetBorrowed: a hit's payload aliases
// the immutable store arena until gRPC marshals the response.
//
// Routing checks the request, metrics reads the status and identifyProtectedResult
// only changes write replies. Revert to shardraft.GatewayServer if a handler
// or codec can mutate or retain Get responses.
type borrowedGateway struct {
	pb.CacheGatewayServer
	inst *shardraft.Instance
}

func newBorrowedGateway(inst *shardraft.Instance) pb.CacheGatewayServer {
	return &borrowedGateway{CacheGatewayServer: shardraft.GatewayServer(inst), inst: inst}
}

func (g *borrowedGateway) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	return g.inst.GetBorrowed(ctx, r)
}

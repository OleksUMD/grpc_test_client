package port

import (
	"context"

	resl "github.com/OleksUMD/proto-example/protogen/go/resiliency"
	"google.golang.org/grpc"
)

type ResiliencyClientPort interface {
	UnaryResiliency(ctx context.Context, in *resl.ResiliencyRequest, opts ...grpc.CallOption) (*resl.ResiliencyResponse, error)
	ServerStreamingResiliency(ctx context.Context, in *resl.ResiliencyRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[resl.ResiliencyResponse], error)
	ClientStreamingResiliency(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[resl.ResiliencyRequest, resl.ResiliencyResponse], error)
	BiStreamingResiliency(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[resl.ResiliencyRequest, resl.ResiliencyResponse], error)
}

package port

import (
	"context"

	"github.com/OleksUMD/proto-example/protogen/go/hello"
)

type HelloServicePort interface {
	SayHello(ctx context.Context, name string) (*hello.HelloResponse, error)
	SayManyHello(ctx context.Context, name string)
}

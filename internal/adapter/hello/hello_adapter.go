package hello

import (
	"context"
	"io"
	"log"

	"github.com/OleksUMD/proto-example/protogen/go/hello"
	"google.golang.org/grpc"
)

type HelloServiceAdapter struct {
	helloService hello.HelloServiceClient
}

func NewGrpcClient(grpcConn *grpc.ClientConn) *HelloServiceAdapter {
	serviceClient := hello.NewHelloServiceClient(grpcConn)
	return &HelloServiceAdapter{
		helloService: serviceClient,
	}
}
func (a *HelloServiceAdapter) SayHello(name string) (*hello.HelloResponse, error) {
	ctx := context.Background()
	req := &hello.HelloRequest{
		Age:  49,
		Name: name,
	}
	return a.helloService.SayHello(ctx, req)
}

func (a *HelloServiceAdapter) ManyHello(name string) {
	ctx := context.Background()
	req := &hello.HelloRequest{
		Age:  49,
		Name: name,
	}
	stream, err := a.helloService.ManyHello(ctx, req)
	if err != nil {
		log.Fatal(err)
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return
			}
			log.Fatal(err)
		}
		log.Printf("%+v\n", msg)
	}
}

func (a *HelloServiceAdapter) HelloToEveryOne(names ...string) (*hello.HelloResponse, error) {
	ctx := context.Background()
	stream, err := a.helloService.HelloToEveryOne(ctx)
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		stream.Send(&hello.HelloRequest{
			Age:  1,
			Name: n,
		})
	}
	return stream.CloseAndRecv()
}

func (a *HelloServiceAdapter) HelloContinuous(names ...string) error {
	ctx := context.Background()
	stream, err := a.helloService.HelloContinuous(ctx)
	if err != nil {
		return err
	}
	greetChan := make(chan struct{})
	go func() {
		for _, n := range names {
			stream.Send(&hello.HelloRequest{
				Age:  1,
				Name: n,
			})
		}
		stream.CloseSend()
	}()
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				if err == io.EOF {
					break
				}
				log.Println(err)
			}
			log.Println(resp.Greet)
		}
		close(greetChan)
	}()
	<-greetChan
	return nil
}

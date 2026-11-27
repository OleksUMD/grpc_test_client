package interceptor

import (
	"context"
	"log"
	"time"

	"github.com/OleksUMD/proto-example/protogen/go/hello"
	"github.com/OleksUMD/proto-example/protogen/go/resiliency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type InterceptedClientStream struct {
	grpc.ClientStream
}

func (s *InterceptedClientStream) SendMsg(msg any) error {
	switch request := msg.(type) {
	case *hello.HelloRequest:
		request.Name = "[MODIFIED BY STREAM CLIENT INTERCEPTOR - 7] " + request.Name
	}
	return s.ClientStream.SendMsg(msg)
}

func (s *InterceptedClientStream) RecvMsg(msg any) error {
	err := s.ClientStream.RecvMsg(msg)
	if err != nil {
		return err
	}
	switch response := msg.(type) {
	case *hello.HelloResponse:
		response.Greet = "[MODIFIED BY STREAM CLIENT INTERCEPTOR - 8] " + response.Greet
	case *resiliency.ResiliencyResponse:
		response.DummyString = "[MODIFIED BY STREAM CLIENT INTERCEPTOR - 9] " + response.DummyString
	}
	return nil
}

func LogUnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		log.Println("[LOGGED BY UNARY CLIENT INTERCEPTOR]-1")
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func BasicUnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		log.Println("[MODIFIED BY UNARY CLIENT INTERCEPTOR - 1]")
		switch request := req.(type) {
		case *hello.HelloRequest:
			request.Name = "[MODIFIED BY UNARY CLIENT INTERCEPTOR - 2] " + request.Name
		}
		ctx = metadata.AppendToOutgoingContext(ctx, "request-client-meta-key-1", "request-client-meta-value-1")
		ctx = metadata.AppendToOutgoingContext(ctx, "request-client-meta-key-2", "request-client-meta-value-2")
		err := invoker(ctx, method, req, reply, cc, opts...)
		if err != nil {
			return err
		}
		switch response := reply.(type) {
		case *hello.HelloResponse:
			response.Greet = "[MODIFIED BY UNARY CLIENT INTERCEPTOR - 3] " + response.Greet
		case *resiliency.ResiliencyResponse:
			response.DummyString = "[MODIFIED BY UNARY CLIENT INTERCEPTOR - 4] " + response.DummyString
		}
		return nil
	}
}

func TimeoutUnaryClientInterceptor(timeout time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		newCtx, _ := context.WithTimeout(ctx, timeout)
		log.Println("[MODIFIED WITH TIMEOUT BY UNARY CLIENT INTERCEPTOR - 5]")
		return invoker(newCtx, method, req, reply, cc, opts...)
	}
}

func LogStreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		log.Println("[LOGGED BY STREAM CLIENT INTERCEPTOR - 6] ", method)
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func BasicStreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx = metadata.AppendToOutgoingContext(ctx, "request-stream-client-meta-key-1", "request-stream-client-meta-value-1")
		ctx = metadata.AppendToOutgoingContext(ctx, "request-stream-client-meta-key-2", "request-stream-client-meta-value-2")
		log.Println("[LOGGED BY STREAM CLIENT INTERCEPTOR - 6] ", method)
		clientStream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, err
		}
		interceptedStreamer := &InterceptedClientStream{
			ClientStream: clientStream,
		}
		return interceptedStreamer, nil
	}
}

func TimeoutStreamClientInterceptor(timeout time.Duration) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		newCtx, _ := context.WithTimeout(ctx, timeout)
		return streamer(newCtx, desc, cc, method, opts...)
	}
}

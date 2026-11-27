package main

import (
	"context"
	"log"
	"time"

	dresl "github.com/OleksUMD/grpc_test_client/internal/adapter/resiliency"
	"github.com/OleksUMD/grpc_test_client/internal/interceptor"
	"github.com/OleksUMD/proto-example/protogen/go/resiliency"
	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	OK                 uint32 = 0
	CANCELLED          uint32 = 1
	UNKNOWN            uint32 = 2
	INVALID_ARGUMENT   uint32 = 3
	DEADLINE_EXCEEDED  uint32 = 4
	NOT_FOUND          uint32 = 5
	ALREADY_EXISTS     uint32 = 6
	PERMISSION_DENIED  uint32 = 7
	RESOURCE_EXHAUSTED uint32 = 8
)

var cbreaker *gobreaker.CircuitBreaker[*resiliency.ResiliencyResponse]

func init() {
	mybreaker := gobreaker.Settings{
		Name: "go-grpec-breaker",
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			log.Printf("Circuit breaker failure is %v, requests is %v, means failure ration is: %v\n", counts.TotalFailures, counts.Requests, failureRatio)
			return counts.Requests >= 3 && failureRatio >= 0.6
		},
		Timeout:     4 * time.Second,
		MaxRequests: 3,
		OnStateChange: func(name string, from, to gobreaker.State) {
			log.Printf("Circuit breaker '%v' changed state from %v to %v\n\n", name, from, to)
		},
	}
	cbreaker = gobreaker.NewCircuitBreaker[*resiliency.ResiliencyResponse](mybreaker)
}

func main() {
	tlsCreds, err := credentials.NewClientTLSFromFile("certs/ca.crt", "localhost")
	if err != nil {
		log.Println("Failed to intialize TSL credentials", err)
		tlsCreds = insecure.NewCredentials()
	}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(tlsCreds)}
	//	opts = append(
	//		opts,
	//		grpc.WithUnaryInterceptor(
	//			retry.UnaryClientInterceptor(
	//				retry.WithCodes(codes.Unknown, codes.Internal),
	//				retry.WithMax(4),
	//				retry.WithBackoff(retry.BackoffExponential(2*time.Second)),
	//			),
	//		),
	//	)
	//	opts = append(
	//		opts,
	//		grpc.WithStreamInterceptor(
	//			retry.StreamClientInterceptor(
	//				retry.WithCodes(codes.Unknown, codes.Internal),
	//				retry.WithMax(4),
	//				retry.WithBackoff(retry.BackoffLinear(2*time.Second)),
	//			),
	//		),
	//	)
	opts = append(opts,
		grpc.WithChainUnaryInterceptor(
			interceptor.LogUnaryClientInterceptor(),
			interceptor.BasicUnaryClientInterceptor(),
		),
	)
	opts = append(opts,
		grpc.WithChainStreamInterceptor(
			interceptor.LogStreamClientInterceptor(),
			interceptor.BasicStreamClientInterceptor(),
		),
	)

	grpcConn, err := grpc.NewClient("localhost:8787", opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := grpcConn.Close(); err != nil {
			log.Fatal(err)
		}
	}()

	resiliencyAdapter, err := dresl.NewResiliencyAdapter(grpcConn)
	if err != nil {
		log.Fatalln("Can not create Resiliency adapter : ", err)
	}
	//	runUnaryWithTimeout(resiliencyAdapter, 4, 9, []uint32{OK}, 5*time.Second)
	runUnary(resiliencyAdapter, 1, 3, []uint32{UNKNOWN, OK})
	runServerStream(resiliencyAdapter, 1, 3, []uint32{UNKNOWN})
	//runServerStreamWithTimeout(resiliencyAdapter, 1, 3, []uint32{1, 2}, 4)
	//runClientStreamWithTimeout(resiliencyAdapter, 1, 3, []uint32{1, 2}, 5, 4)
	//runBiStreamWithTimeout(resiliencyAdapter, 1, 3, []uint32{1, 2}, 5, 4)
	//for _ = range 300 {
	//	runUnaryResiliencyWithBreaker(resiliencyAdapter, 0, 0, []uint32{UNKNOWN, OK})
	//	time.Sleep(time.Second)
	//}
	//	runUnaryWithMeta(resiliencyAdapter, 1, 3, []uint32{OK})
}

func runUnaryWithTimeout(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	res, err := adtr.UnaryResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes)
	if err != nil {
		log.Fatalln("Failed to call UnaryResiliency : ", err)
	}
	log.Println(res.DummyString)
}

func runServerStreamWithTimeout(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	adtr.ServerStreamingResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes)
}

func runClientStreamWithTimeout(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, count int, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	adtr.ClientStreamingResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes, count)
}

func runBiStreamWithTimeout(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, count int, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	adtr.BiStreamingResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes, count)
}

func runUnary(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32) {
	ctx := context.Background()
	res, err := adtr.UnaryResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes)
	if err != nil {
		log.Fatalln("Failed to call UnaryResiliency : ", err)
	}
	log.Println(res.DummyString)
}

func runServerStream(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32) {
	ctx := context.Background()
	adtr.ServerStreamingResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes)
}

func runClientStream(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, count int) {
	ctx := context.Background()
	adtr.ClientStreamingResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes, count)
}

func runBiStream(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, count int) {
	ctx := context.Background()
	adtr.BiStreamingResiliency(ctx, minDelaySecond, maxDelaySecond, statusCodes, count)
}

func runUnaryResiliencyWithBreaker(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32) {
	cbreakerRes, cbreakerErr := cbreaker.Execute(
		func() (*resiliency.ResiliencyResponse, error) {
			return adtr.UnaryResiliency(context.Background(), minDelaySecond, maxDelaySecond, statusCodes)
		},
	)
	if cbreakerErr != nil {
		log.Println("Failed to call UnaryResiliency : ", cbreakerErr)
	} else {
		log.Println(cbreakerRes.DummyString)
	}
}

func runUnaryWithMeta(adtr *dresl.ResiliencyAdapter, minDelaySecond, maxDelaySecond int32, statusCodes []uint32) {
	meta := metadata.New(map[string]string{
		"Client-Meta-Header-1": "Client-1",
		"Client-Meta-Header-2": "Client-2",
	})
	ctx := context.Background()
	ctxWithMeta := metadata.NewOutgoingContext(ctx, meta)
	res, err := adtr.UnaryResiliency(ctxWithMeta, minDelaySecond, maxDelaySecond, statusCodes)
	if err != nil {
		log.Fatalln("Failed to call UnaryResiliency : ", err)
	}
	log.Println(res.DummyString)
}

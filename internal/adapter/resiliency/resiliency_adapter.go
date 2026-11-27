package resiliency

import (
	"context"
	"io"
	"log"

	"github.com/OleksUMD/grpc_test_client/internal/port"
	resl "github.com/OleksUMD/proto-example/protogen/go/resiliency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type ResiliencyAdapter struct {
	resiliencyClient port.ResiliencyClientPort
}

func NewResiliencyAdapter(conn *grpc.ClientConn) (*ResiliencyAdapter, error) {
	client := resl.NewResiliencyServiceClient(conn)
	return &ResiliencyAdapter{
		resiliencyClient: client,
	}, nil
}

func (a *ResiliencyAdapter) UnaryResiliency(ctx context.Context, minDelaySecond, maxDelaySecond int32, statusCodes []uint32) (*resl.ResiliencyResponse, error) {
	req := &resl.ResiliencyRequest{
		MinDelaySeconds: minDelaySecond,
		MaxDelaySeconds: maxDelaySecond,
		StatusCodes:     statusCodes,
	}
	var header, trailer metadata.MD
	res, err := a.resiliencyClient.UnaryResiliency(ctx, req, grpc.Header(&header), grpc.Trailer(&trailer))
	if err != nil {
		log.Println("Error on UnaryResiliency : ", err)
		return nil, err
	}
	log.Println("Header : ", header.String())
	for k, v := range header {
		log.Println(k, ":", v)
	}
	log.Println("Trailer : ", trailer.String())
	return res, nil
}

func (a *ResiliencyAdapter) ServerStreamingResiliency(ctx context.Context, minDelaySecond, maxDelaySecond int32, statusCodes []uint32) {
	req := &resl.ResiliencyRequest{
		MinDelaySeconds: minDelaySecond,
		MaxDelaySeconds: maxDelaySecond,
		StatusCodes:     statusCodes,
	}
	stream, err := a.resiliencyClient.ServerStreamingResiliency(ctx, req)
	if err != nil {
		log.Fatalln("Error on ServerStreamingResiliency : ", err)
	}
	for {
		res, err := stream.Recv()
		if err == io.EOF {
			return
		}
		if err != nil {
			log.Fatalln("Error on ServerStreamingResiliency : ", err)
		}
		log.Println(res.DummyString)
	}
}

func (a *ResiliencyAdapter) ClientStreamingResiliency(ctx context.Context, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, count int) {
	reslStream, err := a.resiliencyClient.ClientStreamingResiliency(ctx)
	if err != nil {
		log.Fatalln("Error on ClientStreamingResiliency: ", err)
	}
	for i := 0; i < count; i++ {
		req := &resl.ResiliencyRequest{
			MinDelaySeconds: minDelaySecond,
			MaxDelaySeconds: maxDelaySecond,
			StatusCodes:     statusCodes,
		}
		reslStream.Send(req)
	}
	res, err := reslStream.CloseAndRecv()
	if err != nil {
		log.Fatalln("Error on ClientStreamingResiliency: ", err)
	}
	log.Println(res.DummyString)
}

func (a *ResiliencyAdapter) BiStreamingResiliency(ctx context.Context, minDelaySecond, maxDelaySecond int32, statusCodes []uint32, count int) {
	reslStream, err := a.resiliencyClient.BiStreamingResiliency(ctx)
	if err != nil {
		log.Fatalln("Error on ClientStreamingResiliency: ", err)
	}
	reslChan := make(chan struct{})
	go func() {
		for i := 0; i < count; i++ {
			req := &resl.ResiliencyRequest{
				MinDelaySeconds: minDelaySecond,
				MaxDelaySeconds: maxDelaySecond,
				StatusCodes:     statusCodes,
			}
			reslStream.Send(req)
		}
		reslStream.CloseSend()
	}()
	go func() {
		for {
			res, err := reslStream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				log.Fatalln("Error on ServerStreamingResiliency : ", err)
			}
			log.Println(res.DummyString)
		}
		close(reslChan)
	}()
	<-reslChan
}

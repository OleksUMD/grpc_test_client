package bank

import (
	"context"
	"log"

	"github.com/OleksUMD/grpc_test_client/internal/port"
	"github.com/OleksUMD/proto-example/protogen/go/bank"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type BankAdapter struct {
	bankClient port.BankClientPort
}

func NewBankAdapter(conn *grpc.ClientConn) (*BankAdapter, error) {
	client := bank.NewBankServiceClient(conn)
	return &BankAdapter{
		bankClient: client,
	}, nil
}

func (a *BankAdapter) GetCurrentBalance(ctx context.Context, acct string) (*bank.CurrentBalanceResponse, error) {
	bankRequest := &bank.CurrentBalanceRequest{
		AccountNumber: acct,
	}
	bal, err := a.bankClient.GetCurrentBalance(ctx, bankRequest)
	if err != nil {
		st, _ := status.FromError(err)
		log.Fatalln("[FATAL] Error on GetCurrentBalance :", st)
	}
	return bal, nil
}

func (a *BankAdapter) FetchExchangeRates(ctx context.Context, in *bank.ExchangeRateRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[bank.ExchangeRateResponse], error) {
	return nil, nil
}

func (a *BankAdapter) SummarizeTransactions(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[bank.Transaction, bank.TransactionSummary], error) {
	return nil, nil
}

func (a *BankAdapter) TransferMultiple(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[bank.TransferRequest, bank.TransferResponse], error) {
	return nil, nil
}

func (a *BankAdapter) CreateAccount(ctx context.Context, in *bank.CreateAccountRequest, opts ...grpc.CallOption) (*bank.CreateAccountResponse, error) {
	return nil, nil
}

package app

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	orderv1 "orderflow/gen/order/v1"
)

type grpcServer struct {
	orderv1.UnimplementedOrderServiceServer
	service *Service
}

func NewGRPCServer(service *Service) orderv1.OrderServiceServer { return &grpcServer{service: service} }
func (g *grpcServer) GetOrder(ctx context.Context, req *orderv1.GetOrderRequest) (*orderv1.Order, error) {
	o, err := g.service.Get(ctx, req.GetId())
	if errors.Is(err, ErrNotFound) {
		return nil, status.Error(codes.NotFound, "order not found")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "order lookup failed")
	}
	return &orderv1.Order{Id: o.ID, CustomerName: o.CustomerName, Amount: o.Amount, Status: o.Status, CreatedAt: o.CreatedAt.Format("2006-01-02T15:04:05.999999999Z07:00")}, nil
}
func (g *grpcServer) MarkNotified(ctx context.Context, req *orderv1.MarkNotifiedRequest) (*orderv1.MarkNotifiedResponse, error) {
	if err := g.service.MarkNotified(ctx, req.GetId()); err != nil {
		return nil, status.Error(codes.Internal, "order update failed")
	}
	return &orderv1.MarkNotifiedResponse{Updated: true}, nil
}

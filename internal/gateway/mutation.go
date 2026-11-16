package gateway

import (
	"context"
	"errors"

	"example.com/seat-reservation/internal/gateway/graph"
	"example.com/seat-reservation/internal/gateway/graph/model"
)

func (r *Resolver) Mutation() graph.MutationResolver {
	return r
}

func (r *Resolver) HoldSeat(_ context.Context, _ model.HoldSeatInput) (*model.Reservation, error) {
	return nil, errors.New("hold seat is not implemented")
}

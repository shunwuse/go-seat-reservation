package gateway

import (
	"context"

	"example.com/seat-reservation/internal/gateway/graph"
	"example.com/seat-reservation/internal/gateway/graph/model"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

func (r *Resolver) Subscription() graph.SubscriptionResolver {
	return r
}

func (r *Resolver) SeatChanges(ctx context.Context, sessionID string) (<-chan *model.SeatChange, error) {
	if r.updates == nil {
		return nil, gqlerror.Errorf("seat subscriptions are not enabled")
	}
	hub := r.updates.hubs[sessionID]
	if hub == nil {
		return nil, &gqlerror.Error{Message: "session not found", Extensions: map[string]any{"code": "NOT_FOUND"}}
	}

	changed, unsubscribe := hub.subscribe()
	events := make(chan *model.SeatChange)
	go func() {
		defer close(events)
		defer unsubscribe()

		// Subscribe before the first invalidation so a reconnect can refetch
		// without missing a change between the snapshot and registration.
		for {
			select {
			case events <- &model.SeatChange{SessionID: sessionID}:
			case <-ctx.Done():
				return
			}

			select {
			case <-changed:
			case <-ctx.Done():
				return
			}
		}
	}()

	return events, nil
}

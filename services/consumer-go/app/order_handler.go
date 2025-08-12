package app

import (
	"context"
	"errors"

	domain "github.com/luiscg110/scalable-restaurant-order-system/services/consumer-go/domain"
)

var ErrInvalidOrder = errors.New("invalid order")

// OrderRepository is the abstraction for persistence.
type OrderRepository interface {
	UpsertOrder(ctx context.Context, o domain.Order) error
	IncDailyAgg(ctx context.Context, a domain.DailyAgg) error
	IncItemDailyAgg(ctx context.Context, a domain.ItemDailyAgg) error
}

// OrderHandler orchestrates the domain logic for incoming orders.
type OrderHandler struct {
	repo OrderRepository
}

func NewOrderHandler(repo OrderRepository) *OrderHandler {
	return &OrderHandler{repo: repo}
}

func (h *OrderHandler) Handle(ctx context.Context, o domain.Order) error {
	// Domain invariants
	if !o.Validate() {
		return ErrInvalidOrder
	}

	// 1) Persist base order (idempotent)
	if err := h.repo.UpsertOrder(ctx, o); err != nil {
		return err
	}

	// 2) Materialize per-restaurant daily aggregates
	if err := h.repo.IncDailyAgg(ctx, o.ToDailyAgg()); err != nil {
		return err
	}

// 3) Materialize per-item daily aggregates
	for _, ia := range o.ToItemDailyAggs() {
		if err := h.repo.IncItemDailyAgg(ctx, ia); err != nil {
			return err
		}
	}

	return nil
}

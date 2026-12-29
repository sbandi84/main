package main

import (
	"context"
	"time"
)

// TradeEvent represents a single real-time trade tick from any broker
type TradeEvent struct {
	Type      string    `json:"T"` // "t" for trade
	Symbol    string    `json:"S"`
	Price     float64   `json:"p"`
	Size      int       `json:"s"`
	Timestamp time.Time `json:"t"`
}

// OrderRequest represents a validated order ready for execution
type OrderRequest struct {
	ClientOrderID string  `json:"client_order_id"`
	Symbol        string  `json:"symbol"`
	Qty           int     `json:"qty"`
	Side          string  `json:"side"` // "buy" or "sell"
	Type          string  `json:"type"` // "market" or "limit"
	TimeInForce   string  `json:"time_in_force"`
	LimitPrice    float64 `json:"limit_price,omitempty"`
}

// OrderUpdate represents a real-time fill, cancellation, or rejection from the broker
type OrderUpdate struct {
	ClientOrderID string
	Symbol        string
	Side          string
	Status        string // "Filled", "Cancelled", "Rejected", "Submitted", etc.
	FilledQty     float64
	AvgFillPrice  float64
	Reason        string
}

// Broker defines the contract that both Alpaca and IBKR adapters must implement
type PositionInfo struct {
	Qty     int
	AvgCost float64
}

type Broker interface {
	StreamTicks(ctx context.Context, symbols []string, tradeChan chan<- TradeEvent)
	StreamUpdates(ctx context.Context, updateChan chan<- OrderUpdate)
	PlaceOrder(ctx context.Context, order OrderRequest) error
	CancelOrder(ctx context.Context, clientOrderID string) error
	SyncPositions(ctx context.Context) (map[string]PositionInfo, error)
}

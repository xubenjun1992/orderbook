package gateway

import (
	"orderbook"
)

// ─── JSON Envelope ──────────────────────────────────────────────────────────

// Response is the standard JSON response for all REST endpoints.
type Response struct {
	Success bool   `json:"success"`
	Data    any    `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
}

// ─── Request Types ──────────────────────────────────────────────────────────

// PlaceOrderRequest is the JSON body for POST /api/v1/orders.
type PlaceOrderRequest struct {
	ClientOrderID string   `json:"client_order_id,omitempty"`
	Side          string   `json:"side"`
	Type          string   `json:"type"`
	TimeInForce   string   `json:"time_in_force,omitempty"`
	Price         float64  `json:"price"`
	Quantity      float64  `json:"quantity"`
	Flags         []string `json:"flags,omitempty"`
}

// Validate checks request fields and returns an error message on failure.
func (r *PlaceOrderRequest) Validate() string {
	if r.Side != string(orderbook.Buy) && r.Side != string(orderbook.Sell) {
		return "side must be 'buy' or 'sell'"
	}
	if r.Type != string(orderbook.Market) && r.Type != string(orderbook.Limit) {
		return "type must be 'market' or 'limit'"
	}
	if r.Quantity <= 0 {
		return "quantity must be positive"
	}
	if r.Type == string(orderbook.Limit) && r.Price <= 0 {
		return "limit order must have positive price"
	}
	if r.TimeInForce != "" &&
		r.TimeInForce != string(orderbook.GTC) &&
		r.TimeInForce != string(orderbook.IOC) &&
		r.TimeInForce != string(orderbook.FOK) {
		return "time_in_force must be GTC, IOC, or FOK"
	}
	for _, f := range r.Flags {
		if f != string(orderbook.FlagPostOnly) {
			return "unknown flag: " + f
		}
	}
	return ""
}

// ─── WebSocket Message Types ────────────────────────────────────────────────

// WSInbound is received from a WebSocket client.
type WSInbound struct {
	Type    string `json:"type"`              // "subscribe" | "unsubscribe" | "ping"
	Channel string `json:"channel,omitempty"` // "trades" | "depth" | "level1" | "orders"
	UserID  string `json:"user_id,omitempty"` // optional filter for "orders" channel
}

// WSOutbound is pushed to a WebSocket client.
type WSOutbound struct {
	Type string `json:"type"`
	Data any    `json:"data,omitempty"`
	Err  string `json:"error,omitempty"`
}

// ─── Internal Feed Events ───────────────────────────────────────────────────

// EventType classifies an internal feed event for WebSocket routing.
type EventType string

const (
	EventTrade       EventType = "trade"
	EventOrderUpdate EventType = "order_update"
)

// FeedEvent is published by REST handlers after engine mutations.
type FeedEvent struct {
	Type   EventType
	Data   any    // *orderbook.Trade or *orderbook.Order
	UserID string // for filtering order_update pushes
}

// ─── WebSocket Channel Names ────────────────────────────────────────────────

const (
	ChannelTrades = "trades"
	ChannelDepth  = "depth"
	ChannelLevel1 = "level1"
	ChannelOrders = "order_update"
)

var validChannels = map[string]bool{
	ChannelTrades: true,
	ChannelDepth:  true,
	ChannelLevel1: true,
	ChannelOrders: true,
}

// IsValidChannel returns true if the channel name is recognized.
func IsValidChannel(ch string) bool { return validChannels[ch] }

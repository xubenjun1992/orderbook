package orderbook

import (
	"fmt"
	"sync/atomic"
	"time"
)

// ─── ID Generation ───────────────────────────────────────────────────────

var (
	orderIDCounter atomic.Uint64
	tradeIDCounter atomic.Uint64
	tickIDCounter  atomic.Uint64
)

func NewOrderID() string  { return fmt.Sprintf("order-%d", orderIDCounter.Add(1)) }
func NewTradeID() string  { return fmt.Sprintf("trade-%d", tradeIDCounter.Add(1)) }
func NewTickID() string   { return fmt.Sprintf("tick-%d", tickIDCounter.Add(1)) }

// ─── Order Enums ─────────────────────────────────────────────────────────

type OrderSide   string
type OrderType   string
type TimeInForce string
type OrderFlag   string
type OrderStatus string

const (
	Buy  OrderSide = "buy"
	Sell OrderSide = "sell"
)

const (
	Market OrderType = "market"
	Limit  OrderType = "limit"
)

// TimeInForce specifies how long an order remains active.
const (
	GTC TimeInForce = "GTC" // Good-Til-Cancelled (default)
	IOC TimeInForce = "IOC" // Immediate-or-Cancel: match now, cancel rest
	FOK TimeInForce = "FOK" // Fill-or-Kill: full fill or nothing
)

// OrderFlag provides additional order behaviour modifiers.
const (
	FlagPostOnly OrderFlag = "post_only" // Only add liquidity, never take
)

// OrderStatus tracks lifecycle state.
const (
	Open            OrderStatus = "open"
	PartiallyFilled OrderStatus = "partially_filled"
	Filled          OrderStatus = "filled"
	Cancelled       OrderStatus = "cancelled"
	Rejected        OrderStatus = "rejected"
	Expired         OrderStatus = "expired"
)

// ─── Core Structs ────────────────────────────────────────────────────────

// Order represents a single order in the order book.
type Order struct {
	ID             string      `json:"id"`
	ClientOrderID  string      `json:"client_order_id,omitempty"` // idempotency key
	UserID         string      `json:"user_id"`
	Side           OrderSide   `json:"side"`
	Type           OrderType   `json:"type"`
	TimeInForce    TimeInForce `json:"time_in_force"`
	Price          float64     `json:"price"`
	Quantity       float64     `json:"quantity"`
	FilledQuantity float64     `json:"filled_quantity"`
	Status         OrderStatus `json:"status"`
	Flags          []OrderFlag `json:"flags,omitempty"`
	ExpireAt       time.Time   `json:"expire_at,omitempty"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
}

// HasFlag checks if the order has a specific flag set.
func (o *Order) HasFlag(f OrderFlag) bool {
	for _, fl := range o.Flags {
		if fl == f {
			return true
		}
	}
	return false
}

// Remaining returns unfilled quantity.
func (o *Order) Remaining() float64 {
	return o.Quantity - o.FilledQuantity
}

// IsFilled returns true when fully filled.
func (o *Order) IsFilled() bool {
	return o.FilledQuantity >= o.Quantity
}

// Trade represents a matched execution.
type Trade struct {
	ID           string    `json:"id"`
	TakerOrderID string    `json:"taker_order_id"`
	MakerOrderID string    `json:"maker_order_id"`
	Price        float64   `json:"price"`
	Quantity     float64   `json:"quantity"`
	TakerSide    OrderSide `json:"taker_side"`
	Timestamp    time.Time `json:"timestamp"`
	// SettlementTx is filled asynchronously by the SettlementEngine when
	// the on-chain transaction is confirmed. Empty until confirmed.
	SettlementTx string `json:"settlement_tx,omitempty"`
}

// ─── Order Constructors ──────────────────────────────────────────────────

// NewLimitOrderGTC creates a standard GTC limit order.
func NewLimitOrderGTC(userID string, side OrderSide, price, quantity float64) *Order {
	return &Order{
		ID:          NewOrderID(),
		UserID:      userID,
		Side:        side,
		Type:        Limit,
		TimeInForce: GTC,
		Price:       price,
		Quantity:    quantity,
		Status:      Open,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}
}

// NewLimitOrderIOC creates an Immediate-or-Cancel limit order.
func NewLimitOrderIOC(userID string, side OrderSide, price, quantity float64) *Order {
	return &Order{
		ID:          NewOrderID(),
		UserID:      userID,
		Side:        side,
		Type:        Limit,
		TimeInForce: IOC,
		Price:       price,
		Quantity:    quantity,
		Status:      Open,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}
}

// NewLimitOrderFOK creates a Fill-or-Kill limit order.
func NewLimitOrderFOK(userID string, side OrderSide, price, quantity float64) *Order {
	return &Order{
		ID:          NewOrderID(),
		UserID:      userID,
		Side:        side,
		Type:        Limit,
		TimeInForce: FOK,
		Price:       price,
		Quantity:    quantity,
		Status:      Open,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}
}

// NewPostOnlyOrder creates a Post-Only limit order (maker only).
func NewPostOnlyOrder(userID string, side OrderSide, price, quantity float64) *Order {
	return &Order{
		ID:          NewOrderID(),
		UserID:      userID,
		Side:        side,
		Type:        Limit,
		TimeInForce: GTC,
		Price:       price,
		Quantity:    quantity,
		Flags:       []OrderFlag{FlagPostOnly},
		Status:      Open,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}
}

// NewMarketOrder creates a market order.
func NewMarketOrder(userID string, side OrderSide, quantity float64) *Order {
	return &Order{
		ID:          NewOrderID(),
		UserID:      userID,
		Side:        side,
		Type:        Market,
		TimeInForce: IOC, // market orders are effectively IOC
		Price:        0,
		Quantity:    quantity,
		Status:      Open,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}
}

// ─── Market Data Types ───────────────────────────────────────────────────

// Level1Data holds best bid/ask and rolling 24h market statistics.
type Level1Data struct {
	BestBidPrice  float64 `json:"best_bid_price"`
	BestBidQty    float64 `json:"best_bid_qty"`
	BestAskPrice  float64 `json:"best_ask_price"`
	BestAskQty    float64 `json:"best_ask_qty"`
	LastPrice     float64 `json:"last_price"`
	LastQty       float64 `json:"last_qty"`
	High24h       float64 `json:"high_24h"`
	Low24h        float64 `json:"low_24h"`
	Volume24h     float64 `json:"volume_24h"`
	TradeCount24h int     `json:"trade_count_24h"`
	OpenPrice24h  float64 `json:"open_price_24h"`
	VWAP          float64 `json:"vwap"`     // volume-weighted average price (24h)
	Spread        float64 `json:"spread"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// KlineInterval defines a candle interval.
type KlineInterval string

const (
	Kline1m  KlineInterval = "1m"
	Kline5m  KlineInterval = "5m"
	Kline15m KlineInterval = "15m"
	Kline30m KlineInterval = "30m"
	Kline1h  KlineInterval = "1h"
	Kline4h  KlineInterval = "4h"
	Kline1d  KlineInterval = "1d"
)

// OHLCV is a single K-line candle.
type OHLCV struct {
	OpenTime  time.Time `json:"open_time"`
	CloseTime time.Time `json:"close_time"`
	Open      float64   `json:"open"`
	High      float64   `json:"high"`
	Low       float64   `json:"low"`
	Close     float64   `json:"close"`
	Volume    float64   `json:"volume"`
	Trades    int       `json:"trades"`
}

// PriceLevelSnapshot is a single price level summary.
type PriceLevelSnapshot struct {
	Price    float64 `json:"price"`
	Quantity float64 `json:"quantity"`
	Orders   int     `json:"orders"`
}

// OrderBookSnapshot is a point-in-time depth view.
type OrderBookSnapshot struct {
	Bids      []PriceLevelSnapshot `json:"bids"`
	Asks      []PriceLevelSnapshot `json:"asks"`
	Timestamp time.Time            `json:"timestamp"`
}

// TickRecord is a single trade record for tick-by-tick streaming.
type TickRecord struct {
	ID        string    `json:"id"`
	Price     float64   `json:"price"`
	Quantity  float64   `json:"quantity"`
	TakerSide OrderSide `json:"taker_side"`
	Timestamp time.Time `json:"timestamp"`
}

// ─── Engine Types ────────────────────────────────────────────────────────

// CommandType enumerates commands the engine can process.
type CommandType int

const (
	CmdPlaceOrder CommandType = iota
	CmdCancelOrder
	CmdGetSnapshot
	CmdGetLevel1
)

// Command is a request sent to the engine's event loop.
type Command struct {
	Type    CommandType
	Order   *Order
	OrderID string
	Depth   int // for GetSnapshot
	RespCh  chan Response
}

// Response is returned by the engine after processing a command.
type Response struct {
	Trades   []*Trade
	Snapshot *OrderBookSnapshot
	Level1   *Level1Data
	Error    error
}

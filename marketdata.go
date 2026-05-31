package orderbook

import (
	"sync"
	"time"
)

// MarketData tracks Level1, Level2, and tick-by-tick market data.
type MarketData struct {
	mu sync.RWMutex

	// Level1 data.
	lastPrice    float64
	lastQty      float64
	high24h      float64
	low24h       float64
	volume24h    float64
	tradeCount24h int
	openPrice24h float64
	openSet      bool

	// Tick-by-tick history (ring buffer).
	ticks    []*TickRecord
	tickIdx  int
	tickSize int
	tickSeq  uint64
}

// NewMarketData creates a new MarketData tracker.
func NewMarketData() *MarketData {
	return &MarketData{
		tickSize: 100000, // keep last 100k ticks
		ticks:    make([]*TickRecord, 100000),
	}
}

// RecordTrade updates market data with a new trade.
func (md *MarketData) RecordTrade(trade *Trade) {
	md.mu.Lock()
	defer md.mu.Unlock()

	// Update 24h stats.
	if trade.Price > 0 {
		if !md.openSet {
			md.openPrice24h = trade.Price
			md.high24h = trade.Price
			md.low24h = trade.Price
			md.openSet = true
		}
		if trade.Price > md.high24h {
			md.high24h = trade.Price
		}
		if trade.Price < md.low24h || md.low24h == 0 {
			md.low24h = trade.Price
		}
		md.lastPrice = trade.Price
		md.lastQty = trade.Quantity
	}
	md.volume24h += trade.Quantity
	md.tradeCount24h++

	// Record tick.
	tick := &TickRecord{
		ID:        NewTickID(),
		Price:     trade.Price,
		Quantity:  trade.Quantity,
		TakerSide: trade.TakerSide,
		Timestamp: trade.Timestamp,
	}
	md.ticks[md.tickIdx%md.tickSize] = tick
	md.tickIdx++
	md.tickSeq++
}

// Level1 returns the current Level1 market data snapshot.
func (md *MarketData) Level1(ob *OrderBook) *Level1Data {
	md.mu.RLock()
	defer md.mu.RUnlock()

	bidPrice, bidQty := ob.BestBid()
	askPrice, askQty := ob.BestAsk()

	l1 := &Level1Data{
		BestBidPrice:  bidPrice,
		BestBidQty:    bidQty,
		BestAskPrice:  askPrice,
		BestAskQty:    askQty,
		LastPrice:     md.lastPrice,
		LastQty:       md.lastQty,
		High24h:       md.high24h,
		Low24h:        md.low24h,
		Volume24h:     md.volume24h,
		TradeCount24h: md.tradeCount24h,
		OpenPrice24h:  md.openPrice24h,
		UpdatedAt:     time.Now(),
	}

	if bidPrice > 0 && askPrice > 0 {
		l1.Spread = askPrice - bidPrice
	}

	return l1
}

// RecentTicks returns the most recent N tick records.
func (md *MarketData) RecentTicks(n int) []*TickRecord {
	md.mu.RLock()
	defer md.mu.RUnlock()

	if n > md.tickSize {
		n = md.tickSize
	}
	if n > md.tickIdx {
		n = md.tickIdx
	}

	result := make([]*TickRecord, n)
	for i := 0; i < n; i++ {
		pos := (md.tickIdx - n + i) % md.tickSize
		result[i] = md.ticks[pos]
	}
	return result
}

// TickCount returns total number of ticks recorded.
func (md *MarketData) TickCount() uint64 {
	md.mu.RLock()
	defer md.mu.RUnlock()
	return md.tickSeq
}

// Reset24h resets the 24-hour rolling statistics.
func (md *MarketData) Reset24h() {
	md.mu.Lock()
	defer md.mu.Unlock()

	md.high24h = 0
	md.low24h = 0
	md.volume24h = 0
	md.tradeCount24h = 0
	md.openPrice24h = 0
	md.openSet = false
}

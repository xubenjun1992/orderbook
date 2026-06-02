package orderbook

import (
	"sync"
	"time"
)

// ─── MarketData ─────────────────────────────────────────────────────────────

// MarketData tracks Level1, Level2, tick-by-tick, K-line, and VWAP.
type MarketData struct {
	mu sync.RWMutex

	// Rolling 24h trade log for true 24h window stats.
	trades24h []timedTrade // time-sorted ring buffer for 24h eviction

	// 24h aggregates.
	lastPrice     float64
	lastQty       float64
	high24h       float64
	low24h        float64
	volume24h     float64
	tradeCount24h int
	openPrice24h  float64
	vwapVolume    float64 // volume * price accumulator for VWAP

	// Tick-by-tick ring buffer.
	ticks   []*TickRecord
	tickIdx int
	tickCap int

	// K-line engine: one ring buffer per interval.
	klines map[KlineInterval]*klineBucket
}

type timedTrade struct {
	price    float64
	quantity float64
	ts       time.Time
}

// ─── K-line Bucket ──────────────────────────────────────────────────────────

type klineBucket struct {
	interval time.Duration
	candles  []*OHLCV     // ring buffer
	head     int          // write position
	count    int          // total candles ever written
	capacity int          // ring buffer size
}

func (kb *klineBucket) currentCandle(now time.Time) *OHLCV {
	if kb.count == 0 {
		return nil
	}
	idx := (kb.head - 1 + kb.capacity) % kb.capacity
	cur := kb.candles[idx]
	if cur == nil {
		return nil
	}
	// Check if current candle is still active.
	if now.Before(cur.CloseTime) {
		return cur
	}
	return nil
}

func (kb *klineBucket) advance(now time.Time) *OHLCV {
	// Align time to interval boundary.
	aligned := now.Truncate(kb.interval)

	idx := kb.head % kb.capacity
	if kb.candles[idx] == nil {
		kb.candles[idx] = &OHLCV{}
	}

	candle := kb.candles[idx]
	candle.OpenTime = aligned
	candle.CloseTime = aligned.Add(kb.interval)
	candle.Open = 0
	candle.High = 0
	candle.Low = 0
	candle.Close = 0
	candle.Volume = 0
	candle.Trades = 0

	kb.head = (kb.head + 1) % kb.capacity
	kb.count++
	return candle
}

func (kb *klineBucket) getCurrentOrAdvance(now time.Time) *OHLCV {
	cur := kb.currentCandle(now)
	if cur != nil {
		return cur
	}
	return kb.advance(now)
}

func (kb *klineBucket) recent(n int) []*OHLCV {
	if n <= 0 {
		n = kb.capacity
	}
	total := kb.count
	if total > kb.capacity {
		total = kb.capacity
	}
	if n > total {
		n = total
	}

	result := make([]*OHLCV, 0, n)
	for i := n - 1; i >= 0; i-- {
		// Start from newest, go backwards.
		idx := (kb.head - 1 - i + kb.capacity*2) % kb.capacity
		if c := kb.candles[idx]; c != nil && c.Open > 0 {
			result = append(result, c)
		}
	}
	return result
}

// ─── Constructor ────────────────────────────────────────────────────────────

// NewMarketData creates a MarketData tracker with default capacities.
func NewMarketData() *MarketData {
	return NewMarketDataWithCap(100000, 500) // 100k ticks, 500 candles per interval
}

// NewMarketDataWithCap creates a MarketData with custom capacities.
func NewMarketDataWithCap(tickCap, candleCap int) *MarketData {
	intervals := []KlineInterval{Kline1m, Kline5m, Kline15m, Kline30m, Kline1h, Kline4h, Kline1d}
	klines := make(map[KlineInterval]*klineBucket, len(intervals))
	for _, iv := range intervals {
		d := parseIntervalDuration(iv)
		klines[iv] = &klineBucket{
			interval: d,
			candles:  make([]*OHLCV, candleCap),
			capacity: candleCap,
		}
	}
	return &MarketData{
		trades24h: make([]timedTrade, 0, 65536),
		ticks:     make([]*TickRecord, tickCap),
		tickCap:   tickCap,
		klines:    klines,
	}
}

// ─── Trade Recording ────────────────────────────────────────────────────────

// RecordTrade updates all market data with a new trade.
func (md *MarketData) RecordTrade(trade *Trade) {
	md.mu.Lock()
	defer md.mu.Unlock()

	now := trade.Timestamp
	if now.IsZero() {
		now = time.Now()
	}
	price := trade.Price
	qty := trade.Quantity

	// —— Rolling 24h window ——
	cutoff := now.Add(-24 * time.Hour)
	md.evict24h(cutoff)

	md.trades24h = append(md.trades24h, timedTrade{price: price, quantity: qty, ts: now})

	if md.openPrice24h == 0 || len(md.trades24h) == 1 {
		md.openPrice24h = price
		md.high24h = price
		md.low24h = price
	} else {
		if price > md.high24h {
			md.high24h = price
		}
		if price < md.low24h {
			md.low24h = price
		}
	}
	md.lastPrice = price
	md.lastQty = qty
	md.volume24h += qty
	md.tradeCount24h++
	md.vwapVolume += price * qty

	// —— Tick record ——
	tick := &TickRecord{
		ID:        NewTickID(),
		Price:     price,
		Quantity:  qty,
		TakerSide: trade.TakerSide,
		Timestamp: now,
	}
	md.ticks[md.tickIdx%md.tickCap] = tick
	md.tickIdx++

	// —— K-line updates ——
	for _, kb := range md.klines {
		candle := kb.getCurrentOrAdvance(now)
		if candle.Open == 0 {
			candle.Open = price
			candle.High = price
			candle.Low = price
			candle.Close = price
		} else {
			if price > candle.High {
				candle.High = price
			}
			if price < candle.Low {
				candle.Low = price
			}
			candle.Close = price
		}
		candle.Volume += qty
		candle.Trades++
	}
}

// evict24h removes trades older than cutoff (caller holds write lock).
func (md *MarketData) evict24h(cutoff time.Time) {
	// Recalculate 24h stats from remaining trades.
	var i int
	for i < len(md.trades24h) && md.trades24h[i].ts.Before(cutoff) {
		t := md.trades24h[i]
		md.volume24h -= t.quantity
		md.vwapVolume -= t.price * t.quantity
		md.tradeCount24h--
		i++
	}
	if i > 0 {
		md.trades24h = md.trades24h[i:]
		// Recalculate high/low/open from remaining.
		if len(md.trades24h) > 0 {
			md.openPrice24h = md.trades24h[0].price
			md.high24h = md.trades24h[0].price
			md.low24h = md.trades24h[0].price
			for _, tt := range md.trades24h {
				if tt.price > md.high24h {
					md.high24h = tt.price
				}
				if tt.price < md.low24h {
					md.low24h = tt.price
				}
			}
		} else {
			md.openPrice24h = 0
			md.high24h = 0
			md.low24h = 0
		}
	}
}

// ─── Level1 ─────────────────────────────────────────────────────────────────

// Level1 returns the current Level1 market data with true rolling 24h stats.
func (md *MarketData) Level1(ob *OrderBook) *Level1Data {
	md.mu.RLock()
	defer md.mu.RUnlock()

	// 24h eviction happens on each RecordTrade call.
	// Read under RLock uses the aggregated values.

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

	if md.volume24h > 0 {
		l1.VWAP = md.vwapVolume / md.volume24h
	}
	if bidPrice > 0 && askPrice > 0 {
		l1.Spread = askPrice - bidPrice
	}
	return l1
}

// ─── Ticks ──────────────────────────────────────────────────────────────────

// RecentTicks returns the most recent N tick records.
func (md *MarketData) RecentTicks(n int) []*TickRecord {
	md.mu.RLock()
	defer md.mu.RUnlock()
	return md.recentTicksLocked(n)
}

func (md *MarketData) recentTicksLocked(n int) []*TickRecord {
	total := md.tickIdx
	if total > md.tickCap {
		total = md.tickCap
	}
	if n > total {
		n = total
	}
	result := make([]*TickRecord, n)
	for i := 0; i < n; i++ {
		pos := (md.tickIdx - n + i) % md.tickCap
		if pos < 0 {
			pos += md.tickCap
		}
		result[i] = md.ticks[pos]
	}
	return result
}

// ─── K-line (OHLCV) ────────────────────────────────────────────────────────

// GetKlines returns recent K-line candles for the given interval.
func (md *MarketData) GetKlines(interval KlineInterval, limit int) []*OHLCV {
	md.mu.RLock()
	defer md.mu.RUnlock()

	kb, ok := md.klines[interval]
	if !ok {
		return nil
	}
	return kb.recent(limit)
}

// SupportedKlineIntervals returns all available K-line intervals.
func SupportedKlineIntervals() []KlineInterval {
	return []KlineInterval{Kline1m, Kline5m, Kline15m, Kline30m, Kline1h, Kline4h, Kline1d}
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func parseIntervalDuration(iv KlineInterval) time.Duration {
	switch iv {
	case Kline1m:
		return time.Minute
	case Kline5m:
		return 5 * time.Minute
	case Kline15m:
		return 15 * time.Minute
	case Kline30m:
		return 30 * time.Minute
	case Kline1h:
		return time.Hour
	case Kline4h:
		return 4 * time.Hour
	case Kline1d:
		return 24 * time.Hour
	default:
		return time.Hour
	}
}

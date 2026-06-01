package orderbook

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// priceLevel holds all orders at a given price, maintained as a FIFO queue.
type priceLevel struct {
	price  float64
	orders []*Order
}

// popFront removes and returns the first active order. Returns nil if empty.
func (pl *priceLevel) popFront() *Order {
	for len(pl.orders) > 0 {
		o := pl.orders[0]
		pl.orders = pl.orders[1:]
		if o.Remaining() > 0 && o.Status != Cancelled && o.Status != Rejected {
			return o
		}
	}
	return nil
}

// totalQuantity sums remaining quantity at this level.
func (pl *priceLevel) totalQuantity() float64 {
	var t float64
	for _, o := range pl.orders {
		if o.Status == Open || o.Status == PartiallyFilled {
			t += o.Remaining()
		}
	}
	return t
}

// activeOrders returns count of non-terminal orders at this level.
func (pl *priceLevel) activeOrders() int {
	n := 0
	for _, o := range pl.orders {
		if o.Status == Open || o.Status == PartiallyFilled {
			n++
		}
	}
	return n
}

// isEmpty returns true when no active orders remain.
func (pl *priceLevel) isEmpty() bool {
	for _, o := range pl.orders {
		if o.Remaining() > 0 && o.Status != Cancelled && o.Status != Rejected {
			return false
		}
	}
	return true
}

// OrderBook maintains sorted bid/ask price levels with an index for O(1) lookup.
// All public methods are safe for concurrent use.
type OrderBook struct {
	mu       sync.RWMutex
	bids     []*priceLevel           // descending by price
	asks     []*priceLevel           // ascending by price
	bidIndex map[float64]*priceLevel // O(1) price → level
	askIndex map[float64]*priceLevel

	lastPrice  float64
	indexer    *Indexer
	marketData *MarketData
	risk       *RiskController
	balance    *BalanceManager // optional balance + leverage tracking
}

// NewOrderBook creates a new OrderBook with default components.
func NewOrderBook() *OrderBook {
	return NewOrderBookWithConfig(DefaultRiskConfig())
}

// NewOrderBookWithConfig creates an OrderBook with custom risk settings.
func NewOrderBookWithConfig(rc RiskConfig) *OrderBook {
	return &OrderBook{
		bids:       make([]*priceLevel, 0),
		asks:       make([]*priceLevel, 0),
		bidIndex:   make(map[float64]*priceLevel),
		askIndex:   make(map[float64]*priceLevel),
		indexer:    NewIndexer(),
		marketData: NewMarketData(),
		risk:       NewRiskController(rc),
	}
}

// Indexer returns the associated indexer.
func (ob *OrderBook) Indexer() *Indexer { return ob.indexer }

// MarketData returns the market data tracker.
func (ob *OrderBook) MarketData() *MarketData { return ob.marketData }

// RiskController returns the risk controller.
func (ob *OrderBook) RiskController() *RiskController { return ob.risk }

// SetBalanceManager configures the balance/leverage tracking layer.
func (ob *OrderBook) SetBalanceManager(bm *BalanceManager) { ob.balance = bm }

// BalanceManager returns the balance manager (may be nil).
func (ob *OrderBook) BalanceManager() *BalanceManager { return ob.balance }

// ─── Price Level Operations ──────────────────────────────────────────────

// getOrCreateBidLevel finds or creates a bid price level.
func (ob *OrderBook) getOrCreateBidLevel(price float64) *priceLevel {
	if pl, ok := ob.bidIndex[price]; ok {
		return pl
	}
	pl := &priceLevel{price: price, orders: make([]*Order, 0)}
	ob.bidIndex[price] = pl
	// Insert maintaining descending order.
	idx := sort.Search(len(ob.bids), func(i int) bool { return ob.bids[i].price <= price })
	ob.bids = append(ob.bids, nil)
	copy(ob.bids[idx+1:], ob.bids[idx:])
	ob.bids[idx] = pl
	return pl
}

// getOrCreateAskLevel finds or creates an ask price level.
func (ob *OrderBook) getOrCreateAskLevel(price float64) *priceLevel {
	if pl, ok := ob.askIndex[price]; ok {
		return pl
	}
	pl := &priceLevel{price: price, orders: make([]*Order, 0)}
	ob.askIndex[price] = pl
	// Insert maintaining ascending order.
	idx := sort.Search(len(ob.asks), func(i int) bool { return ob.asks[i].price >= price })
	ob.asks = append(ob.asks, nil)
	copy(ob.asks[idx+1:], ob.asks[idx:])
	ob.asks[idx] = pl
	return pl
}

// removeBidLevel removes a bid price level by index.
func (ob *OrderBook) removeBidLevel(idx int) {
	pl := ob.bids[idx]
	delete(ob.bidIndex, pl.price)
	ob.bids = append(ob.bids[:idx], ob.bids[idx+1:]...)
}

// removeAskLevel removes an ask price level by index.
func (ob *OrderBook) removeAskLevel(idx int) {
	pl := ob.asks[idx]
	delete(ob.askIndex, pl.price)
	ob.asks = append(ob.asks[:idx], ob.asks[idx+1:]...)
}

// removeBidLevelByPrice removes a bid price level by price.
func (ob *OrderBook) removeBidLevelByPrice(price float64) {
	pl, ok := ob.bidIndex[price]
	if !ok {
		return
	}
	for i, p := range ob.bids {
		if p == pl {
			ob.removeBidLevel(i)
			return
		}
	}
}

// removeAskLevelByPrice removes an ask price level by price.
func (ob *OrderBook) removeAskLevelByPrice(price float64) {
	pl, ok := ob.askIndex[price]
	if !ok {
		return
	}
	for i, p := range ob.asks {
		if p == pl {
			ob.removeAskLevel(i)
			return
		}
	}
}

// ─── Core Operations ─────────────────────────────────────────────────────

// PlaceOrder validates, matches, and commits an order atomically.
//
// Transaction guarantee: the order is indexed ONLY after successful matching.
// If matching panics, the panic is recovered, the taker order is marked Rejected,
// and no trades are recorded. Maker orders that were partially modified during
// a panicked match are left in an indeterminate state and the book should be
// rebuilt from WAL — this is acceptable because a panic represents a bug,
// not a normal operational failure.
func (ob *OrderBook) PlaceOrder(order *Order) (trades []*Trade, err error) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	// ── Phase 1: Validation (no side effects on book state) ──────────

	if err := ob.risk.CheckOrder(order, ob.lastPrice); err != nil {
		order.Status = Rejected
		order.UpdatedAt = time.Now()
		ob.indexer.RecordOrder(order)
		return nil, err
	}

	if order.ClientOrderID != "" {
		if existing := ob.indexer.GetOrderByClientID(order.ClientOrderID); existing != nil {
			order.Status = Rejected
			order.UpdatedAt = time.Now()
			ob.indexer.RecordOrder(order)
			return nil, fmt.Errorf("duplicate ClientOrderID: %s", order.ClientOrderID)
		}
	}

	if order.Quantity <= 0 {
		order.Status = Rejected
		order.UpdatedAt = time.Now()
		ob.indexer.RecordOrder(order)
		return nil, fmt.Errorf("quantity must be positive, got %.4f", order.Quantity)
	}
	if order.Type == Limit && order.Price <= 0 {
		order.Status = Rejected
		order.UpdatedAt = time.Now()
		ob.indexer.RecordOrder(order)
		return nil, fmt.Errorf("limit order must have positive price, got %.4f", order.Price)
	}

	// ── Phase 1b: Balance + Leverage (freeze assets BEFORE matching) ──
	if ob.balance != nil {
		if err := ob.balance.CheckOrderBalance(order, "USDT", ob.lastPrice); err != nil {
			order.Status = Rejected
			order.UpdatedAt = time.Now()
			ob.indexer.RecordOrder(order)
			return nil, err
		}
		if err := ob.balance.CheckLeverage(order.UserID); err != nil {
			if order.Side == Buy {
				ob.balance.Unfreeze(order.UserID, "USDT", order.Price*order.Quantity)
			} else {
				ob.balance.Unfreeze(order.UserID, "BASE", order.Quantity)
			}
			order.Status = Rejected
			order.UpdatedAt = time.Now()
			ob.indexer.RecordOrder(order)
			return nil, err
		}
	}

	// ── Phase 2: Matching (modifies book state; panic is recovered) ──

	defer func() {
		if r := recover(); r != nil {
			if ob.balance != nil {
				if order.Side == Buy {
					ob.balance.Unfreeze(order.UserID, "USDT", order.Price*order.Quantity)
				} else {
					ob.balance.Unfreeze(order.UserID, "BASE", order.Quantity)
				}
			}
			order.Status = Rejected
			order.UpdatedAt = time.Now()
			ob.indexer.RecordOrder(order)
			trades = nil
			err = fmt.Errorf("matching panic: %v", r)
		}
	}()

	switch {
	case order.Type == Market:
		trades = ob.matchMarket(order)
	case order.TimeInForce == FOK:
		trades = ob.matchFOK(order)
	case order.TimeInForce == IOC:
		trades = ob.matchIOC(order)
	default: // GTC limit (including Post-Only)
		trades = ob.matchGTC(order)
	}

	// ── Phase 3: Commit (record + transfer assets) ─────────────────────

	ob.indexer.RecordOrder(order)
	for _, t := range trades {
		ob.indexer.RecordTrade(t)
		ob.marketData.RecordTrade(t)
		if t.Price > 0 {
			ob.lastPrice = t.Price
		}
		// Transfer assets between counterparties.
		if ob.balance != nil {
			taker := ob.indexer.GetOrder(t.TakerOrderID)
			maker := ob.indexer.GetOrder(t.MakerOrderID)
			if taker != nil && maker != nil {
				ob.balance.Transfer(taker, maker, t.Price, t.Quantity, "BASE", "USDT")
			}
		}
	}
	// Unfreeze remaining for IOC/FOK/rejected orders.
	if ob.balance != nil && order.Remaining() > 0 && order.Status != Cancelled && order.Status != Rejected {
		if order.Status == Filled || order.Status == PartiallyFilled || order.TimeInForce == IOC {
			if order.Side == Buy {
				ob.balance.Unfreeze(order.UserID, "USDT", order.Remaining()*order.Price)
			} else {
				ob.balance.Unfreeze(order.UserID, "BASE", order.Remaining())
			}
		}
	}

	order.UpdatedAt = time.Now()
	return trades, nil
}

// CancelOrder removes a resting limit order from the book.
func (ob *OrderBook) CancelOrder(orderID string) error {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	order := ob.indexer.GetOrder(orderID)
	if order == nil {
		return fmt.Errorf("order %s not found", orderID)
	}
	if order.Status == Filled {
		return fmt.Errorf("order %s already filled", orderID)
	}
	if order.Status == Cancelled {
		return fmt.Errorf("order %s already cancelled", orderID)
	}
	if order.Status == Rejected {
		return fmt.Errorf("order %s was rejected", orderID)
	}
	if order.Type == Market {
		return fmt.Errorf("cannot cancel market order %s", orderID)
	}

	order.Status = Cancelled
	order.UpdatedAt = time.Now()

	// Unfreeze remaining balance.
	if ob.balance != nil {
		if order.Side == Buy {
			ob.balance.Unfreeze(order.UserID, "USDT", order.Remaining()*order.Price)
		} else {
			ob.balance.Unfreeze(order.UserID, "BASE", order.Remaining())
		}
	}

	// Remove from price index if the level is now empty.
	if order.Side == Buy {
		if pl, ok := ob.bidIndex[order.Price]; ok && pl.isEmpty() {
			ob.removeBidLevelByPrice(order.Price)
		}
	} else {
		if pl, ok := ob.askIndex[order.Price]; ok && pl.isEmpty() {
			ob.removeAskLevelByPrice(order.Price)
		}
	}

	return nil
}

// ─── Query Methods ───────────────────────────────────────────────────────

// BestBid returns the highest bid price and total quantity.
func (ob *OrderBook) BestBid() (price, quantity float64) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.bids) == 0 {
		return 0, 0
	}
	pl := ob.bids[0]
	return pl.price, pl.totalQuantity()
}

// BestAsk returns the lowest ask price and total quantity.
func (ob *OrderBook) BestAsk() (price, quantity float64) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if len(ob.asks) == 0 {
		return 0, 0
	}
	pl := ob.asks[0]
	return pl.price, pl.totalQuantity()
}

// Spread returns best ask - best bid.
func (ob *OrderBook) Spread() float64 {
	bid, _ := ob.BestBid()
	ask, _ := ob.BestAsk()
	if bid == 0 || ask == 0 {
		return 0
	}
	return ask - bid
}

// LastPrice returns the most recent trade price.
func (ob *OrderBook) LastPrice() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.lastPrice
}

// Snapshot returns a point-in-time depth view up to the specified levels.
func (ob *OrderBook) Snapshot(depth int) *OrderBookSnapshot {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	snap := &OrderBookSnapshot{
		Bids:      make([]PriceLevelSnapshot, 0, min(depth, len(ob.bids))),
		Asks:      make([]PriceLevelSnapshot, 0, min(depth, len(ob.asks))),
		Timestamp: time.Now(),
	}

	for i := 0; i < len(ob.bids) && i < depth; i++ {
		if ob.bids[i].isEmpty() {
			continue
		}
		snap.Bids = append(snap.Bids, PriceLevelSnapshot{
			Price:    ob.bids[i].price,
			Quantity: ob.bids[i].totalQuantity(),
			Orders:   ob.bids[i].activeOrders(),
		})
	}

	for i := 0; i < len(ob.asks) && i < depth; i++ {
		if ob.asks[i].isEmpty() {
			continue
		}
		snap.Asks = append(snap.Asks, PriceLevelSnapshot{
			Price:    ob.asks[i].price,
			Quantity: ob.asks[i].totalQuantity(),
			Orders:   ob.asks[i].activeOrders(),
		})
	}

	return snap
}

// ─── Internal: Add resting order to book ─────────────────────────────────

// addToBook places remaining quantity onto the order book.
func (ob *OrderBook) addToBook(order *Order) {
	if order.Type != Limit || order.Remaining() <= 0 {
		return
	}

	var level *priceLevel
	if order.Side == Buy {
		level = ob.getOrCreateBidLevel(order.Price)
	} else {
		level = ob.getOrCreateAskLevel(order.Price)
	}
	level.orders = append(level.orders, order)
}

// ─── Internal: Can-fill check for FOK ────────────────────────────────────

// canFullyFill checks whether the order can be completely filled at current market.
func (ob *OrderBook) canFullyFill(order *Order) bool {
	remaining := order.Quantity
	if order.Side == Buy {
		for _, pl := range ob.asks {
			if order.Type == Limit && pl.price > order.Price {
				break
			}
			for _, maker := range pl.orders {
				if maker.Remaining() <= 0 {
					continue
				}
				remaining -= maker.Remaining()
				if remaining <= 0 {
					return true
				}
			}
		}
	} else {
		for _, pl := range ob.bids {
			if order.Type == Limit && pl.price < order.Price {
				break
			}
			for _, maker := range pl.orders {
				if maker.Remaining() <= 0 {
					continue
				}
				remaining -= maker.Remaining()
				if remaining <= 0 {
					return true
				}
			}
		}
	}
	return remaining <= 0
}

// canMatch checks if a Post-Only order would cross the spread (i.e., would take liquidity).
func (ob *OrderBook) canMatch(order *Order) bool {
	if order.Side == Buy {
		if len(ob.asks) == 0 {
			return false
		}
		return ob.asks[0].price <= order.Price
	}
	if len(ob.bids) == 0 {
		return false
	}
	return ob.bids[0].price >= order.Price
}

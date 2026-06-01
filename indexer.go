package orderbook

import (
	"sync"
	"time"
)

// Indexer provides efficient multi-dimensional order and trade queries.
type Indexer struct {
	mu           sync.RWMutex
	orders       map[string]*Order   // orderID → Order
	clientOrders map[string]*Order   // clientOrderID → Order (idempotency)
	trades       []*Trade
	userOrders   map[string][]*Order // userID → orders
}

// NewIndexer creates a new Indexer.
func NewIndexer() *Indexer {
	return &Indexer{
		orders:       make(map[string]*Order),
		clientOrders: make(map[string]*Order),
		trades:       make([]*Trade, 0),
		userOrders:   make(map[string][]*Order),
	}
}

// RecordOrder indexes an order by both system ID and client ID.
func (idx *Indexer) RecordOrder(order *Order) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	idx.orders[order.ID] = order
	if order.ClientOrderID != "" {
		idx.clientOrders[order.ClientOrderID] = order
	}
	idx.userOrders[order.UserID] = append(idx.userOrders[order.UserID], order)
}

// RecordTrade indexes a trade.
func (idx *Indexer) RecordTrade(trade *Trade) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	idx.trades = append(idx.trades, trade)
}

// GetOrder retrieves an order by system ID.
func (idx *Indexer) GetOrder(orderID string) *Order {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.orders[orderID]
}

// GetOrderByClientID retrieves an order by client-supplied ID.
func (idx *Indexer) GetOrderByClientID(clientOrderID string) *Order {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.clientOrders[clientOrderID]
}

// GetUserOrders returns all orders placed by a user.
func (idx *Indexer) GetUserOrders(userID string) []*Order {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	orders := idx.userOrders[userID]
	if orders == nil {
		return []*Order{}
	}
	result := make([]*Order, len(orders))
	copy(result, orders)
	return result
}

// GetTrades returns all trades within the given time range.
// Both zero means unfiltered.
func (idx *Indexer) GetTrades(from, to time.Time) []*Trade {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if from.IsZero() && to.IsZero() {
		result := make([]*Trade, len(idx.trades))
		copy(result, idx.trades)
		return result
	}

	var result []*Trade
	for _, t := range idx.trades {
		if !from.IsZero() && t.Timestamp.Before(from) {
			continue
		}
		if !to.IsZero() && t.Timestamp.After(to) {
			continue
		}
		result = append(result, t)
	}
	return result
}

// GetUserTrades returns all trades involving a user's orders.
func (idx *Indexer) GetUserTrades(userID string) []*Trade {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	userOrderIDs := make(map[string]bool)
	for _, o := range idx.userOrders[userID] {
		userOrderIDs[o.ID] = true
	}

	var result []*Trade
	for _, t := range idx.trades {
		if userOrderIDs[t.TakerOrderID] || userOrderIDs[t.MakerOrderID] {
			result = append(result, t)
		}
	}
	return result
}

// GetOrdersByStatus returns all orders with the given status.
func (idx *Indexer) GetOrdersByStatus(status OrderStatus) []*Order {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	var result []*Order
	for _, o := range idx.orders {
		if o.Status == status {
			result = append(result, o)
		}
	}
	return result
}

// GetOrdersBySide returns all orders on a given side.
func (idx *Indexer) GetOrdersBySide(side OrderSide) []*Order {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	var result []*Order
	for _, o := range idx.orders {
		if o.Side == side {
			result = append(result, o)
		}
	}
	return result
}

// TotalOrders returns the count of all orders.
func (idx *Indexer) TotalOrders() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.orders)
}

// TotalTrades returns the count of all trades.
func (idx *Indexer) TotalTrades() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.trades)
}

// AllOrders returns a copy of all orders.
func (idx *Indexer) AllOrders() []*Order {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	result := make([]*Order, 0, len(idx.orders))
	for _, o := range idx.orders {
		result = append(result, o)
	}
	return result
}

// AllTrades returns a copy of all trades.
func (idx *Indexer) AllTrades() []*Trade {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	result := make([]*Trade, len(idx.trades))
	copy(result, idx.trades)
	return result
}

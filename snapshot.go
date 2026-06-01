package orderbook

import (
	"encoding/json"
	"fmt"
	"os"
)

// ─── Full-State Snapshot ───────────────────────────────────────────────────

// FullSnapshot is a complete serializable state of the order book.
// Used for fast recovery: load snapshot, then replay only incremental WAL.
type FullSnapshot struct {
	SeqNum    uint64            `json:"seq_num"`    // WAL sequence number at snapshot time
	Orders    []*Order          `json:"orders"`     // all known orders
	Trades    []*Trade          `json:"trades"`     // all trades
	LastPrice float64           `json:"last_price"`
	High24h   float64           `json:"high_24h"`
	Low24h    float64           `json:"low_24h"`
	Volume24h float64           `json:"volume_24h"`
	TradeCnt  int               `json:"trade_count_24h"`
	OpenPrice float64           `json:"open_price_24h"`
	OpenSet   bool              `json:"open_set"`
}

// SaveSnapshot writes a full-state snapshot to disk.
func SaveSnapshot(path string, ob *OrderBook, seqNum uint64) error {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	ob.marketData.mu.RLock()
	defer ob.marketData.mu.RUnlock()

	snap := &FullSnapshot{
		SeqNum:    seqNum,
		Orders:    ob.indexer.AllOrders(),
		Trades:    ob.indexer.AllTrades(),
		LastPrice: ob.lastPrice,
		High24h:   ob.marketData.high24h,
		Low24h:    ob.marketData.low24h,
		Volume24h: ob.marketData.volume24h,
		TradeCnt:  ob.marketData.tradeCount24h,
		OpenPrice: ob.marketData.openPrice24h,
		OpenSet:   ob.marketData.openSet,
	}

	// Write to temp file + atomic rename.
	tmpPath := path + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("snapshot create: %w", err)
	}

	encoder := json.NewEncoder(f)
	if err := encoder.Encode(snap); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("snapshot encode: %w", err)
	}
	f.Close()

	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("snapshot rename: %w", err)
	}
	return nil
}

// LoadSnapshot restores the order book state from a snapshot file.
// Returns the WAL sequence number the snapshot was taken at.
func LoadSnapshot(path string, ob *OrderBook) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	var snap FullSnapshot
	if err := json.NewDecoder(f).Decode(&snap); err != nil {
		return 0, fmt.Errorf("snapshot decode: %w", err)
	}

	ob.mu.Lock()
	defer ob.mu.Unlock()

	// Restore orders and rebuild book state.
	for _, order := range snap.Orders {
		ob.indexer.RecordOrder(order)
		// Re-add open/partially-filled limit orders to the price levels.
		if order.Type == Limit && (order.Status == Open || order.Status == PartiallyFilled) {
			ob.addToBook(order)
		}
	}

	// Restore trades.
	for _, trade := range snap.Trades {
		ob.indexer.RecordTrade(trade)
	}

	// Restore market data.
	ob.lastPrice = snap.LastPrice
	ob.marketData.mu.Lock()
	ob.marketData.high24h = snap.High24h
	ob.marketData.low24h = snap.Low24h
	ob.marketData.volume24h = snap.Volume24h
	ob.marketData.tradeCount24h = snap.TradeCnt
	ob.marketData.openPrice24h = snap.OpenPrice
	ob.marketData.openSet = snap.OpenSet
	ob.marketData.mu.Unlock()

	return snap.SeqNum, nil
}

package orderbook

import (
	"fmt"
	"log"
	"sync"
)

// Engine is an event-driven matching engine.
// All commands are processed sequentially by a single goroutine,
// guaranteeing deterministic, race-free order matching.
type Engine struct {
	ob     *OrderBook
	cmds   chan Command
	stopCh chan struct{}
	wg     sync.WaitGroup
	wal    *WAL
	settler OnChainSettler // optional on-chain settlement

	cmdProcessed uint64
}

// NewEngine creates a new Engine with the given OrderBook.
// If walPath is non-empty, WAL persistence is enabled.
func NewEngine(ob *OrderBook, walPath string) (*Engine, error) {
	e := &Engine{
		ob:     ob,
		cmds:   make(chan Command, 65536),
		stopCh: make(chan struct{}),
	}

	if walPath != "" {
		wal, err := NewWAL(walPath)
		if err != nil {
			return nil, err
		}
		e.wal = wal
	}

	return e, nil
}

// Run starts the engine's event loop. Blocks until Stop is called.
func (e *Engine) Run() {
	e.wg.Add(1)
	defer e.wg.Done()

	log.Println("[engine] started")
	for {
		select {
		case cmd := <-e.cmds:
			e.process(cmd)
			e.cmdProcessed++
		case <-e.stopCh:
			log.Println("[engine] stopped")
			return
		}
	}
}

// Stop gracefully shuts down the engine.
func (e *Engine) Stop() {
	close(e.stopCh)
	e.wg.Wait()
	if e.wal != nil {
		e.wal.Close()
	}
}

// PlaceOrder submits an order to the matching engine.
// Safe for concurrent use.
func (e *Engine) PlaceOrder(order *Order) ([]*Trade, error) {
	respCh := make(chan Response, 1)
	e.cmds <- Command{
		Type:   CmdPlaceOrder,
		Order:  order,
		RespCh: respCh,
	}
	resp := <-respCh
	return resp.Trades, resp.Error
}

// CancelOrder cancels a resting order.
func (e *Engine) CancelOrder(orderID string) error {
	respCh := make(chan Response, 1)
	e.cmds <- Command{
		Type:    CmdCancelOrder,
		OrderID: orderID,
		RespCh:  respCh,
	}
	resp := <-respCh
	return resp.Error
}

// GetSnapshot returns an order book depth snapshot.
func (e *Engine) GetSnapshot(depth int) *OrderBookSnapshot {
	respCh := make(chan Response, 1)
	e.cmds <- Command{
		Type:   CmdGetSnapshot,
		Depth:  depth,
		RespCh: respCh,
	}
	resp := <-respCh
	return resp.Snapshot
}

// GetLevel1 returns the current Level1 market data.
func (e *Engine) GetLevel1() *Level1Data {
	respCh := make(chan Response, 1)
	e.cmds <- Command{
		Type:   CmdGetLevel1,
		RespCh: respCh,
	}
	resp := <-respCh
	return resp.Level1
}

// SetSettler configures the on-chain settlement layer.
// May be nil to disable settlement.
func (e *Engine) SetSettler(s OnChainSettler) { e.settler = s }

// Settler returns the current on-chain settler (may be nil).
func (e *Engine) Settler() OnChainSettler { return e.settler }

// WAL returns the WAL writer (may be nil).
func (e *Engine) WAL() *WAL { return e.wal }

// OrderBook returns the underlying order book.
func (e *Engine) OrderBook() *OrderBook { return e.ob }

// process handles a single command from the queue.
func (e *Engine) process(cmd Command) {
	switch cmd.Type {
	case CmdPlaceOrder:
		trades, err := e.ob.PlaceOrder(cmd.Order)

		// Write to WAL BEFORE responding: if WAL fails, the client
		// must be told the order was not durably persisted.
		if e.wal != nil && err == nil {
			if walErr := e.wal.LogOrderAccepted(cmd.Order); walErr != nil {
				err = fmt.Errorf("WAL write failed: %w", walErr)
			}
			for _, t := range trades {
				if walErr := e.wal.LogTrade(t); walErr != nil && err == nil {
					err = fmt.Errorf("WAL write failed: %w", walErr)
				}
			}
		}

		// On-chain settlement: record trades after WAL persistence.
		// Settlement failure is logged but does NOT rollback — the trade
		// is valid off-chain; settlement retries asynchronously.
		if e.settler != nil && err == nil && len(trades) > 0 {
			txHash, settleErr := e.settler.SettleBatch(trades)
			if settleErr != nil {
				log.Printf("[engine] settlement failed (will retry): %v", settleErr)
			} else {
				for _, t := range trades {
					t.SettlementTx = txHash
				}
			}
		}

		cmd.RespCh <- Response{Trades: trades, Error: err}

	case CmdCancelOrder:
		err := e.ob.CancelOrder(cmd.OrderID)

		if e.wal != nil && err == nil {
			if walErr := e.wal.LogOrderCancelled(cmd.OrderID); walErr != nil {
				err = fmt.Errorf("WAL write failed: %w", walErr)
			}
		}

		// On-chain settlement for order cancellation.
		if e.settler != nil && err == nil {
			if order := e.ob.Indexer().GetOrder(cmd.OrderID); order != nil {
				if _, settleErr := e.settler.SettleOrderStatus(order); settleErr != nil {
					log.Printf("[engine] settlement of cancel failed: %v", settleErr)
				}
			}
		}

		cmd.RespCh <- Response{Error: err}

	case CmdGetSnapshot:
		snap := e.ob.Snapshot(cmd.Depth)
		cmd.RespCh <- Response{Snapshot: snap}

	case CmdGetLevel1:
		l1 := e.ob.marketData.Level1(e.ob)
		cmd.RespCh <- Response{Level1: l1}
	}
}

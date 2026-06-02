package orderbook

import (
	"fmt"
	"log"
	"sync"
	"time"
)

// Engine is an event-driven matching engine.
// All commands are processed sequentially by a single goroutine,
// guaranteeing deterministic, race-free order matching.
type Engine struct {
	ob      *OrderBook
	cmds    chan Command
	stopCh  chan struct{}
	wg      sync.WaitGroup
	wal     *WAL
	settler OnChainSettler // optional on-chain settlement
	persist *PersistWorker // async database persistence (separate goroutine)

	snapshotInterval time.Duration
	cmdProcessed     uint64
}

// NewEngine creates a new Engine with the given OrderBook.
// If walPath is non-empty, WAL persistence is enabled.
func NewEngine(ob *OrderBook, walPath string) (*Engine, error) {
	e := &Engine{
		ob:               ob,
		cmds:             make(chan Command, 65536),
		stopCh:           make(chan struct{}),
		snapshotInterval: 5 * time.Minute, // default: snapshot every 5 min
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

// SetSnapshotInterval configures how often full-state snapshots are taken.
// Set to 0 to disable automatic snapshots.
func (e *Engine) SetSnapshotInterval(d time.Duration) { e.snapshotInterval = d }

// Run starts the engine's event loop. Blocks until Stop is called.
func (e *Engine) Run() {
	e.wg.Add(1)
	defer e.wg.Done()

	snapshotTicker := time.NewTicker(e.snapshotInterval)
	defer snapshotTicker.Stop()

	log.Println("[engine] started")
	for {
		select {
		case cmd := <-e.cmds:
			e.process(cmd)
			e.cmdProcessed++

		case <-snapshotTicker.C:
			if e.wal != nil {
				snapSeq := e.wal.SeqNum()
				snapPath := e.wal.Path() + ".snap"
				if err := SaveSnapshot(snapPath, e.ob, snapSeq); err != nil {
					log.Printf("[engine] snapshot failed: %v", err)
				} else {
					log.Printf("[engine] snapshot saved (seq=%d)", snapSeq)
				}
			}

		case <-e.stopCh:
			// Final snapshot before shutdown.
			if e.wal != nil {
				snapSeq := e.wal.SeqNum()
				snapPath := e.wal.Path() + ".snap"
				if err := SaveSnapshot(snapPath, e.ob, snapSeq); err != nil {
					log.Printf("[engine] final snapshot failed: %v", err)
				} else {
					log.Printf("[engine] final snapshot saved (seq=%d)", snapSeq)
				}
			}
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
	// Stop the async persister AFTER engine stops (no more events generated).
	if e.persist != nil {
		e.persist.Stop()
	}
}

// PlaceOrder submits an order to the matching engine. Safe for concurrent use.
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
func (e *Engine) SetSettler(s OnChainSettler) { e.settler = s }

// Settler returns the current on-chain settler (may be nil).
func (e *Engine) Settler() OnChainSettler { return e.settler }

// SetPersister configures the async database persistence layer.
// The persister runs in its own goroutine and does NOT block the engine.
func (e *Engine) SetPersister(pw *PersistWorker) { e.persist = pw }

// Persister returns the current persist worker (may be nil).
func (e *Engine) Persister() *PersistWorker { return e.persist }

// WAL returns the WAL writer (may be nil).
func (e *Engine) WAL() *WAL { return e.wal }

// OrderBook returns the underlying order book.
func (e *Engine) OrderBook() *OrderBook { return e.ob }

// ─── Process (single-threaded, serial command processing) ───────────────────

func (e *Engine) process(cmd Command) {
	switch cmd.Type {
	case CmdPlaceOrder:
		// ── Phase 1: WAL Intent (Write-Ahead: log BEFORE matching) ──────
		if e.wal != nil {
			if walErr := e.wal.LogOrderIntent(cmd.Order); walErr != nil {
				cmd.RespCh <- Response{Error: fmt.Errorf("WAL intent write failed: %w", walErr)}
				return
			}
		}

		// ── Phase 2: Match in memory ────────────────────────────────────
		trades, err := e.ob.PlaceOrder(cmd.Order)

		// ── Phase 3: WAL Result (log the outcome) ───────────────────────
		if e.wal != nil && err == nil {
			if walErr := e.wal.LogOrderResult(cmd.Order, trades); walErr != nil {
				// WAL write failed — this is serious.
				err = fmt.Errorf("WAL result write failed: %w", walErr)
			}
		}

		// ── Phase 4: On-chain settlement ────────────────────────────────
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

		// ── Phase 5: Async database persistence ─────────────────────────
		// Send to separate goroutine — does NOT block the engine.
		if e.persist != nil && err == nil {
			e.persist.Enqueue(&PersistEvent{Type: PersistOrderInsert, Order: cmd.Order})
			for _, t := range trades {
				e.persist.Enqueue(&PersistEvent{Type: PersistTradeInsert, Trade: t})
			}
		}

		cmd.RespCh <- Response{Trades: trades, Error: err}

	case CmdCancelOrder:
		// ── Phase 1: WAL (log cancel intent BEFORE executing) ───────────
		if e.wal != nil {
			if walErr := e.wal.LogOrderCancelled(cmd.OrderID); walErr != nil {
				cmd.RespCh <- Response{Error: fmt.Errorf("WAL write failed: %w", walErr)}
				return
			}
		}

		// ── Phase 2: Cancel in memory ───────────────────────────────────
		err := e.ob.CancelOrder(cmd.OrderID)

		// ── Phase 3: On-chain settlement ────────────────────────────────
		if e.settler != nil && err == nil {
			if order := e.ob.Indexer().GetOrder(cmd.OrderID); order != nil {
				if _, settleErr := e.settler.SettleOrderStatus(order); settleErr != nil {
					log.Printf("[engine] settlement of cancel failed: %v", settleErr)
				}
			}
		}

		// ── Phase 4: Async database persistence ─────────────────────────
		if e.persist != nil && err == nil {
			if order := e.ob.Indexer().GetOrder(cmd.OrderID); order != nil {
				e.persist.Enqueue(&PersistEvent{Type: PersistOrderUpdate, Order: order})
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

// ─── Recovery ───────────────────────────────────────────────────────────────

// RecoverFromWAL restores the engine state from the latest snapshot + WAL.
// Call this before starting the engine to recover from a crash.
func RecoverFromWAL(ob *OrderBook, walPath string) (uint64, error) {
	// 1. Try to load the latest snapshot.
	snapPath := walPath + ".snap"
	snapSeq, err := LoadSnapshot(snapPath, ob)
	if err != nil {
		log.Printf("[engine] no snapshot found, starting from empty (seq=0)")
		snapSeq = 0
	} else {
		log.Printf("[engine] snapshot loaded (seq=%d)", snapSeq)
	}

	// 2. Replay WAL entries after the snapshot.
	intentCount := 0
	lastSeq, err := ReplayWAL(walPath, snapSeq,
		// onIntent: orphan intent — re-match this order.
		func(order *Order) error {
			intentCount++
			log.Printf("[engine] replaying orphan order %s", order.ID)
			trades, err := ob.PlaceOrder(order)
			if err != nil {
				return fmt.Errorf("replay order %s: %w", order.ID, err)
			}
			log.Printf("[engine] replayed order %s → %d trades", order.ID, len(trades))
			return nil
		},
		// onCompleted: already processed, restore indexer/market data side effects.
		func(entry WALEntry) error {
			switch entry.Type {
			case WALOrderResult:
				if entry.Order != nil {
					ob.indexer.RecordOrder(entry.Order)
				}
				for _, t := range entry.Trades {
					ob.indexer.RecordTrade(t)
					ob.marketData.RecordTrade(t)
					if t.Price > 0 {
						ob.lastPrice = t.Price
					}
				}
			case WALOrderCancelled:
				if entry.OrderID != "" {
					if order := ob.indexer.GetOrder(entry.OrderID); order != nil {
						order.Status = Cancelled
						ob.indexer.RecordOrder(order)
					}
				}
			}
			return nil
		},
	)
	if err != nil {
		return 0, fmt.Errorf("wal replay: %w", err)
	}

	if intentCount > 0 {
		log.Printf("[engine] replayed %d orphan orders", intentCount)
	}
	log.Printf("[engine] recovery complete (final seq=%d)", lastSeq)
	return lastSeq, nil
}

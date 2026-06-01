package orderbook

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// ─── WAL Entry Types ───────────────────────────────────────────────────────

// WALEntryType classifies WAL log entries.
type WALEntryType string

const (
	// WALOrderIntent is written BEFORE matching. It records the incoming order.
	// On recovery, if this intent has no matching WALOrderResult, the order
	// must be replayed through the matching engine.
	WALOrderIntent WALEntryType = "order_intent"

	// WALOrderResult is written AFTER matching. It records the final state
	// of the order and all resulting trades. On recovery, this completes
	// a WALOrderIntent — the intent+result pair means the order was processed.
	WALOrderResult WALEntryType = "order_result"

	// WALOrderCancelled records a cancelled order.
	WALOrderCancelled WALEntryType = "order_cancelled"
)

// WALEntry is a single record in the write-ahead log.
type WALEntry struct {
	Type      WALEntryType `json:"type"`
	SeqNum    uint64       `json:"seq_num"`            // monotonically increasing
	Order     *Order       `json:"order,omitempty"`
	OrderID   string       `json:"order_id,omitempty"`
	Trades    []*Trade     `json:"trades,omitempty"`
}

// ─── WAL Writer ────────────────────────────────────────────────────────────

// WAL provides write-ahead logging for crash recovery.
// All entries are written as JSON lines and fsync'd after each logical write.
type WAL struct {
	mu     sync.Mutex
	file   *os.File
	writer *bufio.Writer
	path   string
	seqNum uint64
}

// NewWAL creates or opens a WAL file.
func NewWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal open: %w", err)
	}
	return &WAL{
		file:   f,
		writer: bufio.NewWriter(f),
		path:   path,
	}, nil
}

// LogOrderIntent writes the order BEFORE matching (Write-Ahead).
// On recovery, this intent must be replayed if no matching result exists.
func (w *WAL) LogOrderIntent(order *Order) error {
	return w.append(WALEntry{
		Type:   WALOrderIntent,
		Order:  order,
	})
}

// LogOrderResult writes the final order state and trades AFTER matching.
// This completes a LogOrderIntent.
func (w *WAL) LogOrderResult(order *Order, trades []*Trade) error {
	return w.append(WALEntry{
		Type:   WALOrderResult,
		Order:  order,
		Trades: trades,
	})
}

// LogOrderCancelled records a cancelled order.
func (w *WAL) LogOrderCancelled(orderID string) error {
	return w.append(WALEntry{
		Type:    WALOrderCancelled,
		OrderID: orderID,
	})
}

// append writes a single entry, assigns a sequence number, and fsyncs.
func (w *WAL) append(entry WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.seqNum++
	entry.SeqNum = w.seqNum

	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	if _, err := w.writer.Write(data); err != nil {
		return err
	}
	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

// Close flushes and closes the WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Close()
}

// SeqNum returns the current WAL sequence number.
func (w *WAL) SeqNum() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seqNum
}

// Path returns the WAL file path.
func (w *WAL) Path() string { return w.path }

// ─── WAL Replay ────────────────────────────────────────────────────────────

// ReplayWAL reads a WAL file from a given sequence number and replays entries.
// onIntent is called for orphan intents (no matching result found).
// onCompleted is called for entries that were fully processed.
// Returns the last sequence number seen.
func ReplayWAL(path string, fromSeq uint64, onIntent func(*Order) error, onCompleted func(WALEntry) error) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	// Track intents that haven't been resolved.
	intents := make(map[string]*Order) // orderID → Order
	var lastSeq uint64

	for scanner.Scan() {
		var entry WALEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			return 0, fmt.Errorf("wal replay: malformed entry: %w", err)
		}

		// Skip entries before the snapshot position.
		if entry.SeqNum <= fromSeq {
			continue
		}
		lastSeq = entry.SeqNum

		switch entry.Type {
		case WALOrderIntent:
			if entry.Order != nil {
				intents[entry.Order.ID] = entry.Order
			}

		case WALOrderResult:
			if entry.Order != nil {
				delete(intents, entry.Order.ID)
			}
			if err := onCompleted(entry); err != nil {
				return 0, err
			}

		case WALOrderCancelled:
			if entry.OrderID != "" {
				delete(intents, entry.OrderID)
			}
			if err := onCompleted(entry); err != nil {
				return 0, err
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return 0, err
	}

	// Replay orphan intents (no matching result — engine crashed mid-flight).
	for _, order := range intents {
		if err := onIntent(order); err != nil {
			return 0, err
		}
	}

	return lastSeq, nil
}

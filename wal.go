package orderbook

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// WALEntryType classifies WAL log entries.
type WALEntryType string

const (
	WALOrderAccepted  WALEntryType = "order_accepted"
	WALOrderCancelled WALEntryType = "order_cancelled"
	WALTradeExecuted  WALEntryType = "trade_executed"
)

// WALEntry is a single record in the write-ahead log.
type WALEntry struct {
	Type      WALEntryType `json:"type"`
	Order     *Order       `json:"order,omitempty"`
	OrderID   string       `json:"order_id,omitempty"`
	Trade     *Trade       `json:"trade,omitempty"`
}

// WAL provides write-ahead logging for crash recovery.
// All entries are written as JSON lines and fsync'd after each write.
type WAL struct {
	mu     sync.Mutex
	file   *os.File
	writer *bufio.Writer
	path   string
}

// NewWAL creates or opens a WAL file at the given path.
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

// LogOrderAccepted records a newly accepted order.
func (w *WAL) LogOrderAccepted(order *Order) error {
	return w.append(WALEntry{
		Type:  WALOrderAccepted,
		Order: order,
	})
}

// LogOrderCancelled records a cancelled order.
func (w *WAL) LogOrderCancelled(orderID string) error {
	return w.append(WALEntry{
		Type:    WALOrderCancelled,
		OrderID: orderID,
	})
}

// LogTrade records an executed trade.
func (w *WAL) LogTrade(trade *Trade) error {
	return w.append(WALEntry{
		Type:  WALTradeExecuted,
		Trade: trade,
	})
}

// append writes a single entry and fsyncs.
func (w *WAL) append(entry WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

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

// ReplayWAL reads a WAL file and replays all entries through the provided callback.
// The caller is responsible for rebuilding order book state from the entries.
func ReplayWAL(path string, onEntry func(WALEntry) error) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // no WAL to replay
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	// Increase buffer for large orders.
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	for scanner.Scan() {
		var entry WALEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			return fmt.Errorf("wal replay: malformed entry: %w", err)
		}
		if err := onEntry(entry); err != nil {
			return err
		}
	}
	return scanner.Err()
}

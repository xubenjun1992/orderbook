package orderbook

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
)

// ─── Persister Interface ────────────────────────────────────────────────────

// Persister defines the interface for async database persistence.
// After the engine matches and writes WAL, it sends events to the persister
// via a buffered channel. A separate goroutine (PersistWorker) consumes
// these events and writes to the database WITHOUT blocking the engine.
//
// In production, implement this interface for MySQL, PostgreSQL, or any
// other database. The default FilePersister writes JSON-lines to a file.
type Persister interface {
	SaveOrder(order *Order) error
	SaveTrade(trade *Trade) error
	UpdateOrderStatus(order *Order) error
	Close() error
}

// ─── Persist Event ──────────────────────────────────────────────────────────

// PersistEventType classifies async persist events.
type PersistEventType int

const (
	PersistOrderInsert PersistEventType = iota
	PersistTradeInsert
	PersistOrderUpdate
)

// PersistEvent is a message sent from the engine to the persist worker.
type PersistEvent struct {
	Type  PersistEventType
	Order *Order
	Trade *Trade
}

// ─── Persist Worker ─────────────────────────────────────────────────────────

// PersistWorker runs in its own goroutine, consuming persist events from a
// buffered channel and writing them to the database asynchronously.
// This decouples the engine's critical path from slow database I/O.
type PersistWorker struct {
	queue     chan *PersistEvent
	persister Persister
	wg        sync.WaitGroup
}

// NewPersistWorker creates a PersistWorker with the given buffer size.
func NewPersistWorker(p Persister, bufferSize int) *PersistWorker {
	if bufferSize <= 0 {
		bufferSize = 4096
	}
	return &PersistWorker{
		queue:     make(chan *PersistEvent, bufferSize),
		persister: p,
	}
}

// Start launches the persist worker goroutine.
func (pw *PersistWorker) Start() {
	pw.wg.Add(1)
	go func() {
		defer pw.wg.Done()
		log.Println("[persister] worker started")
		for event := range pw.queue {
			switch event.Type {
			case PersistOrderInsert:
				if err := pw.persister.SaveOrder(event.Order); err != nil {
					log.Printf("[persister] save order %s failed: %v", event.Order.ID, err)
				}
			case PersistTradeInsert:
				if err := pw.persister.SaveTrade(event.Trade); err != nil {
					log.Printf("[persister] save trade %s failed: %v", event.Trade.ID, err)
				}
			case PersistOrderUpdate:
				if err := pw.persister.UpdateOrderStatus(event.Order); err != nil {
					log.Printf("[persister] update order %s failed: %v", event.Order.ID, err)
				}
			}
		}
		log.Println("[persister] worker stopped")
	}()
}

// Enqueue sends a persist event to the worker (non-blocking).
// If the queue is full, the event is dropped and logged.
func (pw *PersistWorker) Enqueue(event *PersistEvent) {
	select {
	case pw.queue <- event:
	default:
		log.Printf("[persister] queue full, dropping event type=%d", event.Type)
	}
}

// Stop gracefully shuts down the persist worker, draining the queue.
func (pw *PersistWorker) Stop() {
	close(pw.queue)
	pw.wg.Wait()
	if err := pw.persister.Close(); err != nil {
		log.Printf("[persister] close error: %v", err)
	}
}

// ─── File Persister (default implementation) ────────────────────────────────

// FilePersister implements Persister by writing JSON-lines to a file.
// This is a simple, zero-dependency implementation suitable for development
// and low-volume production. For high-volume production, replace with a
// real database implementation.
type FilePersister struct {
	mu     sync.Mutex
	file   *os.File
	writer *bufio.Writer
	path   string
}

// NewFilePersister creates a FilePersister that writes to the given path.
func NewFilePersister(path string) (*FilePersister, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("persister open: %w", err)
	}
	return &FilePersister{
		file:   f,
		writer: bufio.NewWriter(f),
		path:   path,
	}, nil
}

func (fp *FilePersister) SaveOrder(order *Order) error {
	return fp.write("order", order)
}

func (fp *FilePersister) SaveTrade(trade *Trade) error {
	return fp.write("trade", trade)
}

func (fp *FilePersister) UpdateOrderStatus(order *Order) error {
	return fp.write("order_update", order)
}

func (fp *FilePersister) write(recordType string, data any) error {
	fp.mu.Lock()
	defer fp.mu.Unlock()

	record := map[string]any{
		"type": recordType,
		"data": data,
	}
	jsonData, err := json.Marshal(record)
	if err != nil {
		return err
	}
	jsonData = append(jsonData, '\n')

	if _, err := fp.writer.Write(jsonData); err != nil {
		return err
	}
	return fp.writer.Flush()
}

func (fp *FilePersister) Close() error {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if err := fp.writer.Flush(); err != nil {
		return err
	}
	return fp.file.Close()
}

// Path returns the database file path.
func (fp *FilePersister) Path() string { return fp.path }

// LoadPersistedData reads all records from a FilePersister's output file.
// Useful for recovery or data export.
func LoadPersistedData(path string, onRecord func(recordType string, data json.RawMessage) error) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	for scanner.Scan() {
		var record struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return fmt.Errorf("persister replay: malformed record: %w", err)
		}
		if err := onRecord(record.Type, record.Data); err != nil {
			return err
		}
	}
	return scanner.Err()
}

// Ensure FilePersister implements Persister.
var _ Persister = (*FilePersister)(nil)

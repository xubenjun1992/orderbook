package orderbook

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// ─── Settlement Status ──────────────────────────────────────────────────────

// SettleStatus tracks the lifecycle of an on-chain settlement.
type SettleStatus string

const (
	SettlePending   SettleStatus = "pending"   // queued, not yet submitted
	SettleSubmitted SettleStatus = "submitted" // tx sent to chain
	SettleConfirmed SettleStatus = "confirmed" // tx included in block
	SettleFailed    SettleStatus = "failed"    // tx reverted or timed out
)

// ─── Settlement Record ──────────────────────────────────────────────────────

// SettlementRecord is the full audit record for a settlement attempt.
type SettlementRecord struct {
	TxHash    string       `json:"tx_hash"`
	Type      string       `json:"type"` // "batch" | "order_status"
	Status    SettleStatus `json:"status"`
	BlockNum  uint64       `json:"block_num,omitempty"`
	Nonce     uint64       `json:"nonce"`
	Retries   int          `json:"retries"`
	CreatedAt time.Time    `json:"created_at"`
	UpdatedAt time.Time    `json:"updated_at"`
	Error     string       `json:"error,omitempty"`
	Trades    []*Trade     `json:"trades,omitempty"`
	Order     *Order       `json:"order,omitempty"`
}

// ─── Chain Client Interface ─────────────────────────────────────────────────

// ChainClient is the abstraction for interacting with a real blockchain.
// Implement this for Ethereum, Solana, or any other chain.
type ChainClient interface {
	// SendTransaction submits a signed transaction to the chain.
	// Returns the transaction hash.
	SendTransaction(payload []byte) (txHash string, err error)

	// WaitForConfirmation polls until the transaction is confirmed.
	// Returns the block number and any error.
	WaitForConfirmation(txHash string, timeout time.Duration) (blockNum uint64, err error)

	// BuildSettlementPayload creates the transaction payload for a batch of trades.
	BuildSettlementPayload(trades []*Trade) ([]byte, error)

	// BuildOrderStatusPayload creates the payload for an order status update.
	BuildOrderStatusPayload(order *Order) ([]byte, error)
}

// ─── Local Chain Client (development/testing) ───────────────────────────────

// LocalChainClient simulates a blockchain for development and testing.
// It generates realistic-looking tx hashes and simulates block confirmation.
type LocalChainClient struct {
	blockNum atomic.Uint64
	nonce    atomic.Uint64
	mu       sync.Mutex
	pending  map[string]*SettlementRecord // txHash → record
}

// NewLocalChainClient creates a simulated chain client.
func NewLocalChainClient() *LocalChainClient {
	return &LocalChainClient{pending: make(map[string]*SettlementRecord)}
}

func (lc *LocalChainClient) SendTransaction(payload []byte) (string, error) {
	nonce := lc.nonce.Add(1)
	txHash := fmt.Sprintf("0x%064x", nonce) // realistic hex tx hash
	lc.mu.Lock()
	lc.pending[txHash] = nil // track as pending
	lc.mu.Unlock()
	return txHash, nil
}

func (lc *LocalChainClient) WaitForConfirmation(txHash string, timeout time.Duration) (uint64, error) {
	// Simulate block time: 500ms.
	time.Sleep(500 * time.Millisecond)
	blockNum := lc.blockNum.Add(1)
	lc.mu.Lock()
	delete(lc.pending, txHash)
	lc.mu.Unlock()
	return blockNum, nil
}

func (lc *LocalChainClient) BuildSettlementPayload(trades []*Trade) ([]byte, error) {
	payload := map[string]any{
		"action": "settle_batch",
		"trades": trades,
	}
	return json.Marshal(payload)
}

func (lc *LocalChainClient) BuildOrderStatusPayload(order *Order) ([]byte, error) {
	payload := map[string]any{
		"action": "update_order_status",
		"order":  order,
	}
	return json.Marshal(payload)
}

// Ensure LocalChainClient implements ChainClient.
var _ ChainClient = (*LocalChainClient)(nil)

// ─── Settlement Engine ──────────────────────────────────────────────────────

// SettlementEngineConfig holds configuration for the settlement engine.
type SettlementEngineConfig struct {
	MaxRetries        int           // max retry attempts per tx (default: 3)
	RetryBackoffBase  time.Duration // base backoff for retries (default: 1s)
	ConfirmationTimeout time.Duration // max time to wait for confirmation (default: 30s)
	QueueSize         int           // submission queue buffer (default: 1024)
	JournalPath       string        // audit journal file path
}

// DefaultSettlementConfig returns sensible defaults.
func DefaultSettlementConfig() SettlementEngineConfig {
	return SettlementEngineConfig{
		MaxRetries:         3,
		RetryBackoffBase:   time.Second,
		ConfirmationTimeout: 30 * time.Second,
		QueueSize:          1024,
		JournalPath:        "settlement.journal",
	}
}

// SettlementRequest is submitted by the engine to the settlement worker.
type SettlementRequest struct {
	Type   string   // "batch" | "order_status"
	Trades []*Trade // for batch
	Order  *Order   // for order_status
}

// SettlementEngine runs asynchronously, processing settlement requests
// from a queue. It handles submission, retry, confirmation, and journaling.
type SettlementEngine struct {
	client ChainClient
	cfg    SettlementEngineConfig
	queue  chan *SettlementRequest

	// Journal for audit.
	journal     *os.File
	journalWriter *bufio.Writer
	journalMu   sync.Mutex

	nonce   atomic.Uint64
	wg      sync.WaitGroup
	stopped atomic.Bool
}

// NewSettlementEngine creates a SettlementEngine.
func NewSettlementEngine(client ChainClient, cfg SettlementEngineConfig) (*SettlementEngine, error) {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 1024
	}

	var journal *os.File
	var jw *bufio.Writer
	if cfg.JournalPath != "" {
		f, err := os.OpenFile(cfg.JournalPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			return nil, fmt.Errorf("settlement journal open: %w", err)
		}
		journal = f
		jw = bufio.NewWriter(f)
	}

	return &SettlementEngine{
		client:        client,
		cfg:           cfg,
		queue:         make(chan *SettlementRequest, cfg.QueueSize),
		journal:       journal,
		journalWriter: jw,
	}, nil
}

// Start launches the settlement worker goroutine.
func (se *SettlementEngine) Start() {
	se.wg.Add(1)
	go func() {
		defer se.wg.Done()
		log.Println("[settlement] engine started")
		for req := range se.queue {
			se.process(req)
		}
		log.Println("[settlement] engine stopped")
	}()
}

// Submit enqueues a settlement request (non-blocking).
// Called by the engine's process loop after WAL write.
func (se *SettlementEngine) Submit(req *SettlementRequest) {
	select {
	case se.queue <- req:
	default:
		log.Printf("[settlement] queue full, dropping request type=%s", req.Type)
	}
}

// Stop gracefully shuts down the settlement engine.
func (se *SettlementEngine) Stop() {
	se.stopped.Store(true)
	close(se.queue)
	se.wg.Wait()
	if se.journal != nil {
		se.journalWriter.Flush()
		se.journal.Close()
	}
}

// ─── Core Processing ────────────────────────────────────────────────────────

func (se *SettlementEngine) process(req *SettlementRequest) {
	switch req.Type {
	case "batch":
		se.settleBatch(req.Trades)
	case "order_status":
		se.settleOrderStatus(req.Order)
	default:
		log.Printf("[settlement] unknown request type: %s", req.Type)
	}
}

func (se *SettlementEngine) settleBatch(trades []*Trade) {
	if len(trades) == 0 {
		return
	}
	nonce := se.nonce.Add(1)
	record := &SettlementRecord{
		Type:      "batch",
		Status:    SettlePending,
		Nonce:     nonce,
		Trades:    trades,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	se.writeJournal(record)

	// Build payload.
	payload, err := se.client.BuildSettlementPayload(trades)
	if err != nil {
		record.Status = SettleFailed
		record.Error = fmt.Sprintf("build payload: %v", err)
		record.UpdatedAt = time.Now()
		se.writeJournal(record)
		log.Printf("[settlement] build payload failed: %v", err)
		return
	}

	// Submit with retry.
	txHash, err := se.submitWithRetry(payload)
	if err != nil {
		record.Status = SettleFailed
		record.Error = fmt.Sprintf("submit failed after %d retries: %v", se.cfg.MaxRetries, err)
		record.UpdatedAt = time.Now()
		se.writeJournal(record)
		log.Printf("[settlement] batch submit failed: %v", err)
		return
	}

	record.TxHash = txHash
	record.Status = SettleSubmitted
	record.UpdatedAt = time.Now()
	se.writeJournal(record)
	log.Printf("[settlement] batch submitted: %s (%d trades)", txHash, len(trades))

	// Wait for confirmation.
	blockNum, err := se.client.WaitForConfirmation(txHash, se.cfg.ConfirmationTimeout)
	if err != nil {
		record.Status = SettleFailed
		record.Error = fmt.Sprintf("confirmation failed: %v", err)
		record.UpdatedAt = time.Now()
		se.writeJournal(record)
		log.Printf("[settlement] confirmation failed for %s: %v", txHash, err)
		return
	}

	record.Status = SettleConfirmed
	record.BlockNum = blockNum
	record.UpdatedAt = time.Now()
	se.writeJournal(record)

	// Stamp trades with settlement tx hash.
	for _, t := range trades {
		t.SettlementTx = txHash
	}
	log.Printf("[settlement] batch confirmed: %s block=%d (%d trades)", txHash, blockNum, len(trades))
}

func (se *SettlementEngine) settleOrderStatus(order *Order) {
	nonce := se.nonce.Add(1)
	record := &SettlementRecord{
		Type:      "order_status",
		Status:    SettlePending,
		Nonce:     nonce,
		Order:     order,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	se.writeJournal(record)

	payload, err := se.client.BuildOrderStatusPayload(order)
	if err != nil {
		record.Status = SettleFailed
		record.Error = fmt.Sprintf("build payload: %v", err)
		record.UpdatedAt = time.Now()
		se.writeJournal(record)
		return
	}

	txHash, err := se.submitWithRetry(payload)
	if err != nil {
		record.Status = SettleFailed
		record.Error = fmt.Sprintf("submit failed: %v", err)
		record.UpdatedAt = time.Now()
		se.writeJournal(record)
		return
	}

	record.TxHash = txHash
	record.Status = SettleSubmitted
	record.UpdatedAt = time.Now()
	se.writeJournal(record)

	blockNum, err := se.client.WaitForConfirmation(txHash, se.cfg.ConfirmationTimeout)
	if err != nil {
		record.Status = SettleFailed
		record.Error = fmt.Sprintf("confirmation failed: %v", err)
		record.UpdatedAt = time.Now()
		se.writeJournal(record)
		return
	}

	record.Status = SettleConfirmed
	record.BlockNum = blockNum
	record.UpdatedAt = time.Now()
	se.writeJournal(record)
	log.Printf("[settlement] order %s status update confirmed: %s block=%d", order.ID, txHash, blockNum)
}

// ─── Retry Logic ────────────────────────────────────────────────────────────

func (se *SettlementEngine) submitWithRetry(payload []byte) (string, error) {
	var lastErr error
	for attempt := 0; attempt <= se.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			backoff := se.cfg.RetryBackoffBase * time.Duration(math.Pow(2, float64(attempt-1)))
			log.Printf("[settlement] retry %d/%d after %v", attempt, se.cfg.MaxRetries, backoff)
			time.Sleep(backoff)
		}

		txHash, err := se.client.SendTransaction(payload)
		if err == nil {
			return txHash, nil
		}
		lastErr = err
		log.Printf("[settlement] attempt %d failed: %v", attempt, err)
	}
	return "", lastErr
}

// ─── Audit Journal ──────────────────────────────────────────────────────────

func (se *SettlementEngine) writeJournal(record *SettlementRecord) {
	if se.journal == nil {
		return
	}
	se.journalMu.Lock()
	defer se.journalMu.Unlock()

	data, err := json.Marshal(record)
	if err != nil {
		log.Printf("[settlement] journal marshal error: %v", err)
		return
	}
	data = append(data, '\n')
	se.journalWriter.Write(data)
	se.journalWriter.Flush()
}

// LoadSettlementJournal replays the settlement audit journal.
func LoadSettlementJournal(path string, onRecord func(*SettlementRecord) error) error {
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
		var record SettlementRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return fmt.Errorf("settlement journal: malformed record: %w", err)
		}
		if err := onRecord(&record); err != nil {
			return err
		}
	}
	return scanner.Err()
}

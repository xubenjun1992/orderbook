package orderbook

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// ─── Settlement Transaction ─────────────────────────────────────────────────

// SettlementTx is an on-chain settlement record persisted to a journal.
type SettlementTx struct {
	TxHash    string    `json:"tx_hash"`
	Type      string    `json:"type"` // "batch" or "order_status"
	BlockNum  uint64    `json:"block_num"`
	Timestamp time.Time `json:"timestamp"`
	Trades    []*Trade  `json:"trades,omitempty"`
	Order     *Order    `json:"order,omitempty"`
}

// ─── File Sequencer ─────────────────────────────────────────────────────────

// FileSequencer implements OnChainSettler by writing settlement records to a
// journal file. This is a local sequencer suitable for development and testing.
// For production, replace with a real blockchain implementation (Ethereum,
// Solana, etc.) that submits transactions to a smart contract.
type FileSequencer struct {
	mu        sync.Mutex
	file      *os.File
	writer    *bufio.Writer
	path      string
	blockNum  atomic.Uint64
}

// NewFileSequencer creates a file-based settlement sequencer.
func NewFileSequencer(path string) (*FileSequencer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("sequencer open: %w", err)
	}
	return &FileSequencer{
		file:   f,
		writer: bufio.NewWriter(f),
		path:   path,
	}, nil
}

// SettleBatch records a batch of trades as a single settlement transaction.
func (fs *FileSequencer) SettleBatch(trades []*Trade) (string, error) {
	blockNum := fs.blockNum.Add(1)
	tx := &SettlementTx{
		TxHash:    fmt.Sprintf("seq-%d-%d", blockNum, time.Now().UnixNano()),
		Type:      "batch",
		BlockNum:  blockNum,
		Timestamp: time.Now(),
		Trades:    trades,
	}
	if err := fs.append(tx); err != nil {
		return "", fmt.Errorf("settle batch: %w", err)
	}
	return tx.TxHash, nil
}

// SettleOrderStatus records an order status change on-chain.
func (fs *FileSequencer) SettleOrderStatus(order *Order) (string, error) {
	blockNum := fs.blockNum.Add(1)
	tx := &SettlementTx{
		TxHash:    fmt.Sprintf("seq-%d-%d", blockNum, time.Now().UnixNano()),
		Type:      "order_status",
		BlockNum:  blockNum,
		Timestamp: time.Now(),
		Order:     order,
	}
	if err := fs.append(tx); err != nil {
		return "", fmt.Errorf("settle order status: %w", err)
	}
	return tx.TxHash, nil
}

// append writes a settlement transaction to the journal and fsyncs.
func (fs *FileSequencer) append(tx *SettlementTx) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	data, err := json.Marshal(tx)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	if _, err := fs.writer.Write(data); err != nil {
		return err
	}
	if err := fs.writer.Flush(); err != nil {
		return err
	}
	return fs.file.Sync()
}

// Close flushes and closes the settlement journal.
func (fs *FileSequencer) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.writer.Flush(); err != nil {
		return err
	}
	return fs.file.Close()
}

// Path returns the journal file path.
func (fs *FileSequencer) Path() string { return fs.path }

// ReplaySettlement reads a settlement journal and replays entries.
func ReplaySettlement(path string, onTx func(*SettlementTx) error) error {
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
		var tx SettlementTx
		if err := json.Unmarshal(scanner.Bytes(), &tx); err != nil {
			return fmt.Errorf("settlement replay: malformed entry: %w", err)
		}
		if err := onTx(&tx); err != nil {
			return err
		}
	}
	return scanner.Err()
}

// Ensure FileSequencer implements OnChainSettler.
var _ OnChainSettler = (*FileSequencer)(nil)

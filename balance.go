package orderbook

import (
	"fmt"
	"sync"
)

// ─── Balance Types ──────────────────────────────────────────────────────────

// Asset is the currency identifier (e.g., "BTC", "USDT", "ETH").
type Asset = string

// BalanceManager tracks per-user, per-asset balances with freeze/transfer semantics.
// All methods are safe for concurrent use.
type BalanceManager struct {
	mu       sync.RWMutex
	balances map[string]map[Asset]*BalanceEntry // userID → asset → entry
	config   BalanceConfig
}

// BalanceEntry holds a user's balance for a single asset.
type BalanceEntry struct {
	Total    float64 `json:"total"`    // total balance
	Frozen   float64 `json:"frozen"`   // frozen (locked in open orders)
	Leverage float64 `json:"leverage"` // current position leverage (position value / free collateral)
}

// Free returns available (unfrozen) balance.
func (be *BalanceEntry) Free() float64 {
	f := be.Total - be.Frozen
	if f < 0 {
		return 0
	}
	return f
}

// BalanceConfig holds balance/leverage risk parameters.
type BalanceConfig struct {
	// MaxLeverage is the maximum allowed leverage ratio.
	// For spot trading, set to 1 (no borrowing).
	// For margin, typical values are 3-20x.
	MaxLeverage float64 `json:"max_leverage"`

	// DefaultAsset is the quote currency (e.g., "USDT").
	DefaultAsset Asset `json:"default_asset"`

	// InitialBalances are set at startup for testing/development.
	InitialBalances map[string]map[Asset]float64 `json:"initial_balances,omitempty"`
}

// DefaultBalanceConfig returns sensible defaults (spot mode, no leverage).
func DefaultBalanceConfig() BalanceConfig {
	return BalanceConfig{
		MaxLeverage:  1.0,
		DefaultAsset: "USDT",
	}
}

// ─── Constructor ────────────────────────────────────────────────────────────

// NewBalanceManager creates a BalanceManager with the given config.
func NewBalanceManager(cfg BalanceConfig) *BalanceManager {
	bm := &BalanceManager{
		balances: make(map[string]map[Asset]*BalanceEntry),
		config:   cfg,
	}
	// Seed initial balances.
	for userID, assets := range cfg.InitialBalances {
		for asset, amount := range assets {
			bm.SetBalance(userID, asset, amount)
		}
	}
	return bm
}

// ─── Balance Operations ─────────────────────────────────────────────────────

// SetBalance sets the total balance for a user+asset pair.
func (bm *BalanceManager) SetBalance(userID string, asset Asset, amount float64) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	if bm.balances[userID] == nil {
		bm.balances[userID] = make(map[Asset]*BalanceEntry)
	}
	bm.balances[userID][asset] = &BalanceEntry{Total: amount}
}

// GetBalance returns the balance entry for a user+asset pair.
// Returns nil if no balance exists.
func (bm *BalanceManager) GetBalance(userID string, asset Asset) *BalanceEntry {
	bm.mu.RLock()
	defer bm.mu.RUnlock()
	if bm.balances[userID] == nil {
		return nil
	}
	return bm.balances[userID][asset]
}

// Free returns the available (unfrozen) balance.
func (bm *BalanceManager) Free(userID string, asset Asset) float64 {
	be := bm.GetBalance(userID, asset)
	if be == nil {
		return 0
	}
	return be.Free()
}

// ─── Freeze / Unfreeze ──────────────────────────────────────────────────────

// Freeze locks an amount of the user's balance for an open order.
// Returns an error if insufficient free balance.
func (bm *BalanceManager) Freeze(userID string, asset Asset, amount float64) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.freezeLocked(userID, asset, amount)
}

func (bm *BalanceManager) freezeLocked(userID string, asset Asset, amount float64) error {
	if bm.balances[userID] == nil {
		bm.balances[userID] = make(map[Asset]*BalanceEntry)
	}
	be := bm.balances[userID][asset]
	if be == nil {
		be = &BalanceEntry{}
		bm.balances[userID][asset] = be
	}
	if be.Free() < amount {
		return fmt.Errorf("insufficient %s balance: have %.4f, need %.4f", asset, be.Free(), amount)
	}
	be.Frozen += amount
	return nil
}

// Unfreeze releases frozen balance (e.g., on cancel or IOC/FOK remainder).
func (bm *BalanceManager) Unfreeze(userID string, asset Asset, amount float64) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.unfreezeLocked(userID, asset, amount)
}

func (bm *BalanceManager) unfreezeLocked(userID string, asset Asset, amount float64) {
	if bm.balances[userID] == nil {
		return
	}
	be := bm.balances[userID][asset]
	if be == nil {
		return
	}
	be.Frozen -= amount
	if be.Frozen < 0 {
		be.Frozen = 0
	}
}

// ─── Transfer (on trade execution) ──────────────────────────────────────────

// Transfer moves funds between two users as a result of a trade.
// For a buy: taker pays quote → receives base; maker receives quote → pays base.
//   takerSide=Buy:  taker pays quoteAsset (cost), receives baseAsset (qty)
//                    maker receives quoteAsset (cost), pays baseAsset (qty)
func (bm *BalanceManager) Transfer(taker *Order, maker *Order, price, quantity float64, baseAsset, quoteAsset Asset) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	cost := price * quantity

	if taker.Side == Buy {
		// Taker-buy: pays quote, receives base.
		if err := bm.adjustLocked(taker.UserID, quoteAsset, -cost); err != nil {
			return err
		}
		bm.addLocked(taker.UserID, baseAsset, quantity)

		// Maker-sell: receives quote, pays base.
		bm.addLocked(maker.UserID, quoteAsset, cost)
		return bm.adjustLocked(maker.UserID, baseAsset, -quantity)
	} else {
		// Taker-sell: receives quote, pays base.
		bm.addLocked(taker.UserID, quoteAsset, cost)
		if err := bm.adjustLocked(taker.UserID, baseAsset, -quantity); err != nil {
			return err
		}

		// Maker-buy: pays quote, receives base.
		if err := bm.adjustLocked(maker.UserID, quoteAsset, -cost); err != nil {
			return err
		}
		bm.addLocked(maker.UserID, baseAsset, quantity)
		return nil
	}
}

// addLocked adds to both total and adjusts frozen (caller holds lock).
func (bm *BalanceManager) addLocked(userID string, asset Asset, amount float64) {
	if bm.balances[userID] == nil {
		bm.balances[userID] = make(map[Asset]*BalanceEntry)
	}
	be := bm.balances[userID][asset]
	if be == nil {
		be = &BalanceEntry{}
		bm.balances[userID][asset] = be
	}
	be.Total += amount
}

// adjustLocked adjusts total and frozen (negative = decrease). Caller holds lock.
func (bm *BalanceManager) adjustLocked(userID string, asset Asset, amount float64) error {
	if bm.balances[userID] == nil {
		return fmt.Errorf("user %s has no balance", userID)
	}
	be := bm.balances[userID][asset]
	if be == nil {
		return fmt.Errorf("user %s has no %s balance", userID, asset)
	}
	// For negative adjustments, first reduce frozen, then total.
	if amount < 0 {
		absAmount := -amount
		if be.Frozen < absAmount {
			return fmt.Errorf("insufficient frozen %s for %s: have %.4f, need %.4f", asset, userID, be.Frozen, absAmount)
		}
		be.Frozen -= absAmount
		be.Total -= absAmount
	} else {
		be.Total += amount
	}
	return nil
}

// ─── Leverage Check ─────────────────────────────────────────────────────────

// CheckLeverage verifies that the user's position does not exceed max leverage.
// leverage = total_position_value / free_collateral
// For spot (max_leverage=1): user must have enough free balance.
func (bm *BalanceManager) CheckLeverage(userID string) error {
	bm.mu.RLock()
	defer bm.mu.RUnlock()

	if bm.config.MaxLeverage <= 0 {
		return nil // leverage check disabled
	}

	userBalances, ok := bm.balances[userID]
	if !ok {
		return fmt.Errorf("user %s has no balance", userID)
	}

	// Calculate total position value (frozen) and free collateral.
	var totalFrozen, totalFree float64
	for _, be := range userBalances {
		totalFrozen += be.Frozen
		totalFree += be.Free()
	}

	if totalFree <= 0 && totalFrozen > 0 {
		return fmt.Errorf("leverage exceeded: no free collateral (frozen=%.4f)", totalFrozen)
	}

	if totalFree > 0 {
		leverage := totalFrozen / totalFree
		if leverage > bm.config.MaxLeverage {
			return fmt.Errorf("leverage %.2fx exceeds max %.2fx (frozen=%.4f free=%.4f)",
				leverage, bm.config.MaxLeverage, totalFrozen, totalFree)
		}
	}

	return nil
}

// ─── Order Balance Validation ───────────────────────────────────────────────

// CheckOrderBalance validates that the user has sufficient funds for the order,
// and that the order does not exceed max leverage.
func (bm *BalanceManager) CheckOrderBalance(order *Order, quoteAsset Asset, lastPrice float64) error {
	// Determine the asset to check.
	baseAsset := "BASE" // generic; in production, per-trading-pair base asset

	if order.Side == Buy {
		// Buyer needs quote currency (e.g., USDT) to pay.
		cost := order.Price
		if order.Type == Market {
			if lastPrice > 0 {
				cost = lastPrice * 1.1 // slippage buffer for market orders
			} else {
				return fmt.Errorf("no last price for market order valuation")
			}
		}
		required := cost * order.Quantity
		if bm.Free(order.UserID, quoteAsset) < required {
			return fmt.Errorf("insufficient %s balance: need %.4f, have %.4f",
				quoteAsset, required, bm.Free(order.UserID, quoteAsset))
		}
		// Freeze the required quote.
		return bm.Freeze(order.UserID, quoteAsset, required)
	} else {
		// Seller needs base currency (e.g., BTC) to deliver.
		if bm.Free(order.UserID, baseAsset) < order.Quantity {
			return fmt.Errorf("insufficient %s balance: need %.4f, have %.4f",
				baseAsset, order.Quantity, bm.Free(order.UserID, baseAsset))
		}
		// Freeze the base quantity.
		return bm.Freeze(order.UserID, baseAsset, order.Quantity)
	}
}

// Config returns the balance config.
func (bm *BalanceManager) Config() BalanceConfig { return bm.config }

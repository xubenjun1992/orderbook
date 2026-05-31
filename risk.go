package orderbook

import (
	"fmt"
	"math"
	"sync"
	"time"
)

// RiskConfig holds all risk control parameters.
type RiskConfig struct {
	// Price deviation: reject limit orders whose price deviates more than
	// MaxPriceDeviationPct from the last trade price. 0 = disabled.
	MaxPriceDeviationPct float64

	// Order size limits. 0 = disabled.
	MinOrderSize float64
	MaxOrderSize float64

	// Rate limiting: max orders per second per user.
	MaxOrdersPerSecond int

	// Rate limit burst size.
	RateBurst int
}

// DefaultRiskConfig returns sensible defaults.
func DefaultRiskConfig() RiskConfig {
	return RiskConfig{
		MaxPriceDeviationPct: 20.0,  // ±20%
		MinOrderSize:         0.0,    // disabled
		MaxOrderSize:         1_000_000,
		MaxOrdersPerSecond:   100,
		RateBurst:            200,
	}
}

// RiskController enforces pre-trade risk checks.
type RiskController struct {
	config RiskConfig
	mu     sync.Mutex
	bucket map[string]*tokenBucket
}

// NewRiskController creates a new RiskController.
func NewRiskController(cfg RiskConfig) *RiskController {
	return &RiskController{
		config: cfg,
		bucket: make(map[string]*tokenBucket),
	}
}

// CheckOrder performs all risk checks. Returns nil if the order passes.
// lastPrice is the current last trade price (caller must provide it).
func (rc *RiskController) CheckOrder(order *Order, lastPrice float64) error {
	// 1. Order size limits.
	if rc.config.MinOrderSize > 0 && order.Quantity < rc.config.MinOrderSize {
		return fmt.Errorf("order size %.4f below minimum %.4f", order.Quantity, rc.config.MinOrderSize)
	}
	if rc.config.MaxOrderSize > 0 && order.Quantity > rc.config.MaxOrderSize {
		return fmt.Errorf("order size %.4f above maximum %.4f", order.Quantity, rc.config.MaxOrderSize)
	}

	// 2. Price deviation check (limit orders only).
	if order.Type == Limit && rc.config.MaxPriceDeviationPct > 0 {
		if lastPrice > 0 {
			deviation := math.Abs(order.Price-lastPrice) / lastPrice * 100
			if deviation > rc.config.MaxPriceDeviationPct {
				return fmt.Errorf("price %.4f deviates %.2f%% from last price %.4f (max %.2f%%)",
					order.Price, deviation, lastPrice, rc.config.MaxPriceDeviationPct)
			}
		}
	}

	// 3. Rate limiting.
	if rc.config.MaxOrdersPerSecond > 0 {
		if !rc.allow(order.UserID) {
			return fmt.Errorf("rate limit exceeded for user %s", order.UserID)
		}
	}

	return nil
}

// allow checks rate limit for a user. Must be called under lock.
func (rc *RiskController) allow(userID string) bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	tb, ok := rc.bucket[userID]
	if !ok {
		tb = newTokenBucket(rc.config.MaxOrdersPerSecond, rc.config.RateBurst)
		rc.bucket[userID] = tb
	}
	return tb.consume()
}

// ─── Token Bucket ────────────────────────────────────────────────────────

type tokenBucket struct {
	rate       float64 // tokens per second
	burst      float64 // max tokens
	tokens     float64
	lastUpdate time.Time
}

func newTokenBucket(ratePerSec, burst int) *tokenBucket {
	return &tokenBucket{
		rate:       float64(ratePerSec),
		burst:      float64(burst),
		tokens:     float64(burst),
		lastUpdate: time.Now(),
	}
}

func (tb *tokenBucket) consume() bool {
	now := time.Now()
	elapsed := now.Sub(tb.lastUpdate).Seconds()
	tb.tokens = math.Min(tb.burst, tb.tokens+elapsed*tb.rate)
	tb.lastUpdate = now

	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}

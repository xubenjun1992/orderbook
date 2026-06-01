package orderbook

import (
	"os"
	"testing"
	"time"
)

// ─── GTC Limit Orders ────────────────────────────────────────────────────

func TestLimitGTCFullMatch(t *testing.T) {
	ob := NewOrderBook()

	sell := NewLimitOrderGTC("alice", Sell, 100, 10)
	trades, err := ob.PlaceOrder(sell)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 0 {
		t.Fatal("expected no trades for resting order")
	}
	if sell.Status != Open {
		t.Fatalf("expected Open, got %s", sell.Status)
	}

	buy := NewLimitOrderGTC("bob", Buy, 100, 10)
	trades, err = ob.PlaceOrder(buy)
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
	if trades[0].Price != 100 || trades[0].Quantity != 10 {
		t.Fatalf("expected 100@10, got %.2f@%.2f", trades[0].Price, trades[0].Quantity)
	}
	if buy.Status != Filled || sell.Status != Filled {
		t.Fatalf("expected both Filled, got buy=%s sell=%s", buy.Status, sell.Status)
	}
}

func TestLimitGTCSellFullMatch(t *testing.T) {
	ob := NewOrderBook()

	buy := NewLimitOrderGTC("alice", Buy, 100, 5)
	ob.PlaceOrder(buy)

	sell := NewLimitOrderGTC("bob", Sell, 100, 5)
	trades, _ := ob.PlaceOrder(sell)

	if len(trades) != 1 || trades[0].Price != 100 {
		t.Fatalf("expected 1 trade @100, got %d trades", len(trades))
	}
}

func TestPartialFill(t *testing.T) {
	ob := NewOrderBook()

	sell := NewLimitOrderGTC("alice", Sell, 100, 10)
	ob.PlaceOrder(sell)

	buy := NewLimitOrderGTC("bob", Buy, 100, 4)
	trades, _ := ob.PlaceOrder(buy)

	if len(trades) != 1 || trades[0].Quantity != 4 {
		t.Fatalf("expected partial trade 4, got %f", trades[0].Quantity)
	}
	if buy.Status != Filled {
		t.Fatalf("buy should be Filled, got %s", buy.Status)
	}
	if sell.Status != PartiallyFilled || sell.Remaining() != 6 {
		t.Fatalf("sell should be PartiallyFilled with 6 remaining, got %s/%.0f", sell.Status, sell.Remaining())
	}
}

func TestPriceTimePriority(t *testing.T) {
	ob := NewOrderBook()

	first := NewLimitOrderGTC("alice", Sell, 100, 5)
	second := NewLimitOrderGTC("bob", Sell, 100, 5)
	ob.PlaceOrder(first)
	ob.PlaceOrder(second)

	buy := NewLimitOrderGTC("charlie", Buy, 100, 5)
	trades, _ := ob.PlaceOrder(buy)

	if trades[0].MakerOrderID != first.ID {
		t.Fatalf("expected FIFO match against first, got maker=%s", trades[0].MakerOrderID)
	}
	if first.Status != Filled {
		t.Fatalf("first should be Filled, got %s", first.Status)
	}
	if second.Status != Open {
		t.Fatalf("second should be Open, got %s", second.Status)
	}
}

func TestBetterPriceMatch(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 10))

	buy := NewLimitOrderGTC("bob", Buy, 105, 10)
	trades, _ := ob.PlaceOrder(buy)

	if trades[0].Price != 100 {
		t.Fatalf("should match at maker price 100, got %.2f", trades[0].Price)
	}
}

func TestCrossMultipleLevels(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("a", Sell, 100, 5))
	ob.PlaceOrder(NewLimitOrderGTC("b", Sell, 101, 5))
	ob.PlaceOrder(NewLimitOrderGTC("c", Sell, 102, 5))

	buy := NewLimitOrderGTC("d", Buy, 102, 12)
	trades, _ := ob.PlaceOrder(buy)

	totalQty := 0.0
	for _, tr := range trades {
		totalQty += tr.Quantity
	}
	if totalQty != 12 {
		t.Fatalf("expected total 12, got %.0f", totalQty)
	}
	price, qty := ob.BestAsk()
	if price != 102 || qty != 3 {
		t.Fatalf("expected best ask 102@3, got %.2f@%.2f", price, qty)
	}
}

// ─── Market Orders ───────────────────────────────────────────────────────

func TestMarketBuy(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 10))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Sell, 101, 10))

	buy := NewMarketOrder("charlie", Buy, 15)
	trades, _ := ob.PlaceOrder(buy)

	if len(trades) != 2 {
		t.Fatalf("expected 2 trades, got %d", len(trades))
	}
	if trades[0].Price != 100 || trades[0].Quantity != 10 {
		t.Fatalf("first trade should be 100@10")
	}
	if trades[1].Price != 101 || trades[1].Quantity != 5 {
		t.Fatalf("second trade should be 101@5")
	}
	if buy.Status != Filled {
		t.Fatalf("market buy should be Filled, got %s", buy.Status)
	}
}

func TestMarketSell(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Buy, 100, 10))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Buy, 99, 10))

	sell := NewMarketOrder("charlie", Sell, 15)
	trades, _ := ob.PlaceOrder(sell)

	if len(trades) != 2 {
		t.Fatalf("expected 2 trades, got %d", len(trades))
	}
	if trades[0].Price != 100 {
		t.Fatalf("first trade should be at best bid 100")
	}
}

func TestMarketOrderUnfilled(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 3))

	buy := NewMarketOrder("bob", Buy, 10)
	trades, _ := ob.PlaceOrder(buy)

	if len(trades) != 1 || trades[0].Quantity != 3 {
		t.Fatalf("expected 1 trade for 3, got %d trades", len(trades))
	}
}

// ─── IOC Orders ──────────────────────────────────────────────────────────

func TestIOCPartialFill(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 5))

	ioc := NewLimitOrderIOC("bob", Buy, 100, 10)
	trades, _ := ob.PlaceOrder(ioc)

	if len(trades) != 1 || trades[0].Quantity != 5 {
		t.Fatalf("expected 1 trade for 5, got %d trades", len(trades))
	}
	if ioc.Status != PartiallyFilled {
		t.Fatalf("IOC should be PartiallyFilled (partial fill, rest cancelled), got %s", ioc.Status)
	}
	// IOC remaining should effectively be 0 (cancelled).
	if ioc.Remaining() != 0 {
		t.Fatalf("IOC remaining should be 0, got %.0f", ioc.Remaining())
	}
}

func TestIOCNoFill(t *testing.T) {
	ob := NewOrderBook()
	// No asks on the book.
	ioc := NewLimitOrderIOC("bob", Buy, 100, 10)
	trades, _ := ob.PlaceOrder(ioc)

	if len(trades) != 0 {
		t.Fatal("expected no trades")
	}
	if ioc.Status != Cancelled {
		t.Fatalf("IOC should be Cancelled when no fill, got %s", ioc.Status)
	}
}

func TestIOCFullFill(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 10))

	ioc := NewLimitOrderIOC("bob", Buy, 100, 5)
	trades, _ := ob.PlaceOrder(ioc)

	if len(trades) != 1 || trades[0].Quantity != 5 {
		t.Fatal("expected 1 full trade")
	}
	if ioc.Status != Filled {
		t.Fatalf("IOC fully filled should be Filled, got %s", ioc.Status)
	}
}

// ─── FOK Orders ──────────────────────────────────────────────────────────

func TestFOKFullFill(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 10))

	fok := NewLimitOrderFOK("bob", Buy, 100, 5)
	trades, _ := ob.PlaceOrder(fok)

	if len(trades) != 1 || trades[0].Quantity != 5 {
		t.Fatal("expected 1 full trade")
	}
	if fok.Status != Filled {
		t.Fatalf("FOK should be Filled, got %s", fok.Status)
	}
}

func TestFOKRejected(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 5))

	// Try to buy 10, but only 5 available → FOK rejects.
	fok := NewLimitOrderFOK("bob", Buy, 100, 10)
	trades, _ := ob.PlaceOrder(fok)

	if len(trades) != 0 {
		t.Fatal("expected no trades for rejected FOK")
	}
	if fok.Status != Rejected {
		t.Fatalf("FOK should be Rejected when can't fill, got %s", fok.Status)
	}
}

func TestFOKNoAsks(t *testing.T) {
	ob := NewOrderBook()
	// Empty book.
	fok := NewLimitOrderFOK("bob", Buy, 100, 10)
	trades, _ := ob.PlaceOrder(fok)

	if len(trades) != 0 {
		t.Fatal("expected no trades")
	}
	if fok.Status != Rejected {
		t.Fatalf("FOK should be Rejected with empty book, got %s", fok.Status)
	}
}

// ─── Post-Only Orders ────────────────────────────────────────────────────

func TestPostOnlyResting(t *testing.T) {
	ob := NewOrderBook()
	// No crossing — should rest on book.
	po := NewPostOnlyOrder("alice", Buy, 99, 10)
	trades, _ := ob.PlaceOrder(po)

	if len(trades) != 0 {
		t.Fatal("Post-Only should not trade, got trades")
	}
	if po.Status != Open {
		t.Fatalf("Post-Only should be Open, got %s", po.Status)
	}
	price, qty := ob.BestBid()
	if price != 99 || qty != 10 {
		t.Fatalf("Post-Only should be resting at 99@10, got %.2f@%.2f", price, qty)
	}
}

func TestPostOnlyRejectedWhenCrossing(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 10))

	// This Post-Only buy would cross the spread → rejected.
	po := NewPostOnlyOrder("bob", Buy, 100, 10)
	trades, _ := ob.PlaceOrder(po)

	if len(trades) != 0 {
		t.Fatal("expected no trades for rejected Post-Only")
	}
	if po.Status != Rejected {
		t.Fatalf("Post-Only crossing should be Rejected, got %s", po.Status)
	}
}

// ─── Cancel ──────────────────────────────────────────────────────────────

func TestCancelOrder(t *testing.T) {
	ob := NewOrderBook()
	order := NewLimitOrderGTC("alice", Buy, 100, 10)
	ob.PlaceOrder(order)

	err := ob.CancelOrder(order.ID)
	if err != nil {
		t.Fatal(err)
	}
	if order.Status != Cancelled {
		t.Fatalf("expected Cancelled, got %s", order.Status)
	}
	_, qty := ob.BestBid()
	if qty != 0 {
		t.Fatal("expected empty bids after cancel")
	}
}

func TestCancelFilledOrder(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 5))
	buy := NewLimitOrderGTC("bob", Buy, 100, 5)
	ob.PlaceOrder(buy)

	err := ob.CancelOrder(buy.ID)
	if err == nil {
		t.Fatal("expected error cancelling filled order")
	}
}

// ─── Risk Control ────────────────────────────────────────────────────────

func TestRiskPriceDeviation(t *testing.T) {
	// Tight risk: max 5% deviation.
	cfg := RiskConfig{
		MaxPriceDeviationPct: 5.0,
		MinOrderSize:         0,
		MaxOrderSize:         1000000,
		MaxOrdersPerSecond:   0, // disabled
	}
	ob := NewOrderBookWithConfig(cfg)

	// Set a reference price.
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 5))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Buy, 100, 5))

	// Order at 106 — deviates 6% from last price 100.
	bad := NewLimitOrderGTC("charlie", Buy, 106, 10)
	_, err := ob.PlaceOrder(bad)
	if err == nil {
		t.Fatal("expected price deviation error")
	}
	if bad.Status != Rejected {
		t.Fatalf("expected Rejected, got %s", bad.Status)
	}

	// Order at 104 — within 5%.
	good := NewLimitOrderGTC("charlie", Buy, 104, 10)
	_, err = ob.PlaceOrder(good)
	if err != nil {
		t.Fatalf("unexpected error for valid price: %v", err)
	}
	if good.Status != Open {
		t.Fatalf("expected Open for valid order, got %s", good.Status)
	}
}

func TestRiskMaxOrderSize(t *testing.T) {
	cfg := RiskConfig{
		MaxPriceDeviationPct: 0, // disabled
		MaxOrderSize:         100,
	}
	ob := NewOrderBookWithConfig(cfg)

	big := NewLimitOrderGTC("alice", Buy, 50, 101)
	_, err := ob.PlaceOrder(big)
	if err == nil {
		t.Fatal("expected max size error")
	}
	if big.Status != Rejected {
		t.Fatalf("expected Rejected, got %s", big.Status)
	}
}

func TestRiskRateLimit(t *testing.T) {
	cfg := RiskConfig{
		MaxPriceDeviationPct: 0,
		MaxOrderSize:         0,
		MaxOrdersPerSecond:   2,
		RateBurst:            2,
	}
	ob := NewOrderBookWithConfig(cfg)

	// First 2 should succeed (burst allowance).
	ob.PlaceOrder(NewLimitOrderGTC("alice", Buy, 50, 1))
	ob.PlaceOrder(NewLimitOrderGTC("alice", Buy, 50, 1))

	// 3rd should fail rate limit.
	_, err := ob.PlaceOrder(NewLimitOrderGTC("alice", Buy, 50, 1))
	if err == nil {
		t.Fatal("expected rate limit error")
	}
}

// ─── Engine ──────────────────────────────────────────────────────────────

func TestEnginePlaceOrder(t *testing.T) {
	ob := NewOrderBook()
	engine, _ := NewEngine(ob, "")

	go engine.Run()
	defer engine.Stop()

	trades, err := engine.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 10))
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 0 {
		t.Fatal("expected no trades for resting order")
	}

	trades, err = engine.PlaceOrder(NewLimitOrderGTC("bob", Buy, 100, 10))
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
}

func TestEngineCancelOrder(t *testing.T) {
	ob := NewOrderBook()
	engine, _ := NewEngine(ob, "")

	go engine.Run()
	defer engine.Stop()

	order := NewLimitOrderGTC("alice", Buy, 100, 10)
	engine.PlaceOrder(order)

	err := engine.CancelOrder(order.ID)
	if err != nil {
		t.Fatal(err)
	}
	if order.Status != Cancelled {
		t.Fatalf("expected Cancelled, got %s", order.Status)
	}
}

func TestEngineSnapshot(t *testing.T) {
	ob := NewOrderBook()
	engine, _ := NewEngine(ob, "")

	go engine.Run()
	defer engine.Stop()

	engine.PlaceOrder(NewLimitOrderGTC("alice", Buy, 99, 10))
	engine.PlaceOrder(NewLimitOrderGTC("bob", Sell, 101, 10))

	snap := engine.GetSnapshot(5)
	if len(snap.Bids) != 1 || snap.Bids[0].Price != 99 {
		t.Fatalf("expected 1 bid @99, got %d bids", len(snap.Bids))
	}
	if len(snap.Asks) != 1 || snap.Asks[0].Price != 101 {
		t.Fatalf("expected 1 ask @101, got %d asks", len(snap.Asks))
	}
}

func TestEngineLevel1(t *testing.T) {
	ob := NewOrderBook()
	engine, _ := NewEngine(ob, "")

	go engine.Run()
	defer engine.Stop()

	engine.PlaceOrder(NewLimitOrderGTC("alice", Buy, 99, 10))
	engine.PlaceOrder(NewLimitOrderGTC("bob", Sell, 101, 10))

	l1 := engine.GetLevel1()
	if l1.BestBidPrice != 99 || l1.BestAskPrice != 101 {
		t.Fatalf("expected bid 99 / ask 101, got bid %.2f / ask %.2f", l1.BestBidPrice, l1.BestAskPrice)
	}
	if l1.Spread != 2 {
		t.Fatalf("expected spread 2, got %.2f", l1.Spread)
	}
}

// ─── WAL ─────────────────────────────────────────────────────────────────

func TestWALWriteAndReplay(t *testing.T) {
	path := "test_wal.jsonl"
	defer os.Remove(path)

	// Write — two-phase: intent before, result after.
	wal, err := NewWAL(path)
	if err != nil {
		t.Fatal(err)
	}

	order := NewLimitOrderGTC("alice", Sell, 100, 5)
	if err := wal.LogOrderIntent(order); err != nil {
		t.Fatal(err)
	}
	trades := []*Trade{{
		ID:           NewTradeID(),
		TakerOrderID: "t1",
		MakerOrderID: order.ID,
		Price:        100,
		Quantity:     5,
		Timestamp:    time.Now(),
	}}
	if err := wal.LogOrderResult(order, trades); err != nil {
		t.Fatal(err)
	}
	wal.LogOrderCancelled("order-cancelled-1")
	wal.Close()

	// Replay with two-phase callbacks.
	var intents []*Order
	var completed []WALEntry
	_, err = ReplayWAL(path, 0,
		func(o *Order) error { intents = append(intents, o); return nil },
		func(e WALEntry) error { completed = append(completed, e); return nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(intents) != 0 {
		t.Fatalf("expected 0 orphan intents, got %d", len(intents))
	}
	// Intent+Result pair → 1 completed; Cancel → 1 completed = 2 total.
	if len(completed) != 2 {
		t.Fatalf("expected 2 completed entries, got %d", len(completed))
	}
	if completed[0].Type != WALOrderResult {
		t.Fatal("first completed should be order result")
	}
	if completed[1].Type != WALOrderCancelled {
		t.Fatal("second completed should be cancelled")
	}
}

// ─── Indexer ─────────────────────────────────────────────────────────────

func TestIndexerClientOrderID(t *testing.T) {
	ob := NewOrderBook()

	order := NewLimitOrderGTC("alice", Buy, 100, 10)
	order.ClientOrderID = "client-abc-123"
	ob.PlaceOrder(order)

	found := ob.Indexer().GetOrderByClientID("client-abc-123")
	if found == nil || found.ID != order.ID {
		t.Fatal("failed to find by ClientOrderID")
	}

	// Duplicate ClientOrderID should be rejected.
	dup := NewLimitOrderGTC("alice", Buy, 100, 10)
	dup.ClientOrderID = "client-abc-123"
	_, err := ob.PlaceOrder(dup)
	if err == nil {
		t.Fatal("expected duplicate ClientOrderID error")
	}
}

func TestIndexerGetUserOrders(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Buy, 100, 5))
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 101, 3))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Buy, 99, 10))

	alice := ob.Indexer().GetUserOrders("alice")
	if len(alice) != 2 {
		t.Fatalf("expected 2 orders for alice, got %d", len(alice))
	}
	bob := ob.Indexer().GetUserOrders("bob")
	if len(bob) != 1 {
		t.Fatalf("expected 1 order for bob, got %d", len(bob))
	}
}

func TestIndexerGetTrades(t *testing.T) {
	ob := NewOrderBook()
	before := time.Now()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 5))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Buy, 100, 5))
	after := time.Now()

	allTrades := ob.Indexer().GetTrades(time.Time{}, time.Time{})
	if len(allTrades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(allTrades))
	}

	rangeTrades := ob.Indexer().GetTrades(before, after)
	if len(rangeTrades) != 1 {
		t.Fatal("expected 1 trade in time range")
	}

	futureTrades := ob.Indexer().GetTrades(after.Add(time.Hour), after.Add(2*time.Hour))
	if len(futureTrades) != 0 {
		t.Fatal("expected 0 trades in future range")
	}
}

func TestIndexerGetUserTrades(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("alice", Sell, 100, 5))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Buy, 100, 5))

	if len(ob.Indexer().GetUserTrades("alice")) != 1 {
		t.Fatal("alice should have 1 trade")
	}
	if len(ob.Indexer().GetUserTrades("bob")) != 1 {
		t.Fatal("bob should have 1 trade")
	}
	if len(ob.Indexer().GetUserTrades("charlie")) != 0 {
		t.Fatal("charlie should have 0 trades")
	}
}

func TestIndexerGetOrdersByStatus(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("a", Sell, 100, 10))
	ob.PlaceOrder(NewLimitOrderGTC("b", Sell, 101, 10))
	ob.PlaceOrder(NewLimitOrderGTC("c", Buy, 100, 5))

	openOrders := ob.Indexer().GetOrdersByStatus(Open)
	if len(openOrders) != 1 {
		t.Fatalf("expected 1 open order, got %d", len(openOrders))
	}
	filled := ob.Indexer().GetOrdersByStatus(Filled)
	if len(filled) != 1 {
		t.Fatalf("expected 1 filled order, got %d", len(filled))
	}
}

// ─── Market Data ─────────────────────────────────────────────────────────

func TestMarketDataLevel1(t *testing.T) {
	ob := NewOrderBook()

	// First trade: sell crosses bid @100 → trade at 100.
	ob.PlaceOrder(NewLimitOrderGTC("alice", Buy, 100, 10))
	ob.PlaceOrder(NewLimitOrderGTC("bob", Sell, 100, 5)) // trade @100 qty=5

	// Second trade: buy crosses ask @102 → trade at 102.
	ob.PlaceOrder(NewLimitOrderGTC("charlie", Sell, 102, 8))
	ob.PlaceOrder(NewLimitOrderGTC("dave", Buy, 102, 3)) // trade @102 qty=3

	l1 := ob.MarketData().Level1(ob)
	if l1.LastPrice != 102 {
		t.Fatalf("expected last price 102, got %.2f", l1.LastPrice)
	}
	if l1.High24h != 102 {
		t.Fatalf("expected 24h high 102, got %.2f", l1.High24h)
	}
	if l1.Low24h != 100 {
		t.Fatalf("expected 24h low 100, got %.2f", l1.Low24h)
	}
	if l1.Volume24h != 8 {
		t.Fatalf("expected volume 8, got %.2f", l1.Volume24h)
	}
	if l1.TradeCount24h != 2 {
		t.Fatalf("expected trade count 2, got %d", l1.TradeCount24h)
	}
}

func TestMarketDataRecentTicks(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("a", Sell, 100, 1))
	ob.PlaceOrder(NewLimitOrderGTC("b", Sell, 100, 1))
	ob.PlaceOrder(NewLimitOrderGTC("c", Buy, 100, 2))

	ticks := ob.MarketData().RecentTicks(10)
	if len(ticks) != 2 {
		t.Fatalf("expected 2 ticks, got %d", len(ticks))
	}
}

// ─── Snapshot ────────────────────────────────────────────────────────────

func TestOrderBookSnapshot(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("a", Buy, 99, 10))
	ob.PlaceOrder(NewLimitOrderGTC("b", Buy, 100, 5))
	ob.PlaceOrder(NewLimitOrderGTC("c", Sell, 101, 8))
	ob.PlaceOrder(NewLimitOrderGTC("d", Sell, 102, 3))

	snap := ob.Snapshot(10)
	if len(snap.Bids) != 2 || snap.Bids[0].Price != 100 {
		t.Fatalf("expected bids [100, 99], got %v", snap.Bids)
	}
	if len(snap.Asks) != 2 || snap.Asks[0].Price != 101 {
		t.Fatalf("expected asks [101, 102], got %v", snap.Asks)
	}
}

func TestSpread(t *testing.T) {
	ob := NewOrderBook()
	ob.PlaceOrder(NewLimitOrderGTC("a", Buy, 99, 10))
	ob.PlaceOrder(NewLimitOrderGTC("b", Sell, 101, 10))

	if ob.Spread() != 2 {
		t.Fatalf("expected spread 2, got %.2f", ob.Spread())
	}
}

// ─── Edge Cases ──────────────────────────────────────────────────────────

func TestRejectZeroQuantity(t *testing.T) {
	ob := NewOrderBook()
	order := NewLimitOrderGTC("alice", Buy, 100, 0)
	_, err := ob.PlaceOrder(order)
	if err == nil {
		t.Fatal("expected error for zero quantity")
	}
	if order.Status != Rejected {
		t.Fatalf("expected Rejected, got %s", order.Status)
	}
}

func TestRejectZeroPriceLimit(t *testing.T) {
	ob := NewOrderBook()
	order := &Order{
		ID:          NewOrderID(),
		UserID:      "alice",
		Side:        Buy,
		Type:        Limit,
		TimeInForce: GTC,
		Price:       0,
		Quantity:    10,
		Status:      Open,
		CreatedAt:   time.Now(),
	}
	_, err := ob.PlaceOrder(order)
	if err == nil {
		t.Fatal("expected error for zero price limit order")
	}
}

func TestIdempotencyClientOrderID(t *testing.T) {
	ob := NewOrderBook()

	o1 := NewLimitOrderGTC("alice", Buy, 100, 10)
	o1.ClientOrderID = "idem-1"
	ob.PlaceOrder(o1)

	o2 := NewLimitOrderGTC("alice", Buy, 100, 10)
	o2.ClientOrderID = "idem-1"
	_, err := ob.PlaceOrder(o2)
	if err == nil {
		t.Fatal("expected duplicate ClientOrderID error")
	}
}

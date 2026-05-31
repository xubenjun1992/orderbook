package main

import (
	"fmt"
	"strings"
	"time"

	"orderbook"
)

func main() {
	fmt.Println("╔══════════════════════════════════════════════╗")
	fmt.Println("║   Production CLOB Orderbook Demo            ║")
	fmt.Println("╚══════════════════════════════════════════════╝")

	// ── Setup: Engine with WAL ───────────────────────────────────────
	ob := orderbook.NewOrderBook()
	engine, err := orderbook.NewEngine(ob, "orderbook.wal")
	if err != nil {
		panic(err)
	}
	go engine.Run()
	defer engine.Stop()

	idx := ob.Indexer()
	md := ob.MarketData()
	fmt.Println("✓ Engine started (WAL enabled)")

	// ── Phase 1: Build the order book with GTC limits ────────────────
	fmt.Println("\n── Phase 1: Building order book (GTC limit orders) ──")

	fmt.Println("\n📗 Bids:")
	place(engine, orderbook.NewLimitOrderGTC("trader-a", orderbook.Buy, 99.50, 100))
	place(engine, orderbook.NewLimitOrderGTC("trader-b", orderbook.Buy, 99.00, 200))
	place(engine, orderbook.NewLimitOrderGTC("trader-c", orderbook.Buy, 100.00, 50))

	fmt.Println("\n📕 Asks:")
	place(engine, orderbook.NewLimitOrderGTC("trader-d", orderbook.Sell, 100.50, 150))
	place(engine, orderbook.NewLimitOrderGTC("trader-e", orderbook.Sell, 101.00, 80))
	place(engine, orderbook.NewLimitOrderGTC("trader-f", orderbook.Sell, 102.00, 60))

	printSnapshot(engine, 5)
	printLevel1(engine)

	// ── Phase 2: IOC order ───────────────────────────────────────────
	fmt.Println("\n── Phase 2: IOC order (Immediate-or-Cancel) ──")
	fmt.Println("   Placing IOC buy @ 100.50 for 200 units (only ~150 available)")

	ioc := orderbook.NewLimitOrderIOC("trader-g", orderbook.Buy, 100.50, 200)
	trades, _ := engine.PlaceOrder(ioc)
	printTrades(trades)
	fmt.Printf("   → IOC order %s: %s (filled %.0f/%.0f, rest cancelled)\n",
		ioc.ID, ioc.Status, ioc.FilledQuantity, ioc.Quantity)

	printSnapshot(engine, 3)

	// ── Phase 3: FOK order ───────────────────────────────────────────
	fmt.Println("\n── Phase 3: FOK order (Fill-or-Kill) ──")

	// FOK too large — should reject.
	fmt.Println("   Attempting FOK buy @ 101.00 for 1000 units (insufficient depth)...")
	fokBig := orderbook.NewLimitOrderFOK("trader-h", orderbook.Buy, 101.00, 1000)
	trades, _ = engine.PlaceOrder(fokBig)
	printTrades(trades)
	fmt.Printf("   → FOK %s: %s (rejected — insufficient depth)\n", fokBig.ID, fokBig.Status)

	// FOK that works.
	fmt.Println("   Attempting FOK buy @ 101.00 for 30 units (available)...")
	fokOk := orderbook.NewLimitOrderFOK("trader-i", orderbook.Buy, 101.00, 30)
	trades, _ = engine.PlaceOrder(fokOk)
	printTrades(trades)
	fmt.Printf("   → FOK %s: %s\n", fokOk.ID, fokOk.Status)

	printSnapshot(engine, 3)

	// ── Phase 4: Post-Only order ─────────────────────────────────────
	fmt.Println("\n── Phase 4: Post-Only order (maker only) ──")

	// Post-Only that would cross → rejected.
	fmt.Println("   Attempting Post-Only buy @ 101.00 (would cross spread)...")
	po := orderbook.NewPostOnlyOrder("trader-j", orderbook.Buy, 101.00, 50)
	trades, _ = engine.PlaceOrder(po)
	printTrades(trades)
	fmt.Printf("   → Post-Only %s: %s (rejected — would take liquidity)\n", po.ID, po.Status)

	// Post-Only that rests.
	fmt.Println("   Attempting Post-Only buy @ 100.00 (rests below best ask)...")
	po2 := orderbook.NewPostOnlyOrder("trader-k", orderbook.Buy, 100.00, 50)
	trades, _ = engine.PlaceOrder(po2)
	printTrades(trades)
	fmt.Printf("   → Post-Only %s: %s (resting on book)\n", po2.ID, po2.Status)

	printSnapshot(engine, 4)

	// ── Phase 5: Market order ────────────────────────────────────────
	fmt.Println("\n── Phase 5: Market order ──")
	fmt.Println("   Placing market buy for 30 units...")
	marketBuy := orderbook.NewMarketOrder("trader-l", orderbook.Buy, 30)
	trades, _ = engine.PlaceOrder(marketBuy)
	printTrades(trades)
	fmt.Printf("   → Market buy %s: %s\n", marketBuy.ID, marketBuy.Status)

	printSnapshot(engine, 4)
	printLevel1(engine)

	// ── Phase 6: Cancel order ────────────────────────────────────────
	fmt.Println("\n── Phase 6: Cancel resting order ──")
	cancelTarget := "trader-b"
	for _, o := range idx.GetUserOrders(cancelTarget) {
		if o.Status == orderbook.Open {
			fmt.Printf("   Cancelling %s's bid @ %.2f...\n", cancelTarget, o.Price)
			if err := engine.CancelOrder(o.ID); err != nil {
				fmt.Printf("   ❌ %v\n", err)
			} else {
				fmt.Printf("   ✅ %s → %s\n", o.ID, o.Status)
			}
			break
		}
	}

	// ── Phase 7: Indexer queries ─────────────────────────────────────
	fmt.Println("\n── Phase 7: Indexer queries ──")
	fmt.Printf("\n📋 Total orders: %d\n", idx.TotalOrders())
	fmt.Printf("📋 Total trades: %d\n", idx.TotalTrades())

	fmt.Println("\n📋 Recent trades:")
	for _, t := range idx.GetTrades(time.Time{}, time.Time{}) {
		fmt.Printf("   %s | px=%.2f | qty=%.0f | taker=%s maker=%s | side=%s\n",
			t.ID, t.Price, t.Quantity, t.TakerOrderID, t.MakerOrderID, t.TakerSide)
	}

	fmt.Println("\n📋 Order status breakdown:")
	for _, st := range []orderbook.OrderStatus{
		orderbook.Open, orderbook.PartiallyFilled,
		orderbook.Filled, orderbook.Cancelled, orderbook.Rejected,
	} {
		orders := idx.GetOrdersByStatus(st)
		if len(orders) > 0 {
			fmt.Printf("   %-18s: %d\n", st, len(orders))
		}
	}

	// ── Phase 8: Market data ─────────────────────────────────────────
	fmt.Println("\n── Phase 8: Market data ──")
	l1 := engine.GetLevel1()
	fmt.Printf("   Last price:  %.2f\n", l1.LastPrice)
	fmt.Printf("   24h high:    %.2f\n", l1.High24h)
	fmt.Printf("   24h low:     %.2f\n", l1.Low24h)
	fmt.Printf("   24h volume:  %.2f\n", l1.Volume24h)
	fmt.Printf("   24h trades:  %d\n", l1.TradeCount24h)
	fmt.Printf("   Spread:      %.2f\n", l1.Spread)

	fmt.Println("\n📋 Recent ticks:")
	for _, tick := range md.RecentTicks(5) {
		fmt.Printf("   %s | px=%.2f | qty=%.2f | side=%s\n",
			tick.ID, tick.Price, tick.Quantity, tick.TakerSide)
	}

	fmt.Println("\n✅ Demo complete. WAL saved to orderbook.wal")
}

func place(engine *orderbook.Engine, o *orderbook.Order) {
	trades, err := engine.PlaceOrder(o)
	status := o.Status
	if err != nil {
		status = orderbook.Rejected
	}
	extra := ""
	if o.TimeInForce != orderbook.GTC {
		extra = fmt.Sprintf(" [%s]", o.TimeInForce)
	}
	if o.HasFlag(orderbook.FlagPostOnly) {
		extra += " [POST-ONLY]"
	}
	fmt.Printf("   %s %-4s %-5s%s @ %6.2f qty: %6.0f  →  %s",
		o.ID, o.Side, o.Type, extra, o.Price, o.Quantity, status)
	if len(trades) > 0 {
		fmt.Printf(" (%d trades)", len(trades))
	}
	if err != nil {
		fmt.Printf(" [%v]", err)
	}
	fmt.Println()
}

func printTrades(trades []*orderbook.Trade) {
	if len(trades) == 0 {
		return
	}
	for _, t := range trades {
		fmt.Printf("   🔄 %s: price=%.2f qty=%.0f\n", t.ID, t.Price, t.Quantity)
	}
}

func printSnapshot(engine *orderbook.Engine, depth int) {
	snap := engine.GetSnapshot(depth)

	fmt.Println("\n   ───────────────── Order Book ─────────────────")
	bidWidth := 35
	fmt.Printf("   %-*s │ %s\n", bidWidth, "Bids", "Asks")
	fmt.Printf("   %s┼%s\n", strings.Repeat("─", bidWidth), strings.Repeat("─", 35))

	maxRows := len(snap.Bids)
	if len(snap.Asks) > maxRows {
		maxRows = len(snap.Asks)
	}

	for i := 0; i < maxRows; i++ {
		bidStr := ""
		askStr := ""
		if i < len(snap.Bids) {
			bidStr = fmt.Sprintf("  @%8.2f  %8.0f (%d orders)",
				snap.Bids[i].Price, snap.Bids[i].Quantity, snap.Bids[i].Orders)
		}
		if i < len(snap.Asks) {
			askStr = fmt.Sprintf("  @%8.2f  %8.0f (%d orders)",
				snap.Asks[i].Price, snap.Asks[i].Quantity, snap.Asks[i].Orders)
		}
		fmt.Printf("   %-*s │ %s\n", bidWidth, bidStr, askStr)
	}
	fmt.Println()
}

func printLevel1(engine *orderbook.Engine) {
	l1 := engine.GetLevel1()
	fmt.Printf("   Level1: bid=%.2f@%.0f ask=%.2f@%.0f spread=%.2f last=%.2f vol=%.0f\n",
		l1.BestBidPrice, l1.BestBidQty, l1.BestAskPrice, l1.BestAskQty,
		l1.Spread, l1.LastPrice, l1.Volume24h)
}

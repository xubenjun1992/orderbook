package orderbook

import "time"

// ─── Market Orders ───────────────────────────────────────────────────────

func (ob *OrderBook) matchMarket(order *Order) []*Trade {
	if order.Side == Buy {
		return ob.matchSideMarket(order, ob.asks, ob.removeAskLevelByPrice)
	}
	return ob.matchSideMarket(order, ob.bids, ob.removeBidLevelByPrice)
}

// ─── GTC Limit Orders ────────────────────────────────────────────────────

func (ob *OrderBook) matchGTC(order *Order) []*Trade {
	if order.HasFlag(FlagPostOnly) {
		if ob.canMatch(order) {
			order.Status = Rejected
			return nil
		}
		ob.addToBook(order)
		return nil
	}

	var trades []*Trade
	if order.Side == Buy {
		trades = ob.matchSideLimit(order, ob.asks, order.Price, true)
	} else {
		trades = ob.matchSideLimit(order, ob.bids, order.Price, false)
	}

	if order.Remaining() > 0 {
		if len(trades) > 0 {
			order.Status = PartiallyFilled
		}
		ob.addToBook(order)
	}
	return trades
}

// ─── IOC Orders ──────────────────────────────────────────────────────────

func (ob *OrderBook) matchIOC(order *Order) []*Trade {
	var trades []*Trade
	if order.Side == Buy {
		trades = ob.matchSideLimit(order, ob.asks, order.Price, true)
	} else {
		trades = ob.matchSideLimit(order, ob.bids, order.Price, false)
	}

	if order.FilledQuantity > 0 {
		if order.IsFilled() {
			order.Status = Filled
		} else {
			order.Status = PartiallyFilled
		}
	} else {
		order.Status = Cancelled
	}
	order.FilledQuantity = order.Quantity
	return trades
}

// ─── FOK Orders ──────────────────────────────────────────────────────────

func (ob *OrderBook) matchFOK(order *Order) []*Trade {
	if !ob.canFullyFill(order) {
		order.Status = Rejected
		return nil
	}

	var trades []*Trade
	if order.Side == Buy {
		trades = ob.matchSideLimit(order, ob.asks, order.Price, true)
	} else {
		trades = ob.matchSideLimit(order, ob.bids, order.Price, false)
	}

	if order.IsFilled() {
		order.Status = Filled
	} else {
		order.Status = Rejected
	}
	return trades
}

// ─── Core Matching ───────────────────────────────────────────────────────

// matchSideMarket matches a taker against one side with no price limit.
// Cleans up empty price levels after matching.
func (ob *OrderBook) matchSideMarket(taker *Order, levels []*priceLevel, cleanup func(float64)) []*Trade {
	var trades []*Trade
	var emptiedPrices []float64

	for _, pl := range levels {
		if taker.IsFilled() {
			break
		}
		for _, maker := range pl.orders {
			if maker.Remaining() <= 0 || maker.Status == Cancelled || maker.Status == Rejected {
				continue
			}
			qty := min(taker.Remaining(), maker.Remaining())
			if qty <= 0 {
				continue
			}
			trades = append(trades, ob.executeTrade(taker, maker, maker.Price, qty))
			if taker.IsFilled() {
				break
			}
		}
		if pl.isEmpty() {
			emptiedPrices = append(emptiedPrices, pl.price)
		}
	}

	// Clean up empty levels.
	for _, p := range emptiedPrices {
		cleanup(p)
	}

	ob.finalizeMarketOrder(taker)
	return trades
}

// matchSideLimit matches a taker against one side with a price limit.
// isBuy=true: match asks up to limit price (asks <= limit).
// isBuy=false: match bids down to limit price (bids >= limit).
func (ob *OrderBook) matchSideLimit(taker *Order, levels []*priceLevel, limitPrice float64, isBuy bool) []*Trade {
	var trades []*Trade
	var emptiedPrices []float64

	for _, pl := range levels {
		if taker.IsFilled() {
			break
		}
		// Price check.
		if isBuy && pl.price > limitPrice {
			break
		}
		if !isBuy && pl.price < limitPrice {
			break
		}

		for _, maker := range pl.orders {
			if maker.Remaining() <= 0 || maker.Status == Cancelled || maker.Status == Rejected {
				continue
			}
			qty := min(taker.Remaining(), maker.Remaining())
			if qty <= 0 {
				continue
			}
			trades = append(trades, ob.executeTrade(taker, maker, maker.Price, qty))
			if taker.IsFilled() {
				break
			}
		}
		if pl.isEmpty() {
			emptiedPrices = append(emptiedPrices, pl.price)
		}
	}

	// Clean up empty levels.
	if isBuy {
		for _, p := range emptiedPrices {
			ob.removeAskLevelByPrice(p)
		}
	} else {
		for _, p := range emptiedPrices {
			ob.removeBidLevelByPrice(p)
		}
	}

	return trades
}

// ─── Helpers ─────────────────────────────────────────────────────────────

func (ob *OrderBook) finalizeMarketOrder(taker *Order) {
	if taker.FilledQuantity == 0 {
		taker.Status = Cancelled
	} else if taker.IsFilled() {
		taker.Status = Filled
	} else {
		taker.Status = PartiallyFilled
	}
}

// ─── Trade Execution ─────────────────────────────────────────────────────

func (ob *OrderBook) executeTrade(taker, maker *Order, price, quantity float64) *Trade {
	taker.FilledQuantity += quantity
	maker.FilledQuantity += quantity

	if taker.IsFilled() {
		taker.Status = Filled
	} else {
		taker.Status = PartiallyFilled
	}
	if maker.IsFilled() {
		maker.Status = Filled
	} else {
		maker.Status = PartiallyFilled
	}

	return &Trade{
		ID:           NewTradeID(),
		TakerOrderID: taker.ID,
		MakerOrderID: maker.ID,
		Price:        price,
		Quantity:     quantity,
		TakerSide:    taker.Side,
		Timestamp:    time.Now(),
	}
}

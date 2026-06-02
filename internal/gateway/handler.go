package gateway

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"orderbook"
)

// ─── POST /api/v1/orders ────────────────────────────────────────────────────

func (s *Server) handlePlaceOrder(w http.ResponseWriter, r *http.Request) {
	var req PlaceOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if msg := req.Validate(); msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}

	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	order := s.buildOrder(userID, req)
	trades, err := s.engine.PlaceOrder(order)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Publish feed events for WebSocket.
	for _, t := range trades {
		s.publish(&FeedEvent{Type: EventTrade, Data: t})
		if maker := s.engine.OrderBook().Indexer().GetOrder(t.MakerOrderID); maker != nil {
			s.publish(&FeedEvent{Type: EventOrderUpdate, Data: maker, UserID: maker.UserID})
		}
	}
	s.publish(&FeedEvent{Type: EventOrderUpdate, Data: order, UserID: order.UserID})

	writeJSON(w, http.StatusOK, Response{
		Success: true,
		Data:    map[string]any{"order": order, "trades": trades},
	})
}

func (s *Server) buildOrder(userID string, req PlaceOrderRequest) *orderbook.Order {
	side := orderbook.OrderSide(req.Side)

	isPostOnly := false
	for _, f := range req.Flags {
		if f == string(orderbook.FlagPostOnly) {
			isPostOnly = true
			break
		}
	}

	if req.Type == string(orderbook.Market) {
		return orderbook.NewMarketOrder(userID, side, req.Quantity)
	}

	tif := orderbook.TimeInForce(req.TimeInForce)
	if tif == "" {
		tif = orderbook.GTC
	}

	var o *orderbook.Order
	if isPostOnly {
		o = orderbook.NewPostOnlyOrder(userID, side, req.Price, req.Quantity)
	} else {
		switch tif {
		case orderbook.IOC:
			o = orderbook.NewLimitOrderIOC(userID, side, req.Price, req.Quantity)
		case orderbook.FOK:
			o = orderbook.NewLimitOrderFOK(userID, side, req.Price, req.Quantity)
		default:
			o = orderbook.NewLimitOrderGTC(userID, side, req.Price, req.Quantity)
		}
	}
	if req.ClientOrderID != "" {
		o.ClientOrderID = req.ClientOrderID
	}
	return o
}

// ─── DELETE /api/v1/orders/{order_id} ───────────────────────────────────────

func (s *Server) handleCancelOrder(w http.ResponseWriter, r *http.Request) {
	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	orderID := r.PathValue("order_id")
	order := s.engine.OrderBook().Indexer().GetOrder(orderID)
	if order == nil {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if order.UserID != userID {
		writeError(w, http.StatusForbidden, "order does not belong to you")
		return
	}

	if err := s.engine.CancelOrder(orderID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	order = s.engine.OrderBook().Indexer().GetOrder(orderID)
	s.publish(&FeedEvent{Type: EventOrderUpdate, Data: order, UserID: order.UserID})

	writeJSON(w, http.StatusOK, Response{
		Success: true,
		Data:    map[string]any{"order": order},
	})
}

// ─── GET /api/v1/orders/{order_id} ──────────────────────────────────────────

func (s *Server) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	order := s.engine.OrderBook().Indexer().GetOrder(r.PathValue("order_id"))
	if order == nil {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if order.UserID != userID {
		writeError(w, http.StatusForbidden, "order does not belong to you")
		return
	}

	writeJSON(w, http.StatusOK, Response{Success: true, Data: map[string]any{"order": order}})
}

// ─── GET /api/v1/orders ─────────────────────────────────────────────────────

func (s *Server) handleListOrders(w http.ResponseWriter, r *http.Request) {
	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	q := r.URL.Query()
	if qid := q.Get("user_id"); qid != "" {
		userID = qid
	}

	idx := s.engine.OrderBook().Indexer()
	orders := idx.GetUserOrders(userID)

	if st := q.Get("status"); st != "" {
		status := orderbook.OrderStatus(st)
		filtered := make([]*orderbook.Order, 0)
		for _, o := range orders {
			if o.Status == status {
				filtered = append(filtered, o)
			}
		}
		orders = filtered
	}
	if sideStr := q.Get("side"); sideStr != "" {
		side := orderbook.OrderSide(sideStr)
		filtered := make([]*orderbook.Order, 0)
		for _, o := range orders {
			if o.Side == side {
				filtered = append(filtered, o)
			}
		}
		orders = filtered
	}

	total := len(orders)
	limit := clampInt(q.Get("limit"), 100, 500)
	offset := clampInt(q.Get("offset"), 0, 0)

	if offset >= len(orders) {
		orders = nil
	} else {
		orders = orders[offset:]
		if len(orders) > limit {
			orders = orders[:limit]
		}
	}

	writeJSON(w, http.StatusOK, Response{
		Success: true,
		Data:    map[string]any{"orders": orders, "total": total},
	})
}

// ─── GET /api/v1/trades ─────────────────────────────────────────────────────

func (s *Server) handleListTrades(w http.ResponseWriter, r *http.Request) {
	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	idx := s.engine.OrderBook().Indexer()
	q := r.URL.Query()

	var trades []*orderbook.Trade
	if qid := q.Get("user_id"); qid != "" {
		trades = idx.GetUserTrades(qid)
	} else {
		from := parseTime(q.Get("from"))
		to := parseTime(q.Get("to"))
		trades = idx.GetTrades(from, to)
	}

	total := len(trades)
	limit := clampInt(q.Get("limit"), 100, 1000)
	offset := clampInt(q.Get("offset"), 0, 0)

	if offset >= len(trades) {
		trades = nil
	} else {
		trades = trades[offset:]
		if len(trades) > limit {
			trades = trades[:limit]
		}
	}

	writeJSON(w, http.StatusOK, Response{
		Success: true,
		Data:    map[string]any{"trades": trades, "total": total},
	})
}

// ─── GET /api/v1/depth ──────────────────────────────────────────────────────

func (s *Server) handleDepth(w http.ResponseWriter, r *http.Request) {
	depth := clampInt(r.URL.Query().Get("depth"), 20, 100)
	snap := s.engine.GetSnapshot(depth)
	writeJSON(w, http.StatusOK, Response{Success: true, Data: snap})
}

// ─── GET /api/v1/level1 ─────────────────────────────────────────────────────

func (s *Server) handleLevel1(w http.ResponseWriter, r *http.Request) {
	l1 := s.engine.GetLevel1()
	writeJSON(w, http.StatusOK, Response{Success: true, Data: l1})
}

// ─── GET /api/v1/ticks ──────────────────────────────────────────────────────

func (s *Server) handleTicks(w http.ResponseWriter, r *http.Request) {
	limit := clampInt(r.URL.Query().Get("limit"), 100, 1000)
	ticks := s.engine.OrderBook().MarketData().RecentTicks(limit)
	writeJSON(w, http.StatusOK, Response{Success: true, Data: map[string]any{"ticks": ticks}})
}

// ─── GET /api/v1/klines ─────────────────────────────────────────────────────

func (s *Server) handleKlines(w http.ResponseWriter, r *http.Request) {
	interval := orderbook.KlineInterval(r.URL.Query().Get("interval"))
	if interval == "" {
		interval = orderbook.Kline1h
	}
	limit := clampInt(r.URL.Query().Get("limit"), 100, 500)

	klines := s.engine.OrderBook().MarketData().GetKlines(interval, limit)
	writeJSON(w, http.StatusOK, Response{
		Success: true,
		Data:    map[string]any{"klines": klines, "interval": interval},
	})
}

// ─── Health / Readiness ─────────────────────────────────────────────────────

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, Response{Success: true, Data: map[string]string{"status": "ok"}})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, Response{Success: true, Data: map[string]string{"status": "ready"}})
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func clampInt(s string, defaultVal, maxVal int) int {
	if s == "" {
		return defaultVal
	}
	v, err := strconv.Atoi(s)
	if err != nil || v <= 0 {
		return defaultVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}

func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	if ts, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Unix(ts, 0)
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		for _, f := range []string{
			"2006-01-02T15:04:05Z",
			"2006-01-02T15:04:05.000Z",
			"2006-01-02 15:04:05",
		} {
			if t, err = time.Parse(f, s); err == nil {
				return t
			}
		}
		return time.Time{}
	}
	return t
}

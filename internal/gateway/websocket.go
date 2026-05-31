package gateway

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// WebSocket parameters.
const (
	wsWriteWait      = 10 * time.Second
	wsPongWait       = 60 * time.Second
	wsPingPeriod     = (wsPongWait * 9) / 10
	wsMaxMessageSize = 4096
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// ─── Hub ────────────────────────────────────────────────────────────────────

// Hub manages all WebSocket clients and channel-based message fan-out.
type Hub struct {
	clients    map[*WSClient]map[string]bool // client → subscribed channels
	register   chan *WSClient
	unregister chan *WSClient
	mu         sync.RWMutex
}

// NewHub creates a Hub and starts its run loop.
func NewHub() *Hub {
	h := &Hub{
		clients:    make(map[*WSClient]map[string]bool),
		register:   make(chan *WSClient),
		unregister: make(chan *WSClient),
	}
	go h.run()
	return h
}

func (h *Hub) run() {
	for {
		select {
		case c := <-h.register:
			h.mu.Lock()
			h.clients[c] = make(map[string]bool)
			h.mu.Unlock()
			slog.Info("ws client connected", "total", len(h.clients))

		case c := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				close(c.send)
			}
			h.mu.Unlock()
			slog.Info("ws client disconnected", "total", len(h.clients))
		}
	}
}

// Publish sends a message to all clients subscribed to the given channel.
func (h *Hub) Publish(channel string, data any, userFilter string) {
	out := WSOutbound{Type: channel, Data: data}
	msg, err := json.Marshal(out)
	if err != nil {
		slog.Error("ws marshal error", "err", err)
		return
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	for client, subs := range h.clients {
		if !subs[channel] {
			continue
		}
		// For order updates, respect user filter.
		if channel == ChannelOrders && client.orderFilter != "" && userFilter != "" {
			if client.orderFilter != userFilter {
				continue
			}
		}
		select {
		case client.send <- msg:
		default: // drop for slow clients
		}
	}
}

// ─── WSClient ───────────────────────────────────────────────────────────────

// WSClient represents a single WebSocket connection.
type WSClient struct {
	hub         *Hub
	conn        *websocket.Conn
	send        chan []byte
	orderFilter string // user_id filter for orders channel
	userID      string // authenticated user ID
	mu          sync.Mutex
}

func (c *WSClient) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(wsMaxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(wsPongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				slog.Warn("ws read error", "err", err)
			}
			break
		}

		var in WSInbound
		if err := json.Unmarshal(message, &in); err != nil {
			c.sendError("invalid json")
			continue
		}

		switch in.Type {
		case "subscribe":
			if !IsValidChannel(in.Channel) {
				c.sendError("unknown channel: " + in.Channel)
				continue
			}
			c.hub.mu.RLock()
			if subs, ok := c.hub.clients[c]; ok {
				subs[in.Channel] = true
			}
			c.hub.mu.RUnlock()
			if in.Channel == "orders" && in.UserID != "" {
				c.orderFilter = in.UserID
			}
			slog.Debug("ws subscribe", "channel", in.Channel, "user_filter", in.UserID)

		case "unsubscribe":
			c.hub.mu.RLock()
			if subs, ok := c.hub.clients[c]; ok {
				delete(subs, in.Channel)
			}
			c.hub.mu.RUnlock()

		case "ping":
			c.sendRaw([]byte(`{"type":"pong"}`))

		default:
			c.sendError("unknown message type: " + in.Type)
		}
	}
}

func (c *WSClient) writePump() {
	ticker := time.NewTicker(wsPingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				slog.Warn("ws write error", "err", err)
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (c *WSClient) sendRaw(msg []byte) {
	select {
	case c.send <- msg:
	default:
	}
}

func (c *WSClient) sendError(errMsg string) {
	out := WSOutbound{Type: "error", Err: errMsg}
	msg, _ := json.Marshal(out)
	c.sendRaw(msg)
}

// ─── WebSocket Handler ──────────────────────────────────────────────────────

// HandleWebSocket upgrades an HTTP connection to WebSocket.
func HandleWebSocket(hub *Hub, store *APIKeyStore, windowSec int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		apiKey := r.URL.Query().Get("api_key")
		signature := r.URL.Query().Get("signature")
		timestampStr := r.URL.Query().Get("timestamp")

		var userID string

		if apiKey != "" || signature != "" || timestampStr != "" {
			if apiKey == "" || signature == "" || timestampStr == "" {
				writeError(w, http.StatusUnauthorized, "missing api_key, signature, or timestamp query param")
				return
			}
			key := store.Lookup(apiKey)
			if key == nil {
				writeError(w, http.StatusUnauthorized, "invalid api key")
				return
			}
			if !verifySignature(key.Secret, timestampStr, "GET", "/ws", "", signature) {
				writeError(w, http.StatusUnauthorized, "invalid signature")
				return
			}
			// Timestamp check.
			if ts, err := strconv.ParseInt(timestampStr, 10, 64); err == nil {
				if abs64(time.Now().Unix()-ts) > int64(windowSec) {
					writeError(w, http.StatusUnauthorized, "timestamp expired")
					return
				}
			}
			userID = key.UserID
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			slog.Warn("ws upgrade error", "err", err)
			return
		}

		client := &WSClient{
			hub:    hub,
			conn:   conn,
			send:   make(chan []byte, 256),
			userID: userID,
		}

		hub.register <- client
		go client.writePump()
		go client.readPump()
	}
}


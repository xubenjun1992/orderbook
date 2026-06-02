package gateway

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"orderbook"
)

// ─── Configuration ──────────────────────────────────────────────────────────

// Config holds all gateway configuration, typically loaded from a YAML file.
type Config struct {
	Server     ServerConfig     `yaml:"server"`
	Engine     EngineConfig     `yaml:"engine"`
	Gateway    GatewayConfig    `yaml:"gateway"`
	Auth       AuthConfig       `yaml:"auth"`
	CORS       CORSConfig       `yaml:"cors"`
	Settlement SettlementConfig `yaml:"settlement"`
	Balance    BalanceCfg       `yaml:"balance"`
	APIKeys    []APIKey         `yaml:"api_keys"`
}

// BalanceCfg holds balance/leverage configuration.
type BalanceCfg struct {
	MaxLeverage      float64                       `yaml:"max_leverage"`
	DefaultAsset     string                        `yaml:"default_asset"`
	InitialBalances  map[string]map[string]float64 `yaml:"initial_balances,omitempty"`
}

// SettlementConfig holds on-chain settlement settings.
type SettlementConfig struct {
	Enabled     bool   `yaml:"enabled"`
	JournalPath string `yaml:"journal_path"`
	MaxRetries  int    `yaml:"max_retries"`
}

// ServerConfig holds HTTP server settings.
type ServerConfig struct {
	Addr            string `yaml:"addr"`
	ReadTimeout     string `yaml:"read_timeout"`
	WriteTimeout    string `yaml:"write_timeout"`
	IdleTimeout     string `yaml:"idle_timeout"`
	MaxBodySize     int64  `yaml:"max_body_size"`
	ShutdownTimeout string `yaml:"shutdown_timeout"`
}

// EngineConfig holds engine-level settings.
type EngineConfig struct {
	WALPath        string `yaml:"wal_path"`
	PersistEnabled bool   `yaml:"persist_enabled"`
	PersistPath    string `yaml:"persist_path"`
	PersistBuffer  int    `yaml:"persist_buffer"`
}

// GatewayConfig holds gateway-specific settings.
type GatewayConfig struct {
	DepthThrottleMs int      `yaml:"depth_throttle_ms"`
	WSSendBuffer    int      `yaml:"ws_send_buffer"`
	FeedBuffer      int      `yaml:"feed_buffer"`
	PublicPaths     []string `yaml:"public_paths"`
}

// ─── Server ─────────────────────────────────────────────────────────────────

// Server is the HTTP/WebSocket gateway.
type Server struct {
	engine      *orderbook.Engine
	hub         *Hub
	apiKeys     *APIKeyStore
	rateLimiter *rateLimiter
	feed        chan *FeedEvent
	cfg         Config
	srv         *http.Server

	pendingDepth bool
}

// NewServer creates a new gateway Server and wires the on-chain settlement layer.
func NewServer(engine *orderbook.Engine, cfg Config) *Server {
	limits := cfg.Auth.RateLimits
	if limits == nil {
		limits = map[string]RateLimit{
			"basic":      {Rate: 10, Burst: 20},
			"pro":        {Rate: 50, Burst: 100},
			"enterprise": {Rate: 200, Burst: 400},
		}
	}
	rl := newRateLimiter(limits)
	rl.startCleanup(10 * time.Minute)

	feedBuf := cfg.Gateway.FeedBuffer
	if feedBuf <= 0 {
		feedBuf = 4096
	}

	// Wire on-chain settlement.
	if cfg.Settlement.Enabled {
		setupSettlement(engine, cfg.Settlement)
	}

	// Wire balance + leverage management.
	if cfg.Balance.MaxLeverage > 0 || len(cfg.Balance.InitialBalances) > 0 {
		setupBalance(engine.OrderBook(), cfg.Balance)
	}

	// Wire async database persistence (separate goroutine).
	if cfg.Engine.PersistEnabled {
		setupPersister(engine, cfg.Engine)
	}

	return &Server{
		engine:      engine,
		hub:         NewHub(),
		apiKeys:     NewAPIKeyStore(cfg.APIKeys),
		rateLimiter: rl,
		feed:        make(chan *FeedEvent, feedBuf),
		cfg:         cfg,
	}
}

// Start begins listening for HTTP requests. Blocks until the server stops.
func (s *Server) Start() error {
	mux := http.NewServeMux()

	// Health checks.
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)

	// Public market data.
	mux.HandleFunc("GET /api/v1/depth", s.handleDepth)
	mux.HandleFunc("GET /api/v1/level1", s.handleLevel1)
	mux.HandleFunc("GET /api/v1/ticks", s.handleTicks)
	mux.HandleFunc("GET /api/v1/klines", s.handleKlines)

	// Order management (authenticated).
	mux.HandleFunc("POST /api/v1/orders", s.handlePlaceOrder)
	mux.HandleFunc("DELETE /api/v1/orders/{order_id}", s.handleCancelOrder)
	mux.HandleFunc("GET /api/v1/orders/{order_id}", s.handleGetOrder)
	mux.HandleFunc("GET /api/v1/orders", s.handleListOrders)

	// Trade history.
	mux.HandleFunc("GET /api/v1/trades", s.handleListTrades)

	// WebSocket.
	mux.HandleFunc("GET /ws", HandleWebSocket(s.hub, s.apiKeys, s.cfg.Auth.SignatureWindowSec))

	// Middleware chain: Recovery → RequestID → CORS → Logging → Auth → RateLimit → Mux.
	publicPaths := s.cfg.Gateway.PublicPaths
	if publicPaths == nil {
		publicPaths = []string{"/api/v1/depth", "/api/v1/level1", "/api/v1/ticks", "/healthz", "/readyz"}
	}
	windowSec := s.cfg.Auth.SignatureWindowSec
	if windowSec <= 0 {
		windowSec = 30
	}

	handler := RecoveryMiddleware(
		RequestIDMiddleware(
			CORSMiddleware(s.cfg.CORS)(
				LoggingMiddleware(
					AuthMiddleware(s.apiKeys, publicPaths, windowSec)(
						RateLimitMiddleware(s.rateLimiter)(mux),
					),
				),
			),
		),
	)

	// Parse durations.
	readTO := parseDuration(s.cfg.Server.ReadTimeout, 10*time.Second)
	writeTO := parseDuration(s.cfg.Server.WriteTimeout, 10*time.Second)
	idleTO := parseDuration(s.cfg.Server.IdleTimeout, 120*time.Second)

	s.srv = &http.Server{
		Addr:         s.cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  readTO,
		WriteTimeout: writeTO,
		IdleTimeout:  idleTO,
	}

	// Background goroutines.
	go s.processFeed()
	go s.depthTicker()

	slog.Info("gateway starting", "addr", s.cfg.Server.Addr)
	if err := s.srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}
	return nil
}

// Stop gracefully shuts down the HTTP server.
func (s *Server) Stop() {
	timeout := parseDuration(s.cfg.Server.ShutdownTimeout, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	slog.Info("gateway shutting down", "timeout", timeout.String())
	if err := s.srv.Shutdown(ctx); err != nil {
		slog.Error("shutdown error", "err", err)
	}
	// Close feed channel to stop processFeed/depthTicker.
	close(s.feed)
}

// ─── Feed Processor ─────────────────────────────────────────────────────────

func (s *Server) processFeed() {
	for event := range s.feed {
		switch event.Type {
		case EventTrade:
			if trade, ok := event.Data.(*orderbook.Trade); ok {
				s.hub.Publish(ChannelTrades, trade, "")
			}
			l1 := s.engine.GetLevel1()
			s.hub.Publish(ChannelLevel1, l1, "")
			s.pendingDepth = true

		case EventOrderUpdate:
			if order, ok := event.Data.(*orderbook.Order); ok {
				s.hub.Publish(ChannelOrders, order, event.UserID)
			}
		}
	}
}

func (s *Server) depthTicker() {
	ms := s.cfg.Gateway.DepthThrottleMs
	if ms <= 0 {
		ms = 100
	}
	ticker := time.NewTicker(time.Duration(ms) * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		if s.pendingDepth {
			s.pendingDepth = false
			snap := s.engine.GetSnapshot(50)
			s.hub.Publish(ChannelDepth, snap, "")
		}
	}
}

func (s *Server) publish(event *FeedEvent) {
	select {
	case s.feed <- event:
	default:
		slog.Warn("feed channel full, dropping event", "type", event.Type)
	}
}

// ─── Settlement Setup ───────────────────────────────────────────────────────

func setupPersister(engine *orderbook.Engine, cfg EngineConfig) {
	path := cfg.PersistPath
	if path == "" {
		path = "orderbook.db"
	}
	fp, err := orderbook.NewFilePersister(path)
	if err != nil {
		slog.Error("failed to create persister", "err", err)
		return
	}
	bufSize := cfg.PersistBuffer
	if bufSize <= 0 {
		bufSize = 4096
	}
	pw := orderbook.NewPersistWorker(fp, bufSize)
	pw.Start()
	engine.SetPersister(pw)
	slog.Info("persister enabled", "path", path, "buffer", bufSize)
}

func setupBalance(ob *orderbook.OrderBook, cfg BalanceCfg) {
	bmCfg := orderbook.BalanceConfig{
		MaxLeverage:      cfg.MaxLeverage,
		DefaultAsset:     cfg.DefaultAsset,
		InitialBalances:  cfg.InitialBalances,
	}
	if bmCfg.MaxLeverage <= 0 {
		bmCfg.MaxLeverage = 1.0 // spot default
	}
	if bmCfg.DefaultAsset == "" {
		bmCfg.DefaultAsset = "USDT"
	}
	bm := orderbook.NewBalanceManager(bmCfg)
	ob.SetBalanceManager(bm)
	slog.Info("balance manager enabled", "max_leverage", bmCfg.MaxLeverage)
}

func setupSettlement(engine *orderbook.Engine, cfg SettlementConfig) {
	client := orderbook.NewLocalChainClient()
	engCfg := orderbook.DefaultSettlementConfig()
	if cfg.JournalPath != "" {
		engCfg.JournalPath = cfg.JournalPath
	}
	if cfg.MaxRetries > 0 {
		engCfg.MaxRetries = cfg.MaxRetries
	}

	se, err := orderbook.NewSettlementEngine(client, engCfg)
	if err != nil {
		slog.Error("failed to create settlement engine", "err", err)
		return
	}
	se.Start()
	engine.SetSettlementEngine(se)
	slog.Info("settlement engine started", "journal", engCfg.JournalPath, "retries", engCfg.MaxRetries)
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func parseDuration(s string, defaultVal time.Duration) time.Duration {
	if s == "" {
		return defaultVal
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		slog.Warn("invalid duration, using default", "value", s, "default", defaultVal.String())
		return defaultVal
	}
	return d
}

// SetupLogging configures structured logging. Set LOG_LEVEL env var to "debug" for verbose output.
func SetupLogging() {
	level := os.Getenv("LOG_LEVEL")
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel})
	slog.SetDefault(slog.New(handler))
}

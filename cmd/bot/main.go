package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/spymeta/pump-dump-tracker/internal/config"
	"github.com/spymeta/pump-dump-tracker/internal/dashboard"
	"github.com/spymeta/pump-dump-tracker/internal/detector"
	"github.com/spymeta/pump-dump-tracker/internal/exchange"
	"github.com/spymeta/pump-dump-tracker/internal/notifier"
	"github.com/spymeta/pump-dump-tracker/internal/store"
	"github.com/spymeta/pump-dump-tracker/internal/trader"
	"github.com/spymeta/pump-dump-tracker/pkg/ws"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds | log.Lshortfile)
	log.Println("[MAIN] Pump & Dump Tracker starting...")

	// ── 1. Load Configuration ──────────────────────────────────────────
	cfgPath := "config.yaml"
	if envPath := os.Getenv("PDT_CONFIG"); envPath != "" {
		cfgPath = envPath
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("[MAIN] config load failed: %v", err)
	}
	log.Println("[MAIN] configuration loaded")

	// ── 2. Create Telegram notifier early (for lifecycle messages) ─────
	telegramCh := make(chan exchange.TelegramAlert, 64)
	tgNotifier := notifier.NewTelegramNotifier(&cfg.Telegram, telegramCh)

	// ── 3. Global panic recovery ───────────────────────────────────────
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[MAIN] PANIC RECOVERED: %v", r)
			tgNotifier.SendDirect("⚠️ PUMP HUNTER ÇÖKTÜ: Sistemde kritik bir hata oluştu.")
			// Give Telegram a moment to deliver
			time.Sleep(2 * time.Second)
			log.Fatalf("[MAIN] exiting after panic: %v", r)
		}
	}()

	// ── 4. Context with OS signal cancellation ─────────────────────────
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// ── 5. Build Coin Universe (Bybit ∩ Binance) ──────────────────────
	log.Println("[MAIN] fetching coin universe...")
	universe, err := exchange.BuildCoinUniverse(ctx)
	if err != nil {
		log.Fatalf("[MAIN] coin universe build failed: %v", err)
	}
	log.Printf("[MAIN] trading universe: %d pairs", len(universe))

	// ── 6. Initialize SQLite Database ──────────────────────────────────
	db, err := store.InitDB(cfg.Database.Path)
	if err != nil {
		log.Fatalf("[MAIN] database init failed: %v", err)
	}
	defer db.Close()
	repo := store.NewRepository(db)
	log.Println("[MAIN] SQLite database initialized")

	// ── 7. Create Channels ─────────────────────────────────────────────
	bybitTradeCh := make(chan exchange.NormalizedTrade, 4096)
	binanceTradeCh := make(chan exchange.NormalizedTrade, 4096)
	bybitL2Ch := make(chan exchange.L2Delta, 2048)
	binanceL2Ch := make(chan exchange.L2Delta, 2048)
	confirmedPumpCh := make(chan exchange.ConfirmedPump, 64)
	priceTickCh := make(chan exchange.NormalizedTrade, 4096)

	// ── 8. WebSocket Config ────────────────────────────────────────────
	wsCfg := ws.ReconnectConfig{
		BaseDelayMs:  cfg.WebSocket.ReconnectBaseMs,
		MaxDelayMs:   cfg.WebSocket.ReconnectMaxMs,
		Jitter:       cfg.WebSocket.ReconnectJitter,
		PingInterval: time.Duration(cfg.WebSocket.PingIntervalSec) * time.Second,
		ReadBufSize:  cfg.WebSocket.ReadBufferSize,
		WriteBufSize: cfg.WebSocket.WriteBufferSize,
	}

	// ── 9. Initialize Detection Engine ─────────────────────────────────
	engine := detector.NewEngine(
		&cfg.Detection,
		universe,
		bybitTradeCh, binanceTradeCh,
		bybitL2Ch, binanceL2Ch,
		confirmedPumpCh,
		priceTickCh,
	)

	// ── 10. Initialize Subsystems ──────────────────────────────────────
	sim := trader.NewSimulator(&cfg.Trading, repo, engine, confirmedPumpCh, telegramCh)
	mon := trader.NewMonitor(repo, engine, priceTickCh)

	// ── 11. Launch All Goroutines ──────────────────────────────────────
	var wg sync.WaitGroup

	// G1: Bybit WebSocket Client
	bybitWS := exchange.NewBybitWSClient(universe, bybitTradeCh, bybitL2Ch, wsCfg)
	bybitWS.Start(ctx)
	log.Println("[MAIN] Bybit WebSocket client started")

	// G2: Binance WebSocket Client
	binanceWS := exchange.NewBinanceWSClient(universe, binanceTradeCh, binanceL2Ch, wsCfg)
	binanceWS.Start(ctx)
	log.Println("[MAIN] Binance WebSocket client started")

	// G3: Detection Engine
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("[MAIN] detection engine started")
		engine.Run(ctx)
	}()

	// G4: Trade Simulator
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("[MAIN] trade simulator started")
		sim.Run(ctx)
	}()

	// G5: Position Monitor (load open scenarios then watch)
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("[MAIN] position monitor started")
		mon.Run(ctx)
	}()

	// G6: Telegram Notifier
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("[MAIN] Telegram notifier started")
		tgNotifier.Run(ctx)
	}()

	// G7: Periodic DB refresh for monitor (picks up new trades from simulator)
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := mon.RefreshFromDB(ctx); err != nil {
					log.Printf("[MAIN] monitor refresh error: %v", err)
				}
			}
		}
	}()

	// G8: Periodic stats logging
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				stats, err := repo.GetStats(ctx)
				if err != nil {
					log.Printf("[MAIN] stats error: %v", err)
					continue
				}
				log.Printf("[STATS] signals=%d trades=%d open=%d wins=%d losses=%d avgWin=%.2f%% avgLoss=%.2f%%",
					stats.TotalSignals, stats.TotalTrades, stats.OpenScenarios,
					stats.ClosedSuccess, stats.ClosedFailed,
					stats.AvgWinPnlPct, stats.AvgLossPnlPct)
			}
		}
	}()

	// G9: Web Dashboard
	if cfg.Dashboard.Enabled {
		dash := dashboard.NewServer(&cfg.Dashboard, repo)
		dash.Start(ctx)
		log.Printf("[MAIN] dashboard started on %s", cfg.Dashboard.ListenAddr)
	}

	log.Println("[MAIN] ══════════════════════════════════════════════════")
	log.Println("[MAIN]  Pump & Dump Tracker RUNNING")
	log.Printf("[MAIN]  Universe: %d pairs | Notional: $%.0f", len(universe), cfg.Trading.NotionalUSDT)
	log.Printf("[MAIN]  Detection: Z>%.1f | BuyRatio>%.0f%% | Imbalance>%.1fx",
		cfg.Detection.ZScoreThreshold, cfg.Detection.BuyVolumeRatioMin*100, cfg.Detection.ImbalanceRatioMin)
	log.Println("[MAIN] ══════════════════════════════════════════════════")

	// ── 12. Send startup message to Telegram ───────────────────────────
	tgNotifier.SendDirect("🟢 PUMP HUNTER AKTİF: Sistem Bybit ve Binance üzerinde eşzamanlı taramaya başladı.")

	// ── 13. Block until OS signal ──────────────────────────────────────
	select {
	case sig := <-sigCh:
		log.Printf("[MAIN] received signal %v, shutting down...", sig)
		cancel()
	case <-ctx.Done():
	}

	// ── 14. Wait for goroutines to drain ───────────────────────────────
	wg.Wait()

	// ── 15. Graceful shutdown ──────────────────────────────────────────
	bybitWS.Stop()
	binanceWS.Stop()

	// ── 16. Send shutdown message to Telegram ──────────────────────────
	tgNotifier.SendDirect("🔴 PUMP HUNTER KAPANDI: Sistem taramayı durdurdu.")
	log.Println("[MAIN] shutdown complete")
}

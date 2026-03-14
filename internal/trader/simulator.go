package trader

import (
	"context"
	"log"
	"time"

	"github.com/spymeta/pump-dump-tracker/internal/config"
	"github.com/spymeta/pump-dump-tracker/internal/detector"
	"github.com/spymeta/pump-dump-tracker/internal/exchange"
	"github.com/spymeta/pump-dump-tracker/internal/store"
)

// Simulator consumes ConfirmedPump signals, creates simulated trades and scenarios in SQLite.
type Simulator struct {
	cfg         *config.TradingConfig
	repo        *store.Repository
	engine      *detector.Engine
	pumpCh      <-chan exchange.ConfirmedPump
	telegramCh  chan<- exchange.TelegramAlert
}

// NewSimulator creates a new trade simulator.
func NewSimulator(
	cfg *config.TradingConfig,
	repo *store.Repository,
	engine *detector.Engine,
	pumpCh <-chan exchange.ConfirmedPump,
	telegramCh chan<- exchange.TelegramAlert,
) *Simulator {
	return &Simulator{
		cfg:        cfg,
		repo:       repo,
		engine:     engine,
		pumpCh:     pumpCh,
		telegramCh: telegramCh,
	}
}

// Run starts the simulator goroutine. Blocks until ctx is cancelled.
func (s *Simulator) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case pump, ok := <-s.pumpCh:
			if !ok {
				return
			}
			s.handlePump(ctx, pump)
		}
	}
}

func (s *Simulator) handlePump(ctx context.Context, pump exchange.ConfirmedPump) {
	entryPrice := pump.BybitSignal.BestAskBybit
	if entryPrice <= 0 {
		log.Printf("[SIMULATOR] skipping %s: invalid entry price %.8f", pump.Symbol, entryPrice)
		return
	}

	// Compute simulated quantity from fixed notional
	quantity := s.cfg.NotionalUSDT / entryPrice
	now := time.Now().UnixMilli()

	// Insert signal
	sigRec := &store.SignalRecord{
		Symbol:           pump.Symbol,
		BybitZScore:      pump.BybitSignal.ZScore,
		BinanceZScore:    pump.BinanceSignal.ZScore,
		BybitBuyRatio:    pump.BybitSignal.BuyVolumeRatio,
		BinanceBuyRatio:  pump.BinanceSignal.BuyVolumeRatio,
		BybitImbalance:   pump.BybitSignal.ImbalanceRatio,
		BinanceImbalance: pump.BinanceSignal.ImbalanceRatio,
		DetectedAt:       pump.ConfirmedAt,
	}

	signalID, err := s.repo.InsertSignal(ctx, sigRec)
	if err != nil {
		log.Printf("[SIMULATOR] insert signal error: %v", err)
		return
	}

	// Insert trade
	tradeRec := &store.TradeRecord{
		SignalID:   signalID,
		Symbol:     pump.Symbol,
		EntryPrice: entryPrice,
		Quantity:   quantity,
		EnteredAt:  now,
	}

	tradeID, err := s.repo.InsertTrade(ctx, tradeRec)
	if err != nil {
		log.Printf("[SIMULATOR] insert trade error: %v", err)
		return
	}

	// Insert 3 TP scenarios
	slPrice := entryPrice * (1 - s.cfg.SLPct/100.0)

	for _, tpPct := range s.cfg.TPLevels {
		tpPrice := entryPrice * (1 + tpPct/100.0)
		scenRec := &store.ScenarioRecord{
			TradeID: tradeID,
			TPPct:   tpPct,
			TPPrice: tpPrice,
			SLPrice: slPrice,
			Status:  "Open",
		}

		if _, err := s.repo.InsertScenario(ctx, scenRec); err != nil {
			log.Printf("[SIMULATOR] insert scenario (TP %.1f%%) error: %v", tpPct, err)
		}
	}

	// Register symbol for price tick monitoring
	s.engine.AddActiveSymbol(pump.Symbol)

	log.Printf("[SIMULATOR] TRADE OPENED: %s @ %.8f (qty=%.6f, notional=$%.2f) | TP=[%.1f%%, %.1f%%, %.1f%%] SL=%.1f%%",
		pump.Symbol, entryPrice, quantity, s.cfg.NotionalUSDT,
		s.cfg.TPLevels[0], s.cfg.TPLevels[1], s.cfg.TPLevels[2], s.cfg.SLPct)

	// Send Telegram alert (non-blocking)
	select {
	case s.telegramCh <- exchange.TelegramAlert{
		Symbol:           pump.Symbol,
		EntryPrice:       entryPrice,
		BuyVolumeRatio:   pump.BybitSignal.BuyVolumeRatio,
		ZScore:           pump.BybitSignal.ZScore,
		BybitImbalance:   pump.BybitSignal.ImbalanceRatio,
		BinanceImbalance: pump.BinanceSignal.ImbalanceRatio,
		Timestamp:        now,
	}:
	default:
		log.Printf("[SIMULATOR] telegramCh full, alert dropped for %s", pump.Symbol)
	}
}

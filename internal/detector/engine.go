package detector

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/spymeta/pump-dump-tracker/internal/config"
	"github.com/spymeta/pump-dump-tracker/internal/exchange"
	"github.com/spymeta/pump-dump-tracker/internal/orderbook"
)

// Engine is the dual-confirmation detection engine.
// It consumes trade + L2 channels from both exchanges and emits ConfirmedPumps.
type Engine struct {
	cfg *config.DetectionConfig

	// Per-symbol state
	mu          sync.RWMutex
	accumulators map[string]map[string]*TradeAccumulator // symbol → exchange → accumulator
	orderbooks   map[string]map[string]*orderbook.LocalOrderBook // symbol → exchange → OB

	// Pending single-exchange anomaly signals awaiting dual confirmation
	pendingMu sync.Mutex
	pending   map[string][]exchange.AnomalySignal // symbol → recent signals

	// Input channels
	bybitTradeCh   <-chan exchange.NormalizedTrade
	binanceTradeCh <-chan exchange.NormalizedTrade
	bybitL2Ch      <-chan exchange.L2Delta
	binanceL2Ch    <-chan exchange.L2Delta

	// Output channels
	confirmedPumpCh chan<- exchange.ConfirmedPump
	priceTickCh     chan<- exchange.NormalizedTrade

	// Active position symbols for price tick fan-out
	activeSymMu sync.RWMutex
	activeSyms  map[string]struct{}
}

// NewEngine creates a new detection engine.
func NewEngine(
	cfg *config.DetectionConfig,
	symbols []string,
	bybitTradeCh, binanceTradeCh <-chan exchange.NormalizedTrade,
	bybitL2Ch, binanceL2Ch <-chan exchange.L2Delta,
	confirmedPumpCh chan<- exchange.ConfirmedPump,
	priceTickCh chan<- exchange.NormalizedTrade,
) *Engine {
	e := &Engine{
		cfg:             cfg,
		accumulators:    make(map[string]map[string]*TradeAccumulator, len(symbols)),
		orderbooks:      make(map[string]map[string]*orderbook.LocalOrderBook, len(symbols)),
		pending:         make(map[string][]exchange.AnomalySignal),
		bybitTradeCh:    bybitTradeCh,
		binanceTradeCh:  binanceTradeCh,
		bybitL2Ch:       bybitL2Ch,
		binanceL2Ch:     binanceL2Ch,
		confirmedPumpCh: confirmedPumpCh,
		priceTickCh:     priceTickCh,
		activeSyms:      make(map[string]struct{}),
	}

	// Initialize per-symbol state
	for _, sym := range symbols {
		e.accumulators[sym] = map[string]*TradeAccumulator{
			"bybit":   NewTradeAccumulator(cfg.RollingWindowSec, cfg.BaselineWindowSec),
			"binance": NewTradeAccumulator(cfg.RollingWindowSec, cfg.BaselineWindowSec),
		}
		e.orderbooks[sym] = map[string]*orderbook.LocalOrderBook{
			"bybit":   orderbook.New(sym, "bybit"),
			"binance": orderbook.New(sym, "binance"),
		}
	}

	return e
}

// GetOrderBook returns the order book for a given symbol and exchange.
func (e *Engine) GetOrderBook(symbol, exch string) *orderbook.LocalOrderBook {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if m, ok := e.orderbooks[symbol]; ok {
		return m[exch]
	}
	return nil
}

// AddActiveSymbol registers a symbol for price tick fan-out (open position).
func (e *Engine) AddActiveSymbol(symbol string) {
	e.activeSymMu.Lock()
	e.activeSyms[symbol] = struct{}{}
	e.activeSymMu.Unlock()
}

// RemoveActiveSymbol unregisters a symbol from price tick fan-out.
func (e *Engine) RemoveActiveSymbol(symbol string) {
	e.activeSymMu.Lock()
	delete(e.activeSyms, symbol)
	e.activeSymMu.Unlock()
}

// Run starts the engine's processing goroutines. Blocks until ctx is cancelled.
func (e *Engine) Run(ctx context.Context) {
	var wg sync.WaitGroup

	// G1: Bybit trade consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case t, ok := <-e.bybitTradeCh:
				if !ok {
					return
				}
				e.handleTrade(t)
			}
		}
	}()

	// G2: Binance trade consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case t, ok := <-e.binanceTradeCh:
				if !ok {
					return
				}
				e.handleTrade(t)
			}
		}
	}()

	// G3: Bybit L2 consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case delta, ok := <-e.bybitL2Ch:
				if !ok {
					return
				}
				e.handleL2(delta)
			}
		}
	}()

	// G4: Binance L2 consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case delta, ok := <-e.binanceL2Ch:
				if !ok {
					return
				}
				e.handleL2(delta)
			}
		}
	}()

	// G5: Periodic eviction of stale trades
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.evictStale()
			}
		}
	}()

	// G6: Periodic cleanup of expired pending signals
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.cleanPending()
			}
		}
	}()

	wg.Wait()
}

func (e *Engine) handleTrade(t exchange.NormalizedTrade) {
	e.mu.RLock()
	accMap, ok := e.accumulators[t.Symbol]
	e.mu.RUnlock()
	if !ok {
		return
	}

	acc, ok := accMap[t.Exchange]
	if !ok {
		return
	}

	acc.AddTrade(t)

	// Fan-out price ticks for open positions
	e.activeSymMu.RLock()
	_, isActive := e.activeSyms[t.Symbol]
	e.activeSymMu.RUnlock()
	if isActive && t.Exchange == "bybit" {
		select {
		case e.priceTickCh <- t:
		default:
		}
	}

	// Check for anomaly on this exchange+symbol
	e.checkAnomaly(t.Symbol, t.Exchange)
}

func (e *Engine) handleL2(delta exchange.L2Delta) {
	e.mu.RLock()
	obMap, ok := e.orderbooks[delta.Symbol]
	e.mu.RUnlock()
	if !ok {
		return
	}

	ob, ok := obMap[delta.Exchange]
	if !ok {
		return
	}

	ob.Apply(delta)
}

func (e *Engine) checkAnomaly(symbol, exch string) {
	// Get accumulator stats
	e.mu.RLock()
	acc := e.accumulators[symbol][exch]
	ob := e.orderbooks[symbol][exch]
	e.mu.RUnlock()

	buyRatio, zScore, valid := acc.Stats()
	if !valid {
		return
	}

	// Check statistical anomaly thresholds
	if buyRatio < e.cfg.BuyVolumeRatioMin || zScore < e.cfg.ZScoreThreshold {
		return
	}

	// Check order book imbalance
	imbalance, ibValid := ComputeImbalanceRatio(ob, 1.0) // 1% band
	if !ibValid || imbalance < e.cfg.ImbalanceRatioMin {
		return
	}

	// Get best ask from Bybit for entry price simulation
	e.mu.RLock()
	bybitOB := e.orderbooks[symbol]["bybit"]
	e.mu.RUnlock()
	bestAsk := bybitOB.BestAsk()

	signal := exchange.AnomalySignal{
		Exchange:       exch,
		Symbol:         symbol,
		BuyVolumeRatio: buyRatio,
		ZScore:         zScore,
		ImbalanceRatio: imbalance,
		BestAskBybit:   bestAsk,
		Timestamp:      time.Now().UnixMilli(),
	}

	log.Printf("[DETECT] anomaly on %s/%s: buyRatio=%.3f zScore=%.2f imbalance=%.2f",
		exch, symbol, buyRatio, zScore, imbalance)

	// Try dual-confirmation
	e.tryDualConfirm(signal)
}

func (e *Engine) tryDualConfirm(signal exchange.AnomalySignal) {
	e.pendingMu.Lock()
	defer e.pendingMu.Unlock()

	symbol := signal.Symbol
	windowMs := e.cfg.DualConfirmWindowMs

	// Check if there's a pending signal from the OTHER exchange
	signals := e.pending[symbol]
	for i, prev := range signals {
		if prev.Exchange == signal.Exchange {
			continue // same exchange, skip
		}

		// Check temporal proximity
		diff := signal.Timestamp - prev.Timestamp
		if diff < 0 {
			diff = -diff
		}
		if diff <= windowMs {
			// DUAL CONFIRMATION!
			var bybitSig, binanceSig exchange.AnomalySignal
			if signal.Exchange == "bybit" {
				bybitSig = signal
				binanceSig = prev
			} else {
				bybitSig = prev
				binanceSig = signal
			}

			// Use latest Bybit best ask
			if bybitSig.BestAskBybit == 0 {
				e.mu.RLock()
				ob := e.orderbooks[symbol]["bybit"]
				e.mu.RUnlock()
				bybitSig.BestAskBybit = ob.BestAsk()
			}

			confirmed := exchange.ConfirmedPump{
				Symbol:        symbol,
				BybitSignal:   bybitSig,
				BinanceSignal: binanceSig,
				ConfirmedAt:   time.Now().UnixMilli(),
			}

			log.Printf("[DETECT] *** CONFIRMED PUMP: %s *** bybit_z=%.2f binance_z=%.2f",
				symbol, bybitSig.ZScore, binanceSig.ZScore)

			select {
			case e.confirmedPumpCh <- confirmed:
			default:
				log.Printf("[DETECT] WARNING: confirmedPumpCh full, dropping signal for %s", symbol)
			}

			// Remove the consumed pending signal
			e.pending[symbol] = append(signals[:i], signals[i+1:]...)
			return
		}
	}

	// No match yet — store as pending
	e.pending[symbol] = append(e.pending[symbol], signal)
}

func (e *Engine) evictStale() {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, accMap := range e.accumulators {
		for _, acc := range accMap {
			acc.Evict()
		}
	}
}

func (e *Engine) cleanPending() {
	e.pendingMu.Lock()
	defer e.pendingMu.Unlock()

	cutoff := time.Now().UnixMilli() - e.cfg.DualConfirmWindowMs*2
	for sym, signals := range e.pending {
		var kept []exchange.AnomalySignal
		for _, s := range signals {
			if s.Timestamp >= cutoff {
				kept = append(kept, s)
			}
		}
		if len(kept) == 0 {
			delete(e.pending, sym)
		} else {
			e.pending[sym] = kept
		}
	}
}

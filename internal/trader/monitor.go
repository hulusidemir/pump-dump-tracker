package trader

import (
	"context"
	"log"
	"sync"

	"github.com/spymeta/pump-dump-tracker/internal/detector"
	"github.com/spymeta/pump-dump-tracker/internal/exchange"
	"github.com/spymeta/pump-dump-tracker/internal/store"
)

// Monitor watches price ticks and resolves open TP/SL scenarios.
type Monitor struct {
	repo        *store.Repository
	engine      *detector.Engine
	priceTickCh <-chan exchange.NormalizedTrade

	mu        sync.RWMutex
	scenarios map[int64]*store.OpenScenarioView // scenarioID → view
	bySymbol  map[string][]int64                // symbol → scenario IDs
}

// NewMonitor creates a new position monitor.
func NewMonitor(repo *store.Repository, engine *detector.Engine, priceTickCh <-chan exchange.NormalizedTrade) *Monitor {
	return &Monitor{
		repo:        repo,
		engine:      engine,
		priceTickCh: priceTickCh,
		scenarios:   make(map[int64]*store.OpenScenarioView),
		bySymbol:    make(map[string][]int64),
	}
}

// Run loads open scenarios from DB and begins monitoring. Blocks until ctx is cancelled.
func (m *Monitor) Run(ctx context.Context) {
	// Load existing open scenarios from DB
	if err := m.loadFromDB(ctx); err != nil {
		log.Printf("[MONITOR] failed to load open scenarios: %v", err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case tick, ok := <-m.priceTickCh:
			if !ok {
				return
			}
			m.handleTick(ctx, tick)
		}
	}
}

// AddScenarios registers new scenarios for monitoring (called by simulator indirectly via DB).
func (m *Monitor) RefreshFromDB(ctx context.Context) error {
	return m.loadFromDB(ctx)
}

func (m *Monitor) loadFromDB(ctx context.Context) error {
	views, err := m.repo.LoadOpenScenarios(ctx)
	if err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Rebuild maps
	m.scenarios = make(map[int64]*store.OpenScenarioView, len(views))
	m.bySymbol = make(map[string][]int64)

	for i := range views {
		v := &views[i]
		m.scenarios[v.ScenarioID] = v
		m.bySymbol[v.Symbol] = append(m.bySymbol[v.Symbol], v.ScenarioID)
		m.engine.AddActiveSymbol(v.Symbol)
	}

	log.Printf("[MONITOR] loaded %d open scenarios across %d symbols", len(views), len(m.bySymbol))
	return nil
}

func (m *Monitor) handleTick(ctx context.Context, tick exchange.NormalizedTrade) {
	m.mu.RLock()
	ids, ok := m.bySymbol[tick.Symbol]
	if !ok || len(ids) == 0 {
		m.mu.RUnlock()
		return
	}

	// Copy IDs to avoid holding lock during DB operations
	idsCopy := make([]int64, len(ids))
	copy(idsCopy, ids)
	m.mu.RUnlock()

	price := tick.Price

	for _, scenID := range idsCopy {
		m.mu.RLock()
		scen, exists := m.scenarios[scenID]
		m.mu.RUnlock()
		if !exists {
			continue
		}

		var status string
		var closePrice float64
		var pnlPct float64

		if price >= scen.TPPrice {
			// Take Profit hit
			status = "Closed_Success"
			closePrice = price
			pnlPct = ((closePrice - scen.EntryPrice) / scen.EntryPrice) * 100
		} else if price <= scen.SLPrice {
			// Stop Loss hit
			status = "Closed_Failed"
			closePrice = price
			pnlPct = ((closePrice - scen.EntryPrice) / scen.EntryPrice) * 100
		} else {
			continue
		}

		// Close the scenario in DB
		if err := m.repo.CloseScenario(ctx, scenID, status, closePrice, pnlPct); err != nil {
			log.Printf("[MONITOR] close scenario %d error: %v", scenID, err)
			continue
		}

		log.Printf("[MONITOR] scenario %d %s: %s @ %.8f → %.8f (PnL: %.2f%%)",
			scenID, status, scen.Symbol, scen.EntryPrice, closePrice, pnlPct)

		// Remove from in-memory tracking
		m.mu.Lock()
		delete(m.scenarios, scenID)
		// Clean up bySymbol
		symIDs := m.bySymbol[scen.Symbol]
		for i, id := range symIDs {
			if id == scenID {
				m.bySymbol[scen.Symbol] = append(symIDs[:i], symIDs[i+1:]...)
				break
			}
		}
		// If no more scenarios for this symbol, remove from active tracking
		if len(m.bySymbol[scen.Symbol]) == 0 {
			delete(m.bySymbol, scen.Symbol)
			m.engine.RemoveActiveSymbol(scen.Symbol)
		}
		m.mu.Unlock()
	}
}

package store

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"
)

// Repository provides async database operations for signals, trades, and scenarios.
type Repository struct {
	db *sql.DB
}

// NewRepository creates a new Repository.
func NewRepository(db *sql.DB) *Repository {
	return &Repository{db: db}
}

// SignalRecord maps to the signals table.
type SignalRecord struct {
	ID               int64
	Symbol           string
	BybitZScore      float64
	BinanceZScore    float64
	BybitBuyRatio    float64
	BinanceBuyRatio  float64
	BybitImbalance   float64
	BinanceImbalance float64
	DetectedAt       int64
}

// TradeRecord maps to the trades table.
type TradeRecord struct {
	ID         int64
	SignalID   int64
	Symbol     string
	EntryPrice float64
	Quantity   float64
	EnteredAt  int64
}

// ScenarioRecord maps to the scenarios table.
type ScenarioRecord struct {
	ID         int64
	TradeID    int64
	TPPct      float64
	TPPrice    float64
	SLPrice    float64
	Status     string
	ClosePrice sql.NullFloat64
	ClosedAt   sql.NullInt64
	PnlPct     sql.NullFloat64
}

// InsertSignal inserts a new signal record and returns its ID.
func (r *Repository) InsertSignal(ctx context.Context, rec *SignalRecord) (int64, error) {
	result, err := r.db.ExecContext(ctx,
		`INSERT INTO signals (symbol, bybit_z_score, binance_z_score, bybit_buy_ratio, binance_buy_ratio, bybit_imbalance, binance_imbalance, detected_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.Symbol, rec.BybitZScore, rec.BinanceZScore,
		rec.BybitBuyRatio, rec.BinanceBuyRatio,
		rec.BybitImbalance, rec.BinanceImbalance,
		rec.DetectedAt,
	)
	if err != nil {
		return 0, fmt.Errorf("store: insert signal: %w", err)
	}
	return result.LastInsertId()
}

// InsertTrade inserts a new trade record and returns its ID.
func (r *Repository) InsertTrade(ctx context.Context, rec *TradeRecord) (int64, error) {
	result, err := r.db.ExecContext(ctx,
		`INSERT INTO trades (signal_id, symbol, entry_price, quantity, entered_at)
		 VALUES (?, ?, ?, ?, ?)`,
		rec.SignalID, rec.Symbol, rec.EntryPrice, rec.Quantity, rec.EnteredAt,
	)
	if err != nil {
		return 0, fmt.Errorf("store: insert trade: %w", err)
	}
	return result.LastInsertId()
}

// InsertScenario inserts a new scenario record.
func (r *Repository) InsertScenario(ctx context.Context, rec *ScenarioRecord) (int64, error) {
	result, err := r.db.ExecContext(ctx,
		`INSERT INTO scenarios (trade_id, tp_pct, tp_price, sl_price, status)
		 VALUES (?, ?, ?, ?, ?)`,
		rec.TradeID, rec.TPPct, rec.TPPrice, rec.SLPrice, rec.Status,
	)
	if err != nil {
		return 0, fmt.Errorf("store: insert scenario: %w", err)
	}
	return result.LastInsertId()
}

// CloseScenario marks a scenario as closed with the given status, price, and PnL.
func (r *Repository) CloseScenario(ctx context.Context, scenarioID int64, status string, closePrice, pnlPct float64) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE scenarios SET status = ?, close_price = ?, closed_at = ?, pnl_pct = ? WHERE id = ?`,
		status, closePrice, time.Now().UnixMilli(), pnlPct, scenarioID,
	)
	if err != nil {
		return fmt.Errorf("store: close scenario %d: %w", scenarioID, err)
	}
	return nil
}

// OpenScenarioView is a joined view for the position monitor.
type OpenScenarioView struct {
	ScenarioID int64
	TradeID    int64
	Symbol     string
	EntryPrice float64
	TPPct      float64
	TPPrice    float64
	SLPrice    float64
}

// LoadOpenScenarios returns all scenarios with status='Open', joined with trades.
func (r *Repository) LoadOpenScenarios(ctx context.Context) ([]OpenScenarioView, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT s.id, s.trade_id, t.symbol, t.entry_price, s.tp_pct, s.tp_price, s.sl_price
		 FROM scenarios s
		 JOIN trades t ON s.trade_id = t.id
		 WHERE s.status = 'Open'`,
	)
	if err != nil {
		return nil, fmt.Errorf("store: load open scenarios: %w", err)
	}
	defer rows.Close()

	var views []OpenScenarioView
	for rows.Next() {
		var v OpenScenarioView
		if err := rows.Scan(&v.ScenarioID, &v.TradeID, &v.Symbol, &v.EntryPrice, &v.TPPct, &v.TPPrice, &v.SLPrice); err != nil {
			log.Printf("[STORE] scan open scenario: %v", err)
			continue
		}
		views = append(views, v)
	}
	return views, rows.Err()
}

// GetTradeStats returns summary statistics for analysis.
type TradeStats struct {
	TotalSignals    int
	TotalTrades     int
	OpenScenarios   int
	ClosedSuccess   int
	ClosedFailed    int
	AvgWinPnlPct    float64
	AvgLossPnlPct   float64
}

// GetStats returns aggregate trade statistics.
func (r *Repository) GetStats(ctx context.Context) (*TradeStats, error) {
	stats := &TradeStats{}

	err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM signals`).Scan(&stats.TotalSignals)
	if err != nil {
		return nil, err
	}
	err = r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM trades`).Scan(&stats.TotalTrades)
	if err != nil {
		return nil, err
	}
	err = r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM scenarios WHERE status = 'Open'`).Scan(&stats.OpenScenarios)
	if err != nil {
		return nil, err
	}
	err = r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM scenarios WHERE status = 'Closed_Success'`).Scan(&stats.ClosedSuccess)
	if err != nil {
		return nil, err
	}
	err = r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM scenarios WHERE status = 'Closed_Failed'`).Scan(&stats.ClosedFailed)
	if err != nil {
		return nil, err
	}

	var avgWin, avgLoss sql.NullFloat64
	_ = r.db.QueryRowContext(ctx, `SELECT AVG(pnl_pct) FROM scenarios WHERE status = 'Closed_Success'`).Scan(&avgWin)
	_ = r.db.QueryRowContext(ctx, `SELECT AVG(pnl_pct) FROM scenarios WHERE status = 'Closed_Failed'`).Scan(&avgLoss)
	if avgWin.Valid {
		stats.AvgWinPnlPct = avgWin.Float64
	}
	if avgLoss.Valid {
		stats.AvgLossPnlPct = avgLoss.Float64
	}

	return stats, nil
}

// ─── Dashboard Queries ─────────────────────────────────────────────────────

// DashboardSignal is a recent signal row for the dashboard view.
type DashboardSignal struct {
	ID               int64
	Symbol           string
	BybitZScore      float64
	BinanceZScore    float64
	BybitBuyRatio    float64
	BinanceBuyRatio  float64
	BybitImbalance   float64
	BinanceImbalance float64
	DetectedAt       int64
	DetectedAtFmt    string // formatted for display
}

// RecentSignals returns the N most recent signals, newest first.
func (r *Repository) RecentSignals(ctx context.Context, limit int) ([]DashboardSignal, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT id, symbol, bybit_z_score, binance_z_score, bybit_buy_ratio, binance_buy_ratio, bybit_imbalance, binance_imbalance, detected_at
		 FROM signals ORDER BY detected_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("store: recent signals: %w", err)
	}
	defer rows.Close()

	var out []DashboardSignal
	for rows.Next() {
		var s DashboardSignal
		if err := rows.Scan(&s.ID, &s.Symbol, &s.BybitZScore, &s.BinanceZScore, &s.BybitBuyRatio, &s.BinanceBuyRatio, &s.BybitImbalance, &s.BinanceImbalance, &s.DetectedAt); err != nil {
			continue
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// DashboardTrade is a trade + its 3 scenarios grouped for dashboard display.
type DashboardTrade struct {
	TradeID    int64
	Symbol     string
	EntryPrice float64
	Quantity   float64
	EnteredAt  int64
	EnteredFmt string
	Scenarios  []DashboardScenario
}

// DashboardScenario is one TP/SL scenario row for the dashboard.
type DashboardScenario struct {
	ID         int64
	TPPct      float64
	TPPrice    float64
	SLPrice    float64
	Status     string
	ClosePrice float64
	PnlPct     float64
	ClosedFmt  string
}

// RecentTrades returns the N most recent trades with their scenarios, newest first.
func (r *Repository) RecentTrades(ctx context.Context, limit int) ([]DashboardTrade, error) {
	tradeRows, err := r.db.QueryContext(ctx,
		`SELECT id, symbol, entry_price, quantity, entered_at
		 FROM trades ORDER BY entered_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("store: recent trades: %w", err)
	}
	defer tradeRows.Close()

	var trades []DashboardTrade
	var tradeIDs []int64
	idxMap := make(map[int64]int) // trade_id → index in trades slice

	for tradeRows.Next() {
		var t DashboardTrade
		if err := tradeRows.Scan(&t.TradeID, &t.Symbol, &t.EntryPrice, &t.Quantity, &t.EnteredAt); err != nil {
			continue
		}
		idxMap[t.TradeID] = len(trades)
		tradeIDs = append(tradeIDs, t.TradeID)
		trades = append(trades, t)
	}
	if err := tradeRows.Err(); err != nil {
		return nil, err
	}

	if len(tradeIDs) == 0 {
		return trades, nil
	}

	// Fetch all scenarios for these trades in one query
	placeholders := ""
	args := make([]interface{}, len(tradeIDs))
	for i, id := range tradeIDs {
		if i > 0 {
			placeholders += ","
		}
		placeholders += "?"
		args[i] = id
	}

	scenRows, err := r.db.QueryContext(ctx,
		`SELECT id, trade_id, tp_pct, tp_price, sl_price, status, COALESCE(close_price, 0), COALESCE(pnl_pct, 0), COALESCE(closed_at, 0)
		 FROM scenarios WHERE trade_id IN (`+placeholders+`) ORDER BY tp_pct ASC`, args...)
	if err != nil {
		return nil, fmt.Errorf("store: trade scenarios: %w", err)
	}
	defer scenRows.Close()

	for scenRows.Next() {
		var s DashboardScenario
		var tradeID int64
		var closedAt int64
		if err := scenRows.Scan(&s.ID, &tradeID, &s.TPPct, &s.TPPrice, &s.SLPrice, &s.Status, &s.ClosePrice, &s.PnlPct, &closedAt); err != nil {
			continue
		}
		if idx, ok := idxMap[tradeID]; ok {
			trades[idx].Scenarios = append(trades[idx].Scenarios, s)
		}
	}

	return trades, scenRows.Err()
}

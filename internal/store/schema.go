package store

import (
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3"
)

// InitDB opens (or creates) the SQLite database and applies schema migrations.
func InitDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite3", path+"?_journal_mode=WAL&_synchronous=NORMAL&_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("store: open db: %w", err)
	}

	// WAL mode allows concurrent reads; keep writer serialization via busy_timeout.
	// Allow up to 4 connections so dashboard reads don't block behind writer.
	db.SetMaxOpenConns(4)

	if err := migrate(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: migrate: %w", err)
	}

	return db, nil
}

func migrate(db *sql.DB) error {
	schema := `
	CREATE TABLE IF NOT EXISTS signals (
		id                INTEGER PRIMARY KEY AUTOINCREMENT,
		symbol            TEXT    NOT NULL,
		bybit_z_score     REAL    NOT NULL,
		binance_z_score   REAL    NOT NULL,
		bybit_buy_ratio   REAL    NOT NULL,
		binance_buy_ratio REAL    NOT NULL,
		bybit_imbalance   REAL    NOT NULL,
		binance_imbalance REAL    NOT NULL,
		detected_at       INTEGER NOT NULL
	);

	CREATE TABLE IF NOT EXISTS trades (
		id          INTEGER PRIMARY KEY AUTOINCREMENT,
		signal_id   INTEGER NOT NULL REFERENCES signals(id),
		symbol      TEXT    NOT NULL,
		entry_price REAL    NOT NULL,
		quantity    REAL    NOT NULL,
		entered_at  INTEGER NOT NULL
	);

	CREATE TABLE IF NOT EXISTS scenarios (
		id          INTEGER PRIMARY KEY AUTOINCREMENT,
		trade_id    INTEGER NOT NULL REFERENCES trades(id),
		tp_pct      REAL    NOT NULL,
		tp_price    REAL    NOT NULL,
		sl_price    REAL    NOT NULL,
		status      TEXT    NOT NULL DEFAULT 'Open',
		close_price REAL,
		closed_at   INTEGER,
		pnl_pct     REAL
	);

	CREATE INDEX IF NOT EXISTS idx_scenarios_open ON scenarios(status) WHERE status = 'Open';
	CREATE INDEX IF NOT EXISTS idx_trades_symbol  ON trades(symbol);
	`

	_, err := db.Exec(schema)
	return err
}

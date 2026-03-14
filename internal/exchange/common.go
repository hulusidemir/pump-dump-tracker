package exchange

// NormalizedTrade is the canonical trade event fed into detection channels.
type NormalizedTrade struct {
	Exchange  string  // "bybit" | "binance"
	Symbol    string  // e.g. "BTCUSDT"
	Price     float64
	Quantity  float64
	IsBuyer   bool    // true = taker buy (aggressor is buyer)
	Timestamp int64   // unix milliseconds
}

// PriceLevel represents a single price level in the order book.
type PriceLevel struct {
	Price    float64
	Quantity float64
}

// L2Delta represents an incremental Level-2 order book update.
type L2Delta struct {
	Exchange string
	Symbol   string
	Bids     []PriceLevel // changed/new bid levels (qty=0 → remove)
	Asks     []PriceLevel // changed/new ask levels (qty=0 → remove)
	SeqID    uint64
	IsSnap   bool // true if this is a full snapshot (replace all)
}

// AnomalySignal is emitted when statistical + OB conditions pass on ONE exchange.
type AnomalySignal struct {
	Exchange       string
	Symbol         string
	BuyVolumeRatio float64
	ZScore         float64
	ImbalanceRatio float64
	BestAskBybit   float64
	Timestamp      int64
}

// ConfirmedPump is produced when both Bybit AND Binance fire AnomalySignals
// for the same symbol within the dual-confirmation window.
type ConfirmedPump struct {
	Symbol        string
	BybitSignal   AnomalySignal
	BinanceSignal AnomalySignal
	ConfirmedAt   int64
}

// TelegramAlert is the payload sent to the Telegram notifier goroutine.
type TelegramAlert struct {
	Symbol         string
	EntryPrice     float64
	BuyVolumeRatio float64
	ZScore         float64
	BybitImbalance float64
	BinanceImbalance float64
	Timestamp      int64
}

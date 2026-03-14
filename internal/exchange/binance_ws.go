package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/spymeta/pump-dump-tracker/pkg/ws"
)

const (
	binanceWSBase = "wss://stream.binance.com:9443/stream?streams="
	// Binance allows up to 1024 streams per combined connection.
	binanceMaxStreamsPerConn = 200
)

// BinanceWSClient manages multiplexed Binance WebSocket connections.
type BinanceWSClient struct {
	symbols []string
	tradeCh chan<- NormalizedTrade
	l2Ch    chan<- L2Delta
	wsCfg   ws.ReconnectConfig
	conns   []*ws.ManagedConn
}

// NewBinanceWSClient creates a new Binance WS client.
func NewBinanceWSClient(symbols []string, tradeCh chan<- NormalizedTrade, l2Ch chan<- L2Delta, wsCfg ws.ReconnectConfig) *BinanceWSClient {
	return &BinanceWSClient{
		symbols: symbols,
		tradeCh: tradeCh,
		l2Ch:    l2Ch,
		wsCfg:   wsCfg,
	}
}

// Start launches all multiplexed connections using Binance combined streams.
func (bc *BinanceWSClient) Start(ctx context.Context) {
	for i := 0; i < len(bc.symbols); i += binanceMaxStreamsPerConn {
		end := i + binanceMaxStreamsPerConn
		if end > len(bc.symbols) {
			end = len(bc.symbols)
		}

		var streams []string
		for _, sym := range bc.symbols[i:end] {
			lower := strings.ToLower(sym)
			streams = append(streams, lower+"@trade")
			streams = append(streams, lower+"@depth@100ms")
		}

		url := binanceWSBase + strings.Join(streams, "/")
		mc := ws.NewManagedConn(url, bc.wsCfg, nil)

		streamsCopy := streams // capture for closure
		mc.OnConnect(func(c *websocket.Conn) error {
			log.Printf("[BINANCE-WS] connected with %d streams", len(streamsCopy))
			return nil // Binance combined stream auto-subscribes via URL
		})

		mc.OnMessage(func(_ int, data []byte) {
			bc.handleMessage(data)
		})

		mc.OnDisconnect(func(err error) {
			log.Printf("[BINANCE-WS] disconnected: %v", err)
		})

		mc.Start(ctx)
		bc.conns = append(bc.conns, mc)
	}

	log.Printf("[BINANCE-WS] launched %d connections for %d symbols", len(bc.conns), len(bc.symbols))
}

// Stop gracefully shuts down all connections.
func (bc *BinanceWSClient) Stop() {
	for _, mc := range bc.conns {
		mc.Stop()
	}
}

func (bc *BinanceWSClient) handleMessage(data []byte) {
	// Binance combined stream wraps data: {"stream":"<name>","data":{...}}
	var envelope struct {
		Stream string          `json:"stream"`
		Data   json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return
	}

	if envelope.Stream == "" {
		return
	}

	switch {
	case strings.HasSuffix(envelope.Stream, "@trade"):
		bc.handleTrade(envelope.Data)
	case strings.Contains(envelope.Stream, "@depth"):
		bc.handleDepth(envelope.Stream, envelope.Data)
	}
}

func (bc *BinanceWSClient) handleTrade(data json.RawMessage) {
	var t struct {
		EventType    string `json:"e"` // "trade" — must capture to prevent collision with E
		EventTime    int64  `json:"E"` // event timestamp ms
		Symbol       string `json:"s"`
		TradeID      int64  `json:"t"`
		Price        string `json:"p"`
		Quantity     string `json:"q"`
		BuyerOrderID int64  `json:"b"`
		SellerOrderID int64 `json:"a"`
		Time         int64  `json:"T"` // trade timestamp ms
		IsBuyerMaker bool   `json:"m"` // true = seller is maker
	}
	if err := json.Unmarshal(data, &t); err != nil {
		log.Printf("[BINANCE-WS] trade unmarshal error: %v", err)
		return
	}

	price, _ := strconv.ParseFloat(t.Price, 64)
	qty, _ := strconv.ParseFloat(t.Quantity, 64)

	select {
	case bc.tradeCh <- NormalizedTrade{
		Exchange:  "binance",
		Symbol:    t.Symbol,
		Price:     price,
		Quantity:  qty,
		IsBuyer:   !t.IsBuyerMaker, // Binance: m=true means maker is seller, so taker is buyer=false. Inverted.
		Timestamp: t.Time,
	}:
	default:
	}
}

func (bc *BinanceWSClient) handleDepth(stream string, data json.RawMessage) {
	// Extract symbol from stream name: "btcusdt@depth@100ms"
	parts := strings.Split(stream, "@")
	if len(parts) < 2 {
		return
	}
	symbol := strings.ToUpper(parts[0])

	var d struct {
		EventType string              `json:"e"` // "depthUpdate" — must capture to prevent collision with E
		EventTime int64               `json:"E"` // event timestamp ms
		Symbol    string              `json:"s"`
		FirstID   int64               `json:"U"` // first update ID in event
		FinalID   int64               `json:"u"` // final update ID in event
		Bids      [][]json.RawMessage `json:"b"` // [[price, qty], ...]
		Asks      [][]json.RawMessage `json:"a"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		log.Printf("[BINANCE-WS] depth unmarshal error for %s: %v", symbol, err)
		return
	}

	delta := L2Delta{
		Exchange: "binance",
		Symbol:   symbol,
		IsSnap:   false, // Binance depth stream sends diffs
		SeqID:    uint64(d.FinalID),
	}

	delta.Bids = parseBinanceLevels(d.Bids)
	delta.Asks = parseBinanceLevels(d.Asks)

	select {
	case bc.l2Ch <- delta:
	default:
	}
}

func parseBinanceLevels(raw [][]json.RawMessage) []PriceLevel {
	levels := make([]PriceLevel, 0, len(raw))
	for _, entry := range raw {
		if len(entry) < 2 {
			continue
		}
		var priceStr, qtyStr string
		if err := json.Unmarshal(entry[0], &priceStr); err != nil {
			continue
		}
		if err := json.Unmarshal(entry[1], &qtyStr); err != nil {
			continue
		}
		p, _ := strconv.ParseFloat(priceStr, 64)
		q, _ := strconv.ParseFloat(qtyStr, 64)
		levels = append(levels, PriceLevel{Price: p, Quantity: q})
	}
	return levels
}

// FetchBinanceDepthSnapshot fetches a full order book snapshot for initial sync.
func FetchBinanceDepthSnapshot(ctx context.Context, symbol string, limit int) (*L2Delta, error) {
	reqURL := fmt.Sprintf("%s/api/v3/depth?symbol=%s&limit=%d", binanceBaseURL, symbol, limit)
	client := &http.Client{Timeout: 10 * time.Second}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("binance depth snapshot request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("binance depth snapshot: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("binance depth read: %w", err)
	}

	var snap struct {
		LastUpdateID int64               `json:"lastUpdateId"`
		Bids         [][]json.RawMessage `json:"bids"`
		Asks         [][]json.RawMessage `json:"asks"`
	}
	if err := json.Unmarshal(body, &snap); err != nil {
		return nil, fmt.Errorf("binance depth decode: %w", err)
	}

	return &L2Delta{
		Exchange: "binance",
		Symbol:   symbol,
		IsSnap:   true,
		SeqID:    uint64(snap.LastUpdateID),
		Bids:     parseBinanceLevels(snap.Bids),
		Asks:     parseBinanceLevels(snap.Asks),
	}, nil
}

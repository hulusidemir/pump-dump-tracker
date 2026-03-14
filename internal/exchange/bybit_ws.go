package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/spymeta/pump-dump-tracker/pkg/ws"
)

const (
	bybitWSPublic = "wss://stream.bybit.com/v5/public/spot"
	// Bybit allows up to 10 args per subscribe request, unlimited subscriptions per conn.
	bybitSubBatchSize = 10
)

// BybitWSClient manages multiplexed Bybit WebSocket connections for trades + L2.
type BybitWSClient struct {
	symbols   []string
	tradeCh   chan<- NormalizedTrade
	l2Ch      chan<- L2Delta
	wsCfg     ws.ReconnectConfig
	conns     []*ws.ManagedConn
}

// NewBybitWSClient creates a new Bybit WS client.
func NewBybitWSClient(symbols []string, tradeCh chan<- NormalizedTrade, l2Ch chan<- L2Delta, wsCfg ws.ReconnectConfig) *BybitWSClient {
	return &BybitWSClient{
		symbols: symbols,
		tradeCh: tradeCh,
		l2Ch:    l2Ch,
		wsCfg:   wsCfg,
	}
}

// Start launches all multiplexed connections.
func (bc *BybitWSClient) Start(ctx context.Context) {
	// Build subscription topics
	var tradeTopics []string
	var obTopics []string
	for _, sym := range bc.symbols {
		tradeTopics = append(tradeTopics, "publicTrade."+sym)
		obTopics = append(obTopics, "orderbook.50."+sym) // depth 50
	}

	allTopics := append(tradeTopics, obTopics...)

	// Batch into groups of bybitSubBatchSize topics per subscribe message,
	// but we can send multiple subscribe messages on one connection.
	// Bybit allows a single WS connection with many subscriptions.
	// We'll use ceil(len(symbols)/200) connections to stay safe.
	maxSymsPerConn := 200
	for i := 0; i < len(bc.symbols); i += maxSymsPerConn {
		end := i + maxSymsPerConn
		if end > len(bc.symbols) {
			end = len(bc.symbols)
		}

		// Gather topics for this connection batch
		var connTopics []string
		for _, sym := range bc.symbols[i:end] {
			connTopics = append(connTopics, "publicTrade."+sym, "orderbook.50."+sym)
		}

		_ = allTopics // used above in batching

		mc := ws.NewManagedConn(bybitWSPublic, bc.wsCfg, nil)
		topics := connTopics // capture for closure

		mc.OnConnect(func(c *websocket.Conn) error {
			// Send subscribe in batches of 10 args
			for j := 0; j < len(topics); j += bybitSubBatchSize {
				batchEnd := j + bybitSubBatchSize
				if batchEnd > len(topics) {
					batchEnd = len(topics)
				}
				sub := map[string]interface{}{
					"op":   "subscribe",
					"args": topics[j:batchEnd],
				}
				if err := c.WriteJSON(sub); err != nil {
					return fmt.Errorf("bybit subscribe batch: %w", err)
				}
			}
			log.Printf("[BYBIT-WS] subscribed to %d topics on connection", len(topics))
			return nil
		})

		mc.OnMessage(func(_ int, data []byte) {
			bc.handleMessage(data)
		})

		mc.OnDisconnect(func(err error) {
			log.Printf("[BYBIT-WS] disconnected: %v", err)
		})

		mc.Start(ctx)
		bc.conns = append(bc.conns, mc)
	}

	log.Printf("[BYBIT-WS] launched %d connections for %d symbols", len(bc.conns), len(bc.symbols))
}

// Stop gracefully shuts down all connections.
func (bc *BybitWSClient) Stop() {
	for _, mc := range bc.conns {
		mc.Stop()
	}
}

func (bc *BybitWSClient) handleMessage(data []byte) {
	// Fast topic detection using raw JSON
	var envelope struct {
		Topic string          `json:"topic"`
		Type  string          `json:"type"`
		Ts    int64           `json:"ts"`
		Data  json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return // pong or subscription confirmation
	}

	if envelope.Topic == "" {
		return
	}

	switch {
	case strings.HasPrefix(envelope.Topic, "publicTrade."):
		bc.handleTrade(envelope.Topic, envelope.Data, envelope.Ts)
	case strings.HasPrefix(envelope.Topic, "orderbook."):
		bc.handleOrderBook(envelope.Topic, envelope.Type, envelope.Data, envelope.Ts)
	}
}

func (bc *BybitWSClient) handleTrade(topic string, data json.RawMessage, ts int64) {
	symbol := strings.TrimPrefix(topic, "publicTrade.")

	var trades []struct {
		Price string `json:"p"`
		Size  string `json:"v"`
		Side  string `json:"S"`
		Time  int64  `json:"T"`
	}
	if err := json.Unmarshal(data, &trades); err != nil {
		log.Printf("[BYBIT-WS] trade unmarshal error for %s: %v", symbol, err)
		return
	}

	for _, t := range trades {
		price, _ := strconv.ParseFloat(t.Price, 64)
		qty, _ := strconv.ParseFloat(t.Size, 64)
		timestamp := t.Time
		if timestamp == 0 {
			timestamp = ts
		}

		select {
		case bc.tradeCh <- NormalizedTrade{
			Exchange:  "bybit",
			Symbol:    symbol,
			Price:     price,
			Quantity:  qty,
			IsBuyer:   t.Side == "Buy",
			Timestamp: timestamp,
		}:
		default:
			// Channel full, drop oldest — acceptable in HFT for backpressure
		}
	}
}

func (bc *BybitWSClient) handleOrderBook(topic, msgType string, data json.RawMessage, _ int64) {
	parts := strings.Split(topic, ".")
	if len(parts) < 3 {
		return
	}
	symbol := parts[2]

	var ob struct {
		S  string `json:"s"`
		B  [][]string `json:"b"` // [[price, qty], ...]
		A  [][]string `json:"a"`
		U  uint64     `json:"u"`
		Seq uint64    `json:"seq"`
	}
	if err := json.Unmarshal(data, &ob); err != nil {
		log.Printf("[BYBIT-WS] orderbook unmarshal error for %s: %v", symbol, err)
		return
	}

	delta := L2Delta{
		Exchange: "bybit",
		Symbol:   symbol,
		IsSnap:   msgType == "snapshot",
		SeqID:    ob.Seq,
	}

	for _, level := range ob.B {
		if len(level) >= 2 {
			p, _ := strconv.ParseFloat(level[0], 64)
			q, _ := strconv.ParseFloat(level[1], 64)
			delta.Bids = append(delta.Bids, PriceLevel{Price: p, Quantity: q})
		}
	}
	for _, level := range ob.A {
		if len(level) >= 2 {
			p, _ := strconv.ParseFloat(level[0], 64)
			q, _ := strconv.ParseFloat(level[1], 64)
			delta.Asks = append(delta.Asks, PriceLevel{Price: p, Quantity: q})
		}
	}

	select {
	case bc.l2Ch <- delta:
	default:
	}
}

// BybitWSHeartbeat sends periodic pings to keep Bybit connections alive.
// Bybit expects {"op":"ping"} messages.
func bybitWSHeartbeat(ctx context.Context, conns []*ws.ManagedConn, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			for _, mc := range conns {
				_ = mc.WriteJSON(map[string]string{"op": "ping"})
			}
		case <-ctx.Done():
			return
		}
	}
}

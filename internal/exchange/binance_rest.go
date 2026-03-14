package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

const binanceBaseURL = "https://api.binance.com"

// BinanceExchangeInfo represents the Binance exchangeInfo response.
type BinanceExchangeInfo struct {
	Symbols []BinanceSymbol `json:"symbols"`
}

type BinanceSymbol struct {
	Symbol     string `json:"symbol"`
	Status     string `json:"status"`
	BaseAsset  string `json:"baseAsset"`
	QuoteAsset string `json:"quoteAsset"`
}

// FetchBinanceUSDTPairs returns all active USDT spot trading pairs on Binance.
func FetchBinanceUSDTPairs(ctx context.Context) ([]string, error) {
	client := &http.Client{Timeout: 15 * time.Second}

	url := fmt.Sprintf("%s/api/v3/exchangeInfo", binanceBaseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("binance: build request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("binance: http get: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("binance: read body: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("binance: status %d: %s", resp.StatusCode, string(body))
	}

	var info BinanceExchangeInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("binance: unmarshal: %w", err)
	}

	var pairs []string
	for _, s := range info.Symbols {
		if s.QuoteAsset == "USDT" && s.Status == "TRADING" {
			pairs = append(pairs, s.Symbol)
		}
	}

	return pairs, nil
}

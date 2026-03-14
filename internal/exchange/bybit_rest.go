package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

const bybitBaseURL = "https://api.bybit.com"

// BybitInstrumentsResponse represents the Bybit V5 instruments info response.
type BybitInstrumentsResponse struct {
	RetCode int    `json:"retCode"`
	RetMsg  string `json:"retMsg"`
	Result  struct {
		Category string            `json:"category"`
		List     []BybitInstrument `json:"list"`
		NextPageCursor string      `json:"nextPageCursor"`
	} `json:"result"`
}

type BybitInstrument struct {
	Symbol     string `json:"symbol"`
	BaseCoin   string `json:"baseCoin"`
	QuoteCoin  string `json:"quoteCoin"`
	Status     string `json:"status"`
}

// FetchBybitUSDTPairs returns all active USDT spot trading pairs on Bybit.
func FetchBybitUSDTPairs(ctx context.Context) ([]string, error) {
	client := &http.Client{Timeout: 15 * time.Second}
	var allPairs []string
	cursor := ""

	for {
		url := fmt.Sprintf("%s/v5/market/instruments-info?category=spot&limit=1000", bybitBaseURL)
		if cursor != "" {
			url += "&cursor=" + cursor
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, fmt.Errorf("bybit: build request: %w", err)
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("bybit: http get: %w", err)
		}

		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("bybit: read body: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("bybit: status %d: %s", resp.StatusCode, string(body))
		}

		var result BybitInstrumentsResponse
		if err := json.Unmarshal(body, &result); err != nil {
			return nil, fmt.Errorf("bybit: unmarshal: %w", err)
		}

		if result.RetCode != 0 {
			return nil, fmt.Errorf("bybit: api error %d: %s", result.RetCode, result.RetMsg)
		}

		for _, inst := range result.Result.List {
			if inst.QuoteCoin == "USDT" && inst.Status == "Trading" {
				allPairs = append(allPairs, inst.Symbol)
			}
		}

		if result.Result.NextPageCursor == "" {
			break
		}
		cursor = result.Result.NextPageCursor
	}

	return allPairs, nil
}

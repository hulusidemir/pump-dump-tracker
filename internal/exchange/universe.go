package exchange

import (
	"context"
	"fmt"
	"log"
	"sort"
)

// BuildCoinUniverse fetches USDT pairs from both Bybit and Binance,
// returns the strict intersection. This is called ONCE at startup.
func BuildCoinUniverse(ctx context.Context) ([]string, error) {
	// Fetch both in parallel
	type result struct {
		pairs []string
		err   error
	}

	bybitCh := make(chan result, 1)
	binanceCh := make(chan result, 1)

	go func() {
		pairs, err := FetchBybitUSDTPairs(ctx)
		bybitCh <- result{pairs, err}
	}()

	go func() {
		pairs, err := FetchBinanceUSDTPairs(ctx)
		binanceCh <- result{pairs, err}
	}()

	bybitRes := <-bybitCh
	if bybitRes.err != nil {
		return nil, fmt.Errorf("universe: bybit fetch failed: %w", bybitRes.err)
	}

	binanceRes := <-binanceCh
	if binanceRes.err != nil {
		return nil, fmt.Errorf("universe: binance fetch failed: %w", binanceRes.err)
	}

	// Build Binance set for O(1) lookups
	binanceSet := make(map[string]struct{}, len(binanceRes.pairs))
	for _, p := range binanceRes.pairs {
		binanceSet[p] = struct{}{}
	}

	// Intersection: keep only Bybit pairs that also exist on Binance
	var universe []string
	for _, p := range bybitRes.pairs {
		if _, ok := binanceSet[p]; ok {
			universe = append(universe, p)
		}
	}

	sort.Strings(universe)

	log.Printf("[UNIVERSE] Bybit: %d pairs, Binance: %d pairs, Intersection: %d pairs",
		len(bybitRes.pairs), len(binanceRes.pairs), len(universe))

	if len(universe) == 0 {
		return nil, fmt.Errorf("universe: intersection is empty — no common USDT pairs found")
	}

	return universe, nil
}

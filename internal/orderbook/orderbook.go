package orderbook

import (
	"math"
	"sort"
	"sync"

	"github.com/spymeta/pump-dump-tracker/internal/exchange"
)

// LocalOrderBook is a thread-safe Level-2 order book per symbol per exchange.
type LocalOrderBook struct {
	mu       sync.RWMutex
	Symbol   string
	Exchange string
	Bids     map[float64]float64 // price → quantity
	Asks     map[float64]float64 // price → quantity
	bestBid  float64
	bestAsk  float64
	lastSeq  uint64
}

// New creates a new empty LocalOrderBook.
func New(symbol, exch string) *LocalOrderBook {
	return &LocalOrderBook{
		Symbol:   symbol,
		Exchange: exch,
		Bids:     make(map[float64]float64, 256),
		Asks:     make(map[float64]float64, 256),
	}
}

// Apply merges a delta/snapshot update into the order book under write lock.
func (ob *LocalOrderBook) Apply(delta exchange.L2Delta) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	if delta.IsSnap {
		// Full snapshot: replace everything
		ob.Bids = make(map[float64]float64, len(delta.Bids))
		ob.Asks = make(map[float64]float64, len(delta.Asks))
	}

	for _, lvl := range delta.Bids {
		if lvl.Quantity == 0 {
			delete(ob.Bids, lvl.Price)
		} else {
			ob.Bids[lvl.Price] = lvl.Quantity
		}
	}

	for _, lvl := range delta.Asks {
		if lvl.Quantity == 0 {
			delete(ob.Asks, lvl.Price)
		} else {
			ob.Asks[lvl.Price] = lvl.Quantity
		}
	}

	if delta.SeqID > 0 {
		ob.lastSeq = delta.SeqID
	}

	// Recompute best bid/ask
	ob.bestBid = 0
	for p := range ob.Bids {
		if p > ob.bestBid {
			ob.bestBid = p
		}
	}
	ob.bestAsk = math.MaxFloat64
	for p := range ob.Asks {
		if p < ob.bestAsk {
			ob.bestAsk = p
		}
	}
	if len(ob.Asks) == 0 {
		ob.bestAsk = 0
	}
}

// BestAsk returns the current best ask price (read-locked).
func (ob *LocalOrderBook) BestAsk() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.bestAsk
}

// BestBid returns the current best bid price (read-locked).
func (ob *LocalOrderBook) BestBid() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.bestBid
}

// WallVolumes computes the total bid and ask volumes within pctBand of the mid price.
// Returns (bidWall, askWall). Used for imbalance ratio calculation.
func (ob *LocalOrderBook) WallVolumes(pctBand float64) (bidWall, askWall float64) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	if ob.bestBid == 0 || ob.bestAsk == 0 || ob.bestAsk == math.MaxFloat64 {
		return 0, 0
	}

	mid := (ob.bestBid + ob.bestAsk) / 2.0
	lowerBound := mid * (1 - pctBand/100.0)
	upperBound := mid * (1 + pctBand/100.0)

	for price, qty := range ob.Bids {
		if price >= lowerBound {
			bidWall += qty * price // volume in quote (USDT terms)
		}
	}

	for price, qty := range ob.Asks {
		if price <= upperBound {
			askWall += qty * price
		}
	}

	return bidWall, askWall
}

// SnapshotLevels returns sorted bid/ask levels within pctBand of mid.
// Bids sorted descending, asks sorted ascending.
func (ob *LocalOrderBook) SnapshotLevels(pctBand float64) (bids, asks []exchange.PriceLevel) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	if ob.bestBid == 0 || ob.bestAsk == 0 || ob.bestAsk == math.MaxFloat64 {
		return nil, nil
	}

	mid := (ob.bestBid + ob.bestAsk) / 2.0
	lowerBound := mid * (1 - pctBand/100.0)
	upperBound := mid * (1 + pctBand/100.0)

	for price, qty := range ob.Bids {
		if price >= lowerBound {
			bids = append(bids, exchange.PriceLevel{Price: price, Quantity: qty})
		}
	}
	for price, qty := range ob.Asks {
		if price <= upperBound {
			asks = append(asks, exchange.PriceLevel{Price: price, Quantity: qty})
		}
	}

	sort.Slice(bids, func(i, j int) bool { return bids[i].Price > bids[j].Price })
	sort.Slice(asks, func(i, j int) bool { return asks[i].Price < asks[j].Price })

	return bids, asks
}

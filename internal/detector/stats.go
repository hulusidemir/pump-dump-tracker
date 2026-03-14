package detector

import (
	"math"
	"sync"
	"time"

	"github.com/spymeta/pump-dump-tracker/internal/exchange"
)

// TradeAccumulator maintains rolling trade windows for a single symbol on a single exchange.
// It computes Buy Volume Ratio over 30s and Z-Score of volume vs. 1-hour baseline.
type TradeAccumulator struct {
	mu sync.Mutex

	rollingWindowSec  int   // 30s anomaly window
	baselineWindowSec int   // 3600s baseline window

	// Circular buffer of trades (timestamp-ordered)
	trades []tradeTick
	head   int
	count  int
	cap    int
}

type tradeTick struct {
	timestamp int64   // unix ms
	quantity  float64 // trade quantity
	quoteVol  float64 // price * quantity
	isBuyer   bool
}

// NewTradeAccumulator creates a new accumulator with given window sizes.
func NewTradeAccumulator(rollingWindowSec, baselineWindowSec int) *TradeAccumulator {
	// Pre-allocate for ~10k trades per hour (generous for most pairs)
	capacity := 100000
	return &TradeAccumulator{
		rollingWindowSec:  rollingWindowSec,
		baselineWindowSec: baselineWindowSec,
		trades:            make([]tradeTick, capacity),
		cap:               capacity,
	}
}

// AddTrade records a new trade event.
func (ta *TradeAccumulator) AddTrade(t exchange.NormalizedTrade) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	idx := (ta.head + ta.count) % ta.cap
	ta.trades[idx] = tradeTick{
		timestamp: t.Timestamp,
		quantity:  t.Quantity,
		quoteVol:  t.Price * t.Quantity,
		isBuyer:   t.IsBuyer,
	}

	if ta.count < ta.cap {
		ta.count++
	} else {
		ta.head = (ta.head + 1) % ta.cap
	}
}

// Stats computes the current Buy Volume Ratio (30s) and Z-Score.
// Returns (buyRatio, zScore, valid).
func (ta *TradeAccumulator) Stats() (buyRatio, zScore float64, valid bool) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	now := time.Now().UnixMilli()
	rollingCutoff := now - int64(ta.rollingWindowSec)*1000
	baselineCutoff := now - int64(ta.baselineWindowSec)*1000

	var (
		rollingBuyVol  float64
		rollingSellVol float64
		rollingTotalVol float64

		// For baseline: collect per-second volume buckets for mean/stddev
		baselineVolumes []float64
		bucketStart     int64
		bucketVol       float64
	)

	bucketDuration := int64(ta.rollingWindowSec) * 1000 // bucket = rolling window size

	// Scan trades
	for i := 0; i < ta.count; i++ {
		idx := (ta.head + i) % ta.cap
		tt := ta.trades[idx]

		if tt.timestamp < baselineCutoff {
			continue
		}

		// Baseline bucketing
		if bucketStart == 0 {
			bucketStart = tt.timestamp
		}
		if tt.timestamp-bucketStart >= bucketDuration {
			baselineVolumes = append(baselineVolumes, bucketVol)
			bucketVol = 0
			bucketStart = tt.timestamp
		}
		bucketVol += tt.quoteVol

		// Rolling window
		if tt.timestamp >= rollingCutoff {
			rollingTotalVol += tt.quoteVol
			if tt.isBuyer {
				rollingBuyVol += tt.quoteVol
			} else {
				rollingSellVol += tt.quoteVol
			}
		}
	}
	// Flush last bucket
	if bucketVol > 0 {
		baselineVolumes = append(baselineVolumes, bucketVol)
	}

	_ = rollingSellVol

	// Not enough data
	if len(baselineVolumes) < 3 || rollingTotalVol == 0 {
		return 0, 0, false
	}

	// Buy volume ratio
	buyRatio = rollingBuyVol / rollingTotalVol

	// Z-Score: (current_rolling_vol - mean) / stddev
	mean, stddev := meanStddev(baselineVolumes)
	if stddev == 0 {
		return buyRatio, 0, true
	}
	zScore = (rollingTotalVol - mean) / stddev

	return buyRatio, zScore, true
}

// Evict removes trades older than the baseline window.
func (ta *TradeAccumulator) Evict() {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	cutoff := time.Now().UnixMilli() - int64(ta.baselineWindowSec)*1000
	evicted := 0
	for i := 0; i < ta.count; i++ {
		idx := (ta.head + i) % ta.cap
		if ta.trades[idx].timestamp >= cutoff {
			break
		}
		evicted++
	}
	ta.head = (ta.head + evicted) % ta.cap
	ta.count -= evicted
}

func meanStddev(data []float64) (mean, stddev float64) {
	n := float64(len(data))
	if n == 0 {
		return 0, 0
	}
	sum := 0.0
	for _, v := range data {
		sum += v
	}
	mean = sum / n

	variance := 0.0
	for _, v := range data {
		d := v - mean
		variance += d * d
	}
	variance /= n
	stddev = math.Sqrt(variance)
	return mean, stddev
}

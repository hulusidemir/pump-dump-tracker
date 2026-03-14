package detector

import (
	"github.com/spymeta/pump-dump-tracker/internal/orderbook"
)

// ComputeImbalanceRatio calculates the bid/ask wall ratio within pctBand of mid price.
// Returns (ratio, valid). A ratio >= 2.0 means bids dominate asks by at least 2:1.
func ComputeImbalanceRatio(ob *orderbook.LocalOrderBook, pctBand float64) (ratio float64, valid bool) {
	bidWall, askWall := ob.WallVolumes(pctBand)

	if askWall == 0 {
		// No sell wall → infinite imbalance, but we treat as invalid unless there are bids
		if bidWall > 0 {
			return 100.0, true // capped high value
		}
		return 0, false
	}

	if bidWall == 0 {
		return 0, true
	}

	return bidWall / askWall, true
}

package main

import (
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/policy"
)

type deadlineBands struct {
	Within20MS   int  `json:"within_20_ms"`
	Within100MS  int  `json:"between_20_and_100_ms"`
	Within1S     int  `json:"between_100_and_1000_ms"`
	Over1S       int  `json:"over_1_s"`
	BetweenPages bool `json:"spans_live_pages"`
}

type ledgerSummary struct {
	Bands                 deadlineBands           `json:"deadline_bands"`
	States                map[dispatch.Status]int `json:"states"`
	ByChannel             map[policy.Channel]int  `json:"by_channel"`
	Booked                map[policy.Lane]int     `json:"booked"`
	WaitingByReason       map[string]int          `json:"waiting_by_reason"`
	HoldingPhysicalSlot   int                     `json:"holding_physical_slot"`
	EffectPendingResponse int                     `json:"effect_pending_response"`
	AwaitingSecondStart   int                     `json:"awaiting_second_start"`
}

func summarizeLedger(pages []dispatch.LedgerPage) ledgerSummary {
	report := ledgerSummary{
		Bands:           deadlineBands{BetweenPages: len(pages) > 1},
		States:          make(map[dispatch.Status]int),
		ByChannel:       make(map[policy.Channel]int),
		Booked:          make(map[policy.Lane]int),
		WaitingByReason: make(map[string]int),
	}
	for _, page := range pages {
		for _, row := range page.Entries {
			report.States[row.State]++
			report.ByChannel[row.Channel]++
			report.Booked[row.BookedLane]++
			if row.HeldSlot {
				report.HoldingPhysicalSlot++
			} else {
				report.WaitingByReason[row.Capacity]++
			}
			if row.EffectCommitted {
				report.EffectPendingResponse++
			}
			if row.Attempts == 1 && (row.State == dispatch.Queued || row.State == dispatch.Backoff) {
				report.AwaitingSecondStart++
			}
			switch left := time.Duration(row.RemainingNS); {
			case left <= 20*time.Millisecond:
				report.Bands.Within20MS++
			case left <= 100*time.Millisecond:
				report.Bands.Within100MS++
			case left <= time.Second:
				report.Bands.Within1S++
			default:
				report.Bands.Over1S++
			}
		}
	}
	return report
}

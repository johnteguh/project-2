package collector

import (
	"testing"
	"time"

	"stockbit-realtime-server/internal/stockbit"
	"stockbit-realtime-server/internal/watchlist"
)

// TestFullFlow_StrategyA_WatchOnReversal mensimulasikan satu hari sederhana:
// pagi net buy besar (confirming), lalu mendadak net sell besar di window pendek
// (reversal) -- harus menghasilkan minimal status WATCH, sesuai spec §2.3.
func TestFullFlow_StrategyA_WatchOnReversal(t *testing.T) {
	agg := NewAggregator(1000)
	day := time.Date(2026, 6, 24, 0, 0, 0, 0, time.UTC)
	morning := day.Add(10 * time.Hour) // jelas di luar baseline_window (09:00-09:30)

	// Fase 1: net buy besar pagi (10 trade BUY).
	for i := 0; i < 10; i++ {
		tr := stockbit.Trade{
			ExchangeTS: morning.Add(time.Duration(i) * time.Second),
			StockCode:  "BTPS",
			Price:      100,
			Lot:        100,
			Value:      100 * 100 * 100,
			Action:     "BUY",
			Market:     "RG",
		}
		agg.OnTrade(tr)
	}

	// Fase 2: net sell besar tiba-tiba (reversal), beberapa saat kemudian.
	revTime := morning.Add(2 * time.Minute)
	for i := 0; i < 10; i++ {
		tr := stockbit.Trade{
			ExchangeTS: revTime.Add(time.Duration(i) * time.Second),
			StockCode:  "BTPS",
			Price:      99,
			Lot:        100,
			Value:      99 * 100 * 100,
			Action:     "SELL",
			Market:     "RG",
		}
		agg.OnTrade(tr)
	}

	pos := watchlist.Position{
		StockCode:  "BTPS",
		EntryPrice: 95, // harga sekarang 99, return positif -> EXIT_HARD tidak boleh trigger
		EntryDate:  day.Add(-48 * time.Hour).Format("2006-01-02"),
	}

	now := revTime.Add(10 * time.Second)
	sig := EvaluatePosition(pos, agg, now)

	if sig.Status == "HOLD" {
		t.Errorf("expected WATCH/EXIT_SOFT due to reversal pattern, got HOLD. sig=%+v", sig)
	}
	if !sig.RevFlag {
		t.Errorf("expected RevFlag=true given the sharp reversal, sig=%+v", sig)
	}
	t.Logf("status=%s confidence=%.1f dps=%.2f bss=%.2f reason=%s", sig.Status, sig.ConfidenceScore, sig.DPS, sig.BSS, sig.Reason)
}

// TestFullFlow_StrategyB_DiscoversBlockBuyCandidate mensimulasikan kandidat baru
// yang mengalami block buy berulang di harga naik, sesuai spec §3.1.
func TestFullFlow_StrategyB_DiscoversBlockBuyCandidate(t *testing.T) {
	agg := NewAggregator(1000)
	day := time.Date(2026, 6, 24, 0, 0, 0, 0, time.UTC)
	morning := day.Add(10 * time.Hour)

	// Simbol lain yang netral, untuk memastikan ranking percentile punya pembanding.
	for i := 0; i < 5; i++ {
		agg.OnTrade(stockbit.Trade{
			ExchangeTS: morning.Add(time.Duration(i) * time.Second),
			StockCode:  "ZZZZ",
			Price:      50, Lot: 10, Value: 50 * 10 * 100,
			Action: "SELL", Market: "RG",
		})
	}

	// Kandidat: block buy berulang, harga naik tiap kali, big lot.
	prices := []int64{100, 101, 102, 103}
	for i, p := range prices {
		agg.OnTrade(stockbit.Trade{
			ExchangeTS: morning.Add(time.Duration(i) * time.Second),
			StockCode:  "CNDD",
			Price:      p, Lot: 500, Value: p * 500 * 100, // lot besar -> big lot
			Action: "BUY", Market: "RG",
		})
	}

	ct := NewCandidateTracker()
	now := morning.Add(10 * time.Second)
	ct.RunScreening(agg, now)

	all := ct.All()
	found := false
	for _, c := range all {
		if c.StockCode == "CNDD" {
			found = true
			if !c.BlockBuyDetected {
				t.Errorf("expected BlockBuyDetected=true for CNDD, got %+v", c)
			}
			if c.Stage != "CANDIDATE_WATCH" {
				t.Errorf("expected stage CANDIDATE_WATCH, got %s", c.Stage)
			}
		}
	}
	if !found {
		t.Fatalf("expected CNDD to be discovered as candidate, got candidates=%+v", all)
	}
}

// TestFullFlow_BaselineWindowSuppressesSignals memverifikasi bahwa screening
// dan evaluasi posisi TIDAK menghasilkan sinyal apa pun selama baseline_window
// (09:00-09:30), sesuai spec §1.1 dan §3.1.d.
func TestFullFlow_BaselineWindowSuppressesSignals(t *testing.T) {
	agg := NewAggregator(1000)
	day := time.Date(2026, 6, 24, 0, 0, 0, 0, time.UTC)
	baseline := day.Add(9 * time.Hour).Add(5 * time.Minute) // 09:05, dalam baseline window

	for i := 0; i < 10; i++ {
		agg.OnTrade(stockbit.Trade{
			ExchangeTS: baseline.Add(time.Duration(i) * time.Second),
			StockCode:  "BTPS",
			Price:      100, Lot: 1000, Value: 100 * 1000 * 100,
			Action: "SELL", Market: "RG", // sell besar, seharusnya tetap tidak trigger di baseline
		})
	}

	pos := watchlist.Position{StockCode: "BTPS", EntryPrice: 95, EntryDate: day.Add(-48 * time.Hour).Format("2006-01-02")}
	sig := EvaluatePosition(pos, agg, baseline.Add(15*time.Second))

	if sig.Status != "HOLD" {
		t.Errorf("expected HOLD during baseline window regardless of order flow, got %s", sig.Status)
	}
	if !sig.InBaselineWindow {
		t.Errorf("expected InBaselineWindow=true")
	}

	ct := NewCandidateTracker()
	ct.RunScreening(agg, baseline.Add(15*time.Second))
	if len(ct.All()) != 0 {
		t.Errorf("expected no candidates discovered during baseline window, got %+v", ct.All())
	}
}

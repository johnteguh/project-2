package collector

import (
	"testing"
	"time"

	"stockbit-realtime-server/internal/stockbit"
	"stockbit-realtime-server/internal/watchlist"
)

func tradeAt(price, lot int64, action string, ts time.Time) stockbit.Trade {
	return stockbit.Trade{
		ExchangeTS: ts,
		StockCode:  "BTPS",
		Price:      price,
		Lot:        lot,
		Value:      price * lot * 100,
		Action:     action,
		Market:     "RG",
	}
}

func TestComputeDPS(t *testing.T) {
	cases := []struct {
		name   string
		x      *SymbolAgg
		expect float64
	}{
		{"full buy", &SymbolAgg{NetValue: 1000, GrossValue: 1000}, 1.0},
		{"full sell", &SymbolAgg{NetValue: -1000, GrossValue: 1000}, -1.0},
		{"neutral", &SymbolAgg{NetValue: 0, GrossValue: 1000}, 0.0},
		{"no gross", &SymbolAgg{NetValue: 0, GrossValue: 0}, 0.0},
	}
	for _, c := range cases {
		got := computeDPS(c.x)
		if got != c.expect {
			t.Errorf("%s: expected %v, got %v", c.name, c.expect, got)
		}
	}
}

func TestComputeRevFlag_DetectsReversal(t *testing.T) {
	now := time.Now()
	sessionGrossValue := int64(2_000_000)

	// Split-half: priorHalf (lebih lama) net BUY besar, recentHalf (lebih baru) net SELL besar -> reversal.
	shortWindow := []stockbit.Trade{
		// recentHalf (index awal = lebih baru, sesuai urutan ringBuffer.lastN)
		tradeAt(100, 100, "SELL", now.Add(-1*time.Second)),
		tradeAt(100, 100, "SELL", now.Add(-2*time.Second)),
		// priorHalf (lebih lama)
		tradeAt(100, 100, "BUY", now.Add(-3*time.Second)),
		tradeAt(100, 100, "BUY", now.Add(-4*time.Second)),
	}

	revFlag, netRecent, netPrior := computeRevFlag(shortWindow, sessionGrossValue)
	if !revFlag {
		t.Errorf("expected revFlag=true, netRecent=%d netPrior=%d threshold=%v",
			netRecent, netPrior, RevMagnitudeThreshold*float64(sessionGrossValue))
	}
}

func TestComputeRevFlag_NoFlagWhenSameDirection(t *testing.T) {
	now := time.Now()
	sessionGrossValue := int64(2_000_000)

	// Kedua separuh net BUY (searah) -> tidak boleh flag reversal.
	shortWindow := []stockbit.Trade{
		tradeAt(100, 100, "BUY", now.Add(-1*time.Second)),
		tradeAt(100, 100, "BUY", now.Add(-2*time.Second)),
		tradeAt(100, 100, "BUY", now.Add(-3*time.Second)),
		tradeAt(100, 100, "BUY", now.Add(-4*time.Second)),
	}
	revFlag, _, _ := computeRevFlag(shortWindow, sessionGrossValue)
	if revFlag {
		t.Errorf("expected revFlag=false when direction unchanged")
	}
}

func TestComputeRevFlag_TooFewTradesNoFlag(t *testing.T) {
	now := time.Now()
	shortWindow := []stockbit.Trade{
		tradeAt(100, 100, "SELL", now),
	}
	revFlag, _, _ := computeRevFlag(shortWindow, 2_000_000)
	if revFlag {
		t.Errorf("expected revFlag=false with fewer than 2 trades (cannot split-half)")
	}
}

func TestComputeBSS_SellDominantBlock(t *testing.T) {
	now := time.Now()
	bigLotThreshold := int64(100)
	blockWindow := []stockbit.Trade{
		tradeAt(100, 200, "SELL", now.Add(-3*time.Second)),
		tradeAt(100, 200, "SELL", now.Add(-2*time.Second)),
		tradeAt(100, 50, "BUY", now.Add(-1*time.Second)), // di bawah threshold, tidak dihitung "big"
	}
	bss := computeBSS(blockWindow, bigLotThreshold)
	if bss <= 0 {
		t.Errorf("expected positive BSS (sell dominant), got %v", bss)
	}
}

func TestComputeBSS_BuyDominantIsNegative(t *testing.T) {
	now := time.Now()
	bigLotThreshold := int64(100)
	blockWindow := []stockbit.Trade{
		tradeAt(100, 200, "BUY", now.Add(-2*time.Second)),
		tradeAt(100, 200, "BUY", now.Add(-1*time.Second)),
	}
	bss := computeBSS(blockWindow, bigLotThreshold)
	if bss >= 0 {
		t.Errorf("expected negative BSS (buy dominant), got %v", bss)
	}
}

func TestActiveStopLossPct(t *testing.T) {
	if got := watchlist.ActiveStopLossPct(0); got != -10.0 {
		t.Errorf("H+0 (treated as H+1): expected -10.0, got %v", got)
	}
	if got := watchlist.ActiveStopLossPct(1); got != -10.0 {
		t.Errorf("H+1: expected -10.0, got %v", got)
	}
	if got := watchlist.ActiveStopLossPct(2); got != -6.0 {
		t.Errorf("H+2: expected -6.0, got %v", got)
	}
	if got := watchlist.ActiveStopLossPct(10); got != -6.0 {
		t.Errorf("H+10: expected -6.0, got %v", got)
	}
}

func TestHoldingDay(t *testing.T) {
	entry := "2026-06-22"
	now := mustParseDate("2026-06-24")
	got := watchlist.HoldingDay(entry, now)
	if got != 2 {
		t.Errorf("expected holding day 2, got %d", got)
	}
}

func mustParseDate(s string) time.Time {
	tt, err := time.Parse("2006-01-02", s)
	if err != nil {
		panic(err)
	}
	return tt
}

func TestEvaluatePosition_ExitHardOverridesEverythingElse(t *testing.T) {
	agg := NewAggregator(100)
	now := time.Now()
	// Harga jauh di bawah entry (-20%) -> harus EXIT_HARD apapun order flow-nya,
	// bahkan walau semua trade simulasi di sini adalah BUY (order flow positif).
	for i := 0; i < 5; i++ {
		agg.OnTrade(tradeAt(80, 10, "BUY", now.Add(time.Duration(i)*time.Second)))
	}
	pos := watchlist.Position{
		StockCode:  "BTPS",
		EntryPrice: 100,
		EntryDate:  now.Add(-48 * time.Hour).Format("2006-01-02"), // H+2 -> ambang -6%
	}
	sig := EvaluatePosition(pos, agg, now.Add(10*time.Second))
	if sig.Status != "EXIT_HARD" {
		t.Errorf("expected EXIT_HARD, got %s (return=%v, threshold=%v)", sig.Status, sig.ReturnFromEntryPct, sig.StopLossActiveThresholdPct)
	}
}

func TestEvaluatePosition_NoDataYieldsHold(t *testing.T) {
	agg := NewAggregator(100)
	pos := watchlist.Position{StockCode: "ZZZZ", EntryPrice: 100, EntryDate: "2026-06-22"}
	sig := EvaluatePosition(pos, agg, time.Now())
	if sig.Status != "HOLD" {
		t.Errorf("expected HOLD when no data, got %s", sig.Status)
	}
}

package collector

import (
	"testing"
	"time"

	"stockbit-realtime-server/internal/stockbit"
)

// TestOnTrade_OutOfOrderTimestampsAcrossSymbols_DoesNotResetIncorrectly mensimulasikan
// kondisi realistis: trade dari banyak simbol berbeda tiba dengan ExchangeTS yang
// TIDAK strictly meningkat secara global (umum terjadi karena exchange matching engine
// independen per simbol, dan network jitter saat WS menerima banyak trade hampir
// bersamaan). Bug yang diduga: reset harian otomatis di OnTrade membandingkan
// t.ExchangeTS.Format("2006-01-02") terhadap a.sessionDate SETIAP trade -- kalau ada
// trade dengan tanggal lebih "lama" (misal akibat timezone parsing salah, atau jitter
// ekstrim lintas hari di sekitar tengah malam) yang datang di tengah-tengah, ini akan
// memicu reset yang menghapus SEMUA simbol yang sudah terkumpul, termasuk simbol non-watchlist.
func TestOnTrade_RepeatedSessionDateFlipping_WipesNonWatchlistSymbols(t *testing.T) {
	agg := NewAggregator(1000)
	day := time.Date(2026, 6, 25, 9, 0, 0, 0, time.UTC)

	// Simbol watchlist: trade SANGAT SERING (setiap 1 detik).
	// Simbol non-watchlist: trade JARANG (setiap 5 detik).
	// Keduanya pakai ExchangeTS yang identik harinya -- TIDAK ADA flip tanggal di sini,
	// untuk membuktikan dulu bahwa TANPA bug timestamp, semua simbol harus tetap ada.
	for i := 0; i < 20; i++ {
		ts := day.Add(time.Duration(i) * time.Second)
		agg.OnTrade(stockbit.Trade{
			ExchangeTS: ts, StockCode: "BBTN", Price: 1120, Lot: 10, Value: 1120 * 10 * 100,
			Action: "BUY", Market: "RG",
		})
		if i%5 == 0 {
			agg.OnTrade(stockbit.Trade{
				ExchangeTS: ts, StockCode: "GOTO", Price: 80, Lot: 100, Value: 80 * 100 * 100,
				Action: "BUY", Market: "RG",
			})
		}
	}

	_, hasBBTN := agg.Symbol("BBTN")
	_, hasGOTO := agg.Symbol("GOTO")
	if !hasBBTN || !hasGOTO {
		t.Fatalf("baseline (no out-of-order) failed unexpectedly: BBTN=%v GOTO=%v", hasBBTN, hasGOTO)
	}
	t.Logf("baseline OK: both symbols present without timestamp disorder")
}

// TestOnTrade_OutOfOrderAcrossMidnight_TriggersSpuriousReset membuktikan skenario
// yang SESUNGGUHNYA bisa terjadi: trade dari hari SEBELUMNYA (sisa buffer/replay,
// atau jam sistem yang sedikit berbeda antara exchange dan local clock) datang
// di antara trade hari ini, memicu reset berulang yang menghapus simbol yang
// sudah terkumpul.
func TestOnTrade_OutOfOrderAcrossMidnight_TriggersSpuriousReset(t *testing.T) {
	agg := NewAggregator(1000)
	today := time.Date(2026, 6, 25, 9, 0, 0, 0, time.UTC)
	yesterday := time.Date(2026, 6, 24, 15, 30, 0, 0, time.UTC)

	// GOTO trading jarang, dapat 1 trade di awal sesi.
	agg.OnTrade(stockbit.Trade{
		ExchangeTS: today, StockCode: "GOTO", Price: 80, Lot: 100, Value: 80 * 100 * 100,
		Action: "BUY", Market: "RG",
	})
	_, hasGOTOBefore := agg.Symbol("GOTO")
	if !hasGOTOBefore {
		t.Fatalf("GOTO should be present right after its trade")
	}

	// BBTN (watchlist) trading sering, dan salah satu trade-nya "telat" dengan
	// ExchangeTS hari SEBELUMNYA (skenario realistis: jitter, atau buffer replay).
	agg.OnTrade(stockbit.Trade{
		ExchangeTS: yesterday, StockCode: "BBTN", Price: 1120, Lot: 10, Value: 1120 * 10 * 100,
		Action: "BUY", Market: "RG",
	})

	_, hasGOTOAfter := agg.Symbol("GOTO")
	_, hasBBTNAfter := agg.Symbol("BBTN")

	if hasGOTOAfter {
		t.Logf("GOTO survived the out-of-order trade (reset did NOT wipe it)")
	} else {
		t.Errorf("BUG CONFIRMED: GOTO was wiped from Aggregator because a single "+
			"out-of-order ExchangeTS (from BBTN, a different symbol) triggered a "+
			"spurious daily reset. hasBBTNAfter=%v", hasBBTNAfter)
	}
}

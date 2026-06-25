package collector

import (
	"math"
	"strconv"
	"time"

	"stockbit-realtime-server/internal/stockbit"
	"stockbit-realtime-server/internal/watchlist"
)

// Konstanta window sesuai spec §1.1 / §7 — DEFAULT AWAL, BELUM DIKALIBRASI.
// Lihat INTRADAY_SCREENING_METHODOLOGY.md §7 dan §8 sebelum mengubah angka ini
// berdasarkan asumsi, bukan data. Setiap perubahan harus dicatat di Changelog spec.
const (
	NShort = 30  // rolling_window_short: jumlah trade
	NMid   = 100 // rolling_window_mid: jumlah trade
	NBlock = 20  // lookback_for_block: jumlah trade

	CapShort = 10 * time.Minute
	CapMid   = 30 * time.Minute
	CapBlock = 5 * time.Minute

	BaselineStart = "09:00"
	BaselineEnd   = "09:30"

	RevMagnitudeThreshold = 0.25 // 25% dari gross_value(session_cum) sesuai spec §2.1.B
	BlockBigLotMultiplier = 3.0  // 3x rata-rata lot baseline sesuai spec §2.1.C
	BlockAbsoluteMinLot   = 50   // ambang_absolut_minimum awal, PLACEHOLDER — lihat §7

	BSSExitSoftThreshold  = 0.6
	BSSWatchThresholdLow  = 0.3
	BSSWatchThresholdHigh = 0.6
)

// PositionSignal adalah output Strategi A per posisi existing, sesuai spec §4.
type PositionSignal struct {
	StockCode                  string    `json:"stock_code"`
	Status                     string    `json:"status"` // HOLD | WATCH | EXIT_HARD | EXIT_SOFT
	ConfidenceScore            float64   `json:"confidence_score"`
	DPS                        float64   `json:"dps"`
	RevFlag                    bool      `json:"rev_flag"`
	BSS                        float64   `json:"bss"`
	ReturnFromEntryPct         float64   `json:"return_from_entry_pct"`
	StopLossActiveThresholdPct float64   `json:"stop_loss_active_threshold_pct"`
	HoldingDay                 int       `json:"holding_day"`
	LastPrice                  int64     `json:"last_price"`
	Reason                     string    `json:"reason"`
	InBaselineWindow           bool      `json:"in_baseline_window"`
	UpdatedAt                  time.Time `json:"updated_at"`
}

// CandidateSignal adalah output Strategi B per kandidat, sesuai spec §4.
type CandidateSignal struct {
	StockCode              string    `json:"stock_code"`
	Stage                  string    `json:"stage"` // CANDIDATE_WATCH | CANDIDATE_CONFIRMED | EXPIRED
	NetValueRankPercentile float64   `json:"net_value_rank_percentile"`
	BlockBuyDetected       bool      `json:"block_buy_detected"`
	OrderbookSupport       string    `json:"orderbook_support"` // POSITIVE | NEGATIVE | PENDING | NOT_SUBSCRIBED
	FirstDetectedAt        time.Time `json:"first_detected_at"`
	ProxyBreadthIntraday   float64   `json:"proxy_breadth_intraday"`
	LastPrice              int64     `json:"last_price"`
}

func isInBaselineWindow(now time.Time) bool {
	loc := now.Location()
	y, m, d := now.Date()
	start, _ := time.ParseInLocation("2006-01-02 15:04", now.Format("2006-01-02")+" "+BaselineStart, loc)
	end, _ := time.ParseInLocation("2006-01-02 15:04", now.Format("2006-01-02")+" "+BaselineEnd, loc)
	start = time.Date(y, m, d, start.Hour(), start.Minute(), 0, 0, loc)
	end = time.Date(y, m, d, end.Hour(), end.Minute(), 0, 0, loc)
	return now.After(start) && now.Before(end)
}

func sumTrades(trades []stockbit.Trade) (buyLot, sellLot, buyVal, sellVal, grossLot, grossVal int64) {
	for _, t := range trades {
		grossLot += t.Lot
		grossVal += t.Value
		if t.Action == "BUY" {
			buyLot += t.Lot
			buyVal += t.Value
		} else if t.Action == "SELL" {
			sellLot += t.Lot
			sellVal += t.Value
		}
	}
	return
}

// computeDPS sesuai spec §2.1.A: net_value(session_cum) / gross_value(session_cum)
func computeDPS(x *SymbolAgg) float64 {
	if x.GrossValue == 0 {
		return 0
	}
	return float64(x.NetValue) / float64(x.GrossValue)
}

// computeRevFlag sesuai spec §2.1.B, dengan adaptasi teknis penting:
//
// Definisi awal di spec ("net_value rolling_window_short vs net_value sebelum
// window itu") sulit dihitung benar saat jumlah trade hari itu sedikit --
// window pendek bisa menelan seluruh histori sesi, membuat "sebelum window"
// jadi kosong/nol secara struktural, bukan karena memang tidak ada reversal.
//
// Solusinya: rolling_window_short dibagi DUA BAGIAN SEJAJAR (split-half) --
// separuh trade yang lebih baru ("recentHalf") dibandingkan separuh yang lebih
// lama ("priorHalf"), keduanya dari window short yang SAMA. Ini tetap menangkap
// "apakah arah baru-baru ini berbalik dari arah sesaat sebelumnya", konsisten
// dengan tujuan spec, tapi tidak bisa collapse ke nol akibat window kehabisan
// histori -- selama window punya minimal 2 trade, split-half selalu valid.
func computeRevFlag(shortWindowTrades []stockbit.Trade, sessionGrossValue int64) (bool, int64, int64) {
	n := len(shortWindowTrades)
	if n < 2 {
		return false, 0, 0
	}
	// shortWindowTrades terurut TERBARU -> TERLAMA (lihat ringBuffer.lastN).
	mid := n / 2
	recentHalf := shortWindowTrades[:mid] // separuh lebih baru
	priorHalf := shortWindowTrades[mid:]  // separuh lebih lama

	_, _, buyRecent, sellRecent, _, _ := sumTrades(recentHalf)
	_, _, buyPrior, sellPrior, _, _ := sumTrades(priorHalf)
	netRecent := buyRecent - sellRecent
	netPrior := buyPrior - sellPrior

	if sessionGrossValue == 0 {
		return false, netRecent, netPrior
	}
	oppositeSign := (netRecent > 0 && netPrior < 0) || (netRecent < 0 && netPrior > 0)
	magnitudeOK := math.Abs(float64(netRecent)) >= RevMagnitudeThreshold*float64(sessionGrossValue)
	return oppositeSign && magnitudeOK, netRecent, netPrior
}

// computeBSS sesuai spec §2.1.C.
func computeBSS(blockWindowTrades []stockbit.Trade, bigLotThreshold int64) float64 {
	var bigBuyLot, bigSellLot, totalLot int64
	for _, t := range blockWindowTrades {
		totalLot += t.Lot
		if t.Lot >= bigLotThreshold {
			if t.Action == "BUY" {
				bigBuyLot += t.Lot
			} else if t.Action == "SELL" {
				bigSellLot += t.Lot
			}
		}
	}
	if totalLot == 0 {
		return 0
	}
	return float64(bigSellLot-bigBuyLot) / float64(totalLot)
}

// bigLotThresholdFor menghitung ambang big lot sesuai spec §2.1.C, dari baseline window.
func bigLotThresholdFor(baselineTrades []stockbit.Trade) int64 {
	if len(baselineTrades) == 0 {
		return BlockAbsoluteMinLot
	}
	var totalLot int64
	for _, t := range baselineTrades {
		totalLot += t.Lot
	}
	avg := float64(totalLot) / float64(len(baselineTrades))
	th := int64(avg * BlockBigLotMultiplier)
	if th < BlockAbsoluteMinLot {
		th = BlockAbsoluteMinLot
	}
	return th
}

// normalizeDPSPenalty memetakan DPS (-1..1) ke confidence contribution (0..1), 1 = paling confirming.
func normalizeDPSPenalty(dps float64) float64 {
	return (dps + 1.0) / 2.0
}

// EvaluatePosition menghasilkan PositionSignal untuk satu posisi existing,
// sesuai spec §2.2 (Composite Confidence) dan §2.3 (status HOLD/WATCH/EXIT).
func EvaluatePosition(pos watchlist.Position, agg *Aggregator, now time.Time) PositionSignal {
	sym, ok := agg.symbolRingBuffer(pos.StockCode)
	out := PositionSignal{
		StockCode:  pos.StockCode,
		UpdatedAt:  now,
		HoldingDay: watchlist.HoldingDay(pos.EntryDate, now),
	}
	out.StopLossActiveThresholdPct = watchlist.ActiveStopLossPct(out.HoldingDay)
	out.InBaselineWindow = isInBaselineWindow(now)

	if !ok || sym == nil {
		out.Status = "HOLD"
		out.Reason = "belum ada data trade hari ini untuk simbol ini"
		return out
	}

	xCopy, hasAgg := agg.Symbol(pos.StockCode)
	if !hasAgg {
		out.Status = "HOLD"
		out.Reason = "belum ada agregat untuk simbol ini"
		return out
	}
	out.LastPrice = xCopy.LastPrice

	if pos.EntryPrice > 0 && xCopy.LastPrice > 0 {
		out.ReturnFromEntryPct = (float64(xCopy.LastPrice) - pos.EntryPrice) / pos.EntryPrice * 100.0
	}

	// 1. EXIT_HARD — stop loss v4, mutlak, dicek pertama dan tidak bisa dioverride.
	if pos.EntryPrice > 0 && out.ReturnFromEntryPct <= out.StopLossActiveThresholdPct {
		out.Status = "EXIT_HARD"
		out.Reason = "harga menembus stop loss v4 aktif (ambang " + formatPct(out.StopLossActiveThresholdPct) + ")"
		return out
	}

	shortWindow := sym.windowByCountAndTime(NShort, CapShort, now)
	blockWindow := sym.windowByCountAndTime(NBlock, CapBlock, now)
	baselineWindow := agg.symbolBaselineTrades(pos.StockCode)

	dps := computeDPS(xCopy)
	out.DPS = dps

	revFlag, _, _ := computeRevFlag(shortWindow, xCopy.GrossValue)
	out.RevFlag = revFlag

	bigLotTh := bigLotThresholdFor(baselineWindow)
	bss := computeBSS(blockWindow, bigLotTh)
	out.BSS = bss

	revPenalty := 0.0
	if revFlag {
		revPenalty = 1.0
	}
	bssPenalty := math.Max(0, bss) // hanya sisi SELL dominan yang jadi penalty (bss negatif = buy dominan, bagus)
	if bssPenalty > 1 {
		bssPenalty = 1
	}

	confidence := 0.4*normalizeDPSPenalty(dps) + 0.3*(1-revPenalty) + 0.3*(1-bssPenalty)
	out.ConfidenceScore = math.Round(confidence*1000) / 10 // 0-100, 1 desimal

	// Jangan trigger sinyal apa pun dari baseline window (noise lelang pembukaan) — sesuai spec §1.1.
	if out.InBaselineWindow {
		out.Status = "HOLD"
		out.Reason = "dalam baseline window (09:00-09:30), sinyal order flow belum dievaluasi"
		return out
	}

	// 2. EXIT_SOFT — rekomendasi, bukan mutlak, sesuai spec §2.3.
	if revFlag && bss > BSSExitSoftThreshold {
		out.Status = "EXIT_SOFT"
		out.Reason = "REVIEW SEGERA — pola order flow tidak wajar (reversal + block sell dominan), harga belum tentu konfirmasi"
		return out
	}

	// 3. WATCH
	nearStopLoss := pos.EntryPrice > 0 && out.ReturnFromEntryPct <= (out.StopLossActiveThresholdPct+2.0)
	if revFlag || (bss >= BSSWatchThresholdLow && bss <= BSSWatchThresholdHigh) || nearStopLoss {
		out.Status = "WATCH"
		switch {
		case revFlag:
			out.Reason = "reversal flag aktif — net flow short-window berlawanan arah signifikan dari net flow sesi"
		case nearStopLoss:
			out.Reason = "harga mendekati ambang stop loss aktif"
		default:
			out.Reason = "block signature score di zona waspada (proxy lot-size, belum dikonfirmasi broker EOD)"
		}
		return out
	}

	// 4. HOLD
	out.Status = "HOLD"
	out.Reason = "order flow dan harga masih sesuai tesis"
	return out
}

func formatPct(v float64) string {
	return strconv.FormatFloat(v, 'f', 1, 64) + "%"
}

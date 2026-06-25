package collector

import (
	"sort"
	"sync"
	"time"
)

// CandidateExpireAfter sesuai spec §3.3 — default 30 menit, PLACEHOLDER belum dikalibrasi.
const CandidateExpireAfter = 30 * time.Minute

// TopPercentileForCandidate sesuai spec §3.1.a — top 5%, PLACEHOLDER belum dikalibrasi.
const TopPercentileForCandidate = 0.05

const MinBlockBuyCount = 3 // spec §3.1.c

// CandidateTracker melacak status kandidat Strategi B lintas siklus screening.
// Disimpan terpisah dari Aggregator karena lifecycle-nya berbeda (state machine
// CANDIDATE_WATCH -> CANDIDATE_CONFIRMED -> EXPIRED), bukan murni agregasi trade.
type CandidateTracker struct {
	mu    sync.Mutex
	state map[string]*CandidateSignal
}

func NewCandidateTracker() *CandidateTracker {
	return &CandidateTracker{state: map[string]*CandidateSignal{}}
}

// RunScreening menjalankan tahap 1 (§3.1) untuk semua simbol aktif di Aggregator,
// lalu memperbarui state kandidat. Tidak melakukan apa pun ke orderbook — pemanggil
// (main loop) yang memutuskan untuk subscribe orderbook berdasarkan daftar yang
// dikembalikan di CandidatesNeedingOrderbook().
func (ct *CandidateTracker) RunScreening(agg *Aggregator, now time.Time) {
	if isInBaselineWindow(now) {
		return // spec §3.1.d — jangan screening di baseline window
	}

	agg.mu.RLock()
	type rank struct {
		code     string
		netValue int64
		grossVal int64
	}
	ranks := make([]rank, 0, len(agg.symbols))
	for code, x := range agg.symbols {
		ranks = append(ranks, rank{code: code, netValue: x.NetValue, grossVal: x.GrossValue})
	}
	totalSymbols := len(agg.symbols)
	agg.mu.RUnlock()

	if totalSymbols == 0 {
		return
	}

	sort.Slice(ranks, func(i, j int) bool { return ranks[i].netValue > ranks[j].netValue })
	cutoffIdx := int(float64(totalSymbols) * TopPercentileForCandidate)
	if cutoffIdx < 1 {
		cutoffIdx = 1
	}
	if cutoffIdx > totalSymbols {
		cutoffIdx = totalSymbols
	}

	positiveCount := 0
	for _, r := range ranks {
		if r.netValue > 0 {
			positiveCount++
		}
	}
	proxyBreadth := float64(positiveCount) / float64(totalSymbols)

	ct.mu.Lock()
	defer ct.mu.Unlock()

	for i, r := range ranks {
		if i >= cutoffIdx {
			break
		}
		if r.netValue <= 0 {
			continue
		}

		sym, ok := agg.symbolRingBuffer(r.code)
		if !ok || sym == nil {
			continue
		}

		shortWindow := sym.windowByCountAndTime(NShort, CapShort, now)
		_, _, buyVal, sellVal, _, _ := sumTrades(shortWindow)
		netShort := buyVal - sellVal
		burstConfirm := (netShort > 0 && r.netValue > 0) || (netShort < 0 && r.netValue < 0)
		if !burstConfirm || netShort <= 0 {
			continue // spec §3.1.b — burst harus searah net session
		}

		blockWindow := sym.windowByCountAndTime(NBlock, CapBlock, now)
		baselineWindow := agg.symbolBaselineTrades(r.code)
		bigLotTh := bigLotThresholdFor(baselineWindow)
		blockBuyCount := 0
		lastPriceSeen := int64(0)
		nonDecreasing := true
		var lastBlockPrice int64
		// blockWindow terurut dari TERBARU ke TERLAMA (lihat ringbuffer.lastN), jadi
		// untuk cek "harga sama atau naik" kita baca mundur (dari lama ke baru).
		for i := len(blockWindow) - 1; i >= 0; i-- {
			t := blockWindow[i]
			if t.Action != "BUY" || t.Lot < bigLotTh {
				continue
			}
			blockBuyCount++
			if lastBlockPrice != 0 && t.Price < lastBlockPrice {
				nonDecreasing = false
			}
			lastBlockPrice = t.Price
			lastPriceSeen = t.Price
		}
		blockBuyDetected := blockBuyCount >= MinBlockBuyCount && nonDecreasing
		if !blockBuyDetected {
			continue // spec §3.1.c
		}

		percentileRank := 1.0 - float64(i)/float64(totalSymbols)

		existing, has := ct.state[r.code]
		if !has {
			ct.state[r.code] = &CandidateSignal{
				StockCode:              r.code,
				Stage:                  "CANDIDATE_WATCH",
				NetValueRankPercentile: percentileRank,
				BlockBuyDetected:       blockBuyDetected,
				OrderbookSupport:       "NOT_SUBSCRIBED",
				FirstDetectedAt:        now,
				ProxyBreadthIntraday:   proxyBreadth,
				LastPrice:              lastPriceSeen,
			}
			continue
		}
		existing.NetValueRankPercentile = percentileRank
		existing.BlockBuyDetected = blockBuyDetected
		existing.ProxyBreadthIntraday = proxyBreadth
		if lastPriceSeen > 0 {
			existing.LastPrice = lastPriceSeen
		}
		if existing.Stage == "EXPIRED" {
			existing.Stage = "CANDIDATE_WATCH"
			existing.FirstDetectedAt = now
			existing.OrderbookSupport = "NOT_SUBSCRIBED"
		}
	}

	// Expire kandidat yang tidak ada follow-through, sesuai spec §3.3.
	for code, c := range ct.state {
		if c.Stage != "EXPIRED" && now.Sub(c.FirstDetectedAt) > CandidateExpireAfter && c.Stage != "CANDIDATE_CONFIRMED" {
			c.Stage = "EXPIRED"
		}
		_ = code
	}
}

// SetOrderbookSupport dipanggil setelah evaluasi orderbook (§3.2) tersedia.
// support: POSITIVE | NEGATIVE. Jika POSITIVE, stage naik ke CANDIDATE_CONFIRMED.
func (ct *CandidateTracker) SetOrderbookSupport(code string, support string) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	c, ok := ct.state[code]
	if !ok {
		return
	}
	c.OrderbookSupport = support
	if support == "POSITIVE" {
		c.Stage = "CANDIDATE_CONFIRMED"
	}
}

// NeedingOrderbook mengembalikan kode simbol yang berstatus CANDIDATE_WATCH dan
// belum disubscribe orderbook-nya — dipakai main loop untuk memperluas
// topSymbolsForOrderbook callback (lihat spec §6).
func (ct *CandidateTracker) NeedingOrderbook() []string {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	out := []string{}
	for code, c := range ct.state {
		if c.Stage == "CANDIDATE_WATCH" && c.OrderbookSupport == "NOT_SUBSCRIBED" {
			out = append(out, code)
		}
	}
	return out
}

func (ct *CandidateTracker) All() []CandidateSignal {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	out := make([]CandidateSignal, 0, len(ct.state))
	for _, c := range ct.state {
		out = append(out, *c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FirstDetectedAt.After(out[j].FirstDetectedAt) })
	return out
}

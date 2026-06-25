package collector

// MinOrderbookSnapshots sesuai spec §3.2 — tunggu minimal 2-3 snapshot bid/offer
// sebelum dievaluasi, supaya tidak menilai dari data orderbook yang belum stabil.
const MinOrderbookSnapshots = 2

// obSnapshotSeen melacak jumlah snapshot yang sudah diterima per simbol,
// supaya EvaluateOrderbookSupport tahu kapan data cukup stabil untuk dinilai.
// Disimpan terpisah, bukan di Aggregator, supaya tidak mengubah struktur yang
// sudah dipakai bagian lain — state ini murni kebutuhan Strategi B tahap 2.
type OrderbookEvaluator struct {
	seen map[string]int
}

func NewOrderbookEvaluator() *OrderbookEvaluator {
	return &OrderbookEvaluator{seen: map[string]int{}}
}

func (e *OrderbookEvaluator) RecordSnapshot(code string) int {
	e.seen[code]++
	return e.seen[code]
}

// Evaluate menilai bid support & offer pressure sesuai spec §3.2.
// Mengembalikan "POSITIVE", "NEGATIVE", atau "PENDING" (jika data belum cukup/kosong).
func (e *OrderbookEvaluator) Evaluate(code string, ob *OrderbookState, avgGrossLotPerMinute float64) string {
	if ob == nil {
		return "PENDING"
	}
	if e.seen[code] < MinOrderbookSnapshots {
		return "PENDING"
	}
	if len(ob.Bid) == 0 || len(ob.Offer) == 0 {
		return "PENDING"
	}

	topN := 3
	if topN > len(ob.Bid) {
		topN = len(ob.Bid)
	}
	var bidLot int64
	for i := 0; i < topN; i++ {
		bidLot += ob.Bid[i].Lot
	}

	// Bid support check (spec §3.2): bid tebal relatif terhadap kecepatan transaksi
	// per menit mendukung tesis akumulasi. avgGrossLotPerMinute=0 -> data belum cukup, PENDING.
	if avgGrossLotPerMinute <= 0 {
		return "PENDING"
	}
	bidSupportRatio := float64(bidLot) / avgGrossLotPerMinute

	// Threshold PLACEHOLDER awal — bid 3 level teratas setara >= 2x volume transaksi
	// per menit dianggap "tebal". Belum dikalibrasi (lihat spec §7/§8).
	const bidSupportThreshold = 2.0
	if bidSupportRatio >= bidSupportThreshold {
		return "POSITIVE"
	}
	return "NEGATIVE"
}

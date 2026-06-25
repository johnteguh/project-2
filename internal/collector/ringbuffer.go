package collector

import (
	"sync"
	"time"

	"stockbit-realtime-server/internal/stockbit"
)

// ringBuffer menyimpan N trade terakhir per simbol secara circular,
// dipakai sebagai basis rolling_window_short/mid dan lookback_for_block
// sesuai spec §1.1 (window berbasis jumlah trade, bukan waktu absolut).
//
// Thread-safety: ringBuffer punya mutex sendiri karena ditulis oleh OnTrade
// (goroutine penerima WS) dan dibaca oleh scoring/discovery loop secara
// konkuren. Aggregator.mu melindungi MAP-nya (ringBuffers), bukan isi tiap
// buffer — jadi ringBuffer butuh proteksi sendiri di level ini.
type ringBuffer struct {
	mu    sync.Mutex
	items []stockbit.Trade
	head  int
	size  int
	cap   int
}

func newRingBuffer(capacity int) *ringBuffer {
	if capacity <= 0 {
		capacity = 100
	}
	return &ringBuffer{items: make([]stockbit.Trade, capacity), cap: capacity}
}

func (r *ringBuffer) push(t stockbit.Trade) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items[r.head] = t
	r.head = (r.head + 1) % r.cap
	if r.size < r.cap {
		r.size++
	}
}

// lastN mengembalikan n trade terakhir, terurut dari TERBARU ke TERLAMA.
// Jika n <= 0 atau n > size, kembalikan semua yang ada.
func (r *ringBuffer) lastN(n int) []stockbit.Trade {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n <= 0 || n > r.size {
		n = r.size
	}
	out := make([]stockbit.Trade, n)
	idx := (r.head - 1 + r.cap) % r.cap
	for i := 0; i < n; i++ {
		out[i] = r.items[idx]
		idx = (idx - 1 + r.cap) % r.cap
	}
	return out
}

// windowByCountAndTime mengambil window dinamis: berhenti pada N trade ATAU
// begitu trade lebih tua dari maxAge dari sekarang, mana yang lebih dulu —
// sesuai aturan fallback cap di spec §1.1.
func (r *ringBuffer) windowByCountAndTime(maxN int, maxAge time.Duration, now time.Time) []stockbit.Trade {
	all := r.lastN(maxN)
	cutoff := now.Add(-maxAge)
	out := make([]stockbit.Trade, 0, len(all))
	for _, t := range all {
		if t.ExchangeTS.Before(cutoff) {
			break
		}
		out = append(out, t)
	}
	return out
}

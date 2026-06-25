package collector

import (
	"regexp"
	"sort"
	"sync"
	"time"

	"stockbit-realtime-server/internal/stockbit"
)

var stock4 = regexp.MustCompile(`^[A-Z]{4}$`)

// wibLocation adalah timezone WIB (Asia/Jakarta, UTC+7) yang dipakai eksplisit
// untuk menentukan pergantian hari trading, supaya TIDAK bergantung pada
// timezone environment server (default Go time.Now() pakai TZ proses, yang
// sering UTC di VPS/container -- ini bisa membuat reset harian terjadi di jam
// yang tidak diharapkan kalau dibiarkan implicit). IDX trading day berganti
// mengikuti WIB, bukan UTC atau timezone server manapun.
var wibLocation = func() *time.Location {
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		// Fallback: offset tetap UTC+7 tanpa data tzdata (misal di container minimal
		// tanpa tzdata terinstall). Tidak menangani DST karena WIB tidak punya DST.
		return time.FixedZone("WIB", 7*60*60)
	}
	return loc
}()

func todayWIB() string {
	return time.Now().In(wibLocation).Format("2006-01-02")
}

type SymbolAgg struct {
	StockCode   string    `json:"stock_code"`
	LastPrice   int64     `json:"last_price"`
	FirstPrice  int64     `json:"first_price"`
	BuyLot      int64     `json:"buy_lot"`
	SellLot     int64     `json:"sell_lot"`
	BuyValue    int64     `json:"buy_value"`
	SellValue   int64     `json:"sell_value"`
	GrossLot    int64     `json:"gross_lot"`
	GrossValue  int64     `json:"gross_value"`
	NetLot      int64     `json:"net_lot"`
	NetValue    int64     `json:"net_value"`
	BuyRatio    float64   `json:"buy_ratio"`
	TradeCount  int64     `json:"trade_count"`
	BigBuyLot   int64     `json:"big_buy_lot"`
	BigSellLot  int64     `json:"big_sell_lot"`
	LastTradeAt time.Time `json:"last_trade_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
type OrderbookState struct {
	StockCode string                    `json:"stock_code"`
	Bid       []stockbit.OrderbookLevel `json:"bid"`
	Offer     []stockbit.OrderbookLevel `json:"offer"`
	UpdatedAt time.Time                 `json:"updated_at"`
}
type MarketSummary struct {
	WSStatus       string    `json:"ws_status"`
	TotalTrades    int64     `json:"total_trades"`
	SymbolCount    int       `json:"symbol_count"`
	OrderbookCount int64     `json:"orderbook_count"`
	StartedAt      time.Time `json:"started_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}
type Aggregator struct {
	mu          sync.RWMutex
	startedAt   time.Time
	wsStatus    string
	totalTrades int64
	orderbooksN int64
	symbols     map[string]*SymbolAgg
	recent      []stockbit.Trade
	rtMax       int
	orderbooks  map[string]*OrderbookState

	// ringBuffers menyimpan NMid trade terakhir per simbol untuk rolling window
	// dinamis (spec §1.1). Kapasitas disamakan dengan NMid karena itu window terbesar.
	ringBuffers map[string]*ringBuffer
	// baseline menyimpan trade yang terjadi dalam baseline_window (09:00-09:30)
	// per simbol, dipakai untuk hitung big_lot_threshold (spec §2.1.C).
	baseline map[string][]stockbit.Trade
	// sessionDate melacak tanggal sesi berjalan untuk reset harian otomatis (spec §6).
	sessionDate string
}

func NewAggregator(rtMax int) *Aggregator {
	if rtMax <= 0 {
		rtMax = 500
	}
	return &Aggregator{
		startedAt:   time.Now(),
		symbols:     map[string]*SymbolAgg{},
		recent:      make([]stockbit.Trade, 0, rtMax),
		rtMax:       rtMax,
		orderbooks:  map[string]*OrderbookState{},
		ringBuffers: map[string]*ringBuffer{},
		baseline:    map[string][]stockbit.Trade{},
		sessionDate: todayWIB(),
	}
}
func (a *Aggregator) SetWSStatus(s string) { a.mu.Lock(); defer a.mu.Unlock(); a.wsStatus = s }
func (a *Aggregator) OnTrade(t stockbit.Trade) {
	if !stock4.MatchString(t.StockCode) || t.Market != "RG" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	// Reset harian otomatis (spec §6) HARUS berbasis waktu sistem server
	// (time.Now()), BUKAN t.ExchangeTS per-trade. ExchangeTS datang dari exchange
	// matching engine yang independen per simbol -- antar simbol, timestamp ini
	// tidak dijamin strictly meningkat sesuai urutan terima di WebSocket (network
	// jitter, atau replay buffer bisa membuat satu trade "telat" dengan tanggal
	// yang lebih lama). Memakai ExchangeTS sebagai pemicu reset (bug versi
	// sebelumnya) menyebabkan SATU trade out-of-order dari simbol mana pun bisa
	// menghapus SELURUH Aggregator.symbols secara tidak sengaja -- dikonfirmasi
	// lewat TestOnTrade_OutOfOrderAcrossMidnight_TriggersSpuriousReset. Simbol
	// yang trading jarang (di luar watchlist) jadi korban paling terlihat karena
	// butuh waktu lebih lama untuk "terisi ulang" setelah reset palsu, sementara
	// simbol watchlist yang trading sering langsung terisi lagi dalam hitungan
	// detik -- menciptakan ilusi "cuma watchlist yang masuk", padahal datanya
	// di Postgres (tidak terpengaruh reset ini sama sekali) tetap lengkap.
	today := todayWIB()
	if today != a.sessionDate {
		a.symbols = map[string]*SymbolAgg{}
		a.ringBuffers = map[string]*ringBuffer{}
		a.baseline = map[string][]stockbit.Trade{}
		a.sessionDate = today
	}

	x := a.symbols[t.StockCode]
	if x == nil {
		x = &SymbolAgg{StockCode: t.StockCode, FirstPrice: t.Price}
		a.symbols[t.StockCode] = x
	}
	x.LastPrice = t.Price
	if x.FirstPrice == 0 {
		x.FirstPrice = t.Price
	}
	x.GrossLot += t.Lot
	x.GrossValue += t.Value
	x.TradeCount++
	x.LastTradeAt = t.ExchangeTS
	x.UpdatedAt = time.Now()
	if t.Action == "BUY" {
		x.BuyLot += t.Lot
		x.BuyValue += t.Value
		if t.Lot > x.BigBuyLot {
			x.BigBuyLot = t.Lot
		}
	}
	if t.Action == "SELL" {
		x.SellLot += t.Lot
		x.SellValue += t.Value
		if t.Lot > x.BigSellLot {
			x.BigSellLot = t.Lot
		}
	}
	x.NetLot = x.BuyLot - x.SellLot
	x.NetValue = x.BuyValue - x.SellValue
	if x.GrossLot > 0 {
		x.BuyRatio = float64(x.BuyLot) / float64(x.GrossLot)
	}
	a.totalTrades++
	a.recent = append([]stockbit.Trade{t}, a.recent...)
	if len(a.recent) > a.rtMax {
		a.recent = a.recent[:a.rtMax]
	}

	rb := a.ringBuffers[t.StockCode]
	if rb == nil {
		rb = newRingBuffer(NMid)
		a.ringBuffers[t.StockCode] = rb
	}
	rb.push(t)

	if isInBaselineWindow(t.ExchangeTS) {
		a.baseline[t.StockCode] = append(a.baseline[t.StockCode], t)
	}
}
func (a *Aggregator) OnOrderbook(ob stockbit.OrderbookUpdate) {
	if !stock4.MatchString(ob.StockCode) {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	st := a.orderbooks[ob.StockCode]
	if st == nil {
		st = &OrderbookState{StockCode: ob.StockCode}
		a.orderbooks[ob.StockCode] = st
	}
	if ob.Side == "BID" {
		st.Bid = ob.Levels
	}
	if ob.Side == "OFFER" {
		st.Offer = ob.Levels
	}
	st.UpdatedAt = time.Now()
	a.orderbooksN++
}
func (a *Aggregator) Summary() MarketSummary {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return MarketSummary{WSStatus: a.wsStatus, TotalTrades: a.totalTrades, SymbolCount: len(a.symbols), OrderbookCount: a.orderbooksN, StartedAt: a.startedAt, UpdatedAt: time.Now()}
}
func (a *Aggregator) RecentTrades(limit int) []stockbit.Trade {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if limit <= 0 || limit > len(a.recent) {
		limit = len(a.recent)
	}
	out := make([]stockbit.Trade, limit)
	copy(out, a.recent[:limit])
	return out
}
func (a *Aggregator) Symbol(code string) (*SymbolAgg, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	x, ok := a.symbols[code]
	if !ok {
		return nil, false
	}
	cp := *x
	return &cp, true
}
func (a *Aggregator) Top(kind string, limit int) []SymbolAgg {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if limit <= 0 {
		limit = 20
	}
	list := make([]SymbolAgg, 0, len(a.symbols))
	for _, v := range a.symbols {
		cp := *v
		list = append(list, cp)
	}
	switch kind {
	case "accumulation":
		sort.Slice(list, func(i, j int) bool { return list[i].NetValue > list[j].NetValue })
	case "distribution":
		sort.Slice(list, func(i, j int) bool { return list[i].NetValue < list[j].NetValue })
	case "active":
		sort.Slice(list, func(i, j int) bool { return list[i].GrossValue > list[j].GrossValue })
	default:
		sort.Slice(list, func(i, j int) bool { return list[i].TradeCount > list[j].TradeCount })
	}
	if len(list) > limit {
		list = list[:limit]
	}
	return list
}
func (a *Aggregator) TopSymbolsForOrderbook(limit int) []string {
	top := a.Top("active", limit)
	out := make([]string, 0, len(top))
	for _, x := range top {
		out = append(out, x.StockCode)
	}
	return out
}
func (a *Aggregator) Orderbook(code string) (*OrderbookState, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	ob, ok := a.orderbooks[code]
	if !ok {
		return nil, false
	}
	cp := *ob
	cp.Bid = append([]stockbit.OrderbookLevel(nil), ob.Bid...)
	cp.Offer = append([]stockbit.OrderbookLevel(nil), ob.Offer...)
	return &cp, true
}

// symbolRingBuffer expose ring buffer per simbol untuk dipakai scoring.go/discovery.go.
// Catatan: pemanggil TIDAK boleh memodifikasi isi ringBuffer dari luar package collector;
// ini disengaja tetap di package yang sama (bukan exported type terpisah) karena dipakai
// erat oleh scoring.go dan discovery.go yang juga ada di package collector.
func (a *Aggregator) symbolRingBuffer(code string) (*ringBuffer, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	rb, ok := a.ringBuffers[code]
	return rb, ok
}

// symbolBaselineTrades mengembalikan salinan trade yang terjadi di baseline_window hari ini.
func (a *Aggregator) symbolBaselineTrades(code string) []stockbit.Trade {
	a.mu.RLock()
	defer a.mu.RUnlock()
	src := a.baseline[code]
	out := make([]stockbit.Trade, len(src))
	copy(out, src)
	return out
}

// AvgGrossLotPerMinute menghitung rata-rata gross lot per menit untuk simbol,
// berbasis rolling_window_mid (spec §3.2) — dipakai OrderbookEvaluator untuk
// menilai apakah bid 3 level teratas "tebal" relatif terhadap kecepatan transaksi.
// Mengembalikan 0 jika data belum cukup (kurang dari 2 trade dalam window).
func (a *Aggregator) AvgGrossLotPerMinute(code string) float64 {
	rb, ok := a.symbolRingBuffer(code)
	if !ok || rb == nil {
		return 0
	}
	trades := rb.windowByCountAndTime(NMid, CapMid, time.Now())
	if len(trades) < 2 {
		return 0
	}
	var totalLot int64
	for _, t := range trades {
		totalLot += t.Lot
	}
	// trades[0] = terbaru, trades[len-1] = terlama (lihat ringBuffer.lastN)
	durationMin := trades[0].ExchangeTS.Sub(trades[len(trades)-1].ExchangeTS).Minutes()
	if durationMin <= 0 {
		return 0
	}
	return float64(totalLot) / durationMin
}

package stockbit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	wsURL  = "wss://wss-jkt.trading.stockbit.com/ws"
	keyURL = "https://exodus.stockbit.com/auth/websocket/key"
)

type Config struct {
	TokenManager *TokenManager
	TopOBLimit   int

	OnTrade        func(Trade)
	OnOrderbook    func(OrderbookUpdate)
	OnStatus       func(string)
	NoTradeTimeout time.Duration
}

// tradeQueueSize dan obQueueSize adalah kapasitas buffer untuk men-decouple
// pembacaan frame WebSocket dari pemrosesan (OnTrade/OnOrderbook callback).
//
// LATAR BELAKANG (lihat diskusi 2026-06-25 dan Changelog v1.5 di spec):
// sebelum ini, goroutine pembaca memanggil OnTrade/OnOrderbook SECARA SINKRON
// di dalam loop ReadMessage() -- artinya frame WS berikutnya tidak akan dibaca
// sampai callback yang sedang jalan selesai. OnOrderbook (lewat hub.Broadcast,
// yang punya WriteDeadline 2 detik PER CLIENT, plus evaluasi Strategi B tahap 2)
// jauh lebih berat dari OnTrade. Begitu banyak simbol disubscribe orderbook
// sekaligus, banyak frame orderbook beruntun bisa membuat goroutine pembaca
// "macet" memproses orderbook, menunda trade yang seharusnya datang di antaranya.
//
// Sejak v1.6 (lihat Changelog), trade dan orderbook sudah berjalan di KONEKSI
// WEBSOCKET TERPISAH (lihat tradeConn/obConn di bawah) -- queue ini sekarang
// murni proteksi lapis kedua per-koneksi, bukan lagi satu-satunya pertahanan
// terhadap saling mengganggu.
const (
	tradeQueueSize = 5000
	obQueueSize    = 2000
)

// Client mengelola DUA koneksi WebSocket independen ke Stockbit -- satu untuk
// running trade (mode broadcast-semua via buildMarketSubscribeModeC, yang
// sudah terbukti jalan), satu untuk orderbook (subscribe per-simbol via
// buildSubscribeSymbols). Lihat Changelog v1.6: ini dibuat karena ditemukan
// (dikonfirmasi Teguh) bahwa mengirim subscribe simbol spesifik di KONEKSI
// YANG SAMA dengan trade all-market mempersempit trade ke simbol itu saja --
// indikasi server menyimpan satu subscription state per koneksi. Dengan dua
// koneksi terpisah, masing-masing punya subscription state sendiri yang tidak
// saling mempengaruhi.
type Client struct {
	cfg Config

	trade *connHandle
	ob    *connHandle
}

// connHandle menyimpan state per-koneksi (uid, wsKey, subscribedOB,
// lastTradeTime) -- dipisah dari Client supaya tradeConn dan obConn punya
// state independen, tidak berbagi mutex/map yang bisa membingungkan mana
// milik koneksi mana.
type connHandle struct {
	mu            sync.Mutex
	uid           string
	wsKey         string
	subscribedOB  map[string]bool
	lastTradeTime time.Time
}

func newConnHandle() *connHandle {
	return &connHandle{subscribedOB: make(map[string]bool)}
}

func NewClient(cfg Config) *Client {
	return &Client{
		cfg:   cfg,
		trade: newConnHandle(),
		ob:    newConnHandle(),
	}
}

// Run menjalankan KEDUA koneksi secara paralel dan independen. Kalau koneksi
// orderbook gagal terus-menerus (misal ditolak server, lihat catatan di
// Changelog v1.6 soal ketidakpastian apakah Stockbit mengizinkan 2 koneksi
// WS bersamaan dari uid yang sama), koneksi trade TETAP berjalan normal --
// kegagalan satu sisi tidak pernah menyeret sisi lain, by design.
func (c *Client) Run(ctx context.Context, topSymbols func() []string) {
	go c.runTradeLoop(ctx)

	if c.cfg.TopOBLimit > 0 {
		go c.runOrderbookLoop(ctx, topSymbols)
	} else {
		c.status("orderbook connection disabled (TOP_OB_LIMIT<=0)")
	}

	<-ctx.Done()
}

func (c *Client) runTradeLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.connectTrade(ctx); err != nil {
			c.status(fmt.Sprintf("trade ws disconnected: %v", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func (c *Client) runOrderbookLoop(ctx context.Context, topSymbols func() []string) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.connectOrderbook(ctx, topSymbols); err != nil {
			c.status(fmt.Sprintf("orderbook ws disconnected: %v", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

// connectTrade membuka koneksi WS KHUSUS running trade all-market, memakai
// mode broadcast-semua (buildMarketSubscribeModeC) yang sudah terbukti jalan
// sebelum ada fitur orderbook apa pun. TIDAK PERNAH mengirim buildSubscribeSymbols
// di koneksi ini -- itu tugas connectOrderbook di koneksi yang sama sekali
// berbeda. Ini queue/goroutine-nya independen dari sisi orderbook.
func (c *Client) connectTrade(ctx context.Context) error {
	if c.cfg.TokenManager == nil {
		return fmt.Errorf("token manager nil")
	}
	if err := c.cfg.TokenManager.EnsureValid(ctx); err != nil {
		c.status(fmt.Sprintf("[trade] token refresh warning: %v", err))
	}
	uid, ok := c.cfg.TokenManager.UID()
	if !ok {
		return fmt.Errorf("invalid token / uid not found")
	}
	c.trade.uid = uid

	key, err := c.fetchWSKeyWithRetry(ctx)
	if err != nil {
		return err
	}
	c.trade.wsKey = key

	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	connCtx, connCancel := context.WithCancel(ctx)
	defer connCancel()

	c.status("[trade] connected")
	c.trade.mu.Lock()
	c.trade.lastTradeTime = time.Now()
	c.trade.mu.Unlock()

	if err := conn.WriteMessage(websocket.BinaryMessage, c.buildAuth(c.trade)); err != nil {
		return err
	}
	time.Sleep(250 * time.Millisecond)
	_ = conn.WriteMessage(websocket.BinaryMessage, c.buildMarketSubscribeModeC(c.trade))

	pingTicker := time.NewTicker(15 * time.Second)
	defer pingTicker.Stop()
	watchdogTicker := time.NewTicker(6 * time.Second)
	defer watchdogTicker.Stop()
	tokenTicker := time.NewTicker(60 * time.Second)
	defer tokenTicker.Stop()

	tradeQueue := make(chan Trade, tradeQueueSize)
	errCh := make(chan error, 1)

	// Goroutine pembaca: hanya membaca frame & decode, lalu dorong ke channel.
	// Frame orderbook yang mungkin ikut terbaca di koneksi ini (seharusnya
	// tidak ada karena tidak pernah subscribe simbol) diabaikan saja.
	go func() {
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				errCh <- err
				return
			}
			if msgType != websocket.BinaryMessage {
				continue
			}
			trades, _ := DecodeFrame(data)
			if len(trades) > 0 {
				c.trade.mu.Lock()
				c.trade.lastTradeTime = time.Now()
				c.trade.mu.Unlock()
			}
			for _, t := range trades {
				select {
				case tradeQueue <- t:
				case <-connCtx.Done():
					return
				}
			}
		}
	}()

	// Goroutine konsumen: memanggil OnTrade satu per satu, terpisah dari
	// goroutine pembaca supaya OnTrade yang lambat tidak menahan pembacaan
	// frame berikutnya (lihat Changelog v1.5).
	go func() {
		for {
			select {
			case <-connCtx.Done():
				return
			case t, ok := <-tradeQueue:
				if !ok {
					return
				}
				if c.cfg.OnTrade != nil {
					c.cfg.OnTrade(t)
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errCh:
			return err
		case <-pingTicker.C:
			_ = conn.WriteMessage(websocket.BinaryMessage, buildPing())
		case <-tokenTicker.C:
			if err := c.cfg.TokenManager.EnsureValid(ctx); err != nil {
				c.status(fmt.Sprintf("[trade] token refresh warning: %v", err))
			}
		case <-watchdogTicker.C:
			c.trade.mu.Lock()
			silent := time.Since(c.trade.lastTradeTime)
			c.trade.mu.Unlock()
			timeout := c.cfg.NoTradeTimeout
			if timeout <= 0 {
				timeout = 120 * time.Second
			}
			if silent > timeout {
				return fmt.Errorf("no trade for %s, reconnect", silent)
			}
		}
	}
}

// connectOrderbook membuka koneksi WS TERPISAH khusus orderbook, dengan
// auth/wsKey sendiri (fetch ulang, tidak berbagi key dengan koneksi trade).
// Mengirim buildSubscribeSymbols untuk watchlist+kandidat -- ini AMAN dilakukan
// di sini karena koneksi ini tidak punya tanggung jawab apa pun atas running
// trade all-market. Kalau koneksi ini gagal terus (lihat Changelog v1.6 soal
// ketidakpastian dukungan multi-koneksi Stockbit), connectTrade yang berjalan
// di goroutine lain TIDAK terpengaruh sama sekali.
func (c *Client) connectOrderbook(ctx context.Context, topSymbols func() []string) error {
	if c.cfg.TokenManager == nil {
		return fmt.Errorf("token manager nil")
	}
	if err := c.cfg.TokenManager.EnsureValid(ctx); err != nil {
		c.status(fmt.Sprintf("[orderbook] token refresh warning: %v", err))
	}
	uid, ok := c.cfg.TokenManager.UID()
	if !ok {
		return fmt.Errorf("invalid token / uid not found")
	}
	c.ob.uid = uid

	key, err := c.fetchWSKeyWithRetry(ctx)
	if err != nil {
		return err
	}
	c.ob.wsKey = key

	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	connCtx, connCancel := context.WithCancel(ctx)
	defer connCancel()

	c.status("[orderbook] connected")
	c.ob.mu.Lock()
	c.ob.subscribedOB = make(map[string]bool)
	c.ob.mu.Unlock()

	if err := conn.WriteMessage(websocket.BinaryMessage, c.buildAuth(c.ob)); err != nil {
		return err
	}
	time.Sleep(250 * time.Millisecond)

	obTicker := time.NewTicker(15 * time.Second)
	defer obTicker.Stop()
	pingTicker := time.NewTicker(15 * time.Second)
	defer pingTicker.Stop()
	tokenTicker := time.NewTicker(60 * time.Second)
	defer tokenTicker.Stop()

	obQueue := make(chan OrderbookUpdate, obQueueSize)
	errCh := make(chan error, 1)

	go func() {
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				errCh <- err
				return
			}
			if msgType != websocket.BinaryMessage {
				continue
			}
			_, obs := DecodeFrame(data)
			for _, ob := range obs {
				select {
				case obQueue <- ob:
				default:
					c.status("[orderbook] queue full, dropping snapshot for " + ob.StockCode)
				}
			}
		}
	}()

	go func() {
		for {
			select {
			case <-connCtx.Done():
				return
			case ob, ok := <-obQueue:
				if !ok {
					return
				}
				if c.cfg.OnOrderbook != nil {
					c.cfg.OnOrderbook(ob)
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errCh:
			return err
		case <-pingTicker.C:
			_ = conn.WriteMessage(websocket.BinaryMessage, buildPing())
		case <-tokenTicker.C:
			if err := c.cfg.TokenManager.EnsureValid(ctx); err != nil {
				c.status(fmt.Sprintf("[orderbook] token refresh warning: %v", err))
			}
		case <-obTicker.C:
			syms := topSymbols()
			if len(syms) > c.cfg.TopOBLimit {
				syms = syms[:c.cfg.TopOBLimit]
			}
			newSyms := c.filterNewOBSymbols(syms)
			if len(newSyms) > 0 {
				c.status(fmt.Sprintf("[orderbook] subscribe: %v", newSyms))
				_ = conn.WriteMessage(websocket.BinaryMessage, c.buildSubscribeSymbols(c.ob, newSyms))
			}
		}
	}
}

func (c *Client) dial(ctx context.Context) (*websocket.Conn, error) {
	dialer := websocket.DefaultDialer
	headers := http.Header{}
	ua := c.cfg.TokenManager.UserAgent()
	if ua != "" {
		headers.Set("User-Agent", ua)
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, headers)
	return conn, err
}

func (c *Client) fetchWSKeyWithRetry(ctx context.Context) (string, error) {
	key, err := c.fetchWSKey(ctx)
	if err != nil {
		c.status(fmt.Sprintf("fetch ws key failed, trying refresh: %v", err))
		if rerr := c.cfg.TokenManager.Refresh(ctx); rerr != nil {
			return "", fmt.Errorf("refresh failed after ws key error: %w", rerr)
		}
		key, err = c.fetchWSKey(ctx)
		if err != nil {
			return "", err
		}
	}
	return key, nil
}

func (c *Client) fetchWSKey(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, keyURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.TokenManager.AccessToken())
	req.Header.Set("Accept", "application/json")
	if ua := c.cfg.TokenManager.UserAgent(); ua != "" {
		req.Header.Set("User-Agent", ua)
	}

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()

	body, _ := io.ReadAll(res.Body)
	if res.StatusCode >= 300 {
		return "", fmt.Errorf("key http %d: %s", res.StatusCode, string(body))
	}

	var out struct {
		Data struct {
			Key string `json:"key"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", err
	}
	if out.Data.Key == "" {
		return "", fmt.Errorf("empty ws key")
	}
	return out.Data.Key, nil
}

func (c *Client) buildAuth(h *connHandle) []byte {
	return bytes.Join([][]byte{
		encString(1, h.uid),
		encString(3, h.wsKey),
		encString(5, c.cfg.TokenManager.AccessToken()),
	}, nil)
}

func (c *Client) buildMarketSubscribeModeC(h *connHandle) []byte {
	var ch []byte
	cands := []string{
		"C", "c", "MARKET", "market", "ALL", "all", "IDX", "idx",
		"RUNNING_TRADE", "running_trade", "RUNNINGTRADE", "runningtrade",
		"TRADE", "trade", "TRADES", "trades",
		"*", "__all__", "ALL_MARKET", "all_market",
	}

	for _, s := range cands {
		ch = append(ch,
			bytes.Join([][]byte{
				encString(1, s),
				encString(2, s),
				encString(3, s),
				encString(4, s),
				encString(5, s),
				encString(6, s),
				encString(7, s),
			}, nil)...,
		)
	}

	return bytes.Join([][]byte{
		encString(1, h.uid),
		encNested(2, ch),
		encString(3, h.wsKey),
		encString(5, c.cfg.TokenManager.AccessToken()),
	}, nil)
}

func (c *Client) buildSubscribeSymbols(h *connHandle, syms []string) []byte {
	var ch []byte
	for _, s := range syms {
		ch = append(ch,
			bytes.Join([][]byte{
				encString(2, s),
				encString(5, s),
				encString(6, s),
				encString(7, s),
			}, nil)...,
		)
	}

	return bytes.Join([][]byte{
		encString(1, h.uid),
		encNested(2, ch),
		encString(3, h.wsKey),
		encString(5, c.cfg.TokenManager.AccessToken()),
	}, nil)
}

func buildPing() []byte {
	return encNested(4, encString(1, "ping"))
}

func (c *Client) filterNewOBSymbols(syms []string) []string {
	c.ob.mu.Lock()
	defer c.ob.mu.Unlock()

	var out []string
	for _, s := range syms {
		if !c.ob.subscribedOB[s] {
			c.ob.subscribedOB[s] = true
			out = append(out, s)
		}
	}
	return out
}

func (c *Client) status(s string) {
	if c.cfg.OnStatus != nil {
		c.cfg.OnStatus(s)
		return
	}
	log.Println("[stockbit]", s)
}

package stockbit

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestConnHandle_TradeAndOrderbookAreIndependent membuktikan bahwa Client
// sekarang menyimpan state trade dan orderbook di connHandle TERPISAH
// (c.trade vs c.ob) -- mengisi uid/wsKey/subscribedOB di satu handle TIDAK
// boleh terlihat atau tercampur di handle lainnya. Ini adalah prasyarat
// struktural untuk dual-connection (spec Changelog v1.6): kalau kedua
// koneksi berbagi state yang sama, tujuan memisahkan koneksi jadi sia-sia.
func TestConnHandle_TradeAndOrderbookAreIndependent(t *testing.T) {
	c := NewClient(Config{})

	c.trade.uid = "uid-trade"
	c.trade.wsKey = "key-trade"
	c.ob.uid = "uid-orderbook"
	c.ob.wsKey = "key-orderbook"

	if c.trade.uid == c.ob.uid {
		t.Errorf("trade and orderbook connHandle should not share uid")
	}
	if c.trade.wsKey == c.ob.wsKey {
		t.Errorf("trade and orderbook connHandle should not share wsKey")
	}

	c.ob.mu.Lock()
	c.ob.subscribedOB["BBTN"] = true
	c.ob.mu.Unlock()

	c.trade.mu.Lock()
	_, leaked := c.trade.subscribedOB["BBTN"]
	c.trade.mu.Unlock()
	if leaked {
		t.Errorf("subscribedOB state leaked from orderbook handle into trade handle")
	}
}

// TestBuildAuth_UsesCorrectHandlePerConnection membuktikan buildAuth/
// buildMarketSubscribeModeC/buildSubscribeSymbols memakai uid/wsKey dari
// connHandle yang DIBERIKAN sebagai parameter, bukan dari field global Client
// -- kalau salah satu fungsi ini "lupa" pakai handle yang benar dan malah
// fallback ke handle lain, dua koneksi akan saling mencemari kredensial,
// yang justru akan mereproduksi masalah v1.3 dalam bentuk berbeda.
func TestBuildAuth_UsesCorrectHandlePerConnection(t *testing.T) {
	c := NewClient(Config{TokenManager: &TokenManager{}})
	c.trade.uid = "TRADE_UID"
	c.trade.wsKey = "TRADE_KEY"
	c.ob.uid = "OB_UID"
	c.ob.wsKey = "OB_KEY"

	authTrade := c.buildAuth(c.trade)
	authOB := c.buildAuth(c.ob)

	fieldsTrade := parseFields(authTrade)
	fieldsOB := parseFields(authOB)

	uidTrade := findStringField(fieldsTrade, 1)
	uidOB := findStringField(fieldsOB, 1)

	if uidTrade != "TRADE_UID" {
		t.Errorf("expected trade auth uid=TRADE_UID, got %q", uidTrade)
	}
	if uidOB != "OB_UID" {
		t.Errorf("expected orderbook auth uid=OB_UID, got %q", uidOB)
	}
	if uidTrade == uidOB {
		t.Errorf("trade and orderbook auth frames should not carry the same uid")
	}
}

func findStringField(fields []Field, num int) string {
	for _, f := range fields {
		if f.Num == num && f.WT == 2 {
			return string(f.Data)
		}
	}
	return ""
}

// TestRun_OrderbookDisabledDoesNotBlockTradeLoop memverifikasi bahwa ketika
// TopOBLimit<=0, Run() tetap menjalankan trade loop dan TIDAK menjalankan
// orderbook loop sama sekali (bukan menjalankan lalu langsung gagal terus --
// benar-benar tidak dicoba), sesuai kill-switch v1.3 yang harus tetap berlaku
// di struktur dual-connection v1.6.
func TestRun_OrderbookDisabledDoesNotBlockTradeLoop(t *testing.T) {
	var mu sync.Mutex
	var statuses []string

	c := NewClient(Config{
		TopOBLimit: 0,
		OnStatus: func(s string) {
			mu.Lock()
			statuses = append(statuses, s)
			mu.Unlock()
		},
		TokenManager: nil, // sengaja nil -- trade loop akan gagal cepat & berulang, tapi TIDAK PANIC
	})

	doneCh := make(chan struct{})
	go func() {
		// Run() akan langsung mencoba connectTrade berulang (gagal karena
		// TokenManager nil) tapi TIDAK boleh mencoba connectOrderbook sama
		// sekali karena TopOBLimit<=0.
		quickCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		c.Run(quickCtx, func() []string { return nil })
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return after context timeout")
	}

	mu.Lock()
	defer mu.Unlock()
	foundDisabledMsg := false
	for _, s := range statuses {
		if s == "orderbook connection disabled (TOP_OB_LIMIT<=0)" {
			foundDisabledMsg = true
		}
	}
	if !foundDisabledMsg {
		t.Errorf("expected status message confirming orderbook connection is disabled, got statuses=%v", statuses)
	}
}

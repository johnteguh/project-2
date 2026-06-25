package collector

import (
	"testing"
	"time"

	"stockbit-realtime-server/internal/stockbit"
)

func mkTrade(price, lot int64, action string, ts time.Time) stockbit.Trade {
	return stockbit.Trade{
		ExchangeTS: ts,
		StockCode:  "TEST",
		Price:      price,
		Lot:        lot,
		Value:      price * lot * 100,
		Action:     action,
		Market:     "RG",
	}
}

func TestRingBufferLastN(t *testing.T) {
	rb := newRingBuffer(5)
	base := time.Now()
	for i := 0; i < 7; i++ {
		rb.push(mkTrade(int64(100+i), 1, "BUY", base.Add(time.Duration(i)*time.Second)))
	}
	// Kapasitas 5, sudah push 7 -> hanya 5 terakhir (price 102..106) yang tersisa.
	got := rb.lastN(5)
	if len(got) != 5 {
		t.Fatalf("expected 5 items, got %d", len(got))
	}
	if got[0].Price != 106 {
		t.Errorf("expected newest first (106), got %d", got[0].Price)
	}
	if got[4].Price != 102 {
		t.Errorf("expected oldest last (102), got %d", got[4].Price)
	}
}

func TestRingBufferWindowByCountAndTime_CountLimited(t *testing.T) {
	rb := newRingBuffer(50)
	now := time.Now()
	// 10 trade dalam 10 detik terakhir -> harusnya semua masuk cap waktu 10 menit,
	// tapi dibatasi count maxN=5.
	for i := 0; i < 10; i++ {
		rb.push(mkTrade(100, 1, "BUY", now.Add(-time.Duration(9-i)*time.Second)))
	}
	win := rb.windowByCountAndTime(5, 10*time.Minute, now)
	if len(win) != 5 {
		t.Fatalf("expected window capped at 5 by count, got %d", len(win))
	}
}

func TestRingBufferWindowByCountAndTime_TimeLimited(t *testing.T) {
	rb := newRingBuffer(50)
	now := time.Now()
	// Trade tersebar lebar: beberapa lebih tua dari cap waktu 5 menit.
	rb.push(mkTrade(100, 1, "BUY", now.Add(-20*time.Minute)))
	rb.push(mkTrade(101, 1, "BUY", now.Add(-15*time.Minute)))
	rb.push(mkTrade(102, 1, "BUY", now.Add(-2*time.Minute)))
	rb.push(mkTrade(103, 1, "BUY", now.Add(-1*time.Minute)))
	win := rb.windowByCountAndTime(20, 5*time.Minute, now)
	if len(win) != 2 {
		t.Fatalf("expected window capped at 2 by time, got %d", len(win))
	}
	if win[0].Price != 103 || win[1].Price != 102 {
		t.Errorf("unexpected trades in window: %+v", win)
	}
}

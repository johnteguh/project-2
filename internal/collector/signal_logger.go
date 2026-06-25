package collector

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// SignalLogger menulis snapshot PositionSignal/CandidateSignal ke tabel
// signal_log, sesuai proses R&D Tahap 2 (spec §8): "decision logic aktif
// tapi PAPER (tidak eksekusi nyata)". Tujuannya supaya histori sinyal bisa
// direview di akhir hari, dibandingkan dengan harga aktual dan (begitu
// tersedia) data broker EOD — bukan untuk eksekusi otomatis.
type SignalLogger struct {
	db *pgxpool.Pool
}

func NewSignalLogger(db *pgxpool.Pool) *SignalLogger {
	return &SignalLogger{db: db}
}

func (l *SignalLogger) LogPositions(ctx context.Context, signals []PositionSignal) {
	if l.db == nil {
		return
	}
	for _, s := range signals {
		payload, err := json.Marshal(s)
		if err != nil {
			continue
		}
		_, err = l.db.Exec(ctx,
			`INSERT INTO signal_log(signal_kind, stock_code, status, payload) VALUES($1,$2,$3,$4)`,
			"position", s.StockCode, s.Status, payload)
		if err != nil {
			log.Printf("[signal_logger] insert position error: %v", err)
		}
	}
}

func (l *SignalLogger) LogCandidates(ctx context.Context, signals []CandidateSignal) {
	if l.db == nil {
		return
	}
	for _, s := range signals {
		payload, err := json.Marshal(s)
		if err != nil {
			continue
		}
		_, err = l.db.Exec(ctx,
			`INSERT INTO signal_log(signal_kind, stock_code, status, payload) VALUES($1,$2,$3,$4)`,
			"candidate", s.StockCode, s.Stage, payload)
		if err != nil {
			log.Printf("[signal_logger] insert candidate error: %v", err)
		}
	}
}

// LogIntervalDefault sesuai catatan §8 Tahap 2 — logging tidak perlu setiap
// broadcast WS (5 detik, terlalu sering untuk tabel log harian), cukup
// periodik lebih jarang untuk keperluan review historis.
const LogIntervalDefault = 1 * time.Minute

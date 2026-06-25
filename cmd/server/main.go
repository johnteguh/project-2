package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"stockbit-realtime-server/internal/api"
	"stockbit-realtime-server/internal/collector"
	"stockbit-realtime-server/internal/db"
	"stockbit-realtime-server/internal/stockbit"
	"stockbit-realtime-server/internal/watchlist"

	"github.com/joho/godotenv"
)

func main() {
	_ = godotenv.Load()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL kosong")
	}

	httpAddr := getenv("HTTP_ADDR", ":8080")
	batchSize := getenvInt("BATCH_SIZE", 500)
	flushMS := getenvInt("BATCH_FLUSH_MS", 1000)
	topOBLimit := getenvInt("TOP_OB_LIMIT", 0)
	noTradeTimeoutSec := getenvInt("NO_TRADE_TIMEOUT_SEC", 120)
	watchlistFile := getenv("WATCHLIST_FILE", "./watchlist.json")
	signalIntervalMS := getenvInt("SIGNAL_BROADCAST_MS", 5000)
	screeningIntervalMS := getenvInt("SCREENING_INTERVAL_MS", 60000)
	signalLogIntervalMS := getenvInt("SIGNAL_LOG_INTERVAL_MS", 60000)

	tokenFile := getenv("STOCKBIT_TOKEN_FILE", "./token.json")
	tm := stockbit.NewTokenManager(
		tokenFile,
		os.Getenv("STOCKBIT_BEARER_TOKEN"),
		os.Getenv("STOCKBIT_REFRESH_TOKEN"),
		os.Getenv("STOCKBIT_USER_AGENT"),
	)

	if err := tm.Load(); err != nil {
		log.Fatalf("token load error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := tm.EnsureValid(ctx); err != nil {
		log.Printf("token refresh warning on startup: %v", err)
	}

	pool, err := db.NewPool(ctx, databaseURL)
	if err != nil {
		log.Fatalf("db connect error: %v", err)
	}
	defer pool.Close()

	agg := collector.NewAggregator(500)
	writer := collector.NewBatchWriter(pool, batchSize, time.Duration(flushMS)*time.Millisecond)
	hub := api.NewHub()

	wl := watchlist.NewStore(watchlistFile)
	candidates := collector.NewCandidateTracker()
	obEval := collector.NewOrderbookEvaluator()

	client := stockbit.NewClient(stockbit.Config{
		TokenManager:   tm,
		TopOBLimit:     topOBLimit,
		NoTradeTimeout: time.Duration(noTradeTimeoutSec) * time.Second,
		OnTrade: func(t stockbit.Trade) {
			agg.OnTrade(t)
			writer.Add(t)
			hub.Broadcast(api.WSMessage{Type: "trade", Data: t})
		},
		OnOrderbook: func(ob stockbit.OrderbookUpdate) {
			agg.OnOrderbook(ob)
			hub.Broadcast(api.WSMessage{Type: "orderbook", Data: ob})

			// Strategi B tahap 2 (spec §3.2): evaluasi bid support hanya untuk
			// kandidat yang sedang menunggu validasi orderbook.
			obEval.RecordSnapshot(ob.StockCode)
			needsEval := false
			for _, c := range candidates.NeedingOrderbook() {
				if c == ob.StockCode {
					needsEval = true
					break
				}
			}
			if needsEval {
				state, ok := agg.Orderbook(ob.StockCode)
				if ok {
					avgLot := agg.AvgGrossLotPerMinute(ob.StockCode)
					support := obEval.Evaluate(ob.StockCode, state, avgLot)
					if support == "POSITIVE" || support == "NEGATIVE" {
						candidates.SetOrderbookSupport(ob.StockCode, support)
					}
				}
			}
		},
		OnStatus: func(s string) {
			log.Println("[stockbit]", s)
			agg.SetWSStatus(s)
			hub.Broadcast(api.WSMessage{Type: "status", Data: map[string]any{"status": s}})
		},
	})

	go writer.Run(ctx)

	// topSymbolsForOrderbook: gabungan watchlist (posisi existing) + kandidat
	// Strategi B yang butuh validasi orderbook (spec §3.2, §6).
	//
	// STATUS SAAT INI: fungsi ini TETAP dipanggil, tapi obTicker di ws_client.go
	// tidak akan mengirim subscribe apa pun selama TOP_OB_LIMIT=0 (default).
	// Ini sengaja -- ditemukan 2026-06-25 bahwa mengirim subscribe simbol
	// spesifik membuat running trade ALL MARKET berhenti (lihat komentar
	// obTicker di ws_client.go dan Changelog v1.3 di spec). Akibatnya Strategi B
	// tahap 2 (orderbook bid-support validation) tidak aktif -- kandidat akan
	// stuck di CANDIDATE_WATCH sampai EXPIRED, OrderbookSupport selalu PENDING.
	// JANGAN naikkan TOP_OB_LIMIT tanpa verifikasi protokol subscribe yang aman.
	combinedOBSymbols := func() []string {
		seen := map[string]bool{}
		out := []string{}
		for _, p := range wl.All() {
			if !seen[p.StockCode] {
				seen[p.StockCode] = true
				out = append(out, p.StockCode)
			}
		}
		for _, c := range candidates.NeedingOrderbook() {
			if !seen[c] {
				seen[c] = true
				out = append(out, c)
			}
		}
		return out
	}

	go client.Run(ctx, combinedOBSymbols)

	// Loop screening Strategi B (spec §3.1) — berjalan periodik, TIDAK setiap trade,
	// karena screening market-wide tidak perlu granularitas per-tick.
	go func() {
		ticker := time.NewTicker(time.Duration(screeningIntervalMS) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				candidates.RunScreening(agg, time.Now())
			}
		}
	}()

	// Loop broadcast signal Strategi A + B ke dashboard via WS, periodik
	// (bukan tiap trade) karena scoring di scoring.go cukup berat untuk dihitung
	// ulang per-tick untuk semua posisi.
	go func() {
		ticker := time.NewTicker(time.Duration(signalIntervalMS) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				now := time.Now()
				positions := wl.All()
				posSignals := make([]collector.PositionSignal, 0, len(positions))
				for _, p := range positions {
					posSignals = append(posSignals, collector.EvaluatePosition(p, agg, now))
				}
				hub.Broadcast(api.WSMessage{Type: "position_signals", Data: posSignals})
				hub.Broadcast(api.WSMessage{Type: "candidate_signals", Data: candidates.All()})
			}
		}
	}()

	// Loop logging signal ke Postgres (Tahap 2 R&D, spec §8) — interval lebih
	// jarang dari broadcast WS karena tujuannya review historis, bukan realtime UI.
	signalLogger := collector.NewSignalLogger(pool)
	go func() {
		ticker := time.NewTicker(time.Duration(signalLogIntervalMS) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				now := time.Now()
				positions := wl.All()
				posSignals := make([]collector.PositionSignal, 0, len(positions))
				for _, p := range positions {
					posSignals = append(posSignals, collector.EvaluatePosition(p, agg, now))
				}
				signalLogger.LogPositions(ctx, posSignals)
				signalLogger.LogCandidates(ctx, candidates.All())
			}
		}
	}()

	router := api.NewRouter(api.Dependencies{
		Aggregator: agg,
		DB:         pool,
		Hub:        hub,
		Watchlist:  wl,
		Candidates: candidates,
	})

	server := &http.Server{
		Addr:              httpAddr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("HTTP server running at http://localhost%s", httpAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("shutting down...")
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = server.Shutdown(shutdownCtx)
}

func getenv(k, def string) string {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	return v
}

func getenvInt(k string, def int) int {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

package api

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"stockbit-realtime-server/internal/collector"
	"stockbit-realtime-server/internal/watchlist"
)

type Dependencies struct {
	Aggregator *collector.Aggregator
	DB         *pgxpool.Pool
	Hub        *Hub
	Watchlist  *watchlist.Store
	Candidates *collector.CandidateTracker
}

func NewRouter(dep Dependencies) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", serveDashboard)
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		clients := 0
		if dep.Hub != nil {
			clients = dep.Hub.ClientCount()
		}
		writeJSON(w, map[string]any{"ok": true, "ws_clients": clients})
	})
	mux.HandleFunc("/api/market/summary", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, dep.Aggregator.Summary()) })
	mux.HandleFunc("/api/market/top-accumulation", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, dep.Aggregator.Top("accumulation", limit(r, 20)))
	})
	mux.HandleFunc("/api/market/top-distribution", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, dep.Aggregator.Top("distribution", limit(r, 20)))
	})
	mux.HandleFunc("/api/market/top-active", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, dep.Aggregator.Top("active", limit(r, 20))) })
	mux.HandleFunc("/api/market/running-trade", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, dep.Aggregator.RecentTrades(limit(r, 100))) })

	// Strategi A — confirmation layer untuk posisi existing (spec §2, §4).
	mux.HandleFunc("/api/signals/positions", func(w http.ResponseWriter, r *http.Request) {
		if dep.Watchlist == nil {
			writeJSON(w, []collector.PositionSignal{})
			return
		}
		now := time.Now()
		positions := dep.Watchlist.All()
		out := make([]collector.PositionSignal, 0, len(positions))
		for _, p := range positions {
			out = append(out, collector.EvaluatePosition(p, dep.Aggregator, now))
		}
		writeJSON(w, out)
	})

	// Strategi B — follow-the-money discovery, market-wide (spec §3, §4).
	mux.HandleFunc("/api/signals/candidates", func(w http.ResponseWriter, r *http.Request) {
		if dep.Candidates == nil {
			writeJSON(w, []collector.CandidateSignal{})
			return
		}
		writeJSON(w, dep.Candidates.All())
	})

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		if dep.Hub == nil {
			http.Error(w, "ws hub not enabled", 500)
			return
		}
		dep.Hub.ServeWS(w, r)
	})
	mux.HandleFunc("/api/symbol/", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/symbol/")
		parts := strings.Split(strings.Trim(path, "/"), "/")
		if len(parts) == 0 || parts[0] == "" {
			http.Error(w, "symbol required", 400)
			return
		}
		code := strings.ToUpper(parts[0])
		if len(parts) == 1 || parts[1] == "summary" {
			x, ok := dep.Aggregator.Symbol(code)
			if !ok {
				http.Error(w, "not found", 404)
				return
			}
			writeJSON(w, x)
			return
		}
		if parts[1] == "orderbook" {
			x, ok := dep.Aggregator.Orderbook(code)
			if !ok {
				http.Error(w, "not found", 404)
				return
			}
			writeJSON(w, x)
			return
		}
		http.Error(w, "not found", 404)
	})
	return withCORS(mux)
}
func limit(r *http.Request, def int) int {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	if n > 500 {
		return 500
	}
	return n
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(204)
			return
		}
		next.ServeHTTP(w, r)
	})
}

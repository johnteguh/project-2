package watchlist

import (
	"encoding/json"
	"os"
	"sync"
	"time"
)

// Position merepresentasikan satu posisi existing yang dipantau Strategi A.
// EntryDate dipakai untuk menentukan H+1 vs H+2+ pada stop loss v4.
type Position struct {
	StockCode  string  `json:"stock_code"`
	EntryPrice float64 `json:"entry_price"`
	EntryDate  string  `json:"entry_date"` // format YYYY-MM-DD
	Lot        int64   `json:"lot"`
	Notes      string  `json:"notes,omitempty"`
}

type fileFormat struct {
	Positions []Position `json:"positions"`
}

type Store struct {
	mu        sync.RWMutex
	positions map[string]Position
	path      string
}

func NewStore(path string) *Store {
	s := &Store{positions: map[string]Position{}, path: path}
	_ = s.Load()
	return s
}

func (s *Store) Load() error {
	b, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var f fileFormat
	if err := json.Unmarshal(b, &f); err != nil {
		return err
	}
	m := make(map[string]Position, len(f.Positions))
	for _, p := range f.Positions {
		m[p.StockCode] = p
	}
	s.mu.Lock()
	s.positions = m
	s.mu.Unlock()
	return nil
}

func (s *Store) All() []Position {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Position, 0, len(s.positions))
	for _, p := range s.positions {
		out = append(out, p)
	}
	return out
}

func (s *Store) Get(code string) (Position, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.positions[code]
	return p, ok
}

// HoldingDay menghitung H+N berbasis kalender hari kalender sejak EntryDate (bukan trading day).
// Pendekatan ini sederhana dan konservatif: dipakai murni untuk menentukan ambang stop loss aktif
// (-10% di H+1, -6% di H+2+) sesuai spec v4. Kalau perlu trading-day-aware nanti, ini titik upgradenya.
func HoldingDay(entryDate string, now time.Time) int {
	t, err := time.Parse("2006-01-02", entryDate)
	if err != nil {
		return 0
	}
	days := int(now.Sub(t).Hours() / 24)
	if days < 0 {
		days = 0
	}
	return days
}

// ActiveStopLossPct mengembalikan ambang stop loss aktif sesuai exit rule v4:
// -10% toleransi di H+1, mengetat ke -6% dari H+2 dan seterusnya.
func ActiveStopLossPct(holdingDay int) float64 {
	if holdingDay <= 1 {
		return -10.0
	}
	return -6.0
}

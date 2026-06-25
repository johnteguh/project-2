CREATE TABLE IF NOT EXISTS running_trades (
  id BIGSERIAL PRIMARY KEY,
  exchange_ts TIMESTAMPTZ,
  received_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  stock_code TEXT NOT NULL,
  price BIGINT NOT NULL,
  lot BIGINT NOT NULL,
  value BIGINT NOT NULL,
  action TEXT NOT NULL,
  market TEXT,
  raw JSONB
);

CREATE INDEX IF NOT EXISTS idx_running_trades_code_ts ON running_trades(stock_code, exchange_ts DESC);
CREATE INDEX IF NOT EXISTS idx_running_trades_ts ON running_trades(exchange_ts DESC);
CREATE INDEX IF NOT EXISTS idx_running_trades_code_action_ts ON running_trades(stock_code, action, exchange_ts DESC);

-- signal_log menyimpan snapshot periodik dari output Strategi A (posisi existing)
-- dan Strategi B (kandidat), sesuai proses R&D Tahap 2 di spec
-- INTRADAY_SCREENING_METHODOLOGY.md §8: "decision logic aktif tapi PAPER".
-- Tabel ini BUKAN basis eksekusi otomatis — murni log untuk review harian
-- (apakah sinyal yang muncul make sense dibanding harga & data broker EOD).
CREATE TABLE IF NOT EXISTS signal_log (
  id BIGSERIAL PRIMARY KEY,
  logged_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  signal_kind TEXT NOT NULL, -- 'position' | 'candidate'
  stock_code TEXT NOT NULL,
  status TEXT NOT NULL,      -- HOLD/WATCH/EXIT_HARD/EXIT_SOFT atau CANDIDATE_WATCH/CANDIDATE_CONFIRMED/EXPIRED
  payload JSONB NOT NULL     -- snapshot lengkap PositionSignal atau CandidateSignal
);

CREATE INDEX IF NOT EXISTS idx_signal_log_code_ts ON signal_log(stock_code, logged_at DESC);
CREATE INDEX IF NOT EXISTS idx_signal_log_kind_ts ON signal_log(signal_kind, logged_at DESC);

-- bss_validation_log menyimpan hasil pencocokan harian antara Block Signature
-- Score (BSS) intraday (proxy lot-size, real-time) dengan broker concentration
-- ratio aktual dari data EOD (broker_activity.csv / broker_summary_broker_daily.csv).
-- Ini mekanisme continuous learning sesuai spec §2.1.C dan §8 — dipakai untuk
-- menentukan hit-rate BSS sebelum bobotnya dipercaya naik di Composite Confidence.
-- Diisi oleh proses terpisah (bukan oleh backend real-time), setelah market tutup.
CREATE TABLE IF NOT EXISTS bss_validation_log (
  id BIGSERIAL PRIMARY KEY,
  trade_date DATE NOT NULL,
  stock_code TEXT NOT NULL,
  window_start TIMESTAMPTZ NOT NULL,
  window_end TIMESTAMPTZ NOT NULL,
  bss_intraday DOUBLE PRECISION NOT NULL,        -- BSS yang dihitung real-time pada window ini
  broker_concentration_ratio DOUBLE PRECISION,   -- dihitung dari data EOD, sesuai window yang sama
  top_dist_broker TEXT,                          -- dari broker_summary_stock_daily.csv, jika match
  match_assessment TEXT,                         -- 'CONFIRMED' | 'FALSE_POSITIVE' | 'INCONCLUSIVE'
  notes TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_bss_validation_date_code ON bss_validation_log(trade_date, stock_code);

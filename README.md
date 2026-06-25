# Stockbit Realtime Server — MVP v2 TokenManager

Backend WS-only untuk:
- Connect Stockbit WebSocket
- Decode running trade all-market
- Batch insert PostgreSQL
- Hitung aggregator realtime di backend
- Expose API untuk dashboard HTML
- Auto refresh token via `POST https://exodus.stockbit.com/login/refresh`

## 1. Setup DB

```bash
docker compose up -d postgres
psql "postgres://postgres:postgres@localhost:5432/stockbit_rt?sslmode=disable" < internal/db/schema.sql
```

## 2. Setup ENV

```bash
cp .env.example .env
cp token.example.json token.json
```

Isi `token.json`:

```json
{
  "access_token": "...",
  "refresh_token": "...",
  "access_expired_at": "",
  "refresh_expired_at": "",
  "user_agent": "Mozilla/5.0 ..."
}
```

`access_expired_at` dan `refresh_expired_at` boleh kosong. Server akan coba baca expiry dari JWT bila memungkinkan.

## 3. Run

```bash
go mod tidy
go run ./cmd/server
```

Buka:

```txt
http://localhost:8080
```

## Token Flow

```txt
load token.json
↓
cek access token
↓
kalau hampir expired:
    POST https://exodus.stockbit.com/login/refresh
    Authorization: Bearer <refresh_token>
↓
simpan access + refresh baru ke token.json
↓
GET /auth/websocket/key
↓
connect websocket
```

## Kalau refresh gagal

Server akan log:

```txt
token refresh failed
```

Solusi:
1. Login manual lagi.
2. Ambil `data.access.token` dan `data.refresh.token`.
3. Update `token.json`.
4. Restart server.

## API

```txt
GET /api/health
GET /api/market/summary
GET /api/market/top-accumulation?limit=20
GET /api/market/top-distribution?limit=20
GET /api/market/top-active?limit=20
GET /api/market/running-trade?limit=100
GET /api/symbol/{code}/summary
GET /api/symbol/{code}/orderbook
```

### Strategi A — Confirmation layer posisi existing

```txt
GET /api/signals/positions
```

Mengembalikan array `PositionSignal` per posisi di `watchlist.json`: status
`HOLD | WATCH | EXIT_HARD | EXIT_SOFT`, confidence score, DPS, REV flag, BSS,
return dari entry, dan ambang stop loss v4 yang aktif. Lihat
`INTRADAY_SCREENING_METHODOLOGY.md` §2 dan §4 untuk definisi lengkap.

**EXIT_HARD = stop loss v4, mutlak.** EXIT_SOFT dan WATCH adalah sinyal dari
order flow real-time — rekomendasi untuk direview manual, BUKAN trigger
otomatis. Lihat §5 dan §8 di spec untuk kejujuran metodologis soal apa yang
belum tervalidasi.

### Strategi B — Follow-the-money discovery

```txt
GET /api/signals/candidates
```

Mengembalikan array `CandidateSignal`: kandidat baru dari screening market-wide,
dengan stage `CANDIDATE_WATCH | CANDIDATE_CONFIRMED | EXPIRED`. Lihat spec §3.

### Setup watchlist (posisi existing)

```bash
cp watchlist.example.json watchlist.json
```

Isi `entry_price`, `entry_date` (format `YYYY-MM-DD`), dan `lot` sesuai
transaksi nyata untuk tiap posisi. File ini di-load ulang setiap kali
`/api/signals/positions` dipanggil — restart server tidak diperlukan setelah
edit file (lihat `watchlist.Store.Load` jika ingin hot-reload otomatis,
saat ini reload terjadi tiap request, bukan watcher file).

### Env var baru (lihat `.env.example` untuk detail)

```txt
TOP_OB_LIMIT=20            # aman diaktifkan sejak v1.6 -- lihat catatan di bawah
WATCHLIST_FILE=./watchlist.json
SIGNAL_BROADCAST_MS=5000   # interval broadcast WS position_signals/candidate_signals
SCREENING_INTERVAL_MS=60000
SIGNAL_LOG_INTERVAL_MS=60000  # interval tulis ke tabel signal_log (Tahap 2 R&D)
```

**Soal `TOP_OB_LIMIT` — riwayat singkat (detail lengkap di
`INTRADAY_SCREENING_METHODOLOGY.md` Changelog v1.3 dan v1.6):**

Sebelumnya (v1.3) ditemukan bahwa mengaktifkan subscribe orderbook membuat
running trade ALL MARKET berhenti, karena subscribe dikirim di koneksi WS
yang sama dengan trade. **Sejak v1.6, trade dan orderbook berjalan di DUA
KONEKSI WEBSOCKET TERPISAH** (`connectTrade` dan `connectOrderbook` di
`internal/stockbit/ws_client.go`), masing-masing dengan auth/wsKey sendiri —
jadi subscribe simbol di sisi orderbook seharusnya tidak lagi menyentuh
trade. `TOP_OB_LIMIT>0` sekarang aman dicoba.

**Yang masih belum terverifikasi:** apakah Stockbit mengizinkan 2 koneksi WS
aktif bersamaan dari uid yang sama. Kalau koneksi orderbook gagal terus,
log akan menunjukkan prefix `[orderbook]` terpisah dari `[trade]` — desainnya
memang supaya kegagalan satu sisi tidak menyeret sisi lain. Kalau ternyata
bermasalah, set `TOP_OB_LIMIT=0` untuk mematikan koneksi orderbook sepenuhnya
tanpa mempengaruhi trade.

### Methodology spec

Logika scoring (DPS, REV, BSS, Composite Confidence, status HOLD/WATCH/EXIT,
Strategi B discovery) didokumentasikan lengkap di
`INTRADAY_SCREENING_METHODOLOGY.md` — file ini adalah single source of truth.
Setiap perubahan logika di kode WAJIB tercermin di Changelog spec tersebut.

**Status saat ini: Tahap 1 (§8 spec) — mode logging/paper.** Sinyal sudah
dihitung dan ditampilkan, tapi belum dikalibrasi dengan data live (lihat §7,
§9 spec). Jangan jadikan EXIT_SOFT/WATCH/CANDIDATE_CONFIRMED sebagai dasar
eksekusi modal nyata tanpa review manual sampai proses kalibrasi di §8
selesai.

### Catatan soal `go.mod`

`go.mod` punya beberapa `replace` directive (`gopkg.in/yaml.v3`,
`gopkg.in/check.v1`, `golang.org/x/crypto`, `golang.org/x/text`,
`golang.org/x/sync`) yang mengarahkan ke mirror resmi di GitHub. Ini dibuat
karena environment build tertentu memblokir domain `golang.org`/`gopkg.in`
secara langsung. Aman dipakai di environment manapun (hash go.sum tetap
identik dengan upstream) — tapi kalau kamu menjalankan `go mod tidy` ulang
di lingkungan dengan akses internet normal, baris `replace` ini bisa dihapus
tanpa masalah.

## Database — tabel baru

Selain `running_trades`, sekarang ada:

- `signal_log` — snapshot periodik `PositionSignal`/`CandidateSignal` untuk
  review historis (Tahap 2 R&D, paper logging — bukan basis eksekusi).
- `bss_validation_log` — hasil pencocokan BSS intraday vs broker concentration
  EOD, untuk continuous learning (Tahap 3 R&D). Pengisian tabel ini dari
  `broker_activity.csv`/`broker_summary_broker_daily.csv` masih proses
  manual/terpisah, belum otomatis di backend.

Jalankan ulang `schema.sql` untuk membuat tabel baru ini (idempotent, aman
dijalankan di atas database yang sudah ada):

```bash
psql "$DATABASE_URL" < internal/db/schema.sql
```



## v3 Realtime Dashboard via Backend WebSocket

Versi ini menambahkan WebSocket server di backend:

```txt
/ws
```

Alur data:

```txt
Stockbit WS -> Go backend collector -> /ws backend -> HTML dashboard
```

HTML dashboard di `http://localhost:8080/` akan:

1. mengambil snapshot awal lewat REST API,
2. connect ke `ws://localhost:8080/ws`,
3. menerima trade baru realtime tanpa polling setiap detik.

Setting penting di `.env`:

```env
TOP_OB_LIMIT=20
NO_TRADE_TIMEOUT_SEC=120
```

Sejak v1.6, trade dan orderbook memakai koneksi WS terpisah ke Stockbit
(lihat bagian "Strategi B" di atas) — `TOP_OB_LIMIT=0` mematikan koneksi
orderbook sepenuhnya tanpa mempengaruhi trade; `TOP_OB_LIMIT>0` mengaktifkan
auto-subscribe orderbook di koneksinya sendiri.

Decoder running trade terbaru:

```txt
field 1  = timestamp
field 2  = stock_code
field 3  = price
field 4  = lot / 100
field 5  = action, 1 BUY, 2 SELL
field 6  = market, 1 RG sementara
field 9  = trade number / sequence
field 11 = value candidate
```

Run:

```bash
go run cmd/server/main.go
```

Buka:

```txt
http://localhost:8080/
```

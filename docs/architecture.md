# Architecture

Satu proses Python asyncio, event-driven. Engine deteksi adalah fungsi murni (tanpa I/O)
sehingga bisa dites unit dan dipakai ulang untuk historical replay.

```
Binance WS (/market, N koneksi)      Binance REST (rate limiter + weight header)
            │                                   │ bootstrap, gap-fill, fallback
            ▼                                   │
   Exchange Data Collector ◄────────────────────┘
   (parse, validasi, UTC, closed-candle only)
            │
            ▼
   CandleStore (ring buffer per simbol/TF) ──► DB (write-behind)          [M2]
            │
   Market Scanner (koordinator per batas 3m/15m, cek kelengkapan)         [M2]
            │
   Engines: VolumeAnomaly | Breakout+Sideways | LiquiditySweep |
            Structure | Behaviour | LiquidityMapping                     [M3–M6]
            │
   Signal Manager (event ID deterministik, dedupe, cooldown, outbox)      [M7]
            │
   Notifier → Telegram (retry idempoten, rate limit, digest)              [M7]

   MetricsRegistry ─► HealthChecker ─► Heartbeat 4 jam / Critical alert   [M8]
   systemd (Restart + WatchdogSec) / dead-man switch eksternal            [M8]
```

## Fakta Binance yang menjadi dasar desain (dicek Desember 2026)

- REST: default 2.400 request weight/menit per **IP**; 429 = rate limited, 418 = IP ban
  (durasi naik 2 menit s/d 3 hari untuk pelanggar berulang). Header
  `X-MBX-USED-WEIGHT-1M` menunjukkan weight terpakai.
- `GET /fapi/v1/klines` weight: limit <100 → 1, 100–499 → 2, 500–1000 → 5, >1000 → 10
  (maks 1500). `exchangeInfo` → 1. `ticker/24hr` tanpa simbol → 40.
- WebSocket USD-M memakai endpoint ber-route: `/public` (high-frequency, mis. depth),
  `/market` (kline, markPrice, ticker, aggTrade), `/private` (user data). Koneksi tanpa
  route hanya menerima data `/public` → kline **wajib** lewat `/market`.
- Maks 1024 stream/koneksi; maks 10 pesan masuk (klien→server, termasuk pong)/detik;
  koneksi diputus setelah 24 jam; server ping tiap 3 menit, putus jika tak ada pong
  10 menit.

## Milestone 1 — komponen yang sudah ada

| Modul | Tanggung jawab |
|---|---|
| `app/config.py` | Settings dari env/.env (prefix `MIB_`), validasi batas Binance, tanpa secret default |
| `app/exchange/rate_limiter.py` | Budget weight per menit (default 50% dari limit), sinkron dengan header, blokir saat 429/418 |
| `app/exchange/binance_rest.py` | Client REST publik: ping, time (offset jam), exchangeInfo, ticker/24hr, klines, klines_range (paginasi); retry 5xx/network dengan backoff+jitter; 4xx tidak di-retry |
| `app/exchange/symbol_manager.py` | Universe dari exchangeInfo, laporan eksklusi per alasan, diff added/removed, refresh periodik, tidak menghapus universe karena respons kosong |
| `app/exchange/binance_ws.py` | Sharding stream ke beberapa koneksi `/market`, SUBSCRIBE/UNSUBSCRIBE live dengan throttle, reconnect backoff+jitter, deteksi koneksi stale, rotasi terjadwal sebelum 24 jam (bergiliran, di luar momen close candle), batas global percobaan koneksi, hanya candle **closed** & valid yang diteruskan |
| `app/exchange/models.py`, `app/utils/validators.py` | Parsing ketat + validasi OHLCV (alignment waktu, high/low, volume ≥ 0, dst.) |
| `app/monitoring/metrics.py` | Counter berjendela waktu (untuk heartbeat 4 jam), gauge, last-seen |
| `app/main.py` | Entry point M1 + graceful shutdown (SIGINT/SIGTERM) |
| `scripts/live_check.py` | Verifikasi live di VPS: konektivitas, universe, coverage per batas candle, latensi, CPU/RAM |

### Batasan yang diketahui (diselesaikan di milestone berikut)

- Gap candle saat reconnect/rotasi belum diisi ulang — tugas Candle Manager di M2
  (REST gap-fill per batas candle).
- Metrik belum persisten — M8.
- Batas percobaan koneksi WS untuk Futures tidak terdokumentasi; dipakai batas konservatif
  100 percobaan / 5 menit per IP.

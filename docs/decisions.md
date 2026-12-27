# Decision Log (ADR)

Setiap keputusan yang mempengaruhi perilaku sistem dicatat di sini. Developer tidak boleh
mengarang requirement yang belum diputuskan (PRD §20). Status: **Approved** (disetujui
pemilik project), **Open** (belum diputuskan — komponen terkait belum boleh diimplementasi).

Tanggal persetujuan awal: 2026-12-17.

## Approved

| ID | Topik | Keputusan | Milestone |
|---|---|---|---|
| D-001 | Market universe | Quote `USDT`, `contractType = PERPETUAL`, status `TRADING`. Perpetual TradFi (`TRADIFI_PERPETUAL`: emas, saham, dsb.) **dikecualikan**. **Tanpa filter volume 24 jam** (`MIN_QUOTE_VOLUME_24H=0`) agar semua low cap ikut; threshold tetap bisa diatur. | M1 |
| D-001a | Underlying type | Allowlist `COIN` + `INDEX` (indeks crypto, mis. BTCDOMUSDT). Tipe lain/baru otomatis dikecualikan **dan dilaporkan** per alasan. *Interpretasi developer dari "semua crypto" — mohon konfirmasi.* | M1 |
| D-002 | Deployment | Hetzner CAX11 (ARM64, 2 vCPU, 4 GB RAM, 40 GB disk), region eu-central. OS Ubuntu 24.04 LTS + systemd. | M1/M10 |
| D-003 | Database | SQLite (WAL) via SQLAlchemy async; migrasi ke PostgreSQL cukup ganti driver. | M2 |
| D-004 | Retensi data | Candle 3m: 14 hari, candle 15m: 180 hari, event & heartbeat: permanen. | M2 |
| D-005 | Volume anomaly | Trigger tetap **raw** `R = V3m / AVG(V15m × 13) ≥ 2.0` (≈10× normal per durasi). Rasio ternormalisasi `5R` disimpan. Volume = **base volume** (`v`); quote volume disimpan. Baseline = 13 candle 15m closed **sebelum** bucket 15m yang memuat candle 3m. | M3 |
| D-006 | Cooldown volume anomaly | 1 alert per simbol per 15 menit, kecuali rasio naik signifikan (definisi "signifikan" → lihat O-003). | M3 |
| D-007 | Sideways detection | Box ternormalisasi ATR: jendela diperluas mundur selama `(HH−LL) ≤ k·ATR`; valid jika ≥2 sentuhan di batas atas dan ≥2 di batas bawah. Squeeze Bollinger hanya metadata. Durasi 8–96 candle 15m. | M4 |
| D-008 | Breakout volume | Multiplier vs rata-rata volume sideways, default 1.0 (PRD), dapat dikonfigurasi; rasio disimpan untuk backtest. | M4 |
| D-009 | Retest / failure | Retest: harga menyentuh batas ±0,25 ATR dalam 16 candle lalu close di sisi breakout. Failure: close kembali di dalam range. | M4 |
| D-010 | Swing | Pivot N=3 kiri/kanan (konfirmasi setelah 3 candle). | M5 |
| D-011 | Liquidity sweep | Penetrasi wick lalu close kembali ≤3 candle → CONFIRMED; body ≥1,5×ATR → WITH_DISPLACEMENT; CHoCH ≤10 candle → WITH_STRUCTURE_CHANGE; EQH/EQL toleransi 0,1×ATR. | M5 |
| D-012 | Timeframe | Structure 15m + 1h; liquidity mapping 15m/1h/4h; behaviour = TF event + 1h. | M5/M6 |
| D-013 | Behaviour thresholds | Draft aturan diajukan di M6 untuk disetujui sebelum implementasi. | M6 |
| D-014 | Notifikasi | Limiter global + digest bila >N event pada satu batas candle. Command interface ditunda. | M7 |
| D-015 | Heartbeat | Setiap 4 jam, selaras jam WIB (00/04/08/12/16/20). | M8 |
| D-016 | Watchdog | systemd `Restart=` + `WatchdogSec` (deteksi hang); dead-man switch eksternal opsional. | M8 |
| D-017 | Histori kurang | Simbol dengan histori < kebutuhan engine → `INSUFFICIENT DATA`, tidak dievaluasi. | M3+ |
| D-018 | Tech stack | Python 3.12+, asyncio, aiohttp, orjson, pydantic-settings, structlog, psutil, pytest. Client Binance ditulis sendiri (tanpa ccxt/python-binance). | M1 |

## Open (harus diputuskan sebelum milestone terkait)

| ID | Pertanyaan | Usulan developer | Sebelum |
|---|---|---|---|
| O-001 | Range konsolidasi dari wick atau body? Perlu buffer minimum agar close dihitung breakout? | Range dari wick; buffer 0 (sesuai PRD), buffer opsional di config. | M4 |
| O-002 | Nilai `k` dan periode ATR untuk sideways box. | ATR(14) pada 15m; `k` dikalibrasi via historical replay, mulai 3.0. | M4 |
| O-003 | Definisi "rasio naik signifikan" yang menembus cooldown. | Rasio ≥ 1,5× rasio alert terakhir. | M3 |
| O-004 | Tujuan Telegram: chat pribadi, grup, atau channel? | Chat pribadi. | M7 |
| O-005 | Baseline volume = 0 (low cap tanpa transaksi). | Tidak dievaluasi (`INSUFFICIENT DATA`), dihitung di metrik. | M3 |

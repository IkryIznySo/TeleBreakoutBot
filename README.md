# Crypto Market Intelligence Bot

Scanner otomatis seluruh pasangan **Binance USDⓈ-M Futures perpetual (USDT)** yang
mengirim market intelligence ke Telegram. **Hanya monitoring & notifikasi** — tidak ada
eksekusi order, manajemen posisi, atau akses dana. Bot hanya memakai market data publik
(tidak butuh API key Binance).

## Status

| Milestone | Status |
|---|---|
| M1 — Binance Integration | ✅ Selesai di sandbox (69 test lulus). **Menunggu live check di VPS.** |
| M2 — Data Processing | Berikutnya |
| M3–M10 | Belum |

Keputusan desain: [`docs/decisions.md`](docs/decisions.md). Arsitektur:
[`docs/architecture.md`](docs/architecture.md).

## Setup di VPS (Hetzner CAX11, Ubuntu 24.04 ARM64)

```bash
sudo apt update && sudo apt install -y python3-venv unzip
sudo timedatectl set-ntp true            # jam harus akurat (candle close berbasis waktu)

# upload zip dari komputer Anda:  scp market-intelligence-bot.zip root@IP_VPS:~
unzip market-intelligence-bot.zip && cd market-intelligence-bot
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt

cp .env.example .env                     # default sudah sesuai keputusan D-001
python -m pytest -q                      # harus: semua passed
```

## Verifikasi live Milestone 1

```bash
. .venv/bin/activate
python -m scripts.live_check --minutes 16
```

Script ini (±17 menit) memeriksa koneksi REST & selisih jam, mengevaluasi universe
asli (beserta daftar simbol yang dikecualikan dan alasannya), mengambil sample kline,
lalu streaming `kline_3m` + `kline_15m` untuk **seluruh** universe dan mengukur coverage
setiap batas candle, latensi, jumlah pesan, reconnect, data invalid, CPU, dan RAM.
Hasil: `VERDICT: PASS/FAIL` di terminal dan `data/live_check_report.json`.

Kirim output terminal (atau isi `data/live_check_report.json`) untuk review sebelum
Milestone 2 dimulai.

## Menjalankan aplikasi (mode M1)

```bash
python -m app.main     # Ctrl+C / SIGTERM untuk berhenti dengan rapi
```

Pada M1 aplikasi menemukan universe, streaming candle closed 3m/15m, me-refresh universe
tiap 15 menit, dan menulis status tiap 60 detik ke `logs/app.log` (JSON). Belum ada
penyimpanan candle, deteksi, atau Telegram.

## Deploy (Hetzner, Docker)

Server: `root@5.222.97.101` (Hetzner CAX11 ARM64), shared with `quant-dca-live`. Path `/opt/market-intelligence-bot`.

```bash
./deploy/deploy.sh                 # tar over SSH, docker compose up -d --build, installs raim-stats.timer
ssh root@5.222.97.101 'cd /opt/market-intelligence-bot && docker compose logs -f --tail=100 bot'
```

The server keeps its own `.env` (never copied by the script) and `cloudflared/` (tunnel `raim-dashboard`).

Containers: `market-intelligence-bot` (the bot), `raim-dashboard` (read-only overview, port
127.0.0.1:8090), `raim-cloudflared` (Cloudflare Tunnel). The host timer `raim-stats.timer` writes
`runtime/docker.json` every 30 s so the dashboard needs no Docker socket.

## Dashboard

https://raim.blacksnake.my.id — login from `MIB_DASH_USER` / `MIB_DASH_PASSWORD` in the server
`.env` (5 wrong attempts per IP = 15 min lockout). It shows bot status, 3m candle coverage,
WebSocket health, warnings/errors, container CPU/RAM/restarts, host load/RAM/disk and recent log
events. The Cloudflare route `raim.blacksnake.my.id/*` has *no Worker* so the zone's wildcard
Worker route (`*.blacksnake.my.id/*`) does not catch it.

Without the tunnel: `ssh -N -L 8090:127.0.0.1:8090 root@5.222.97.101` → http://127.0.0.1:8090

## Konfigurasi

Semua lewat environment variable berprefix `MIB_` atau file `.env` (lihat
`.env.example`). Tidak ada secret di kode. Nilai yang melanggar batas Binance
(mis. >1024 stream per koneksi, ≥10 pesan/detik) ditolak saat start.

## Pengembangan

```bash
python -m pytest -q        # unit + integration test (fake Binance in-process, tanpa internet)
ruff check app tests scripts
mypy app scripts           # strict
```

Struktur:

```
app/
  config.py  main.py
  exchange/   binance_rest.py  binance_ws.py  symbol_manager.py  rate_limiter.py  models.py  errors.py
  monitoring/ metrics.py
  utils/      logger.py  validators.py  timeutils.py
scripts/live_check.py
tests/        fakes/ (fake Binance REST+WS, fake clock)  fixtures/
docs/         decisions.md  architecture.md
```

Waktu internal selalu UTC (epoch ms); WIB hanya untuk tampilan.

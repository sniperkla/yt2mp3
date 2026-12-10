# yt2mp3

YouTube → MP3 converter. Paste a YouTube link, convert, preview in the browser, download the MP3 named after the song title.

## Run (Rust backend — current)

Requirements: Rust toolchain, yt-dlp, Deno, ffmpeg. The converter tools are invoked by absolute path in `src/main.rs`; update those constants if your paths differ.

```sh
cargo build --release
./target/release/ytmp3          # listens on 0.0.0.0:9995 (set PORT to override)
```

Stop: stop the process listening on 9995. The old Python backend (`server.py` + `jobs.py`) is kept as a fallback and is no longer run by default.

## API

- `GET /` — frontend page (single-file HTML/CSS/JS, no build step)
- `POST /api/convert` `{url}` → `{job_id, state}` (400 invalid host / 429 rate limit, 5/min/IP)
- `GET /api/status/{id}` → `{id, url, state, log, started_at, finished_at, result_path, title, error}`
- `GET /api/download/{id}` → `audio/mpeg`, inline (streams into the preview player), filename = sanitized song title

Details kept identical to the Python version: only youtube.com / youtu.be hosts, 15-minute timeout per job, 1-hour file retention, same yt-dlp recipe (browser cookies + remote EJS components + Deno JS runtime).

## Speed / quality modes

`POST /api/convert` accepts an optional `mode`: `fast` (default), `balanced`, or `best`.

- **fast** — Shine encoder in fast mode (no psychoacoustic model), 192 kb/s CBR, parallel chunks. Roughly 2x faster than LAME here; slightly rougher quality.
- **balanced** — Shine encoder at full quality (192 kb/s CBR). Comparable quality to LAME, faster. (Default is `fast`.)
- **best** — LAME VBR q3, parallel chunks. Highest quality, slowest.

Encoding pipeline: download audio to a temp file (streaming fallback if that fails), then encode in parallel chunks (one per core, minimum 60s audio) joined losslessly. If `bin/shineenc` is absent or fails, the server automatically uses LAME instead.

### Rebuilding bin/shineenc

`bin/shineenc` is built from [toots/shine](https://github.com/toots/shine) (fixed-point MP3 encoder) for this machine's CPU:

```sh
git clone --depth 1 https://github.com/toots/shine
cd shine
gcc -O3 -march=native -I src/lib -o shineenc src/bin/main.c src/bin/wave.c src/lib/*.c -lm
cp shineenc /path/to/ytmp3-site/bin/shineenc
```

## Notes

- The frontend binds the Convert button with `addEventListener` (no inline `onsubmit`), so an early click can never fire before the handler exists.
- Files land in `output/{job_id}/` and are deleted after 1 hour.

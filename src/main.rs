use axum::{
    extract::{ConnectInfo, Path, State},
    http::{header, HeaderMap, StatusCode},
    response::sse::{Event, KeepAlive, Sse},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use axum::body::Body;
use std::{
    collections::{HashMap, VecDeque},
    io::SeekFrom,
    net::SocketAddr,
    path::{Path as StdPath, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader},
    process::Command,
    sync::{Mutex, Semaphore},
    time::timeout,
};
use tokio_util::io::ReaderStream;

const YT_DLP: &str = "/config/.local/bin/yt-dlp";
#[allow(dead_code)]
const DENO: &str = "/config/.deno/bin/deno";
const FFMPEG: &str =
    "/config/.local/lib/python3.13/site-packages/imageio_ffmpeg/binaries/ffmpeg-linux-x86_64-v9.0.2";
const COOKIE_PROFILE: &str = "/config/.config/OpenBot/Partitions/openbot-browser";
const APP_DIR: &str =
    "/config/OpenBot/Agents/agent-cca97e2e-e2f5-4a14-8766-3546042d41c4/ytmp3-site";
const FRONTEND: &str = include_str!("../frontend.html");
const MAX_LOG: usize = 200;
const JOB_TIMEOUT: Duration = Duration::from_secs(900);

#[derive(Clone, Serialize, Deserialize)]
struct Job {
    id: String,
    url: String,
    state: String,
    log: Vec<String>,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    result_path: Option<String>,
    title: String,
    mode: String,
    error: Option<String>,
    duration: Option<u64>,
}

impl Job {
    fn new(id: String, url: String, mode: String) -> Self {
        Self {
            id,
            url,
            state: "queued".into(),
            log: Vec::new(),
            started_at: Some(now_ms()),
            finished_at: None,
            result_path: None,
            title: String::new(),
            mode,
            error: None,
            duration: None,
        }
    }
    fn log(&mut self, msg: &str) {
        self.log.push(format!("[{}] {}", time_str(), msg));
        if self.log.len() > MAX_LOG {
            let excess = self.log.len() - MAX_LOG;
            self.log.drain(..excess);
        }
    }
}

#[derive(Clone)]
struct AppState {
    jobs: Arc<Mutex<HashMap<String, Job>>>,
    limiter: Arc<Mutex<HashMap<String, VecDeque<Instant>>>>,
    sem: Arc<Semaphore>,
}

#[derive(Deserialize)]
struct ConvertReq {
    url: Option<String>,
    mode: Option<String>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn time_str() -> String {
    // HH:MM:SS from epoch seconds (UTC). Log timestamps only.
    let s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
        % 86400;
    format!("{:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
}

fn sanitize(name: &str) -> String {
    let mut out = String::new();
    let mut prev_space = false;
    for c in name.chars() {
        if c.is_alphanumeric() || c == '.' || c == '-' || c == '_' {
            out.push(c);
            prev_space = false;
        } else if c.is_whitespace() {
            if !prev_space && !out.is_empty() {
                out.push('_');
            }
            prev_space = true;
        }
        // everything else dropped
    }
    let trimmed = out.trim_matches(|c| c == '.' || c == '_' || c == '-');
    let sliced: String = trimmed.chars().take(120).collect();
    let sliced = sliced.trim_matches(|c| c == '.' || c == '_' || c == '-');
    if sliced.is_empty() {
        "audio".to_string()
    } else {
        sliced.to_string()
    }
}

fn validate_url(url: &str) -> Result<(), String> {
    // Minimal parse: scheme://host/...
    let rest = url
        .split_once("://")
        .map(|(_, r)| r)
        .ok_or_else(|| "Invalid URL".to_string())?;
    let host = rest
        .split('/').next().unwrap_or("")
        .split('?').next().unwrap_or("")
        .split(':').next().unwrap_or("");
    match host {
        "youtube.com" | "www.youtube.com" | "youtu.be" | "www.youtu.be" => Ok(()),
        _ => Err(format!("Invalid host: {}", host)),
    }
}

async fn rate_limit_ok(state: &AppState, ip: &str) -> bool {
    let now = Instant::now();
    let mut map = state.limiter.lock().await;
    let q = map.entry(ip.to_string()).or_default();
    while let Some(front) = q.front() {
        if now.duration_since(*front) >= Duration::from_secs(60) {
            q.pop_front();
        } else {
            break;
        }
    }
    if q.len() >= 5 {
        false
    } else {
        q.push_back(now);
        true
    }
}

async fn update_job(state: &AppState, id: &str, f: impl FnOnce(&mut Job)) {
    let mut jobs = state.jobs.lock().await;
    if let Some(j) = jobs.get_mut(id) {
        f(j);
    }
}

/// Finished jobs are written to disk so their result link survives a server restart.
async fn persist_job(state: &AppState, id: &str) {
    let job = {
        let jobs = state.jobs.lock().await;
        jobs.get(id).cloned()
    };
    if let Some(j) = job {
        if j.state == "done" || j.state == "error" {
            let dir = StdPath::new(APP_DIR).join("output").join(id);
            let _ = fs::create_dir_all(&dir).await;
            if let Ok(text) = serde_json::to_string(&j) {
                let _ = fs::write(dir.join("job.json"), text).await;
            }
        }
    }
}

async fn load_jobs() -> HashMap<String, Job> {
    let mut map = HashMap::new();
    let root = StdPath::new(APP_DIR).join("output");
    if let Ok(mut rd) = fs::read_dir(&root).await {
        while let Ok(Some(e)) = rd.next_entry().await {
            if e.path().is_dir() {
                if let Ok(text) = fs::read_to_string(e.path().join("job.json")).await {
                    if let Ok(j) = serde_json::from_str::<Job>(&text) {
                        map.insert(j.id.clone(), j);
                    }
                }
            }
        }
    }
    map
}

fn subprocess_path_env(cmd: &mut Command) {
    let old = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("/config/.local/bin:/config/.deno/bin:{}", old));
}


async fn probe_duration(path: &StdPath) -> Option<f64> {
    let out = Command::new(FFMPEG).arg("-i").arg(path)
        .stdout(Stdio::piped()).stderr(Stdio::piped()).output().await.ok()?;
    let text = String::from_utf8_lossy(&out.stderr);
    for part in text.split("Duration:").skip(1) {
        let t = part.trim_start();
        let hms = t.split(',').next()?;
        let mut it = hms.split(':');
        let h: f64 = it.next()?.parse().ok()?;
        let m: f64 = it.next()?.parse().ok()?;
        let sec: f64 = it.next()?.parse().ok()?;
        return Some(h * 3600.0 + m * 60.0 + sec);
    }
    None
}

async fn ffmpeg_encode(input: &StdPath, output: &StdPath, extra: &[&str]) -> Result<(), String> {
    let mut ff = Command::new(FFMPEG);
    ff.arg("-y");
    for a in extra { ff.arg(a); }
    ff.arg("-i").arg(input)
      .arg("-codec:a").arg("libmp3lame").arg("-qscale:a").arg("3")
      .arg("-map_metadata").arg("-1").arg("-vn").arg(output)
      .stdout(Stdio::piped()).stderr(Stdio::piped());
    let out = timeout(JOB_TIMEOUT, ff.output()).await
        .map_err(|_| "Timeout (15 min)".to_string())?
        .map_err(|e| format!("ffmpeg failed: {}", e))?;
    if out.status.success() { Ok(()) } else {
        Err(format!("ffmpeg failed: {}", String::from_utf8_lossy(&out.stderr)))
    }
}


async fn concat_mp3_parts(parts: &[PathBuf], tmpdir: &StdPath, output: &StdPath) -> Result<(), String> {
    let list_path = tmpdir.join("concat.txt");
    let mut content = String::new();
    for p in parts {
        content.push_str(&format!("file '{}'\n", p.display().to_string().replace('\'', "'\\''")));
    }
    fs::write(&list_path, content).await.map_err(|e| e.to_string())?;
    let mut cat = Command::new(FFMPEG);
    cat.arg("-y").arg("-f").arg("concat").arg("-safe").arg("0")
       .arg("-i").arg(&list_path)
       .arg("-codec:a").arg("copy").arg("-map_metadata").arg("-1")
       .arg(output).stdout(Stdio::piped()).stderr(Stdio::piped());
    let o = timeout(JOB_TIMEOUT, cat.output()).await
        .map_err(|_| "Timeout (15 min)".to_string())?
        .map_err(|e| format!("concat failed: {}", e))?;
    if o.status.success() { Ok(()) } else { Err("concat failed".to_string()) }
}

async fn shine_segment(shine: PathBuf, input: String, chunk_path: PathBuf, start: f64, len: f64, quality: &'static str) -> Result<PathBuf, String> {
    let mut ff = Command::new(FFMPEG);
    ff.arg("-y").arg("-v").arg("error")
      .arg("-ss").arg(format!("{:.3}", start)).arg("-t").arg(format!("{:.3}", len))
      .arg("-i").arg(&input)
      .arg("-vn").arg("-f").arg("wav").arg("-acodec").arg("pcm_s16le").arg("-")
      .stdout(Stdio::piped()).stderr(Stdio::null());
    let mut ffc = ff.spawn().map_err(|e| format!("ffmpeg spawn: {}", e))?;
    let mut ffout = ffc.stdout.take().ok_or_else(|| "ffmpeg stdout missing".to_string())?;

    let mut sh = Command::new(&shine);
    sh.arg("-q").arg("-Q").arg(quality).arg("-b").arg("192").arg("-").arg(&chunk_path)
      .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null());
    let mut shc = sh.spawn().map_err(|e| format!("shine spawn: {}", e))?;
    let mut shstdin = shc.stdin.take().ok_or_else(|| "shine stdin missing".to_string())?;
    tokio::spawn(async move {
        let _ = tokio::io::copy(&mut ffout, &mut shstdin).await;
    });

    let fs_res = timeout(JOB_TIMEOUT, ffc.wait()).await;
    let ss_res = timeout(JOB_TIMEOUT, shc.wait()).await;
    let f_ok = matches!(fs_res, Ok(Ok(st)) if st.success());
    let s_ok = matches!(ss_res, Ok(Ok(st)) if st.success());
    if f_ok && s_ok {
        if let Ok(m) = fs::metadata(&chunk_path).await {
            if m.len() > 0 { return Ok(chunk_path); }
        }
    }
    eprintln!("shine_segment failed: ffmpeg_ok={} shine_ok={} start={} len={} chunk={}", f_ok, s_ok, start, len, chunk_path.display());
    let _ = fs::remove_file(&chunk_path).await;
    Err("shine segment failed".to_string())
}

/// Parallel-chunk encode using the Shine encoder (fixed-point, ~3x faster than LAME at comparable quality).
async fn shine_chunk_encode(input: &StdPath, output: &StdPath, tmpdir: &StdPath, dur: f64, chunks: usize, quality: &'static str) -> Result<(), String> {
    let shine = PathBuf::from(format!("{}/bin/shineenc", APP_DIR));
    let seg = (dur / chunks as f64).ceil().max(1.0);
    let chunk_dir = tmpdir.join("shine_chunks");
    fs::create_dir_all(&chunk_dir).await.map_err(|e| e.to_string())?;
    let in_s = input.to_string_lossy().to_string();
    let mut set = tokio::task::JoinSet::new();
    for i in 0..chunks {
        let start = seg * i as f64;
        let len = seg.min(dur - start).max(0.0);
        if len <= 0.0 { break; }
        let chunk_path = chunk_dir.join(format!("chunk_{:03}.mp3", i));
        set.spawn(shine_segment(shine.clone(), in_s.clone(), chunk_path, start, len, quality));
    }
    let mut parts: Vec<PathBuf> = Vec::new();
    while let Some(res) = set.join_next().await {
        match res {
            Ok(Ok(p)) => parts.push(p),
            _ => return Err("shine chunk failed".to_string()),
        }
    }
    if parts.len() <= 1 { return Err("shine produced too few chunks".to_string()); }
    parts.sort();
    concat_mp3_parts(&parts, tmpdir, output).await
}

async fn encode_mp3(input: &StdPath, output: &StdPath, tmpdir: &StdPath, mode: &str) -> Result<(), String> {
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    if cores >= 2 {
        if let Some(dur) = probe_duration(input).await {
            if dur >= 60.0 {
                let chunks = cores.min(4);
                // Fast lanes: Shine chunked encode (falls through to LAME chunked on any failure).
                // mode: "fast" = Shine Q0 (no psychoacoustic model), "balanced" = Shine Q1, "best" = LAME only.
                if mode != "best" && StdPath::new(APP_DIR).join("bin/shineenc").exists() {
                    let quality = if mode == "fast" { "0" } else { "1" };
                    match shine_chunk_encode(input, output, tmpdir, dur, chunks, quality).await {
                        Ok(()) => return Ok(()),
                        Err(e) => eprintln!("shine chunk encode failed, falling back to lame: {}", e),
                    }
                }
                let seg = (dur / chunks as f64).ceil().max(1.0);
                let chunk_dir = tmpdir.join("chunks");
                let _ = fs::create_dir_all(&chunk_dir).await;
                let in_s = input.to_string_lossy().to_string();
                let mut set = tokio::task::JoinSet::new();
                for i in 0..chunks {
                    let start = seg * i as f64;
                    let len = seg.min(dur - start).max(0.0);
                    if len <= 0.0 { break; }
                    let chunk_path = chunk_dir.join(format!("chunk_{:03}.mp3", i));
                    let (in2, out2) = (in_s.clone(), chunk_path.clone());
                    set.spawn(async move {
                        let mut ff = Command::new(FFMPEG);
                        ff.arg("-y").arg("-ss").arg(format!("{:.3}", start))
                          .arg("-t").arg(format!("{:.3}", len))
                          .arg("-i").arg(&in2)
                          .arg("-vn").arg("-f").arg("mp3")
                          .arg("-codec:a").arg("libmp3lame").arg("-qscale:a").arg("3")
                          .arg("-write_xing").arg("0")
                          .arg("-map_metadata").arg("-1").arg(&out2)
                          .stdout(Stdio::piped()).stderr(Stdio::piped());
                        let r = timeout(JOB_TIMEOUT, ff.output()).await;
                        match r {
                            Ok(Ok(o)) if o.status.success() => Ok(out2),
                            _ => Err("chunk encode failed".to_string()),
                        }
                    });
                }
                let mut ok = true;
                let mut parts: Vec<PathBuf> = Vec::new();
                while let Some(res) = set.join_next().await {
                    match res { Ok(Ok(p)) => parts.push(p), _ => { ok = false; break; } }
                }
                if ok && parts.len() > 1 {
                    parts.sort();
                    if concat_mp3_parts(&parts, tmpdir, output).await.is_ok() { return Ok(()); }
                }
                // fall through to single encode on any parallel failure
            }
        }
    }
    // Short audio in fast mode: single Shine Q0 pass (decode pipe -> shine).
    if mode == "fast" {
        let shine = PathBuf::from(format!("{}/bin/shineenc", APP_DIR));
        if shine.exists() {
            let inp = input.to_string_lossy().to_string();
            if shine_segment(shine, inp, output.to_path_buf(), 0.0, 360000.0, "0").await.is_ok() {
                return Ok(());
            }
        }
    }
    ffmpeg_encode(input, output, &[]).await
}


/// Stream audio straight from YouTube into the encoder: yt-dlp stdout -> ffmpeg stdin -> MP3.
/// No intermediate media file is downloaded. Title comes from the .info.json yt-dlp writes.
/// Returns Ok(title) on success; Err("Session expired...") is fatal (no fallback), other errors fall back.
async fn stream_convert(
    state: &AppState,
    job_id: &str,
    url: &str,
    tmpdir: &StdPath,
    mp3_path: &StdPath,
) -> Result<String, String> {
    update_job(state, job_id, |j| j.log("Streaming directly from YouTube (no intermediate download)...")).await;

    let mut cmd = Command::new(YT_DLP);
    cmd.arg("--no-playlist")
        .arg("-f").arg("bestaudio/best")
        .arg("--no-progress")
        .arg("--concurrent-fragments").arg("8")
        .arg("--http-chunk-size").arg("10485760")
        .arg("--cookies-from-browser").arg(format!("chrome:{}", COOKIE_PROFILE))
        .arg("--remote-components").arg("ejs:github")
        .arg("--ffmpeg-location").arg(FFMPEG)
        .arg("--js-runtimes").arg("deno")
        .arg("--write-info-json")
        .arg("-o").arg("-")
        .arg(url)
        .current_dir(tmpdir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    subprocess_path_env(&mut cmd);
    let mut yt = cmd.spawn().map_err(|e| format!("Failed to run yt-dlp: {}", e))?;
    let yt_stdout = yt.stdout.take().ok_or_else(|| "yt-dlp stdout missing".to_string())?;
    let yt_stderr = yt.stderr.take().ok_or_else(|| "yt-dlp stderr missing".to_string())?;

    let mut ff = Command::new(FFMPEG);
    ff.arg("-y").arg("-v").arg("error")
        .arg("-i").arg("pipe:0")
        .arg("-vn")
        .arg("-codec:a").arg("libmp3lame").arg("-qscale:a").arg("3")
        .arg("-map_metadata").arg("-1")
        .arg(mp3_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut ff_child = ff.spawn().map_err(|e| format!("Failed to run ffmpeg: {}", e))?;
    // Pump yt-dlp's stdout into ffmpeg's stdin (the stream pipeline).
    {
        let mut ff_stdin = ff_child.stdin.take().ok_or_else(|| "ffmpeg stdin missing".to_string())?;
        let mut yt_out = yt_stdout;
        tokio::spawn(async move {
            let _ = tokio::io::copy(&mut yt_out, &mut ff_stdin).await;
        });
    }
    let ff_stderr = ff_child.stderr.take().ok_or_else(|| "ffmpeg stderr missing".to_string())?;

    // Log yt-dlp stderr live; also collect it for the login check.
    let st1 = state.clone(); let id1 = job_id.to_string();
    let yt_err_task = tokio::spawn(async move {
        let mut buf = String::new();
        let mut lines = BufReader::new(yt_stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            buf.push_str(&line); buf.push('\n');
            update_job(&st1, &id1, |j| j.log(&format!("STDERR: {}", line))).await;
        }
        buf
    });
    // Log ffmpeg errors live.
    let st2 = state.clone(); let id2 = job_id.to_string();
    let ff_err_task = tokio::spawn(async move {
        let mut lines = BufReader::new(ff_stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            update_job(&st2, &id2, |j| j.log(&format!("STDERR: {}", line))).await;
        }
    });
    // Watch for the info json and publish the title as early as it appears.
    let st3 = state.clone(); let id3 = job_id.to_string();
    let info_path = tmpdir.join("-.info.json");
    let title_task = tokio::spawn(async move {
        for _ in 0..240 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if let Ok(text) = fs::read_to_string(&info_path).await {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                    if let Some(t) = v.get("title").and_then(|x| x.as_str()) {
                        if !t.is_empty() {
                            let t = t.to_string();
                            update_job(&st3, &id3, |j| { j.title = t; }).await;
                            return;
                        }
                    }
                }
            }
        }
    });

    let yt_status = match timeout(JOB_TIMEOUT, yt.wait()).await {
        Err(_) => { let _ = yt.kill().await; return Err("Timeout (15 min)".to_string()); }
        Ok(Err(e)) => return Err(format!("Failed to run yt-dlp: {}", e)),
        Ok(Ok(st)) => st,
    };
    let ff_status = match timeout(JOB_TIMEOUT, ff_child.wait()).await {
        Err(_) => { let _ = ff_child.kill().await; return Err("Timeout (15 min)".to_string()); }
        Ok(Err(e)) => return Err(format!("ffmpeg failed: {}", e)),
        Ok(Ok(st)) => st,
    };
    let _ = title_task.await;
    let yt_err = yt_err_task.await.unwrap_or_default();
    let _ = ff_err_task.await;
    if yt_err.contains("Sign in to confirm") || yt_err.contains("LOGIN_REQUIRED") {
        return Err("Session expired: YouTube requires sign-in. Ask the OpenBot agent to refresh the browser cookies.".into());
    }
    if !yt_status.success() || !ff_status.success() {
        return Err(format!("stream failed (yt-dlp {}, ffmpeg {})", yt_status, ff_status));
    }
    match fs::metadata(mp3_path).await {
        Ok(m) if m.len() > 0 => {}
        _ => return Err("stream produced no MP3".into()),
    }
    let text = fs::read_to_string(tmpdir.join("-.info.json")).await.map_err(|e| e.to_string())?;
    let v: serde_json::Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
    let title = v.get("title").and_then(|x| x.as_str()).unwrap_or("").trim().to_string();
    if title.is_empty() { return Err("no title from stream".into()); }
    Ok(title)
}


/// Download the audio to a temp file, then encode (parallel chunks for longer audio).
async fn download_convert(state: &AppState, job_id: String, url: &str, tmpdir: &StdPath, mode: &str) -> Result<(), String> {
        // yt-dlp (recipe unchanged from the Python version, plus chunked-download tuning)
        let mut cmd = Command::new(YT_DLP);
        cmd.arg("--no-playlist")
            .arg("-f").arg("bestaudio/best")
            .arg("--no-progress")
            .arg("--concurrent-fragments").arg("8")
            .arg("--http-chunk-size").arg("10485760")
            .arg("--cookies-from-browser").arg(format!("chrome:{}", COOKIE_PROFILE))
            .arg("--remote-components").arg("ejs:github")
            .arg("--ffmpeg-location").arg(FFMPEG)
            .arg("--js-runtimes").arg("deno")
            .arg("-o").arg("%(title)s.%(ext)s")
            .arg(url)
            .current_dir(&tmpdir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        subprocess_path_env(&mut cmd);

        // Stream yt-dlp output line-by-line so the UI updates live during
        // extraction/download instead of appearing stuck until it finishes.
        let mut child = cmd.spawn().map_err(|e| format!("Failed to run yt-dlp: {}", e))?;
        let so = child.stdout.take().expect("stdout piped");
        let se = child.stderr.take().expect("stderr piped");
        let reader_state = state.clone();
        let reader_id = job_id.clone();
        let stdout_task = tokio::spawn(async move {
            let mut buf = String::new();
            let mut lines = BufReader::new(so).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                buf.push_str(&line);
                buf.push('\n');
                if let Some(dest) = line.split("[download] Destination: ").nth(1) {
                    let stem = match dest.rfind('.') {
                        Some(p) => &dest[..p],
                        None => dest,
                    };
                    let stem = stem.trim().to_string();
                    if !stem.is_empty() {
                        let st = reader_state.clone();
                        let id = reader_id.clone();
                        update_job(&st, &id, |j| { j.title = stem.clone(); }).await;
                    }
                }
                update_job(&reader_state, &reader_id, |j| j.log(&line)).await;
            }
            buf
        });
        let err_state = state.clone();
        let err_id = job_id.clone();
        let stderr_task = tokio::spawn(async move {
            let mut buf = String::new();
            let mut lines = BufReader::new(se).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                buf.push_str(&line);
                buf.push('\n');
                update_job(&err_state, &err_id, |j| j.log(&format!("STDERR: {}", line))).await;
            }
            buf
        });
        let wait_res = timeout(JOB_TIMEOUT, child.wait()).await;
        let status = match wait_res {
            Err(_) => {
                let _ = child.kill().await;
                return Err("Timeout (15 min)".to_string());
            }
            Ok(Err(e)) => return Err(format!("Failed to run yt-dlp: {}", e)),
            Ok(Ok(st)) => st,
        };
        let stdout = stdout_task.await.unwrap_or_default();
        let stderr = stderr_task.await.unwrap_or_default();
        let combined = format!("{}{}", stdout, stderr);
        if combined.contains("Sign in to confirm") || combined.contains("LOGIN_REQUIRED") {
            return Err("Session expired: YouTube requires sign-in. Ask the OpenBot agent to refresh the browser cookies.".into());
        }
        if !status.success() && stdout.is_empty() && stderr.is_empty() {
            return Err("yt-dlp failed".into());
        }

        // Find downloaded audio file (title.ext, not .part / .mp3)
        let mut entries = fs::read_dir(&tmpdir).await.map_err(|e| e.to_string())?;
        let mut audio: Option<PathBuf> = None;
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            if !name.ends_with(".part") && !name.ends_with(".mp3") && !name.ends_with(".txt") && !name.ends_with(".json") {
                audio = Some(entry.path());
                break;
            }
        }
        let webm = audio.ok_or_else(|| "No audio file produced by yt-dlp".to_string())?;
        let title = webm
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "audio".into());

        // Convert to MP3, named after the song title
        let out_dir = StdPath::new(APP_DIR).join("output").join(&job_id);
        fs::create_dir_all(&out_dir).await.map_err(|e| e.to_string())?;
        let mp3_path = out_dir.join(format!("{}.mp3", sanitize(&title)));

        update_job(&state, &job_id, |j| j.log("Download finished. Converting audio to MP3...")).await;
        encode_mp3(&webm, &mp3_path, &tmpdir, mode).await?;
        update_job(&state, &job_id, |j| j.log("MP3 encoding finished.")).await;

        update_job(&state, &job_id, |j| {
            j.title = title.clone();
            j.result_path = Some(mp3_path.to_string_lossy().to_string());
        })
        .await;
        update_job(&state, &job_id, |j| {
            j.log(&format!("DONE -> {}", mp3_path.display()))
        })
        .await;
        Ok(())
}

async fn run_job(state: AppState, job_id: String, url: String, mode: String) {
    let _permit = match state.sem.clone().acquire_owned().await {
        Ok(p) => p,
        Err(_) => return,
    };
    update_job(&state, &job_id, |j| {
        j.state = "running".into();
        j.log(&format!("START {}", j.url.clone()));
    })
    .await;

    let tmpdir = std::env::temp_dir().join(format!("ytmp3_{}_{}", job_id, now_ms()));
    let result: Result<(), String> = async {
        if fs::create_dir_all(&tmpdir).await.is_err() {
            return Err("Cannot create temp dir".into());
        }

        // Primary path: download, then parallel-chunk encode (fastest total time on this CPU).
        // Streaming is the fallback if the download path fails (except login expiry, which is fatal).
        match download_convert(&state, job_id.clone(), &url, &tmpdir, &mode).await {
            Ok(()) => Ok(()),
            Err(e) if e.starts_with("Session expired") => Err(e),
            Err(e) => {
                update_job(&state, &job_id, |j| j.log(&format!("Download path failed ({}); falling back to direct streaming...", e))).await;
                let _ = fs::remove_file(tmpdir.join("-.info.json")).await;
                let out_dir0 = StdPath::new(APP_DIR).join("output").join(&job_id);
                let _ = fs::create_dir_all(&out_dir0).await;
                let stream_mp3 = out_dir0.join(".streaming.mp3");
                match stream_convert(&state, &job_id, &url, &tmpdir, &stream_mp3).await {
                    Ok(title) => {
                        let final_path = out_dir0.join(format!("{}.mp3", sanitize(&title)));
                        match fs::rename(&stream_mp3, &final_path).await {
                            Ok(()) => {
                                update_job(&state, &job_id, |j| {
                                    j.title = title.clone();
                                    j.result_path = Some(final_path.to_string_lossy().to_string());
                                    j.log(&format!("DONE -> {}", final_path.display()));
                                }).await;
                                Ok(())
                            }
                            Err(re) => Err(re.to_string()),
                        }
                    }
                    Err(e2) => Err(e2),
                }
            }
        }
    }
    .await;

    match result {
        Ok(()) => {
            // Publish the real length so the UI can show it even when a browser
            // cannot read the metadata of a very large MP3 through a proxy.
            let dur = {
                let jobs = state.jobs.lock().await;
                jobs.get(&job_id)
                    .and_then(|j| j.result_path.as_ref())
                    .map(|p| StdPath::new(p).to_path_buf())
            };
            let secs = match dur {
                Some(p) => probe_duration(&p).await.map(|d| d.round() as u64),
                None => None,
            };
            update_job(&state, &job_id, |j| {
                j.state = "done".into();
                j.finished_at = Some(now_ms());
                j.duration = secs;
            })
            .await;
            persist_job(&state, &job_id).await;
        }
        Err(e) => {
            let timed_out = e == "Timeout (15 min)";
            update_job(&state, &job_id, |j| {
                j.state = "error".into();
                j.error = Some(e.clone());
                j.finished_at = Some(now_ms());
                if timed_out {
                    j.log("TIMEOUT");
                } else {
                    j.log(&format!("ERROR: {}", e));
                }
            })
            .await;
            persist_job(&state, &job_id).await;
        }
    }
    let _ = fs::remove_dir_all(&tmpdir).await;
}

async fn cleanup_loop() {
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        let root = StdPath::new(APP_DIR).join("output");
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            if let Ok(mut rd) = fs::read_dir(&dir).await {
                while let Ok(Some(entry)) = rd.next_entry().await {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if let Ok(meta) = entry.metadata().await {
                        if let Ok(modified) = meta.modified() {
                            if let Ok(age) = SystemTime::now().duration_since(modified) {
                                if age > Duration::from_secs(3600) {
                                    let _ = fs::remove_file(&path).await;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

async fn index() -> Response {
    ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], FRONTEND).into_response()
}

async fn api_convert(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<ConvertReq>,
) -> Response {
    let url = req.url.unwrap_or_default().trim().to_string();
    if url.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": "Missing URL"})))
            .into_response();
    }
    if let Err(e) = validate_url(&url) {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": e}))).into_response();
    }
    if !rate_limit_ok(&state, &addr.ip().to_string()).await {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(serde_json::json!({"error": "Rate limit exceeded (5/min)"})),
        )
            .into_response();
    }
    let mode = match req.mode.as_deref() {
        Some("fast") => "fast".to_string(),
        Some("best") => "best".to_string(),
        _ => "fast".to_string(),
    };
    let job_id = format!("conv-{}", now_ms());
    let job = Job::new(job_id.clone(), url.clone(), mode.clone());
    state.jobs.lock().await.insert(job_id.clone(), job);
    let st = state.clone();
    let spawn_id = job_id.clone();
    tokio::spawn(async move { run_job(st, spawn_id, url, mode).await });
    (StatusCode::OK, Json(serde_json::json!({"job_id": job_id, "state": "running"}))).into_response()
}

async fn api_status(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
) -> Response {
    let jobs = state.jobs.lock().await;
    match jobs.get(&job_id) {
        Some(job) => Json(serde_json::to_value(job).unwrap_or(serde_json::Value::Null)).into_response(),
        None => (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "Job not found"})))
            .into_response(),
    }
}


async fn api_events(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, std::convert::Infallible>>(16);
    let st = state.clone();
    let id = job_id.clone();
    tokio::spawn(async move {
        let mut last = String::new();
        let mut ticker = tokio::time::interval(std::time::Duration::from_millis(400));
        loop {
            ticker.tick().await;
            let snapshot = {
                let jobs = st.jobs.lock().await;
                jobs.get(&id).cloned()
            };
            let (payload, terminal) = match snapshot {
                Some(job) => {
                    let done = job.state == "done" || job.state == "error";
                    (serde_json::to_value(&job).unwrap_or(serde_json::Value::Null), done)
                }
                None => (serde_json::json!({"error": "Job not found"}), true),
            };
            let text = payload.to_string();
            if text != last {
                last = text;
                if tx.send(Ok(Event::default().data(payload.to_string()))).await.is_err() {
                    break;
                }
            }
            if terminal {
                break;
            }
        }
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(15)).text("ping"))
        .into_response()
}


/// Build a Content-Disposition that never panics on non-ASCII titles:
/// ASCII-safe filename= fallback plus RFC 5987 filename*=UTF-8'' for the real name.
fn content_disposition(unicode_name: &str) -> String {
    let mut ascii = String::new();
    let mut prev_us = false;
    for c in unicode_name.chars() {
        if c.is_ascii_alphanumeric() || c == '.' || c == '-' {
            ascii.push(c);
            prev_us = false;
        } else if c == '_' || c.is_whitespace() {
            if !prev_us { ascii.push('_'); }
            prev_us = true;
        }
        // anything else (quotes, non-ASCII, punctuation) is dropped from the fallback
    }
    let ascii = ascii.trim_matches(|c| c == '.' || c == '_' || c == '-');
    let ascii = if ascii.is_empty() || ascii == "mp3" { "audio.mp3".to_string() } else { ascii.to_string() };
    let mut pct = String::new();
    for b in unicode_name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_') {
            pct.push(b as char);
        } else {
            pct.push_str(&format!("%{:02X}", b));
        }
    }
    format!("inline; filename=\"{}\"; filename*=UTF-8''{}", ascii, pct)
}

/// Resolve the final MP3 for a completed job.
async fn ready_file(state: &AppState, job_id: &str) -> Result<(PathBuf, String), Response> {
    let job = {
        let jobs = state.jobs.lock().await;
        jobs.get(job_id).cloned()
    };
    let job = match job {
        Some(j) => j,
        None => return Err((StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "Job not found"}))).into_response()),
    };
    if job.state != "done" {
        return Err((StatusCode::BAD_REQUEST, Json(serde_json::json!({"error": format!("Job still {}", job.state)}))).into_response());
    }
    let path = match &job.result_path {
        Some(p) => PathBuf::from(p),
        None => return Err((StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "MP3 not found"}))).into_response()),
    };
    let name = if job.title.is_empty() {
        path.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_else(|| "audio.mp3".into())
    } else {
        format!("{}.mp3", sanitize(&job.title))
    };
    Ok((path, name))
}

/// Fast path: decode with ffmpeg, encode with Shine (fixed-point, several times
/// faster than LAME), then remux with ffmpeg so the file gets a clean Info frame.
async fn shine_derivative(result: &StdPath, out: &StdPath, seconds: Option<u64>) -> Result<(), String> {
    let shine = PathBuf::from(format!("{}/bin/shineenc", APP_DIR));
    if !shine.exists() { return Err("shine missing".into()); }
    let tmp = out.with_extension("building");
    let _ = fs::remove_file(&tmp).await;

    let mut ff = Command::new(FFMPEG);
    ff.arg("-y").arg("-v").arg("error");
    if let Some(s) = seconds { ff.arg("-t").arg(s.to_string()); }
    ff.arg("-i").arg(result).arg("-vn").arg("-ac").arg("1")
      .arg("-f").arg("wav").arg("-acodec").arg("pcm_s16le").arg("-")
      .stdout(Stdio::piped()).stderr(Stdio::null());
    let mut ffc = ff.spawn().map_err(|e| e.to_string())?;
    let mut ffout = ffc.stdout.take().ok_or_else(|| "ffmpeg stdout missing".to_string())?;

    let mut sh = Command::new(&shine);
    sh.arg("-q").arg("-m").arg("-Q").arg("0").arg("-b").arg("64")
      .arg("-").arg(&tmp)
      .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null());
    let mut shc = sh.spawn().map_err(|e| e.to_string())?;
    let mut shstdin = shc.stdin.take().ok_or_else(|| "shine stdin missing".to_string())?;
    tokio::spawn(async move { let _ = tokio::io::copy(&mut ffout, &mut shstdin).await; });

    let fs_res = timeout(JOB_TIMEOUT, ffc.wait()).await;
    let ss_res = timeout(JOB_TIMEOUT, shc.wait()).await;
    let f_ok = matches!(fs_res, Ok(Ok(st)) if st.success());
    let s_ok = matches!(ss_res, Ok(Ok(st)) if st.success());
    let len = fs::metadata(&tmp).await.map(|m| m.len()).unwrap_or(0);
    if !f_ok || !s_ok || len == 0 {
        let _ = fs::remove_file(&tmp).await;
        return Err("shine derivative failed".into());
    }
    // Remux (stream copy) to write a proper Xing/Info header for browsers.
    let mut mux = Command::new(FFMPEG);
    mux.arg("-y").arg("-v").arg("error").arg("-i").arg(&tmp)
       .arg("-codec:a").arg("copy").arg("-map_metadata").arg("-1")
       .arg("-f").arg("mp3").arg(out)
       .stdout(Stdio::null()).stderr(Stdio::piped());
    let o = timeout(JOB_TIMEOUT, mux.output()).await.map_err(|_| "Timeout (15 min)".to_string())?
        .map_err(|e| e.to_string())?;
    let _ = fs::remove_file(&tmp).await;
    if o.status.success() { Ok(()) } else { Err(String::from_utf8_lossy(&o.stderr).to_string()) }
}

/// Create a small preview clip or a lighter full copy from the finished MP3.
/// Both are small, freshly encoded files with clean duration metadata, so
/// browsers that choke on a 60 MB concatenated file still show a length and play.
async fn make_derivative(result: &StdPath, out: &StdPath, seconds: Option<u64>) -> Result<(), String> {
    if let Ok(m) = fs::metadata(out).await {
        if m.len() > 0 { return Ok(()); }
    }
    if shine_derivative(result, out, seconds).await.is_ok() { return Ok(()); }
    let tmp = out.with_extension("building");
    let _ = fs::remove_file(&tmp).await;
    let mut ff = Command::new(FFMPEG);
    ff.arg("-y").arg("-v").arg("error").arg("-i").arg(result);
    if let Some(s) = seconds { ff.arg("-t").arg(s.to_string()); }
    ff.arg("-vn").arg("-ac").arg("1").arg("-codec:a").arg("libmp3lame")
      .arg("-b:a").arg("64k").arg("-map_metadata").arg("-1")
      .arg("-f").arg("mp3")
      .arg(&tmp).stdout(Stdio::null()).stderr(Stdio::piped());
    let o = timeout(JOB_TIMEOUT, ff.output()).await
        .map_err(|_| "Timeout (15 min)".to_string())?
        .map_err(|e| e.to_string())?;
    if !o.status.success() {
        return Err(String::from_utf8_lossy(&o.stderr).to_string());
    }
    fs::rename(&tmp, out).await.map_err(|e| e.to_string())
}

/// Stream a file with byte-range support and panic-free headers.
async fn serve_file(path: &StdPath, name: &str, attachment: bool, headers: &HeaderMap) -> Response {
    let mut file = match fs::File::open(path).await {
        Ok(f) => f,
        Err(_) => return (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "MP3 not found"}))).into_response(),
    };
    let total = file.metadata().await.map(|m| m.len()).unwrap_or(0);
    let mut status = StatusCode::OK;
    let mut start: u64 = 0;
    let mut end: u64 = total.saturating_sub(1);
    if let Some(range) = headers.get("range").and_then(|v| v.to_str().ok()) {
        if let Some(spec) = range.strip_prefix("bytes=") {
            let spec = spec.trim();
            let parsed: Option<(u64, u64)> = (|| -> Option<(u64, u64)> {
                if let Some(suf) = spec.strip_prefix('-') {
                    let n: u64 = suf.parse().ok()?;
                    if n == 0 || total == 0 { return None; }
                    Some((total.saturating_sub(n), end))
                } else if let Some((x, y)) = spec.split_once('-') {
                    let lo: u64 = x.trim().parse().ok()?;
                    let hi: u64 = if y.trim().is_empty() { end } else { y.trim().parse().ok()? };
                    Some((lo, hi.min(end)))
                } else { None }
            })();
            match parsed {
                Some((a, b)) if a <= b && a < total => { start = a; end = b; status = StatusCode::PARTIAL_CONTENT; }
                _ => {
                    let mut h = HeaderMap::new();
                    h.insert(header::CONTENT_RANGE, format!("bytes */{}", total).parse().unwrap());
                    return (StatusCode::RANGE_NOT_SATISFIABLE, h).into_response();
                }
            }
        }
    }
    if file.seek(SeekFrom::Start(start)).await.is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": "Seek failed"}))).into_response();
    }
    let len = if total == 0 { 0 } else { end + 1 - start };
    let stream = ReaderStream::new(file.take(len));
    let mut h = HeaderMap::new();
    h.insert(header::CONTENT_TYPE, "audio/mpeg".parse().unwrap());
    let raw = content_disposition(name);
    let disp = if attachment {
        raw.replacen("inline;", "attachment;", 1)
    } else { raw };
    h.insert(header::CONTENT_DISPOSITION, disp.parse().unwrap_or_else(|_| "inline; filename=\"audio.mp3\"".parse().unwrap()));
    h.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    h.insert(header::CONTENT_LENGTH, len.to_string().parse().unwrap());
    if status == StatusCode::PARTIAL_CONTENT {
        h.insert(header::CONTENT_RANGE, format!("bytes {}-{}/{}", start, end, total).parse().unwrap());
    }
    (status, h, Body::from_stream(stream)).into_response()
}

async fn api_download(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let (path, name) = match ready_file(&state, &job_id).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    serve_file(&path, &name, true, &headers).await
}

/// A tiny 30-second clip with clean metadata: instant preview even for very long songs.
async fn api_preview(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let (path, name) = match ready_file(&state, &job_id).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let out_dir = path.parent().unwrap_or(StdPath::new(APP_DIR));
    let preview = out_dir.join(".preview.mp3");
    if let Err(e) = make_derivative(&path, &preview, Some(30)).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e}))).into_response();
    }
    serve_file(&preview, &format!("preview - {}", name), false, &headers).await
}

/// A mono 64 kbps full copy - roughly 1/3 the size, for slow links and proxies.
async fn api_lite(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let (path, name) = match ready_file(&state, &job_id).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let out_dir = path.parent().unwrap_or(StdPath::new(APP_DIR));
    let lite = out_dir.join(".lite.mp3");
    if let Err(e) = make_derivative(&path, &lite, None).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error": e}))).into_response();
    }
    serve_file(&lite, &format!("{} (lite)", name), true, &headers).await
}

#[tokio::main]
async fn main() {
    let _ = fs::create_dir_all(StdPath::new(APP_DIR).join("output")).await;
    tokio::spawn(cleanup_loop());

    let state = AppState {
        jobs: Arc::new(Mutex::new(load_jobs().await)),
        limiter: Arc::new(Mutex::new(HashMap::new())),
        sem: Arc::new(Semaphore::new(1)),
    };
    let app = Router::new()
        .route("/", get(index))
        .route("/api/convert", post(api_convert))
        .route("/api/status/{id}", get(api_status))
        .route("/api/events/{id}", get(api_events))
        .route("/api/download/{id}", get(api_download))
        .route("/api/preview/{id}", get(api_preview))
        .route("/api/lite/{id}", get(api_lite))
        .with_state(state);

    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(9995);
    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse().unwrap();
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    println!("ytmp3 (rust) listening on {}", addr);
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .await
        .unwrap();
}

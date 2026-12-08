use axum::{
    extract::{ConnectInfo, Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    path::{Path as StdPath, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    fs,
    process::Command,
    sync::{Mutex, Semaphore},
    time::timeout,
};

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

#[derive(Clone, Serialize)]
struct Job {
    id: String,
    url: String,
    state: String,
    log: Vec<String>,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    result_path: Option<String>,
    title: String,
    error: Option<String>,
}

impl Job {
    fn new(id: String, url: String) -> Self {
        Self {
            id,
            url,
            state: "queued".into(),
            log: Vec::new(),
            started_at: Some(now_ms()),
            finished_at: None,
            result_path: None,
            title: String::new(),
            error: None,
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

fn subprocess_path_env(cmd: &mut Command) {
    let old = std::env::var("PATH").unwrap_or_default();
    cmd.env("PATH", format!("/config/.local/bin:/config/.deno/bin:{}", old));
}

async fn run_job(state: AppState, job_id: String, url: String) {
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
        // yt-dlp (recipe unchanged from the Python version)
        let mut cmd = Command::new(YT_DLP);
        cmd.arg("--no-playlist")
            .arg("-f").arg("bestaudio/best")
            .arg("--cookies-from-browser").arg(format!("chrome:{}", COOKIE_PROFILE))
            .arg("--remote-components").arg("ejs:github")
            .arg("--ffmpeg-location").arg(FFMPEG)
            .arg("--js-runtimes").arg("deno")
            .arg("-o").arg("%(title)s.%(ext)s")
            .arg(&url)
            .current_dir(&tmpdir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        subprocess_path_env(&mut cmd);

        let out = timeout(JOB_TIMEOUT, cmd.output())
            .await
            .map_err(|_| "Timeout (15 min)".to_string())?
            .map_err(|e| format!("Failed to run yt-dlp: {}", e))?;
        let stdout = String::from_utf8_lossy(&out.stdout).to_string();
        let stderr = String::from_utf8_lossy(&out.stderr).to_string();
        for line in stdout.lines() {
            update_job(&state, &job_id, |j| j.log(line)).await;
        }
        for line in stderr.lines() {
            update_job(&state, &job_id, |j| j.log(&format!("STDERR: {}", line))).await;
        }
        let combined = format!("{}{}", stdout, stderr);
        if combined.contains("Sign in to confirm") || combined.contains("LOGIN_REQUIRED") {
            return Err("Session expired: YouTube requires sign-in. Ask the OpenBot agent to refresh the browser cookies.".into());
        }
        if !out.status.success() && stdout.is_empty() && stderr.is_empty() {
            return Err("yt-dlp failed".into());
        }

        // Find downloaded audio file (title.ext, not .part / .mp3)
        let mut entries = fs::read_dir(&tmpdir).await.map_err(|e| e.to_string())?;
        let mut audio: Option<PathBuf> = None;
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            if !name.ends_with(".part") && !name.ends_with(".mp3") {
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

        let mut ff = Command::new(FFMPEG);
        ff.arg("-y").arg("-i").arg(&webm)
            .arg("-codec:a").arg("libmp3lame")
            .arg("-qscale:a").arg("2")
            .arg("-map_metadata").arg("-1")
            .arg("-vn").arg(&mp3_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let ffout = timeout(JOB_TIMEOUT, ff.output())
            .await
            .map_err(|_| "Timeout (15 min)".to_string())?
            .map_err(|e| format!("ffmpeg failed: {}", e))?;
        if !ffout.status.success() {
            return Err(format!(
                "ffmpeg failed: {}",
                String::from_utf8_lossy(&ffout.stderr)
            ));
        }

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
    .await;

    match result {
        Ok(()) => {
            update_job(&state, &job_id, |j| {
                j.state = "done".into();
                j.finished_at = Some(now_ms());
            })
            .await;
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
    let job_id = format!("conv-{}", now_ms());
    let job = Job::new(job_id.clone(), url.clone());
    state.jobs.lock().await.insert(job_id.clone(), job);
    let st = state.clone();
    let spawn_id = job_id.clone();
    tokio::spawn(async move { run_job(st, spawn_id, url).await });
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

async fn api_download(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
) -> Response {
    let job = {
        let jobs = state.jobs.lock().await;
        jobs.get(&job_id).cloned()
    };
    let job = match job {
        Some(j) => j,
        None => {
            return (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "Job not found"})))
                .into_response()
        }
    };
    if job.state != "done" {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": format!("Job still {}", job.state)})),
        )
            .into_response();
    }
    let path = match &job.result_path {
        Some(p) => PathBuf::from(p),
        None => {
            return (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "MP3 not found"})))
                .into_response()
        }
    };
    let bytes = match fs::read(&path).await {
        Ok(b) => b,
        Err(_) => {
            return (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "MP3 not found"})))
                .into_response()
        }
    };
    let download_name = if job.title.is_empty() {
        path.file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "audio.mp3".into())
    } else {
        format!("{}.mp3", sanitize(&job.title))
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, "audio/mpeg".parse().unwrap());
    // inline (not attachment) so the in-browser preview player can stream it;
    // the Download button's `download` attribute still saves it as download_name.
    headers.insert(
        header::CONTENT_DISPOSITION,
        format!("inline; filename=\"{}\"", download_name).parse().unwrap(),
    );
    (headers, bytes).into_response()
}

#[tokio::main]
async fn main() {
    let _ = fs::create_dir_all(StdPath::new(APP_DIR).join("output")).await;
    tokio::spawn(cleanup_loop());

    let state = AppState {
        jobs: Arc::new(Mutex::new(HashMap::new())),
        limiter: Arc::new(Mutex::new(HashMap::new())),
        sem: Arc::new(Semaphore::new(2)),
    };
    let app = Router::new()
        .route("/", get(index))
        .route("/api/convert", post(api_convert))
        .route("/api/status/{id}", get(api_status))
        .route("/api/download/{id}", get(api_download))
        .with_state(state);

    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(9995);
    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse().unwrap();
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    println!("ytmp3 (rust) listening on {}", addr);
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .await
        .unwrap();
}

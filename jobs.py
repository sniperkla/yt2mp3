import os, re, time, subprocess, tempfile, shutil, threading
from concurrent.futures import ThreadPoolExecutor

# Absolute paths
YT_DLP = "/config/.local/bin/yt-dlp"
DENO = "/config/.deno/bin/deno"
FFMPEG = "/config/.local/lib/python3.13/site-packages/imageio_ffmpeg/binaries/ffmpeg-linux-x86_64-v9.0.2"
COOKIE_PROFILE = "/config/.config/OpenBot/Partitions/openbot-browser"
SUBPROCESS_ENV = {"PATH": "/config/.local/bin:/config/.deno/bin:" + os.environ.get("PATH", "")}

class Job:
    def __init__(self, job_id, url):
        self.id = job_id
        self.url = url
        self.state = "queued"
        self.log = []
        self.started_at = None
        self.finished_at = None
        self.result_path = None
        self.title = ""
        self.error = None

def sanitize(name):
    name = re.sub(r'[^\w\s.-]', '', name, flags=re.UNICODE)
    name = re.sub(r'\s+', '_', name).strip('._-')
    return (name[:120] or 'audio')

def run_yt_dlp(url, workdir):
    cmd = [
        YT_DLP,
        "--no-playlist",
        "-f", "bestaudio/best",
        "--cookies-from-browser", f"chrome:{COOKIE_PROFILE}",
        "--remote-components", "ejs:github",
        "--ffmpeg-location", FFMPEG,
        "--js-runtimes", "deno",
        "-o", "%(title)s.%(ext)s",
        url
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, env=SUBPROCESS_ENV, timeout=900, cwd=workdir)
    return result.stdout, result.stderr, result.returncode

def run_ffmpeg(webm_path, mp3_path, workdir):
    cmd = [FFMPEG, "-y", "-i", webm_path,
           "-codec:a", "libmp3lame", "-qscale:a", "2",
           "-map_metadata", "-1", "-vn", mp3_path]
    subprocess.run(cmd, check=True, capture_output=True, cwd=workdir)

class JobManager:
    def __init__(self, max_workers=2):
        self.max_workers = max_workers
        self.jobs = {}
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
        self.lock = threading.Lock()
        self.recent_requests = []  # for simple rate limiting

    def validate_url(self, url):
        from urllib.parse import urlparse
        p = urlparse(url)
        host = p.hostname or ""
        if host not in ("youtube.com", "www.youtube.com", "youtu.be", "www.youtu.be"):
            raise ValueError(f"Invalid host: {host}")
        return p.scheme, p.netloc

    def rate_limit_ok(self, ip):
        now = time.time()
        self.recent_requests = [t for t in self.recent_requests if now - t < 60]
        if len(self.recent_requests) >= 5:
            return False
        self.recent_requests.append(now)
        return True

    def submit(self, url, client_ip=None):
        self.validate_url(url)
        if client_ip and not self.rate_limit_ok(client_ip):
            raise RuntimeError("Rate limit exceeded (5/min)")
        job_id = f"conv-{int(time.time()*1000)}"
        job = Job(job_id, url)
        job.started_at = time.time()
        with self.lock:
            self.jobs[job_id] = job
        self.executor.submit(self._run_job, job)
        return job

    def _run_job(self, job):
        job.state = "running"
        self._log(job, f"START {job.url}")
        tmpdir = tempfile.mkdtemp(prefix="ytmp3_")
        try:
            stdout, stderr, rc = run_yt_dlp(job.url, tmpdir)
            for line in stdout.strip().splitlines():
                self._log(job, line)
            for line in stderr.strip().splitlines():
                self._log(job, "STDERR: " + line)

            # Check for login required / bot check
            combined = stdout + stderr
            if "Sign in to confirm" in combined or "LOGIN_REQUIRED" in combined:
                raise RuntimeError("Session expired: YouTube requires sign-in. Ask the OpenBot agent to refresh the browser cookies.")

            # Find downloaded audio file
            audio_files = [f for f in os.listdir(tmpdir) if not f.endswith(".part") and not f.endswith(".mp3")]
            if not audio_files:
                raise RuntimeError("No audio file produced by yt-dlp")
            webm_path = os.path.join(tmpdir, audio_files[0])
            job.title = os.path.splitext(os.path.basename(webm_path))[0]

            # Convert to MP3, named after the song title
            out_name = sanitize(job.title) + ".mp3"
            out_dir = os.path.join("/config/OpenBot/Agents/agent-cca97e2e-e2f5-4a14-8766-3546042d41c4/ytmp3-site/output", job.id)
            os.makedirs(out_dir, exist_ok=True)
            mp3_path = os.path.join(out_dir, out_name)
            run_ffmpeg(webm_path, mp3_path, tmpdir)

            job.result_path = mp3_path
            job.state = "done"
            self._log(job, f"DONE -> {mp3_path}")

        except subprocess.TimeoutExpired:
            job.state = "error"
            job.error = "Timeout (15 min)"
            self._log(job, "TIMEOUT")
        except Exception as e:
            job.state = "error"
            job.error = str(e)
            self._log(job, f"ERROR: {e}")
        finally:
            job.finished_at = time.time()
            # cleanup temp dir
            shutil.rmtree(tmpdir, ignore_errors=True)

    def _log(self, job, line):
        job.log.append(f"[{time.strftime('%H:%M:%S')}] {line}")
        # keep last 200 lines
        if len(job.log) > 200:
            job.log = job.log[-200:]

    def get(self, job_id):
        with self.lock:
            return self.jobs.get(job_id)

    def get_all(self):
        with self.lock:
            return list(self.jobs.values())

import os, time, threading
from flask import Flask, request, jsonify, send_file, render_template_string
from jobs import JobManager, sanitize

APP_DIR = "/config/OpenBot/Agents/agent-cca97e2e-e2f5-4a14-8766-3546042d41c4/ytmp3-site"
STORAGE_DIR = os.path.join(APP_DIR, "output")

os.makedirs(STORAGE_DIR, exist_ok=True)

app = Flask(__name__)
job_mgr = JobManager(max_workers=2)

# Cleanup old files (>1h) every minute
def cleanup_loop():
    while True:
        time.sleep(60)
        for root, dirs, files in os.walk(STORAGE_DIR):
            for f in files:
                fp = os.path.join(root, f)
                try:
                    if os.path.getmtime(fp) < time.time() - 3600:
                        os.remove(fp)
                        d = os.path.dirname(fp)
                        if not os.listdir(d):
                            os.rmdir(d)
                except Exception:
                    pass

threading.Thread(target=cleanup_loop, daemon=True).start()

HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>YouTube → MP3</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
:root{
  --bg:#06060a;
  --paper:#0f0f16;
  --card:#14141d;
  --text:#f6f7fb;
  --muted:#9aa0ad;
  --accent:#22d3ee;
  --accent-2:#6366f1;
  --success:#34d399;
  --error:#f87171;
  --border:rgba(255,255,255,.08);
  --radius:20px;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{height:100%}
body{
  font-family:ui-sans-serif,system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;
  background:var(--bg);color:var(--text);line-height:1.55;
  -webkit-font-smoothing:antialiased;overflow-x:hidden;
}
.bg{
  position:fixed;inset:0;z-index:-1;
  background:
    radial-gradient(900px 500px at 15% -10%,rgba(34,211,238,.16),transparent 60%),
    radial-gradient(700px 500px at 90% 10%,rgba(99,102,241,.16),transparent 60%),
    radial-gradient(600px 600px at 50% 120%,rgba(34,211,238,.08),transparent 60%);
}
.container{max-width:720px;margin:0 auto;padding:56px 20px 40px}
.hero{text-align:center;margin-bottom:28px}
.logo{
  width:64px;height:64px;margin:0 auto 16px;border-radius:18px;
  display:flex;align-items:center;justify-content:center;font-size:30px;
  background:linear-gradient(145deg,rgba(34,211,238,.22),rgba(99,102,241,.22));
  border:1px solid var(--border);
  box-shadow:0 12px 40px rgba(34,211,238,.15);
}
h1{
  font-size:2rem;font-weight:800;letter-spacing:-.03em;
  background:linear-gradient(90deg,#fff 10%,#7dd3fc 55%,#a5b4fc 100%);
  -webkit-background-clip:text;background-clip:text;-webkit-text-fill-color:transparent;
}
.subtitle{color:var(--muted);font-size:.95rem;margin-top:8px}
.card{
  background:linear-gradient(180deg,rgba(255,255,255,.03),rgba(255,255,255,0)) ,var(--card);
  border:1px solid var(--border);border-radius:var(--radius);
  box-shadow:0 24px 70px rgba(0,0,0,.45);
  padding:26px;backdrop-filter:blur(10px);
}
.input-group{display:flex;gap:10px}
input#url{
  flex:1;min-width:0;padding:14px 16px;border-radius:12px;
  border:1px solid var(--border);background:#0a0a11;color:var(--text);
  font-size:1rem;outline:none;transition:border-color .2s,box-shadow .2s;
}
input#url::placeholder{color:#5d6472}
input#url:focus{border-color:var(--accent);box-shadow:0 0 0 4px rgba(34,211,238,.12)}
select#mode{
  padding:0 10px;height:50px;border-radius:12px;border:1px solid var(--border);
  background:#0a0a11;color:var(--muted);font-size:.85rem;font-weight:600;outline:none;cursor:pointer;
}
select#mode:focus{border-color:var(--accent);color:var(--text)}
button{
  border:0;border-radius:12px;font-size:1rem;font-weight:700;cursor:pointer;
  font-family:inherit;transition:transform .12s ease,filter .2s ease,opacity .2s;
}
button#convert{
  padding:0 26px;height:50px;color:#031018;
  background:linear-gradient(135deg,var(--accent),#38bdf8 45%,var(--accent-2));
  white-space:nowrap;
}
button#convert:hover:not(:disabled){filter:brightness(1.08);transform:translateY(-1px)}
button#convert:active:not(:disabled){transform:scale(.99)}
button#convert:disabled{opacity:.5;cursor:not-allowed}
.hint{color:var(--muted);font-size:.78rem;margin-top:12px}
.status{
  margin-top:20px;padding:16px;border-radius:14px;
  background:#0a0a11;border:1px solid var(--border);
}
.status.hide,.result.hide,.source-preview.hide{display:none}
.source-preview{
  display:flex;gap:16px;align-items:center;
  margin-top:18px;padding:14px;border-radius:14px;
  background:#0a0a11;border:1px solid var(--border);
}
.source-preview img{
  width:168px;aspect-ratio:16/9;object-fit:cover;border-radius:10px;flex-shrink:0;
  background:#16161f;
}
.source-meta{min-width:0}
.source-label{
  font-size:.7rem;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:var(--accent);
}
.source-title{font-size:.95rem;font-weight:600;color:#e2e8f0;margin:4px 0 6px;line-height:1.35}
.source-meta a{color:var(--muted);font-size:.8rem;text-decoration:none}
.source-meta a:hover{color:var(--text)}
@media (max-width:520px){ .source-preview{flex-direction:column;align-items:stretch} .source-preview img{width:100%} }
.line{
  margin-top:10px;font-family:ui-monospace,Menlo,monospace;font-size:.78rem;
  color:var(--muted);white-space:pre-wrap;word-break:break-word;max-height:160px;overflow:auto;
}
.badge{
  display:inline-flex;align-items:center;gap:8px;font-size:.75rem;font-weight:700;
  text-transform:uppercase;letter-spacing:.06em;padding:5px 12px;border-radius:999px;
}
.badge.running{background:rgba(34,211,238,.12);color:var(--accent);border:1px solid rgba(34,211,238,.35)}
.badge.done{background:rgba(52,211,153,.12);color:var(--success);border:1px solid rgba(52,211,153,.35)}
.badge.error{background:rgba(248,113,113,.12);color:var(--error);border:1px solid rgba(248,113,113,.35)}
.spinner{
  width:16px;height:16px;border:2px solid rgba(255,255,255,.18);
  border-top-color:var(--accent);border-radius:50%;
  animation:spin .8s linear infinite;display:inline-block;
}
@keyframes spin{to{transform:rotate(360deg)}}
.progress{margin-top:12px;height:4px;border-radius:99px;background:rgba(255,255,255,.07);overflow:hidden}
.progress .bar{
  height:100%;width:40%;border-radius:99px;
  background:linear-gradient(90deg,transparent,var(--accent),var(--accent-2),transparent);
  animation:slide 1.4s ease-in-out infinite;
}
@keyframes slide{0%{transform:translateX(-100%)}100%{transform:translateX(280%)}}
.result{
  margin-top:22px;padding:18px;border-radius:16px;
  background:linear-gradient(180deg,rgba(52,211,153,.07),rgba(255,255,255,0));
  border:1px solid rgba(52,211,153,.22);
}
.song-title{
  font-size:1.05rem;font-weight:700;margin:10px 0 14px;line-height:1.35;
  color:#e2e8f0;
}
audio#preview{width:100%;height:44px;margin-bottom:16px;border-radius:10px}
.actions{display:flex;gap:10px;flex-wrap:wrap}
.download-btn{
  display:inline-flex;align-items:center;gap:8px;
  padding:0 22px;height:46px;border-radius:12px;
  background:linear-gradient(135deg,var(--success),#059669);
  color:#04251a;font-weight:800;text-decoration:none;font-size:.95rem;
  transition:filter .2s,transform .12s;
}
.download-btn:hover{filter:brightness(1.08);transform:translateY(-1px)}
.ghost-btn{
  padding:0 18px;height:46px;border-radius:12px;background:transparent;
  color:var(--muted);border:1px solid var(--border);font-weight:600;
}
.ghost-btn:hover{color:var(--text);border-color:rgba(255,255,255,.2)}
footer{color:var(--muted);font-size:.78rem;text-align:center;margin-top:28px}
@media (max-width:520px){
  .container{padding-top:36px}
  .input-group{flex-direction:column}
  button#convert{width:100%}
  h1{font-size:1.6rem}
}
</style>
</head>
<body>
<div class="bg"></div>
<main class="container">
  <header class="hero">
    <div class="logo">🎵</div>
    <h1>YouTube → MP3</h1>
    <p class="subtitle">Paste a link, convert it, then preview and download your song.</p>
  </header>

  <section class="card">
    <form class="input-group">
      <input type="url" id="url" placeholder="https://www.youtube.com/watch?v=..." aria-label="YouTube link" required>
      <select id="mode" aria-label="Speed and quality">
        <option value="fast">⚡ Fastest</option>
        <option value="balanced" selected>Balanced</option>
        <option value="best">Best quality</option>
      </select>
      <button id="convert" type="button">Convert</button>
    </form>
    <p class="hint">Supports youtube.com and youtu.be links. Files are kept for 1 hour.</p>

    <div id="sourcePreview" class="source-preview hide">
      <img id="sourceThumb" alt="Video thumbnail">
      <div class="source-meta">
        <div class="source-label">Converting this video</div>
        <div id="sourceTitle" class="source-title">\u2026</div>
        <a id="sourceLink" href="#" target="_blank" rel="noopener">Open on YouTube ↗</a>
      </div>
    </div>

    <div id="status" class="status hide">
      <div class="badge running"><span class="spinner"></span>Converting</div>
      <div class="progress"><div class="bar"></div></div>
      <div class="line">Getting ready…</div>
    </div>

    <div id="result" class="result hide">
      <div class="badge done">Ready to play</div>
      <h2 id="songTitle" class="song-title"></h2>
      <audio id="preview" controls preload="metadata"></audio>
      <div class="actions">
        <a id="download" class="download-btn" href="#">⬇ Download MP3</a>
        <button id="again" class="ghost-btn" type="button" onclick="reset()">Convert another</button>
      </div>
    </div>
  </section>

  <footer>YouTube → MP3 • Jobs and files expire after 1 hour.</footer>
</main>

<script>
function setStatus(html) {
  var status = document.getElementById('status');
  status.className = 'status';
  status.style.display = 'block';
  status.innerHTML = html;
}

var elapsedTimer = null;

function videoIdFromUrl(u) {
  if (!u) return null;
  var m = u.match(/(?:youtube\.com\/(?:watch\?v=|shorts\/|embed\/|live\/)|youtu\.be\/)([\w-]{6,})/);
  return m ? m[1] : null;
}

function showSourcePreview(url) {
  var card = document.getElementById('sourcePreview');
  var id = videoIdFromUrl(url);
  if (!id) { card.classList.add('hide'); return; }
  document.getElementById('sourceThumb').src = 'https://i.ytimg.com/vi/' + id + '/hqdefault.jpg';
  document.getElementById('sourceLink').href = 'https://www.youtube.com/watch?v=' + id;
  document.getElementById('sourceTitle').textContent = '\u2026';
  card.classList.remove('hide');
}

function convert() {
  var url = document.getElementById('url').value.trim();
  var btn = document.getElementById('convert');
  var result = document.getElementById('result');
  var preview = document.getElementById('preview');
  if (!url) {
    setStatus('<div class="badge error">Error</div><div class="line">Please paste a YouTube link.</div>');
    return;
  }
  btn.disabled = true;
  showSourcePreview(url);
  if (elapsedTimer) { clearInterval(elapsedTimer); elapsedTimer = null; }
  var startedAt = Date.now();
  elapsedTimer = setInterval(function() {
    var el = document.getElementById('elapsed');
    if (el) el.textContent = Math.round((Date.now() - startedAt) / 1000) + 's';
  }, 1000);
  result.className = 'result hide';
  preview.removeAttribute('src');
  setStatus('<div class="badge running"><span class="spinner"></span>Converting \u00b7 <span id="elapsed">0s</span></div>' +
            '<div class="progress"><div class="bar"></div></div>' +
            '<div class="line">Submitting job…</div>');

  fetch('/api/convert', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({url: url, mode: document.getElementById('mode').value})
  })
  .then(function(res){ return res.json(); })
  .then(function(data){
    if (data.error) {
      setStatus('<div class="badge error">Error</div><div class="line">' + data.error + '</div>');
      btn.disabled = false;
      return;
    }
    poll(data.job_id);
  })
  .catch(function(e){
    setStatus('<div class="badge error">Error</div><div class="line">Request failed: ' + e + '</div>');
    btn.disabled = false;
  });
}

function applyStatus(data, finish) {
  var btn = document.getElementById('convert');
  var status = document.getElementById('status');
  if (data.error && !data.state) {
    if (elapsedTimer) { clearInterval(elapsedTimer); elapsedTimer = null; }
    setStatus('<div class="badge error">Error</div><div class="line">' + data.error + '</div>');
    btn.disabled = false;
    finish();
    return true;
  }
  if (data.state === 'done') {
    if (elapsedTimer) { clearInterval(elapsedTimer); elapsedTimer = null; }
    status.className = 'status hide';
    var sp = document.getElementById('sourcePreview');
    if (sp) sp.classList.add('hide');
    var result = document.getElementById('result');
    var titleEl = document.getElementById('songTitle');
    var preview = document.getElementById('preview');
    var download = document.getElementById('download');
    titleEl.textContent = data.title || 'Your audio is ready';
    preview.src = '/api/download/' + data.id;
    download.href = '/api/download/' + data.id;
    download.setAttribute('download', (data.title || 'audio') + '.mp3');
    result.className = 'result';
    btn.disabled = false;
    finish();
    return true;
  }
  if (data.state === 'error') {
    if (elapsedTimer) { clearInterval(elapsedTimer); elapsedTimer = null; }
    setStatus('<div class="badge error">Error</div><div class="line">' + (data.error || 'Conversion failed') + '</div>');
    btn.disabled = false;
    finish();
    return true;
  }
  if (data.title) {
    var stEl = document.getElementById('sourceTitle');
    if (stEl) stEl.textContent = data.title;
  }
  var msg = 'State: ' + data.state + '\n';
  if (data.log && data.log.length) {
    msg += '\n' + data.log.slice(-8).join('\n');
  }
  var line = document.querySelector('#status .line');
  if (line) line.textContent = msg;
  return false;
}

function poll(jobId) {
  var gotMessage = false;
  var finished = false;
  var es = null;
  try { es = new EventSource('/api/events/' + jobId); } catch (e) { es = null; }
  if (!es) { pollFallback(jobId); return; }
  es.onmessage = function(ev) {
    gotMessage = true;
    var data;
    try { data = JSON.parse(ev.data); } catch (e) { return; }
    if (data.id && !data.state) data.id = jobId;
    applyStatus(data, function() {
      if (!finished) { finished = true; try { es.close(); } catch (e) {} }
    });
  };
  es.onerror = function() {
    if (finished) return;
    if (es.readyState === EventSource.CLOSED && !gotMessage) {
      finished = true;
      try { es.close(); } catch (e) {}
      pollFallback(jobId);
    }
  };
  // If the stream never answers (older backend), fall back to fetch polling.
  setTimeout(function() {
    if (!gotMessage && !finished) {
      finished = true;
      try { es.close(); } catch (e) {}
      pollFallback(jobId);
    }
  }, 5000);
}

function pollFallback(jobId) {
  var timer = setInterval(function() {
    fetch('/api/status/' + jobId)
    .then(function(res) { return res.json(); })
    .then(function(data) {
      if (applyStatus(data, function() { clearInterval(timer); })) { /* done */ }
    })
    .catch(function(e) {
      clearInterval(timer);
      setStatus('<div class="badge error">Error</div><div class="line">Poll failed: ' + e + '</div>');
      document.getElementById('convert').disabled = false;
    });
  }, 2000);
}

// Bind the Convert button after the DOM exists; no inline onsubmit/onclick.
document.getElementById('convert').addEventListener('click', convert);
document.getElementById('url').addEventListener('input', function() {
  showSourcePreview(this.value.trim());
});

function reset() {
  var sp = document.getElementById('sourcePreview');
  if (sp) sp.classList.add('hide');
  var result = document.getElementById('result');
  var status = document.getElementById('status');
  var preview = document.getElementById('preview');
  result.className = 'result hide';
  status.className = 'status hide';
  preview.removeAttribute('src');
  document.getElementById('url').value = '';
  document.getElementById('convert').disabled = false;
  document.getElementById('url').focus();
}
</script>
</body>
</html>
"""


@app.route("/", methods=["GET"])
def index():
    return render_template_string(HTML_TEMPLATE)

@app.route("/api/convert", methods=["POST"])
def api_convert():
    data = request.get_json(silent=True) or {}
    url = data.get("url", "").strip()
    if not url:
        return jsonify({"error": "Missing URL"}), 400
    try:
        job = job_mgr.submit(url, request.remote_addr)
        return jsonify({"job_id": job.id, "state": job.state})
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except RuntimeError as e:
        return jsonify({"error": str(e)}), 429

@app.route("/api/status/<job_id>", methods=["GET"])
def api_status(job_id):
    job = job_mgr.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    return jsonify({
        "id": job.id,
        "url": job.url,
        "state": job.state,
        "log": job.log,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
        "result_path": job.result_path,
        "title": job.title,
        "error": job.error
    })

@app.route("/api/download/<job_id>", methods=["GET"])
def api_download(job_id):
    job = job_mgr.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    if job.state != "done":
        return jsonify({"error": f"Job still {job.state}"}), 400
    if not job.result_path or not os.path.exists(job.result_path):
        return jsonify({"error": "MP3 not found"}), 404
    download_name = (sanitize(job.title) + ".mp3") if job.title else os.path.basename(job.result_path)
    return send_file(job.result_path, mimetype="audio/mpeg",
                     as_attachment=False, download_name=download_name)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=9995, debug=False, threaded=True)
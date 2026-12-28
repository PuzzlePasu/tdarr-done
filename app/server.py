"""Tdarr-Übersicht: liest Tdarr nur lesend aus und merkt sich, mit welchem Ton konvertiert wurde."""
import gzip, json, os, re, sqlite3, threading, time, traceback, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

E = os.environ.get
TDARR_URL = E("TDARR_URL", "").strip().rstrip("/")
if TDARR_URL and "://" not in TDARR_URL:
    TDARR_URL = "http://" + TDARR_URL
API_KEY = E("TDARR_API_KEY", "").strip()
INTERVAL = max(1, int(E("SYNC_MINUTES", "15"))) * 60
MAX_DAYS = int(E("WAIT_DAYS", "100"))
ONLY_GERMAN = E("ONLY_GERMAN", "true").lower() in ("1", "true", "yes", "ja")
TARGET_VIDEO = E("TARGET_VIDEO", "av1").lower()
TARGET_AUDIO = E("TARGET_AUDIO", "opus").lower()
DB = os.path.join(E("DATA_DIR", "/data"), "tdarr-done.db")
HERE = os.path.dirname(os.path.abspath(__file__))
DAY = 86400000

state = {"running": False, "phase": "", "done": 0, "total": 0, "last_ok": None, "error": None}
wake = threading.Event()


# ---------- Tdarr-API ----------
def call(path, data):
    req = urllib.request.Request(TDARR_URL + path, json.dumps({"data": data}).encode(),
                                 {"Content-Type": "application/json", "Accept": "application/json"})
    if API_KEY:
        req.add_header("x-api-key", API_KEY)
    with urllib.request.urlopen(req, timeout=180) as r:
        return r.read().decode("utf-8", "replace")


def iter_docs(text):
    """Dokumente einzeln dekodieren, damit große Bibliotheken wenig Speicher brauchen."""
    text = text.strip()
    if not text.startswith("["):
        d = json.loads(text)
        d = d.get("array", d.get("data", [])) if isinstance(d, dict) else []
        yield from (x for x in d if isinstance(x, dict))
        return
    dec, i, n = json.JSONDecoder(), 1, len(text)
    while True:
        while i < n and text[i] in " \r\n\t,":
            i += 1
        if i >= n or text[i] == "]":
            return
        doc, i = dec.raw_decode(text, i)
        if isinstance(doc, dict):
            yield doc


def get_all(collection):
    return iter_docs(call("/api/v2/cruddb", {"collection": collection, "mode": "getAll"}))


# ---------- Auswertung ----------
def good_codec(c):
    return c in ("dts", "truehd", "flac") or c.startswith("pcm_")


def is_german(lang):
    return lang in ("ger", "deu", "de")


def hd_track(tracks):
    for t in tracks or []:
        if good_codec(t["c"]) and (not ONLY_GERMAN or is_german(t["l"])):
            return t["c"]
    return None


# Nur echte Logzeilen treffen, keinen mitgeloggten Quellcode (dort steht ${...} bzw. ein Anführungszeichen davor).
R_GOOD = re.compile(r"Gute (?:deutsche )?Tonspur gefunden \((\w+)")
R_GOOD_OLD = re.compile(r"(?<!['\"`])DTS vorhanden → konvertieren")
R_LATE = re.compile(r"(?:Keine gute (?:deutsche )?Tonspur|Kein DTS), aber (\d+) Tage alt")
R_WAIT = re.compile(r"Keine gute (?:deutsche )?Tonspur, erst (\d+) von (\d+) Tagen")
R_WAIT_OLD = re.compile(r"Kein DTS, erst (\d+) Tage alt")
R_AUDIO = re.compile(r"Stream #0:\d+(?:\[\w+\])?(?:\((\w+)\))?: Audio: (\w+)")


def parse_log(text):
    """-> dict mit verdict hd | nohd | wait | None sowie den Tonspuren der Quelle, falls im Log."""
    out = {"verdict": None}
    hits = []
    for rx, kind in ((R_GOOD, "hd"), (R_GOOD_OLD, "hd"), (R_LATE, "nohd"), (R_WAIT, "wait"), (R_WAIT_OLD, "wait")):
        m = rx.search(text)
        if m:
            hits.append((m.start(), kind, rx, m))
    if hits:
        _, kind, rx, m = min(hits, key=lambda h: h[0])
        out["verdict"] = kind
        if kind == "hd":
            out["codec"] = m.group(1) if rx is R_GOOD else "dts"
        else:
            out["age"] = int(m.group(1))
            if rx is R_WAIT:
                out["max"] = int(m.group(2))
    a = text.find("Input #0")
    if a >= 0:
        ends = [p for p in (text.find("Output #0", a), text.find("Stream mapping", a), text.find("Input #0", a + 8)) if p > 0]
        tracks = [{"l": (l or "und").lower(), "c": c.lower()}
                  for l, c in R_AUDIO.findall(text[a:min(ends) if ends else a + 60000])]
        if tracks:
            out["tracks"] = tracks
    return out


def last_error(text):
    for line in reversed(text.splitlines()):
        if re.search(r"error|failed|fehler", line, re.I) and not re.search(r"error(s)?\W*(0|false|null)\b", line, re.I):
            return line.strip()[-240:]
    return None


def report_names(raw):
    """Dateinamen der Job-Reports, egal ob als Liste oder verschachtelt geliefert. Neueste zuerst."""
    found = []

    def walk(x):
        if isinstance(x, str):
            p = x.split(".txt")[0].split("()")
            if len(p) >= 5:
                try:
                    found.append((float(p[4]), p[3], x, "healthcheck" in p[1].lower() + p[2].lower()))
                except ValueError:
                    pass
        elif isinstance(x, dict):
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    walk(json.loads(raw))
    return sorted((f for f in found if not f[3]), reverse=True)


def read_report(fp, rep):
    raw = call("/api/v2/read-job-file", {"footprintId": fp, "jobId": rep[1], "jobFileId": rep[2]})
    try:
        d = json.loads(raw)
    except ValueError:
        return raw
    return d if isinstance(d, str) else str(d.get("text") or "") if isinstance(d, dict) else ""


def inspect(doc):
    """Job-Logs einer Datei lesen. Läuft in Worker-Threads, liefert nur Änderungen zurück."""
    upd = {}
    reps = report_names(call("/api/v2/list-footprintId-reports", {"footprintId": doc["fp"]}))
    for n, rep in enumerate(reps[:8]):
        text = read_report(doc["fp"], rep)
        r = parse_log(text)
        if doc["converted"]:
            if r["verdict"] in ("hd", "nohd"):
                upd.update(verdict=r["verdict"], codec=r.get("codec"), age=r.get("age"), report_at=rep[0])
                if r.get("tracks"):
                    upd["log_src"] = r["tracks"]
                break
            # Ältester Lauf gewinnt: nur er hat die Originaldatei gesehen.
            if r.get("tracks") and not all(t["c"] == TARGET_AUDIO for t in r["tracks"]):
                upd["log_src"] = r["tracks"]
        else:
            upd.update(verdict=r["verdict"], age=r.get("age"), max=r.get("max"), report_at=rep[0],
                       error=None if r["verdict"] == "wait" else last_error(text))
            break
    return upd


def status(d):
    """-> (status, codec der Quelle, Quelle-Tonspuren)"""
    dec = d["decision"]
    if d["converted"]:
        src = d.get("src") or d.get("log_src")
        v = d.get("verdict")
        if v == "hd":
            return "hd", d.get("codec") or hd_track(src) or "dts", src
        if v == "nohd":
            return "nohd", None, src
        if src:
            c = hd_track(src)
            if c:
                return "hd", c, src
            relevant = [t for t in src if is_german(t["l"])] or src
            if not any(t["c"] == TARGET_AUDIO for t in relevant):
                return "nohd", None, src
        return "unknown", None, src
    if dec == "Transcode error":
        if d.get("verdict") == "wait":
            return "wait", None, d["audio"]
        return "error", hd_track(d["audio"]), d["audio"]
    if dec == "Queued":
        return ("wait" if d.get("verdict") == "wait" and not hd_track(d["audio"]) else "queued"), hd_track(d["audio"]), d["audio"]
    return "skip", hd_track(d["audio"]), d["audio"]


R_EP = re.compile(r"[Ss](\d{1,3})[ ._-]*[Ee](\d{1,4})(?:-?[Ee](\d{1,4}))?")
R_SEASON = re.compile(r"^(season|staffel|specials?|s)\s*\d*$", re.I)


def names(path):
    parts = path.replace("\\", "/").split("/")
    stem = re.sub(r"\.\w{2,4}$", "", parts[-1])
    folder = parts[-2] if len(parts) > 1 else ""
    if R_SEASON.match(folder) and len(parts) > 2:
        folder = parts[-3]
    m = R_EP.search(stem)
    if not m:
        return {"group": folder or stem, "season": None, "ep": None, "title": stem}
    title = re.sub(r"\s*[\[(].*$", "", stem[m.end():]).strip(" -._")
    return {"group": folder, "season": int(m[1]), "ep": int(m[2]), "ep2": int(m[3]) if m[3] else None, "title": title}


def pretty(path):
    """Nur für die Anzeige: ohne Datenbank-IDs und Qualitätsangaben."""
    n = names(path)
    n["group"] = re.sub(r"\s*[\[{](?:tvdb|tmdb|imdb|anidb)[^\]}]*[\]}]", "", n["group"], flags=re.I).strip() or n["group"]
    if n["ep"] is not None:
        n["title"] = re.sub(r"(?:^|\s+-\s+)(?:blu-?ray|web|hdtv|sdtv|dvd|remux)[-_ .\w]*\d{3,4}p[-_ .\w]*$", "", n["title"], flags=re.I)
    return n


def ep_key(path):
    n = names(path)
    if n["ep"] is None:
        return "/".join(path.replace("\\", "/").split("/")[:-1]) + "|film"
    return f'{n["group"]}|{n["season"]}|{n["ep"]}'


# ---------- Speicher ----------
def connect():
    c = sqlite3.connect(DB, timeout=60)
    c.execute("CREATE TABLE IF NOT EXISTS files(key TEXT PRIMARY KEY, ep TEXT, gone INTEGER, doc TEXT)")
    return c


def save(c, key, doc, gone=0):
    c.execute("INSERT OR REPLACE INTO files VALUES(?,?,?,?)", (key, ep_key(doc["path"]), gone, json.dumps(doc, ensure_ascii=False)))


KEEP = ("src", "log_src", "verdict", "codec", "age", "max", "report_at", "done_at", "old", "new",
        "error", "sig", "tries", "first_seen")
HISTORY = ("src", "log_src", "verdict", "codec", "age", "report_at", "done_at", "old", "new")


def num(x):
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) else 0


def build(f, libs, prev):
    streams = (f.get("ffProbeData") or {}).get("streams") or []
    audio = [{"l": str((s.get("tags") or {}).get("language") or "und").lower(), "c": str(s.get("codec_name") or "?").lower()}
             for s in streams if s.get("codec_type") == "audio"]
    video = str(f.get("video_codec_name") or "").lower()
    dec = str(f.get("TranscodeDecisionMaker") or "")
    now = int(time.time() * 1000)
    d = {"fp": f.get("footprintId") or "", "path": str(f.get("file") or f["_id"]), "lib": libs.get(f.get("DB"), "Unbekannt"),
         "video": video, "audio": audio, "decision": dec, "last": int(num(f.get("lastTranscodeDate"))),
         "ctime": num((f.get("statSync") or {}).get("ctimeMs")), "size": num(f.get("file_size")) / 1024,
         "first_seen": now}
    d["converted"] = dec == "Transcode success" or (video == TARGET_VIDEO and any(a["c"] == TARGET_AUDIO for a in audio))
    if prev:
        d.update({k: prev[k] for k in KEEP if k in prev})
        if prev.get("converted") and not d["converted"]:      # Sonarr hat ein Upgrade geholt: von vorn
            for k in HISTORY + ("sig", "tries", "error"):
                d.pop(k, None)
    if d["converted"]:
        d["error"] = None
        if num(f.get("newSize")) > 0 and num(f.get("oldSize")) > 0:
            d["old"], d["new"] = f["oldSize"], f["newSize"]
        if dec == "Transcode success" and d["last"]:
            d.setdefault("done_at", d["last"])
    elif audio:
        d["src"] = audio                                       # Tonspuren VOR der Konvertierung merken
    return d


def sync():
    state.update(running=True, phase="Dateiliste laden", done=0, total=0)
    c = connect()
    try:
        libs = {l.get("_id"): l.get("name") or l.get("_id") for l in get_all("LibrarySettingsJSONDB")}
        old, by_ep = {}, {}
        for key, ep, gone, doc in c.execute("SELECT key,ep,gone,doc FROM files"):
            old[key] = (json.loads(doc), gone)
            by_ep.setdefault(ep, []).append(key)
        docs = {}
        for f in get_all("FileJSONDB"):
            if f.get("_id") and f.get("fileMedium", "video") == "video":
                key = f.get("footprintId") or f["_id"]
                docs[key] = build(f, libs, old.get(key, (None,))[0])
        # Nach dem Ersetzen/Umbenennen kann Tdarr die Folge als neue Datei führen: Vorgeschichte übernehmen.
        for key, d in docs.items():
            if d["converted"] and not d.get("src") and d.get("verdict") not in ("hd", "nohd"):
                for k in by_ep.get(ep_key(d["path"]), []):
                    if k != key and k not in docs and (old[k][0].get("src") or old[k][0].get("verdict")):
                        d.update({h: old[k][0][h] for h in HISTORY if old[k][0].get(h) is not None and not d.get(h)})
                        d["old_fp"] = old[k][0].get("fp")
        if docs:
            c.execute("UPDATE files SET gone=1")
        for key, d in docs.items():
            save(c, key, d)
        c.commit()

        todo = []
        for key, d in docs.items():
            sig = f'{d["decision"]}|{d["last"]}'
            need = d.get("verdict") not in ("hd", "nohd") if d["converted"] else d["decision"] == "Transcode error"
            if d.get("sig") != sig:
                d["tries"] = 0
            if need and d["fp"] and (d.get("sig") != sig or (d["converted"] and d.get("tries", 0) < 3)):
                todo.append((key, d, sig))
        state.update(phase="Job-Logs lesen", total=len(todo))
        failed = 0
        with ThreadPoolExecutor(4) as pool:
            jobs = {pool.submit(inspect, d): (key, d, sig) for key, d, sig in todo}
            for n, job in enumerate(as_completed(jobs), 1):
                key, d, sig = jobs[job]
                try:
                    d.update(job.result())
                    d["sig"], d["tries"] = sig, d.get("tries", 0) + 1
                    save(c, key, d)
                except Exception as e:                         # beim nächsten Abgleich erneut versuchen
                    failed += 1
                    if failed == 1:
                        print("Job-Log nicht lesbar:", type(e).__name__, e, flush=True)
                state["done"] = n
                if n % 50 == 0:
                    c.commit()
        c.commit()
        state.update(last_ok=int(time.time() * 1000),
                     error=f"{failed} Job-Logs konnten nicht gelesen werden. Neuer Versuch beim nächsten Abgleich." if failed else None)
        print(f"Abgleich fertig: {len(docs)} Dateien, {len(todo)} Logs geprüft, {failed} fehlgeschlagen", flush=True)
    finally:
        c.close()
        state.update(running=False, phase="")


def explain(e):
    if isinstance(e, urllib.error.HTTPError):
        if e.code in (401, 403):
            return "Tdarr verlangt einen API-Key. Lege ihn in Tdarr unter Tools > API Keys an und trage ihn als TDARR_API_KEY ein."
        return f"Tdarr antwortet mit Fehler {e.code}."
    if isinstance(e, (urllib.error.URLError, TimeoutError, ConnectionError)):
        return f"Tdarr ist unter {TDARR_URL} nicht erreichbar. Läuft der Tdarr-PC, und stimmt TDARR_URL?"
    return f"Abgleich fehlgeschlagen ({type(e).__name__}). Details stehen im Container-Log."


def loop():
    while True:
        wake.clear()
        if not TDARR_URL:
            state["error"] = "TDARR_URL ist nicht gesetzt, z. B. http://192.168.178.50:8265"
        else:
            try:
                sync()
            except Exception as e:
                traceback.print_exc()
                state["error"] = explain(e)
        wake.wait(INTERVAL)


# ---------- Web ----------
def listing():
    c = connect()
    out = []
    for (raw,) in c.execute("SELECT doc FROM files WHERE gone=0"):
        d = json.loads(raw)
        st, codec, src = status(d)
        o = {"path": d["path"], "lib": d["lib"], "status": st, "codec": codec, "src": src or [], "audio": d["audio"],
             "video": d["video"], "size": d["size"], "old": d.get("old"), "new": d.get("new"),
             "at": (d.get("done_at") or d.get("report_at") or d["first_seen"]) if d["converted"] else (d.get("last") or None),
             "age": d.get("age"), "error": d.get("error"), "queued": d["decision"] == "Queued", **pretty(d["path"])}
        if st == "wait":
            limit = d.get("max") or MAX_DAYS
            if d.get("age") is not None and d.get("report_at"):
                o["due"] = d["report_at"] + (limit - d["age"]) * DAY
            elif d["ctime"]:
                o["due"] = d["ctime"] + limit * DAY
        out.append(o)
    c.close()
    return {"files": out, "sync": state, "only_german": ONLY_GERMAN}


def diagnose():
    """Zeigt, was Tdarr liefert, falls die Einordnung nicht passt. Enthält keinen API-Key."""
    out = {"tdarr_url": TDARR_URL, "api_key_gesetzt": bool(API_KEY), "sync": state}
    try:
        counts, sample = {}, {}
        for f in get_all("FileJSONDB"):
            k = str(f.get("TranscodeDecisionMaker"))
            counts[k] = counts.get(k, 0) + 1
            if k in ("Transcode success", "Transcode error") and len(sample.setdefault(k, [])) < 2:
                sample[k].append({"datei": f["_id"], "footprintId": f.get("footprintId"), "felder": sorted(f)})
        out["entscheidungen"], out["beispiele"] = counts, sample
        for s in (x for v in sample.values() for x in v):
            raw = call("/api/v2/list-footprintId-reports", {"footprintId": s["footprintId"]})
            reps = report_names(raw)
            s["reports_antwort"], s["reports_erkannt"] = raw[:400], len(reps)
            if reps:
                text = read_report(s["footprintId"], reps[0])
                s["log_zeichen"], s["erkannt"] = len(text), parse_log(text)
                s["log_zeilen"] = [l[-300:] for l in text.splitlines() if "Tonspur" in l or "DTS" in l][:10]
    except Exception as e:
        out["fehler"] = f"{type(e).__name__}: {e}"
    return out


class Handler(BaseHTTPRequestHandler):
    def send(self, code, body, ctype="application/json"):
        if not isinstance(body, bytes):
            body = json.dumps(body, ensure_ascii=False, indent=1 if self.path == "/api/diagnose" else None).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        if "gzip" in self.headers.get("Accept-Encoding", "") and len(body) > 1000:
            body = gzip.compress(body, 5)
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        p = self.path.split("?")[0]
        if p == "/":
            with open(os.path.join(HERE, "index.html"), "rb") as f:
                self.send(200, f.read(), "text/html")
        elif p == "/api/files":
            self.send(200, listing())
        elif p == "/api/state":
            self.send(200, state)
        elif p == "/api/diagnose":
            self.send(200, diagnose())
        else:
            self.send(404, {"error": "nicht gefunden"})

    def do_POST(self):
        if self.path == "/api/sync":
            wake.set()
            self.send(202, {"ok": True})
        else:
            self.send(404, {"error": "nicht gefunden"})

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    connect().close()
    threading.Thread(target=loop, daemon=True).start()
    port = int(E("PORT", "8095"))
    print(f"Läuft auf Port {port}, Tdarr: {TDARR_URL or 'nicht gesetzt'}", flush=True)
    ThreadingHTTPServer(("", port), Handler).serve_forever()

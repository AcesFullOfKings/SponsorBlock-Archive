"""A private page for choosing which job sites to watch, and for seeing what was found.

The checking is done by a separate program on another computer. It collects the settings from here and posts back its
results; this page never contacts it. It also sets the passcode, so nothing needs to be run on the server. Nothing
private is kept in this file: settings and the passcode's hash live in the job_alerts_data folder, made on first use.
"""
import base64
import hashlib
import hmac
import html
import json
import os
import random
import re
import sqlite3
import time
from contextlib import closing
from urllib.parse import urlsplit

# Python's own `secrets` module is not used, because a private file called secrets.py may sit in this folder.
from bottle import HTTPResponse, request, route

from config import home_folder

PREFIX = "/job-alerts"
FOLDER = os.path.join(home_folder, "job_alerts_data")
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "job_alerts.html")
COOKIE = "job_alerts"
COOKIE_AGE = 400 * 24 * 3600        # the longest that browsers allow; renewed on every visit
WRONG_PER_VISITOR = (5, 15 * 60)    # wrong passcodes allowed, and the time they count for
WRONG_IN_TOTAL = (30, 60 * 60)
MAX_BODY = 3_000_000

# SHA-256 of the checker's key, which is 32 random bytes kept only on the checker's computer. The key can't be worked out
# from this, so it can be public. To change the key, run `python -m jobalert setup-page` there and put the new value here.
CHECKER_KEY_SHA256 = "7b84c3cbe683134530492a692cf150be41a8badea4bd1121c814fc59fd77d10a"

SETTINGS = ("sites", "keywords", "times", "send_to")
UNSUPPORTED = re.compile(r"(^|\.)(seek|linkedin|indeed)\.")

SCHEMA = """
CREATE TABLE IF NOT EXISTS store(name TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, seen INTEGER);
CREATE TABLE IF NOT EXISTS wrong(visitor TEXT, at INTEGER);
CREATE TABLE IF NOT EXISTS marks(job TEXT PRIMARY KEY, mark TEXT);
CREATE TABLE IF NOT EXISTS answers(url TEXT PRIMARY KEY, answer TEXT);
CREATE TABLE IF NOT EXISTS visits(at INTEGER, path TEXT, agent TEXT);
CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, data TEXT, at INTEGER, result TEXT);
"""


def random_token(size=32):
    return base64.urlsafe_b64encode(os.urandom(size)).decode().rstrip("=")


# --- storage ---

def database():
    os.makedirs(FOLDER, mode=0o700, exist_ok=True)
    db = sqlite3.connect(os.path.join(FOLDER, "job_alerts.sqlite3"), timeout=10, isolation_level=None)
    db.executescript(SCHEMA)
    return closing(db)


def get(db, name, default=None):
    row = db.execute("SELECT value FROM store WHERE name=?", (name,)).fetchone()
    return json.loads(row[0]) if row else default


def put(db, name, value):
    db.execute("INSERT INTO store VALUES(?,?) ON CONFLICT(name) DO UPDATE SET value=excluded.value", (name, json.dumps(value)))


def hash_passcode(passcode, salt):
    """The checker makes the hash in the same way when it sets a passcode."""
    return hashlib.pbkdf2_hmac("sha256", passcode.encode(), bytes.fromhex(salt), 300_000).hex()


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


# --- answering ---

SECURITY = {
    "Cache-Control": "no-store", "X-Robots-Tag": "noindex, nofollow", "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer", "X-Frame-Options": "DENY",
}


def answer(data, status=200, **headers):
    return HTTPResponse(json.dumps(data), status, {**SECURITY, "Content-Type": "application/json", **headers})


def problem(message, status=400):
    return answer({"error": message}, status)


def body():
    """The JSON object sent with this request, or None. Asking for JSON also stops forms on other sites from posting here."""
    if request.content_type.split(";")[0] != "application/json" or request.content_length > MAX_BODY:
        return None
    try:
        data = json.loads(request.body.read(MAX_BODY).decode("utf-8"))
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def cookie(token, age=COOKIE_AGE):
    return {"Set-Cookie": f"{COOKIE}={token}; Max-Age={age}; Path={PREFIX}; Secure; HttpOnly; SameSite=Strict"}


def guarded(check):
    """Run a handler only if `check` accepts the request. A fault here must never affect the rest of the website."""
    def wrap(handler):
        def run():
            try:
                with database() as db:
                    if check and not check(db):
                        return problem("Please enter the passcode.", 401)
                    return handler(db)
            except HTTPResponse:
                raise
            except Exception as e:
                print(f"job_alerts: {type(e).__name__}: {e}")
                return problem("Something went wrong. Please try again.", 500)
        return run
    return wrap


def signed_in(db):
    token = request.get_cookie(COOKIE)
    return bool(token) and db.execute(
        "UPDATE sessions SET seen=? WHERE token=?", (int(time.time()), digest(token))).rowcount == 1


def is_checker(db):
    kind, _, key = request.get_header("Authorization", "").partition(" ")
    return kind == "Bearer" and hmac.compare_digest(digest(key), CHECKER_KEY_SHA256)


# --- checking what is typed in ---

class Invalid(ValueError):
    pass


def valid_link(url):
    """The checker applies the same rules again before it opens anything."""
    url = str(url or "").strip()
    if url and "://" not in url:
        url = "https://" + url
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower().rstrip(".")
    except ValueError:
        raise Invalid("That doesn't look like a web link.")
    if parts.scheme not in ("http", "https") or not host or re.search(r"\s", url) or len(url) > 1000:
        raise Invalid("That doesn't look like a web link.")
    if "." not in host or ":" in host or host.rsplit(".", 1)[1][0].isdigit() or host.endswith(
            (".local", ".localhost", ".internal", ".lan", ".home", ".arpa")):
        raise Invalid("Only public websites can be checked.")
    if UNSUPPORTED.search(host):
        raise Invalid("This site doesn't allow automatic checks. Please use its own email alerts.")
    return url


def words(value, limit=50):
    if not isinstance(value, list) or len(value) > limit or not all(isinstance(v, str) for v in value):
        raise Invalid("That list can't be saved.")
    kept = {}
    for v in value:
        v = " ".join(v.split())
        if len(v) > 100:
            raise Invalid("That's too long.")
        if v:
            kept.setdefault(v.lower(), v)
    return list(kept.values())


def valid_settings(data):
    """Check whichever settings were sent, and return them ready to save."""
    out = {}
    if "keywords" in data:
        out["keywords"] = words(data["keywords"])
    if "times" in data:
        out["times"] = sorted(set(words(data["times"], 24)))
        if not all(re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", t) for t in out["times"]):
            raise Invalid("That isn't a time.")
    if "send_to" in data:
        out["send_to"] = str(data["send_to"] or "").strip()
        if not re.fullmatch(r"[^@\s,;<>]+@[^@\s,;<>]+\.[^@\s,;<>]+", out["send_to"]) or len(out["send_to"]) > 200:
            raise Invalid("That doesn't look like an email address.")
    if "sites" in data:
        if not isinstance(data["sites"], list) or len(data["sites"]) > 60:
            raise Invalid("That list can't be saved.")
        sites = {}
        for s in data["sites"]:
            if not isinstance(s, dict):
                raise Invalid("That list can't be saved.")
            url = valid_link(s.get("url"))
            name = " ".join(str(s.get("name") or "").split())[:80] or urlsplit(url).hostname.replace("www.", "", 1)
            sites.setdefault(url, {"name": name, "url": url})
        out["sites"] = list(sites.values())
    return out


def saved_settings(db):
    """Only the settings this page has, so that any left from an earlier version have no effect."""
    return {k: v for k, v in get(db, "settings", {}).items() if k in SETTINGS}


def save_settings(db, changes):
    settings = {**saved_settings(db), **changes}
    put(db, "settings", settings)
    put(db, "version", get(db, "version", 0) + 1)
    return settings


# --- the page ---

@route(PREFIX)
@route(PREFIX + "/")
def page():
    try:
        with open(PAGE, encoding="utf-8") as f:
            text = f.read()
    except OSError:
        return problem("The page is missing.", 500)
    nonce = random_token(16)
    policy = (f"default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; connect-src 'self'; "
              "img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
    return HTTPResponse(text.replace("NONCE", nonce), 200, {
        **SECURITY, "Content-Type": "text/html; charset=utf-8", "Content-Security-Policy": policy})


@route(PREFIX + "/api/sign-in", method="POST")
@guarded(None)
def sign_in(db):
    data, now = body(), int(time.time())
    if data is None:
        return problem("Please enter the passcode.")
    visitor = digest(request.environ.get("HTTP_X_REAL_IP") or request.environ.get("REMOTE_ADDR") or "")
    db.execute("DELETE FROM wrong WHERE at < ?", (now - max(WRONG_PER_VISITOR[1], WRONG_IN_TOTAL[1]),))
    # Counted before checking, in one transaction, so that many guesses at once cannot slip past the limit.
    db.execute("BEGIN IMMEDIATE")
    mine = db.execute("SELECT COUNT(*) FROM wrong WHERE visitor=? AND at>?", (visitor, now - WRONG_PER_VISITOR[1])).fetchone()[0]
    total = db.execute("SELECT COUNT(*) FROM wrong WHERE at>?", (now - WRONG_IN_TOTAL[1],)).fetchone()[0]
    if mine >= WRONG_PER_VISITOR[0] or total >= WRONG_IN_TOTAL[0]:
        db.execute("COMMIT")
        return problem("Too many wrong tries. Please wait a while and try again.", 429)
    attempt = db.execute("INSERT INTO wrong VALUES(?,?)", (visitor, now)).lastrowid
    db.execute("COMMIT")
    saved = get(db, "passcode")
    given = re.sub(r"\D", "", str(data.get("passcode") or ""))
    if not saved or not hmac.compare_digest(hash_passcode(given, saved["salt"]), saved["hash"]):
        return problem("That passcode isn't right. Please check it and try again.", 403)
    db.execute("DELETE FROM wrong WHERE rowid=?", (attempt,))
    token = random_token(32)
    db.execute("INSERT INTO sessions VALUES(?,?)", (digest(token), now))
    return answer({"ok": True}, **cookie(token))


@route(PREFIX + "/api/sign-out", method="POST")
@guarded(signed_in)
def sign_out(db):
    db.execute("DELETE FROM sessions WHERE token=?", (digest(request.get_cookie(COOKIE)),))
    return answer({"ok": True}, **cookie("", 0))


@route(PREFIX + "/api/state")
@guarded(signed_in)
def state(db):
    return answer({
        "settings": saved_settings(db),
        "report": get(db, "report", {}),
        "contact": get(db, "contact"),
        "now": int(time.time()),
        "marks": dict(db.execute("SELECT job, mark FROM marks")),
        "answers": dict(db.execute("SELECT url, answer FROM answers")),
        "test": last_test(db),
    }, **cookie(request.get_cookie(COOKIE)))


def last_test(db):
    row = db.execute("SELECT id, at, result FROM requests WHERE kind='test' ORDER BY id DESC LIMIT 1").fetchone()
    return {"id": row[0], "at": row[1], "result": json.loads(row[2]) if row[2] else None} if row else None


@route(PREFIX + "/api/settings", method="POST")
@guarded(signed_in)
def change_settings(db):
    try:
        changes = valid_settings(body() or {})
    except Invalid as e:
        return problem(str(e))
    if not changes:
        return problem("Nothing to save.")
    return answer({"settings": save_settings(db, changes)})


@route(PREFIX + "/api/mark", method="POST")
@guarded(signed_in)
def mark(db):
    data = body() or {}
    job, value = str(data.get("job") or "")[:64], data.get("mark")
    if not job or value not in ("saved", "hidden", None):
        return problem("That can't be saved.")
    db.execute("DELETE FROM marks WHERE job=?", (job,))
    if value:
        db.execute("INSERT INTO marks VALUES(?,?)", (job, value))
    return answer({"ok": True})


@route(PREFIX + "/api/looks-right", method="POST")
@guarded(signed_in)
def looks_right(db):
    data = body() or {}
    url, value = str(data.get("url") or ""), data.get("answer")
    if value not in ("yes", "no") or url not in [s["url"] for s in get(db, "settings", {}).get("sites", [])]:
        return problem("That can't be saved.")
    db.execute("INSERT INTO answers VALUES(?,?) ON CONFLICT(url) DO UPDATE SET answer=excluded.answer", (url, value))
    if value == "no":
        ask(db, "wrong_result", {"url": url})
    return answer({"ok": True})


@route(PREFIX + "/api/test", method="POST")
@guarded(signed_in)
def test_alert(db):
    waiting = last_test(db)
    if not waiting or waiting["result"] or waiting["at"] < time.time() - 600:
        ask(db, "test", {})
    return answer({"test": last_test(db)})


def ask(db, kind, data):
    db.execute("INSERT INTO requests(kind, data, at) VALUES(?,?,?)", (kind, json.dumps(data), int(time.time())))
    db.execute("DELETE FROM requests WHERE id <= (SELECT MAX(id) FROM requests) - 200")


# --- the checker ---

@route(PREFIX + "/api/checker", method="POST")
@guarded(is_checker)
def checker(db):
    """The checker calls this about once a minute. It may send a new report, and results of what it was asked to do."""
    data = body()
    if data is None:
        return problem("Expected JSON.")
    put(db, "contact", int(time.time()))
    if "passcode" in data:
        new = data["passcode"] if isinstance(data["passcode"], dict) else {}
        if not all(re.fullmatch(r"[0-9a-f]{%d}" % size, str(new.get(name))) for name, size in (("salt", 32), ("hash", 64))):
            return problem("That passcode can't be used.")
        put(db, "passcode", {"salt": new["salt"], "hash": new["hash"]})
        db.execute("DELETE FROM sessions")  # a new passcode signs out every browser
        db.execute("DELETE FROM wrong")
    if isinstance(data.get("report"), dict):
        put(db, "report", data["report"])
    for done in data.get("done") or []:
        db.execute("UPDATE requests SET result=? WHERE id=?", (json.dumps(done.get("result") or {}), done.get("id")))
    if not get(db, "version", 0) and isinstance(data.get("settings"), dict):
        save_settings(db, valid_settings(data["settings"]))  # start from what the checker already uses
    # The version shows what the change was based on, so that it can't undo one made on the page in the meantime.
    if isinstance(data.get("change"), dict) and data.get("version") == get(db, "version", 0):
        save_settings(db, valid_settings(data["change"]))
        if data.get("clear"):  # start again as if nobody had used the page
            for table in ("marks", "answers", "requests", "visits"):
                db.execute(f"DELETE FROM {table}")
            put(db, "report", {})
    extra = {}
    if isinstance(data.get("test_jobs"), list):
        put(db, "test_jobs", [{k: str(j.get(k) or "")[:5000] for k in ("title", "text")} for j in data["test_jobs"][:200]])
        if not data["test_jobs"]:
            db.execute("DELETE FROM visits")  # the test is over
    if data.get("want_test"):
        extra = {"test_jobs": get(db, "test_jobs", []), "visits": db.execute("SELECT at, path, agent FROM visits ORDER BY rowid").fetchall()}
    asked = [{"id": i, "kind": k, "data": json.loads(d)} for i, k, d in db.execute(
        "SELECT id, kind, data FROM requests WHERE result IS NULL AND at > ? ORDER BY id", (int(time.time()) - 2 * 86400,))]
    return answer({"version": get(db, "version", 0), "settings": saved_settings(db), "asked": asked, **extra})


# --- a public list of pretend jobs, for trying the checker out ---
# It exists only while the checker has given it some jobs, and it keeps a record of its visits to compare with the checker's.

TEST_PAGE = PREFIX + "/test-jobs"
PER_PAGE = 5
# About as much text as a real site has around its jobs, because the checker treats a nearly empty page as one that failed to load.
TEST_FOOTER = """<footer><p>This list is for checking that new jobs are noticed. It has a few pages, with the newest jobs first, and each
job has a page to itself. Jobs are added from time to time, and the whole list goes away when the test is over.</p><p>Nothing
here can be applied for, and there is no company behind it. If you came here looking for work, please try the careers page
of the company you have in mind instead.</p></footer>"""


def test_answer(db, title, content):
    db.execute("INSERT INTO visits VALUES(?,?,?)", (
        int(time.time()), request.path + ("?" + request.query_string if request.query_string else ""),
        request.get_header("User-Agent", "")[:200]))
    db.execute("DELETE FROM visits WHERE rowid <= (SELECT MAX(rowid) FROM visits) - 1000")
    return HTTPResponse(
        f'<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>{html.escape(title)}</title>'
        '<meta name="viewport" content="width=device-width"></head><body><header><p>This page is a test. None of these jobs are real.</p></header>'
        f"<main><h1>{html.escape(title)}</h1>{content}</main>{TEST_FOOTER}</body></html>",
        200, {**SECURITY, "Content-Type": "text/html; charset=utf-8", "Content-Security-Policy": "default-src 'none'"})


@route(TEST_PAGE)
@guarded(None)
def test_list(db):
    jobs = list(enumerate(get(db, "test_jobs", []), 1))[::-1]  # newest first
    if not jobs:
        return problem("There is no test at the moment.", 404)
    number = request.query.get("page", "1")
    number = int(number) if re.fullmatch(r"[1-9]\d?", number) else 1
    shown = jobs[(number - 1) * PER_PAGE:number * PER_PAGE]
    content = "<ul>" + "".join(f'<li><a href="{TEST_PAGE}/{i}">{html.escape(j["title"])}</a></li>' for i, j in shown) + "</ul>"
    if number * PER_PAGE < len(jobs):
        content += f'<nav><a href="{TEST_PAGE}?page={number + 1}">Next page</a></nav>'
    return test_answer(db, "Test jobs", content)


@route(TEST_PAGE + "/<number:int>")
def test_job(number):
    @guarded(None)
    def show(db):
        jobs = get(db, "test_jobs", [])
        if not 1 <= number <= len(jobs):
            return problem("There is no such test job.", 404)
        job = jobs[number - 1]
        return test_answer(db, job["title"], f'<p>{html.escape(job["text"])}</p>')
    return show()

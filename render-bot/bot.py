"""
Hermes Render Bot — cloud-hosted Telegram bot for pure-API commands.

Runs 24/7 on Render (Background Worker), independent of the laptop.
Handles ONLY commands that need no browser/GUI:
  - Keka clock in/out/leave (HTTP API)
  - push notebook / push notebook | <message>  (Databricks export -> GitHub)
  - create pr / create pr | <title>
  - help / stop

Anything else (linkedin check, spark check, free-form databricks web tasks)
gets queued as a ticket file committed into queue/pending/ in THIS repo via
the GitHub Contents API, for the laptop-side Hermes cron job to pick up
next time it's online. The laptop polls this repo's queue/pending folder
in addition to its local hermes_queue/pending.

All secrets come from environment variables (set in the Render dashboard),
never hardcoded.
"""
import base64
import json
import os
import time
import uuid
from datetime import datetime

import requests

TELEGRAM_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip()
KEKA_BASE_URL = os.environ.get("KEKA_BASE_URL", "https://diggibyte.keka.com").strip()
KEKA_TOKEN = os.environ.get("KEKA_TOKEN", "").strip()
KEKA_COOKIE = os.environ.get("KEKA_COOKIE", "").strip()

GITHUB_TOKEN = os.environ["GITHUB_TOKEN"].strip()
GITHUB_REPO = os.environ.get("GITHUB_REPO", "Mourya-s/Hermes-Automation-analysis").strip()
GITHUB_BASE_BRANCH = os.environ.get("GITHUB_BASE_BRANCH", "main").strip()

DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST", "https://dbc-9f188717-6180.cloud.databricks.com").strip()
DATABRICKS_TOKEN = os.environ.get("DATABRICKS_TOKEN", "").strip()
DEFAULT_NOTEBOOK_PATH = os.environ.get(
    "DEFAULT_NOTEBOOK_PATH", "/Users/mourya04off@gmail.com/E-Commerce Medallion Pipeline"
)
DEFAULT_NOTEBOOK_REPO_PATH = os.environ.get(
    "DEFAULT_NOTEBOOK_REPO_PATH", "notebooks/E-Commerce Medallion Pipeline.py"
)

TG_API = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"
GH_API = "https://api.github.com"
GH_H = {"Authorization": f"token {GITHUB_TOKEN}", "Accept": "application/vnd.github+json"}

JOB_HEALTH_JOB_ID = int(os.environ.get("JOB_HEALTH_JOB_ID", "698128113020886"))
JOB_HEALTH_CATALOG = os.environ.get("JOB_HEALTH_CATALOG", "hermes")

HELP_TEXT = """Hermes cloud bot (Render) — pure-API commands, no laptop needed:
  clock in / clockin / ci
  clock out / clockout / co
  leave <reason>
  push notebook
  push notebook | <custom commit message>
  create pr
  create pr | <custom PR title>
  job health      - Databricks job run history + table row counts (read-only)
  stop            - (no-op here; cloud bot has nothing to stop)
  help            - this menu

Anything else (linkedin check, spark check, free-form Databricks-web tasks) is NOT
available from this cloud bot — run those directly on your laptop (Harnessed-Worker
box or local Hermes chat) when it's on."""


def send_message(chat_id, text):
    try:
        r = requests.post(f"{TG_API}/sendMessage", json={"chat_id": chat_id, "text": text[:4000]}, timeout=15)
        if r.status_code != 200:
            print(f"send_message HTTP {r.status_code}: {r.text[:300]}")
    except Exception as e:
        print("send_message failed:", e)


# ---------- Keka ----------
KEKA_CLOCK_URL = f"{KEKA_BASE_URL}/k/attendance/api/mytime/attendance/webclockin"


def keka_headers():
    return {
        "Authorization": f"Bearer {KEKA_TOKEN}",
        "Content-Type": "application/json; charset=UTF-8",
        "Accept": "application/json, text/plain, */*",
        "Origin": KEKA_BASE_URL,
        "Referer": f"{KEKA_BASE_URL}/",
        "x-requested-with": "XMLHttpRequest",
        "Cookie": KEKA_COOKIE,
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0",
    }


def keka_clock(action):
    # action: "in" or "out"
    if not KEKA_TOKEN:
        return "No Keka token configured on the cloud bot (expected - set KEKA_TOKEN/KEKA_COOKIE env vars if you want this to work here)."
    punch_status = 0 if action == "in" else 1  # 0 = was clocked out (clock-in), 1 = was clocked in (clock-out)
    payload = {
        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        "attendanceLogSource": 1,
        "locationAddress": None,
        "manualClockinType": 1,
        "note": "",
        "originalPunchStatus": punch_status,
    }
    try:
        r = requests.post(KEKA_CLOCK_URL, headers=keka_headers(), json=payload, timeout=20)
        if r.status_code == 200:
            return f"Clocked {action} successfully."
        if r.status_code == 401:
            return "Keka token expired (401) - update KEKA_TOKEN/KEKA_COOKIE env vars on Render."
        return f"Keka clock-{action} failed (HTTP {r.status_code}). Check Render logs for details - not echoing the response body here for safety."
    except Exception as e:
        return f"Keka clock-{action} error: {e}"


def keka_leave(reason):
    return (f"Leave request noted: '{reason}'. (Hook this up to the real Keka leave "
            f"endpoint + token the same way hermes_keka_api.py does locally if you "
            f"want this fully automated from the cloud bot too.)")


# ---------- Databricks job health (read-only, stateless) ----------
def dbx_get(path, **params):
    h = {"Authorization": f"Bearer {DATABRICKS_TOKEN}"}
    return requests.get(f"{DATABRICKS_HOST}{path}", headers=h, params=params, timeout=30)


def dbx_post(path, body):
    h = {"Authorization": f"Bearer {DATABRICKS_TOKEN}"}
    return requests.post(f"{DATABRICKS_HOST}{path}", headers=h, json=body, timeout=30)


def job_health():
    if not DATABRICKS_TOKEN:
        return "No Databricks token configured on the cloud bot."

    lines = []

    # 1. Job config
    r = dbx_get("/api/2.2/jobs/get", job_id=JOB_HEALTH_JOB_ID)
    if r.status_code != 200:
        return f"Job health failed (HTTP {r.status_code}) fetching job config."
    job = r.json()
    cfg = job.get("settings", {})
    name = cfg.get("name", "unknown")
    compute = cfg.get("job_clusters") or cfg.get("compute") or []
    compute_str = "serverless" if not compute else f"{len(compute)} cluster(s)"

    # 2. Run history (last 10)
    rr = dbx_get("/api/2.2/jobs/runs/list", job_id=JOB_HEALTH_JOB_ID, limit=10)
    runs = rr.json().get("runs", []) if rr.status_code == 200 else []

    durations, icons = [], []
    for run in runs:
        st = run.get("status", {}) or {}
        code = (st.get("termination_details") or {}).get("code", st.get("state", "?"))
        dur = (run.get("run_duration") or 0) / 1000
        icon = "OK" if code == "SUCCESS" else ("RUN" if code in ("", "RUNNING", "PENDING") else "FAIL")
        icons.append(icon)
        if dur > 0:
            durations.append(dur)

    success_count = icons.count("OK")
    success_rate = (success_count / len(icons) * 100) if icons else 0
    avg_dur = sum(durations) / len(durations) if durations else 0

    lines.append(f"JOB HEALTH - {name}")
    lines.append(f"Compute: {compute_str}")
    lines.append(f"Last {len(icons)} runs: {' '.join(icons) or 'no runs'}")
    lines.append(f"Success rate: {success_rate:.0f}%  |  Avg duration: {avg_dur:.0f}s")
    lines.append("")

    # 3. Current table row counts (no delta - stateless, just a live snapshot)
    wh_r = dbx_get("/api/2.0/sql/warehouses")
    warehouses = wh_r.json().get("warehouses", []) if wh_r.status_code == 200 else []
    wh = next((w for w in warehouses if w.get("state") == "RUNNING"), None) or (warehouses[0] if warehouses else None)

    if wh:
        wh_id = wh["id"]
        tables_to_check = {
            "bronze": ["customers", "orders", "order_items", "products"],
            "silver": ["customers", "orders", "order_items", "products"],
            "gold": ["dim_customers", "dim_products", "fact_orders", "fact_order_items"],
        }
        lines.append("Table row counts (live snapshot, no delta):")
        for schema, tbls in tables_to_check.items():
            for tbl in tbls:
                full = f"{JOB_HEALTH_CATALOG}.{schema}.{tbl}"
                try:
                    q = dbx_post("/api/2.0/sql/statements", {
                        "warehouse_id": wh_id,
                        "statement": f"SELECT COUNT(*) as cnt FROM {full}",
                        "wait_timeout": "20s",
                    })
                    row = (q.json().get("result", {}).get("data_array") or [[None]])[0]
                    cnt = int(row[0]) if row and row[0] else 0
                    lines.append(f"  {schema}.{tbl}: {cnt}")
                except Exception as e:
                    lines.append(f"  {schema}.{tbl}: error ({e})")
    else:
        lines.append("No SQL warehouse running - skipping table row counts.")

    return "\n".join(lines)


# ---------- GitHub push/PR ----------
def github_push(commit_message, notebook_path=None, branch_name=None):
    notebook_path = notebook_path or DEFAULT_NOTEBOOK_PATH
    dbx_h = {"Authorization": f"Bearer {DATABRICKS_TOKEN}"}
    r = requests.get(f"{DATABRICKS_HOST}/api/2.0/workspace/export", headers=dbx_h,
                      params={"path": notebook_path, "format": "SOURCE"}, timeout=30)
    r.raise_for_status()
    source = base64.b64decode(r.json()["content"]).decode("utf-8")

    notebook_name = notebook_path.rstrip("/").split("/")[-1]
    repo_path = DEFAULT_NOTEBOOK_REPO_PATH if notebook_path == DEFAULT_NOTEBOOK_PATH \
        else f"notebooks/{notebook_name}.py"

    if not branch_name:
        import re
        slug = re.sub(r"[^a-zA-Z0-9]+", "-", notebook_name.strip().lower()).strip("-") or "notebook"
        branch_name = f"notebook/{slug}"

    if not commit_message:
        commit_message = f"Update {notebook_name} from Databricks ({datetime.now():%Y-%m-%d %H:%M})"

    r = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/git/ref/heads/{branch_name}", headers=GH_H)
    branch_existed = r.status_code == 200
    if not branch_existed:
        r_base = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/git/ref/heads/{GITHUB_BASE_BRANCH}", headers=GH_H)
        r_base.raise_for_status()
        base_sha = r_base.json()["object"]["sha"]
        requests.post(f"{GH_API}/repos/{GITHUB_REPO}/git/refs", headers=GH_H, json={
            "ref": f"refs/heads/{branch_name}", "sha": base_sha
        }).raise_for_status()

    r_existing = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/contents/{repo_path}", headers=GH_H,
                               params={"ref": branch_name})
    existing_sha = r_existing.json().get("sha") if r_existing.status_code == 200 else None

    body = {"message": commit_message, "content": base64.b64encode(source.encode()).decode(), "branch": branch_name}
    if existing_sha:
        body["sha"] = existing_sha

    r_put = requests.put(f"{GH_API}/repos/{GITHUB_REPO}/contents/{repo_path}", headers=GH_H, json=body)
    r_put.raise_for_status()

    # remember the last branch for `create pr` in a tiny state file in the repo queue
    put_queue_file("state/last_branch.json", json.dumps({"branch": branch_name}), "update last-pushed branch")

    return (f"Pushed to branch '{branch_name}' ({'new' if not branch_existed else 'existing'} branch).\n"
            f"File: {repo_path}\nCompare: https://github.com/{GITHUB_REPO}/compare/{GITHUB_BASE_BRANCH}...{branch_name}")


def github_create_pr(branch_name=None, title=None, body=None):
    if not branch_name:
        r = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/contents/state/last_branch.json", headers=GH_H,
                          params={"ref": GITHUB_BASE_BRANCH})
        if r.status_code != 200:
            return "No branch given and no previous push found. Push something first, or pass a branch name."
        content = base64.b64decode(r.json()["content"]).decode()
        branch_name = json.loads(content)["branch"]

    title = title or f"Update from {branch_name}"
    body = body or "Pushed via Hermes Render bot (Databricks export + GitHub REST API)."

    r = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/pulls", headers=GH_H,
                      params={"head": f"{GITHUB_REPO.split('/')[0]}:{branch_name}", "state": "open"})
    existing = r.json() if r.status_code == 200 else []
    if existing:
        pr = existing[0]
        return f"PR already open: #{pr['number']} {pr['html_url']}"

    r = requests.post(f"{GH_API}/repos/{GITHUB_REPO}/pulls", headers=GH_H, json={
        "title": title, "head": branch_name, "base": GITHUB_BASE_BRANCH, "body": body
    })
    if r.status_code == 201:
        pr = r.json()
        return f"PR #{pr['number']} created: {pr['html_url']}"
    return f"Failed ({r.status_code}): {r.text[:400]}"


# ---------- Shared queue (repo-backed, for laptop-only tickets) ----------
def put_queue_file(path, content, message):
    r_existing = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/contents/{path}", headers=GH_H,
                               params={"ref": GITHUB_BASE_BRANCH})
    body = {"message": message, "content": base64.b64encode(content.encode()).decode(),
            "branch": GITHUB_BASE_BRANCH}
    if r_existing.status_code == 200:
        body["sha"] = r_existing.json()["sha"]
    requests.put(f"{GH_API}/repos/{GITHUB_REPO}/contents/{path}", headers=GH_H, json=body)


# ---------- Command handling ----------
def handle_command(chat_id, user_name, text):
    cmd = text.strip().lower()

    if cmd in ("help", "/help", "/start"):
        send_message(chat_id, HELP_TEXT)
        return

    if cmd in ("whoami", "my id", "/whoami"):
        send_message(chat_id, f"Your Telegram chat_id (== user id for DMs): {chat_id}")
        return

    if cmd in ("clock in", "clockin", "ci"):
        send_message(chat_id, keka_clock("in"))
        return
    if cmd in ("clock out", "clockout", "co"):
        send_message(chat_id, keka_clock("out"))
        return
    if cmd.startswith("leave "):
        send_message(chat_id, keka_leave(text[len("leave "):].strip()))
        return

    if cmd in ("stop", "stop it", "cancel", "cancel it", "stop ticket", "stop process"):
        send_message(chat_id, "Nothing to stop from the cloud bot — it doesn't queue or run long tasks. "
                               "If something's running on your laptop, use 'stop' there directly.")
        return

    if cmd.startswith("push notebook"):
        rest = text.strip()[len("push notebook"):].strip()
        custom_msg = rest[1:].strip() if rest.startswith("|") else None
        send_message(chat_id, "Pushing notebook to GitHub...")
        try:
            send_message(chat_id, github_push(custom_msg))
        except Exception as e:
            send_message(chat_id, f"Push failed: {e}")
        return

    if cmd.startswith("create pr"):
        rest = text.strip()[len("create pr"):].strip()
        custom_title = rest[1:].strip() if rest.startswith("|") else None
        send_message(chat_id, "Creating PR...")
        try:
            send_message(chat_id, github_create_pr(title=custom_title))
        except Exception as e:
            send_message(chat_id, f"PR creation failed: {e}")
        return

    # Anything else needs a real browser/laptop — be honest, no silent queueing.
    if cmd in ("check linkedin", "check post", "linkedin", "spark check", "spark analysis", "check spark", "spark"):
        send_message(chat_id, "This needs your laptop (browser automation) — not available from the cloud bot. "
                               "Run it locally via the Harnessed-Worker box or local Hermes chat when your laptop is on.")
        return

    # Free-form -> be honest, this prototype only demonstrates pure-API commands
    send_message(chat_id, "This cloud bot only handles pure-API commands right now: clock in/out, leave, "
                           "push notebook, create pr, stop, help. Anything else needs your laptop directly.")


# ---------- Webhook mode (Flask) — for Render's free Web Service tier ----------
from flask import Flask, request, jsonify

app = Flask(__name__)


@app.get("/")
def health():
    # Hit by UptimeRobot (or similar) every few minutes to keep the free
    # Render instance from spinning down after 15 min of inactivity.
    return jsonify({"status": "ok", "service": "hermes-render-bot", "time": datetime.now().isoformat()})


@app.get("/debug-telegram-check")
def debug_telegram_check():
    # Temporary diagnostic endpoint - shows exactly what Telegram's getMe says
    # about this bot token, without ever echoing the token itself.
    try:
        r = requests.get(f"{TG_API}/getMe", timeout=15)
        return jsonify({"status_code": r.status_code, "body": r.json()})
    except Exception as e:
        return jsonify({"error": str(e)})


LAST_SEEN = {"chat_id": None, "user_name": None, "text": None}


@app.get("/debug-last-chat-id")
def debug_last_chat_id():
    return jsonify(LAST_SEEN)


@app.post("/webhook")
def webhook():
    update = request.get_json(force=True, silent=True) or {}
    msg = update.get("message")
    if msg and "text" in msg:
        chat_id = msg["chat"]["id"]
        user_name = msg["from"].get("first_name", "")
        text = msg["text"]
        LAST_SEEN["chat_id"] = chat_id
        LAST_SEEN["user_name"] = user_name
        LAST_SEEN["text"] = text
        print(f"[{user_name}] {text}")
        try:
            handle_command(chat_id, user_name, text)
        except Exception as e:
            send_message(chat_id, f"Error handling command: {e}")
    return jsonify({"ok": True})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    print(f"Hermes Render bot (webhook mode) starting on port {port}")
    app.run(host="0.0.0.0", port=port)

"""
Hermes Render Bot — cloud-hosted Telegram bot (hybrid architecture).

Pure-API commands run entirely on Render, no laptop needed:
  - Keka clock in/out/leave (HTTP API)
  - push notebook / push notebook | <message>  (Databricks export -> GitHub)
  - create pr / create pr | <title>
  - job health (Databricks Jobs API + SQL Warehouse, read-only)
  - help / whoami / stop

Anything else is an "instruction" forwarded LIVE over a WebSocket to a local
bridge script running on the laptop (hermes_ws_bridge.py), which triggers a
fresh `hermes chat -q "<instruction>"` and replies to Telegram directly once
done. No queue files, no polling, no cron: if the laptop's bridge isn't
connected right now, the user gets an immediate "offline" reply instead.

All secrets come from environment variables (set in the Render dashboard).
"""
import base64
import json
import os
import re
from datetime import datetime

import requests
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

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

JOB_HEALTH_JOB_ID = int(os.environ.get("JOB_HEALTH_JOB_ID", "698128113020886"))
JOB_HEALTH_CATALOG = os.environ.get("JOB_HEALTH_CATALOG", "hermes")

WS_SHARED_SECRET = os.environ.get("WS_SHARED_SECRET", "").strip()
AUTHORIZED_CHAT_ID = os.environ.get("AUTHORIZED_CHAT_ID", "").strip()  # empty = allow all (not locked down yet)

TG_API = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"
GH_API = "https://api.github.com"
GH_H = {"Authorization": f"token {GITHUB_TOKEN}", "Accept": "application/vnd.github+json"}

HELP_TEXT = """Hermes cloud bot (Render) - hybrid mode:

Pure-API (always available, no laptop needed):
  clock in / clockin / ci
  clock out / clockout / co
  leave <reason>
  push notebook
  push notebook | <custom commit message>
  create pr
  create pr | <custom PR title>
  job health      - Databricks job run history + table row counts (read-only)
  whoami          - your Telegram chat_id
  stop            - (no-op here; cloud bot has nothing to queue/stop)
  help            - this menu

Add " OBSDN" to the end of ANY request to route it to your laptop and save the
result to Obsidian, same as the local scripts always have - e.g.
"job health OBSDN", "spark check OBSDN", "table health OBSDN", "review notebook
X OBSDN". Skips the confirmation prompt (it's an explicit, known-safe signal).

Anything else is forwarded LIVE to your laptop (if its bridge is connected) and
runs there via a fresh Hermes agent session, after you confirm with 'yes'. If
your laptop isn't connected right now, you'll get an immediate "offline" reply
instead - nothing gets queued."""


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
    if not KEKA_TOKEN:
        return "No Keka token configured on the cloud bot."
    punch_status = 0 if action == "in" else 1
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
        return f"Keka clock-{action} failed (HTTP {r.status_code}). Not echoing response body for safety."
    except Exception as e:
        return f"Keka clock-{action} error: {e}"


def keka_leave(reason):
    return (f"Leave request noted: '{reason}'. (Hook this up to the real Keka leave "
            f"endpoint the same way hermes_keka_api.py does locally if you want this "
            f"fully automated from the cloud bot too.)")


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
    r = dbx_get("/api/2.2/jobs/get", job_id=JOB_HEALTH_JOB_ID)
    if r.status_code != 200:
        return f"Job health failed (HTTP {r.status_code}) fetching job config."
    job = r.json()
    cfg = job.get("settings", {})
    name = cfg.get("name", "unknown")
    compute = cfg.get("job_clusters") or cfg.get("compute") or []
    compute_str = "serverless" if not compute else f"{len(compute)} cluster(s)"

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
def put_queue_file(path, content, message):
    r_existing = requests.get(f"{GH_API}/repos/{GITHUB_REPO}/contents/{path}", headers=GH_H,
                               params={"ref": GITHUB_BASE_BRANCH})
    body = {"message": message, "content": base64.b64encode(content.encode()).decode(),
            "branch": GITHUB_BASE_BRANCH}
    if r_existing.status_code == 200:
        body["sha"] = r_existing.json()["sha"]
    requests.put(f"{GH_API}/repos/{GITHUB_REPO}/contents/{path}", headers=GH_H, json=body)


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


# ---------- Hybrid WebSocket bridge state ----------
CONNECTED_WS = None  # the laptop bridge's live WebSocket, or None if offline
PENDING_CONFIRM = {}  # chat_id -> instruction text awaiting "yes"

SENSITIVE_HINT = (
    "This will run on your laptop with full tool access (files, browser, terminal).\n"
    "Reply 'yes' to confirm, or anything else to cancel.\n\n"
    "Instruction: {text}"
)


# ---------- Command handling ----------
def handle_pure_api_command(chat_id, user_name, text):
    """Returns True if this was a recognized pure-API command (already handled)."""
    cmd = text.strip().lower()

    if cmd in ("help", "/help", "/start"):
        send_message(chat_id, HELP_TEXT)
        return True

    if cmd in ("whoami", "my id", "/whoami"):
        send_message(chat_id, f"Your Telegram chat_id (== user id for DMs): {chat_id}")
        return True

    if cmd in ("clock in", "clockin", "ci"):
        send_message(chat_id, keka_clock("in"))
        return True
    if cmd in ("clock out", "clockout", "co"):
        send_message(chat_id, keka_clock("out"))
        return True
    if cmd.startswith("leave "):
        send_message(chat_id, keka_leave(text[len("leave "):].strip()))
        return True

    if cmd in ("job health", "databricks health", "job status"):
        send_message(chat_id, "Checking job health...")
        try:
            send_message(chat_id, job_health())
        except Exception as e:
            send_message(chat_id, f"Job health failed: {e}")
        return True

    if cmd in ("stop", "stop it", "cancel", "cancel it", "stop ticket", "stop process"):
        send_message(chat_id, "Nothing to stop from the cloud bot - it doesn't queue or run long tasks. "
                               "If something's running on your laptop, use 'stop' there directly.")
        return True

    if cmd.startswith("push notebook"):
        rest = text.strip()[len("push notebook"):].strip()
        custom_msg = rest[1:].strip() if rest.startswith("|") else None
        send_message(chat_id, "Pushing notebook to GitHub...")
        try:
            send_message(chat_id, github_push(custom_msg))
        except Exception as e:
            send_message(chat_id, f"Push failed: {e}")
        return True

    if cmd.startswith("create pr"):
        rest = text.strip()[len("create pr"):].strip()
        custom_title = rest[1:].strip() if rest.startswith("|") else None
        send_message(chat_id, "Creating PR...")
        try:
            send_message(chat_id, github_create_pr(title=custom_title))
        except Exception as e:
            send_message(chat_id, f"PR creation failed: {e}")
        return True

    return False


async def forward_to_laptop(chat_id, user_name, text):
    global CONNECTED_WS
    if CONNECTED_WS is None:
        send_message(chat_id, "Your laptop is offline right now - this instruction was NOT run or saved anywhere.")
        return
    try:
        await CONNECTED_WS.send_text(json.dumps({"chat_id": chat_id, "user": user_name, "text": text}))
        send_message(chat_id, "Sent to your laptop - running now, I'll reply here when it's done.")
    except Exception as e:
        send_message(chat_id, f"Laptop appears to have just gone offline (send failed: {e}).")
        CONNECTED_WS = None


async def handle_message(chat_id, user_name, text):
    # Authorization gate
    if AUTHORIZED_CHAT_ID and str(chat_id) != AUTHORIZED_CHAT_ID:
        send_message(chat_id, "Not authorized.")
        return

    # Confirmation flow for a pending sensitive (laptop) instruction
    if chat_id in PENDING_CONFIRM:
        pending_text = PENDING_CONFIRM.pop(chat_id)
        if text.strip().lower() == "yes":
            await forward_to_laptop(chat_id, user_name, pending_text)
        else:
            send_message(chat_id, "Cancelled.")
        return

    cmd = text.strip().lower()

    # General rule: any command ending in " obsdn"/" obsidian" is a known-safe
    # laptop-routed request that must save its result to Obsidian - skips the
    # confirmation gate (explicit deliberate suffix, not arbitrary free text).
    # Works for job health, spark check, table health, notebook review, etc.
    OBSDN_SUFFIXES = (" obsdn", " obsidian")
    for suf in OBSDN_SUFFIXES:
        if cmd.endswith(suf):
            base_instruction = text.strip()[: -len(suf)].strip()
            await forward_to_laptop(
                chat_id, user_name,
                f"{base_instruction}. Use the existing local Hermes scripts/automation for this "
                f"(e.g. hermes_databricks_health.py, the Spark UI analyzer, etc. - whichever already "
                f"does this task) so the result is saved to Obsidian the same way it normally is. "
                f"Then reply with a short summary of the results."
            )
            return

    if handle_pure_api_command(chat_id, user_name, text):
        return

    # Anything unrecognized -> treat as a laptop instruction, confirm first
    clean_text = text.strip()
    if clean_text.lower().startswith("ask>") or clean_text.lower().startswith("ask:"):
        clean_text = clean_text[4:].strip()
    PENDING_CONFIRM[chat_id] = clean_text
    send_message(chat_id, SENSITIVE_HINT.format(text=clean_text))


# ---------- FastAPI app ----------
app = FastAPI()


@app.get("/")
def health():
    return JSONResponse({
        "status": "ok", "service": "hermes-render-bot",
        "time": datetime.now().isoformat(),
        "laptop_connected": CONNECTED_WS is not None,
    })


@app.get("/debug-telegram-check")
def debug_telegram_check():
    try:
        r = requests.get(f"{TG_API}/getMe", timeout=15)
        return JSONResponse({"status_code": r.status_code, "body": r.json()})
    except Exception as e:
        return JSONResponse({"error": str(e)})


LAST_SEEN = {"chat_id": None, "user_name": None, "text": None}


@app.get("/debug-last-chat-id")
def debug_last_chat_id():
    return JSONResponse(LAST_SEEN)


@app.get("/debug-env-presence")
def debug_env_presence():
    # Never returns actual values - just whether each secret is set and its length.
    return JSONResponse({
        "TELEGRAM_BOT_TOKEN": len(TELEGRAM_TOKEN),
        "KEKA_TOKEN": len(KEKA_TOKEN),
        "KEKA_COOKIE": len(KEKA_COOKIE),
        "GITHUB_TOKEN": len(GITHUB_TOKEN),
        "DATABRICKS_TOKEN": len(DATABRICKS_TOKEN),
        "WS_SHARED_SECRET": len(WS_SHARED_SECRET),
        "AUTHORIZED_CHAT_ID": AUTHORIZED_CHAT_ID or "(unset - allows all)",
    })


@app.post("/webhook")
async def webhook(request: Request):
    update = await request.json()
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
            await handle_message(chat_id, user_name, text)
        except Exception as e:
            send_message(chat_id, f"Error handling command: {e}")
    return JSONResponse({"ok": True})


@app.websocket("/agent-ws")
async def agent_ws(websocket: WebSocket):
    global CONNECTED_WS
    await websocket.accept()
    try:
        auth_msg = await websocket.receive_text()
        if not WS_SHARED_SECRET or auth_msg != WS_SHARED_SECRET:
            await websocket.close(code=4001)
            print("Bridge auth failed")
            return
        CONNECTED_WS = websocket
        print("Laptop bridge connected")
        while True:
            msg = await websocket.receive_text()
            print("bridge says:", msg[:200])
    except WebSocketDisconnect:
        pass
    except Exception as e:
        print("agent_ws error:", e)
    finally:
        if CONNECTED_WS is websocket:
            CONNECTED_WS = None
        print("Laptop bridge disconnected")

"""Public Telegram AI bot: chat + Agent (builds project files), subscriptions paid with Stars, TON or USDT (BEP-20).

Env: TELEGRAM_BOT_TOKEN, GEMINI_API_KEY, ADMIN_CHAT_ID (required; the owner)
     PAY_ADDRESS (your BEP-20 wallet; payments are off without it) · SUPPORT_HANDLE · BOT_NAME · BSC_RPC_URLS
     DATABASE_URL (Postgres, optional) · GEMINI_MODELS · TON_ADDRESS · WELCOME_DISCOUNT · WELCOME_HOURS
     SYSTEM_PROMPT · GEMINI_RPM · GEMINI_CONCURRENCY · WORKERS
"""
import mimetypes
import os, io, re, json, time, random, zipfile, threading, logging, asyncio, secrets, string
import urllib.request, urllib.parse, zlib
from contextlib import contextmanager
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
import html as _html
from pathlib import Path
from collections import deque
from dotenv import load_dotenv
from telegram import (Update, InlineKeyboardButton as Btn, InlineKeyboardMarkup as Markup,
                      BotCommand, LinkPreviewOptions, LabeledPrice)
from telegram.constants import ParseMode
from telegram.error import BadRequest, RetryAfter, TelegramError
from telegram.ext import (Application, ApplicationHandlerStop, CommandHandler, MessageHandler,
                          CallbackQueryHandler, TypeHandler, PreCheckoutQueryHandler, ContextTypes, filters)
import google.genai as genai
from google.genai import types as gt
from flask import Flask, Response

load_dotenv()
logging.basicConfig(level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("bot")

# ---------- config ----------
TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
client = genai.Client(api_key=os.environ["GEMINI_API_KEY"])
ADMIN_ID = int(os.environ["ADMIN_CHAT_ID"])          # the owner: unlimited, moderates users and payments
BOT_NAME = os.environ.get("BOT_NAME", "AI Bot")
SUPPORT = os.environ.get("SUPPORT_HANDLE", "").strip()
WORKERS = int(os.environ.get("WORKERS", "16"))       # AI tasks that may run at the same time
BASE_PROMPT = os.environ.get("SYSTEM_PROMPT", "You are a helpful assistant.")
MODELS = [m.strip() for m in os.environ.get(
    "GEMINI_MODELS", "gemini-3.8-flash,gemini-3.5-flash-lite,gemini-3.1-flash-lite,gemma-4-31b").split(",") if m.strip()]
NO_PREVIEW = LinkPreviewOptions(is_disabled=True)
CHAT_TOKENS = int(os.environ.get("CHAT_TOKENS", "4000"))     # max reply length in chat
GEMINI_RPM = int(os.environ.get("GEMINI_RPM", "12"))
GEMINI_CONCURRENCY = int(os.environ.get("GEMINI_CONCURRENCY", "4"))
MAX_FILE = 200_000
MAX_PROJECT_BYTES = 50 * 1024 * 1024   # one project; plans cap the total
MAX_ZIP_BYTES = 20 * 1024 * 1024       # Telegram bots can't download more than this
MAX_PROJECT_MB = MAX_PROJECT_BYTES // (1024 * 1024)
MAX_ZIP_FILES = 500
MAX_IMAGE_BYTES = 5 * 1024 * 1024
MAX_VOICE_SECONDS, MAX_VOICE_BYTES = 180, 4 * 1024 * 1024
SPARKLE = ["✦", "✧", "✶", "✷", "✸", "✧"]
FORMAT_RULE = ("\n\nFormatting: put ALL code in fenced Markdown code blocks and always name the language "
               "(```python). Use `backticks` for short inline code. Be accurate; if you are unsure, say so "
               "instead of guessing.")

# ---------- database (sqlite locally, Postgres in production) ----------
DATABASE_URL = os.environ.get("DATABASE_URL", "")
psycopg = None
if DATABASE_URL:
    import psycopg
else:
    import sqlite3
    DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
    DATA_DIR.mkdir(exist_ok=True)


db_lock = threading.RLock()   # serializes DB access across threads; reentrant


class DB:
    def __init__(self):
        self.pg = bool(DATABASE_URL)
        self.conn = None
        self._connect()

    def _connect(self):
        if self.pg:   # statement_timeout: a dead host fails after 10s instead of hanging the bot
            self.conn = psycopg.connect(
                DATABASE_URL, autocommit=True, prepare_threshold=None, connect_timeout=15,
                options="-c statement_timeout=10000",
                keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3)
        else:
            self.conn = sqlite3.connect(DATA_DIR / "bot.db", check_same_thread=False)

    @contextmanager
    def transaction(self):
        """All-or-nothing block; nested calls join the outer transaction."""
        with db_lock:
            if getattr(self, "_in_tx", False):
                yield
                return
            if self.pg:
                self._execute("SELECT 1")          # reconnect now if the connection dropped
            self._in_tx = True
            try:
                if self.pg:
                    with self.conn.transaction():
                        yield
                else:
                    self.conn.commit()
                    try:
                        yield
                    except BaseException:
                        self.conn.rollback()
                        raise
                    self.conn.commit()
            finally:
                self._in_tx = False

    def execute(self, sql, params=()):
        with db_lock:
            return self._execute(sql, params)

    def _execute(self, sql, params=()):
        if not self.pg:
            return self.conn.execute(sql, params)
        sql = sql.replace("?", "%s")
        for attempt in (1, 2):
            try:
                cur = self.conn.cursor()
                cur.execute(sql, params)
                return cur
            except (psycopg.OperationalError, psycopg.InterfaceError):
                if attempt == 2 or getattr(self, "_in_tx", False):
                    raise
                log.warning("DB connection lost, reconnecting...")
                try: self.conn.close()
                except Exception: pass
                self._connect()

    def fetchall(self, sql, params=()):
        with db_lock:
            return self._execute(sql, params).fetchall()

    def fetchone(self, sql, params=()):
        with db_lock:
            return self._execute(sql, params).fetchone()

    def commit(self):
        if not self.pg and not getattr(self, "_in_tx", False):
            with db_lock:
                self.conn.commit()


db = DB()
T_INT = "BIGINT" if db.pg else "INTEGER"
T_REAL = "DOUBLE PRECISION" if db.pg else "REAL"
T_BLOB = "BYTEA" if db.pg else "BLOB"
# Same tables as before (users/projects/project_files/sites), so existing projects and sites carry over.
for _stmt in (
    f"CREATE TABLE IF NOT EXISTS users(chat_id {T_INT} PRIMARY KEY, mode TEXT DEFAULT 'chat', project TEXT)",
    f"CREATE TABLE IF NOT EXISTS projects(chat_id {T_INT}, name TEXT, PRIMARY KEY(chat_id, name))",
    f"CREATE TABLE IF NOT EXISTS project_files(chat_id {T_INT}, project TEXT, path TEXT, data {T_BLOB}, "
    f"PRIMARY KEY(chat_id, project, path))",
    f"CREATE TABLE IF NOT EXISTS sites(slug TEXT PRIMARY KEY, chat_id {T_INT}, project TEXT, ts {T_REAL})",
    "CREATE UNIQUE INDEX IF NOT EXISTS sites_proj_idx ON sites(chat_id, project)",
    "CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT)",
    f"CREATE TABLE IF NOT EXISTS accounts(user_id {T_INT} PRIMARY KEY, plan TEXT DEFAULT 'free', "
    f"expires {T_REAL} DEFAULT 0, banned INTEGER DEFAULT 0)",
    f"CREATE TABLE IF NOT EXISTS usage_log(user_id {T_INT}, kind TEXT, amount {T_INT}, ts {T_REAL})",
    "CREATE INDEX IF NOT EXISTS usage_idx ON usage_log(user_id, kind, ts)",
    f"CREATE TABLE IF NOT EXISTS orders(id {T_INT} PRIMARY KEY, user_id {T_INT}, plan TEXT, amount {T_INT}, "
    f"created {T_REAL}, expires {T_REAL}, status TEXT, tx TEXT)",
    f"CREATE TABLE IF NOT EXISTS used_tx(tx TEXT PRIMARY KEY, order_id {T_INT})",
    f"CREATE TABLE IF NOT EXISTS styles(user_id {T_INT} PRIMARY KEY, profile TEXT, n {T_INT} DEFAULT 0, "
    f"enabled INTEGER DEFAULT 1, updated {T_REAL})",
    f"CREATE TABLE IF NOT EXISTS referrals(referee {T_INT} PRIMARY KEY, referrer {T_INT}, ts {T_REAL}, rewarded INTEGER DEFAULT 0)",
    "CREATE INDEX IF NOT EXISTS referrals_idx ON referrals(referrer)",
    f"CREATE TABLE IF NOT EXISTS ton_orders(id {T_INT} PRIMARY KEY, user_id {T_INT}, plan TEXT, nano {T_INT}, "
    f"comment TEXT, created {T_REAL}, expires {T_REAL}, status TEXT, days {T_INT} DEFAULT 30)",
):
    db.execute(_stmt)
for _t in ("orders", "ton_orders"):     # older databases: add the purchased duration
    try:
        db.execute(f"ALTER TABLE {_t} ADD COLUMN {'IF NOT EXISTS ' if db.pg else ''}days {T_INT} DEFAULT 30")
    except Exception:
        pass
try:    # when the account was created (NULL for accounts that existed before this column): drives the welcome offer
    db.execute(f"ALTER TABLE accounts ADD COLUMN {'IF NOT EXISTS ' if db.pg else ''}created {T_REAL}")
except Exception:
    pass
db.execute("DELETE FROM usage_log WHERE ts<?", (time.time() - 31 * 86400,))
db.execute(f"CREATE TABLE IF NOT EXISTS user_totals(user_id {T_INT} PRIMARY KEY, name TEXT, tokens {T_INT} DEFAULT 0)")
if not db.fetchone("SELECT 1 FROM user_totals LIMIT 1"):     # first run: start from the history that's left
    db.execute("INSERT INTO user_totals(user_id, tokens) SELECT user_id, SUM(amount) FROM usage_log "
               "WHERE kind='tokens' GROUP BY user_id")
db.commit()

histories = {}   # (uid, "chat") or (uid, "brain", project) -> list of {"role", "content"}
current = {}     # uid -> (asyncio task, cancel Event) while a request is running
pending = {}     # uid -> (prompt, search) last request that was stopped or failed (for /continue)
running = set()  # uids whose worker thread hasn't finished yet (it can outlive /stop briefly)
checking = set() # uids with a payment verification in progress
executor = ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="ai")


def history(key):
    h = histories.pop(key, [])
    histories[key] = h                      # most recently used goes last
    while len(histories) > 2000:            # bound memory with many users
        histories.pop(next(iter(histories)))
    return h


def start_job(uid, fn, *args):
    """Runs fn in a worker thread and registers it as the user's current job."""
    cancel = threading.Event()
    running.add(uid)

    def work():
        try:
            return fn(*args, cancel) if not cancel.is_set() else None
        finally:
            running.discard(uid)

    task = asyncio.get_running_loop().run_in_executor(executor, work)
    current[uid] = (task, cancel)
    return task, cancel


def busy_reason(uid):
    if uid in current or uid in running:
        return "⏳ Still working on your last request. /stop cancels it."
    if len(running) >= WORKERS:
        return "⏳ The bot is very busy right now. Please try again in a minute."
    return None


def get_state(uid):
    r = db.fetchone("SELECT mode, project FROM users WHERE chat_id=?", (uid,))
    return {"mode": "brain" if r and r[0] == "brain" else "chat", "project": r[1] if r else None}


def set_state(uid, **kw):
    with db_lock:
        for k, v in kw.items():
            assert k in ("mode", "project")
            db.execute(f"UPDATE users SET {k}=? WHERE chat_id=?", (v, uid))
        db.commit()


def get_setting(key):
    r = db.fetchone("SELECT value FROM settings WHERE key=?", (key,))
    return r[0] if r else None


def set_setting(key, value):
    with db_lock:
        if value is None:
            db.execute("DELETE FROM settings WHERE key=?", (key,))
        elif db.pg:
            db.execute("INSERT INTO settings(key, value) VALUES(?,?) "
                       "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (key, value))
        else:
            db.execute("INSERT OR REPLACE INTO settings(key, value) VALUES(?,?)", (key, value))
        db.commit()


def model_order(brain=False):
    """Models to try, the one picked in the panel first. Brain needs tool calling, which Gemma lacks."""
    ms = [m for m in MODELS if not (brain and "gemma" in m)]
    pick = get_setting("model")
    return [pick] + [m for m in ms if m != pick] if pick in ms else ms


# ---------- plans, quotas and USDT (BEP-20) billing ----------
MB = 1024 * 1024
DAY = 86400
PLANS = {
    "free":    dict(name="Free", price=None, projects=5, storage=50 * MB, week=40_000, month=100_000, tasks=1, steps=6, task_tokens=40_000,
                    zip_import=False, images=0, search=False, voice=False, memory=10, style=None),
    "pro":     dict(name="Pro", price="4.99", projects=20, storage=200 * MB, week=None, month=3_000_000, tasks=5, steps=15, task_tokens=150_000,
                    zip_import=True, images=100, search=False, voice=False, memory=50, style=None),
    "premium": dict(name="Premium", price="9.99", projects=50, storage=500 * MB, week=None, month=6_000_000, tasks=10, steps=25, task_tokens=250_000,
                    zip_import=True, images=200, search=True, voice=True, memory=80, style=20),
    "ultra":   dict(name="Ultra", price="24.99", projects=100, storage=1024 * MB, week=None, month=14_000_000, tasks=20, steps=40, task_tokens=400_000,
                    zip_import=True, images=None, search=True, voice=True, memory=120, style=10),
}
# The owner (ADMIN_CHAT_ID) has no limits.
OWNER_PLAN = dict(name="Owner", price=None, projects=10**9, storage=10**15, week=None, month=None,
                  tasks=None, steps=None, task_tokens=None,
                  zip_import=True, images=None, search=True, voice=True, memory=120, style=10)
PLAN_DAYS = 30
# Durations a plan can be bought for: days -> (label, share of the monthly price). Buying the same plan again
# adds the time on top (2 x 1 day = 2 days). Edit the shares to change the prices.
DURATIONS = {30: ("1 month", Decimal("1"))}
# Telegram Stars (currency "XTR"): regular price of each plan for 30 days, in Stars (about the same dollars as the
# USD price). Override with STARS_PRO / STARS_PREMIUM / STARS_ULTRA. 0 disables Stars for that plan.
STARS = {"pro": int(os.environ.get("STARS_PRO", "250")),
         "premium": int(os.environ.get("STARS_PREMIUM", "500")),
         "ultra": int(os.environ.get("STARS_ULTRA", "1000"))}
# Offers. Every NEW user gets WELCOME_DISCOUNT % off for WELCOME_HOURS after their first /start; the owner can also run a
# sale for everybody with /sale <percent> <hours>. The best of the two applies (they don't stack).
MAX_DISCOUNT = 90
WELCOME_DISCOUNT = min(MAX_DISCOUNT, int(os.environ.get("WELCOME_DISCOUNT", "50")))
WELCOME_HOURS = float(os.environ.get("WELCOME_HOURS", "48"))
# Referrals: the inviter gets REF_REFERRER_DAYS and the new user REF_REFEREE_DAYS of free Pro, paid out when the new
# user sends a first real message. One inviter earns at most REF_MAX rewards.
REF_REFERRER_DAYS = int(os.environ.get("REF_REFERRER_DAYS", "3"))
REF_REFEREE_DAYS = int(os.environ.get("REF_REFEREE_DAYS", "1"))
REF_MAX = int(os.environ.get("REF_MAX", "30"))

PAY_ADDRESS = os.environ.get("PAY_ADDRESS", "").strip()
if PAY_ADDRESS and not re.fullmatch(r"0x[0-9a-fA-F]{40}", PAY_ADDRESS):
    raise SystemExit("PAY_ADDRESS must be a BEP-20 address: 0x followed by 40 hex characters.")
USDT_CONTRACT = "0x55d398326f99059ff775485246999027b3197955"   # USDT (BSC-USD) on BNB Smart Chain, 18 decimals
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
RPC_URLS = [u.strip() for u in os.environ.get(
    "BSC_RPC_URLS", "https://bsc-dataseed.bnbchain.org,https://bsc-dataseed1.defibit.io,"
                    "https://bsc-dataseed1.ninicoin.io").split(",") if u.strip()]
CONFIRMATIONS = 12
ORDER_TTL = 3600              # an order is valid for 60 minutes
CLOCK_SKEW = 60               # tolerated difference between server and block time
SHORTFALL = Decimal("1")      # up to 1 USDT short is accepted, after the owner's check
MAX_ORDERS_PER_DAY = 5
UNIT = Decimal("0.0001")      # order amounts are stored as integers of this unit
WEI = Decimal(10) ** 18


def dur_label(days):
    return DURATIONS[days][0] if days in DURATIONS else f"{days} days"


def discount(uid=None):
    """(percent, ends_at) of the best offer this user has right now, or (0, None)."""
    now, best = time.time(), (0, None)
    try:
        pct, until = (get_setting("sale") or "").split(":")
        if float(until) > now and 0 < int(pct) <= MAX_DISCOUNT:
            best = (int(pct), float(until))
    except ValueError:
        pass
    if uid and uid != ADMIN_ID and WELCOME_DISCOUNT > best[0]:
        r = db.fetchone("SELECT created FROM accounts WHERE user_id=?", (uid,))
        if r and r[0] and r[0] + WELCOME_HOURS * 3600 > now:
            best = (WELCOME_DISCOUNT, r[0] + WELCOME_HOURS * 3600)
    return best


def fmt_left(seconds):
    m = max(1, int(seconds // 60))
    d, h, m = m // 1440, m % 1440 // 60, m % 60
    return f"{d}d {h}h" if d else f"{h}h {m}m" if h else f"{m}m"


def offer_banner(uid):
    pct, end = discount(uid)
    return f"🔥 <b>{pct}% OFF</b> — offer ends in <b>{fmt_left(end - time.time())}</b>\n" if pct else ""


def price_usd(plan, days, uid=None, pct=None):
    """USD price of `days` of `plan` for this user (offers applied), rounded up to cents. pct=0 gives the regular price."""
    pct = discount(uid)[0] if pct is None else pct
    full = Decimal(PLANS[plan]["price"]) * DURATIONS[days][1]
    return (full * (100 - pct) / 100).quantize(Decimal("0.01"), rounding="ROUND_CEILING")


def stars_price(plan, days, uid=None, pct=None):
    base = STARS.get(plan, 0)
    if not base:
        return 0
    pct = discount(uid)[0] if pct is None else pct
    return max(1, int((Decimal(base) * DURATIONS[days][1] * (100 - pct) / 100).to_integral_value(rounding="ROUND_CEILING")))


def stars_ok(plan, days, amount):
    """An invoice is fine at any price an offer could have produced, so one that outlives its offer can still be paid."""
    return stars_price(plan, days, pct=MAX_DISCOUNT) <= amount <= stars_price(plan, days, pct=0)


def plan_id(uid):
    r = db.fetchone("SELECT plan, expires FROM accounts WHERE user_id=?", (uid,))
    return r[0] if r and r[0] in PLANS and r[1] and r[1] > time.time() else "free"


def plan_of(uid):
    return OWNER_PLAN if uid == ADMIN_ID else PLANS[plan_id(uid)]


def ensure_account(uid):
    with db_lock:
        db.execute("INSERT INTO accounts(user_id, created) VALUES(?,?) ON CONFLICT (user_id) DO NOTHING", (uid, time.time()))
        db.execute("INSERT INTO users(chat_id) VALUES(?) ON CONFLICT (chat_id) DO NOTHING", (uid,))
        db.commit()


def is_banned(uid):
    r = db.fetchone("SELECT banned FROM accounts WHERE user_id=?", (uid,))
    return bool(r and r[0])


def grant_plan(uid, plan, days=PLAN_DAYS):
    """Same plan: extends the remaining time. Different plan: replaces it, starting now."""
    ensure_account(uid)
    with db.transaction():
        r = db.fetchone("SELECT plan, expires FROM accounts WHERE user_id=?", (uid,))
        now = time.time()
        start = r[1] if r[0] == plan and r[1] and r[1] > now else now
        expires = start + days * DAY
        db.execute("UPDATE accounts SET plan=?, expires=? WHERE user_id=?", (plan, expires, uid))
    return expires


def add_usage(uid, kind, amount):
    if amount <= 0:
        return
    with db_lock:
        db.execute("INSERT INTO usage_log(user_id, kind, amount, ts) VALUES(?,?,?,?)",
                   (uid, kind, int(amount), time.time()))
        if kind == "tokens":
            db.execute("INSERT INTO user_totals(user_id, tokens) VALUES(?,?) ON CONFLICT (user_id) "
                       "DO UPDATE SET tokens = user_totals.tokens + EXCLUDED.tokens", (uid, int(amount)))
        db.commit()


def used(uid, kind, seconds):
    r = db.fetchone("SELECT COALESCE(SUM(amount), 0) FROM usage_log WHERE user_id=? AND kind=? AND ts>?",
                    (uid, kind, time.time() - seconds))
    return int(r[0])


FREE_BUDGET = int(os.environ.get("FREE_BUDGET", "500000"))   # tokens shared by all FREE users per period; 0 = no cap
BUDGET_HOURS = max(1, int(os.environ.get("BUDGET_HOURS", "24")))  # the shared budget resets this often


def token_budget():
    v = get_setting("free_budget")
    return int(v) if v and v.isdigit() else FREE_BUDGET


def period_start():
    now = time.time()
    start = now - now % (BUDGET_HOURS * 3600)
    try:    # a manual refill restarts the count
        return max(start, float(get_setting("refill_at") or 0))
    except ValueError:
        return start


def total_used():
    """Tokens used by everyone (owner and paid users too) in the last 24 hours."""
    r = db.fetchone("SELECT COALESCE(SUM(amount), 0) FROM usage_log WHERE kind='tokens' AND ts>?", (time.time() - DAY,))
    return int(r[0])


def pool_text():
    b, u = token_budget(), global_used()
    left = fmt_tokens(max(0, b - u)) if b else "no cap"
    return (f"Free pool: {fmt_tokens(u)} used of {fmt_tokens(b) if b else 'no cap'} · left: {left}\n"
            f"Everyone, last 24 h: {fmt_tokens(total_used())}")


POOL_BUTTON = Markup([[Btn("🔄 Refill pool", callback_data="pool:refill")]])


def global_used():
    """Tokens used by free users in the current period (owner and paid users don't count)."""
    r = db.fetchone("SELECT COALESCE(SUM(amount), 0) FROM usage_log WHERE kind='tokens' AND ts>=? AND user_id<>? "
                    "AND user_id NOT IN (SELECT user_id FROM accounts WHERE expires>?)",
                    (period_start(), ADMIN_ID, time.time()))
    return int(r[0])


def token_block(uid):
    """Why this user can't spend more tokens right now, or None."""
    if uid != ADMIN_ID and plan_id(uid) == "free" and token_budget() and global_used() >= token_budget():
        return ("⏳ Free usage is full for now. It resets in "
                f"{fmt_left(BUDGET_HOURS * 3600 - time.time() % (BUDGET_HOURS * 3600))}, or see /plans.")
    p = plan_of(uid)
    for limit, seconds, label in ((p["week"], 7 * DAY, "weekly"), (p["month"], 30 * DAY, "30-day")):
        if limit is not None and used(uid, "tokens", seconds) >= limit:
            return f"You've reached your {label} token limit ({fmt_tokens(limit)}). /plans to upgrade."
    return None


def fmt_tokens(n):
    return f"{n / 1_000_000:.3g}M" if n >= 1_000_000 else f"{n / 1000:.3g}K" if n >= 1000 else str(n)


# --- orders ---
class PayError(Exception):
    """args[0] is a message safe to show to the buyer."""


def amount_text(units):
    return f"{Decimal(units) * UNIT:.4f}"


def create_order(uid, plan, days=PLAN_DAYS):
    """One open order per user. The amount is unique among all orders of the last 48 h."""
    price = price_usd(plan, days, uid) if PLANS[plan]["price"] and days in DURATIONS else None
    if not PAY_ADDRESS or not price:
        raise PayError("Payments aren't available right now.")
    now = time.time()
    with db.transaction():
        n = db.fetchone("SELECT COUNT(*) FROM orders WHERE user_id=? AND created>?", (uid, now - DAY))[0]
        if n >= MAX_ORDERS_PER_DAY:
            raise PayError("Too many orders today. Use your latest one, or try again tomorrow.")
        taken = {r[0] for r in db.fetchall("SELECT amount FROM orders WHERE created>?", (now - 2 * DAY,))}
        base = int(Decimal(price) / UNIT)
        free = [base + k for k in range(1, 1000) if base + k not in taken]
        if not free:
            raise PayError("Too many orders are open for this plan. Please try again later.")
        amount = secrets.choice(free)
        db.execute("UPDATE orders SET status='cancelled' WHERE user_id=? AND status='pending'", (uid,))
        oid = db.fetchone("SELECT COALESCE(MAX(id), 0) + 1 FROM orders")[0]
        db.execute("INSERT INTO orders(id, user_id, plan, amount, created, expires, status, days) "
                   "VALUES(?,?,?,?,?,?,'pending',?)", (oid, uid, plan, amount, now, now + ORDER_TTL, days))
    return get_order(oid)


def get_order(oid):
    r = db.fetchone("SELECT id, user_id, plan, amount, created, expires, status, tx, COALESCE(days, 30) "
                    "FROM orders WHERE id=?", (oid,))
    return dict(zip(("id", "user_id", "plan", "amount", "created", "expires", "status", "tx", "days"), r)) if r else None


def open_order(uid):
    r = db.fetchone("SELECT id FROM orders WHERE user_id=? AND status IN ('pending','review') "
                    "AND created>? ORDER BY id DESC LIMIT 1", (uid, time.time() - DAY))
    return get_order(r[0]) if r else None


# --- on-chain verification ---
def rpc(url, method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, body, {"Content-Type": "application/json", "User-Agent": "bot/1.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.load(resp)
    if "error" in data:
        raise RuntimeError(str(data["error"])[:200])
    return data.get("result")


def fetch_transfer(tx):
    """-> (usdt_received_by_us, block_time, confirmations). Raises PayError with a buyer-friendly message."""
    for url in RPC_URLS:
        try:
            if int(rpc(url, "eth_chainId", []), 16) != 56:
                log.error("RPC %s is not BNB Smart Chain", url)
                continue
            receipt = rpc(url, "eth_getTransactionReceipt", [tx])
            if not receipt:
                continue                       # this node may be behind; ask the next one
            if receipt.get("status") != "0x1":
                raise PayError("That transaction failed on-chain, so nothing was received.")
            total = 0
            for entry in receipt.get("logs", []):
                topics = entry.get("topics", [])
                if (entry.get("address", "").lower() == USDT_CONTRACT and len(topics) == 3
                        and topics[0].lower() == TRANSFER_TOPIC
                        and topics[2][-40:].lower() == PAY_ADDRESS[2:].lower()
                        and not entry.get("removed")):
                    total += int(entry["data"], 16)
            if not total:
                raise PayError("That transaction didn't send USDT (BEP-20) to the payment address.")
            number = int(receipt["blockNumber"], 16)
            block = rpc(url, "eth_getBlockByNumber", [receipt["blockNumber"], False])
            latest = int(rpc(url, "eth_blockNumber", []), 16)
            return Decimal(total) / WEI, int(block["timestamp"], 16), max(0, latest - number + 1)
        except PayError:
            raise
        except Exception as e:
            log.warning("RPC %s: %s", url, str(e)[:200])
    raise PayError("I can't find that transaction yet. Wait a minute, then submit it again.")


def verify_payment(oid, uid, tx):
    """Blocking. Returns ('paid', expires) or ('review', reason). Raises PayError otherwise.

    The address is shared and every transaction is public, so a hash alone proves nothing about who paid.
    Only the order's exact unique amount, sent while it was valid, is credited automatically. A short
    (up to 1 USDT) or higher amount goes to the owner, who confirms the sender."""
    order = get_order(oid)
    if not order or order["user_id"] != uid:
        raise PayError("Order not found.")
    check_open(order)
    tx = tx.lower()
    if db.fetchone("SELECT 1 FROM used_tx WHERE tx=?", (tx,)):
        raise PayError("That transaction ID has already been used.")
    received, sent_at, confirmations = fetch_transfer(tx)
    if confirmations < CONFIRMATIONS:
        raise PayError(f"Found it: {confirmations}/{CONFIRMATIONS} confirmations. Submit it again in a few seconds.")
    if not order["created"] - CLOCK_SKEW <= sent_at <= order["expires"] + CLOCK_SKEW:
        raise PayError("That transaction wasn't sent while this order was valid.")
    expected = Decimal(order["amount"]) * UNIT
    if received < expected - min(SHORTFALL, expected / 5):
        raise PayError(f"Only {received:.4f} USDT arrived; this order needs {expected:.4f}.")
    with db.transaction():
        order = get_order(oid)                 # re-read inside the lock
        check_open(order)
        if db.fetchone("SELECT 1 FROM used_tx WHERE tx=?", (tx,)):
            raise PayError("That transaction ID has already been used.")
        if received != expected:
            if db.fetchone("SELECT 1 FROM orders WHERE id<>? AND amount=? AND created<=? AND expires>=?",
                           (oid, int(received / UNIT) if received % UNIT == 0 else -1,
                            sent_at + CLOCK_SKEW, sent_at - CLOCK_SKEW)):
                raise PayError("That transaction matches a different order.")
            db.execute("UPDATE orders SET status='review', tx=? WHERE id=?", (tx, oid))
            return "review", f"amount differs: received {received:.4f}, expected {expected:.4f}"
        db.execute("INSERT INTO used_tx(tx, order_id) VALUES(?,?)", (tx, oid))
        db.execute("UPDATE orders SET status='paid', tx=? WHERE id=?", (tx, oid))
        return "paid", grant_plan(order["user_id"], order["plan"], order["days"])


def check_open(order):
    """2: an order under review (or decided) takes no new hash, so approval applies to what the owner saw."""
    problem = {"paid": "This order is already paid.",
               "review": "This order is already waiting for a manual check.",
               "rejected": "This order was rejected. See /paysupport."}.get(order["status"])
    if problem:
        raise PayError(problem)


def approve_order(oid):
    """Owner's manual approval. Returns (order, expires); raises PayError."""
    with db.transaction():
        order = get_order(oid)
        if not order:
            raise PayError("No such order.")
        if order["status"] in ("paid", "rejected"):
            raise PayError(f"Already {order['status']}.")
        if order["tx"]:
            if db.fetchone("SELECT 1 FROM used_tx WHERE tx=?", (order["tx"],)):
                raise PayError("Its transaction was already credited to another order.")
            db.execute("INSERT INTO used_tx(tx, order_id) VALUES(?,?)", (order["tx"], oid))
        db.execute("UPDATE orders SET status='paid' WHERE id=?", (oid,))
        return order, grant_plan(order["user_id"], order["plan"], order["days"])


# ---------- projects (stored in the DB, so they survive redeploys) ----------
def clean_name(raw):
    return re.sub(r"[^a-z0-9_-]+", "-", raw.lower()).strip("-")[:32]


def safe_rel(rel):
    rel = rel.strip().replace("\\", "/").lstrip("/")
    if not rel or ":" in rel or ".." in Path(rel).parts:
        return None
    return rel


def list_projects(uid):
    return [r[0] for r in db.fetchall("SELECT name FROM projects WHERE chat_id=? ORDER BY name", (uid,))]


def create_project(uid, name):
    """Creates it if the plan allows. Returns None, or the reason it can't."""
    with db_lock:
        limit = plan_of(uid)["projects"]
        if len(list_projects(uid)) >= limit:
            return f"Your plan allows {limit} projects. Delete one or see /plans."
        db.execute("INSERT INTO projects(chat_id, name) VALUES(?,?)", (uid, name))
        db.commit()
    return None


def delete_project(uid, name):
    with db_lock:
        for table, col in (("projects", "name"), ("project_files", "project"), ("sites", "project")):
            db.execute(f"DELETE FROM {table} WHERE chat_id=? AND {col}=?", (uid, name))
        db.commit()


def project_files(uid, name):
    return db.fetchall("SELECT path, data FROM project_files WHERE chat_id=? AND project=? ORDER BY path",
                       (uid, name))


def project_stats(uid, name):
    r = db.fetchone("SELECT COUNT(*), COALESCE(SUM(LENGTH(data)), 0) FROM project_files "
                    "WHERE chat_id=? AND project=?", (uid, name))
    return int(r[0]), int(r[1])


def storage_used(uid):
    r = db.fetchone("SELECT COALESCE(SUM(LENGTH(data)), 0) FROM project_files WHERE chat_id=?", (uid,))
    return int(r[0])


def write_file(uid, name, path, data: bytes):
    with db_lock:
        db.execute("INSERT INTO project_files(chat_id, project, path, data) VALUES(?,?,?,?) "
                   "ON CONFLICT (chat_id, project, path) DO UPDATE SET data = EXCLUDED.data",
                   (uid, name, path, data))
        db.commit()


def build_zip(uid, name):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for path, data in project_files(uid, name):
            z.writestr(path, bytes(data))
    buf.seek(0)
    return buf


def import_zip(uid, name, data):
    """Creates project `name` from a zip, all or nothing. Returns the file count; raises ValueError."""
    try:
        z = zipfile.ZipFile(io.BytesIO(data))
        infos = [i for i in z.infolist() if not i.is_dir()]
        if len(infos) > MAX_ZIP_FILES:
            raise ValueError(f"Too many files (max {MAX_ZIP_FILES}).")
        declared = sum(i.file_size for i in infos)
        room = min(MAX_PROJECT_BYTES, plan_of(uid)["storage"] - storage_used(uid))
        if declared > room:
            raise ValueError(f"Too large once unpacked ({max(room, 0) // MB} MB available).")
        files = {}
        for i in infos:
            if (i.external_attr >> 16) & 0o170000 == 0o120000:   # skip symlinks
                continue
            rel = safe_rel(i.filename)
            if rel is not None and "\x00" not in rel:
                files[rel] = z.read(i)
    except (zipfile.BadZipFile, RuntimeError, NotImplementedError, zlib.error):
        raise ValueError("That zip is damaged, encrypted or unsupported.")
    if not files:
        raise ValueError("The zip had no usable files.")
    with db.transaction():
        if storage_used(uid) + sum(map(len, files.values())) > plan_of(uid)["storage"]:
            raise ValueError("Not enough storage left on your plan.")
        problem = create_project(uid, name)
        if problem:
            raise ValueError(problem)
        for path, content in files.items():
            write_file(uid, name, path, content)
    return len(files)


# ---------- Gemini ----------
def to_gemini(history):
    role = {"user": "user", "assistant": "model"}
    return [gt.Content(role=role[m["role"]], parts=[gt.Part(text=m["content"])]) for m in history]


_thinking_mode = {}

# Think Deeper (chat mode): level -> (Gemini thinking_level, max output tokens incl. thinking)
THINK = {"mid": ("medium", 6000), "high": ("high", 10000), "ultra": ("high", 16000)}
THINK_PLANS = {"pro": ("mid",), "premium": ("mid", "high"), "ultra": ("mid", "high", "ultra"),
               "owner": ("mid", "high", "ultra")}
THINK_COST = 1.5      # deeper answers count 1.5x against the user's tokens


def think_allowed(uid):
    return THINK_PLANS.get("owner" if uid == ADMIN_ID else plan_id(uid), ())


def think_level(uid):
    level = get_setting(f"think:{uid}")
    return level if level in think_allowed(uid) else None     # an ended plan turns it off


def make_config(model, system, max_tokens, search=False):
    kw = dict(system_instruction=system, max_output_tokens=max_tokens, temperature=0.6)
    if search and "gemma" not in model:   # Google Search grounding (live web answers)
        kw["tools"] = [gt.Tool(google_search=gt.GoogleSearch()), gt.Tool(url_context=gt.UrlContext())]
    if "gemma" not in model:
        mode = _thinking_mode.get(model, "level")
        try:
            if mode == "level":
                kw["thinking_config"] = gt.ThinkingConfig(thinking_level="low" if "3.8" in model else "minimal")
            else:
                kw["thinking_config"] = gt.ThinkingConfig(thinking_budget=0)
        except Exception:
            _thinking_mode[model] = "budget"
    return gt.GenerateContentConfig(**kw)


class RateLimiter:
    """Caps requests/minute and concurrent in-flight calls."""
    def __init__(self, rpm, concurrency):
        self.times = deque()
        self.lock = threading.Lock()
        self.sem = threading.Semaphore(concurrency)
        self.rpm = rpm

    def acquire(self):
        self.sem.acquire()
        while True:
            with self.lock:
                now = time.time()
                while self.times and now - self.times[0] > 60:
                    self.times.popleft()
                if len(self.times) < self.rpm:
                    self.times.append(now)
                    return
            time.sleep(0.5)

    def release(self):
        self.sem.release()


limiter = RateLimiter(GEMINI_RPM, GEMINI_CONCURRENCY)


def tokens_of(response):
    meta = getattr(response, "usage_metadata", None)
    return getattr(meta, "total_token_count", None) or 0


def ask_gemini(uid, system, history, max_tokens, image, models, on_chunk, audio, search, cancel):
    """Streams the answer; on_chunk(text_so_far) is called from this worker thread. Returns text or None.
    Every attempt's tokens are charged to uid, including stopped ones."""
    contents = to_gemini(history)
    if image:   # the photo only rides along with this one request
        contents[-1].parts.append(gt.Part.from_bytes(data=image, mime_type="image/jpeg"))
    if audio:   # Telegram sends voice notes as OGG/Opus
        contents[-1].parts.append(gt.Part.from_bytes(data=audio, mime_type="audio/ogg"))
    if search:  # Gemma can't search, so it must not answer a search request
        models = [m for m in models if "gemma" not in m]
    prompt_estimate = (len(system) + sum(len(m["content"]) for m in history)) // 4
    level = think_level(uid)
    for model in models:
        for _ in range(2):
            if cancel.is_set():
                return None
            deep = level if "gemma" not in model else None
            config = make_config(model, system, max(max_tokens, THINK[deep][1]) if deep else max_tokens, search)
            if deep:
                config.thinking_config = gt.ThinkingConfig(thinking_level=THINK[deep][0])
            limiter.acquire()
            acc, spent, started = "", 0, False
            try:
                if cancel.is_set():
                    return None
                for ch in client.models.generate_content_stream(
                        model=model, contents=contents, config=config):
                    started = True
                    spent = tokens_of(ch) or spent
                    if ch.text:
                        acc += ch.text
                        on_chunk(acc)
                    if cancel.is_set():
                        return None
                if acc.strip():
                    return acc.strip()
                break
            except Exception as e:
                msg = str(e)
                log.warning("[%s] %s", model, msg[:200])
                if "503" in msg:
                    time.sleep(1 + random.random())
                    continue
                break
            finally:
                limiter.release()
                if started:
                    cost = spent or prompt_estimate + len(acc) // 4
                    add_usage(uid, "tokens", int(cost * THINK_COST) if deep else cost)
    return None


# ---------- Telegram helpers: safe editing, markdown -> HTML, long replies ----------
_shown = {}


def _remember(msg, text):
    if len(_shown) > 2000:
        for k in list(_shown)[:500]:
            _shown.pop(k, None)
    _shown[(msg.chat_id, msg.message_id)] = text


async def safe_edit(msg, text, markup=None, html_mode=True):
    key = (msg.chat_id, msg.message_id)
    text = text[:4096] or "…"
    if _shown.get(key) == text and markup is None:
        return True
    for attempt in range(2):
        try:
            await msg.edit_text(text, reply_markup=markup, link_preview_options=NO_PREVIEW,
                                parse_mode=ParseMode.HTML if html_mode else None)
            _remember(msg, text)
            return True
        except RetryAfter as e:
            if attempt == 1:
                return False
            await asyncio.sleep(min(int(getattr(e, "retry_after", 5)), 10))
        except BadRequest as e:
            if "not modified" in str(e).lower():
                _remember(msg, text)
                return True
            return False
        except TelegramError:
            return False
    return False


def md_to_html(text):
    """Markdown-ish model output -> Telegram HTML. Code blocks become tap-to-copy <pre><code> blocks;
    an unfinished block (while streaming) is closed automatically."""
    out = []
    for part in re.split(r"(```[\w+#.-]*\n.*?(?:```|\Z))", text, flags=re.S):
        m = re.match(r"```([\w+#.-]*)\n(.*?)(?:```)?\Z", part, re.S) if part.startswith("```") else None
        if m:
            lang, code = m.group(1), m.group(2).rstrip("\n")
            cls = f' class="language-{lang}"' if lang else ""
            out.append(f"<pre><code{cls}>{_html.escape(code)}</code></pre>")
        else:
            s = _html.escape(part)
            s = re.sub(r"`([^`\n]+)`", r"<code>\1</code>", s)
            s = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", s)
            out.append(s)
    return "".join(out)


def split_md(text, limit=3000):
    """Split long replies without breaking a code block in half."""
    chunks, carry, rest = [], "", text
    while True:
        room = limit - len(carry) - 4
        if len(rest) <= room:
            chunks.append(carry + rest)
            return chunks
        cut = rest.rfind("\n", 0, room)
        if cut < room // 2:
            cut = room
        piece, rest = carry + rest[:cut], rest[cut:].lstrip("\n")
        carry = ""
        if piece.count("```") % 2:
            lang = re.findall(r"```([\w+#.-]*)", piece)[-1]
            piece += "\n```"
            carry = f"```{lang}\n"
        chunks.append(piece)


async def deliver(sent, update, out):
    """Replace the streaming placeholder with the final formatted answer."""
    if "```" in out:
        if out.count("```") % 2:      # a cut-off reply: close the code block so the note stays outside
            out += "\n```"
        out += "\n\n📝 Note: AI-written code can have mistakes. Test it before you use it."
    chunks = split_md(out)
    first = chunks[0]
    if not (await safe_edit(sent, md_to_html(first)) or await safe_edit(sent, first, html_mode=False)):
        await update.message.reply_text(first)
    for c in chunks[1:]:
        try:
            await update.message.reply_text(md_to_html(c), parse_mode=ParseMode.HTML,
                                            link_preview_options=NO_PREVIEW)
        except BadRequest:
            await update.message.reply_text(c)


async def send_long(update, text):
    for i in range(0, len(text), 4000):
        await update.message.reply_text(text[i:i + 4000], link_preview_options=NO_PREVIEW)


# ---------- Agent: a tool-using agent that builds project files ----------
BRAIN_MAX_STEPS = int(os.environ.get("BRAIN_MAX_STEPS", "20"))       # model calls per task
BRAIN_MAX_OUTPUT = int(os.environ.get("BRAIN_MAX_OUTPUT", "8000"))  # max tokens per model call
BRAIN_THINKING = os.environ.get("BRAIN_THINKING", "low")
BRAIN_MAX_FILES = 200
BRAIN_READ_CHARS = 40_000

BRAIN_RULES = """You are the Agent: an agent that builds software projects (code, scripts, documents) for the user.
You change the project ONLY through your tools.
Rules:
- Never paste code in your reply. Create files with write_file (always the COMPLETE file) and make small changes with replace_in_file.
- If the project already has files, call list_files and read what you need before changing anything, and keep the existing style unless asked otherwise.
- Keep it economical: read only the files you need, prefer replace_in_file over rewriting a whole file, and don't re-read files you just wrote.
- You cannot host or publish anything. If the user asks for a website, write the plain files (index.html, css, js) and tell them to download the ZIP with /zip and host it themselves.
- You can only write text files and cannot run code. If something needs a server, a database or running programs, write the files anyway and say clearly what the user must run themselves.
- Never build pages that impersonate a real company, bank, wallet, government or person, or that collect passwords, card numbers, seed phrases or private keys. Refuse scams, malware and illegal content.
- Finish with a short summary (2-4 sentences) of what you did, in the user's language, and suggest one concrete next step."""

_SLUG_CHARS = string.ascii_lowercase + string.digits


def project_tree(uid, project):
    rows = db.fetchall("SELECT path, LENGTH(data) FROM project_files WHERE chat_id=? AND project=? "
                       "ORDER BY path", (uid, project))
    if not rows:
        return "(the project is empty)"
    return "\n".join(f"{p} ({int(n)} bytes)" for p, n in rows[:300])


class BrainTools:
    """The agent's hands on ONE project. Runs in a worker thread; every method returns a dict
    ({"result": ...} or {"error": ...}) that goes back to the model."""

    NAMES = ("list_files", "read_file", "write_file", "replace_in_file", "delete_file")

    def __init__(self, uid, project):
        self.uid = uid
        self.project = project
        self.changed = []       # files written / edited / deleted during this task

    def _touch(self, path):
        if path not in self.changed:
            self.changed.append(path)

    def _row(self, path):
        r = db.fetchone("SELECT data FROM project_files WHERE chat_id=? AND project=? AND path=?",
                        (self.uid, self.project, path))
        return None if r is None else bytes(r[0])

    def _fits(self, path, new_len):
        """Error text if saving new_len bytes at path would break a size limit, else None."""
        old = self._row(path)
        old_len = len(old) if old else 0
        if new_len > MAX_FILE:
            return f"File too large ({new_len} bytes, max {MAX_FILE}). Split it into several files."
        files, size = project_stats(self.uid, self.project)
        if old is None and files >= BRAIN_MAX_FILES:
            return f"The project already has {BRAIN_MAX_FILES} files, which is the maximum."
        if new_len > old_len:
            if size - old_len + new_len > MAX_PROJECT_BYTES:
                return f"The project would exceed {MAX_PROJECT_MB} MB."
            if storage_used(self.uid) - old_len + new_len > plan_of(self.uid)["storage"]:
                return "The user's plan storage is full. Tell them to delete projects or see /plans."
        return None

    def _save(self, path, data):
        """Size check and write in one step; returns an error text or None."""
        with db_lock:
            if self.project not in list_projects(self.uid):
                return "This project was deleted."
            problem = self._fits(path, len(data))
            if not problem:
                write_file(self.uid, self.project, path, data)
        return problem

    def run(self, name, args):
        if name not in self.NAMES:
            return {"error": f"Unknown tool: {name}"}
        try:
            return getattr(self, "t_" + name)(args if isinstance(args, dict) else {})
        except Exception as e:
            log.exception("brain tool %s failed", name)
            return {"error": f"Tool failed: {type(e).__name__}"}

    def t_list_files(self, a):
        return {"result": project_tree(self.uid, self.project)}

    def t_read_file(self, a):
        path = safe_rel(str(a.get("path", "")))
        if not path:
            return {"error": "Invalid path."}
        data = self._row(path)
        if data is None:
            return {"error": f"{path} does not exist. Call list_files."}
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            return {"error": f"{path} is a binary file and can't be read."}
        if len(text) > BRAIN_READ_CHARS:
            return {"result": text[:BRAIN_READ_CHARS] + f"\n[... cut off: the file has {len(text)} characters]"}
        return {"result": text}

    def t_write_file(self, a):
        path, content = safe_rel(str(a.get("path", ""))), a.get("content")
        if not path or content is None:
            return {"error": "write_file needs a valid relative path and the full content."}
        text = str(content)
        if not path.endswith(".md"):   # models sometimes wrap file content in a markdown fence
            text = re.sub(r"^```[\w+-]*\n|\n```\s*$", "", text)
        data = text.encode("utf-8")
        problem = self._save(path, data)
        if problem:
            return {"error": problem}
        self._touch(path)
        return {"result": f"Saved {path} ({len(data)} bytes)."}

    def t_replace_in_file(self, a):
        path = safe_rel(str(a.get("path", "")))
        old_text, new_text = str(a.get("old_text", "")), str(a.get("new_text", ""))
        if not path or not old_text:
            return {"error": "replace_in_file needs a valid path and a non-empty old_text."}
        data = self._row(path)
        if data is None:
            return {"error": f"{path} does not exist. Call list_files."}
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            return {"error": f"{path} is a binary file."}
        n = text.count(old_text)
        if n == 0:
            return {"error": "old_text was not found. Call read_file and copy the text exactly."}
        if n > 1:
            return {"error": f"old_text matches {n} places. Include more surrounding lines so it matches once."}
        new = text.replace(old_text, new_text, 1).encode("utf-8")
        problem = self._save(path, new)
        if problem:
            return {"error": problem}
        self._touch(path)
        return {"result": f"Edited {path}."}

    def t_delete_file(self, a):
        path = safe_rel(str(a.get("path", "")))
        if not path or self._row(path) is None:
            return {"error": "No such file."}
        with db_lock:
            db.execute("DELETE FROM project_files WHERE chat_id=? AND project=? AND path=?",
                       (self.uid, self.project, path))
            db.commit()
        self._touch(path)
        return {"result": f"Deleted {path}."}


_brain_tool = None


def brain_tool():
    """Function declarations the model sees. Built on first use so an SDK quirk can't stop the bot booting."""
    global _brain_tool
    if _brain_tool is None:
        S, T = gt.Schema, gt.Type

        def obj(props, required):
            return S(type=T.OBJECT, properties=props, required=required)

        def s(desc):
            return S(type=T.STRING, description=desc)

        path = s("Relative file path inside the project, e.g. index.html or css/style.css")
        _brain_tool = gt.Tool(function_declarations=[
            gt.FunctionDeclaration(name="list_files", description="List every file in the project with its size."),
            gt.FunctionDeclaration(name="read_file", description="Read a text file from the project.",
                                   parameters=obj({"path": path}, ["path"])),
            gt.FunctionDeclaration(
                name="write_file",
                description="Create a file or completely replace it with the full content given.",
                parameters=obj({"path": path, "content": s("The COMPLETE file content.")}, ["path", "content"])),
            gt.FunctionDeclaration(
                name="replace_in_file",
                description="Make a small edit: replace one exact piece of text in a file. old_text must match exactly once.",
                parameters=obj({"path": path, "old_text": s("Exact existing text to replace."),
                                "new_text": s("The replacement text.")}, ["path", "old_text", "new_text"])),
            gt.FunctionDeclaration(name="delete_file", description="Delete a file from the project.",
                                   parameters=obj({"path": path}, ["path"])),
        ])
    return _brain_tool


def brain_config(model, system):
    """make_config() plus the tools, agent-level thinking and a hard HTTP timeout."""
    cfg = make_config(model, system, BRAIN_MAX_OUTPUT)
    cfg.tools = [brain_tool()]
    try:
        cfg.automatic_function_calling = gt.AutomaticFunctionCallingConfig(disable=True)
    except Exception:
        pass
    try:   # make_config used "minimal" thinking; agent work does better with a little more
        if getattr(cfg.thinking_config, "thinking_level", None) is not None:
            cfg.thinking_config = gt.ThinkingConfig(thinking_level=BRAIN_THINKING)
    except Exception:
        pass
    try:   # a hung request must not pin a worker thread forever
        cfg.http_options = gt.HttpOptions(timeout=150_000)
    except Exception:
        pass
    return cfg


class BrainError(Exception):
    """args[0] is 'cancelled' (/stop) or 'busy' (the AI kept failing)."""


_TRANSIENT = ("503", "unavailable", "429", "resource_exhausted", "deadline", "timed out", "timeout",
              "internal", "overloaded")


def _brain_call(models, chosen, system, contents, cancel):
    """One model call with retries -> (model_used, response). Once a model has answered, the task sticks
    to it (its thought signatures live in `contents`), so only the first call may fall back."""
    for model in ([chosen] if chosen else models):
        for attempt in range(3):
            if cancel.is_set():
                raise BrainError("cancelled")
            limiter.acquire()
            try:
                r = client.models.generate_content(model=model, contents=contents,
                                                   config=brain_config(model, system))
                return model, r
            except Exception as e:
                msg = str(e)
                log.warning("[brain %s] %s", model, msg[:200])
                transient = any(x in msg.lower() for x in _TRANSIENT)
            finally:
                limiter.release()
            if not transient:
                break           # a bad request won't get better by retrying; try the next model
            if attempt < 2:
                time.sleep(2 * (attempt + 1) + random.random())
    raise BrainError("busy")


def _tool_label(name, args, res):
    icon = {"write_file": "📄", "replace_in_file": "✏️", "delete_file": "🗑", "read_file": "👀",
            "list_files": "📂"}.get(name, "🔧")
    path = str(args.get("path", ""))[:60]
    label = f"{icon} {path}" if path else f"{icon} {name.replace('_', ' ')}"
    return f"⚠️ {label}: {str(res['error'])[:70]}" if "error" in res else label


def brain_loop(tools, system, contents, status, models, cancel):
    """Worker thread: model <-> tools until the model answers in plain text. Appends to `contents`.
    `status` is {"step": int, "lines": [str]}, read by the Telegram side for live progress.
    Returns {"text", "steps", "limit" (hit BRAIN_MAX_STEPS), "error" (None | 'cancelled' | 'busy' | 'empty' | 'quota')}."""
    out = {"text": "", "steps": 0, "limit": False, "error": None}
    chosen, empty, spent = None, 0, 0
    plan = plan_of(tools.uid)
    status["max"] = plan["steps"] or BRAIN_MAX_STEPS
    for step in range(1, status["max"] + 1):
        if cancel.is_set():
            out["error"] = "cancelled"
            return out
        if token_block(tools.uid):
            out["error"] = "quota"
            return out
        if plan["task_tokens"] and spent >= plan["task_tokens"]:
            break                                  # per-task budget used up: keep the work
        status["step"] = step
        try:
            chosen, r = _brain_call(models, chosen, system, contents, cancel)
        except BrainError as e:
            out["error"] = str(e)
            return out
        add_usage(tools.uid, "tokens", tokens_of(r))
        spent += tokens_of(r)
        if not out["steps"]:                       # counted here so /stop can't dodge it
            add_usage(tools.uid, "agent", 1)
        out["steps"] = step
        cand = r.candidates[0] if getattr(r, "candidates", None) else None
        parts = list(cand.content.parts or []) if cand and cand.content else []
        calls = [p.function_call for p in parts if getattr(p, "function_call", None)]
        text = "".join(p.text for p in parts
                       if getattr(p, "text", None) and not getattr(p, "thought", False)).strip()
        if not calls:
            if text:                       # plain answer, no more tools: done
                out["text"] = text
                return out
            empty += 1
            if empty >= 2:
                out["error"] = "empty"
                return out
            continue                       # nothing came back; ask once more
        contents.append(cand.content)      # keep the model turn exactly as returned (thought signatures)
        replies = []
        for fc in calls:
            if cancel.is_set():
                out["error"] = "cancelled"
                return out
            args = dict(fc.args or {})
            res = tools.run(fc.name, args)
            status["lines"].append(_tool_label(fc.name, args, res))
            replies.append(gt.Part.from_function_response(name=fc.name, response=res))
        contents.append(gt.Content(role="user", parts=replies))
    out["limit"] = True
    return out


# ---------- running requests (chat and Agent) ----------
def hist_key(uid):
    st = get_state(uid)
    return (uid, "brain", st["project"]) if st["mode"] == "brain" else (uid, "chat")


def access_block(uid, image, audio, search):
    """Why this request isn't allowed on the user's plan, or None."""
    p = plan_of(uid)
    if search and not p["search"]:
        return "🔒 Live web search is on Premium and Ultra. /plans"
    if audio and not p["voice"]:
        return "🔒 Voice notes are on Premium and Ultra. /plans"
    if image and p["images"] == 0:
        return "🔒 Image upload is on paid plans. /plans"
    if image and p["images"] is not None and used(uid, "image", DAY) >= p["images"]:
        return f"You've used all {p['images']} images for the last 24 hours."
    return token_block(uid)


async def handle_prompt(update, context, prompt, image=None, audio=None, search=False):
    """Routes a request to Agent or Chat; any unexpected error still gets a reply instead of silence."""
    uid = update.effective_user.id
    try:
        problem = busy_reason(uid) or access_block(uid, image, audio, search)
        if problem:
            await update.message.reply_text(problem)
            return
        await reward_referral(context, uid)
        if get_state(uid)["mode"] == "brain" and not search:
            await run_brain(update, context, prompt, image, audio)
        else:
            await run_chat(update, context, prompt, image, audio, search)
    except Exception:
        log.exception("request failed")
        try:
            await update.message.reply_text("⚠️ Something went wrong. Please try again.")
        except TelegramError:
            pass


async def placeholder(update, uid, text):
    """Sends the progress message of a just-started job; if that fails, the job is cancelled."""
    try:
        return await update.message.reply_text(text)
    except BaseException:
        stop_current(uid)
        current.pop(uid, None)
        raise


# ---------- personal style profile (Premium and Ultra) ----------
STYLE_RULES = """You keep a short profile of how ONE user likes to communicate, so an assistant can match their style.
Update the profile from the existing one and the user's latest messages. Rules:
- At most 120 words, as short plain notes: the language(s) they write in, formality, humor, how long their messages are, whether they want short or detailed answers, emoji use, and the topics and interests they have clearly stated themselves.
- Describe style and things the user said themselves. Never guess or infer traits. Never record health, money, politics, religion, sexuality, ID or contact details, or private details about other people.
- Keep what is still true and drop what the new messages contradict. If there is nothing useful yet, output exactly: (none yet)
Output ONLY the profile."""


def style_row(uid):
    r = db.fetchone("SELECT profile, n, enabled FROM styles WHERE user_id=?", (uid,))
    return {"profile": r[0] or "", "n": r[1] or 0, "enabled": r[2] != 0} if r else {"profile": "", "n": 0, "enabled": True}


def style_system(uid):
    """System prompt for chat: the base prompt plus this user's style notes (plans that have the feature)."""
    base = BASE_PROMPT + FORMAT_RULE
    if not plan_of(uid)["style"]:
        return base
    st = style_row(uid)
    if st["enabled"] and st["profile"] and st["profile"] != "(none yet)":
        base += ("\n\nNotes about this user's communication style (match their tone, length and format; "
                 "stay honest and don't simply agree with them):\n" + st["profile"])
    return base


def style_update(uid, texts):
    """One small model call that rewrites the profile. Runs in a worker thread. True if it saved something."""
    prompt = (f"Existing profile:\n{style_row(uid)['profile'] or '(none yet)'}\n\nThe user's latest messages:\n"
              + "\n---\n".join(t[:600] for t in texts))
    for model in model_order()[:2]:
        limiter.acquire()
        try:
            r = client.models.generate_content(model=model, contents=prompt, config=make_config(model, STYLE_RULES, 400))
            add_usage(uid, "tokens", tokens_of(r))
            text = (r.text or "").strip()[:800]
            if text:
                with db_lock:
                    db.execute("INSERT INTO styles(user_id, profile, n, enabled, updated) VALUES(?,?,0,1,?) "
                               "ON CONFLICT (user_id) DO UPDATE SET profile=EXCLUDED.profile, updated=EXCLUDED.updated",
                               (uid, text, time.time()))
                    db.commit()
                return True
        except Exception as e:
            log.warning("style update [%s]: %s", model, str(e)[:150])
        finally:
            limiter.release()
    return False


async def style_after_chat(context, uid, hist):
    """After a chat answer: every N messages, refresh the user's style profile in the background."""
    every = plan_of(uid)["style"]
    try:
        if not every or token_block(uid):
            return
        with db_lock:
            db.execute("INSERT INTO styles(user_id, n, enabled) VALUES(?,1,1) "
                       "ON CONFLICT (user_id) DO UPDATE SET n = styles.n + 1", (uid,))
            db.commit()
        st = style_row(uid)
        if not st["enabled"] or st["n"] % every:
            return
        texts = [m["content"] for m in hist if m["role"] == "user"][-every:]
        if await asyncio.to_thread(style_update, uid, texts) and not st["profile"]:
            await context.bot.send_message(uid, "🧠 I've started learning your writing style so my replies fit you better "
                                                "(a Premium/Ultra feature). See it, pause it or delete it any time with /mystyle.")
    except Exception:
        log.exception("style profile failed")


async def cmd_mystyle(update, context):
    uid = update.effective_user.id
    if not plan_of(uid)["style"]:
        await update.message.reply_text("🔒 Learning your personal style is on Premium and Ultra. /plans")
        return
    a = context.args[0].lower() if context.args else ""
    if a == "reset":
        with db_lock:
            db.execute("DELETE FROM styles WHERE user_id=?", (uid,))
            db.commit()
        await update.message.reply_text("🧹 Your style profile is deleted. I'll start learning again from scratch.")
        return
    if a in ("on", "off"):
        with db_lock:
            db.execute("INSERT INTO styles(user_id, n, enabled) VALUES(?,0,?) "
                       "ON CONFLICT (user_id) DO UPDATE SET enabled=EXCLUDED.enabled", (uid, int(a == "on")))
            db.commit()
        await update.message.reply_text("✅ Style learning is on." if a == "on" else
                                        "⏸ Style learning is paused (your profile is kept; /mystyle reset deletes it).")
        return
    st = style_row(uid)
    shown = st["profile"] if st["profile"] and st["profile"] != "(none yet)" else "Nothing yet — I learn as we chat."
    await update.message.reply_text(
        f"🧠 <b>Your style profile</b> ({'on' if st['enabled'] else 'paused'})\n<blockquote>{esc(shown)}</blockquote>\n"
        "It only notes how you write and what you told me you like — nothing sensitive.\n"
        "/mystyle off · /mystyle on · /mystyle reset", parse_mode=ParseMode.HTML)


async def run_chat(update, context, prompt, image=None, audio=None, search=False):
    uid = update.effective_user.id
    hist = history((uid, "chat"))
    hist.append({"role": "user", "content": ("[Photo attached] " if image else "[Voice note] " if audio else "") + prompt})
    del hist[:-plan_of(uid)["memory"]]
    box = {"text": ""}

    def on_chunk(t):
        box["text"] = t

    if image:
        add_usage(uid, "image", 1)
    task, cancel = start_job(uid, ask_gemini, uid, style_system(uid), list(hist), CHAT_TOKENS, image,
                             model_order(), on_chunk, audio, search)
    sent = await placeholder(update, uid, f"{SPARKLE[0]} Thinking")

    async def animate():
        tick = 0
        while True:
            await asyncio.sleep(1.0)   # Telegram allows roughly one edit per second per chat
            tick += 1
            if tick % 4 == 1:
                try:
                    await context.bot.send_chat_action(chat_id=update.effective_chat.id, action="typing")
                except TelegramError:
                    pass
            star, cur = SPARKLE[tick % len(SPARKLE)], box["text"]
            if cur:
                view = cur if len(cur) <= 3500 else "…" + cur[-3500:]
                await safe_edit(sent, md_to_html(f"{view} {star}"))
            else:
                await safe_edit(sent, f"{star} Thinking" + "." * (tick % 4), html_mode=False)

    anim = asyncio.create_task(animate())
    try:
        text = await task
    except asyncio.CancelledError:
        hist.pop()
        pending[uid] = (prompt, search)
        await safe_edit(sent, "🛑 Stopped. /continue resumes.", html_mode=False)
        return
    finally:
        anim.cancel()
        current.pop(uid, None)
    if text is None:
        hist.pop()
        pending[uid] = (prompt, search)
        await safe_edit(sent, "⚠️ The AI is busy or out of quota. Try /continue in a minute.", html_mode=False)
        return
    pending.pop(uid, None)
    hist.append({"role": "assistant", "content": text})
    await deliver(sent, update, text)
    if plan_of(uid)["style"]:
        context.application.create_task(style_after_chat(context, uid, list(hist)))


def ensure_brain_project(uid):
    """(project, None): the active one or a fresh project-N. (None, reason) if the plan has no room."""
    name = get_state(uid)["project"]
    if not name:
        existing, n = list_projects(uid), 1
        while f"project-{n}" in existing:
            n += 1
        name = f"project-{n}"
        problem = create_project(uid, name)
        if problem:
            return None, problem
        set_state(uid, project=name)
    return name, None


async def run_brain(update, context, prompt, image=None, audio=None):
    uid = update.effective_user.id
    project = get_state(uid)["project"]
    if not project:
        await update.message.reply_text("🤖 Agent needs a project. Open /start and tap 🤖 Agent, or send /new name.")
        return
    models = model_order(brain=True)
    if not models:
        await update.message.reply_text("🤖 No model with tool support is configured (GEMINI_MODELS has only Gemma).")
        return
    tasks = plan_of(uid)["tasks"]
    if tasks is not None and used(uid, "agent", DAY) >= tasks:
        await update.message.reply_text(f"You've used your {tasks} Agent task(s) for the last 24 hours. "
                                        "Chat still works (/chat), or see /plans.")
        return
    hist = history((uid, "brain", project))
    hist.append({"role": "user", "content": ("[Photo attached] " if image else "[Voice note] " if audio else "") + prompt})
    del hist[:-plan_of(uid)["memory"]]
    system = (f"{BASE_PROMPT}\n\n{BRAIN_RULES}\n\nProject '{project}' files at the start of this task:\n"
              f"{project_tree(uid, project)}")
    contents = to_gemini(list(hist))
    if image:
        contents[-1].parts.append(gt.Part.from_bytes(data=image, mime_type="image/jpeg"))
        add_usage(uid, "image", 1)
    if audio:
        contents[-1].parts.append(gt.Part.from_bytes(data=audio, mime_type="audio/ogg"))
    tools, status = BrainTools(uid, project), {"step": 0, "lines": []}
    loop = asyncio.get_running_loop()

    task, cancel = start_job(uid, brain_loop, tools, system, contents, status, models)
    sent = await placeholder(update, uid, f"{SPARKLE[0]} Working")

    async def animate():
        tick = 0
        while True:
            await asyncio.sleep(1.5)
            tick += 1
            if tick % 3 == 1:
                try:
                    await context.bot.send_chat_action(chat_id=update.effective_chat.id, action="typing")
                except TelegramError:
                    pass
            head = f"{SPARKLE[tick % len(SPARKLE)]} Working · step {status['step']}/{status.get('max', '?')}"
            lines = status["lines"][-10:]
            await safe_edit(sent, head + ("\n" + "\n".join(lines) if lines else ""), html_mode=False)

    anim = asyncio.create_task(animate())
    try:
        result = await task
    except asyncio.CancelledError:      # /stop
        hist.pop()
        pending[uid] = (prompt, False)
        await safe_edit(sent, "🛑 Stopped. Files saved so far are kept. /continue resumes.", html_mode=False)
        return
    finally:
        anim.cancel()
        current.pop(uid, None)

    changed, err = tools.changed, result["error"] if result else "cancelled"
    if err:
        hist.pop()
        pending[uid] = (prompt, False)
        why = {"busy": "The AI is busy or out of quota.", "empty": "The AI returned an empty answer.",
               "cancelled": "Stopped.", "quota": token_block(uid) or "Token limit reached."
               }.get(err, "Something went wrong.")
        saved = f" {len(changed)} file(s) were already saved." if changed else ""
        retry = "" if err == "quota" else " Try /continue in a minute."
        await safe_edit(sent, f"⚠️ {why}{saved}{retry}", html_mode=False)
        return
    text = result["text"]
    if result["limit"]:     # step cap reached: keep the work, let the user continue
        text = "I reached the limit for one task. Everything so far is saved. Send /continue to carry on (it counts as a new task)."
        pending[uid] = ("Continue the previous task where you left off and finish it.", False)
    else:
        pending.pop(uid, None)
    hist.append({"role": "assistant",
                 "content": text + (f"\n[Files changed: {', '.join(changed[:20])}]" if changed else "")})
    note = f"\n\n📝 {len(changed)} file(s) saved. /zip downloads the project." if changed else ""
    await deliver(sent, update, (text + note).strip())

# ---------- subscriptions UI ----------
def esc(x):
    return _html.escape(str(x))


def date_str(ts):
    return time.strftime("%d %b %Y %H:%M UTC", time.gmtime(ts))


# Premium (custom) emoji slots. The owner sets them from the bot: /start -> ✨ Emojis -> send the emoji.
# Until a slot is set, the normal emoji is used. slot -> (normal emoji, label in the menu)
EMOJI_SLOTS = {"diamond": ("💎", "diamond (plans, Subscriptions)"), "usage": ("📊", "My account"),
               "back": ("⬅️", "Back (all menus)"), "chat": ("💬", "Chat"), "agent": ("🤖", "Agent"),
               "projects": ("📁", "My projects"), "gift": ("🎁", "Invite friends"), "zip": ("📦", "Download ZIP"),
               "newchat": ("🆕", "New chat"), "stop": ("🛑", "Stop"), "help": ("❓", "Help"),
               "admin": ("🛠", "Admin"), "model": ("🧩", "Model"), "emojis": ("✨", "Emojis"),
               "new": ("➕", "New project"), "delete": ("🗑", "Delete / Take down"),
               "folder": ("📂", "Project in the list"), "submit": ("✅", "Submit transaction ID"),
               "retry": ("🔁", "Submit again"), "stars": ("⭐", "Stars (payment button)"),
               "ton": ("💎", "TON / Tonkeeper (payment button)"), "usdt": ("🟢", "USDT / Binance (payment button)"), "pay": ("🟢", "Payment screen title")}


_emoji_pause = {"until": 0.0}


def emoji_id(slot):
    """The saved Premium emoji id of a slot. Saved ids are never deleted automatically: if Telegram stops
    accepting them (e.g. the owner's Premium ran out) the normal emoji is shown until they work again."""
    if time.time() < _emoji_pause["until"] or get_setting("emoji_off"):
        return ""
    return get_setting("emoji:" + slot) or ""


def note_emoji_error(e):
    """Call with a Telegram error: if it is about custom emoji, pause them for 10 minutes. True if it was."""
    if "emoji" in str(e).lower():
        _emoji_pause["until"] = time.time() + 600
        log.warning("Premium emoji rejected, using normal emoji for 10 minutes: %s", e)
        return True
    return False


def emoji_html(slot):
    """The emoji for use inside message text."""
    eid, default = emoji_id(slot), EMOJI_SLOTS[slot][0]
    return f'<tg-emoji emoji-id="{eid}">{default}</tg-emoji>' if eid else default


def emoji_button(slot, text, callback_data=None, green=False, url=None):
    """Button with the slot's emoji (custom icon if set); a link button when url is given. Needs
    python-telegram-bot 22.7+ for the custom icon and the green colour; older versions fall back to a
    plain button with the normal emoji."""
    eid, default = emoji_id(slot), EMOJI_SLOTS[slot][0]
    target = dict(url=url) if url else dict(callback_data=callback_data)
    attempts = [(text, dict(icon_custom_emoji_id=eid))] if eid else []
    attempts.append((f"{default} {text}", {}))
    for label, extra in attempts:
        for colour in ([dict(style="success")] if green else []) + [{}]:
            try:
                return Btn(label, **target, **extra, **colour)
            except TypeError:
                continue


def plan_lines(pid):
    p = PLANS[pid]
    gb = f"{p['storage'] // MB} MB"
    week = (f"<b>{fmt_tokens(p['week'])} tokens / rolling week</b>" if p["week"]
            else "<b>No weekly token limit</b>")
    lines = [f"{p['projects']} projects · {gb} total storage", f"Chat + Agent modes · remembers the last {p['memory']} messages · ZIP downloads",
             f"{week} · {fmt_tokens(p['month'])} / rolling 30 days",
             f"Agent: {p['tasks']} task{'s' if p['tasks'] > 1 else ''} / day · up to {p['steps']} steps and "
             f"{fmt_tokens(p['task_tokens'])} tokens each"]
    if pid == "free":
        lines += ["Image upload: paid plans only", "Web search &amp; voice notes: Premium &amp; up"]
    elif pid == "ultra":
        lines += ["Upload &amp; import .zip projects (up to 20 MB)", "<b>Unlimited image uploads</b>",
                  "Live web search &amp; fetch", "<b>Voice-note transcription</b>"]
    else:
        lines += ["Upload &amp; import .zip projects (up to 20 MB)", f"{p['images']} image uploads / day"]
        if pid == "premium":
            lines += ["Live web search &amp; fetch", "<b>Voice-note transcription</b>"]
    if pid != "free":
        levels = {"pro": "Mid", "premium": "Mid, High", "ultra": "Mid, High, Ultra"}[pid]
        lines.append(f"🧠 <b>Think Deeper</b>: {levels} (uses 1.5x tokens)")
    if pid == "ultra":
        lines.append(f"🌐 <b>Website publishing</b>: up to {MAX_SITES} live links")
    if p.get("style"):
        lines.append("🧠 <b>Learns your style</b> — replies match how you write")
    return "\n".join(lines)


# Texts the owner can change from inside Telegram with /setmsg (key -> max length). HTML is allowed.
MSG_KEYS = {"panel_tagline": 150, "panel_features": 450, "plans_intro": 500, "plans_footer": 500,
            "plan_free": 600, "plan_pro": 600, "plan_premium": 600, "plan_ultra": 600}


def default_msg(key):
    if key == "panel_tagline":
        return "Chat and build, all in one bot."
    if key == "panel_features":
        return (f"{emoji_html('chat')} <b>Chat</b> — explore, learn, and solve problems.\n"
                f"{emoji_html('agent')} <b>Agent</b> — build and edit real project files.\n"
                f"{emoji_html('zip')} <b>Export</b> — take your work with you as a ZIP.")
    if key == "plans_intro":
        return "Choose the space that fits your projects."
    if key == "plans_footer":
        return (f"Paid plans run for the time you buy (1 month). "
                "Buying the same plan again adds time. Existing projects are never deleted on expiry.\n"
                "<i>Pay with Telegram Stars, TON (Tonkeeper or any wallet) or USDT on BEP-20.</i>")
    return plan_lines(key[len("plan_"):])


def msg(key):
    """The owner's custom text for this key, or the built-in default."""
    return get_setting("msg:" + key) or default_msg(key)


STARS_ON = any(STARS.values())


def view_duration(uid, plan):
    """Every duration with all payment methods side by side, so nobody thinks Stars is the only way."""
    p, owner = PLANS[plan], uid == ADMIN_ID
    rows = []
    for days in DURATIONS:
        was = f" (was ${price_usd(plan, days, pct=0)})" if discount(uid)[0] else ""
        rows.append([Btn(f"━━ {dur_label(days)} · ${price_usd(plan, days, uid)}{was} ━━", callback_data="noop")])
        row = []
        if STARS.get(plan):
            row.append(emoji_button("stars", f"{stars_price(plan, days, uid)} Stars", f"stars:{plan}:{days}"))
        if TON_ADDRESS or owner:
            row.append(emoji_button("ton", "TON" + ("" if TON_ADDRESS else " ✗"), f"ton:{plan}:{days}" if TON_ADDRESS else "noop"))
        if PAY_ADDRESS or owner:
            row.append(emoji_button("usdt", "USDT" + ("" if PAY_ADDRESS else " ✗"), f"buy:{plan}:{days}" if PAY_ADDRESS else "noop"))
        rows.append(row)
    rows.append([emoji_button("back", "Back", "plans")])
    mine = plan_id(uid)
    warn = (f"\n⚠️ This replaces your {PLANS[mine]['name']} plan; its remaining time is not carried over."
            if mine not in ("free", plan) and uid != ADMIN_ID else "")
    hint = "\n<i>Owner: ✗ = not set up (add TON_ADDRESS / PAY_ADDRESS).</i>" if owner and not (TON_ADDRESS and PAY_ADDRESS) else ""
    return (f"{emoji_html('diamond')} <b>{p['name']}</b> — monthly plan, pick how to pay\n{offer_banner(uid)}"
            f"Stars, TON (Tonkeeper) or USDT (Binance, BEP-20). Buying the same plan again adds time "
            f"(2 × 1 month = 60 days).{warn}{hint}"), Markup(rows)


def view_methods(uid, plan, days):
    rows = []
    if STARS.get(plan):
        rows.append([emoji_button("stars", f"Telegram Stars · {stars_price(plan, days, uid)}", f"stars:{plan}:{days}")])
    owner = uid == ADMIN_ID      # the owner also sees methods that aren't set up yet, so a missing env is obvious
    if TON_ADDRESS or owner:
        rows.append([emoji_button("ton", "TON / Tonkeeper" + ("" if TON_ADDRESS else " (owner: set TON_ADDRESS)"),
                                  f"ton:{plan}:{days}" if TON_ADDRESS else "noop")])
    if PAY_ADDRESS or owner:
        rows.append([emoji_button("usdt", f"USDT / Binance (BEP-20) · ${price_usd(plan, days, uid)}"
                                  + ("" if PAY_ADDRESS else " (owner: set PAY_ADDRESS)"),
                                  f"buy:{plan}:{days}" if PAY_ADDRESS else "noop")])
    rows.append([emoji_button("back", "Back", f"pick:{plan}")])
    return (f"{emoji_html('diamond')} <b>{PLANS[plan]['name']} · {dur_label(days)}</b> — ${price_usd(plan, days, uid)}\n{offer_banner(uid)}"
            "Choose how to pay:"), Markup(rows)


def view_plans(uid):
    mine = plan_id(uid)
    pct = discount(uid)[0]
    blocks = []
    for pid, p in PLANS.items():
        price = ((f"<s>${p['price']}</s> ${price_usd(pid, PLAN_DAYS, uid)}" if pct else f"${p['price']}")
                 + f" / {PLAN_DAYS} days") if p["price"] else "Free"
        tag = " · <i>current</i>" if pid == mine and uid != ADMIN_ID else ""
        icon = f"{emoji_html('diamond')} " if p["price"] else ""
        # <blockquote> is the highlighted box with the coloured bar; its colour is set by Telegram
        # (the bot's profile colour), not by the code.
        blocks.append(f"{icon}<b>{p['name']}</b> — {price}{tag}\n<blockquote>{msg('plan_' + pid)}</blockquote>")
    text = (f"{emoji_html('diamond')} <b>Subscriptions</b>\n{offer_banner(uid)}{msg('plans_intro')}\n\n" + "\n".join(blocks)
            + "\n" + msg("plans_footer"))
    rows = []
    if STARS_ON or PAY_ADDRESS or TON_ADDRESS:
        for pid, p in PLANS.items():      # buy buttons for everyone, the owner included (so payments can be tested)
            if p["price"]:
                verb = "Renew" if pid == mine and uid != ADMIN_ID else "Get"
                rows.append([emoji_button("diamond", f"{verb} {p['name']}", f"pick:{pid}", green=True)])
    rows.append([emoji_button("usage", "My usage", "usage"), emoji_button("back", "Back", "panel")])
    return text, Markup(rows)


def view_usage(uid):
    p = plan_of(uid)
    r = db.fetchone("SELECT expires FROM accounts WHERE user_id=?", (uid,))
    def cap(n):
        return fmt_tokens(n) if n is not None else "no limit"
    lines = [f"{emoji_html('usage')} <b>Usage · {p['name']}</b>"]
    if uid != ADMIN_ID and plan_id(uid) != "free":
        lines.append(f"Expires: {date_str(r[0])}")
    lines += [f"Tokens, 7 days: {fmt_tokens(used(uid, 'tokens', 7 * DAY))} of {cap(p['week'])}",
              f"Tokens, 30 days: {fmt_tokens(used(uid, 'tokens', 30 * DAY))} of {cap(p['month'])}"]
    if uid != ADMIN_ID:
        lines += [f"Agent tasks, 24 h: {used(uid, 'agent', DAY)} of {p['tasks']}",
                  f"Projects: {len(list_projects(uid))} of {p['projects']}",
                  f"Storage: {storage_used(uid) / MB:.1f} of {p['storage'] // MB} MB"]
        if p["images"] != 0:
            total = p["images"] if p["images"] is not None else "no limit"
            lines.append(f"Image uploads, 24 h: {used(uid, 'image', DAY)} of {total}")
    return "\n".join(lines), Markup([[emoji_button("diamond", "Subscriptions", "plans")],
                                     [emoji_button("back", "Back", "panel")]])


def view_order(order, replaces=None):
    left = max(0, int((order["expires"] - time.time()) // 60 + 1))
    support = f"{esc(SUPPORT)} " if SUPPORT else "the bot owner "
    warn = (f"\n⚠️ This replaces your {replaces} plan; its remaining time is not carried over.\n"
            if replaces else "")
    text = (f"{emoji_html('pay')} <b>{esc(BOT_NAME)} {PLANS[order['plan']]['name']} · {dur_label(order['days'])} — USDT (BEP-20)</b>\n"
            f"Order #{order['id']}\n{warn}\n"
            f"Send exactly this amount:\n<code>{amount_text(order['amount'])}</code> USDT\n\n"
            f"To this address, on BNB Smart Chain (BEP-20):\n<code>{PAY_ADDRESS}</code>\n\n"
            "USDT on BEP-20 only. Another network or another token cannot be credited.\n"
            f"Credited after {CONFIRMATIONS} confirmations, usually under a minute.\n\n"
            "Once you have sent it, tap “Submit transaction ID” and paste your transaction hash — that is "
            "how a USDT payment is verified. The exact amount is credited automatically. If a "
            "withdrawal fee leaves it up to <code>1</code> USDT short, it can still be credited after a "
            "manual check.\n\n"
            f"This request is valid for {left} more minutes. Submit your transaction ID once you have sent it.\n\n"
            f"Paid but not credited? Send {support}your order number #{order['id']} and your transaction ID, "
            "and it'll be verified by hand.")
    return text, Markup([[emoji_button("submit", "Submit transaction ID", f"pay:tx:{order['id']}")],
                         [emoji_button("back", "Plans", "plans")]])


async def notify_owner(context, text, markup=None):
    try:
        await context.bot.send_message(ADMIN_ID, text, reply_markup=markup, parse_mode=ParseMode.HTML,
                                       link_preview_options=NO_PREVIEW)
    except TelegramError as e:
        log.warning("couldn't notify the owner: %s", e)


async def submit_tx(update, context, oid, text):
    uid = update.effective_user.id
    m = re.search(r"(?<![0-9a-fA-F])0x[0-9a-fA-F]{64}(?![0-9a-fA-F])", text)
    if not m:
        await update.message.reply_text("That doesn't look like a transaction hash (0x followed by 64 "
                                        "characters). Tap “Submit transaction ID” to try again.")
        return
    if uid in checking:
        await update.message.reply_text("Still checking your last submission.")
        return
    checking.add(uid)
    again = Markup([[emoji_button("retry", "Submit again", f"pay:tx:{oid}")]])
    try:
        sent = await update.message.reply_text("🔎 Checking the blockchain…")
        for attempt in range(6):
            try:
                state, info = await asyncio.to_thread(verify_payment, oid, uid, m.group(0))
                break
            except PayError as e:
                msg = str(e)
                if attempt < 5 and "confirmations" in msg:
                    await safe_edit(sent, f"⏳ {msg}", html_mode=False)
                    await asyncio.sleep(10)
                    continue
                await safe_edit(sent, f"⚠️ {msg}", markup=again, html_mode=False)
                return
        order = get_order(oid)
        if state == "paid":
            await safe_edit(sent, f"✅ Payment received. {PLANS[order['plan']]['name']} is active until "
                                  f"{date_str(info)}.", html_mode=False)
            await notify_owner(context, f"💰 Order #{oid} paid: {order['plan']} · user <code>{uid}</code> · "
                                        f"<code>{order['tx']}</code>")
        else:
            await safe_edit(sent, f"🕵️ Order #{oid} needs a manual check. The owner has been notified.",
                            html_mode=False)
            await notify_owner(
                context, f"🕵️ <b>Check order #{oid}</b> ({order['plan']}, user <code>{uid}</code>)\n{esc(info)}\n"
                         f"https://bscscan.com/tx/{order['tx']}\nConfirm the sender before approving.",
                Markup([[Btn("✅ Approve", callback_data=f"adm:ok:{oid}"),
                         Btn("❌ Reject", callback_data=f"adm:no:{oid}")]]))
    finally:
        checking.discard(uid)


# ---------- TON payments (Tonkeeper, any TON wallet) ----------
# Env: TON_ADDRESS (your TON wallet; TON payments are off without it)
# Tolerant lookup: TON_ADDRESS, ton-address, TON ADDRESS ... all work; quotes and spaces around the value are dropped.
TON_ADDRESS = next((v.strip().strip("\"'").strip() for k, v in os.environ.items()
                    if re.sub(r"[^A-Z]", "", k.upper()) == "TONADDRESS" and v.strip()), "")
TONCENTER = "https://toncenter.com/api/v2"
TON_TOLERANCE = 10_000_000          # 0.01 TON short is accepted (rounding)
_ton_rate = {"v": 0.0, "ts": 0.0}


def http_json(url, headers=None):
    req = urllib.request.Request(url, headers={"User-Agent": "bot/1.0", **(headers or {})})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


_RATE_SOURCES = (   # first one that answers wins; several, because some hosts are blocked or rate-limited per region
    ("https://api.coingecko.com/api/v3/simple/price?ids=the-open-network&vs_currencies=usd",
     lambda d: d["the-open-network"]["usd"]),
    ("https://www.okx.com/api/v5/market/ticker?instId=TON-USDT", lambda d: d["data"][0]["last"]),
    ("https://api.kucoin.com/api/v1/market/orderbook/level1?symbol=TON-USDT", lambda d: d["data"]["price"]),
    ("https://api.binance.com/api/v3/ticker/price?symbol=TONUSDT", lambda d: d["price"]),
    ("https://api.bybit.com/v5/market/tickers?category=spot&symbol=TONUSDT", lambda d: d["result"]["list"][0]["lastPrice"]),
)


def ton_usd():
    """Price of 1 TON in USD (cached 5 min); the last known price is used if every source fails."""
    if time.time() - _ton_rate["ts"] < 300 and _ton_rate["v"]:
        return _ton_rate["v"]
    for url, pick in _RATE_SOURCES:
        try:
            v = float(pick(http_json(url)))
            if v > 0:
                _ton_rate.update(v=v, ts=time.time())
                return v
        except Exception as e:
            log.warning("TON rate from %s failed: %s", url.split("/")[2], str(e)[:120])
    return _ton_rate["v"]


def ton_row(oid):
    r = db.fetchone("SELECT id, user_id, plan, nano, comment, created, expires, status, COALESCE(days, 30) "
                    "FROM ton_orders WHERE id=?", (oid,))
    return dict(zip(("id", "user_id", "plan", "nano", "comment", "created", "expires", "status", "days"), r)) if r else None


def create_ton_order(uid, plan, days=PLAN_DAYS):
    price = price_usd(plan, days, uid) if PLANS[plan]["price"] and days in DURATIONS else None
    if not TON_ADDRESS or not price:
        raise PayError("TON payments aren't available right now.")
    rate = ton_usd()
    if not rate:
        raise PayError("Couldn't get the TON price right now. Try again in a minute.")
    nano = int((Decimal(price) / Decimal(str(rate)) * 100).to_integral_value(rounding='ROUND_CEILING')) * 10_000_000   # up to 0.01 TON
    now = time.time()
    with db.transaction():
        n = db.fetchone("SELECT COUNT(*) FROM ton_orders WHERE user_id=? AND created>?", (uid, now - DAY))[0]
        if n >= MAX_ORDERS_PER_DAY:
            raise PayError("Too many orders today. Use your latest one, or try again tomorrow.")
        db.execute("UPDATE ton_orders SET status='cancelled' WHERE user_id=? AND status='pending'", (uid,))
        oid = db.fetchone("SELECT COALESCE(MAX(id), 0) + 1 FROM ton_orders")[0]
        comment = "bot" + "".join(secrets.choice(_SLUG_CHARS) for _ in range(10))
        db.execute("INSERT INTO ton_orders(id, user_id, plan, nano, comment, created, expires, status, days) "
                   "VALUES(?,?,?,?,?,?,?,'pending',?)", (oid, uid, plan, nano, comment, now, now + ORDER_TTL, days))
    return ton_row(oid)


def _ton_comment(msg):
    text = msg.get("message")
    if not text:
        try:
            import base64
            text = base64.b64decode((msg.get("msg_data") or {}).get("text", "")).decode("utf-8", "ignore")
        except Exception:
            text = ""
    return (text or "").strip()


def ton_find(order):
    """-> (nano_received, utime, tx_hash) of the incoming transfer carrying the order's comment, or None."""
    url = f"{TONCENTER}/getTransactions?address={TON_ADDRESS}&limit=100&archival=true"
    data = http_json(url)
    if not data.get("ok"):
        raise RuntimeError(str(data)[:200])
    best = None
    for t in data.get("result", []):
        m = t.get("in_msg") or {}
        if _ton_comment(m) == order["comment"] and int(m.get("value") or 0) > 0:
            cand = (int(m["value"]), int(t["utime"]), t["transaction_id"]["hash"])
            best = cand if best is None or cand[0] > best[0] else best
    return best


def verify_ton(oid, uid):
    """Blocking. Returns expires on success; raises PayError otherwise."""
    order = ton_row(oid)
    if not order or order["user_id"] != uid:
        raise PayError("Order not found.")
    if order["status"] == "paid":
        raise PayError("This order is already paid.")
    if order["status"] != "pending":
        raise PayError("This order is no longer open. Start again from /plans.")
    try:
        found = ton_find(order)
    except Exception as e:
        log.warning("toncenter: %s", str(e)[:200])
        raise PayError("Couldn't reach the TON network right now. Tap the button again in a minute.")
    if not found:
        raise PayError("Nothing received yet. TON transfers take 10–30 seconds; tap the button again shortly.")
    value, sent_at, txh = found
    if not order["created"] - CLOCK_SKEW <= sent_at <= order["expires"] + CLOCK_SKEW:
        raise PayError("That transfer wasn't sent while this order was valid. See /paysupport.")
    if value < order["nano"] - TON_TOLERANCE:
        raise PayError(f"Only {value / 1e9:.2f} TON arrived; this order needs {order['nano'] / 1e9:.2f}. "
                       "See /paysupport.")
    with db.transaction():
        order = ton_row(oid)
        if order["status"] != "pending" or db.fetchone("SELECT 1 FROM used_tx WHERE tx=?", ("ton:" + txh,)):
            raise PayError("This order is already paid.")
        db.execute("INSERT INTO used_tx(tx, order_id) VALUES(?,?)", ("ton:" + txh, oid))
        db.execute("UPDATE ton_orders SET status='paid' WHERE id=?", (oid,))
        return grant_plan(uid, order["plan"], order["days"])


def view_ton_order(order):
    left = max(0, int((order["expires"] - time.time()) // 60 + 1))
    amount = f"{order['nano'] / 1e9:.2f}"
    text = (f"💎 <b>{esc(BOT_NAME)} {PLANS[order['plan']]['name']} · {dur_label(order['days'])} — TON</b>\nOrder #{order['id']}\n\n"
            f"Send exactly:\n<code>{amount}</code> TON\n\nTo this address:\n<code>{TON_ADDRESS}</code>\n\n"
            f"<b>With this comment (required):</b>\n<code>{order['comment']}</code>\n\n"
            "The easy way: tap “Open in Tonkeeper” — the address, amount and comment are filled in for you. "
            "Without the comment, I can't match your payment.\n\n"
            f"The TON amount is fixed for this order at today's rate. "
            f"Valid for {left} more minutes. After sending, tap “I've paid”.")
    link = (f"https://app.tonkeeper.com/transfer/{TON_ADDRESS}?amount={order['nano']}&text={order['comment']}")
    return text, Markup([[Btn("💎 Open in Tonkeeper", url=link)],
                         [Btn("✅ I've paid", callback_data=f"ton:chk:{order['id']}")],
                         [emoji_button("back", "Plans", "plans")]])


# ---------- Telegram Stars payments ----------
async def send_stars_invoice(context, uid, plan, days):
    p, price = PLANS[plan], stars_price(plan, days, uid)
    try:   # the invoice sheet itself can't hold custom emoji, so a styled line goes right above it
        await context.bot.send_message(uid, f"{emoji_html('stars')} <b>{p['name']} · {dur_label(days)}</b> — {price} Stars",
                                       parse_mode=ParseMode.HTML)
    except TelegramError:
        pass
    await context.bot.send_invoice(
        chat_id=uid, title=f"{BOT_NAME} {p['name']} · {dur_label(days)}",
        description=f"{p['name']} plan for {dur_label(days)}. Buying the same plan again adds time.",
        payload=f"plan:{plan}:{days}:{uid}", currency="XTR", prices=[LabeledPrice(f"{p['name']} · {dur_label(days)}", price)])


async def on_precheckout(update, context):
    q = update.pre_checkout_query
    ok, err = True, None
    try:
        _, plan, days, owner = q.invoice_payload.split(":")
        days = int(days)
        if (q.currency != "XTR" or plan not in STARS or days not in DURATIONS or not STARS[plan]
                or int(owner) != q.from_user.id or not stars_ok(plan, days, q.total_amount)
                or is_banned(q.from_user.id)):
            ok, err = False, "This invoice is no longer valid. Open /plans and try again."
    except Exception:
        ok, err = False, "Invalid invoice."
    await q.answer(ok=ok, error_message=err)


async def on_paid(update, context):
    m, uid = update.message, update.effective_user.id
    sp = m.successful_payment
    try:
        _, plan, days, owner = sp.invoice_payload.split(":")
        days = int(days)
        assert (sp.currency == "XTR" and plan in STARS and days in DURATIONS and int(owner) == uid
                and stars_ok(plan, days, sp.total_amount))
    except Exception:
        log.error("odd Stars payment from %s: %s", uid, sp)
        await m.reply_text("⚠️ I received a payment I couldn't match to a plan. See /paysupport.")
        await notify_owner(context, f"⚠️ Unmatched Stars payment from <code>{uid}</code>: {esc(sp.invoice_payload)} · "
                                    f"{sp.total_amount} XTR · <code>{esc(sp.telegram_payment_charge_id)}</code>")
        return
    charge = "stars:" + sp.telegram_payment_charge_id
    with db.transaction():
        if db.fetchone("SELECT 1 FROM used_tx WHERE tx=?", (charge,)):
            return                                   # Telegram re-delivered the same payment
        db.execute("INSERT INTO used_tx(tx, order_id) VALUES(?,0)", (charge,))
        expires = grant_plan(uid, plan, days)
    await m.reply_text(f"✅ Payment received. {PLANS[plan]['name']} is active until {date_str(expires)}.")
    await notify_owner(context, f"⭐ Stars payment: {plan} {dur_label(days)} · user <code>{uid}</code> · {sp.total_amount} XTR · "
                                f"<code>{esc(sp.telegram_payment_charge_id)}</code>")


async def cmd_refund(update, context):
    """/refund <user_id> <charge_id> returns the Stars; the plan stays until you /grant free."""
    if update.effective_user.id != ADMIN_ID:
        return
    if len(context.args) != 2 or not context.args[0].isdigit():
        await update.message.reply_text("Usage: /refund <user_id> <telegram_payment_charge_id>")
        return
    try:
        await context.bot.refund_star_payment(int(context.args[0]), context.args[1])
        await update.message.reply_text("✅ Refunded. Use /grant <user_id> free to remove the plan.")
    except TelegramError as e:
        await update.message.reply_text(f"Refund failed: {e}")


# ---------- owner commands ----------
def owner_only(fn):
    async def wrapped(update, context):
        if update.effective_user.id == ADMIN_ID:
            await fn(update, context)
    return wrapped


@owner_only
async def cmd_stats(update, context):
    now = time.time()
    users = db.fetchone("SELECT COUNT(*) FROM accounts")[0]
    paid = db.fetchone("SELECT COUNT(*) FROM accounts WHERE expires>?", (now,))[0]
    tokens = db.fetchone("SELECT COALESCE(SUM(amount),0) FROM usage_log WHERE kind='tokens' AND ts>?",
                         (now - DAY,))[0]
    review = db.fetchall("SELECT id FROM orders WHERE status='review' ORDER BY id")
    active = db.fetchone("SELECT COUNT(DISTINCT user_id) FROM usage_log WHERE ts>? AND user_id<>?",
                         (now - DAY, ADMIN_ID))[0]
    top = await top_users(context.bot)
    days = []
    for i in range(7):
        n = db.fetchone("SELECT COUNT(DISTINCT user_id) FROM usage_log WHERE ts>? AND ts<=? AND user_id<>?",
                        (now - (i + 1) * DAY, now - i * DAY, ADMIN_ID))[0]
        days.append(f"{date_str(now - i * DAY)}: {n}")
    daily = "\n".join(days)
    await update.message.reply_text(
        f"Users: {users}\nActive in last 24 h: {active}\nActive per day (24 h up to each date):\n{daily}\nTop 10 by tokens:\n{top}\n\nActive paid: {paid}\nTokens, 24 h: {fmt_tokens(int(tokens))}\n"
        f"Referrals paid out: {db.fetchone('SELECT COUNT(*) FROM referrals WHERE rewarded=1')[0]}\n"
        f"{pool_text()}\n"
        f"Orders to review: {', '.join('#' + str(r[0]) for r in review) or 'none'}\n\n"
        "/grant <user_id> <pro|premium|ultra|free> [days]\n/approve <order>\n"
        "/ban <user_id> · /unban <user_id> · /refund <user_id> <charge_id>\n"
        "/sale <percent> <hours> — sale for everyone (/sale off to end it)\n"
        "/announce <message> — message all users (preview first) · /emoji on|off\n"
        "/budget <tokens> — cap AI use for all free users together\n"
        "/setmsg · /getmsg · /resetmsg — edit the plans texts", reply_markup=POOL_BUTTON)


BUILD = "2026-12-22-r10"
STARTED = time.time()


@owner_only
async def cmd_diag(update, context):
    """What this running process sees: names only, never values."""
    names = sorted(k for k in os.environ if any(w in k.upper() for w in ("TON", "PAY", "STARS", "ADMIN", "PUBLIC")))
    await update.message.reply_text(
        f"Build: {BUILD}\nStarted: {date_str(STARTED)} ({int((time.time() - STARTED) // 60)} min ago)\n"
        f"TON_ADDRESS read: {'yes, ' + str(len(TON_ADDRESS)) + ' chars' if TON_ADDRESS else 'NO'}\n"
        f"PAY_ADDRESS read: {'yes' if PAY_ADDRESS else 'NO'}\n"
        f"Env names it can see: {', '.join(repr(n) for n in names) or 'none'}")


@owner_only
async def cmd_grant(update, context):
    a = context.args
    try:
        uid, plan = int(a[0]), a[1].lower()
        days = int(a[2]) if len(a) > 2 else PLAN_DAYS
        assert plan in PLANS and 0 < days <= 3650
    except (IndexError, ValueError, AssertionError):
        await update.message.reply_text("Usage: /grant <user_id> <pro|premium|ultra|free> [days]")
        return
    if plan == "free":
        ensure_account(uid)
        with db_lock:
            db.execute("UPDATE accounts SET plan='free', expires=0 WHERE user_id=?", (uid,))
            db.commit()
        await update.message.reply_text(f"{uid} is now on Free.")
    else:
        await update.message.reply_text(f"{uid}: {plan} until {date_str(grant_plan(uid, plan, days))}.")


async def do_approve(context, oid):
    try:
        order, expires = approve_order(oid)
    except PayError as e:
        return f"Order #{oid}: {e}"
    try:
        await context.bot.send_message(order["user_id"], f"✅ Order #{oid} verified. "
                                       f"{PLANS[order['plan']]['name']} is active until {date_str(expires)}.")
    except TelegramError:
        pass
    return f"✅ Order #{oid} approved."


@owner_only
async def cmd_approve(update, context):
    if not context.args or not context.args[0].lstrip("#").isdigit():
        await update.message.reply_text("Usage: /approve <order number>")
        return
    await update.message.reply_text(await do_approve(context, int(context.args[0].lstrip("#"))))


async def set_ban(update, context, banned):
    if not context.args or not context.args[0].isdigit() or int(context.args[0]) == ADMIN_ID:
        await update.message.reply_text("Usage: /ban <user_id> or /unban <user_id>")
        return
    uid = int(context.args[0])
    ensure_account(uid)
    with db_lock:
        db.execute("UPDATE accounts SET banned=? WHERE user_id=?", (int(banned), uid))
        db.commit()
    if banned:
        stop_current(uid)
    await update.message.reply_text(f"{uid} {'banned' if banned else 'unbanned'}.")


@owner_only
async def cmd_ban(update, context):
    await set_ban(update, context, True)


@owner_only
async def cmd_unban(update, context):
    await set_ban(update, context, False)


def msg_help():
    rows = [f"• {k} — {'✏️ custom' if get_setting('msg:' + k) else 'default'}" for k in MSG_KEYS]
    return ("Editable texts:\n" + "\n".join(rows) + "\n\n"
            "/getmsg <key> — show the current text (copy it, edit it)\n"
            "/setmsg <key> <new text> — change it (HTML allowed: <b>bold</b>, <i>italic</i>, <code>code</code>; "
            "line breaks are kept)\n"
            "/resetmsg <key|all> — back to the default")


@owner_only
async def cmd_setmsg(update, context):
    parts = (update.message.text or "").split(None, 2)      # split() would lose the line breaks
    key = parts[1].lower() if len(parts) > 1 else ""
    if key not in MSG_KEYS or len(parts) < 3:
        await update.message.reply_text(msg_help())
        return
    text = parts[2].strip()
    if len(text) > MSG_KEYS[key]:
        await update.message.reply_text(f"Too long: {len(text)} characters, the limit for {key} is {MSG_KEYS[key]}.")
        return
    try:      # show it exactly as users will see it; if Telegram rejects the HTML, nothing is saved
        await update.message.reply_text(text, parse_mode=ParseMode.HTML, link_preview_options=NO_PREVIEW)
    except BadRequest as e:
        await update.message.reply_text(f"Not saved: Telegram can't display that ({e}). Check the HTML tags.")
        return
    set_setting("msg:" + key, text)
    await update.message.reply_text(f"✅ Saved {key}. Open /plans to see it.")


@owner_only
async def cmd_getmsg(update, context):
    key = context.args[0].lower() if context.args else ""
    if key not in MSG_KEYS:
        await update.message.reply_text(msg_help())
        return
    await update.message.reply_text(msg(key))      # plain text, so the tags show and can be copied


@owner_only
async def cmd_resetmsg(update, context):
    key = context.args[0].lower() if context.args else ""
    if key == "all":
        for k in MSG_KEYS:
            set_setting("msg:" + k, None)
        await update.message.reply_text("✅ All texts are back to the defaults.")
    elif key in MSG_KEYS:
        set_setting("msg:" + key, None)
        await update.message.reply_text(f"✅ {key} is back to the default.")
    else:
        await update.message.reply_text(msg_help())


async def cmd_plans(update, context):
    text, markup = view_plans(update.effective_user.id)
    await update.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)


async def cmd_usage(update, context):
    text, markup = view_usage(update.effective_user.id)
    await update.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)


async def cmd_paysupport(update, context):
    o = open_order(update.effective_user.id)
    who = SUPPORT or "the bot owner"
    number = f" #{o['id']}" if o else ""
    await update.message.reply_text(
        f"Payment help: send {who} your order number{number} "
        f"and transaction ID.\nYour user ID: {update.effective_user.id}")


# ---------- control panel ----------
def panel(uid, name="", notice=""):
    """The main menu (also the welcome message). Kept short: when a welcome video is set, this text is
    the video's caption, which Telegram limits to 1024 characters."""
    st = get_state(uid)
    p = st["project"]
    files, size = project_stats(uid, p) if p else (0, 0)
    mode = f"{emoji_html('agent')} Agent" if st["mode"] == "brain" else f"{emoji_html('chat')} Chat"
    working = " · ⏳ working" if uid in current else ""
    text = ((f"{notice}\n\n" if notice else "")
            + f"✨ <b>{esc(BOT_NAME)}</b>\n<i>{msg('panel_tagline')}</i>\n\n"
              f"Welcome{', ' + esc(name) if name else ''}. What are we working on today?\n\n"
              f"<blockquote>{msg('panel_features')}</blockquote>\n\n"
              f"Mode: <b>{mode}</b> · Plan: <b>{plan_of(uid)['name']}</b>{working}\n"
              f"Project: <b>{esc(p) if p else 'none'}</b>"
            + (f" · {files} files, {size / 1024:.0f} KB" if p else "")
            + ("\n\n" + offer_banner(uid).strip() if discount(uid)[0] else "")
            + "\n\n<i>Choose where to begin.</i>")
    rows = [[emoji_button("chat", "Start chatting", "mode:chat", green=True)]]
    rows += [[emoji_button("agent", "Agent mode", "mode:brain"), emoji_button("projects", "My projects", "projects")],
             [emoji_button("usage", "My account", "usage"), emoji_button("diamond", "Subscriptions", "plans")],
             [Btn(f"🧠 Think Deeper: {(think_level(uid) or 'off').title()}" if think_allowed(uid)
                  else "🔒 Think Deeper · Pro", callback_data="think:menu")],
             [emoji_button("gift", "Invite friends · free Pro", "ref")],
             [emoji_button("zip", "Download ZIP", "zip"), emoji_button("stop", "Stop", "stop")],
             [emoji_button("newchat", "New chat", "reset"), emoji_button("help", "Help & commands", "help")]]
    if uid == ADMIN_ID:
        rows.append([emoji_button("admin", "Admin", "admin")])
    return text, Markup(rows)


def welcome_media():
    """(kind, file_id) of the welcome video/GIF the owner set, or None."""
    kind, _, fid = (get_setting("welcome_media") or "").partition(":")
    return (kind, fid) if kind in ("video", "animation") and fid else None


async def send_panel(message, uid, name="", notice=""):
    """Sends the main menu as a new message, with the welcome video on top when one is set."""
    text, markup = panel(uid, name, notice)
    media = welcome_media()
    if media:
        kind, fid = media
        try:
            send = message.reply_animation if kind == "animation" else message.reply_video
            return await send(fid, caption=text, reply_markup=markup, parse_mode=ParseMode.HTML)
        except TelegramError as e:      # e.g. caption too long: the text-only menu still works
            log.warning("welcome video failed, sending the menu as text: %s", e)
    return await message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML,
                                    link_preview_options=NO_PREVIEW)


async def show_panel(q, uid, notice=""):
    """Shows the main menu in place of the message whose button was tapped."""
    m, name = q.message, q.from_user.first_name or ""
    on_video = not m.text                      # the welcome video message has a caption, not text
    if bool(welcome_media()) == on_video:      # same kind of message: edit it in place
        text, markup = panel(uid, name, notice)
        try:
            if on_video:
                await m.edit_caption(caption=text, reply_markup=markup, parse_mode=ParseMode.HTML)
            else:
                await m.edit_text(text, reply_markup=markup, parse_mode=ParseMode.HTML,
                                  link_preview_options=NO_PREVIEW)
            return
        except BadRequest as e:
            if "not modified" in str(e).lower():
                return
            note_emoji_error(e)
            log.warning("menu edit failed, sending a new one: %s", e)
    await send_panel(m, uid, name, notice)     # text <-> video can't be edited into each other
    try:
        await m.delete()
    except TelegramError:
        pass


def view_admin(uid):
    ms = model_order(brain=get_state(uid)["mode"] == "brain")
    media = welcome_media()
    text = (f"{emoji_html('admin')} <b>Admin</b>\n\n"
            f"Model: <b>{ms[0] if ms else 'none'}</b>{' (picked)' if get_setting('model') else ' (auto)'}\n"
            f"Payments: ⭐ Stars ✅ · TON {'✅' if TON_ADDRESS else '⚠️ off (add TON_ADDRESS)'} · USDT {'✅' if PAY_ADDRESS else '⚠️ off (add PAY_ADDRESS)'}\n"
            f"Welcome video: {'✅ ' + media[0] if media else 'none'}\n\n"
            "/stats · /setmsg (edit texts)")
    video = [Btn("🎬 Set welcome video", callback_data="video:set")]
    if media:
        video.append(Btn("🗑 Remove", callback_data="video:off"))
    return text, Markup([[emoji_button("model", "Model (all users)", "models"),
                          emoji_button("emojis", "Emojis", "emojis")],
                         video, [emoji_button("back", "Back", "panel")]])


def view_emojis():
    rows = []
    for slot, (default, label) in EMOJI_SLOTS.items():
        state = "✅ Premium" if emoji_id(slot) else "normal"
        rows.append([Btn(f"{default} Set {label} · {state}", callback_data=f"emoji:set:{slot}"),
                     Btn("↩️", callback_data=f"emoji:reset:{slot}")])
    rows.append([emoji_button("back", "Back", "admin")])
    return (f"{emoji_html('emojis')} <b>Premium emojis</b>\nTap a slot, then send me one message with the Premium emoji you want "
            "there (you need Telegram Premium to send one). ↩️ goes back to the normal emoji.\n\n"
            "They show on the control panel buttons, the Back buttons of every menu, and in the plans menu "
            "(the diamond on each paid plan and its buy button)."), Markup(rows)


async def save_emoji(update, slot, eid):
    """Tries the emoji exactly as users will see it; saves it only if Telegram accepts it."""
    default = EMOJI_SLOTS[slot][0]
    try:
        test = Btn("Test", callback_data="noop", icon_custom_emoji_id=eid)
    except TypeError:
        await update.message.reply_text("Not saved: update python-telegram-bot to 22.7 or newer "
                                        "(pip install -U python-telegram-bot), then try again.")
        return
    try:
        await update.message.reply_text(f'<tg-emoji emoji-id="{eid}">{default}</tg-emoji> Preview',
                                        parse_mode=ParseMode.HTML, reply_markup=Markup([[test]]))
    except TelegramError as e:
        await update.message.reply_text(f"Not saved: Telegram rejected that emoji ({e}). Custom emoji need "
                                        "Telegram Premium on the bot owner's account.")
        return
    set_setting("emoji:" + slot, eid)
    text, markup = view_emojis()
    await update.message.reply_text("✅ Saved. Open /plans to see it.\n\n" + text, reply_markup=markup,
                                    parse_mode=ParseMode.HTML)


def view_projects(uid):
    st, names = get_state(uid), list_projects(uid)
    rows = [[emoji_button("folder", ("✅ " if n == st["project"] else "") + n, f"proj:open:{n}"),
             emoji_button("delete", "Delete", f"proj:del:{n}")] for n in names[:100]]
    rows += [[emoji_button("new", "New project", "proj:new")],
             [emoji_button("back", "Back", "panel")]]
    head = f"{emoji_html('projects')} <b>Projects</b>\n"
    return (head + (f"Tap to open (switches to Agent), {emoji_html('delete')} to delete." if names
                    else "No projects yet.")), Markup(rows)


def view_models():
    cur = get_setting("model")
    rows = [[Btn(("✅ " if m == cur else "") + m, callback_data=f"model:{i}")] for i, m in enumerate(MODELS)]
    rows.append([Btn(("✅ " if cur not in MODELS else "") + "Auto (list order, falls back on errors)",
                     callback_data="model:auto")])
    rows.append([emoji_button("back", "Back", "admin")])
    return (f"{emoji_html('model')} <b>Model</b>\nThe picked model is tried first. Gemma can't use Agent tools.",
            Markup(rows))


async def show(q, text, markup=None):
    if not q.message.text:      # the welcome video message has no text to edit: replace it
        try:
            await q.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML,
                                       link_preview_options=NO_PREVIEW)
            await q.message.delete()
        except TelegramError as e:
            log.warning("menu replace failed: %s", e)
        return
    try:
        await q.edit_message_text(text, reply_markup=markup, parse_mode=ParseMode.HTML,
                                  link_preview_options=NO_PREVIEW)
    except BadRequest as e:
        if "not modified" not in str(e).lower():
            note_emoji_error(e)
            log.warning("menu edit failed: %s", e)   # was silent: a failed edit looked like a dead button


def stop_current(uid):
    job = current.get(uid)
    if not job:
        return False
    task, cancel = job
    cancel.set()
    task.cancel()
    return True


async def send_zip(message, uid):
    name = get_state(uid)["project"]
    if not name or not project_stats(uid, name)[0]:
        await message.reply_text("No files to download yet.")
        return
    buf = await asyncio.to_thread(build_zip, uid, name)
    if buf.getbuffer().nbytes > 49 * MB:
        await message.reply_text("This project is too large to send through Telegram (50 MB limit).")
        return
    await message.reply_document(document=buf, filename=f"{name}.zip")


def reset_history(uid):
    histories.pop(hist_key(uid), None)
    pending.pop(uid, None)


async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    uid = q.from_user.id
    await q.answer()
    d = q.data
    context.user_data.pop("awaiting_new", None)
    context.user_data.pop("await_tx", None)
    context.user_data.pop("await_emoji", None)
    context.user_data.pop("await_video", None)
    if d == "panel":
        await show_panel(q, uid)
    elif d == "noop":
        return
    elif d == "mode:chat":
        set_state(uid, mode="chat")
        await show_panel(q, uid)
    elif d == "mode:brain":
        name, problem = ensure_brain_project(uid)
        if problem:
            await q.message.reply_text(problem + " Open one from /projects.")
            return
        set_state(uid, mode="brain")
        await show_panel(q, uid)
    elif d == "reset":
        reset_history(uid)
        await show_panel(q, uid, "🧹 History cleared for this mode. Project files are untouched.")
    elif d == "stop":
        stopped = stop_current(uid)
        await show_panel(q, uid, "🛑 Stopping…" if stopped else "Nothing is running.")
    elif d == "help":
        await show(q, HELP, Markup([[emoji_button("back", "Back", "panel")]]))
    elif d == "admin" and uid == ADMIN_ID:
        await show(q, *view_admin(uid))
    elif d == "think:menu":
        if think_allowed(uid):
            text, markup = think_view(uid)
            await q.message.reply_text(text, reply_markup=markup)
        else:
            await q.message.reply_text("🧠 Think Deeper gives smarter, more careful answers. It's in Pro and up.",
                                       reply_markup=Markup([[Btn("💎 See plans", callback_data="plans")]]))
    elif d.startswith("think:"):
        if set_think(uid, d[6:]):
            text, markup = think_view(uid)
            await safe_edit(q.message, text, markup, html_mode=False)
        else:
            await q.message.reply_text("Your plan doesn't include that level. See /plans.")
    elif d == "pool:refill" and uid == ADMIN_ID:
        set_setting("refill_at", str(time.time()))
        await q.message.reply_text("✅ Pool refilled.\n" + pool_text())
    elif d == "video:set" and uid == ADMIN_ID:
        context.user_data["await_video"] = True
        await show(q, "🎬 Send me ONE video or GIF to show on top of the main menu. A short, silent clip "
                      "works best.", Markup([[Btn("⬅️ Cancel", callback_data="admin")]]))
    elif d == "video:off" and uid == ADMIN_ID:
        set_setting("welcome_media", None)
        await show(q, *view_admin(uid))
    elif d == "zip":
        await send_zip(q.message, uid)
    elif d == "projects":
        await show(q, *view_projects(uid))
    elif d == "ref":
        await show(q, *view_referral(uid, context.bot.username))
    elif d == "plans":
        await show(q, *view_plans(uid))
    elif d == "usage":
        await show(q, *view_usage(uid))
    elif d.startswith("pick:"):
        plan = d.split(":", 1)[1]
        if plan in PLANS and PLANS[plan]["price"]:
            await show(q, *view_duration(uid, plan))
    elif d.startswith("dur:"):
        _, plan, days = d.split(":")
        if plan in PLANS and PLANS[plan]["price"] and int(days) in DURATIONS:
            await show(q, *view_methods(uid, plan, int(days)))
    elif d.startswith("buy:"):
        _, plan, days = d.split(":")
        days = int(days)
        if plan not in PLANS or not PLANS[plan]["price"] or days not in DURATIONS:
            return
        try:
            old = open_order(uid)
            if old and old["status"] == "review":
                raise PayError(f"Order #{old['id']} is waiting for a manual check.")
            if old and old["plan"] == plan and old["days"] == days and old["expires"] > time.time():
                order = old
            else:
                order = create_order(uid, plan, days)
        except PayError as e:
            await q.message.reply_text(str(e))
            return
        mine = plan_id(uid)
        await show(q, *view_order(order, PLANS[mine]["name"] if mine not in ("free", plan) else None))
    elif d.startswith("ton:chk:"):
        oid = int(d.rsplit(":", 1)[1])
        try:
            expires = await asyncio.to_thread(verify_ton, oid, uid)
        except PayError as e:
            await q.message.reply_text(f"⚠️ {e}")
            return
        order = ton_row(oid)
        await q.message.reply_text(f"✅ Payment received. {PLANS[order['plan']]['name']} is active until {date_str(expires)}.")
        await notify_owner(context, f"💎 TON order #{oid} paid: {order['plan']} · user <code>{uid}</code> · "
                                    f"{order['nano'] / 1e9:.2f} TON")
    elif d.startswith("ton:"):
        _, plan, days = d.split(":")
        days = int(days)
        if plan not in PLANS or not PLANS[plan]["price"] or days not in DURATIONS or not TON_ADDRESS:
            return
        try:
            row = db.fetchone("SELECT id FROM ton_orders WHERE user_id=? AND plan=? AND status='pending' AND expires>? "
                              "AND COALESCE(days, 30)=? ORDER BY id DESC LIMIT 1", (uid, plan, time.time() + 300, days))
            order = ton_row(row[0]) if row else await asyncio.to_thread(create_ton_order, uid, plan, days)
        except PayError as e:
            await q.message.reply_text(str(e))
            return
        await show(q, *view_ton_order(order))
    elif d.startswith("stars:"):
        _, plan, days = d.split(":")
        days = int(days)
        if plan not in PLANS or not PLANS[plan]["price"] or not STARS.get(plan) or days not in DURATIONS:
            return
        try:
            await send_stars_invoice(context, uid, plan, days)
        except TelegramError as e:
            log.warning("invoice failed: %s", e)
            await q.message.reply_text("⚠️ Couldn't create the invoice. Try again in a moment.")
    elif d.startswith("pay:tx:"):
        order = get_order(int(d.rsplit(":", 1)[1]))
        if not order or order["user_id"] != uid:
            return
        context.user_data["await_tx"] = order["id"]
        await q.message.reply_text(f"Paste the transaction hash (0x…) for order #{order['id']}.")
    elif d.startswith("adm:") and uid == ADMIN_ID:
        _, action, arg = d.split(":", 2)
        if action == "ok":
            await q.message.reply_text(await do_approve(context, int(arg)))
        elif action == "no":
            order = get_order(int(arg))
            if order and order["status"] == "review":
                with db_lock:
                    db.execute("UPDATE orders SET status='rejected' WHERE id=?", (order["id"],))
                    db.commit()
                try:
                    await context.bot.send_message(order["user_id"], f"Order #{order['id']} couldn't be "
                                                   "verified. See /paysupport.")
                except TelegramError:
                    pass
            await q.message.reply_text(f"Order #{arg} rejected.")
        elif action == "ann":
            text = context.bot_data.pop("announce", None)      # popped, so a double tap can't send twice
            if arg != "go":
                await q.message.reply_text("Cancelled.")
            elif not text:
                await q.message.reply_text("Nothing to send (the bot restarted?). Run /announce again.")
            else:
                ids = announce_targets()
                context.application.create_task(run_announce(context.bot, text, ids))
                await q.message.reply_text(f"📣 Sending to {len(ids)} users… I'll tell you when it's done.")
    elif d == "emojis" and uid == ADMIN_ID:
        await show(q, *view_emojis())
    elif d.startswith("emoji:") and uid == ADMIN_ID:
        _, action, slot = d.split(":", 2)
        if slot not in EMOJI_SLOTS:
            return
        if action == "set":
            context.user_data["await_emoji"] = slot
            await show(q, f"✨ Send me ONE message with the Premium emoji for the {EMOJI_SLOTS[slot][1]}.",
                       Markup([[Btn("⬅️ Cancel", callback_data="emojis")]]))
        else:
            set_setting("emoji:" + slot, None)
            await show(q, *view_emojis())
    elif d == "models" and uid == ADMIN_ID:
        await show(q, *view_models())
    elif d.startswith("model:") and uid == ADMIN_ID:
        k = d.split(":", 1)[1]
        set_setting("model", MODELS[int(k)] if k.isdigit() and int(k) < len(MODELS) else None)
        await show(q, *view_models())
    elif d == "proj:new":
        context.user_data["awaiting_new"] = True
        await show(q, "➕ Send the new project's name (letters, numbers, - and _).",
                   Markup([[Btn("⬅️ Back", callback_data="projects")]]))
    elif d.startswith("proj:"):
        _, action, name = d.split(":", 2)
        if name not in list_projects(uid):
            await show(q, *view_projects(uid))
        elif action == "open":
            set_state(uid, project=name, mode="brain")
            await show(q, *view_projects(uid))
        elif action == "del":
            await show(q, f"🗑 Delete <b>{name}</b> and all its files?", Markup([[
                Btn("Yes, delete", callback_data=f"proj:delok:{name}"), Btn("Cancel", callback_data="projects")]]))
        elif action == "delok":
            delete_project(uid, name)
            if get_state(uid)["project"] == name:
                set_state(uid, project=None)
            histories.pop((uid, "brain", name), None)
            await show(q, *view_projects(uid))


# ---------- commands and messages ----------
HELP = """<b>Control panel</b>: /start (buttons for everything)
/chat · /agent — switch mode
/new &lt;name&gt; — new project (opens in Agent)
/projects — manage projects
/zip — download the active project · send a .zip to import one (paid)
/search &lt;question or link&gt; — live web search and fetch (Premium+)
/stop · /continue · /reset
/plans · /usage · /paysupport — subscriptions
/referral — invite friends, earn free Pro days
/mystyle — your learned writing style (Premium+)
Photos need a paid plan, voice notes Premium or Ultra."""


_names = {}


def save_name(uid, name):
    """Remembers the username for /stats; writes only when it changes."""
    if _names.get(uid) == name:
        return
    with db_lock:
        db.execute("INSERT INTO user_totals(user_id, name) VALUES(?,?) ON CONFLICT (user_id) "
                   "DO UPDATE SET name = EXCLUDED.name", (uid, name))
        db.commit()
    _names[uid] = name


async def top_users(bot):
    rows = db.fetchall("SELECT user_id, name, tokens FROM user_totals WHERE tokens>0 AND user_id<>? "
                       "ORDER BY tokens DESC LIMIT 10", (ADMIN_ID,))
    lines = []
    for i, (uid, name, tokens) in enumerate(rows, 1):
        if not name:      # hasn't written since this update: ask Telegram
            try:
                chat = await bot.get_chat(uid)
                name = "@" + chat.username if chat.username else chat.first_name
            except TelegramError:
                pass
        lines.append(f"{i}. {name or 'unknown'} · {fmt_tokens(int(tokens))} · ID {uid}")
    return "\n".join(lines) or "none yet"


async def guard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Runs before every handler: private chats only, registers the user, blocks banned users."""
    user, chat = update.effective_user, update.effective_chat
    if update.pre_checkout_query:      # no chat on these; on_precheckout does its own ban check
        return
    if user is None or user.is_bot or chat is None:
        raise ApplicationHandlerStop
    if chat.type != "private":
        if update.callback_query:
            await update.callback_query.answer("Message me privately.", show_alert=True)
        elif update.effective_message and (update.effective_message.text or "").startswith("/"):
            try:
                await update.effective_message.reply_text("Please message me in a private chat.")
            except TelegramError:
                pass
        raise ApplicationHandlerStop
    ensure_account(user.id)
    save_name(user.id, "@" + user.username if user.username else user.first_name or "")
    if update.message and (update.message.text or "").startswith("/"):
        context.user_data.pop("await_tx", None)
        context.user_data.pop("awaiting_new", None)
        context.user_data.pop("await_emoji", None)
        context.user_data.pop("await_video", None)
    if user.id != ADMIN_ID and is_banned(user.id):
        if update.callback_query:
            await update.callback_query.answer("Access blocked.", show_alert=True)
        raise ApplicationHandlerStop


# ---------- referrals ----------
def bonus_days(uid, days):
    """Free time: added to the plan the user has now, or Pro if they are on Free."""
    pid = plan_id(uid)
    return grant_plan(uid, pid if pid != "free" else "pro", days)


def register_referral(uid, referrer):
    """/start ref_<id>: records the invite. Only brand-new users (account under an hour old), never yourself."""
    if referrer == uid:
        return False
    r = db.fetchone("SELECT created FROM accounts WHERE user_id=?", (uid,))
    if not r or not r[0] or time.time() - r[0] > 3600:
        return False
    if not db.fetchone("SELECT 1 FROM accounts WHERE user_id=? AND banned=0", (referrer,)):
        return False
    try:
        with db_lock:
            db.execute("INSERT INTO referrals(referee, referrer, ts, rewarded) VALUES(?,?,?,0)", (uid, referrer, time.time()))
            db.commit()
    except Exception:      # already invited by someone
        return False
    return True


def complete_referral(uid):
    """Pays both sides once the invited user sends a first real message. Returns the inviter's id, or None."""
    r = db.fetchone("SELECT referrer FROM referrals WHERE referee=? AND rewarded=0", (uid,))
    if not r:
        return None
    with db_lock:
        cur = db.execute("UPDATE referrals SET rewarded=1 WHERE referee=? AND rewarded=0", (uid,))
        db.commit()
    if not (cur.rowcount or 0):
        return None
    referrer = r[0]
    n = db.fetchone("SELECT COUNT(*) FROM referrals WHERE referrer=? AND rewarded=1", (referrer,))[0]
    if referrer != ADMIN_ID and n <= REF_MAX:
        bonus_days(referrer, REF_REFERRER_DAYS)
    if uid != ADMIN_ID:
        bonus_days(uid, REF_REFEREE_DAYS)
    return referrer


async def reward_referral(context, uid):
    try:
        referrer = complete_referral(uid)
    except Exception:
        log.exception("referral payout failed")
        return
    if not referrer:
        return
    for target, text in ((uid, f"🎁 Invite bonus: +{REF_REFEREE_DAYS} day of free Pro is now active. Enjoy!"),
                         (referrer, f"🎁 A friend joined with your link. +{REF_REFERRER_DAYS} days of free Pro were added to your plan.")):
        try:
            await context.bot.send_message(target, text)
        except TelegramError:
            pass


def view_referral(uid, bot_username):
    n = db.fetchone("SELECT COUNT(*) FROM referrals WHERE referrer=? AND rewarded=1", (uid,))[0]
    link = f"https://t.me/{bot_username}?start=ref_{uid}"
    share = "https://t.me/share/url?" + urllib.parse.urlencode(
        {"url": link, "text": f"Try {BOT_NAME}, an AI assistant right in Telegram."}, quote_via=urllib.parse.quote)
    text = (f"{emoji_html('gift')} <b>Invite friends, get free Pro</b>\n\n"
            f"For every friend who joins with your link and sends a first message, you get "
            f"<b>+{REF_REFERRER_DAYS} days of Pro</b> and they get <b>+{REF_REFEREE_DAYS} day</b>.\n\n"
            f"Your link:\n<code>{link}</code>\n\nFriends joined: <b>{n}</b>"
            + (f"\n<i>You've reached the reward limit ({REF_MAX}).</i>" if n >= REF_MAX else ""))
    return text, Markup([[Btn("📤 Share my link", url=share)], [emoji_button("back", "Back", "panel")]])


@owner_only
async def cmd_emoji(update, context):
    a = context.args[0].lower() if context.args else ""
    if a in ("on", "off"):
        set_setting("emoji_off", "1" if a == "off" else None)
        _emoji_pause["until"] = 0.0
        await update.message.reply_text("⏸ Premium emojis paused. Your saved emojis are kept; /emoji on brings them back."
                                        if a == "off" else "✅ Premium emojis are on again.")
        return
    saved = sum(1 for slot in EMOJI_SLOTS if get_setting("emoji:" + slot))
    state = ("paused by you" if get_setting("emoji_off") else
             "paused automatically (Telegram rejected them), retrying soon" if time.time() < _emoji_pause["until"] else "on")
    await update.message.reply_text(f"Premium emojis: {state}. Saved slots: {saved}.\n/emoji off — pause · /emoji on — resume. "
                                    "Saved emojis are never deleted by the bot.")


def announce_targets():
    return [r[0] for r in db.fetchall(
        "SELECT chat_id FROM users WHERE chat_id NOT IN (SELECT user_id FROM accounts WHERE banned=1)")]


@owner_only
async def cmd_announce(update, context):
    parts = (update.message.text or "").split(None, 1)      # split() would lose the line breaks
    if len(parts) < 2 or not parts[1].strip():
        await update.message.reply_text("Usage: /announce <message> (HTML allowed: <b>bold</b>, <i>italic</i>, <code>code</code>). "
                                        "You get a preview first, nothing is sent until you confirm.")
        return
    text = parts[1].strip()
    if len(text) > 3500:
        await update.message.reply_text("Too long (max 3500 characters).")
        return
    try:
        await update.message.reply_text(text, parse_mode=ParseMode.HTML, link_preview_options=NO_PREVIEW)
    except BadRequest as e:
        await update.message.reply_text(f"Not sent: Telegram can't display that ({e}). Check the HTML tags.")
        return
    context.bot_data["announce"] = text
    n = len(announce_targets())
    await update.message.reply_text(f"👆 This is the preview. Send it to {n} users?", reply_markup=Markup([[
        Btn(f"📣 Send to {n}", callback_data="adm:ann:go"), Btn("Cancel", callback_data="adm:ann:no")]]))


async def run_announce(bot, text, ids):
    sent = failed = 0
    for cid in ids:
        for _attempt in range(3):
            try:
                await bot.send_message(cid, text, parse_mode=ParseMode.HTML, link_preview_options=NO_PREVIEW)
                sent += 1
                break
            except RetryAfter as e:
                await asyncio.sleep(min(int(getattr(e, "retry_after", 5)), 30) + 1)
            except TelegramError:       # blocked the bot, deleted the chat...
                failed += 1
                break
        else:
            failed += 1
        await asyncio.sleep(0.05)       # stays under Telegram's ~30 messages per second
    try:
        await bot.send_message(ADMIN_ID, f"📣 Announcement done: {sent} delivered, {failed} failed (blocked or gone).")
    except TelegramError:
        pass


async def cmd_referral(update, context):
    text, markup = view_referral(update.effective_user.id, context.bot.username)
    await update.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML, link_preview_options=NO_PREVIEW)


@owner_only
async def cmd_budget(update, context):
    a = context.args
    if a and (a[0].isdigit() or a[0].lower() == "off"):
        set_setting("free_budget", "0" if a[0].lower() == "off" else a[0])
    await update.message.reply_text(
        f"{pool_text()}\nResets every {BUDGET_HOURS} h, or tap Refill.\n"
        "/budget <tokens> to change the pool size (e.g. /budget 3000000) · /budget off", reply_markup=POOL_BUTTON)


@owner_only
async def cmd_sale(update, context):
    a = context.args
    if a and a[0].lower() == "off":
        set_setting("sale", None)
        await update.message.reply_text("✅ Sale ended.")
        return
    try:
        pct, hours = int(a[0]), float(a[1])
        assert 1 <= pct <= MAX_DISCOUNT and 0 < hours <= 24 * 60
    except (IndexError, ValueError, AssertionError):
        now = discount()
        await update.message.reply_text(
            f"Usage: /sale <percent 1-{MAX_DISCOUNT}> <hours>  (e.g. /sale 40 48) · /sale off\n"
            + (f"Running now: {now[0]}% off, ends in {fmt_left(now[1] - time.time())}." if now[0] else "No sale running."))
        return
    set_setting("sale", f"{pct}:{time.time() + hours * 3600}")
    await update.message.reply_text(f"✅ {pct}% off for everyone for {hours:g} h. New users also get {WELCOME_DISCOUNT}% for "
                                    f"{WELCOME_HOURS:g} h (the better of the two applies).")


async def cmd_start(update, context):
    uid = update.effective_user.id
    arg = context.args[0] if context.args else ""
    notice = ""
    if arg.startswith("ref_") and arg[4:].isdigit() and register_referral(uid, int(arg[4:])):
        notice = f"🎁 You were invited by a friend! Send your first message and you both get free Pro days."
    await send_panel(update.message, uid, update.effective_user.first_name or "", notice)


async def cmd_help(update, context):
    await update.message.reply_text(HELP, parse_mode=ParseMode.HTML)


async def cmd_chat(update, context):
    set_state(update.effective_user.id, mode="chat")
    await update.message.reply_text("💬 Chat mode. Send me a message.")


async def cmd_brain(update, context):
    uid = update.effective_user.id
    name, problem = ensure_brain_project(uid)
    if problem:
        await update.message.reply_text(problem + " Open one from /projects.")
        return
    set_state(uid, mode="brain")
    await update.message.reply_text(
        f"🤖 Agent mode · project {name}\nTell me what to build, e.g. \"a Python script that renames my files\". "
        "I write the project files (get them with /zip) and keep improving them as you ask.")


async def cmd_new(update, context):
    uid = update.effective_user.id
    name = clean_name(" ".join(context.args))
    if not name:
        await update.message.reply_text("Usage: /new project-name  (letters, numbers, - and _)")
    elif name in list_projects(uid):
        set_state(uid, project=name, mode="brain")
        await update.message.reply_text(f"📂 '{name}' already exists, opened it in Agent mode.")
    else:
        problem = create_project(uid, name)
        if problem:
            await update.message.reply_text(problem)
            return
        set_state(uid, project=name, mode="brain")
        await update.message.reply_text(f"✅ Project '{name}' created and opened in Agent mode. Describe what to build.")


async def cmd_projects(update, context):
    text, markup = view_projects(update.effective_user.id)
    await update.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)


async def cmd_zip(update, context):
    await send_zip(update.message, update.effective_user.id)


async def cmd_stop(update, context):
    stopped = stop_current(update.effective_user.id)
    await update.message.reply_text("🛑 Stopping…" if stopped else "Nothing is running.")


async def cmd_continue(update, context):
    prompt, search = pending.get(update.effective_user.id) or ("Continue from where you left off.", False)
    await handle_prompt(update, context, prompt, search=search)


async def cmd_reset(update, context):
    reset_history(update.effective_user.id)
    await update.message.reply_text("🧹 History cleared for this mode. Project files are untouched.")


def think_view(uid):
    now = think_level(uid) or "off"
    buttons = [Btn(("✅ " if x == now else "") + x.title(), callback_data=f"think:{x}")
               for x in ("off",) + think_allowed(uid)]
    return (f"🧠 Think Deeper: {now}\nTap a level. Deeper answers are slower and use {THINK_COST}x tokens (chat mode).",
            Markup([buttons]))


def set_think(uid, level):
    if level == "off" or level in think_allowed(uid):
        set_setting(f"think:{uid}", None if level == "off" else level)
        return True
    return False


async def cmd_think(update, context):
    uid = update.effective_user.id
    if not think_allowed(uid):
        await update.message.reply_text("🧠 Think Deeper is for paid plans. See /plans.")
        return
    if context.args:
        set_think(uid, context.args[0].lower())
    text, markup = think_view(uid)
    await update.message.reply_text(text, reply_markup=markup)


async def cmd_search(update, context):
    q = " ".join(context.args).strip()
    if not q:
        await update.message.reply_text("Usage: /search latest news about…  (or paste a link to read)")
        return
    await handle_prompt(update, context,
                        f"Use Google Search (and read any link given) for current information and answer "
                        f"concisely, mentioning the main sources by name. Question: {q}", search=True)


async def on_photo(update, context):
    uid = update.effective_user.id
    problem = busy_reason(uid) or access_block(uid, True, False, False)   # check before downloading
    if problem:
        await update.message.reply_text(problem)
        return
    photo = update.message.photo[-1]
    if (photo.file_size or 0) > MAX_IMAGE_BYTES:
        await update.message.reply_text("That photo is too large (max 5 MB).")
        return
    data = bytes(await (await photo.get_file()).download_as_bytearray())
    caption = (update.message.caption or "").strip() or "Describe this image and help me with it."
    await handle_prompt(update, context, caption, image=data)


async def on_voice(update, context):
    uid = update.effective_user.id
    problem = busy_reason(uid) or access_block(uid, False, True, False)
    if problem:
        await update.message.reply_text(problem)
        return
    v = update.message.voice
    if (v.duration or 0) > MAX_VOICE_SECONDS or (v.file_size or 0) > MAX_VOICE_BYTES:
        await update.message.reply_text(f"That voice note is too long (max {MAX_VOICE_SECONDS // 60} min).")
        return
    data = bytes(await (await v.get_file()).download_as_bytearray())
    await handle_prompt(update, context,
                        "Listen to this voice note and reply to what the person says, in the same language "
                        "they spoke. If it's a question, answer it; if it's a task, do it.", audio=data)


async def on_document(update, context):
    uid = update.effective_user.id
    doc = update.message.document
    if not plan_of(uid)["zip_import"]:
        await update.message.reply_text("🔒 Uploading .zip projects is on paid plans. /plans")
        return
    if not (doc.file_name or "").lower().endswith(".zip"):
        await update.message.reply_text("Send a .zip file to import it as a project.")
        return
    if (doc.file_size or 0) > MAX_ZIP_BYTES:
        await update.message.reply_text(f"That file is too large (max {MAX_ZIP_BYTES // MB} MB).")
        return
    problem = busy_reason(uid)
    if problem:
        await update.message.reply_text(problem)
        return
    running.add(uid)          # one import or AI task per user at a time
    try:
        data = bytes(await (await doc.get_file()).download_as_bytearray())
        base = clean_name(Path(doc.file_name).stem)[:28] or "imported"
        name, n, existing = base, 2, list_projects(uid)
        while name in existing:
            name, n = f"{base}-{n}", n + 1
        try:
            count = await asyncio.get_running_loop().run_in_executor(executor, import_zip, uid, name, data)
        except ValueError as e:
            await update.message.reply_text(f"❌ {e}")
            return
    finally:
        running.discard(uid)
    set_state(uid, project=name, mode="brain")
    await update.message.reply_text(f"✅ Imported {count} files as project '{name}' (Agent mode).")


async def on_video(update, context):
    """Owner: the video/GIF sent after tapping "Set welcome video" becomes the main menu's header.
    Anyone else: videos are ignored, and a GIF still goes to the .zip handler like before."""
    uid, m = update.effective_user.id, update.message
    if uid == ADMIN_ID and context.user_data.pop("await_video", None):
        media = m.animation or m.video
        set_setting("welcome_media", f"{'animation' if m.animation else 'video'}:{media.file_id}")
        await m.reply_text("✅ Saved. This is how the main menu looks now:")
        await send_panel(m, uid, update.effective_user.first_name or "")
    elif m.animation:
        await on_document(update, context)


STOP_WORDS = {"stop", "stop it", "stop!", "halt", "cancel"}


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = update.message.text
    if not text:
        return
    uid = update.effective_user.id
    slot = context.user_data.pop("await_emoji", None)
    if slot and uid == ADMIN_ID:
        ids = [e.custom_emoji_id for e in (update.message.entities or []) if e.type == "custom_emoji"]
        if ids:
            await save_emoji(update, slot, ids[0])
        else:
            await update.message.reply_text("I didn't find a Premium emoji in that message. Open ✨ Emojis "
                                            "from /start and try again.")
        return
    oid = context.user_data.pop("await_tx", None)
    if oid is None and re.fullmatch(r"\s*(https://bscscan\.com/tx/)?0x[0-9a-fA-F]{64}\s*", text):
        order = open_order(uid)        # a pasted hash counts even without tapping the button
        oid = order["id"] if order else None
    if oid is not None:
        await submit_tx(update, context, oid, text)
        return
    if context.user_data.pop("awaiting_new", False):
        context.args = text.split()
        await cmd_new(update, context)
        return
    if text.strip().lower().rstrip(".!") in STOP_WORDS and uid in current:
        await cmd_stop(update, context)
        return
    await handle_prompt(update, context, text)


async def on_error(update, context):
    log.error("Unhandled error", exc_info=context.error)
    if isinstance(context.error, BadRequest):
        note_emoji_error(context.error)
    msg = getattr(update, "effective_message", None) if isinstance(update, Update) else None
    if msg is not None:
        try:
            await msg.reply_text("⚠️ Something went wrong. Please try again.")
        except Exception:
            pass


db.execute(f"CREATE TABLE IF NOT EXISTS reminders(user_id {T_INT}, expires {T_REAL}, stage INTEGER)")
db.commit()


async def send_reminders(bot):
    """One message about 3 days before a plan ends and one in the last day."""
    now = time.time()
    rows = db.fetchall("SELECT user_id, plan, expires FROM accounts WHERE plan<>'free' AND expires>? "
                       "AND expires<=? AND banned=0", (now, now + 3 * DAY))
    for uid, plan, expires in rows:
        stage = 1 if expires - now <= DAY else 3
        if db.fetchone("SELECT 1 FROM reminders WHERE user_id=? AND expires=? AND stage=?", (uid, expires, stage)):
            continue
        try:
            await bot.send_message(uid, f"⏰ Your {plan.title()} plan ends in {fmt_left(expires - now)}. "
                                        "Renew with /plans. Buying the same plan adds time.")
        except TelegramError as e:
            log.warning("reminder to %s failed: %s", uid, e)
        with db_lock:
            db.execute("INSERT INTO reminders(user_id, expires, stage) VALUES(?,?,?)", (uid, expires, stage))
            db.commit()
        await asyncio.sleep(0.1)


async def reminder_loop(bot):
    while True:
        try:
            await send_reminders(bot)
        except Exception:
            log.exception("reminder loop")
        await asyncio.sleep(3600)


async def post_init(app: Application):
    app.bot_data["reminders"] = asyncio.create_task(reminder_loop(app.bot))
    commands = [BotCommand(c, d) for c, d in [
        ("start", "Control panel"), ("chat", "Chat mode"), ("agent", "Agent: build project files"),
        ("plans", "Subscriptions"), ("usage", "My usage"),
        ("new", "Create a project"), ("projects", "Projects"), ("referral", "Invite friends, get free Pro"),
        ("zip", "Download active project"), ("search", "Live web search"),
        ("think", "Think Deeper (paid plans)"), ("publish", "Publish a website (Ultra)"), ("stop", "Stop the current request"), ("continue", "Resume a stopped request"),
        ("reset", "Clear this mode's history"), ("mystyle", "Your learned style (Premium+)"),
        ("paysupport", "Payment help"), ("help", "All commands")]]
    await app.bot.set_my_commands(commands)


# ---------- web server: health check ----------
web = Flask(__name__)


@web.get("/")
def health():
    return "OK", 200


# ---------- websites (Ultra): /publish gives the active project a public link ----------
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").strip().rstrip("/")
if not PUBLIC_URL:
    PUBLIC_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
if not PUBLIC_URL and os.environ.get("RAILWAY_PUBLIC_DOMAIN"):
    PUBLIC_URL = "https://" + os.environ["RAILWAY_PUBLIC_DOMAIN"]
MAX_SITES = 3
PASSWORD_FIELD = re.compile(rb"""type\s*=\s*["']?password""", re.I)
SITE_LABEL = (b'<div style="position:fixed;bottom:0;left:0;right:0;background:#111;color:#fff;font:12px sans-serif;'
              b'text-align:center;padding:4px;z-index:2147483647">Made by a bot user. Never enter passwords '
              b'or payment details.</div>')
# sandbox without allow-forms: forms can't be sent and the page gets no access to this server's origin
SITE_HEADERS = {"Content-Security-Policy": "sandbox allow-scripts allow-popups; form-action 'none'; connect-src 'none'",
                "X-Content-Type-Options": "nosniff", "Access-Control-Allow-Origin": "*",
                "X-Robots-Tag": "noindex", "Cache-Control": "no-store"}


def can_publish(uid):
    return uid == ADMIN_ID or plan_id(uid) == "ultra"


@web.get("/s/<slug>/")
@web.get("/s/<slug>/<path:path>")
def serve_site(slug, path="index.html"):
    site = db.fetchone("SELECT chat_id, project FROM sites WHERE slug=?", (slug,))
    if not site or not can_publish(site[0]):           # offline once the Ultra plan ends
        return "Not found", 404
    banned = db.fetchone("SELECT banned FROM accounts WHERE user_id=?", (site[0],))
    r = db.fetchone("SELECT data FROM project_files WHERE chat_id=? AND project=? AND path=?",
                    (site[0], site[1], path))
    if (banned and banned[0]) or not r:
        return "Not found", 404
    data = bytes(r[0])
    kind = mimetypes.guess_type(path)[0] or "text/plain"
    if PASSWORD_FIELD.search(data):
        return "This page was blocked: password fields aren't allowed.", 403
    if kind == "text/html":
        data += SITE_LABEL
    return Response(data, mimetype=kind, headers=SITE_HEADERS)


async def cmd_publish(update, context):
    uid = update.effective_user.id
    say = update.message.reply_text
    if not can_publish(uid):
        await say("🌐 Publishing websites is an Ultra feature. See /plans.")
        return
    project = get_state(uid)["project"]
    if not PUBLIC_URL:
        await say("Publishing isn't set up yet." + (" Add PUBLIC_URL to env." if uid == ADMIN_ID else ""))
        return
    paths = dict(project_files(uid, project)) if project else {}
    if "index.html" not in paths:
        await say("Open a project that has an index.html first. In /agent, ask: make me a website.")
        return
    if any(PASSWORD_FIELD.search(bytes(d)) for d in paths.values()):
        await say("❌ Websites with password fields can't be published.")
        return
    old = db.fetchone("SELECT slug FROM sites WHERE chat_id=? AND project=?", (uid, project))
    if old:
        slug = old[0]
    else:
        count = db.fetchone("SELECT COUNT(*) FROM sites WHERE chat_id=?", (uid,))[0]
        if uid != ADMIN_ID and count >= MAX_SITES:
            await say(f"You already have {MAX_SITES} websites. Remove one with /unpublish.")
            return
        slug = secrets.token_urlsafe(9)
        with db_lock:
            db.execute("INSERT INTO sites(slug, chat_id, project, ts) VALUES(?,?,?,?)", (slug, uid, project, time.time()))
            db.commit()
    await say(f"🌐 Your website is live:\n{PUBLIC_URL}/s/{slug}/\n\nChanges to the project show up right away. "
              f"/unpublish {slug} takes it offline.")


async def cmd_unpublish(update, context):
    uid = update.effective_user.id
    if context.args:     # accepts the code or the whole link; the owner can remove any site
        slug = context.args[0].rstrip("/").split("/")[-1]
        row = db.fetchone("SELECT chat_id FROM sites WHERE slug=?", (slug,))
        if row and (row[0] == uid or uid == ADMIN_ID):
            with db_lock:
                db.execute("DELETE FROM sites WHERE slug=?", (slug,))
                db.commit()
            await update.message.reply_text("✅ Website removed.")
            return
    rows = db.fetchall("SELECT slug, project FROM sites WHERE chat_id=? ORDER BY ts", (uid,))
    await update.message.reply_text("\n".join(f"{p}: /unpublish {c}" for c, p in rows) or "You have no websites.")


def run_flask():
    web.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)), threaded=True, use_reloader=False)


def main():
    app = Application.builder().token(TOKEN).concurrent_updates(True).post_init(post_init).build()
    app.add_error_handler(on_error)
    app.add_handler(TypeHandler(Update, guard), group=-1)
    for names, fn in ((["start", "menu", "panel"], cmd_start), ("help", cmd_help), ("chat", cmd_chat),
                      (["agent", "brain"], cmd_brain), ("new", cmd_new), ("projects", cmd_projects),
                      (["referral", "invite", "ref"], cmd_referral), ("mystyle", cmd_mystyle), ("zip", cmd_zip),
                      ("stop", cmd_stop), ("continue", cmd_continue), ("reset", cmd_reset),
                      ("search", cmd_search), ("think", cmd_think), ("publish", cmd_publish), ("unpublish", cmd_unpublish),
                      (["plans", "subscribe"], cmd_plans), ("usage", cmd_usage), ("paysupport", cmd_paysupport),
                      ("stats", cmd_stats), ("diag", cmd_diag), ("grant", cmd_grant), ("approve", cmd_approve), ("ban", cmd_ban),
                      ("unban", cmd_unban), ("sale", cmd_sale), ("budget", cmd_budget), ("announce", cmd_announce), ("emoji", cmd_emoji),
                      ("refund", cmd_refund), ("setmsg", cmd_setmsg), ("getmsg", cmd_getmsg), ("resetmsg", cmd_resetmsg)):
        app.add_handler(CommandHandler(names, fn, filters=filters.UpdateType.MESSAGE))
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE & (filters.VIDEO | filters.ANIMATION), on_video))
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE & filters.PHOTO, on_photo))
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE & filters.VOICE, on_voice))
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE & filters.Document.ALL, on_document))
    app.add_handler(PreCheckoutQueryHandler(on_precheckout))
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE & filters.SUCCESSFUL_PAYMENT, on_paid))
    app.add_handler(CallbackQueryHandler(on_button))
    app.add_handler(MessageHandler(filters.UpdateType.MESSAGE & filters.TEXT & ~filters.COMMAND, handle_message))
    threading.Thread(target=run_flask, daemon=True).start()
    log.info("Payments: Stars %s | TON %s | USDT %s", "on" if STARS_ON else "off",
             "on" if TON_ADDRESS else "OFF (TON_ADDRESS not set)", "on" if PAY_ADDRESS else "OFF (PAY_ADDRESS not set)")
    print("Bot running... (Ctrl+C to stop)")
    app.run_polling(close_loop=False)


if __name__ == "__main__":
    main()

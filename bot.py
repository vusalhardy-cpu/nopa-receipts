"""
NOPA Receipts Bot

Cashiers post a photo of the receipt in their branch group after every return
or gəlirsiz in iiko. The group is photos-only for everyone: any text, caption,
sticker or other message is deleted. Only the bot writes. Every night the bot
posts a summary (iiko operations vs receipts posted, counts only, no names) and
then each iiko operation as its own entry; managers react to each entry in
Telegram after checking it. Admins can call /report for the day so far; the
command message is deleted after it runs.

Environment variables:
  BOT_TOKEN       required
  DATABASE_URL    Railway Postgres URL (falls back to a local SQLite file)
  IIKO_HOST       default https://nopa-coffee-co.iiko.it
  IIKO_LOGIN      default APIBot
  IIKO_PASSWORD   required for iiko (set in Railway Variables, never in code)
  REPORT_TIME     default 00:30 (Baku time). A time after midnight reports the
                  previous day; the day then runs from that time to that time.
"""

import asyncio
import hashlib
import logging
import os
import re
import sqlite3
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from zoneinfo import ZoneInfo

import requests
from telegram import Update
from telegram.constants import ChatType
from telegram.error import RetryAfter
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ── CONFIG ────────────────────────────────────────────────────────────────────
BAKU = ZoneInfo("Asia/Baku")
def _env(name, default=""):
    # strip spaces/line breaks that sneak in when pasting values into Railway
    return (os.environ.get(name) or default).strip()


BOT_TOKEN = _env("BOT_TOKEN")
DATABASE_URL = _env("DATABASE_URL")
IIKO_HOST = _env("IIKO_HOST", "https://nopa-coffee-co.iiko.it").rstrip("/")
IIKO_LOGIN = _env("IIKO_LOGIN", "APIBot")
IIKO_PASSWORD = _env("IIKO_PASSWORD")
REPORT_TIME = _env("REPORT_TIME", "00:30")
ADMIN_CACHE_SEC = 600
_RH, _RM = map(int, REPORT_TIME.split(":"))
# Business day boundary: a report time after midnight (before noon) is also the
# cut-off, so a receipt posted at 00:10 still belongs to the previous day.
DAY_CUTOFF = dtime(_RH, _RM) if _RH < 12 else dtime(0, 0)
TEMP_MESSAGE_SEC = 30  # /report and setup replies disappear after 30 seconds

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("nopa")


# ── DATABASE ──────────────────────────────────────────────────────────────────
class DB:
    """Tiny wrapper: Postgres on Railway, SQLite locally. Same SQL for both."""

    def __init__(self, url: str):
        self.url = url
        self.pg = url.startswith("postgres")
        self._connect()
        self.execute(
            "CREATE TABLE IF NOT EXISTS branches ("
            " chat_id BIGINT PRIMARY KEY, dept_id TEXT NOT NULL, dept_name TEXT NOT NULL)"
        )
        self.execute(
            "CREATE TABLE IF NOT EXISTS photos ("
            " chat_id BIGINT NOT NULL, message_id BIGINT NOT NULL, user_id BIGINT,"
            " user_name TEXT, posted_at TEXT NOT NULL, caption TEXT,"
            " PRIMARY KEY (chat_id, message_id))"
        )

    def _connect(self):
        if self.pg:
            import psycopg

            self.conn = psycopg.connect(self.url, autocommit=True)
        else:
            self.conn = sqlite3.connect(self.url or "receipts.db", check_same_thread=False)
            self.conn.isolation_level = None

    def _run(self, sql, params):
        if self.pg:
            sql = sql.replace("?", "%s")
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []
        finally:
            cur.close()

    def execute(self, sql, params=()):
        try:
            return self._run(sql, params)
        except Exception:
            if not self.pg:
                raise
            log.warning("DB error, reconnecting once", exc_info=True)
            self._connect()
            return self._run(sql, params)

    # branches
    def set_branch(self, chat_id, dept_id, dept_name):
        self.execute(
            "INSERT INTO branches (chat_id, dept_id, dept_name) VALUES (?, ?, ?)"
            " ON CONFLICT (chat_id) DO UPDATE SET dept_id = excluded.dept_id,"
            " dept_name = excluded.dept_name",
            (chat_id, dept_id, dept_name),
        )

    def get_branch(self, chat_id):
        rows = self.execute("SELECT dept_id, dept_name FROM branches WHERE chat_id = ?", (chat_id,))
        return rows[0] if rows else None

    def all_branches(self):
        return self.execute("SELECT chat_id, dept_id, dept_name FROM branches")

    def migrate_chat(self, old_id, new_id):
        self.execute("UPDATE branches SET chat_id = ? WHERE chat_id = ?", (new_id, old_id))
        self.execute("UPDATE photos SET chat_id = ? WHERE chat_id = ?", (new_id, old_id))

    # photos
    def add_photo(self, chat_id, message_id, user_id, user_name, posted_at_utc, caption):
        self.execute(
            "INSERT INTO photos (chat_id, message_id, user_id, user_name, posted_at, caption)"
            " VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
            (chat_id, message_id, user_id, user_name, posted_at_utc.isoformat(), caption),
        )

    def photo_ids(self, chat_id, start_utc, end_utc):
        rows = self.execute(
            "SELECT message_id FROM photos WHERE chat_id = ? AND posted_at >= ? AND posted_at < ?",
            (chat_id, start_utc.isoformat(), end_utc.isoformat()),
        )
        return [int(r[0]) for r in rows]

    def delete_photo(self, chat_id, message_id):
        self.execute("DELETE FROM photos WHERE chat_id = ? AND message_id = ?", (chat_id, message_id))

    def count_photos(self, chat_id, start_utc, end_utc):
        rows = self.execute(
            "SELECT COUNT(*) FROM photos WHERE chat_id = ? AND posted_at >= ? AND posted_at < ?",
            (chat_id, start_utc.isoformat(), end_utc.isoformat()),
        )
        return int(rows[0][0]) if rows else 0


db: DB = None  # set in main()


# ── IIKO ──────────────────────────────────────────────────────────────────────
def _http(method, url, **kw):
    """iiko request with retries: connections to iiko occasionally drop."""
    for attempt in range(3):
        try:
            return requests.request(method, url, **kw)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            if attempt == 2:
                raise
            log.warning("iiko connection failed, retrying (%s/2)", attempt + 1)
            time.sleep(5 * (attempt + 1))


def iiko_token():
    if not IIKO_PASSWORD:
        raise RuntimeError("IIKO_PASSWORD is not set in Railway Variables")
    pwd = hashlib.sha1(IIKO_PASSWORD.encode()).hexdigest()
    r = _http(
        "GET",
        f"{IIKO_HOST}/resto/api/auth", params={"login": IIKO_LOGIN, "pass": pwd}, timeout=20
    )
    r.raise_for_status()
    return r.text.strip()


def iiko_logout(token):
    try:
        requests.get(f"{IIKO_HOST}/resto/api/logout", params={"key": token}, timeout=10)
    except Exception:
        pass


def iiko_olap(token, body):
    r = _http(
        "POST",
        f"{IIKO_HOST}/resto/api/v2/reports/olap",
        params={"key": token},
        json=body,
        headers={"Content-Type": "application/json"},
        timeout=60,
    )
    if r.status_code != 200:
        raise RuntimeError(f"iiko OLAP {r.status_code}: {r.text[:300]}")
    return r.json().get("data", [])


def _day_filter(d: date):
    s = d.isoformat()
    return {
        "filterType": "DateRange",
        "periodType": "CUSTOM",
        "from": s,
        "to": s,
        "includeLow": True,
        "includeHigh": True,
    }


_TIME_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})")


def parse_iiko_time(value):
    """iiko CloseTime is Baku local time, e.g. 2026-07-07T20:37:15.46"""
    m = _TIME_RE.match(value or "")
    if not m:
        return None
    return datetime(*map(int, m.groups()), tzinfo=BAKU)


def _group_orders(rows, amount_field, kind):
    orders = {}
    for r in rows:
        key = (r.get("OrderNum"), r.get("CloseTime"))
        o = orders.setdefault(
            key,
            {
                "kind": kind,
                "order": r.get("OrderNum"),
                "time": parse_iiko_time(r.get("CloseTime")),
                "cashier": r.get("Cashier") or "?",
                "category": r.get("NonCashPaymentType"),
                "reason": None,
                "amount": 0.0,
                "items": [],
            },
        )
        typed = (r.get("WriteoffReason") or "").strip()
        if typed and not o["reason"]:
            o["reason"] = typed
        amount = float(r.get(amount_field) or 0)
        o["amount"] += amount
        dish = (r.get("DishName") or "").strip()
        if amount > 0 and dish:
            o["items"].append((dish, amount))
    return [o for o in orders.values() if o["amount"] > 0]


def fetch_operations(dept_id: str, day: date):
    """All returns and gəlirsiz orders for one department and accounting day."""
    dept = {"filterType": "IncludeValues", "values": [dept_id]}
    token = iiko_token()
    try:
        returns = iiko_olap(
            token,
            {
                "reportType": "SALES",
                "buildSummary": False,
                "groupByRowFields": ["OrderNum", "CloseTime", "Cashier", "DishName"],
                "aggregateFields": ["DishReturnSum"],
                "filters": {
                    "Department.Id": dept,
                    "Storned": {"filterType": "IncludeValues", "values": ["TRUE"]},
                    "OpenDate.Typed": _day_filter(day),
                },
            },
        )
        writeoffs = iiko_olap(
            token,
            {
                "reportType": "SALES",
                "buildSummary": False,
                "groupByRowFields": [
                    "OrderNum", "CloseTime", "Cashier", "NonCashPaymentType", "WriteoffReason",
                    "DishName",
                ],
                "aggregateFields": ["DishSumInt"],
                "filters": {
                    "Department.Id": dept,
                    "PayTypes": {"filterType": "IncludeValues", "values": ["(no payment)"]},
                    "NonCashPaymentType.DocumentType": {
                        "filterType": "IncludeValues",
                        "values": ["WRITEOFF_DOCUMENT"],
                    },
                    "OpenDate.Typed": _day_filter(day),
                },
            },
        )
        ret_ops = _group_orders(returns, "DishReturnSum", "Qaytarma")
        if ret_ops:
            try:
                _add_return_reasons(token, dept_id, day, ret_ops)
            except Exception:
                log.exception("Could not read return reasons; report goes out without them")
    finally:
        iiko_logout(token)
    ops = ret_ops + _group_orders(writeoffs, "DishSumInt", "Gəlirsiz")
    far_future = datetime.max.replace(tzinfo=BAKU)
    ops.sort(key=lambda o: o["time"] or far_future)
    return ops


# ── RETURN REASONS ────────────────────────────────────────────────────────────
# iiko does not store a reason on the returned receipt. A return opens a NEW
# order with the same items; the cashier deletes the changed item there and types
# the reason on that deletion (OLAP field DeletionComment). The event journal's
# "orderReturned" event links the two: its comment reads "<new order> - sifarişin
# yeni nömrəsi."
_NEW_ORDER_RE = re.compile(r"^\s*(\d+)\s*-")
NO_ITEM_CHANGE = "məhsul dəyişdirilməyib (ödəniş düzəlişi ola bilər)"


def _dept_code(token, dept_id):
    r = _http(
        "GET",
        f"{IIKO_HOST}/resto/api/corporation/departments", params={"key": token}, timeout=30
    )
    r.raise_for_status()
    for item in ET.fromstring(r.content).iter("corporateItemDto"):
        if item.findtext("id") == dept_id:
            return (item.findtext("code") or "").strip() or None
    return None


def _return_links(token, day: date, dept_code):
    """{returned order number: new order number} from the event journal."""
    r = _http(
        "GET",
        f"{IIKO_HOST}/resto/api/events",
        params={
            "key": token,
            "from_time": f"{day.isoformat()}T00:00:00.000",
            "to_time": f"{(day + timedelta(days=1)).isoformat()}T06:00:00.000",
        },
        timeout=180,
    )
    r.raise_for_status()
    links = {}
    for ev in ET.fromstring(r.content).iter("event"):
        if ev.findtext("type") != "orderReturned":
            continue
        if dept_code and (ev.findtext("departmentId") or "").strip() != dept_code:
            continue
        attrs = {a.findtext("name"): a.findtext("value") for a in ev.findall("attribute")}
        try:
            returned = int(float(attrs.get("orderNum") or ""))
        except ValueError:
            continue
        m = _NEW_ORDER_RE.match(attrs.get("comment") or "")
        if m:
            links[returned] = int(m.group(1))
    return links


def _deletion_comments(token, dept_id, day: date, order_nums):
    """{order number: [typed deletion reasons]} for the given orders."""
    rows = iiko_olap(
        token,
        {
            "reportType": "SALES",
            "buildSummary": False,
            "groupByRowFields": ["OrderNum", "DeletionComment"],
            "aggregateFields": ["DishSumInt"],
            "filters": {
                "Department.Id": {"filterType": "IncludeValues", "values": [dept_id]},
                "OpenDate.Typed": {
                    "filterType": "DateRange",
                    "periodType": "CUSTOM",
                    "from": day.isoformat(),
                    "to": (day + timedelta(days=1)).isoformat(),
                    "includeLow": True,
                    "includeHigh": True,
                },
            },
        },
    )
    out = {}
    for r in rows:
        num, text = r.get("OrderNum"), (r.get("DeletionComment") or "").strip()
        if num in order_nums and text and text not in out.setdefault(num, []):
            out[num].append(text)
    return out


def _add_return_reasons(token, dept_id, day: date, ret_ops):
    links = _return_links(token, day, _dept_code(token, dept_id))
    new_orders = {links[o["order"]] for o in ret_ops if o["order"] in links}
    comments = _deletion_comments(token, dept_id, day, new_orders) if new_orders else {}
    for o in ret_ops:
        new = links.get(o["order"])
        if new is None:
            continue  # link not found: show no reason line rather than a wrong one
        o["reason"] = "; ".join(comments.get(new, [])) or NO_ITEM_CHANGE


def fetch_departments():
    token = iiko_token()
    try:
        r = _http(
        "GET",
            f"{IIKO_HOST}/resto/api/corporation/departments", params={"key": token}, timeout=20
        )
        r.raise_for_status()
        root = ET.fromstring(r.content)
    finally:
        iiko_logout(token)
    return [
        (item.findtext("id"), item.findtext("name"))
        for item in root.iter("corporateItemDto")
        if item.findtext("type") == "DEPARTMENT"
    ]


_AZ = str.maketrans("əıöüşçğƏIÖÜŞÇĞİ", "eiouscgeiouscgi")


def normalize(s: str) -> str:
    return (s or "").translate(_AZ).lower().strip()


# ── REPORT ────────────────────────────────────────────────────────────────────
def _hm(t):
    return t.strftime("%H:%M") if t else "--:--"


def build_summary(dept_name, day, ops, photo_count, iiko_error=None, preview=False):
    title = "Hesabat (indiyədək)" if preview else "Gündəlik hesabat"
    lines = [f"📊 {title} — {dept_name} — {day.strftime('%d.%m.%Y')}", ""]
    if iiko_error:
        lines.append("⚠️ iiko ilə əlaqə alınmadı, iiko sayı yoxdur.")
        lines.append(f"📷 Göndərilən qəbz: {photo_count}")
        return "\n".join(lines)
    n_ret = sum(1 for o in ops if o["kind"] == "Qaytarma")
    n_exp = len(ops) - n_ret
    lines.append(f"🖥️ iiko: {len(ops)} ({n_ret} qaytarma, {n_exp} gəlirsiz)")
    lines.append(f"📷 Göndərilən qəbz: {photo_count}")
    lines.append("")
    diff = len(ops) - photo_count
    if diff > 0:
        lines.append(f"🚨 {diff} qəbz çatışmır")
    elif diff < 0:
        lines.append(f"⚠️ {-diff} artıq şəkil (iiko-da qarşılığı yoxdur)")
    else:
        lines.append("✅ Say uyğundur")
    if ops and not preview:
        lines.append("")
        lines.append("Yoxladıqdan sonra hər əməliyyata ✅ reaksiya qoyun.")
    return "\n".join(lines)


def build_entry(op, idx, total):
    label = op["kind"]
    if op["kind"] == "Gəlirsiz" and op.get("category"):
        label += f" ({op['category']})"
    lines = [f"🧾 {idx}/{total} · {label} · ⏰ {_hm(op['time'])} · {op['amount']:.2f} AZN"]
    for dish, amount in op["items"]:
        lines.append(f"   • {dish} — {amount:.2f}")
    if op.get("reason"):
        lines.append(f"   📝 {op['reason']}")
    return "\n".join(lines)


def split_message(text, limit=4000):
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    if cur.strip():
        chunks.append(cur)
    return chunks


async def send(bot, chat_id, text, **kw):
    """Send with one retry on Telegram flood control (about 20 messages/min per group)."""
    for attempt in range(3):
        try:
            return await bot.send_message(chat_id=chat_id, text=text, **kw)
        except RetryAfter as e:
            await asyncio.sleep(float(getattr(e, "retry_after", 5)) + 1)
    return await bot.send_message(chat_id=chat_id, text=text, **kw)


def _is_gone(error) -> bool:
    text = str(error).lower()
    return "not found" in text or "message_id_invalid" in text or "message id invalid" in text


async def drop_deleted_photos(bot, chat_id, start_utc, end_utc):
    """Telegram never tells bots about deleted messages. So before counting,
    re-apply the 👍 reaction to every saved photo: if Telegram says the message
    is not found, the cashier deleted it and it no longer counts."""
    for message_id in db.photo_ids(chat_id, start_utc, end_utc):
        try:
            await bot.set_message_reaction(chat_id=chat_id, message_id=message_id, reaction="👍")
        except RetryAfter as e:
            await asyncio.sleep(float(getattr(e, "retry_after", 5)) + 1)
        except Exception as e:
            if _is_gone(e):
                db.delete_photo(chat_id, message_id)
                log.info("Photo %s in %s was deleted, not counted", message_id, chat_id)
            else:
                log.warning("Reaction check failed for %s: %s (still counted)", message_id, e)
        await asyncio.sleep(0.1)


def business_day(now: datetime) -> date:
    """The business day a moment belongs to (days run from DAY_CUTOFF to DAY_CUTOFF)."""
    now = now.astimezone(BAKU)
    d = now.date()
    if now.time() < DAY_CUTOFF:
        d -= timedelta(days=1)
    return d


async def report_for(bot, chat_id, dept_id, dept_name, day: date, preview=False):
    start = datetime.combine(day, DAY_CUTOFF, tzinfo=BAKU)
    start_utc = start.astimezone(timezone.utc)
    end_utc = (start + timedelta(days=1)).astimezone(timezone.utc)
    await drop_deleted_photos(bot, chat_id, start_utc, end_utc)
    photo_count = db.count_photos(chat_id, start_utc, end_utc)
    ops, err = [], None
    try:
        ops = await asyncio.to_thread(fetch_operations, dept_id, day)
    except Exception as e:
        log.exception("iiko fetch failed for %s", dept_name)
        err = e
    summary = build_summary(dept_name, day, ops, photo_count, iiko_error=err, preview=preview)
    if preview:
        body = "\n\n".join(build_entry(op, i, len(ops)) for i, op in enumerate(ops, 1))
        text = summary + ("\n\n" + body if body else "")
        return [await send(bot, chat_id, chunk) for chunk in split_message(text)]
    await send(bot, chat_id, summary)
    for i, op in enumerate(ops, 1):
        await asyncio.sleep(1)
        for chunk in split_message(build_entry(op, i, len(ops))):
            await send(bot, chat_id, chunk)


async def nightly(context: ContextTypes.DEFAULT_TYPE):
    # The job fires exactly at the cut-off, so look one minute back: that is the day just ended.
    day = business_day(datetime.now(BAKU) - timedelta(minutes=1))
    for chat_id, dept_id, dept_name in db.all_branches():
        try:
            await report_for(context.bot, chat_id, dept_id, dept_name, day)
        except Exception:
            log.exception("Nightly report failed for %s", dept_name)


# ── TELEGRAM HELPERS ──────────────────────────────────────────────────────────
async def is_admin(context, chat_id, message) -> bool:
    if message.sender_chat and message.sender_chat.id == chat_id:
        return True  # anonymous group admin
    user = message.from_user
    if not user:
        return False
    cache = context.bot_data.setdefault("admins", {})
    entry = cache.get(chat_id)
    if not entry or time.monotonic() - entry[0] > ADMIN_CACHE_SEC:
        admins = await context.bot.get_chat_administrators(chat_id)
        entry = (time.monotonic(), {a.user.id for a in admins})
        cache[chat_id] = entry
    return user.id in entry[1]


async def _delete_later(context: ContextTypes.DEFAULT_TYPE):
    data = context.job.data
    try:
        await context.bot.delete_message(data["chat_id"], data["message_id"])
    except Exception:
        pass


def delete_after(context, chat_id, messages, seconds=TEMP_MESSAGE_SEC):
    for m in messages or []:
        if m is not None:
            context.job_queue.run_once(
                _delete_later, seconds, data={"chat_id": chat_id, "message_id": m.message_id}
            )


async def warn(context, chat_id, text, seconds=20):
    try:
        m = await context.bot.send_message(chat_id=chat_id, text=text)
        context.job_queue.run_once(
            _delete_later, seconds, data={"chat_id": chat_id, "message_id": m.message_id}
        )
    except Exception:
        log.warning("Could not send warning", exc_info=True)


async def safe_delete(message):
    try:
        await message.delete()
    except Exception:
        log.warning("Could not delete message: is the bot an admin with 'Delete messages'?")


def _is_image(message):
    if message.photo:
        return True
    doc = message.document
    return bool(doc and (doc.mime_type or "").startswith("image/"))


# ── HANDLERS ──────────────────────────────────────────────────────────────────
async def on_group_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    if not msg or chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP):
        return
    if not db.get_branch(chat.id):
        return  # group not registered yet: stay quiet
    if msg.from_user and msg.from_user.is_bot:
        return

    if _is_image(msg) and not (msg.caption or "").strip():
        name = msg.from_user.full_name if msg.from_user else "Admin"
        uid = msg.from_user.id if msg.from_user else None
        db.add_photo(chat.id, msg.message_id, uid, name, msg.date.astimezone(timezone.utc), "")
        try:
            await msg.set_reaction("👍")
        except Exception:
            pass
        return

    # Anything else, from anyone (admins included): text, caption, sticker, voice...
    await safe_delete(msg)
    if _is_image(msg):
        await warn(context, chat.id, "📸 Yalnız şəkil göndərin, yazısız. Şəkli yenidən göndərin.", 20)
    else:
        await warn(context, chat.id, "Bu qrupda yalnız qəbz şəkli göndərilir.", 15)


async def on_migrate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if msg and msg.migrate_to_chat_id:
        db.migrate_chat(update.effective_chat.id, msg.migrate_to_chat_id)
        log.info("Group migrated %s -> %s", update.effective_chat.id, msg.migrate_to_chat_id)


async def cmd_branch(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    if chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP):
        await msg.reply_text("Bu əmr filial qrupunda işləyir.")
        return
    if not await is_admin(context, chat.id, msg):
        await safe_delete(msg)
        return
    current = db.get_branch(chat.id)
    if current:
        sender = await context.bot.get_chat_member(chat.id, msg.from_user.id) if msg.from_user else None
        if not sender or sender.status != "creator":
            await safe_delete(msg)
            await warn(
                context,
                chat.id,
                f"🔒 Bu qrup artıq {current[1]} filialına bağlıdır. Yalnız qrupun sahibi dəyişə bilər.",
                TEMP_MESSAGE_SEC,
            )
            return
    query = normalize(" ".join(context.args))
    try:
        depts = await asyncio.to_thread(fetch_departments)
    except Exception:
        log.exception("Department list failed")
        await safe_delete(msg)
        await warn(context, chat.id, "⚠️ iiko-dan filial siyahısı alınmadı. Bir az sonra yenidən yoxlayın.", TEMP_MESSAGE_SEC)
        return
    hits = [d for d in depts if query and query in normalize(d[1])]
    if len(hits) != 1:
        names = "\n".join(f"• {n}" for _, n in depts)
        await safe_delete(msg)
        await warn(
            context, chat.id, "Filialı yazın, məsələn: /branch xalqlar\n\niiko-dakı filiallar:\n" + names, TEMP_MESSAGE_SEC
        )
        return
    dept_id, dept_name = hits[0]
    db.set_branch(chat.id, dept_id, dept_name)
    await safe_delete(msg)

    me = await context.bot.get_chat_member(chat.id, context.bot.id)
    can_delete = getattr(me, "can_delete_messages", False) or me.status == "creator"
    note = (
        ""
        if can_delete
        else "\n\n⚠️ Botu admin edin və 'Delete messages' icazəsini verin, yoxsa əlavə mesajları silə bilməz."
    )
    await warn(
        context,
        chat.id,
        f"✅ Bu qrup: {dept_name}\n"
        f"Hər qaytarma və gəlirsizdən sonra qəbzin şəklini buraya göndərin, yazısız.\n"
        f"Qrupda yalnız şəkil göndərilir, başqa mesajlar silinir.\n"
        f"Hesabat hər gün {REPORT_TIME}-da." + note,
        TEMP_MESSAGE_SEC,
    )


async def cmd_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    if chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP):
        return
    if not await is_admin(context, chat.id, msg):
        await safe_delete(msg)
        return
    branch = db.get_branch(chat.id)
    if not branch:
        await safe_delete(msg)
        await warn(context, chat.id, "Əvvəlcə filialı təyin edin: /branch xalqlar", TEMP_MESSAGE_SEC)
        return
    day = business_day(datetime.now(BAKU))
    if context.args:
        try:
            day = date.fromisoformat(context.args[0])
        except ValueError:
            await safe_delete(msg)
            await warn(context, chat.id, "Tarix formatı: /report 2026-12-17", TEMP_MESSAGE_SEC)
            return
    await safe_delete(msg)
    sent = await report_for(context.bot, chat.id, branch[0], branch[1], day, preview=True)
    delete_after(context, chat.id, sent)


async def on_private(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "Bu bot yalnız filial qruplarında işləyir. Qəbzin şəklini qrupa göndərin."
    )


async def on_error(update, context: ContextTypes.DEFAULT_TYPE):
    log.error("Unhandled error", exc_info=context.error)


# ── MAIN ──────────────────────────────────────────────────────────────────────
def main():
    global db
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN is not set")
    db = DB(DATABASE_URL)

    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(MessageHandler(filters.StatusUpdate.MIGRATE, on_migrate))
    app.add_handler(CommandHandler("branch", cmd_branch))
    app.add_handler(CommandHandler("report", cmd_report))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE, on_private))
    app.add_handler(MessageHandler(filters.ChatType.GROUPS & ~filters.StatusUpdate.ALL, on_group_message))
    app.add_error_handler(on_error)

    app.job_queue.run_daily(nightly, time=dtime(_RH, _RM, tzinfo=BAKU), name="nightly")

    log.info("NOPA Receipts Bot running. iiko=%s, report at %s", IIKO_HOST, REPORT_TIME)
    # drop_pending_updates=False: photos sent during a redeploy are still received.
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=False)


if __name__ == "__main__":
    main()

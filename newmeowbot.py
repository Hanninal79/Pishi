# -*- coding: utf-8 -*-
"""
یوزربات پیشرفته مدیریت تسک‌های ارسال خودکار + سیستم منشن مخفی — نسخه ۳
شامل: پنل شیشه‌ای کامل با ویزارد افزودن تسک (انتخاب گروه از لیست دیالوگ‌های واقعی
یوزرتان، انتخاب فاصله زمانی و زمان حذف با دکمه، دریافت متن پیام)، مانیتورینگ زنده،
اعلان دقیق بعد از هر ارسال، برچسب/نام‌گذاری تسک، نسخه‌های چندگانه پیام، بازه زمانی
و روزهای مجاز ارسال، سقف تعداد ارسال، پخش یک‌باره، بکاپ/خروجی، جستجو و ده‌ها قابلیت دیگر.

راهنمای پایداری اجرا روی Termux (بیرون از این فایل، تو ترمینال اجرا کن):
    pkg install termux-api tmux -y
    termux-wake-lock                       # جلوگیری از خواب رفتن سیستم وقتی صفحه خاموشه
    tmux new -s bot                        # یه سشن جدا که با بستن ترموکس نمیره
    python3 advanced_task_userbot_v3.py    # اجرای ربات داخل tmux
    # برای خروج بدون قطع ربات: Ctrl+B سپس D
    # برای برگشت به سشن: tmux attach -t bot
همچنین از تنظیمات اندروید، بهینه‌سازی باتری رو برای Termux غیرفعال کن (Battery > Unrestricted)
تا سیستم‌عامل پروسه رو در پس‌زمینه نکشه.
"""

import asyncio
import html as html_lib
import json
import logging
import os
import random
import re
import sqlite3
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from telethon import TelegramClient, events, types, utils, Button, functions
from telethon.tl.types import Channel, Chat, User
from telethon.errors import FloodWaitError

try:
    import jdatetime
    HAS_JDATETIME = True
except ImportError:
    HAS_JDATETIME = False

# ===================== تنظیمات =====================
API_ID = 
API_HASH = ''
PHONE = '+'
BOT_TOKEN = '8740506031:AAEGI6o7rPC5q7nCxB6AT6KLbqwIptUWZqM'
OWNER_ID = 6591588278
OWNER_USERNAME = 'HaMaGhT'  # یوزرنیم مالک، برای امضای شیک ربات و لینک مستقیم به پیوی

DB_FILE = 'bot_data.db'
MIN_INTERVAL_MINUTES = 1
MIN_INTERVAL_SECONDS = 10
JITTER_MAX_SECONDS = 20
MAX_CONSECUTIVE_FAILURES = 5
MAX_CONCURRENT_SENDS = 3
ENTITY_CACHE_TTL = 3600
MAX_MESSAGE_LENGTH = 4000
LIVE_UPDATE_INTERVAL = 5
LIVE_MAX_DURATION = 3600
TEHRAN_TZ = ZoneInfo("Asia/Tehran")
DAY_CODES = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun']
VALID_DAYS = set(DAY_CODES)
# ===================================================

logging.basicConfig(
    format='[%(asctime)s] %(levelname)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    level=logging.INFO
)
logger = logging.getLogger('advanced_userbot')

user_client = TelegramClient('user_session', API_ID, API_HASH)
bot_client = TelegramClient('bot_session', API_ID, API_HASH)

conn = sqlite3.connect(DB_FILE, check_same_thread=False)
conn.row_factory = sqlite3.Row
db_lock = asyncio.Lock()

send_semaphore = asyncio.Semaphore(MAX_CONCURRENT_SENDS)
entity_cache = {}
processing_tasks = set()
live_monitors = {}       # task_id یا 'all' -> asyncio.Task
me_cache = {'user': None}

START_TIME = 0.0
global_notify_enabled = True
global_quiet_until = 0.0
humanize_skip_chance = 0.03

RESPONSE_CHECK_WAIT_NO_DELETE = 5   # وقتی حذف خودکار نداریم، چقدر برای تشخیص پاسخ صبر کنیم
SPAMBOT_USERNAME = 'SpamBot'
SPAM_CHECK_INTERVAL_HOURS = 12      # هر چند ساعت وضعیت اسپم خودکار چک بشه
DAILY_REPORT_HOUR = 23              # ساعت ارسال گزارش روزانه (وقت تهران)
DAILY_REPORT_MINUTE = 59

# استیت ویزارد افزودن تسک از داخل پنل شیشه‌ای (فقط برای OWNER_ID)
panel_state = {}
WIZARD_TIMEOUT = 600  # اگه ۱۰ دقیقه بی‌پاسخ بمونه، نشست منقضی می‌شه
GROUP_PAGE_SIZE = 8
INTERVAL_PRESETS = [
    ("۵ دقیقه", 5), ("۱۵ دقیقه", 15), ("۳۰ دقیقه", 30),
    ("۱ ساعت", 60), ("۳ ساعت", 180), ("۶ ساعت", 360),
    ("۱۲ ساعت", 720), ("روزی یک‌بار", 1440),
]
DELETE_PRESETS = [
    ("بدون حذف", 0), ("۱۰ ثانیه", 10), ("۳۰ ثانیه", 30),
    ("۱ دقیقه", 60), ("۵ دقیقه", 300),
]


# ===================== لایه دیتابیس =====================
NEW_COLUMNS = [
    ("label", "TEXT DEFAULT ''"),
    ("tag", "TEXT DEFAULT ''"),
    ("max_sends", "INTEGER DEFAULT 0"),
    ("window_start", "TEXT"),
    ("window_end", "TEXT"),
    ("days_mask", "TEXT DEFAULT ''"),
    ("paused_until", "REAL DEFAULT 0"),
    ("interval_seconds", "INTEGER"),
    ("task_kind", "TEXT DEFAULT 'normal'"),
    ("no_response_count", "INTEGER DEFAULT 0"),
    ("last_response_text", "TEXT DEFAULT ''"),
    ("last_response_buttons", "TEXT DEFAULT ''"),
]


def _init_db_sync():
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY,
            message TEXT NOT NULL,
            interval_minutes INTEGER NOT NULL,
            target TEXT NOT NULL,
            target_type TEXT,
            target_display TEXT,
            enabled INTEGER DEFAULT 1,
            last_sent REAL DEFAULT 0,
            next_run REAL DEFAULT 0,
            delete_after INTEGER DEFAULT 0,
            total_sent INTEGER DEFAULT 0,
            fail_count INTEGER DEFAULT 0,
            notify INTEGER DEFAULT 1,
            created_at REAL,
            retry_after REAL DEFAULT 0,
            label TEXT DEFAULT '',
            tag TEXT DEFAULT '',
            max_sends INTEGER DEFAULT 0,
            window_start TEXT,
            window_end TEXT,
            days_mask TEXT DEFAULT '',
            paused_until REAL DEFAULT 0,
            task_kind TEXT DEFAULT 'normal',
            no_response_count INTEGER DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id INTEGER,
            time REAL,
            success INTEGER,
            deleted INTEGER DEFAULT 0,
            error TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS mention_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            time REAL,
            chat_id INTEGER,
            chat_name TEXT,
            chat_username TEXT,
            sender_id INTEGER,
            sender_name TEXT,
            message TEXT,
            message_id INTEGER,
            link TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS task_variants (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id INTEGER,
            text TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS admins (
            user_id INTEGER PRIMARY KEY,
            added_at REAL,
            added_by INTEGER,
            label TEXT DEFAULT '',
            notify_enabled INTEGER DEFAULT 1
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fish_rules (
            fish_type TEXT PRIMARY KEY,
            button_text TEXT,
            always_ask INTEGER DEFAULT 0,
            updated_at REAL
        )
    """)
    # مهاجرت نرم برای دیتابیس‌های نسخه قبلی که ستون‌های جدید رو ندارن
    for col_name, col_def in NEW_COLUMNS:
        try:
            conn.execute(f"ALTER TABLE tasks ADD COLUMN {col_name} {col_def}")
        except sqlite3.OperationalError:
            pass
    # پرکردن مقدار اولیه‌ی interval_seconds برای تسک‌های قدیمی از روی interval_minutes
    conn.execute("UPDATE tasks SET interval_seconds = interval_minutes * 60 WHERE interval_seconds IS NULL")
    conn.commit()


async def init_db():
    async with db_lock:
        await asyncio.to_thread(_init_db_sync)


async def db_execute(query, params=(), fetch=None):
    async with db_lock:
        def _run():
            cur = conn.execute(query, params)
            if fetch == 'one':
                row = cur.fetchone()
                conn.commit()
                return row
            elif fetch == 'all':
                rows = cur.fetchall()
                conn.commit()
                return rows
            conn.commit()
            return cur.lastrowid
        return await asyncio.to_thread(_run)


async def get_task(tid):
    row = await db_execute("SELECT * FROM tasks WHERE id=?", (tid,), fetch='one')
    return dict(row) if row else None


async def get_all_tasks():
    rows = await db_execute("SELECT * FROM tasks ORDER BY id", fetch='all')
    return [dict(r) for r in rows]


async def generate_unique_task_id():
    while True:
        tid = int(time.time() * 1000)
        if not await get_task(tid):
            return tid
        await asyncio.sleep(0.001)


async def log_history(task_id, ts, success, deleted=False, error=None):
    await db_execute(
        "INSERT INTO history (task_id, time, success, deleted, error) VALUES (?,?,?,?,?)",
        (task_id, ts, 1 if success else 0, 1 if deleted else 0, error)
    )


async def today_send_count(tid):
    row = await db_execute(
        "SELECT COUNT(*) as c FROM history WHERE task_id=? AND success=1 "
        "AND date(time,'unixepoch','localtime')=date('now','localtime')",
        (tid,), fetch='one'
    )
    return row['c'] if row else 0


# ===================== توابع کمکی =====================
async def get_me_cached():
    if me_cache['user'] is None:
        me_cache['user'] = await user_client.get_me()
    return me_cache['user']


async def resolve_entity(target, client):
    now = time.time()
    cached = entity_cache.get(target)
    if cached and now - cached[1] < ENTITY_CACHE_TTL:
        return cached[0]
    try:
        if str(target).lstrip('-').isdigit():
            entity = await client.get_entity(int(target))
        else:
            entity = await client.get_entity(target)
        entity_cache[target] = (entity, now)
        return entity
    except Exception as e:
        logger.warning(f"عدم موفقیت در resolve هدف «{target}»: {e}")
        return None


def get_entity_display_name(entity):
    if entity is None:
        return "نامشخص"
    if isinstance(entity, User):
        return entity.first_name or entity.username or f"کاربر {entity.id}"
    if isinstance(entity, (Chat, Channel)):
        return entity.title or str(entity.id)
    return str(entity)


def format_entity(entity):
    if isinstance(entity, User):
        name = entity.first_name or entity.username or 'بدون نام'
        typ = 'ربات' if entity.bot else 'کاربر'
        return f"👤 {typ} | {name} | ID: {entity.id}"
    elif isinstance(entity, Chat):
        return f"👥 گروه | {entity.title} | ID: {entity.id}"
    elif isinstance(entity, Channel):
        typ = 'کانال' if entity.broadcast else 'سوپرگروه'
        return f"📢 {typ} | {entity.title} | ID: {entity.id}"
    return f"❓ نامشخص | {str(entity)}"


def format_seconds(seconds):
    seconds = max(0, int(seconds))
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d} روز")
    if h:
        parts.append(f"{h} ساعت")
    if m:
        parts.append(f"{m} دقیقه")
    if s and not d:
        parts.append(f"{s} ثانیه")
    return ' و '.join(parts) if parts else "کمتر از ۱ ثانیه"


def esc(text):
    """امن‌سازی متن برای parse_mode='html' (کاراکترهای <, >, & رو escape می‌کنه)."""
    return html_lib.escape(str(text), quote=False)


def wrap_expandable(lines):
    """محتوای طولانی رو داخل یه بخش تاشو (expandable blockquote) می‌ذاره تا پیام شلوغ نشه.
    توجه: پیامی که این تابع توش استفاده میشه باید با parse_mode='html' فرستاده بشه."""
    body = '\n'.join(esc(line) for line in lines)
    return f"<blockquote expandable>{body}</blockquote>"


def wrap_expandable_lines(lines):
    """مثل wrap_expandable ولی همیشه باز نشون داده می‌شه (برای اعلان‌های کوتاه که نیازی به
    جمع‌شدن ندارن، فقط برای گروه‌بندی بصری قشنگ‌تر). پیام باید parse_mode='html' باشه."""
    body = '\n'.join(esc(line) for line in lines)
    return f"<blockquote>{body}</blockquote>"


def format_interval(total_seconds):
    """نمایش دقیق فاصله زمانی؛ اگه ثانیه اضافه داشته باشه mm:ss نشون می‌ده، وگرنه فقط دقیقه."""
    total_seconds = int(total_seconds or 0)
    m, s = divmod(total_seconds, 60)
    if s:
        return f"{m}:{s:02d}"
    return f"{m} دقیقه"


def format_admin_datetime(ts):
    """تاریخ و ساعت دقیق (میلادی + شمسی در صورت وجود jdatetime) به وقت تهران."""
    if not ts:
        return "نامشخص"
    dt = datetime.fromtimestamp(ts, TEHRAN_TZ)
    base = dt.strftime('%Y-%m-%d %H:%M:%S')
    if HAS_JDATETIME:
        jd = jdatetime.datetime.fromgregorian(datetime=dt)
        return f"{base} (شمسی: {jd.strftime('%Y/%m/%d')})"
    return base


PERSIAN_WEEKDAYS = {
    0: 'دوشنبه', 1: 'سه‌شنبه', 2: 'چهارشنبه', 3: 'پنجشنبه',
    4: 'جمعه', 5: 'شنبه', 6: 'یکشنبه',
}


def format_nice_datetime(ts=None):
    """فرمت شیک تاریخ/ساعت برای نمایش تو متن پیام‌ها: روز هفته + تاریخ شمسی/میلادی + ساعت."""
    dt = datetime.fromtimestamp(ts, TEHRAN_TZ) if ts else datetime.now(TEHRAN_TZ)
    weekday = PERSIAN_WEEKDAYS[dt.weekday()]
    time_part = dt.strftime('%H:%M:%S')
    if HAS_JDATETIME:
        jd = jdatetime.datetime.fromgregorian(datetime=dt)
        date_part = jd.strftime('%Y/%m/%d')
        return f"{weekday} {date_part} — ساعت {time_part}"
    date_part = dt.strftime('%Y-%m-%d')
    return f"{weekday} {date_part} — ساعت {time_part}"


def build_signature_html():
    """امضای شیک ربات؛ روش بزنی مستقیم می‌ره به پیوی سازنده. فقط برای پیام‌های parse_mode='html'."""
    return f'✨ <a href="https://t.me/{OWNER_USERNAME}"><b>Anarchy</b></a> ✨'


def build_stranger_message_html():
    """پیام طنز برای غریبه‌هایی که سعی می‌کنن وارد ربات شخصی بشن (مثلاً با /start)."""
    return (
        "🚫 <b>اوه اوه... اینجا فقط برای یه نفره!</b>\n\n"
        "<blockquote>این ربات کاملاً شخصیه و قرار نیست هرکسی بتونه ازش استفاده کنه — "
        "پس نه، دکمه زدن هم فایده نداره 😄 برو یه ربات دیگه پیدا کن رفیق!</blockquote>\n\n"
        "اگه کاری داری یا فکر می‌کنی باید بهت دسترسی بدم، با سازنده‌م تماس بگیر:\n"
        f"{build_signature_html()}\n\n"
        f"🕐 {esc(format_nice_datetime())}"
    )


def build_stranger_popup_text():
    """متن کوتاه popup برای وقتی غریبه رو دکمه‌ها می‌زنه (محدودیت تلگرام: حداکثر ۲۰۰ کاراکتر، بدون HTML)."""
    return "⛔ این ربات کاملاً شخصیه، فقط سازنده‌ش دسترسی داره!\n✨ Anarchy ✨ | تماس: @" + OWNER_USERNAME


def parse_interval_input(text):
    """پارس فاصله زمانی. فرمت‌های مجاز: 'mm:ss' (مثلاً 4:25) یا فقط عدد به‌معنی دقیقه.
    خروجی: کل ثانیه‌ها، یا None اگه نامعتبر بود."""
    text = (text or '').strip()
    if ':' in text:
        parts = text.split(':')
        if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
            return None
        m, s = int(parts[0]), int(parts[1])
        if s > 59:
            return None
        return m * 60 + s
    if text.isdigit():
        return int(text) * 60
    return None


def parse_delete_input(text):
    """پارس زمان حذف. فرمت‌های مجاز: 'mm:ss' یا فقط عدد به‌معنی ثانیه (چون معمولاً کوتاهه).
    خروجی: کل ثانیه‌ها، یا None اگه نامعتبر بود."""
    text = (text or '').strip()
    if ':' in text:
        parts = text.split(':')
        if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
            return None
        m, s = int(parts[0]), int(parts[1])
        if s > 59:
            return None
        return m * 60 + s
    if text.isdigit():
        return int(text)
    return None


def get_time_remaining(task):
    if not task['enabled']:
        return "⏸ غیرفعال"
    now = time.time()
    if task.get('paused_until', 0) and task['paused_until'] > now:
        return f"⏸ موقتاً متوقف ({format_seconds(task['paused_until'] - now)})"
    if task.get('retry_after', 0) and task['retry_after'] > now:
        return f"⏳ محدودیت فلود ({format_seconds(task['retry_after'] - now)})"
    remaining = task['next_run'] - now
    if remaining <= 0:
        return "🔜 در حال ارسال..."
    return format_seconds(remaining)


def get_progress_info(task, length=20):
    """نوار پیشرفت گرافیکی + درصد پیشرفت تا ارسال بعدی."""
    now = time.time()
    if not task['enabled']:
        return "░" * length, 0.0
    if (task.get('paused_until', 0) and task['paused_until'] > now) or \
       (task.get('retry_after', 0) and task['retry_after'] > now):
        return "▒" * length, 0.0
    next_run = task['next_run']
    last_sent = task.get('last_sent', 0)
    total_span = (next_run - last_sent) if last_sent > 0 else (task.get('interval_seconds') or task['interval_minutes'] * 60)
    if total_span <= 0:
        return "█" * length, 100.0
    remaining = next_run - now
    percent = max(0.0, min(100.0, (1 - remaining / total_span) * 100))
    filled = max(0, min(length, int(round(percent / 100 * length))))
    return "█" * filled + "░" * (length - filled), percent


def valid_time_str(s):
    try:
        h, m = map(int, s.split(':'))
        return 0 <= h <= 23 and 0 <= m <= 59
    except Exception:
        return False


def is_within_schedule(task, now_ts):
    now_dt = datetime.fromtimestamp(now_ts, TEHRAN_TZ)
    days_mask = task.get('days_mask') or ''
    if days_mask:
        allowed_days = set(days_mask.split(','))
        if DAY_CODES[now_dt.weekday()] not in allowed_days:
            return False
    ws, we = task.get('window_start'), task.get('window_end')
    if ws and we:
        cur_minutes = now_dt.hour * 60 + now_dt.minute
        sh, sm = map(int, ws.split(':'))
        eh, em = map(int, we.split(':'))
        start_minutes, end_minutes = sh * 60 + sm, eh * 60 + em
        if start_minutes <= end_minutes:
            if not (start_minutes <= cur_minutes <= end_minutes):
                return False
        else:  # بازه‌ای که از نیمه‌شب رد می‌شه (مثلا 22:00 تا 06:00)
            if not (cur_minutes >= start_minutes or cur_minutes <= end_minutes):
                return False
    return True


async def is_admin_or_owner(event):
    if event.sender_id == OWNER_ID:
        return True
    try:
        perms = await user_client.get_permissions(event.chat_id, event.sender_id)
        return bool(perms.is_admin or perms.is_creator)
    except Exception:
        return False


async def is_authorized_admin(user_id):
    """چک می‌کنه آیا این آیدی مالک اصلیه یا یکی از ادمین‌های اضافه‌شده."""
    if user_id == OWNER_ID:
        return True
    row = await db_execute("SELECT 1 FROM admins WHERE user_id=?", (user_id,), fetch='one')
    return bool(row)


async def get_notify_recipients():
    """لیست همه‌ی آیدی‌هایی که باید اعلان بگیرن: مالک اصلی + ادمین‌هایی که اعلانشون فعاله."""
    recipients = [OWNER_ID]
    rows = await db_execute("SELECT user_id FROM admins WHERE notify_enabled=1", fetch='all')
    recipients.extend([r['user_id'] for r in rows])
    return recipients


async def notify_owner(text, respect_mute=True, parse_mode=None):
    if respect_mute:
        if not global_notify_enabled:
            return
        if global_quiet_until > time.time():
            return
    recipients = await get_notify_recipients()
    for uid in recipients:
        try:
            if parse_mode:
                await user_client.send_message(uid, text, parse_mode=parse_mode)
            else:
                await user_client.send_message(uid, text)
        except Exception as e:
            logger.warning(f"ارسال اعلان به {uid} شکست خورد: {e}")


async def get_task_health_warnings():
    rows = await get_all_tasks()
    now = time.time()
    warnings = []
    for t in rows:
        if not t['enabled'] and t['fail_count'] >= MAX_CONSECUTIVE_FAILURES:
            warnings.append(f"⛔ #{t['id']} {t['target_display'][:15]} — به دلیل خطای مکرر غیرفعال شده")
        elif t['fail_count'] >= 2:
            warnings.append(f"⚠️ #{t['id']} {t['target_display'][:15]} — {t['fail_count']} خطای پیاپی")
        if t.get('retry_after', 0) and t['retry_after'] > now:
            warnings.append(
                f"⏳ #{t['id']} {t['target_display'][:15]} — محدودیت فلود تا "
                f"{format_seconds(t['retry_after'] - now)} دیگر"
            )
    return warnings


# ===================== مانیتورینگ زنده =====================
async def run_live_monitor_single(tid, msg):
    start = time.time()
    try:
        while time.time() - start < LIVE_MAX_DURATION:
            task = await get_task(tid)
            if not task:
                await msg.edit(f"❌ تسک {tid} حذف شده. مانیتورینگ متوقف شد.")
                return
            label = task.get('label') or ''
            progress_bar, progress_percent = get_progress_info(task, length=20)
            text = (
                f"📡 **مانیتورینگ زنده — تسک {tid}**{(' | ' + label) if label else ''}\n"
                f"━━━━━━━━━━━━━━━━━\n"
                f"📍 مقصد: {task['target_display']}\n"
                f"🔄 وضعیت: {'فعال ✅' if task['enabled'] else 'غیرفعال ⏸'}\n"
                f"📨 کل ارسال‌ها: {task['total_sent']}\n"
                f"⏳ تا تسک بعدی: {get_time_remaining(task)}\n"
                f"📈 پیشرفت: [{progress_bar}] {progress_percent:.1f}%\n"
                f"🕐 بروزرسانی: {datetime.now(TEHRAN_TZ).strftime('%H:%M:%S')}\n"
                f"━━━━━━━━━━━━━━━━━\n"
                f"برای توقف: .livestop {tid}"
            )
            try:
                await msg.edit(text)
            except Exception:
                pass
            await asyncio.sleep(LIVE_UPDATE_INTERVAL)
        try:
            await msg.edit(f"⏹ مانیتورینگ زنده تسک {tid} به دلیل اتمام زمان (۱ ساعت) متوقف شد.")
        except Exception:
            pass
    except asyncio.CancelledError:
        pass
    finally:
        live_monitors.pop(tid, None)


async def run_live_monitor_all(msg):
    start = time.time()
    try:
        while time.time() - start < LIVE_MAX_DURATION:
            rows = await get_all_tasks()
            active = [t for t in rows if t['enabled']]
            if not active:
                text = "📡 **داشبورد زنده تسک‌ها**\n\n❌ هیچ تسک فعالی نیست"
            else:
                lines = []
                for t in active:
                    bar, pct = get_progress_info(t, length=10)
                    label = f" | {t['label']}" if t.get('label') else ''
                    lines.append(f"#{t['id']}{label} [{bar}] {pct:.0f}% → {get_time_remaining(t)}")
                text = (
                    "📡 **داشبورد زنده تسک‌ها**\n"
                    "━━━━━━━━━━━━━━━━━\n" + "\n".join(lines) +
                    f"\n━━━━━━━━━━━━━━━━━\n"
                    f"🕐 بروزرسانی: {datetime.now(TEHRAN_TZ).strftime('%H:%M:%S')}\n"
                    f"برای توقف: .livestop all"
                )
            try:
                await msg.edit(text)
            except Exception:
                pass
            await asyncio.sleep(LIVE_UPDATE_INTERVAL)
        try:
            await msg.edit("⏹ داشبورد زنده به دلیل اتمام زمان (۱ ساعت) متوقف شد.")
        except Exception:
            pass
    except asyncio.CancelledError:
        pass
    finally:
        live_monitors.pop('all', None)


# ===================== موتور اصلی ارسال تسک‌ها =====================
async def detect_chat_response_msg(entity, after_msg_id, wait_seconds):
    """مثل detect_chat_response ولی خودِ آبجکت پیام رو برمی‌گردونه (برای دسترسی به دکمه‌ها)."""
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        await asyncio.sleep(min(1.0, max(0.2, deadline - time.time())))
        try:
            recent = await user_client.get_messages(entity, min_id=after_msg_id, limit=3)
            if recent:
                return recent[0]
        except Exception:
            pass
    return None


async def detect_chat_response(entity, after_msg_id, wait_seconds):
    """در طول wait_seconds چک می‌کنه آیا پیام جدیدی بعد از پیام خودمون تو همون چت اومده یا نه
    (برای تایید اینکه واقعاً یه چیزی/کسی به پیام ارسالی واکنش نشون داده)."""
    msg = await detect_chat_response_msg(entity, after_msg_id, wait_seconds)
    if msg:
        return True, (msg.raw_text or '[پیام غیرمتن/رسانه]')
    return False, None


# ---------------- سیستم ماهی 🐟 ----------------
def normalize_fa(text):
    """حذف فاصله و نیم‌فاصله و یکسان‌سازی حروف عربی/فارسی، برای تطبیق مقاوم‌تر متن پیام‌ها و دکمه‌ها."""
    text = text or ''
    return (text.replace(' ', '').replace('\u200c', '')
            .replace('ي', 'ی').replace('ك', 'ک'))


SPECIAL_RESPONSE_WAIT_SECONDS = 20
NO_RESPONSE_ALERT_THRESHOLD = 3
FISH_TYPE_KEYWORDS = {
    'کمیاب': ['کمیاب'],
    'حماسی': ['حماسی'],
    'معمولی': ['معمولی'],
    'افسانه‌ای': ['افسانه‌ای', 'افسانه ای', 'افسانهای'],
}

pending_fish_choices = {}  # request_id -> اطلاعات لازم برای کلیک بعد از انتخاب مالک


def detect_fish_type(text):
    normalized = normalize_fa(text)
    for canonical, keywords in FISH_TYPE_KEYWORDS.items():
        for kw in keywords:
            if normalize_fa(kw) in normalized:
                return canonical
    return 'ناشناس'


def extract_buttons_flat(msg):
    flat = []
    if msg and msg.buttons:
        for row in msg.buttons:
            for b in row:
                flat.append(b.text)
    return flat


async def get_fish_rule(fish_type):
    row = await db_execute("SELECT * FROM fish_rules WHERE fish_type=?", (fish_type,), fetch='one')
    return dict(row) if row else None


async def save_fish_rule(fish_type, button_text, always_ask):
    await db_execute(
        "INSERT INTO fish_rules (fish_type, button_text, always_ask, updated_at) VALUES (?,?,?,?) "
        "ON CONFLICT(fish_type) DO UPDATE SET button_text=excluded.button_text, "
        "always_ask=excluded.always_ask, updated_at=excluded.updated_at",
        (fish_type, button_text, 1 if always_ask else 0, time.time())
    )


async def ask_owner_fish_choice(task, fish_type, response_msg, real_buttons):
    if not real_buttons:
        await notify_owner(
            f"⚠️ پیام ماهی نوع «{fish_type}» (تسک {task['id']}) هیچ دکمه‌ای نداشت.", respect_mute=False
        )
        return
    req_id = f"{task['id']}_{int(time.time() * 1000)}"
    pending_fish_choices[req_id] = {
        'task_id': task['id'], 'fish_type': fish_type,
        'chat_id': response_msg.chat_id, 'msg_id': response_msg.id,
        'button_texts': real_buttons
    }
    btns = [[Button.inline(f"🐟 {bt}", f"fishpick_{req_id}_{i}".encode())] for i, bt in enumerate(real_buttons)]
    btns.append([Button.inline("🔁 همیشه ازم بپرس (این نوع)", f"fishalwaysask_{req_id}".encode())])
    text = (
        f"🎣 **ماهی جدید — نوع: {fish_type}**\n"
        f"تسک {task['id']} | هنوز قانونی برای این نوع نداری.\n"
        f"کدوم دکمه زده بشه؟ (انتخابت به‌عنوان قانون دائمی ذخیره می‌شه)"
    )
    for uid in await get_notify_recipients():
        try:
            await bot_client.send_message(uid, text, buttons=btns)
        except Exception:
            pass


async def click_with_retry(response_msg, button_text, attempts=2):
    """کلیک روی دکمه با یه تلاش مجدد در صورت خطای موقتی شبکه (نه در صورت نبودن دکمه)."""
    last_err = None
    for i in range(attempts):
        try:
            await response_msg.click(text=button_text)
            return True, None
        except Exception as e:
            last_err = e
            if i < attempts - 1:
                await asyncio.sleep(random.uniform(1.5, 3))
    return False, last_err


async def handle_fish_response(task, response_msg):
    tid = task['id']
    if not response_msg:
        row = await db_execute("SELECT no_response_count FROM tasks WHERE id=?", (tid,), fetch='one')
        count = (row['no_response_count'] if row else 0) + 1
        await db_execute("UPDATE tasks SET no_response_count=? WHERE id=?", (count, tid))
        if count >= NO_RESPONSE_ALERT_THRESHOLD:
            await notify_owner(
                f"⚠️ تسک ماهی #{tid}: {count} بار پیاپی هیچ پاسخی از ربات دریافت نشد.\n"
                f"شاید فاصله‌ش عوض شده یا مشکلی پیش اومده.",
                respect_mute=False
            )
        return
    await db_execute("UPDATE tasks SET no_response_count=0 WHERE id=?", (tid,))

    text = response_msg.raw_text or ''
    fish_type = detect_fish_type(text)
    real_buttons = extract_buttons_flat(response_msg)
    rule = await get_fish_rule(fish_type)

    if rule and not rule['always_ask'] and rule['button_text'] in real_buttons:
        await asyncio.sleep(random.uniform(1, 3))  # تاخیر طبیعی قبل از کلیک
        ok, err = await click_with_retry(response_msg, rule['button_text'])
        if ok:
            header = f"🐟 <b>ماهی {esc(fish_type)} — تسک {tid}</b>"
            body = wrap_expandable_lines([f"✅ خودکار روی «{rule['button_text']}» زده شد"])
            await notify_owner(header + "\n" + body, parse_mode='html')
        else:
            await notify_owner(f"⚠️ کلیک خودکار روی ماهی {fish_type} (تسک {tid}) شکست خورد: {err}", respect_mute=False)
    else:
        if rule and not rule['always_ask']:
            # دکمه‌ی یادگرفته‌شده دیگه تو پیام فعلی نیست (ساختار عوض شده) -> دوباره بپرس
            await notify_owner(
                f"⚠️ دکمه‌ی قانون «{fish_type}» دیگه پیدا نشد، دوباره ازت می‌پرسم.", respect_mute=False
            )
        await ask_owner_fish_choice(task, fish_type, response_msg, real_buttons)


# ---------------- سیستم پیشی 🐈 ----------------
PISHI_BUTTON_KEYWORDS = ["برداشت", "میوپوینت"]


def find_pishi_button(buttons_flat):
    for bt in buttons_flat:
        normalized = normalize_fa(bt)
        if all(kw in normalized for kw in PISHI_BUTTON_KEYWORDS):
            return bt
    return None


def parse_pishi_stats(text):
    """تلاش برای استخراج عدد تولید و ظرفیت از متن پیام؛ اگه فرمت دقیق نخوند None برمی‌گردونه
    (شکست خوردن پارس نباید جلوی خودِ کلیک رو بگیره)."""
    text = text or ''
    produced = rate = capacity = None
    try:
        m = re.search(r'(?:میو\s*پوینت|میوپوینت).{0,25}?تولید\s*شده\s*[:：]\s*([\d,]+)', text)
        if m:
            produced = m.group(1).replace(',', '')
        m2 = re.search(r'در\s*ثانیه\s*[:：]\s*([\d,.]+)', text)
        if m2:
            rate = m2.group(1).replace(',', '')
        m3 = re.search(r'ظرفیت\s*[:：]\s*([\d,]+)', text)
        if m3:
            capacity = m3.group(1).replace(',', '')
    except Exception:
        pass
    return produced, rate, capacity


async def handle_pishi_response(task, response_msg):
    tid = task['id']
    if not response_msg:
        row = await db_execute("SELECT no_response_count FROM tasks WHERE id=?", (tid,), fetch='one')
        count = (row['no_response_count'] if row else 0) + 1
        await db_execute("UPDATE tasks SET no_response_count=? WHERE id=?", (count, tid))
        if count >= NO_RESPONSE_ALERT_THRESHOLD:
            await notify_owner(
                f"⚠️ تسک پیشی #{tid}: {count} بار پیاپی هیچ پاسخی از ربات دریافت نشد.", respect_mute=False
            )
        return
    await db_execute("UPDATE tasks SET no_response_count=0 WHERE id=?", (tid,))

    text = response_msg.raw_text or ''
    real_buttons = extract_buttons_flat(response_msg)
    target_button = find_pishi_button(real_buttons)
    produced, rate, capacity = parse_pishi_stats(text)

    if not target_button:
        await notify_owner(
            f"⚠️ دکمه‌ی «برداشت میوپوینت» تو پیام پیشی (تسک {tid}) پیدا نشد.\n"
            f"دکمه‌های موجود: {', '.join(real_buttons) if real_buttons else 'هیچی'}",
            respect_mute=False
        )
        return

    await asyncio.sleep(random.uniform(1, 3))
    ok, err = await click_with_retry(response_msg, target_button)
    if not ok:
        await notify_owner(f"❌ کلیک روی دکمه‌ی پیشی (تسک {tid}) شکست خورد: {err}", respect_mute=False)
        return

    suggestion = None
    if rate and capacity:
        try:
            rate_f, cap_f = float(rate), float(capacity)
            if rate_f > 0:
                optimal_seconds = cap_f / rate_f
                suggestion = f"💡 فاصله‌ی پیشنهادی طبق نرخ/ظرفیت فعلی: {format_interval(optimal_seconds)}"
        except Exception:
            pass

    details = [
        f"✅ دکمه «{target_button}» زده شد",
        f"📊 میو پوینت تولیدشده: {produced or 'نامشخص'}",
        f"⚡ نرخ تولید در ثانیه: {rate or 'نامشخص'}",
        f"🗄 ظرفیت مخزن: {capacity or 'نامشخص'}",
    ]
    if suggestion:
        details.append(suggestion)
    header = f"🐈 <b>برداشت پیشی — تسک {tid}</b>"
    await notify_owner(header + "\n" + wrap_expandable_lines(details), parse_mode='html')


async def delete_own_message_only(sent_msg, delete_after):
    jittered = max(1, delete_after + random.uniform(-min(3, delete_after * 0.2), delete_after * 0.25 + 2))
    await asyncio.sleep(jittered)
    try:
        await sent_msg.delete()
    except Exception:
        pass


async def detect_bot_response_with_buttons(entity, after_msg_id, wait_seconds):
    """چندتا پیام اخیر (نه فقط جدیدترین) رو می‌گرده و اولین پیامی که دکمه داره برمی‌گردونه.
    چون فقط پاسخ بات‌ها دکمه دارن نه پیام کاربرای عادی، این روش در گروه‌های شلوغ که ممکنه
    بین پیام ما و پاسخ واقعی، پیام‌های نامرتبط دیگران هم بیاد، خیلی مقاوم‌تر از گرفتن صرفاً
    «جدیدترین پیام» عمل می‌کنه."""
    deadline = time.time() + wait_seconds
    while time.time() < deadline:
        await asyncio.sleep(min(1.0, max(0.2, deadline - time.time())))
        try:
            recent = await user_client.get_messages(entity, min_id=after_msg_id, limit=10)
            for msg in recent:
                if msg.buttons:
                    return msg
        except Exception:
            pass
    return None


async def save_last_response_debug(tid, response_msg):
    """ذخیره‌ی آخرین پاسخ دیده‌شده برای هر تسک ماهی/پیشی، برای دیباگ با .lastresponse"""
    if response_msg is None:
        await db_execute(
            "UPDATE tasks SET last_response_text=?, last_response_buttons=? WHERE id=?",
            ("(پاسخی دریافت نشد)", "", tid)
        )
        return
    text = response_msg.raw_text or '[پیام غیرمتن/رسانه]'
    buttons_flat = extract_buttons_flat(response_msg)
    await db_execute(
        "UPDATE tasks SET last_response_text=?, last_response_buttons=? WHERE id=?",
        (text[:1000], json.dumps(buttons_flat, ensure_ascii=False), tid)
    )


async def process_special_response(task, entity, after_msg_id, task_kind):
    response_msg = await detect_bot_response_with_buttons(entity, after_msg_id, SPECIAL_RESPONSE_WAIT_SECONDS)
    await save_last_response_debug(task['id'], response_msg)
    if task_kind == 'fish':
        await handle_fish_response(task, response_msg)
    else:
        await handle_pishi_response(task, response_msg)


async def send_owner_send_notification(task, entity, deleted, next_run, today_count=None, sent_text=None,
                                        got_response=None, response_preview=None):
    remaining = format_seconds(max(0, next_run - time.time()))
    next_clock = datetime.fromtimestamp(next_run, TEHRAN_TZ).strftime('%H:%M:%S')
    target_name = get_entity_display_name(entity)
    label = task.get('label')
    status_line = "🗑 از گروه حذف شد" if deleted else "📌 در گروه باقی موند (بدون حذف خودکار)"
    body = sent_text if sent_text is not None else task['message']
    preview = body[:60] + ('...' if len(body) > 60 else '')

    if got_response is None:
        response_line = None
    elif got_response:
        response_line = f"💬 پاسخی تو گروه دیده شد: {(response_preview or '')[:60]}"
    else:
        response_line = "⚠️ ظرف این مدت هیچ پاسخی دیده نشد"

    details = [
        f"📍 مقصد: {target_name}",
        f"📝 پیام: {preview}",
        status_line,
    ]
    if response_line:
        details.append(response_line)
    details.extend([
        f"📨 کل ارسال‌ها: {task['total_sent']} | امروز: {today_count if today_count is not None else '-'}",
        f"⏳ تا تسک بعدی: {remaining} (ساعت {next_clock})",
    ])

    header = f"✅ <b>تسک {task['id']}{(' — ' + esc(label)) if label else ''} ارسال شد</b>"
    text = header + "\n" + wrap_expandable_lines(details)
    await notify_owner(text, parse_mode='html')


async def delete_and_notify(task, sent_msg, entity, next_run, today_count, sent_text):
    base_delay = task['delete_after']
    # جیتر روی زمان حذف هم، تا الگوی «همیشه دقیقاً N ثانیه بعد» یکنواخت نباشه
    jittered_delay = max(1, base_delay + random.uniform(-min(3, base_delay * 0.2), base_delay * 0.25 + 2))
    got_response, response_preview = await detect_chat_response(entity, sent_msg.id, jittered_delay)
    deleted_ok = True
    try:
        await sent_msg.delete()
    except Exception as e:
        deleted_ok = False
        logger.warning(f"حذف پیام تسک {task['id']} شکست خورد: {e}")
    if task.get('notify', 1):
        await send_owner_send_notification(
            task, entity, deleted_ok, next_run, today_count, sent_text, got_response, response_preview
        )


async def send_task_message(task):
    tid = task['id']
    now = time.time()

    if not is_within_schedule(task, now):
        await db_execute("UPDATE tasks SET next_run=? WHERE id=?", (now + 300, tid))
        return

    # شبیه‌سازی رفتار انسانی: گاهی دور رو کمی دیر انجام بده (نه همیشه دقیقاً سر ثانیه)
    if humanize_skip_chance > 0 and random.random() < humanize_skip_chance:
        await db_execute("UPDATE tasks SET next_run=? WHERE id=?", (now + random.uniform(20, 90), tid))
        return

    entity = await resolve_entity(task['target'], user_client)
    if not entity:
        fail_count = task['fail_count'] + 1
        if fail_count >= MAX_CONSECUTIVE_FAILURES:
            await db_execute("UPDATE tasks SET enabled=0, fail_count=? WHERE id=?", (fail_count, tid))
            await notify_owner(
                f"⛔ تسک {tid} به دلیل {fail_count} شکست پیاپی در یافتن هدف غیرفعال شد.\n"
                f"🎯 هدف: {task['target']}",
                respect_mute=False
            )
        else:
            await db_execute("UPDATE tasks SET fail_count=?, next_run=? WHERE id=?", (fail_count, now + 30, tid))
        await log_history(tid, now, success=False, error="entity_not_found")
        return

    variant_rows = await db_execute("SELECT text FROM task_variants WHERE task_id=?", (tid,), fetch='all')
    candidates = [task['message']] + [r['text'] for r in variant_rows]
    message_to_send = random.choice(candidates)

    async with send_semaphore:
        try:
            # قبل از ارسال، چت رو خونده‌شده علامت بزن و چند لحظه «در حال تایپ» نشون بده —
            # دقیقاً همون کاری که یه آدم واقعی قبل از فرستادن یه پیام کوتاه انجام می‌ده
            try:
                await user_client.send_read_acknowledge(entity)
            except Exception:
                pass
            typing_delay = min(3.0, max(0.6, len(message_to_send) * random.uniform(0.15, 0.30)))
            try:
                async with user_client.action(entity, 'typing'):
                    await asyncio.sleep(typing_delay)
            except Exception:
                pass

            sent_msg = await user_client.send_message(entity, message_to_send)
        except FloodWaitError as e:
            retry_at = now + e.seconds
            await db_execute("UPDATE tasks SET retry_after=? WHERE id=?", (retry_at, tid))
            await notify_owner(f"⏳ محدودیت فلود روی تسک {tid}! به مدت {e.seconds} ثانیه صبر می‌کنیم.")
            await log_history(tid, now, success=False, error=f"floodwait_{e.seconds}")
            return
        except Exception as e:
            fail_count = task['fail_count'] + 1
            if fail_count >= MAX_CONSECUTIVE_FAILURES:
                await db_execute("UPDATE tasks SET enabled=0, fail_count=? WHERE id=?", (fail_count, tid))
                await notify_owner(f"⛔ تسک {tid} به دلیل خطای مکرر غیرفعال شد.\nخطا: {e}", respect_mute=False)
            else:
                await db_execute("UPDATE tasks SET fail_count=?, next_run=? WHERE id=?", (fail_count, now + 30, tid))
            await log_history(tid, now, success=False, error=str(e))
            return

    jitter = random.uniform(0, JITTER_MAX_SECONDS)
    interval_secs = task.get('interval_seconds') or task['interval_minutes'] * 60
    next_run = now + interval_secs + jitter
    total_sent = task['total_sent'] + 1
    max_sends = task.get('max_sends', 0)
    will_hit_cap = bool(max_sends and total_sent >= max_sends)

    await db_execute(
        "UPDATE tasks SET last_sent=?, next_run=?, total_sent=?, fail_count=0, retry_after=0 WHERE id=?",
        (now, next_run, total_sent, tid)
    )
    if will_hit_cap:
        await db_execute("UPDATE tasks SET enabled=0 WHERE id=?", (tid,))
        await notify_owner(f"🏁 تسک {tid} به سقف {max_sends} ارسال رسید و به‌صورت خودکار غیرفعال شد.", respect_mute=False)

    await log_history(tid, now, success=True)

    updated_task = await get_task(tid)
    today_count = await today_send_count(tid)

    delete_after = task.get('delete_after', 0)
    task_kind = task.get('task_kind', 'normal')

    if task_kind in ('fish', 'pishi'):
        if delete_after and delete_after > 0:
            asyncio.create_task(delete_own_message_only(sent_msg, delete_after))
        asyncio.create_task(process_special_response(updated_task, entity, sent_msg.id, task_kind))
    elif delete_after and delete_after > 0:
        asyncio.create_task(delete_and_notify(updated_task, sent_msg, entity, next_run, today_count, message_to_send))
    elif task.get('notify', 1):
        got_response, response_preview = await detect_chat_response(
            entity, sent_msg.id, RESPONSE_CHECK_WAIT_NO_DELETE
        )
        await send_owner_send_notification(
            updated_task, entity, False, next_run, today_count, message_to_send, got_response, response_preview
        )


async def process_task(task):
    tid = task['id']
    if tid in processing_tasks:
        return
    processing_tasks.add(tid)
    try:
        await send_task_message(task)
    except Exception as e:
        logger.exception(f"خطای غیرمنتظره در پردازش تسک {tid}: {e}")
    finally:
        processing_tasks.discard(tid)


async def auto_sender():
    await asyncio.sleep(3)
    while True:
        await asyncio.sleep(5)
        now = time.time()
        try:
            rows = await db_execute(
                "SELECT * FROM tasks WHERE enabled=1 AND next_run<=? "
                "AND (retry_after=0 OR retry_after<=?) AND (paused_until=0 OR paused_until<=?)",
                (now, now, now), fetch='all'
            )
        except Exception as e:
            logger.exception(f"خطا در خواندن تسک‌های سررسید شده: {e}")
            continue
        for row in rows:
            task = dict(row)
            if task['id'] not in processing_tasks:
                asyncio.create_task(process_task(task))


# ===================== سیستم مخفی‌سازی منشن‌ها =====================
@user_client.on(events.NewMessage(incoming=True))
async def stealth_logger(event):
    if event.is_private:
        return

    me = await get_me_cached()
    is_mention = False

    if event.message.mentioned:
        is_mention = True
    elif event.message.reply_to:
        try:
            replied_msg = await event.get_reply_message()
            if replied_msg and replied_msg.sender_id == OWNER_ID:
                is_mention = True
        except Exception:
            pass

    if not is_mention:
        text_lower = (event.raw_text or '').lower()
        candidates = [n for n in (me.username, me.first_name, me.last_name) if n]
        for name in candidates:
            if name.lower() in text_lower:
                is_mention = True
                break

    if not is_mention:
        return

    try:
        sender = await event.get_sender()
        chat = await event.get_chat()
    except Exception:
        return

    sender_name = sender.first_name or getattr(sender, 'username', None) or str(sender.id)
    chat_title = getattr(chat, 'title', None) or 'گروه ناشناس'
    chat_username = getattr(chat, 'username', None)
    chat_id = event.chat_id

    if chat_username:
        link = f"https://t.me/{chat_username}/{event.id}"
    elif str(chat_id).startswith('-100'):
        link = f"https://t.me/c/{str(chat_id)[4:]}/{event.id}"
    else:
        link = "🔒 لینک مستقیم موجود نیست (گروه خصوصی)"

    await db_execute(
        """INSERT INTO mention_logs
           (time, chat_id, chat_name, chat_username, sender_id, sender_name, message, message_id, link)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        (time.time(), chat_id, chat_title, chat_username, sender.id, sender_name,
         event.raw_text or '[پیام غیرمتن]', event.id, link)
    )
    await db_execute(
        "DELETE FROM mention_logs WHERE id NOT IN (SELECT id FROM mention_logs ORDER BY id DESC LIMIT 300)"
    )

    details = [
        f"👤 از: {sender_name}",
        f"📍 گروه: {chat_title}",
        f"🕐 زمان: {format_nice_datetime()}",
        f"📝 متن: {(event.raw_text or '[پیام غیرمتن]')[:300]}",
        f"🔗 لینک: {link}",
    ]
    header = "🔔 <b>منشن یا ریپلی جدید!</b>"
    text = header + "\n" + wrap_expandable_lines(details)
    for uid in await get_notify_recipients():
        try:
            await user_client.send_message(uid, text, parse_mode='html')
        except Exception:
            pass


# ===================== دستورات یوزربات (فقط پیوی خودتان) =====================
HELP_CATEGORIES = {
    'tasks': ('➕ مدیریت تسک‌ها', [
        (".addtask <هدف> <دقیقه یا mm:ss> [ثانیه‌حذف] | <متن>", "ساخت تسک جدید. مثال: .addtask @group 4:25 30 | سلام"),
        (".edittask <id> interval <دقیقه یا mm:ss>", "تغییر فاصله زمانی؛ حالا فرمت دقیقه:ثانیه هم قبول می‌کنه"),
        (".edittask <id> delete <ثانیه یا mm:ss>", "تغییر زمان حذف خودکار پیام بعد از ارسال"),
        (".edittask <id> notify on/off", "روشن یا خاموش کردن اطلاع‌رسانی همین تسک"),
        (".edittask <id> message | <متن جدید>", "تغییر متن پیام تسک"),
        (".listtasks", "لیست همه تسک‌ها با وضعیت و زمان باقی‌مانده"),
        (".taskstats <id>", "آمار کامل یک تسک همراه با نوار پیشرفت گرافیکی"),
        (".timeline", "زمان‌بندی همه تسک‌ها در یک نگاه"),
        (".stoptask <id> / .starttask <id>", "توقف یا شروع مجدد یک تسک"),
        (".removetask <id>", "حذف کامل تسک و تاریخچه‌اش"),
        (".pausetask <id> <دقیقه>", "توقف موقت با بازگشت خودکار بعد از مدت مشخص"),
        (".clonetask <id>", "کپی کامل یک تسک با همه‌ی تنظیماتش"),
        (".testtask <id>", "ارسال آزمایشی فوری، بدون تغییر زمان‌بندی یا آمار"),
    ]),
    'organize': ('🏷 نام‌گذاری، جستجو و زمان‌بندی پیشرفته', [
        (".setname <id> <نام>", "نام دلخواه برای تسک تا راحت‌تر بشناسیش"),
        (".tag <id> <برچسب>", "برچسب‌گذاری برای دسته‌بندی"),
        (".listtag <برچسب>", "فیلتر تسک‌ها بر اساس یک برچسب"),
        (".searchtasks <کلمه>", "جستجو در متن پیام، مقصد، نام و برچسب همه‌ی تسک‌ها"),
        (".window <id> <HH:MM-HH:MM>", "فقط داخل این بازه ساعتی ارسال کنه (وقت تهران)"),
        (".window <id> off", "حذف محدودیت بازه ساعتی"),
        (".days <id> <mon,tue,...>", "فقط این روزهای هفته فعال باشه (یا all برای همه روزها)"),
        (".maxsends <id> <n>", "بعد از n بار ارسال خودکار غیرفعال بشه (۰ یعنی نامحدود)"),
        (".addvariant <id> | <متن>", "افزودن نسخه‌ی جایگزین پیام (ارسال تصادفی بین نسخه‌ها)"),
        (".listvariants <id>", "دیدن همه‌ی نسخه‌های پیام یک تسک"),
        (".removevariant <id> <شماره>", "حذف یک نسخه‌ی مشخص"),
    ]),
    'live': ('📡 مانیتورینگ زنده', [
        (".live <id>", "داشبورد زنده‌ی یک تسک؛ خودش هر ۵ ثانیه آپدیت می‌شه (حداکثر ۱ ساعت)"),
        (".liveall", "داشبورد زنده‌ی همه‌ی تسک‌های فعال با هم"),
        (".livestop [id|all]", "توقف مانیتورینگ زنده"),
    ]),
    'special': ('🎮 تسک‌های ویژه — ماهی و پیشی', [
        ("🐟 ماهی (فقط از پنل ربات معمولی)", "هر چند وقت «ماهی» می‌فرسته، نوعش رو تشخیص می‌ده و دکمه‌ی درست رو می‌زنه. دفعه‌ی اول هر نوع ازت می‌پرسه؛ بعدش خودکاره"),
        ("🐈 پیشی (فقط از پنل ربات معمولی)", "هر چند وقت «پیشی» می‌فرسته و دکمه‌ی برداشت میو‌پوینت رو خودش پیدا و کلیک می‌کنه"),
        (".lastresponse <id>", "دیدن دقیق آخرین متن و دکمه‌هایی که برای این تسک دیده شده — برای دیباگ"),
    ]),
    'admin': ('👥 چندادمینی', [
        ("پنل → «👥 مدیریت ادمین‌ها»", "فقط مالک اصلی می‌بینه؛ آیدی عددی اکانت دیگه‌ی خودتو اضافه کن (باید قبلش /start زده باشه)"),
        (".mynotify on/off", "هر ادمین غیر از مالک اصلی، با این دستور تو پیوی بات، اعلان شخصی خودشو کنترل می‌کنه"),
    ]),
    'reports': ('📊 گزارش و ابزار', [
        (".report", "گزارش کلی: کل تسک‌ها، فعال، ارسال موفق، منشن‌ها"),
        (".status", "وضعیت خلاصه"),
        (".history [تعداد]", "تاریخچه‌ی ارسال‌های اخیر"),
        (".top", "پرارسال‌ترین تسک‌ها"),
        (".grouplist", "مقصدها با تعداد تسک و ارسال هرکدوم"),
        (".taskhealth", "تسک‌های دارای خطای پیاپی یا محدودیت فلود"),
        (".retryfailed", "تلاش مجدد همه‌ی تسک‌های غیرفعال‌شده به‌خاطر خطا"),
        (".enableall / .disableall", "فعال یا غیرفعال کردن همه‌ی تسک‌ها یکجا"),
        (".removeall confirm", "حذف کامل همه‌ی تسک‌ها (نیاز به تایید صریح)"),
        (".exporttasks", "خروجی JSON از همه‌ی تسک‌ها"),
        (".exporthistory <id>", "خروجی تاریخچه‌ی یک تسک به‌صورت فایل متنی"),
        (".backup", "بکاپ کامل فایل دیتابیس"),
        (".diag", "وضعیت فنی ربات: آپتایم، حجم دیتابیس، کش، تسک در حال پردازش"),
        (".now", "ساعت تهران + تاریخ شمسی"),
        (".uptime", "مدت زمانی که ربات روشن بوده"),
        (".dailyreport", "دیدن گزارش روزانه همین الان (خودکار هم هر شب می‌فرسته)"),
        (".reporttime <HH:MM>", "تغییر ساعت ارسال خودکار گزارش روزانه"),
        (".spamcheck", "بررسی فوری وضعیت اکانت با اسپم‌بات (خودکار هم هر ۱۲ ساعت)"),
    ]),
    'risk': ('🛡 کاهش ریسک بن', [
        (".skipchance <۰ تا ۵۰>", "درصد احتمال تاخیر تصادفی یه دور، برای شبیه‌سازی رفتار انسانی (پیش‌فرض ۳٪)"),
        ("محافظت‌های همیشه‌فعال", "جیتر روی فاصله و حذف، شبیه‌سازی تایپ، علامت‌زدن چت به‌عنوان خوانده‌شده قبل از ارسال"),
    ]),
    'notify': ('🔔 کنترل اعلان‌ها و منشن‌ها', [
        (".quiet <دقیقه>", "بی‌صدا کردن موقت اعلان‌های روتین (هشدارهای مهم بازم می‌رسن)"),
        (".unquiet", "لغو بی‌صدایی"),
        (".notifyall on/off", "کلید سراسری همه‌ی اعلان‌ها"),
        (".logs [تعداد] / .clearlogs / .logcount", "مدیریت لاگ منشن‌های مخفی"),
    ]),
    'misc': ('🛠 متفرقه', [
        (".broadcast target1,target2 | <متن>", "ارسال فوری یک‌باره به چند مقصد، بدون ساخت تسک"),
        (".panel", "باز کردن پنل شیشه‌ای دکمه‌دار"),
        (".ping", "تست پینگ"),
        (".dialogs", "لیست ۲۰ گفتگوی اخیر"),
        (".id", "آیدی چت فعلی"),
        (".react <ایموجی> / .unreact", "ری‌اکشن گذاشتن یا برداشتن، با ریپلای روی هر پیامی"),
    ]),
}


def build_help_index():
    lines = ["📚 <b>راهنمای کامل ربات</b>", ""]
    lines.append(f"برای دیدن جزئیات هر بخش بنویس: <code>.help کلید</code>")
    lines.append("")
    for key, (title, items) in HELP_CATEGORIES.items():
        lines.append(f"<b>{esc(title)}</b>")
        lines.append(f"<blockquote>کلید: <code>{esc(key)}</code> — {len(items)} مورد</blockquote>")
    lines.append("")
    lines.append(
        "ℹ️ هر تسکی که «ثانیه‌حذف» داشته باشه، بعد از ارسال و حذف پیام، بلافاصله بهت می‌گه "
        "پیام فرستاده و حذف شد و دقیقاً چقدر تا تسک بعدی مونده. همه‌ی دستورات فقط داخل پیوی خودتان کار می‌کنند."
    )
    return '\n'.join(lines)


def build_help_category(key):
    if key not in HELP_CATEGORIES:
        return None
    title, items = HELP_CATEGORIES[key]
    lines = [f"📚 <b>{esc(title)}</b>", ""]
    for cmd, desc in items:
        lines.append(f"<b>{esc(cmd)}</b>")
        lines.append(f"<blockquote>{esc(desc)}</blockquote>")
    lines.append("")
    lines.append("🔙 برای فهرست کامل بخش‌ها: <code>.help</code>")
    return '\n'.join(lines)


HELP_MAIN_ITEMS = [
    (".addtask &lt;هدف&gt; &lt;دقیقه یا mm:ss&gt; [ثانیه‌حذف] | &lt;متن&gt;", "ساخت تسک جدید"),
    (".edittask &lt;id&gt; interval/delete/notify/message", "ویرایش فاصله، حذف، اطلاع‌رسانی یا متن تسک"),
    (".listtasks / .taskstats &lt;id&gt; / .timeline", "لیست، آمار کامل، یا زمان‌بندی تسک‌ها"),
    (".stoptask / .starttask / .removetask &lt;id&gt;", "توقف، شروع مجدد یا حذف تسک"),
    (".pausetask &lt;id&gt; &lt;دقیقه&gt; / .clonetask / .testtask", "توقف موقت، کپی یا ارسال آزمایشی"),
    (".setname / .tag / .listtag / .searchtasks", "نام‌گذاری، برچسب و جستجوی تسک‌ها"),
    (".window &lt;id&gt; HH:MM-HH:MM / .days / .maxsends", "بازه ساعتی، روزهای مجاز، سقف ارسال"),
    (".addvariant / .listvariants / .removevariant", "نسخه‌های چندگانه‌ی پیام تسک"),
    (".live &lt;id&gt; / .liveall / .livestop", "مانیتورینگ زنده‌ی تسک‌ها"),
    (".broadcast t1,t2 | &lt;متن&gt;", "پخش فوری یک‌باره به چند مقصد"),
    ("🐟 ماهی / 🐈 پیشی (از پنل بات)", "تسک‌های ویژه با تشخیص و کلیک خودکار"),
    (".lastresponse &lt;id&gt;", "دیباگ آخرین پاسخ دیده‌شده برای ماهی/پیشی"),
    ("پنل → مدیریت ادمین‌ها / .mynotify on/off", "چندادمینی و کنترل اعلان شخصی"),
    (".report / .status / .history / .top / .grouplist", "گزارش‌های کلی و آماری"),
    (".taskhealth / .retryfailed", "بررسی و تلاش مجدد خودکار تسک‌های خراب"),
    (".enableall / .disableall / .removeall confirm", "عملیات دسته‌جمعی روی همه‌ی تسک‌ها"),
    (".exporttasks / .exporthistory / .backup", "خروجی گرفتن و پشتیبان‌گیری"),
    (".diag / .now / .uptime", "وضعیت فنی، ساعت تهران، آپتایم"),
    (".dailyreport / .reporttime / .spamcheck", "گزارش روزانه و چک وضعیت اسپم"),
    (".skipchance &lt;٪&gt;", "تصادفی‌سازی زمان برای کاهش ریسک بن"),
    (".quiet / .unquiet / .notifyall on/off", "کنترل بی‌صدایی و اعلان‌های سراسری"),
    (".logs / .clearlogs / .logcount", "مدیریت لاگ منشن‌های مخفی"),
    (".panel / .ping / .dialogs / .id", "پنل شیشه‌ای، تست، لیست چت‌ها، آیدی"),
    (".react &lt;ایموجی&gt; / .unreact", "ری‌اکشن گذاشتن یا برداشتن با ریپلای"),
]


def build_help_main():
    lines = ["📚 <b>راهنمای کامل ربات</b>", ""]
    for cmd, desc in HELP_MAIN_ITEMS:
        lines.append(f"<b>{cmd}</b>")
        lines.append(f"<blockquote>{esc(desc)}</blockquote>")
    lines.append("")
    lines.append(f"🕐 {esc(format_nice_datetime())}")
    lines.append("ℹ️ برای توضیح مفصل‌تر هر بخش: <code>.help کلید</code> (مثلاً .help fish). همه‌ی دستورات فقط داخل پیوی خودتان کار می‌کنند.")
    lines.append("")
    lines.append(build_signature_html())
    return '\n'.join(lines)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.help(?: (\S+))?$'))
async def help_user(event):
    if not event.is_private:
        return
    key = event.pattern_match.group(1)
    if key:
        text = build_help_category(key)
        if not text:
            valid_keys = ', '.join(HELP_CATEGORIES.keys())
            await event.edit(f"❌ بخشی به اسم «{key}» نیست.\nبخش‌های معتبر: {valid_keys}")
            return
        await event.edit(text, parse_mode='html')
        return
    await event.edit(build_help_main(), parse_mode='html')


ADDTASK_PATTERN = re.compile(r'^\.addtask (\S+) (\d+)(?:\s+(\d+))?\s*\|\s*(.+)$', re.DOTALL)


@user_client.on(events.NewMessage(outgoing=True, pattern=ADDTASK_PATTERN))
async def add_task(event):
    if not event.is_private:
        return
    target, interval_str, delete_after_str, message = event.pattern_match.groups()
    interval_secs = parse_interval_input(interval_str)
    delete_after = int(delete_after_str) if delete_after_str else 0
    message = message.strip()

    if interval_secs is None or interval_secs < MIN_INTERVAL_SECONDS:
        await event.edit(f"❌ فاصله زمانی نامعتبر (حداقل {MIN_INTERVAL_SECONDS} ثانیه؛ فرمت: عدد=دقیقه یا mm:ss)")
        return
    if not message:
        await event.edit("❌ متن پیام نمی‌تواند خالی باشد")
        return
    if len(message) > MAX_MESSAGE_LENGTH:
        await event.edit(f"❌ متن پیام بیش از حد مجاز است (حداکثر {MAX_MESSAGE_LENGTH} کاراکتر)")
        return

    await event.edit("🔄 در حال بررسی هدف...")
    entity = await resolve_entity(target, user_client)
    if not entity:
        await event.edit(f"❌ هدف نامعتبر یا غیرقابل دسترسی: {target}")
        return

    now = time.time()
    first_run = now + random.uniform(5, 15)
    target_display = get_entity_display_name(entity)
    target_type = 'id' if str(target).lstrip('-').isdigit() else 'link'

    task_id = await generate_unique_task_id()
    await db_execute(
        """INSERT INTO tasks
           (id, message, interval_minutes, interval_seconds, target, target_type, target_display,
            enabled, last_sent, next_run, delete_after, total_sent, fail_count, notify, created_at, retry_after)
           VALUES (?,?,?,?,?,?,1,0,?,?,0,0,1,?,0)""",
        (task_id, message, max(1, interval_secs // 60), interval_secs, target, target_type,
         target_display, first_run, delete_after, now)
    )
    await event.edit(
        f"✅ **تسک ساخته شد**\n"
        f"🆔 شناسه: {task_id}\n"
        f"📍 مقصد: {target_display}\n"
        f"⏱ فاصله: هر {format_interval(interval_secs)}\n"
        f"🗑 حذف خودکار: {f'{delete_after} ثانیه بعد' if delete_after else 'غیرفعال'}\n"
        f"🔔 اطلاع‌رسانی پیوی: فعال\n"
        f"⏳ اولین ارسال طی چند ثانیه آینده انجام می‌شود"
    )


EDITTASK_FIELD_PATTERN = re.compile(r'^\.edittask (\d+) (interval|delete|notify) (\S+)$')
EDITTASK_MSG_PATTERN = re.compile(r'^\.edittask (\d+) message\s*\|\s*(.+)$', re.DOTALL)


@user_client.on(events.NewMessage(outgoing=True, pattern=EDITTASK_FIELD_PATTERN))
async def edit_task_field(event):
    if not event.is_private:
        return
    tid, field, value = event.pattern_match.groups()
    tid = int(tid)
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return

    if field == 'interval':
        interval_secs = parse_interval_input(value)
        if interval_secs is None or interval_secs < MIN_INTERVAL_SECONDS:
            await event.edit(f"❌ فاصله زمانی نامعتبر (حداقل {MIN_INTERVAL_SECONDS} ثانیه؛ فرمت: عدد=دقیقه یا mm:ss)")
            return
        await db_execute(
            "UPDATE tasks SET interval_minutes=?, interval_seconds=? WHERE id=?",
            (max(1, interval_secs // 60), interval_secs, tid)
        )
        await event.edit(f"✅ فاصله تسک {tid} به {format_interval(interval_secs)} تغییر کرد")

    elif field == 'delete':
        if not value.isdigit():
            await event.edit("❌ مقدار نامعتبر (باید عدد صحیح باشد)")
            return
        await db_execute("UPDATE tasks SET delete_after=? WHERE id=?", (int(value), tid))
        label = f"{value} ثانیه" if int(value) > 0 else "غیرفعال"
        await event.edit(f"✅ حذف خودکار تسک {tid}: {label}")

    elif field == 'notify':
        if value not in ('on', 'off'):
            await event.edit("❌ مقدار باید on یا off باشد")
            return
        await db_execute("UPDATE tasks SET notify=? WHERE id=?", (1 if value == 'on' else 0, tid))
        await event.edit(f"✅ اطلاع‌رسانی تسک {tid}: {'فعال' if value == 'on' else 'غیرفعال'}")


@user_client.on(events.NewMessage(outgoing=True, pattern=EDITTASK_MSG_PATTERN))
async def edit_task_message(event):
    if not event.is_private:
        return
    tid, new_msg = event.pattern_match.groups()
    tid = int(tid)
    new_msg = new_msg.strip()
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return
    if not new_msg:
        await event.edit("❌ متن پیام نمی‌تواند خالی باشد")
        return
    if len(new_msg) > MAX_MESSAGE_LENGTH:
        await event.edit(f"❌ متن پیام بیش از حد مجاز است (حداکثر {MAX_MESSAGE_LENGTH} کاراکتر)")
        return
    await db_execute("UPDATE tasks SET message=? WHERE id=?", (new_msg, tid))
    await event.edit(f"✅ متن تسک {tid} بروزرسانی شد")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.listtasks$'))
async def list_tasks(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    if not rows:
        await event.edit('❌ هیچ تسکی نیست')
        return
    lines = []
    for t in rows:
        status = '✅' if t['enabled'] else '⏸'
        label = f" [{t['label']}]" if t.get('label') else ''
        lines.append(
            f"{status} #{t['id']}{label} | {t['target_display'][:18]} | هر {format_interval(t.get('interval_seconds') or t['interval_minutes']*60)} | "
            f"ارسال:{t['total_sent']} | {get_time_remaining(t)}"
        )
    await event.edit("📋 **لیست تسک‌ها:**\n\n" + '\n'.join(lines))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.taskstats (\d+)$'))
async def task_stats(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    task = await get_task(tid)
    if not task:
        await event.edit('❌ تسک پیدا نشد')
        return

    last = (
        datetime.fromtimestamp(task['last_sent'], TEHRAN_TZ).strftime('%Y-%m-%d %H:%M:%S')
        if task['last_sent'] else 'هرگز'
    )
    history_rows = await db_execute(
        "SELECT * FROM history WHERE task_id=? ORDER BY id DESC LIMIT 10", (tid,), fetch='all'
    )
    today_count = await today_send_count(tid)
    target_type_label = 'آیدی عددی' if task['target_type'] == 'id' else 'یوزرنیم/لینک'
    label_line = f"🏷 نام: {task['label']}\n" if task.get('label') else ''
    tag_line = f"🔖 برچسب: {task['tag']}\n" if task.get('tag') else ''
    progress_bar, progress_percent = get_progress_info(task, length=20)

    text = (
        f"📊 **آمار تسک {tid}**\n"
        f"━━━━━━━━━━━\n"
        f"{label_line}{tag_line}"
        f"📝 پیام: {task['message'][:40]}{'...' if len(task['message']) > 40 else ''}\n"
        f"📍 مقصد: {task['target_display']} ({target_type_label})\n"
        f"⏱ فاصله: هر {format_interval(task.get('interval_seconds') or task['interval_minutes']*60)}\n"
        f"⏳ تا ارسال بعدی: {get_time_remaining(task)}\n"
        f"📈 پیشرفت: [{progress_bar}] {progress_percent:.1f}%\n"
        f"🔄 وضعیت: {'فعال ✅' if task['enabled'] else 'غیرفعال ⏸'}\n"
        f"📨 کل ارسال‌ها: {task['total_sent']} (سقف: {task.get('max_sends') or 'نامحدود'})\n"
        f"📅 ارسال امروز: {today_count}\n"
        f"🕐 آخرین ارسال: {last}\n"
        f"🗑 حذف بعد از: {task['delete_after']} ثانیه\n"
        f"🔔 اطلاع‌رسانی: {'فعال' if task['notify'] else 'غیرفعال'}\n"
        f"⚠️ خطاهای پیاپی: {task['fail_count']}\n"
        f"━━━━━━━━━━━\n"
        f"📜 تاریخچه (۱۰ تای آخر):"
    )
    if history_rows:
        for h in reversed(history_rows):
            time_str = datetime.fromtimestamp(h['time'], TEHRAN_TZ).strftime('%Y-%m-%d %H:%M:%S')
            mark = '✅' if h['success'] else f"❌{(' ' + h['error']) if h['error'] else ''}"
            text += f"\n• {time_str} - {mark}"
    else:
        text += "\n• هنوز ارسالی نداشته"
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.timeline$'))
async def timeline_cmd(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    if not rows:
        await event.edit('❌ هیچ تسکی نیست')
        return
    text = "⏰ **زمان‌بندی:**\n\n"
    for t in rows:
        status = '✅' if t['enabled'] else '⏸'
        text += f"{status} #{t['id']} | {get_time_remaining(t)}\n"
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.stoptask (\d+)$'))
async def stop_task(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    if not await get_task(tid):
        await event.edit('❌ پیدا نشد')
        return
    await db_execute("UPDATE tasks SET enabled=0 WHERE id=?", (tid,))
    await event.edit(f'⏸ تسک {tid} متوقف شد')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.starttask (\d+)$'))
async def start_task(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    if not await get_task(tid):
        await event.edit('❌ پیدا نشد')
        return
    next_run = time.time() + random.uniform(5, 15)
    await db_execute(
        "UPDATE tasks SET enabled=1, next_run=?, fail_count=0, retry_after=0, paused_until=0 WHERE id=?",
        (next_run, tid)
    )
    await event.edit(f'▶️ تسک {tid} فعال شد (ارسال طی چند ثانیه آینده)')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.removetask (\d+)$'))
async def remove_task(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    if not await get_task(tid):
        await event.edit('❌ پیدا نشد')
        return
    await db_execute("DELETE FROM tasks WHERE id=?", (tid,))
    await db_execute("DELETE FROM history WHERE task_id=?", (tid,))
    await db_execute("DELETE FROM task_variants WHERE task_id=?", (tid,))
    await event.edit(f'🗑 تسک {tid} و تاریخچه‌اش حذف شد')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.pausetask (\d+) (\d+)$'))
async def pausetask_cmd(event):
    if not event.is_private:
        return
    tid, minutes = event.pattern_match.groups()
    tid, minutes = int(tid), int(minutes)
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    paused_until = time.time() + minutes * 60
    await db_execute("UPDATE tasks SET paused_until=? WHERE id=?", (paused_until, tid))
    await event.edit(f"⏸ تسک {tid} به مدت {minutes} دقیقه موقتاً متوقف شد (خودکار برمی‌گرده)")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.clonetask (\d+)$'))
async def clone_task_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return
    new_id = await generate_unique_task_id()
    now = time.time()
    first_run = now + random.uniform(5, 15)
    new_label = (task.get('label') + ' (کپی)') if task.get('label') else ''
    interval_secs = task.get('interval_seconds') or task['interval_minutes'] * 60
    await db_execute(
        """INSERT INTO tasks
           (id, message, interval_minutes, interval_seconds, target, target_type, target_display,
            enabled, last_sent, next_run, delete_after, total_sent, fail_count, notify,
            created_at, retry_after, label, tag, max_sends, window_start, window_end, days_mask, paused_until)
           VALUES (?,?,?,?,?,?,?,1,0,?,?,0,0,?,?,0,?,?,?,?,?,?,0)""",
        (new_id, task['message'], max(1, interval_secs // 60), interval_secs, task['target'], task['target_type'],
         task['target_display'], first_run, task['delete_after'], task['notify'], now,
         new_label, task.get('tag', ''), task.get('max_sends', 0),
         task.get('window_start'), task.get('window_end'), task.get('days_mask', ''))
    )
    await event.edit(f"✅ تسک {tid} در قالب تسک جدید {new_id} کپی شد")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.testtask (\d+)$'))
async def test_task_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return
    await event.edit(f"🧪 در حال ارسال آزمایشی تسک {tid}...")
    entity = await resolve_entity(task['target'], user_client)
    if not entity:
        await event.edit(f"❌ هدف در دسترس نیست: {task['target']}")
        return
    try:
        await user_client.send_message(entity, task['message'])
        await event.edit(f"✅ پیام آزمایشی تسک {tid} ارسال شد (زمان‌بندی و آمار تغییر نکرد)")
    except Exception as e:
        await event.edit(f"❌ ارسال آزمایشی شکست خورد: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=re.compile(r'^\.setname (\d+) (.+)$')))
async def setname_cmd(event):
    if not event.is_private:
        return
    tid, label = event.pattern_match.groups()
    tid = int(tid)
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    label = label.strip()[:40]
    await db_execute("UPDATE tasks SET label=? WHERE id=?", (label, tid))
    await event.edit(f"✅ نام تسک {tid} تنظیم شد: {label}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.tag (\d+) (\S+)$'))
async def tag_cmd(event):
    if not event.is_private:
        return
    tid, tag = event.pattern_match.groups()
    tid = int(tid)
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    await db_execute("UPDATE tasks SET tag=? WHERE id=?", (tag.strip(), tid))
    await event.edit(f"🏷 برچسب تسک {tid}: {tag.strip()}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.listtag (\S+)$'))
async def listtag_cmd(event):
    if not event.is_private:
        return
    tag = event.pattern_match.group(1)
    rows = await db_execute("SELECT * FROM tasks WHERE tag=? ORDER BY id", (tag,), fetch='all')
    if not rows:
        await event.edit(f"❌ تسکی با برچسب «{tag}» نیست")
        return
    lines = [f"{'✅' if r['enabled'] else '⏸'} #{r['id']} {r['target_display'][:20]}" for r in rows]
    await event.edit(f"🏷 تسک‌های برچسب «{tag}»:\n\n" + '\n'.join(lines))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.searchtasks (.+)$'))
async def searchtasks_cmd(event):
    if not event.is_private:
        return
    keyword = event.pattern_match.group(1).strip().lower()
    rows = await get_all_tasks()
    matched = [
        t for t in rows
        if keyword in (t['message'] or '').lower()
        or keyword in (t['target_display'] or '').lower()
        or keyword in (t.get('label') or '').lower()
        or keyword in (t.get('tag') or '').lower()
    ]
    if not matched:
        await event.edit(f"❌ چیزی برای «{keyword}» پیدا نشد")
        return
    lines = [f"{'✅' if t['enabled'] else '⏸'} #{t['id']} {t['target_display'][:20]}" for t in matched]
    await event.edit(f"🔍 نتایج جستجو ({len(matched)}):\n\n" + '\n'.join(lines))


WINDOW_PATTERN = re.compile(r'^\.window (\d+) (\d{2}:\d{2})-(\d{2}:\d{2})$')


@user_client.on(events.NewMessage(outgoing=True, pattern=WINDOW_PATTERN))
async def window_cmd(event):
    if not event.is_private:
        return
    tid, start, end = event.pattern_match.groups()
    tid = int(tid)
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    if not (valid_time_str(start) and valid_time_str(end)):
        await event.edit("❌ فرمت ساعت نامعتبره (باید HH:MM باشه)")
        return
    await db_execute("UPDATE tasks SET window_start=?, window_end=? WHERE id=?", (start, end, tid))
    await event.edit(f"✅ بازه ارسال تسک {tid}: {start} تا {end} (به وقت تهران)")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.window (\d+) off$'))
async def window_off_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    await db_execute("UPDATE tasks SET window_start=NULL, window_end=NULL WHERE id=?", (tid,))
    await event.edit(f"✅ محدودیت بازه زمانی تسک {tid} حذف شد")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.days (\d+) (\S+)$'))
async def days_cmd(event):
    if not event.is_private:
        return
    tid, days_str = event.pattern_match.groups()
    tid = int(tid)
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    if days_str.lower() == 'all':
        await db_execute("UPDATE tasks SET days_mask='' WHERE id=?", (tid,))
        await event.edit(f"✅ تسک {tid} حالا همه روزهای هفته فعاله")
        return
    days = [d.strip().lower() for d in days_str.split(',') if d.strip()]
    invalid = [d for d in days if d not in VALID_DAYS]
    if invalid:
        await event.edit(f"❌ روزهای نامعتبر: {', '.join(invalid)}\nمقادیر مجاز: mon,tue,wed,thu,fri,sat,sun")
        return
    await db_execute("UPDATE tasks SET days_mask=? WHERE id=?", (','.join(days), tid))
    await event.edit(f"✅ روزهای مجاز ارسال تسک {tid}: {', '.join(days)}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.maxsends (\d+) (\d+)$'))
async def maxsends_cmd(event):
    if not event.is_private:
        return
    tid, n = event.pattern_match.groups()
    tid, n = int(tid), int(n)
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    await db_execute("UPDATE tasks SET max_sends=? WHERE id=?", (n, tid))
    label = f"{n} ارسال" if n > 0 else "نامحدود"
    await event.edit(f"✅ سقف ارسال تسک {tid}: {label}")


ADDVARIANT_PATTERN = re.compile(r'^\.addvariant (\d+)\s*\|\s*(.+)$', re.DOTALL)


@user_client.on(events.NewMessage(outgoing=True, pattern=ADDVARIANT_PATTERN))
async def addvariant_cmd(event):
    if not event.is_private:
        return
    tid, text = event.pattern_match.groups()
    tid = int(tid)
    text = text.strip()
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    if not text:
        await event.edit("❌ متن نمی‌تواند خالی باشد")
        return
    await db_execute("INSERT INTO task_variants (task_id, text) VALUES (?,?)", (tid, text))
    await event.edit(f"✅ نسخه جدید برای تسک {tid} اضافه شد (ارسال‌ها تصادفی بین نسخه‌ها انتخاب می‌شن)")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.listvariants (\d+)$'))
async def listvariants_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return
    rows = await db_execute("SELECT * FROM task_variants WHERE task_id=? ORDER BY id", (tid,), fetch='all')
    text = f"📝 نسخه پایه:\n{task['message'][:60]}\n\n"
    if rows:
        text += "🔀 نسخه‌های اضافه:\n"
        for i, r in enumerate(rows, 1):
            text += f"{i}. {r['text'][:60]}\n"
    else:
        text += "🔀 نسخه اضافه‌ای ثبت نشده"
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.removevariant (\d+) (\d+)$'))
async def removevariant_cmd(event):
    if not event.is_private:
        return
    tid, n = event.pattern_match.groups()
    tid, n = int(tid), int(n)
    rows = await db_execute("SELECT * FROM task_variants WHERE task_id=? ORDER BY id", (tid,), fetch='all')
    if not rows or n < 1 or n > len(rows):
        await event.edit("❌ شماره نسخه نامعتبر")
        return
    await db_execute("DELETE FROM task_variants WHERE id=?", (rows[n - 1]['id'],))
    await event.edit(f"🗑 نسخه {n} از تسک {tid} حذف شد")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.live (\d+)$'))
async def live_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return
    if tid in live_monitors:
        await event.edit(f"ℹ️ مانیتورینگ زنده تسک {tid} از قبل فعاله. برای توقف: .livestop {tid}")
        return
    msg = await event.edit(f"📡 راه‌اندازی مانیتورینگ زنده تسک {tid}...")
    live_monitors[tid] = asyncio.create_task(run_live_monitor_single(tid, msg))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.liveall$'))
async def liveall_cmd(event):
    if not event.is_private:
        return
    if 'all' in live_monitors:
        await event.edit("ℹ️ داشبورد زنده همه‌ی تسک‌ها از قبل فعاله. برای توقف: .livestop all")
        return
    msg = await event.edit("📡 راه‌اندازی داشبورد زنده همه‌ی تسک‌ها...")
    live_monitors['all'] = asyncio.create_task(run_live_monitor_all(msg))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.livestop(?: (\d+|all))?$'))
async def livestop_cmd(event):
    if not event.is_private:
        return
    target = event.pattern_match.group(1)
    if not live_monitors:
        await event.edit("ℹ️ هیچ مانیتورینگ زنده‌ای فعال نیست")
        return
    if target in (None, 'all'):
        for key, t in list(live_monitors.items()):
            t.cancel()
        await event.edit("⏹ همه مانیتورینگ‌های زنده متوقف شدند")
    else:
        tid = int(target)
        if tid in live_monitors:
            live_monitors[tid].cancel()
            await event.edit(f"⏹ مانیتورینگ زنده تسک {tid} متوقف شد")
        else:
            await event.edit(f"ℹ️ مانیتورینگ زنده‌ای برای تسک {tid} فعال نیست")


BROADCAST_PATTERN = re.compile(r'^\.broadcast (\S+)\s*\|\s*(.+)$', re.DOTALL)


@user_client.on(events.NewMessage(outgoing=True, pattern=BROADCAST_PATTERN))
async def broadcast_cmd(event):
    if not event.is_private:
        return
    targets_str, message = event.pattern_match.groups()
    targets = [t.strip() for t in targets_str.split(',') if t.strip()]
    message = message.strip()
    if not targets:
        await event.edit("❌ حداقل یک هدف لازم است")
        return
    if not message:
        await event.edit("❌ متن پیام خالی است")
        return
    await event.edit(f"📤 در حال ارسال به {len(targets)} مقصد...")
    success, failed = [], []
    for t in targets:
        entity = await resolve_entity(t, user_client)
        if not entity:
            failed.append(t)
            continue
        try:
            async with send_semaphore:
                await user_client.send_message(entity, message)
            success.append(get_entity_display_name(entity))
        except Exception:
            failed.append(t)
        await asyncio.sleep(random.uniform(1, 3))
    text = f"📊 **نتیجه پخش:**\n✅ موفق ({len(success)}): {', '.join(success) if success else '-'}\n"
    if failed:
        text += f"❌ ناموفق ({len(failed)}): {', '.join(failed)}"
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.report$'))
async def report_cmd(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    total = len(rows)
    active = sum(1 for t in rows if t['enabled'])
    sent_row = await db_execute("SELECT COUNT(*) as c FROM history WHERE success=1", fetch='one')
    log_row = await db_execute("SELECT COUNT(*) as c FROM mention_logs", fetch='one')
    await event.edit(
        f"📊 **گزارش کلی**\n"
        f"کل تسک‌ها: {total}\n"
        f"فعال: {active}\n"
        f"کل ارسال موفق: {sent_row['c'] if sent_row else 0}\n"
        f"منشن‌های ثبت‌شده: {log_row['c'] if log_row else 0}"
    )


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.history(?: (\d+))?$'))
async def history_cmd(event):
    if not event.is_private:
        return
    limit = int(event.pattern_match.group(1)) if event.pattern_match.group(1) else 20
    rows = await db_execute("SELECT * FROM history ORDER BY id DESC LIMIT ?", (limit,), fetch='all')
    if not rows:
        await event.edit('📜 تاریخچه خالی')
        return
    text = "📜 **تاریخچه:**\n\n"
    for h in rows:
        time_str = datetime.fromtimestamp(h['time'], TEHRAN_TZ).strftime('%Y-%m-%d %H:%M:%S')
        mark = '✅' if h['success'] else '❌'
        text += f"{mark} {time_str} | تسک {h['task_id']}\n"
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.top$'))
async def top_cmd(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    if not rows:
        await event.edit("❌ تسکی نیست")
        return
    top_rows = sorted(rows, key=lambda t: t['total_sent'], reverse=True)[:10]
    lines = [f"{i}. #{t['id']} {t['target_display'][:20]} — {t['total_sent']} ارسال"
             for i, t in enumerate(top_rows, 1)]
    await event.edit("🏆 **پرارسال‌ترین تسک‌ها:**\n\n" + '\n'.join(lines))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.grouplist$'))
async def grouplist_cmd(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    if not rows:
        await event.edit("❌ تسکی نیست")
        return
    agg = {}
    for t in rows:
        key = t['target_display']
        agg.setdefault(key, {'count': 0, 'sent': 0})
        agg[key]['count'] += 1
        agg[key]['sent'] += t['total_sent']
    lines = [f"📍 {name} — {v['count']} تسک | {v['sent']} ارسال" for name, v in agg.items()]
    await event.edit("📋 **مقصدها:**\n\n" + '\n'.join(lines))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.lastresponse (\d+)$'))
async def lastresponse_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    task = await get_task(tid)
    if not task:
        await event.edit("❌ تسک پیدا نشد")
        return
    if task.get('task_kind') not in ('fish', 'pishi'):
        await event.edit("ℹ️ این دستور فقط برای تسک‌های ماهی/پیشی معنا داره")
        return
    resp_text = task.get('last_response_text') or '(هنوز چیزی ثبت نشده)'
    try:
        btns = json.loads(task.get('last_response_buttons') or '[]')
    except Exception:
        btns = []
    btns_display = '\n'.join(f"  {i+1}. {b}" for i, b in enumerate(btns)) if btns else '  (بدون دکمه)'
    text = (
        f"🔍 **آخرین پاسخ دیده‌شده — تسک {tid}**\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"📝 متن:\n{resp_text[:600]}\n\n"
        f"🔘 دکمه‌ها:\n{btns_display}\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"از این متن دقیق برای دیباگ استفاده کن اگه تشخیص/کلیک درست کار نمی‌کنه."
    )
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.taskhealth$'))
async def taskhealth_cmd(event):
    if not event.is_private:
        return
    warnings = await get_task_health_warnings()
    if not warnings:
        await event.edit("✅ همه تسک‌ها سالمن، مشکلی گزارش نشده")
        return
    text = "🩺 <b>وضعیت سلامت تسک‌ها</b>\n\n" + wrap_expandable(warnings)
    await event.edit(text, parse_mode='html')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.retryfailed$'))
async def retryfailed_cmd(event):
    if not event.is_private:
        return
    rows = await db_execute(
        "SELECT * FROM tasks WHERE enabled=0 AND fail_count>=?", (MAX_CONSECUTIVE_FAILURES,), fetch='all'
    )
    if not rows:
        await event.edit("ℹ️ تسک غیرفعال به‌خاطر خطا وجود نداره")
        return
    next_run = time.time() + random.uniform(5, 15)
    for r in rows:
        await db_execute(
            "UPDATE tasks SET enabled=1, fail_count=0, retry_after=0, next_run=? WHERE id=?",
            (next_run, r['id'])
        )
    await event.edit(f"🔄 {len(rows)} تسک دوباره فعال شدن (تلاش مجدد)")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.enableall$'))
async def enableall_cmd(event):
    if not event.is_private:
        return
    next_run = time.time() + random.uniform(5, 15)
    await db_execute(
        "UPDATE tasks SET enabled=1, next_run=?, fail_count=0, retry_after=0 WHERE enabled=0", (next_run,)
    )
    await event.edit("✅ همه تسک‌ها فعال شدن")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.disableall$'))
async def disableall_cmd(event):
    if not event.is_private:
        return
    await db_execute("UPDATE tasks SET enabled=0 WHERE enabled=1")
    await event.edit("⏸ همه تسک‌ها متوقف شدن")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.removeall$'))
async def removeall_warn_cmd(event):
    if not event.is_private:
        return
    await event.edit("⚠️ این عملیات همه‌ی تسک‌ها رو برای همیشه حذف می‌کنه.\nبرای تایید بزن: `.removeall confirm`")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.removeall confirm$'))
async def removeall_confirm_cmd(event):
    if not event.is_private:
        return
    await db_execute("DELETE FROM tasks")
    await db_execute("DELETE FROM history")
    await db_execute("DELETE FROM task_variants")
    await event.edit("🗑 همه‌ی تسک‌ها، تاریخچه و نسخه‌ها حذف شدن")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.exporttasks$'))
async def exporttasks_cmd(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    if not rows:
        await event.edit("❌ تسکی برای خروجی گرفتن نیست")
        return
    filepath = f"/tmp/tasks_export_{int(time.time())}.json"
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(rows, f, ensure_ascii=False, indent=2)
    await event.edit("📤 در حال آماده‌سازی فایل...")
    await user_client.send_file(OWNER_ID, filepath, caption=f"📦 خروجی {len(rows)} تسک")
    os.remove(filepath)
    await event.delete()


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.exporthistory (\d+)$'))
async def exporthistory_cmd(event):
    if not event.is_private:
        return
    tid = int(event.pattern_match.group(1))
    if not await get_task(tid):
        await event.edit("❌ تسک پیدا نشد")
        return
    rows = await db_execute("SELECT * FROM history WHERE task_id=? ORDER BY id", (tid,), fetch='all')
    if not rows:
        await event.edit("❌ تاریخچه‌ای برای این تسک نیست")
        return
    filepath = f"/tmp/history_task_{tid}_{int(time.time())}.txt"
    with open(filepath, 'w', encoding='utf-8') as f:
        for h in rows:
            time_str = datetime.fromtimestamp(h['time'], TEHRAN_TZ).strftime('%Y-%m-%d %H:%M:%S')
            status = 'موفق' if h['success'] else f"ناموفق ({h['error'] or '-'})"
            f.write(f"{time_str} | {status} | حذف‌شده: {'بله' if h['deleted'] else 'خیر'}\n")
    await event.edit("📤 در حال آماده‌سازی فایل...")
    await user_client.send_file(OWNER_ID, filepath, caption=f"📜 تاریخچه تسک {tid} ({len(rows)} مورد)")
    os.remove(filepath)
    await event.delete()


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.backup$'))
async def backup_cmd(event):
    if not event.is_private:
        return
    await event.edit("💾 در حال تهیه بکاپ...")
    backup_path = f"/tmp/bot_backup_{int(time.time())}.db"

    async with db_lock:
        def _backup():
            dest = sqlite3.connect(backup_path)
            conn.backup(dest)
            dest.close()
        await asyncio.to_thread(_backup)

    await user_client.send_file(OWNER_ID, backup_path, caption="💾 بکاپ کامل دیتابیس")
    os.remove(backup_path)
    await event.delete()


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.diag$'))
async def diag_cmd(event):
    if not event.is_private:
        return
    db_size = os.path.getsize(DB_FILE) / 1024 if os.path.exists(DB_FILE) else 0
    rows = await get_all_tasks()
    due_now = sum(1 for t in rows if t['enabled'] and t['next_run'] <= time.time())
    quiet_line = (
        f"فعال تا {format_seconds(global_quiet_until - time.time())} دیگر"
        if global_quiet_until > time.time() else "غیرفعال"
    )
    text = (
        f"🩺 **دیاگ سیستم**\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"⏱ آپتایم: {format_seconds(time.time() - START_TIME)}\n"
        f"💾 حجم دیتابیس: {db_size:.1f} KB\n"
        f"📦 کش entity: {len(entity_cache)} مورد\n"
        f"📡 مانیتورینگ زنده فعال: {len(live_monitors)}\n"
        f"⚙️ تسک در حال پردازش: {len(processing_tasks)}\n"
        f"📋 کل تسک‌ها: {len(rows)} | سررسیدشده الان: {due_now}\n"
        f"🔔 اعلان سراسری: {'فعال' if global_notify_enabled else 'غیرفعال'}\n"
        f"🎭 شبیه‌سازی رفتار انسانی: {int(humanize_skip_chance * 100)}%\n"
        f"🔕 بی‌صدایی: {quiet_line}"
    )
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.now$'))
async def now_cmd(event):
    if not event.is_private:
        return
    now_dt = datetime.now(TEHRAN_TZ)
    text = f"🕐 ساعت تهران: {now_dt.strftime('%H:%M:%S')}\n📅 میلادی: {now_dt.strftime('%Y-%m-%d')}"
    if HAS_JDATETIME:
        jd = jdatetime.datetime.fromgregorian(datetime=now_dt)
        text += f"\n📆 شمسی: {jd.strftime('%Y/%m/%d')}"
    else:
        text += "\n📆 شمسی: نامشخص (برای فعال‌سازی: pip install jdatetime)"
    await event.edit(text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.uptime$'))
async def uptime_cmd(event):
    if not event.is_private:
        return
    await event.edit(f"⏱ آپتایم: {format_seconds(time.time() - START_TIME)}")


# ---------- چک خودکار وضعیت اسپم ----------
async def check_spam_status(manual=False):
    try:
        spambot = await resolve_entity(SPAMBOT_USERNAME, user_client)
        if not spambot:
            if manual:
                return "❌ دسترسی به @SpamBot ممکن نشد"
            return None
        async with user_client.conversation(spambot, timeout=15) as conv:
            await conv.send_message('/start')
            resp = await conv.get_response()
            text = resp.raw_text or ''
    except Exception as e:
        logger.warning(f"چک وضعیت اسپم شکست خورد: {e}")
        if manual:
            return f"❌ خطا در بررسی: {e}"
        return None

    text_lower = text.lower()
    is_limited = any(kw in text_lower for kw in [
        'limited', 'restrict', 'read-only', 'suspend', 'temporarily',
        'محدود', 'مسدود', 'تعلیق'
    ])
    is_good = ('good news' in text_lower) or ('no limits' in text_lower) or ('free of any limitations' in text_lower)

    if not manual:
        if is_limited:
            await notify_owner(
                f"🚨 **هشدار وضعیت اسپم!**\n"
                f"پاسخ @SpamBot نشون‌دهنده‌ی احتمال محدودیت روی اکانتته:\n\n{text[:500]}",
                respect_mute=False
            )
        logger.info(f"چک خودکار اسپم: {'محدود' if is_limited else 'سالم' if is_good else 'نامشخص'}")
    return text


async def spam_check_loop():
    await asyncio.sleep(60)
    while True:
        await check_spam_status(manual=False)
        await asyncio.sleep(SPAM_CHECK_INTERVAL_HOURS * 3600)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.spamcheck$'))
async def spamcheck_cmd(event):
    if not event.is_private:
        return
    await event.edit("🔄 در حال بررسی وضعیت اکانت با @SpamBot...")
    text = await check_spam_status(manual=True)
    await event.edit(f"📋 **پاسخ @SpamBot:**\n\n{text[:1000]}")


# ---------- گزارش روزانه خودکار ----------
async def build_daily_report_text():
    rows = await get_all_tasks()
    total = len(rows)
    active = sum(1 for t in rows if t['enabled'])
    today_success_row = await db_execute(
        "SELECT COUNT(*) as c FROM history WHERE success=1 "
        "AND date(time,'unixepoch','localtime')=date('now','localtime')", fetch='one'
    )
    today_fail_row = await db_execute(
        "SELECT COUNT(*) as c FROM history WHERE success=0 "
        "AND date(time,'unixepoch','localtime')=date('now','localtime')", fetch='one'
    )
    today_success = today_success_row['c'] if today_success_row else 0
    today_fail = today_fail_row['c'] if today_fail_row else 0
    total_today = today_success + today_fail
    success_rate = (today_success / total_today * 100) if total_today else 100
    warnings = await get_task_health_warnings()

    text = (
        f"📊 <b>گزارش روزانه</b>\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"📋 کل تسک‌ها: {total} | فعال: {active}\n"
        f"✅ ارسال موفق امروز: {today_success}\n"
        f"❌ خطای امروز: {today_fail}\n"
        f"📈 نرخ موفقیت امروز: {success_rate:.0f}%\n"
        f"⏱ آپتایم: {esc(format_seconds(time.time() - START_TIME))}"
    )
    if warnings:
        text += "\n\n🩺 <b>هشدارها:</b>\n" + wrap_expandable(warnings[:10])
    else:
        text += "\n\n✅ مشکلی گزارش نشده"
    text += f"\n━━━━━━━━━━━━━━━━━\n🕐 {format_nice_datetime()}"
    return text


async def daily_report_loop():
    while True:
        now_dt = datetime.now(TEHRAN_TZ)
        target = now_dt.replace(hour=DAILY_REPORT_HOUR, minute=DAILY_REPORT_MINUTE, second=0, microsecond=0)
        if target <= now_dt:
            target += timedelta(days=1)
        await asyncio.sleep((target - now_dt).total_seconds())
        try:
            text = await build_daily_report_text()
            await notify_owner(text, respect_mute=False, parse_mode='html')
        except Exception as e:
            logger.exception(f"خطا در ساخت گزارش روزانه: {e}")
        await asyncio.sleep(5)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.dailyreport$'))
async def dailyreport_cmd(event):
    if not event.is_private:
        return
    text = await build_daily_report_text()
    await event.edit(text, parse_mode='html')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.reporttime (\d{2}):(\d{2})$'))
async def reporttime_cmd(event):
    if not event.is_private:
        return
    global DAILY_REPORT_HOUR, DAILY_REPORT_MINUTE
    h, m = event.pattern_match.groups()
    h, m = int(h), int(m)
    if not (0 <= h <= 23 and 0 <= m <= 59):
        await event.edit("❌ ساعت نامعتبر")
        return
    DAILY_REPORT_HOUR, DAILY_REPORT_MINUTE = h, m
    await event.edit(f"✅ گزارش روزانه از این به بعد ساعت {h:02d}:{m:02d} (وقت تهران) فرستاده می‌شه")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.skipchance (\d+)$'))
async def skipchance_cmd(event):
    if not event.is_private:
        return
    global humanize_skip_chance
    pct = int(event.pattern_match.group(1))
    if not (0 <= pct <= 50):
        await event.edit("❌ عدد باید بین ۰ تا ۵۰ باشه")
        return
    humanize_skip_chance = pct / 100
    await event.edit(
        f"✅ احتمال تاخیر تصادفی شبیه‌سازی رفتار انسانی: {pct}%\n"
        f"({'غیرفعال شد' if pct == 0 else f'هر دور {pct}% احتمال داره چند ثانیه دیرتر انجام بشه'})"
    )


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.quiet (\d+)$'))
async def quiet_cmd(event):
    if not event.is_private:
        return
    global global_quiet_until
    minutes = int(event.pattern_match.group(1))
    global_quiet_until = time.time() + minutes * 60
    await event.edit(f"🔕 اعلان‌های روتین به مدت {minutes} دقیقه بی‌صدا شد (هشدارهای مهم همچنان ارسال می‌شن)")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.unquiet$'))
async def unquiet_cmd(event):
    if not event.is_private:
        return
    global global_quiet_until
    global_quiet_until = 0
    await event.edit("🔔 بی‌صدایی لغو شد")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.notifyall (on|off)$'))
async def notifyall_cmd(event):
    if not event.is_private:
        return
    global global_notify_enabled
    global_notify_enabled = event.pattern_match.group(1) == 'on'
    await event.edit(f"🔔 اعلان‌های سراسری: {'فعال' if global_notify_enabled else 'غیرفعال'}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.logs(?: (\d+))?$'))
async def logs_cmd(event):
    if not event.is_private:
        return
    limit = int(event.pattern_match.group(1)) if event.pattern_match.group(1) else 20
    rows = await db_execute("SELECT * FROM mention_logs ORDER BY id DESC LIMIT ?", (limit,), fetch='all')
    if not rows:
        await event.edit('📭 هیچ منشن مخفی ثبت نشده')
        return
    total_row = await db_execute("SELECT COUNT(*) as c FROM mention_logs", fetch='one')
    lines = []
    for i, log in enumerate(reversed(rows), 1):
        time_str = datetime.fromtimestamp(log['time'], TEHRAN_TZ).strftime('%Y-%m-%d %H:%M')
        lines.append(f"{i}. {time_str} | {log['sender_name'][:15]} → {log['chat_name'][:15]}")
    await event.edit(
        f"🔔 **منشن‌ها (آخرین {len(rows)} مورد):**\n\n" + '\n'.join(lines) +
        f"\n\n📊 کل: {total_row['c'] if total_row else 0}"
    )


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.clearlogs$'))
async def clear_logs(event):
    if not event.is_private:
        return
    await db_execute("DELETE FROM mention_logs")
    await event.edit('🗑 همه منشن‌ها پاک شد')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.logcount$'))
async def log_count(event):
    if not event.is_private:
        return
    row = await db_execute("SELECT COUNT(*) as c FROM mention_logs", fetch='one')
    await event.edit(f"📊 تعداد منشن‌ها: {row['c'] if row else 0}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.panel$'))
async def panel_cmd(event):
    if not event.is_private:
        return
    await event.edit('🔄 در حال باز کردن پنل...')
    bot_me = await bot_client.get_me()
    await user_client.send_message(bot_me.id, '/panel')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.ping$'))
async def ping_user(event):
    start = time.time()
    await event.edit('🏓 ...')
    await asyncio.sleep(0.2)
    end = time.time()
    await event.edit(f'🏓 Pong! {round((end - start) * 1000)}ms')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.status$'))
async def status_user(event):
    if not event.is_private:
        return
    rows = await get_all_tasks()
    total = len(rows)
    active = sum(1 for t in rows if t['enabled'])
    log_row = await db_execute("SELECT COUNT(*) as c FROM mention_logs", fetch='one')
    await event.edit(
        f"📊 **وضعیت:**\nکل تسک‌ها: {total}\nفعال: {active}\n"
        f"منشن‌ها: {log_row['c'] if log_row else 0}"
    )


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.dialogs$'))
async def dialogs_user(event):
    if not event.is_private:
        return
    await event.edit('🔄 ...')
    dialogs = await user_client.get_dialogs()
    lines = [f"{i}. {format_entity(d.entity)}" for i, d in enumerate(dialogs[:20], 1)]
    await event.edit("📋 گفتگوها:\n" + '\n'.join(lines))


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.id$'))
async def id_user(event):
    if not event.is_private:
        return
    await event.edit(f'🆔 {event.chat_id}')


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.react (\S+)$'))
async def react_cmd(event):
    if not event.is_reply:
        await event.edit("❌ باید روی یه پیام ریپلای کنی")
        return
    emoji = event.pattern_match.group(1)
    replied = await event.get_reply_message()
    try:
        await user_client(functions.messages.SendReactionRequest(
            peer=await event.get_input_chat(),
            msg_id=replied.id,
            reaction=[types.ReactionEmoji(emoticon=emoji)]
        ))
        await event.edit(f"✅ ری‌اکشن {emoji} ثبت شد")
    except Exception as e:
        await event.edit(f"❌ خطا (احتمالاً این ایموجی به‌عنوان ری‌اکشن مجاز نیست): {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.unreact$'))
async def unreact_cmd(event):
    if not event.is_reply:
        await event.edit("❌ باید روی یه پیام ریپلای کنی")
        return
    replied = await event.get_reply_message()
    try:
        await user_client(functions.messages.SendReactionRequest(
            peer=await event.get_input_chat(),
            msg_id=replied.id,
            reaction=[]
        ))
        await event.edit("✅ ری‌اکشن برداشته شد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@bot_client.on(events.NewMessage(pattern=r'^\.setphoto$'))
async def setphoto_cmd(event):
    """⚠️ تجربی: تغییر عکس پروفایل خودِ بات با ریپلای روی یه عکس.
    این قابلیت خیلی تازه‌ست و ممکنه بسته به نسخه Telethon نیاز به آپدیت کتابخونه داشته باشه."""
    if not await is_authorized_admin(event.sender_id):
        return
    if not event.is_reply:
        await event.reply("❌ این دستور رو با ریپلای روی یه عکس بفرست")
        return
    replied = await event.get_reply_message()
    if not replied.photo:
        await event.reply("❌ پیامی که ریپلای کردی عکس نداره")
        return
    try:
        uploaded = await bot_client.upload_file(await bot_client.download_media(replied, file=bytes))
        await bot_client(functions.photos.UploadProfilePhotoRequest(file=uploaded))
        await event.reply("✅ عکس پروفایل بات تغییر کرد")
    except Exception as e:
        await event.reply(f"❌ این قابلیت روی نسخه فعلی Telethon جواب نداد: {e}\nپیشنهاد: pip install --upgrade telethon")


@bot_client.on(events.NewMessage(pattern=r'^\.removephoto$'))
async def removephoto_cmd(event):
    """⚠️ تجربی: حذف عکس پروفایل فعلی بات."""
    if not await is_authorized_admin(event.sender_id):
        return
    try:
        photos_result = await bot_client(functions.photos.GetUserPhotosRequest(
            user_id='me', offset=0, max_id=0, limit=1
        ))
        if not photos_result.photos:
            await event.reply("ℹ️ بات در حال حاضر عکس پروفایل نداره")
            return
        p = photos_result.photos[0]
        await bot_client(functions.photos.DeletePhotosRequest(id=[
            types.InputPhoto(id=p.id, access_hash=p.access_hash, file_reference=p.file_reference)
        ]))
        await event.reply("✅ عکس پروفایل بات حذف شد")
    except Exception as e:
        await event.reply(f"❌ این قابلیت روی نسخه فعلی Telethon جواب نداد: {e}")


@bot_client.on(events.NewMessage(pattern=r'^\.mynotify (on|off)$'))
async def mynotify_cmd(event):
    uid = event.sender_id
    if uid == OWNER_ID:
        await event.reply("ℹ️ برای مالک اصلی، از دستورات .quiet یا .notifyall تو پیوی یوزربات استفاده کن")
        return
    if not await is_authorized_admin(uid):
        return
    val = 1 if event.pattern_match.group(1) == 'on' else 0
    await db_execute("UPDATE admins SET notify_enabled=? WHERE user_id=?", (val, uid))
    await event.reply(f"🔔 اعلان‌های شما: {'فعال' if val else 'غیرفعال'}")


# ===================== مدیریت اکانت یوزربات =====================
def _build_unicode_font_map(upper_start, lower_start, digit_start=None):
    mapping = {}
    for i in range(26):
        mapping[chr(ord('A') + i)] = chr(upper_start + i)
        mapping[chr(ord('a') + i)] = chr(lower_start + i)
    if digit_start is not None:
        for i in range(10):
            mapping[chr(ord('0') + i)] = chr(digit_start + i)
    return mapping


FONT_STYLE_MAPS = {
    'bold': _build_unicode_font_map(0x1D400, 0x1D41A, 0x1D7CE),
    'italic': _build_unicode_font_map(0x1D434, 0x1D44E),
    'bolditalic': _build_unicode_font_map(0x1D468, 0x1D482),
    'monospace': _build_unicode_font_map(0x1D670, 0x1D68A, 0x1D7F6),
    'circled': _build_unicode_font_map(0x24B6, 0x24D0),
}
FONT_STYLE_MAPS['italic']['h'] = '\u210e'  # استثنای شناخته‌شده یونیکد برای h ایتالیک
FONT_STYLE_MAPS['circled']['0'] = '\u24ea'
for _i in range(1, 10):
    FONT_STYLE_MAPS['circled'][str(_i)] = chr(0x2460 + _i - 1)
FONT_STYLE_NAMES_FA = {
    'bold': 'بولد 𝗕𝗼𝗹𝗱', 'italic': 'ایتالیک 𝐼𝑡𝑎𝑙𝑖𝑐', 'bolditalic': 'بولد‌ایتالیک 𝑩𝒐𝒍𝒅',
    'monospace': 'مونواسپیس 𝙼𝚘𝚗𝚘', 'circled': 'دایره‌ای Ⓒⓘⓡⓒ',
}


def apply_font_style(style, text):
    """توجه: این ترفند فقط رو حروف/ارقام لاتین (A-Z, a-z, 0-9) اثر داره؛ یونیکد استاندارد
    برای حروف فارسی/عربی معادل «فونت ویژه» نداره، پس اون حروف بدون تغییر می‌مونن."""
    mapping = FONT_STYLE_MAPS.get(style)
    if not mapping:
        return None
    return ''.join(mapping.get(ch, ch) for ch in text)


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.fontstyles$'))
async def fontstyles_cmd(event):
    if not event.is_private:
        return
    sample = "Hi 2026"
    lines = ["🔤 **استایل‌های فونت موجود** (فقط رو حروف/ارقام لاتین اثر داره):\n"]
    for key, fa_name in FONT_STYLE_NAMES_FA.items():
        lines.append(f"`{key}` → {apply_font_style(key, sample)}  ({fa_name})")
    lines.append("\nاستفاده: `.stylename <کلید> <متن>` یا `.stylebio <کلید> <متن>`")
    await event.edit('\n'.join(lines))


@user_client.on(events.NewMessage(outgoing=True, pattern=re.compile(r'^\.stylename (\S+) (.+)$')))
async def stylename_cmd(event):
    if not event.is_private:
        return
    style, text = event.pattern_match.groups()
    styled = apply_font_style(style, text)
    if styled is None:
        await event.edit(f"❌ استایل نامعتبر. برای دیدن لیست: .fontstyles")
        return
    try:
        await user_client(functions.account.UpdateProfileRequest(first_name=styled))
        await event.edit(f"✅ نام اکانت تغییر کرد به:\n{styled}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=re.compile(r'^\.stylebio (\S+) (.+)$')))
async def stylebio_cmd(event):
    if not event.is_private:
        return
    style, text = event.pattern_match.groups()
    styled = apply_font_style(style, text)
    if styled is None:
        await event.edit(f"❌ استایل نامعتبر. برای دیدن لیست: .fontstyles")
        return
    try:
        await user_client(functions.account.UpdateProfileRequest(about=styled))
        await event.edit(f"✅ بیوی اکانت تغییر کرد به:\n{styled}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=re.compile(r'^\.setbio (.+)$')))
async def setbio_cmd(event):
    if not event.is_private:
        return
    text = event.pattern_match.group(1)
    try:
        await user_client(functions.account.UpdateProfileRequest(about=text))
        await event.edit(f"✅ بیو تغییر کرد به:\n{text}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.mybio$'))
async def mybio_cmd(event):
    if not event.is_private:
        return
    try:
        full = await user_client(functions.users.GetFullUserRequest('me'))
        about = full.full_user.about or '(بیو خالیه)'
        await event.edit(f"📝 بیوی فعلی:\n{about}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=re.compile(r'^\.myname (\S+)(?: (.+))?$')))
async def myname_cmd(event):
    if not event.is_private:
        return
    first, last = event.pattern_match.groups()
    try:
        await user_client(functions.account.UpdateProfileRequest(first_name=first, last_name=last or ''))
        await event.edit(f"✅ نام تغییر کرد به: {first} {last or ''}".strip())
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.setusername (\S+)$'))
async def setusername_cmd(event):
    if not event.is_private:
        return
    username = event.pattern_match.group(1).lstrip('@')
    try:
        await user_client(functions.account.UpdateUsernameRequest(username=username))
        await event.edit(f"✅ یوزرنیم تغییر کرد به: @{username}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.removeusername$'))
async def removeusername_cmd(event):
    if not event.is_private:
        return
    try:
        await user_client(functions.account.UpdateUsernameRequest(username=''))
        await event.edit("✅ یوزرنیم حذف شد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.mysetphoto$'))
async def mysetphoto_cmd(event):
    if not event.is_private:
        return
    if not event.is_reply:
        await event.edit("❌ این دستور رو با ریپلای روی یه عکس بفرست")
        return
    replied = await event.get_reply_message()
    if not replied.photo:
        await event.edit("❌ پیامی که ریپلای کردی عکس نداره")
        return
    try:
        uploaded = await user_client.upload_file(await user_client.download_media(replied, file=bytes))
        await user_client(functions.photos.UploadProfilePhotoRequest(file=uploaded))
        await event.edit("✅ عکس پروفایل تغییر کرد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.myremovephoto$'))
async def myremovephoto_cmd(event):
    if not event.is_private:
        return
    try:
        photos_result = await user_client(functions.photos.GetUserPhotosRequest(
            user_id='me', offset=0, max_id=0, limit=1
        ))
        if not photos_result.photos:
            await event.edit("ℹ️ عکس پروفایلی نداری")
            return
        p = photos_result.photos[0]
        await user_client(functions.photos.DeletePhotosRequest(id=[
            types.InputPhoto(id=p.id, access_hash=p.access_hash, file_reference=p.file_reference)
        ]))
        await event.edit("✅ عکس پروفایل حذف شد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.myinfo$'))
async def myinfo_cmd(event):
    if not event.is_private:
        return
    try:
        me = await user_client.get_me()
        full = await user_client(functions.users.GetFullUserRequest('me'))
        about = full.full_user.about or '(خالی)'
        dialogs = await user_client.get_dialogs()
        text = (
            f"👤 **اطلاعات اکانت**\n"
            f"━━━━━━━━━━━━━━━━━\n"
            f"نام: {me.first_name or ''} {me.last_name or ''}\n"
            f"یوزرنیم: @{me.username}" if me.username else "یوزرنیم: ندارد"
        )
        text = (
            f"👤 **اطلاعات اکانت**\n"
            f"━━━━━━━━━━━━━━━━━\n"
            f"نام: {(me.first_name or '') + ' ' + (me.last_name or '')}\n"
            f"یوزرنیم: {'@' + me.username if me.username else 'ندارد'}\n"
            f"آیدی عددی: {me.id}\n"
            f"بیو: {about}\n"
            f"پرمیوم: {'✅ فعال' if getattr(me, 'premium', False) else '❌ ندارد'}\n"
            f"تایید‌شده (Verified): {'✅' if getattr(me, 'verified', False) else '❌'}\n"
            f"کل گفتگوها: {len(dialogs)}"
        )
        await event.edit(text)
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.mystats$'))
async def mystats_cmd(event):
    if not event.is_private:
        return
    await event.edit("🔄 در حال شمارش...")
    dialogs = await user_client.get_dialogs()
    groups = sum(1 for d in dialogs if d.is_group)
    channels = sum(1 for d in dialogs if d.is_channel and not d.is_group)
    private = sum(1 for d in dialogs if d.is_user and not d.entity.bot)
    bots = sum(1 for d in dialogs if d.is_user and getattr(d.entity, 'bot', False))
    await event.edit(
        f"📊 **آمار گفتگوها**\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"👥 گروه‌ها: {groups}\n"
        f"📢 کانال‌ها: {channels}\n"
        f"💬 چت‌های خصوصی: {private}\n"
        f"🤖 بات‌ها: {bots}\n"
        f"📋 کل: {len(dialogs)}"
    )


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.chatinfo$'))
async def chatinfo_cmd(event):
    if event.is_private:
        await event.edit("ℹ️ این دستور مخصوص گروه/کانال‌هاست")
        return
    try:
        result = await user_client.get_messages(await event.get_input_chat(), limit=0)
        total = result.total
        chat = await event.get_chat()
        members = getattr(chat, 'participants_count', None)
        text = f"📊 **آمار این چت**\n━━━━━━━━━━━━━━━━━\n📨 کل پیام‌ها: {total}\n"
        if members is not None:
            text += f"👥 اعضا: {members}\n"
        await event.reply(text)
    except Exception as e:
        await event.reply(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.chatadmins$'))
async def chatadmins_cmd(event):
    if event.is_private:
        await event.edit("ℹ️ این دستور مخصوص گروه/کانال‌هاست")
        return
    try:
        admins = []
        async for user in user_client.iter_participants(await event.get_input_chat(), filter=types.ChannelParticipantsAdmins):
            name = user.first_name or user.username or str(user.id)
            admins.append(f"👤 {name}")
        if not admins:
            await event.reply("❌ ادمینی پیدا نشد یا دسترسی کافی نیست")
            return
        await event.reply("👑 **ادمین‌های این چت:**\n\n" + '\n'.join(admins[:30]))
    except Exception as e:
        await event.reply(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.pinnedmsgs$'))
async def pinnedmsgs_cmd(event):
    if event.is_private:
        await event.edit("ℹ️ این دستور مخصوص گروه/کانال‌هاست")
        return
    try:
        pinned = await user_client.get_messages(await event.get_input_chat(), filter=types.InputMessagesFilterPinned, limit=10)
        if not pinned:
            await event.reply("📌 پیام سنجاق‌شده‌ای نیست")
            return
        lines = [f"📌 {(m.raw_text or '[رسانه]')[:60]}" for m in pinned]
        await event.reply("📌 **پیام‌های سنجاق‌شده (۱۰ تای آخر):**\n\n" + '\n'.join(lines))
    except Exception as e:
        await event.reply(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.savedcount$'))
async def savedcount_cmd(event):
    if not event.is_private:
        return
    try:
        me = await user_client.get_me()
        result = await user_client.get_messages(me.id, limit=0)
        await event.edit(f"💾 تعداد پیام‌های Saved Messages: {result.total}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.contactscount$'))
async def contactscount_cmd(event):
    if not event.is_private:
        return
    try:
        result = await user_client(functions.contacts.GetContactsRequest(hash=0))
        await event.edit(f"👥 تعداد مخاطبین: {len(result.users)}")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.exportcontacts$'))
async def exportcontacts_cmd(event):
    if not event.is_private:
        return
    try:
        result = await user_client(functions.contacts.GetContactsRequest(hash=0))
        lines = []
        for u in result.users:
            name = f"{u.first_name or ''} {u.last_name or ''}".strip()
            uname = f"@{u.username}" if u.username else ''
            lines.append(f"{name} {uname} | {u.id}")
        filepath = f"/tmp/contacts_export_{int(time.time())}.txt"
        with open(filepath, 'w', encoding='utf-8') as f:
            f.write('\n'.join(lines))
        await event.edit("📤 در حال آماده‌سازی فایل...")
        await user_client.send_file(OWNER_ID, filepath, caption=f"👥 خروجی {len(lines)} مخاطب")
        os.remove(filepath)
        await event.delete()
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.sessions$'))
async def sessions_cmd(event):
    if not event.is_private:
        return
    try:
        result = await user_client(functions.account.GetAuthorizationsRequest())
        lines = []
        for auth in result.authorizations:
            current = " (همین سشن)" if auth.current else ""
            lines.append(
                f"📱 {auth.device_model or 'نامشخص'} — {auth.platform or ''}{current}\n"
                f"   🔑 هش: `{auth.hash}` | آخرین فعالیت: {datetime.fromtimestamp(auth.date_active, TEHRAN_TZ).strftime('%Y-%m-%d %H:%M')}"
            )
        await event.edit("💻 **سشن‌های فعال:**\n\n" + '\n\n'.join(lines))
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.killsession (-?\d+)$'))
async def killsession_cmd(event):
    if not event.is_private:
        return
    hash_val = int(event.pattern_match.group(1))
    try:
        await user_client(functions.account.ResetAuthorizationRequest(hash=hash_val))
        await event.edit(f"✅ سشن با هش {hash_val} قطع شد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.killallsessions$'))
async def killallsessions_cmd(event):
    if not event.is_private:
        return
    try:
        await user_client(functions.auth.ResetAuthorizationsRequest())
        await event.edit("✅ همه‌ی سشن‌های دیگه (جز همین) قطع شدن")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.premiumstatus$'))
async def premiumstatus_cmd(event):
    if not event.is_private:
        return
    me = await user_client.get_me()
    await event.edit(f"⭐ پرمیوم: {'فعاله ✅' if getattr(me, 'premium', False) else 'فعال نیست ❌'}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.block$'))
async def block_cmd(event):
    if not event.is_private or not event.is_reply:
        await event.edit("❌ با ریپلای روی پیام یه نفر تو پیوی بفرست")
        return
    replied = await event.get_reply_message()
    try:
        await user_client(functions.contacts.BlockRequest(id=replied.sender_id))
        await event.edit(f"🚫 کاربر {replied.sender_id} بلاک شد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.unblock$'))
async def unblock_cmd(event):
    if not event.is_private or not event.is_reply:
        await event.edit("❌ با ریپلای روی پیام یه نفر تو پیوی بفرست")
        return
    replied = await event.get_reply_message()
    try:
        await user_client(functions.contacts.UnblockRequest(id=replied.sender_id))
        await event.edit(f"✅ کاربر {replied.sender_id} آنبلاک شد")
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.blockedlist$'))
async def blockedlist_cmd(event):
    if not event.is_private:
        return
    try:
        result = await user_client(functions.contacts.GetBlockedRequest(offset=0, limit=50))
        if not result.users:
            await event.edit("✅ هیچ‌کس بلاک نیست")
            return
        lines = [f"🚫 {u.first_name or u.username or u.id}" for u in result.users]
        await event.edit("🚫 **کاربران بلاک‌شده:**\n\n" + '\n'.join(lines))
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.joinchat (\S+)$'))
async def joinchat_cmd(event):
    if not event.is_private:
        return
    link = event.pattern_match.group(1)
    try:
        await user_client(functions.messages.ImportChatInviteRequest(hash=link.split('/')[-1].replace('+', '')))
        await event.edit("✅ عضو شدی")
    except Exception:
        try:
            entity = await user_client.get_entity(link)
            await user_client(functions.channels.JoinChannelRequest(entity))
            await event.edit("✅ عضو شدی")
        except Exception as e2:
            await event.edit(f"❌ خطا: {e2}")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.leavechat$'))
async def leavechat_warn_cmd(event):
    if event.is_private:
        return
    await event.edit("⚠️ مطمئنی می‌خوای از این چت خارج بشی؟ برای تایید بزن: `.leavechat confirm`")


@user_client.on(events.NewMessage(outgoing=True, pattern=r'^\.leavechat confirm$'))
async def leavechat_confirm_cmd(event):
    if event.is_private:
        return
    try:
        await user_client.delete_dialog(await event.get_input_chat())
    except Exception as e:
        await event.edit(f"❌ خطا: {e}")


# ===================== دستورات گروهی (فقط ادمین/اونر) =====================
@user_client.on(events.NewMessage(pattern=r'^\.help$', incoming=True))
async def help_group(event):
    if event.is_private:
        return
    if not await is_admin_or_owner(event):
        return
    await event.reply("📚 راهنمای کامل در پیوی ربات موجود است")


@user_client.on(events.NewMessage(pattern=r'^\.stats$', incoming=True))
async def stats_group(event):
    if event.is_private:
        return
    if not await is_admin_or_owner(event):
        return
    rows = await get_all_tasks()
    await event.reply(f"📊 کل: {len(rows)} | فعال: {sum(1 for t in rows if t['enabled'])}")


@user_client.on(events.NewMessage(pattern=r'^\.ping$', incoming=True))
async def ping_group(event):
    if event.is_private:
        return
    if not await is_admin_or_owner(event):
        return
    start = time.time()
    msg = await event.reply('🏓 ...')
    end = time.time()
    await msg.edit(f'🏓 Pong! {round((end - start) * 1000)}ms')


# ===================== پنل شیشه‌ای (ربات) =====================
MAIN_PANEL_TEXT = (
    "👋 **پنل مدیریت پیشرفته**\nیکی از گزینه‌ها رو انتخاب کن:\n\n"
    f"✨ [Anarchy](https://t.me/{OWNER_USERNAME}) ✨"
)


def build_main_panel_buttons():
    return [
        [Button.inline("➕ افزودن تسک جدید", b"addtask_start", style='success')],
        [Button.inline("🎮 تسک‌های ویژه (ماهی/پیشی)", b"special_tasks_menu", style='success')],
        [Button.inline("📋 لیست تسک‌ها", b"list", style='primary'),
         Button.inline("⏸ تغییر وضعیت", b"toggle", style='primary')],
        [Button.inline("🔔 اطلاع‌رسانی", b"notifytoggle", style='primary'),
         Button.inline("🗑 حذف تسک", b"remove", style='danger')],
        [Button.inline("📡 داشبورد زنده", b"liveall_panel", style='primary'),
         Button.inline("🩺 سلامت تسک‌ها", b"health", style='primary')],
        [Button.inline("🐟 قوانین ماهی", b"fish_rules_menu", style='primary'),
         Button.inline("👥 مدیریت ادمین‌ها", b"admin_menu", style='primary')],
        [Button.inline("🔔 منشن‌های مخفی", b"logs")],
        [Button.inline("❌ بستن", b"close", style='danger')],
    ]


@bot_client.on(events.NewMessage(pattern=r'^/start$|^/panel$'))
async def bot_panel(event):
    if not await is_authorized_admin(event.sender_id):
        await event.reply(build_stranger_message_html(), parse_mode='html')
        return
    panel_state.pop(event.sender_id, None)
    await event.reply(MAIN_PANEL_TEXT, buttons=build_main_panel_buttons())


# ---------- ویزارد افزودن تسک از داخل پنل ----------
async def render_group_page(target, admin_id):
    """target می‌تونه CallbackQuery event یا یک Message باشه؛ هر دو .edit() دارن."""
    state = panel_state[admin_id]
    groups = state['groups']
    page = state['page']
    total_pages = max(1, (len(groups) + GROUP_PAGE_SIZE - 1) // GROUP_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    state['page'] = page
    start_idx = page * GROUP_PAGE_SIZE
    page_items = list(enumerate(groups))[start_idx:start_idx + GROUP_PAGE_SIZE]

    btns = []
    for idx, entity in page_items:
        title = get_entity_display_name(entity)
        icon = "📢" if (isinstance(entity, Channel) and entity.broadcast) else "👥"
        btns.append([Button.inline(f"{icon} {title[:30]}", f"addtask_pick_{idx}".encode())])

    nav = []
    if page > 0:
        nav.append(Button.inline("◀️ قبلی", f"addtask_page_{page - 1}".encode()))
    nav.append(Button.inline(f"📄 {page + 1}/{total_pages}", b"noop"))
    if page < total_pages - 1:
        nav.append(Button.inline("بعدی ▶️", f"addtask_page_{page + 1}".encode()))
    btns.append(nav)
    btns.append([Button.inline("🔙 لغو", b"addtask_cancel", style='danger')])

    await target.edit(
        f"➕ **افزودن تسک — گام ۱ از ۳**\nیک گروه یا کانال رو انتخاب کن ({len(groups)} مورد):",
        buttons=btns
    )


async def render_interval_step(target, admin_id):
    state = panel_state[admin_id]
    rows, row = [], []
    for label, minutes in INTERVAL_PRESETS:
        row.append(Button.inline(label, f"addtask_interval_{minutes}".encode()))
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([Button.inline("✏️ فاصله سفارشی", b"addtask_interval_custom")])
    rows.append([Button.inline("🔙 لغو", b"addtask_cancel", style='danger')])
    await target.edit(
        f"⏱ **گام ۲ از ۳**\n📍 مقصد: {state['target_display']}\n\nهر چند وقت یک‌بار ارسال بشه؟",
        buttons=rows
    )


async def render_delete_step(target, admin_id):
    state = panel_state[admin_id]
    rows, row = [], []
    for label, seconds in DELETE_PRESETS:
        row.append(Button.inline(label, f"addtask_delete_{seconds}".encode()))
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([Button.inline("✏️ زمان سفارشی", b"addtask_delete_custom")])
    rows.append([Button.inline("🔙 لغو", b"addtask_cancel", style='danger')])
    await target.edit(
        f"🗑 **گام ۳ از ۳**\n📍 مقصد: {state['target_display']} | ⏱ فاصله: {state['interval']} دقیقه\n\n"
        f"پیام بعد از ارسال، چند ثانیه بعد از گروه حذف بشه؟",
        buttons=rows
    )


def wizard_expired(state):
    return not state or (time.time() - state.get('started_at', 0) > WIZARD_TIMEOUT)


async def finalize_special_task(target, state, admin_id):
    """ساخت نهایی تسک ماهی/پیشی بعد از انتخاب مقصد+فاصله+زمان حذف (بدون پرسیدن متن، چون ثابته)."""
    kind = state['special_kind']
    message_text = "ماهی" if kind == 'fish' else "پیشی"
    now = time.time()
    first_run = now + random.uniform(5, 15)
    task_id = await generate_unique_task_id()
    target_type = 'id' if str(state['target']).lstrip('-').isdigit() else 'link'
    interval_secs = state['interval'] * 60 if isinstance(state['interval'], int) else state['interval']
    await db_execute(
        """INSERT INTO tasks
           (id, message, interval_minutes, interval_seconds, target, target_type, target_display,
            enabled, last_sent, next_run, delete_after, total_sent, fail_count, notify, created_at, retry_after, task_kind)
           VALUES (?,?,?,?,?,?,?,1,0,?,?,0,0,1,?,0,?)""",
        (task_id, message_text, max(1, interval_secs // 60), interval_secs, state['target'], target_type,
         state['target_display'], first_run, state['delete_after'], now, kind)
    )
    panel_state.pop(admin_id, None)
    kind_label = 'ماهی 🐟' if kind == 'fish' else 'پیشی 🐈'
    del_label = format_interval(state['delete_after']) if state['delete_after'] else 'غیرفعال'
    await target.edit(
        f"✅ **تسک {kind_label} ساخته شد**\n"
        f"🆔 شناسه: {task_id}\n"
        f"📍 مقصد: {state['target_display']}\n"
        f"⏱ فاصله: {format_interval(interval_secs)}\n"
        f"🗑 حذف پیام خودمون بعد از: {del_label}\n"
        f"⏳ اولین ارسال طی چند ثانیه آینده انجام می‌شود",
        buttons=[[Button.inline("🔙 بازگشت به منو", b"back")]]
    )


TASK_INTERVAL_PRESETS_SECONDS = [
    ("۳۰ ثانیه", 30), ("۱ دقیقه", 60), ("۲ دقیقه", 120),
    ("۵ دقیقه", 300), ("۱۵ دقیقه", 900), ("۳۰ دقیقه", 1800),
    ("۱ ساعت", 3600), ("۳ ساعت", 10800), ("۶ ساعت", 21600),
]
TASK_DELETE_PRESETS_SECONDS = [
    ("بدون حذف", 0), ("۳ ثانیه", 3), ("۱۰ ثانیه", 10),
    ("۳۰ ثانیه", 30), ("۱ دقیقه", 60), ("۵ دقیقه", 300),
]


async def render_task_editor(target, tid):
    task = await get_task(tid)
    if not task:
        await target.edit("❌ تسک پیدا نشد", buttons=[[Button.inline("🔙 بازگشت به لیست", b"list")]])
        return
    interval_secs = task.get('interval_seconds') or task['interval_minutes'] * 60
    interval_disp = format_interval(interval_secs)
    delete_disp = format_interval(task['delete_after']) if task['delete_after'] else 'غیرفعال'
    label_line = f"\n🏷 نام: {task['label']}" if task.get('label') else ''
    tag_line = f"\n🔖 برچسب: {task['tag']}" if task.get('tag') else ''
    kind = task.get('task_kind', 'normal')
    kind_badge = ' 🐟 (ماهی)' if kind == 'fish' else (' 🐈 (پیشی)' if kind == 'pishi' else '')

    text = (
        f"⚙️ **تنظیمات تسک {tid}{kind_badge}**{label_line}{tag_line}\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"📍 مقصد: {task['target_display']}\n"
        f"📝 پیام: {task['message'][:80]}{'...' if len(task['message']) > 80 else ''}\n"
        f"⏱ فاصله: {interval_disp}\n"
        f"🗑 حذف بعد از: {delete_disp}\n"
        f"🔔 اطلاع‌رسانی: {'فعال' if task['notify'] else 'غیرفعال'}\n"
        f"🔄 وضعیت: {'فعال ✅' if task['enabled'] else 'غیرفعال ⏸'}\n"
        f"📨 کل ارسال‌ها: {task['total_sent']}\n"
        f"━━━━━━━━━━━━━━━━━"
    )
    btns = [
        [Button.inline("✏️ ویرایش متن", f"tedit_msg_{tid}".encode())],
        [Button.inline("⏱ ویرایش فاصله", f"tedit_int_{tid}".encode()),
         Button.inline("🗑 ویرایش زمان حذف", f"tedit_del_{tid}".encode())],
        [Button.inline("🏷 نام", f"tedit_label_{tid}".encode()),
         Button.inline("🔖 برچسب", f"tedit_tag_{tid}".encode())],
        [Button.inline("🔕 خاموش‌کردن اطلاع‌رسانی" if task['notify'] else "🔔 روشن‌کردن اطلاع‌رسانی",
                        f"tnotify_{tid}".encode())],
    ]
    if kind == 'fish':
        btns.append([Button.inline("🐟 قوانین ماهی", b"fish_rules_menu")])
    btns.extend([
        [Button.inline("⏸ غیرفعال‌کردن تسک" if task['enabled'] else "▶️ فعال‌کردن تسک",
                        f"ttoggle_{tid}".encode(), style=('danger' if task['enabled'] else 'success'))],
        [Button.inline("🗑 حذف کامل تسک", f"tdelete_{tid}".encode(), style='danger')],
        [Button.inline("🔙 بازگشت به لیست", b"list")],
    ])
    await target.edit(text, buttons=btns)


async def render_interval_edit_step(target, tid):
    rows, row = [], []
    for label, seconds in TASK_INTERVAL_PRESETS_SECONDS:
        row.append(Button.inline(label, f"tsetint_{tid}_{seconds}".encode()))
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([Button.inline("✏️ دقیق (مثلاً 4:25)", f"tcustint_{tid}".encode())])
    rows.append([Button.inline("🔙 بازگشت", f"topen_{tid}".encode())])
    await target.edit(f"⏱ فاصله زمانی جدید تسک {tid} رو انتخاب کن:", buttons=rows)


async def render_delete_edit_step(target, tid):
    rows, row = [], []
    for label, seconds in TASK_DELETE_PRESETS_SECONDS:
        row.append(Button.inline(label, f"tsetdel_{tid}_{seconds}".encode()))
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([Button.inline("✏️ دقیق (ثانیه یا mm:ss)", f"tcustdel_{tid}".encode())])
    rows.append([Button.inline("🔙 بازگشت", f"topen_{tid}".encode())])
    await target.edit(f"🗑 زمان حذف جدید تسک {tid} رو انتخاب کن:", buttons=rows)


@bot_client.on(events.CallbackQuery)
async def callback_handler(event):
    if not await is_authorized_admin(event.sender_id):
        await event.answer(build_stranger_popup_text(), alert=True)
        return
    data = event.data.decode()
    await event.answer()
    back_btn = [[Button.inline("🔙 بازگشت", b"back")]]

    if data == "list":
        panel_state.pop(event.sender_id, None)
        rows = await get_all_tasks()
        if not rows:
            await event.edit("❌ تسکی نیست", buttons=back_btn)
            return
        btns = []
        for t in rows:
            status_icon = '✅' if t['enabled'] else '⏸'
            label_part = f" {t['label']}" if t.get('label') else ''
            btn_text = f"{status_icon} #{t['id']}{label_part} — {t['target_display'][:20]}"
            btns.append([Button.inline(btn_text, f"topen_{t['id']}".encode())])
        btns.append(back_btn[0])
        await event.edit(f"📋 روی هر تسک بزن تا وارد تنظیماتش بشی ({len(rows)} مورد):", buttons=btns)

    elif data.startswith("topen_"):
        panel_state.pop(event.sender_id, None)
        tid = int(data.split('_')[1])
        await render_task_editor(event, tid)

    elif data.startswith("tedit_msg_"):
        tid = int(data.rsplit('_', 1)[1])
        panel_state[event.sender_id] = {'step': 'awaiting_task_message_edit', 'task_id': tid, 'started_at': time.time()}
        await event.edit(
            f"📝 متن جدید تسک {tid} رو به‌صورت یه پیام بفرست:",
            buttons=[[Button.inline("🔙 لغو", f"topen_{tid}".encode(), style='danger')]]
        )

    elif data.startswith("tedit_int_"):
        tid = int(data.rsplit('_', 1)[1])
        await render_interval_edit_step(event, tid)

    elif data.startswith("tsetint_"):
        _, tid_s, secs_s = data.split('_')
        tid, secs = int(tid_s), int(secs_s)
        await db_execute(
            "UPDATE tasks SET interval_minutes=?, interval_seconds=? WHERE id=?",
            (max(1, secs // 60), secs, tid)
        )
        await render_task_editor(event, tid)

    elif data.startswith("tcustint_"):
        tid = int(data.rsplit('_', 1)[1])
        panel_state[event.sender_id] = {'step': 'awaiting_task_interval_edit', 'task_id': tid, 'started_at': time.time()}
        await event.edit(
            f"⏱ فاصله دقیق جدید تسک {tid} رو بفرست.\n"
            f"مثال: <code>4:25</code> یعنی ۴ دقیقه و ۲۵ ثانیه، یا فقط عدد به‌معنی دقیقه.",
            buttons=[[Button.inline("🔙 لغو", f"topen_{tid}".encode(), style='danger')]],
            parse_mode='html'
        )

    elif data.startswith("tedit_del_"):
        tid = int(data.rsplit('_', 1)[1])
        await render_delete_edit_step(event, tid)

    elif data.startswith("tsetdel_"):
        _, tid_s, secs_s = data.split('_')
        tid, secs = int(tid_s), int(secs_s)
        await db_execute("UPDATE tasks SET delete_after=? WHERE id=?", (secs, tid))
        await render_task_editor(event, tid)

    elif data.startswith("tcustdel_"):
        tid = int(data.rsplit('_', 1)[1])
        panel_state[event.sender_id] = {'step': 'awaiting_task_delete_edit', 'task_id': tid, 'started_at': time.time()}
        await event.edit(
            f"🗑 زمان حذف دقیق جدید تسک {tid} رو بفرست.\n"
            f"عدد ساده = ثانیه (مثلاً <code>3</code>)، یا فرمت <code>mm:ss</code> برای مدت طولانی‌تر.",
            buttons=[[Button.inline("🔙 لغو", f"topen_{tid}".encode(), style='danger')]],
            parse_mode='html'
        )

    elif data.startswith("tedit_label_"):
        tid = int(data.rsplit('_', 1)[1])
        panel_state[event.sender_id] = {'step': 'awaiting_task_label_edit', 'task_id': tid, 'started_at': time.time()}
        await event.edit(f"🏷 نام جدید تسک {tid} رو بفرست:", buttons=[[Button.inline("🔙 لغو", f"topen_{tid}".encode(), style='danger')]])

    elif data.startswith("tedit_tag_"):
        tid = int(data.rsplit('_', 1)[1])
        panel_state[event.sender_id] = {'step': 'awaiting_task_tag_edit', 'task_id': tid, 'started_at': time.time()}
        await event.edit(f"🔖 برچسب جدید تسک {tid} رو بفرست:", buttons=[[Button.inline("🔙 لغو", f"topen_{tid}".encode(), style='danger')]])

    elif data.startswith("tnotify_"):
        tid = int(data.rsplit('_', 1)[1])
        task = await get_task(tid)
        if task:
            await db_execute("UPDATE tasks SET notify=? WHERE id=?", (0 if task['notify'] else 1, tid))
        await render_task_editor(event, tid)

    elif data.startswith("ttoggle_"):
        tid = int(data.rsplit('_', 1)[1])
        task = await get_task(tid)
        if task:
            if task['enabled']:
                await db_execute("UPDATE tasks SET enabled=0 WHERE id=?", (tid,))
            else:
                next_run = time.time() + random.uniform(5, 15)
                await db_execute(
                    "UPDATE tasks SET enabled=1, next_run=?, fail_count=0, retry_after=0 WHERE id=?",
                    (next_run, tid)
                )
        await render_task_editor(event, tid)

    elif data.startswith("tdelete_"):
        tid = int(data.rsplit('_', 1)[1])
        await event.edit(
            f"⚠️ مطمئنی می‌خوای تسک {tid} رو کامل و برای همیشه حذف کنی؟",
            buttons=[
                [Button.inline("✅ بله، حذف کن", f"tdelconfirm_{tid}".encode(), style='danger')],
                [Button.inline("🔙 نه، برگرد", f"topen_{tid}".encode())]
            ]
        )

    elif data.startswith("tdelconfirm_"):
        tid = int(data.rsplit('_', 1)[1])
        await db_execute("DELETE FROM tasks WHERE id=?", (tid,))
        await db_execute("DELETE FROM history WHERE task_id=?", (tid,))
        await db_execute("DELETE FROM task_variants WHERE task_id=?", (tid,))
        await event.edit(f"🗑 تسک {tid} حذف شد", buttons=[[Button.inline("🔙 بازگشت به لیست", b"list")]])

    elif data == "toggle":
        rows = await get_all_tasks()
        if not rows:
            await event.edit("❌ تسکی نیست", buttons=back_btn)
            return
        btns = [[Button.inline(f"{'✅' if t['enabled'] else '⏸'} {t['id']}", f"tog_{t['id']}")]
                for t in rows]
        btns.append(back_btn[0])
        await event.edit("🔄 انتخاب:", buttons=btns)

    elif data.startswith("tog_"):
        tid = int(data.split('_')[1])
        task = await get_task(tid)
        if task:
            new_enabled = 0 if task['enabled'] else 1
            if new_enabled:
                next_run = time.time() + random.uniform(5, 15)
                await db_execute(
                    "UPDATE tasks SET enabled=1, next_run=?, fail_count=0, retry_after=0 WHERE id=?",
                    (next_run, tid)
                )
            else:
                await db_execute("UPDATE tasks SET enabled=0 WHERE id=?", (tid,))
            await event.edit(f"✅ {tid} -> {'فعال' if new_enabled else 'غیرفعال'}", buttons=back_btn)

    elif data == "notifytoggle":
        rows = await get_all_tasks()
        if not rows:
            await event.edit("❌ تسکی نیست", buttons=back_btn)
            return
        btns = [[Button.inline(f"{'🔔' if t['notify'] else '🔕'} {t['id']}", f"ntog_{t['id']}")]
                for t in rows]
        btns.append(back_btn[0])
        await event.edit("🔔 انتخاب تسک برای تغییر اطلاع‌رسانی:", buttons=btns)

    elif data.startswith("ntog_"):
        tid = int(data.split('_')[1])
        task = await get_task(tid)
        if task:
            new_val = 0 if task['notify'] else 1
            await db_execute("UPDATE tasks SET notify=? WHERE id=?", (new_val, tid))
            await event.edit(f"✅ اطلاع‌رسانی تسک {tid}: {'فعال' if new_val else 'غیرفعال'}", buttons=back_btn)

    elif data == "liveall_panel":
        if 'all' in live_monitors:
            await event.edit("ℹ️ داشبورد زنده از قبل فعاله (توقف با .livestop all در پیوی)", buttons=back_btn)
            return
        msg = await user_client.send_message(OWNER_ID, "📡 راه‌اندازی داشبورد زنده...")
        live_monitors['all'] = asyncio.create_task(run_live_monitor_all(msg))
        await event.edit("✅ داشبورد زنده در پیوی شما (توسط یوزربات) شروع شد", buttons=back_btn)

    elif data == "health":
        warnings = await get_task_health_warnings()
        text = "✅ همه تسک‌ها سالمن" if not warnings else "🩺 هشدارها:\n\n" + '\n'.join(warnings)
        await event.edit(text, buttons=back_btn)

    elif data == "remove":
        rows = await get_all_tasks()
        if not rows:
            await event.edit("❌ تسکی نیست", buttons=back_btn)
            return
        btns = [[Button.inline(f"🗑 {t['id']}", f"rem_{t['id']}", style='danger')] for t in rows]
        btns.append(back_btn[0])
        await event.edit("🗑 انتخاب:", buttons=btns)

    elif data.startswith("rem_"):
        tid = int(data.split('_')[1])
        await db_execute("DELETE FROM tasks WHERE id=?", (tid,))
        await db_execute("DELETE FROM history WHERE task_id=?", (tid,))
        await event.edit(f"🗑 {tid} حذف شد", buttons=back_btn)

    elif data == "logs":
        rows = await db_execute("SELECT * FROM mention_logs ORDER BY id DESC LIMIT 10", fetch='all')
        if not rows:
            await event.edit("📭 منشنی نیست", buttons=back_btn)
            return
        total_row = await db_execute("SELECT COUNT(*) as c FROM mention_logs", fetch='one')
        lines = [f"• {datetime.fromtimestamp(log['time'], TEHRAN_TZ).strftime('%H:%M')} | {log['sender_name'][:12]}"
                 for log in rows]
        await event.edit(
            "🔔 منشن‌ها:\n" + '\n'.join(lines) + f"\n\nکل: {total_row['c'] if total_row else 0}",
            buttons=back_btn
        )

    elif data == "back":
        panel_state.pop(event.sender_id, None)
        await event.edit(MAIN_PANEL_TEXT, buttons=build_main_panel_buttons())

    elif data == "close":
        panel_state.pop(event.sender_id, None)
        await event.edit("❌ بسته شد", buttons=None)

    elif data == "noop":
        pass

    elif data == "addtask_start":
        await event.edit("🔄 در حال دریافت لیست گروه‌ها و کانال‌های شما...")
        dialogs = await user_client.get_dialogs()
        groups = [d.entity for d in dialogs if d.is_group or d.is_channel]
        if not groups:
            await event.edit("❌ هیچ گروه یا کانالی پیدا نشد", buttons=back_btn)
            return
        panel_state[event.sender_id] = {
            'step': 'select_target', 'groups': groups, 'page': 0, 'started_at': time.time()
        }
        await render_group_page(event, event.sender_id)

    elif data.startswith("addtask_page_"):
        state = panel_state.get(event.sender_id)
        if wizard_expired(state) or 'groups' not in state:
            await event.edit("⚠️ نشست منقضی شده، دوباره از منو شروع کن", buttons=back_btn)
            panel_state.pop(event.sender_id, None)
            return
        state['page'] = int(data.split('_')[-1])
        await render_group_page(event, event.sender_id)

    elif data.startswith("addtask_pick_"):
        state = panel_state.get(event.sender_id)
        if wizard_expired(state) or 'groups' not in state:
            await event.edit("⚠️ نشست منقضی شده، دوباره از منو شروع کن", buttons=back_btn)
            panel_state.pop(event.sender_id, None)
            return
        idx = int(data.split('_')[-1])
        try:
            entity = state['groups'][idx]
        except IndexError:
            await event.edit("❌ گزینه نامعتبر", buttons=back_btn)
            return
        state['target'] = str(utils.get_peer_id(entity))
        state['target_display'] = get_entity_display_name(entity)
        state['step'] = 'select_interval'
        state.pop('groups', None)  # دیگه لازم نیست، حافظه آزاد بشه
        await render_interval_step(event, event.sender_id)

    elif data.startswith("addtask_interval_"):
        state = panel_state.get(event.sender_id)
        if wizard_expired(state) or state.get('step') != 'select_interval':
            await event.edit("⚠️ نشست منقضی شده، دوباره از منو شروع کن", buttons=back_btn)
            panel_state.pop(event.sender_id, None)
            return
        suffix = data[len("addtask_interval_"):]
        if suffix == "custom":
            state['step'] = 'awaiting_custom_interval'
            await event.edit(
                f"⌛️ **گام ۲ از ۳**\n📍 مقصد: {state['target_display']}\n\n"
                f"عدد فاصله زمانی رو به دقیقه به‌صورت یک پیام بفرست (مثلا: 45)",
                buttons=[[Button.inline("🔙 لغو", b"addtask_cancel", style='danger')]]
            )
            return
        state['interval'] = int(suffix)
        state['step'] = 'select_delete'
        await render_delete_step(event, event.sender_id)

    elif data.startswith("addtask_delete_"):
        state = panel_state.get(event.sender_id)
        if wizard_expired(state) or state.get('step') != 'select_delete':
            await event.edit("⚠️ نشست منقضی شده، دوباره از منو شروع کن", buttons=back_btn)
            panel_state.pop(event.sender_id, None)
            return
        suffix = data[len("addtask_delete_"):]
        if suffix == "custom":
            state['step'] = 'awaiting_custom_delete'
            await event.edit(
                f"⌛️ **گام ۳ از ۳**\n📍 مقصد: {state['target_display']} | ⏱ فاصله: {state['interval']} دقیقه\n\n"
                f"عدد زمان حذف رو به ثانیه بفرست (۰ یعنی بدون حذف خودکار)",
                buttons=[[Button.inline("🔙 لغو", b"addtask_cancel", style='danger')]]
            )
            return
        state['delete_after'] = int(suffix)
        if state.get('special_kind'):
            await finalize_special_task(event, state, event.sender_id)
            return
        state['step'] = 'awaiting_message'
        del_label = f"{state['delete_after']} ثانیه بعد" if state['delete_after'] else 'غیرفعال'
        await event.edit(
            f"📝 **آخرین گام**\n📍 مقصد: {state['target_display']} | ⏱ فاصله: {state['interval']} دقیقه | "
            f"🗑 حذف: {del_label}\n\n"
            f"حالا متن پیام تسک رو به‌صورت یک پیام معمولی برام بفرست.",
            buttons=[[Button.inline("🔙 لغو", b"addtask_cancel", style='danger')]]
        )

    elif data == "special_tasks_menu":
        await event.edit(
            "🎮 **تسک‌های ویژه**\nنوع تسکی که می‌خوای بسازی رو انتخاب کن:",
            buttons=[
                [Button.inline("🐟 تسک ماهی", b"addtask_special_fish", style='success')],
                [Button.inline("🐈 تسک پیشی", b"addtask_special_pishi", style='success')],
                [Button.inline("🔙 بازگشت", b"back")]
            ]
        )

    elif data in ("addtask_special_fish", "addtask_special_pishi"):
        kind = 'fish' if data.endswith('fish') else 'pishi'
        await event.edit("🔄 در حال دریافت لیست گروه‌ها و کانال‌ها...")
        dialogs = await user_client.get_dialogs()
        groups = [d.entity for d in dialogs if d.is_group or d.is_channel]
        if not groups:
            await event.edit("❌ هیچ گروه یا کانالی پیدا نشد", buttons=back_btn)
            return
        panel_state[event.sender_id] = {
            'step': 'select_target', 'groups': groups, 'page': 0, 'started_at': time.time(),
            'special_kind': kind
        }
        await render_group_page(event, event.sender_id)

    elif data == "fish_rules_menu":
        rules = await db_execute("SELECT * FROM fish_rules ORDER BY fish_type", fetch='all')
        if not rules:
            await event.edit("🐟 هنوز هیچ قانونی برای ماهی‌ها ثبت نشده", buttons=back_btn)
            return
        lines = []
        for r in rules:
            if r['always_ask']:
                lines.append(f"🔁 {r['fish_type']} → همیشه بپرس")
            else:
                lines.append(f"🐟 {r['fish_type']} → {r['button_text']}")
        btns = [[Button.inline(f"🗑 حذف قانون «{r['fish_type']}»", f"fishrule_del_{r['fish_type']}".encode(), style='danger')]
                for r in rules]
        btns.append(back_btn[0])
        await event.edit("🐟 **قوانین فعلی ماهی:**\n\n" + '\n'.join(lines), buttons=btns)

    elif data.startswith("fishrule_del_"):
        ftype = data[len("fishrule_del_"):]
        await db_execute("DELETE FROM fish_rules WHERE fish_type=?", (ftype,))
        await event.edit(f"🗑 قانون «{ftype}» حذف شد؛ دفعه بعد دوباره ازت می‌پرسم", buttons=back_btn)

    elif data.startswith("fishpick_"):
        rest = data[len("fishpick_"):]
        req_id, idx_str = rest.rsplit('_', 1)
        idx = int(idx_str)
        req = pending_fish_choices.get(req_id)
        if not req:
            await event.edit("⚠️ این درخواست منقضی شده (شاید قبلاً جواب داده شده)")
            return
        button_text = req['button_texts'][idx]
        try:
            chat_entity = await user_client.get_entity(req['chat_id'])
            target_msg = await user_client.get_messages(chat_entity, ids=req['msg_id'])
            if not target_msg:
                await event.edit("❌ پیام اصلی ماهی دیگه پیدا نشد")
            else:
                await asyncio.sleep(random.uniform(1, 3))
                ok, err = await click_with_retry(target_msg, button_text)
                if ok:
                    await save_fish_rule(req['fish_type'], button_text, always_ask=False)
                    await event.edit(f"✅ زده شد و به‌عنوان قانون دائمی «{req['fish_type']}» ذخیره شد")
                else:
                    await event.edit(f"❌ کلیک شکست خورد: {err}")
        except Exception as e:
            await event.edit(f"❌ خطا در کلیک: {e}")
        pending_fish_choices.pop(req_id, None)

    elif data.startswith("fishalwaysask_"):
        req_id = data[len("fishalwaysask_"):]
        req = pending_fish_choices.get(req_id)
        if req:
            await save_fish_rule(req['fish_type'], '', always_ask=True)
            await event.edit(f"🔁 از این به بعد برای نوع «{req['fish_type']}» همیشه ازت می‌پرسم")
        pending_fish_choices.pop(req_id, None)

    elif data == "admin_menu":
        if event.sender_id != OWNER_ID:
            await event.edit("⛔ فقط مالک اصلی به این بخش دسترسی داره", buttons=back_btn)
            return
        rows = await db_execute("SELECT * FROM admins ORDER BY added_at", fetch='all')
        text = f"👥 **مدیریت ادمین‌ها**\n\n👑 مالک اصلی: `{OWNER_ID}`\n"
        if rows:
            for r in rows:
                added_str = format_admin_datetime(r['added_at'])
                notify_str = 'فعال' if r['notify_enabled'] else 'غیرفعال'
                text += f"\n👤 `{r['user_id']}`\n   📅 افزوده‌شده: {added_str}\n   🔔 اعلان: {notify_str}\n"
        else:
            text += "\nهیچ ادمین اضافه‌ای نیست"
        btns = [[Button.inline(f"🗑 حذف {r['user_id']}", f"admin_del_{r['user_id']}".encode(), style='danger')]
                for r in rows]
        btns.append([Button.inline("➕ افزودن ادمین جدید", b"admin_add", style='success')])
        btns.append(back_btn[0])
        await event.edit(text, buttons=btns)

    elif data == "admin_add":
        if event.sender_id != OWNER_ID:
            await event.edit("⛔ فقط مالک اصلی", buttons=back_btn)
            return
        panel_state[event.sender_id] = {'step': 'awaiting_admin_id', 'started_at': time.time()}
        await event.edit(
            "➕ آیدی عددی اکانتی که می‌خوای ادمین بشه رو بفرست.\n"
            "⚠️ اون اکانت باید قبلش حتماً یه‌بار /start رو به همین بات زده باشه تا بتونه ازش پیام بگیره.",
            buttons=[[Button.inline("🔙 لغو", b"admin_menu", style='danger')]]
        )

    elif data.startswith("admin_del_"):
        if event.sender_id != OWNER_ID:
            await event.edit("⛔ فقط مالک اصلی", buttons=back_btn)
            return
        uid = int(data[len("admin_del_"):])
        await db_execute("DELETE FROM admins WHERE user_id=?", (uid,))
        await event.edit(f"🗑 دسترسی ادمین {uid} حذف شد", buttons=[[Button.inline("🔙 بازگشت", b"admin_menu")]])

    elif data == "addtask_cancel":
        panel_state.pop(event.sender_id, None)
        await event.edit(MAIN_PANEL_TEXT, buttons=build_main_panel_buttons())


@bot_client.on(events.NewMessage(func=lambda e: not (e.raw_text or '').startswith('/')))
async def wizard_text_handler(event):
    """ادامه ویزارد افزودن تسک وقتی ادمین به‌جای زدن دکمه، متن/عدد می‌فرسته."""
    if not await is_authorized_admin(event.sender_id):
        return
    state = panel_state.get(event.sender_id)
    if wizard_expired(state):
        panel_state.pop(event.sender_id, None)
        return
    step = state.get('step')
    text = (event.raw_text or '').strip()

    if step == 'awaiting_task_message_edit':
        tid = state['task_id']
        if not text:
            await event.reply("❌ متن نمی‌تونه خالی باشه")
            return
        if len(text) > MAX_MESSAGE_LENGTH:
            await event.reply(f"❌ خیلی طولانیه (حداکثر {MAX_MESSAGE_LENGTH} کاراکتر)")
            return
        await db_execute("UPDATE tasks SET message=? WHERE id=?", (text, tid))
        panel_state.pop(event.sender_id, None)
        await event.reply(
            f"✅ متن تسک {tid} بروزرسانی شد",
            buttons=[[Button.inline("🔙 بازگشت به تنظیمات تسک", f"topen_{tid}".encode())]]
        )
        return

    if step == 'awaiting_task_interval_edit':
        tid = state['task_id']
        total = parse_interval_input(text)
        if total is None or total < MIN_INTERVAL_SECONDS:
            await event.reply(f"❌ فرمت نامعتبر. مثال درست: 4:25 یا فقط عدد (دقیقه). حداقل {MIN_INTERVAL_SECONDS} ثانیه.")
            return
        await db_execute(
            "UPDATE tasks SET interval_minutes=?, interval_seconds=? WHERE id=?",
            (max(1, total // 60), total, tid)
        )
        panel_state.pop(event.sender_id, None)
        await event.reply(
            f"✅ فاصله تسک {tid} روی {format_interval(total)} تنظیم شد",
            buttons=[[Button.inline("🔙 بازگشت به تنظیمات تسک", f"topen_{tid}".encode())]]
        )
        return

    if step == 'awaiting_task_delete_edit':
        tid = state['task_id']
        seconds = parse_delete_input(text)
        if seconds is None or seconds < 0:
            await event.reply("❌ فرمت نامعتبر. عدد ساده (ثانیه) یا mm:ss بفرست.")
            return
        await db_execute("UPDATE tasks SET delete_after=? WHERE id=?", (seconds, tid))
        panel_state.pop(event.sender_id, None)
        del_disp = format_interval(seconds) if seconds else 'غیرفعال'
        await event.reply(
            f"✅ زمان حذف تسک {tid} روی {del_disp} تنظیم شد",
            buttons=[[Button.inline("🔙 بازگشت به تنظیمات تسک", f"topen_{tid}".encode())]]
        )
        return

    if step == 'awaiting_task_label_edit':
        tid = state['task_id']
        await db_execute("UPDATE tasks SET label=? WHERE id=?", (text.strip()[:40], tid))
        panel_state.pop(event.sender_id, None)
        await event.reply(
            f"✅ نام تسک {tid} تنظیم شد",
            buttons=[[Button.inline("🔙 بازگشت به تنظیمات تسک", f"topen_{tid}".encode())]]
        )
        return

    if step == 'awaiting_task_tag_edit':
        tid = state['task_id']
        await db_execute("UPDATE tasks SET tag=? WHERE id=?", (text.strip()[:30], tid))
        panel_state.pop(event.sender_id, None)
        await event.reply(
            f"✅ برچسب تسک {tid} تنظیم شد",
            buttons=[[Button.inline("🔙 بازگشت به تنظیمات تسک", f"topen_{tid}".encode())]]
        )
        return

    if step == 'awaiting_admin_id':
        if event.sender_id != OWNER_ID:
            panel_state.pop(event.sender_id, None)
            return
        if not text.isdigit():
            await event.reply("❌ باید فقط عدد (آیدی عددی) بفرستی")
            return
        uid = int(text)
        added_ts = time.time()
        await db_execute(
            "INSERT OR REPLACE INTO admins (user_id, added_at, added_by, notify_enabled) VALUES (?,?,?,1)",
            (uid, added_ts, OWNER_ID)
        )
        panel_state.pop(event.sender_id, None)
        await event.reply(
            f"✅ ادمین `{uid}` اضافه شد و از الان دسترسی کامل داره\n"
            f"📅 زمان افزودن: {format_admin_datetime(added_ts)}",
            buttons=[[Button.inline("🔙 بازگشت", b"admin_menu")]]
        )
        try:
            await bot_client.send_message(uid, "🎉 شما ادمین این ربات شدید. برای شروع /panel رو بزن.")
        except Exception:
            pass
        return

    if step == 'awaiting_custom_interval':
        if not text.isdigit() or int(text) < MIN_INTERVAL_MINUTES:
            await event.reply(f"❌ یک عدد صحیح بفرست (حداقل {MIN_INTERVAL_MINUTES} دقیقه)")
            return
        state['interval'] = int(text)
        state['step'] = 'select_delete'
        msg = await event.reply("در حال آماده‌سازی گام بعد...")
        await render_delete_step(msg, event.sender_id)
        return

    if step == 'awaiting_custom_delete':
        if not text.isdigit():
            await event.reply("❌ یک عدد صحیح بفرست (۰ یعنی بدون حذف خودکار)")
            return
        state['delete_after'] = int(text)
        if state.get('special_kind'):
            msg = await event.reply("🔄 در حال ساخت تسک...")
            await finalize_special_task(msg, state, event.sender_id)
            return
        state['step'] = 'awaiting_message'
        del_label = f"{state['delete_after']} ثانیه بعد" if state['delete_after'] else 'غیرفعال'
        await event.reply(
            f"📝 مقصد: {state['target_display']} | فاصله: {state['interval']} دقیقه | حذف: {del_label}\n\n"
            f"حالا متن پیام تسک رو بفرست.",
            buttons=[[Button.inline("🔙 لغو", b"addtask_cancel", style='danger')]]
        )
        return

    if step == 'awaiting_message':
        if not text:
            await event.reply("❌ متن پیام نمی‌تونه خالی باشه")
            return
        if len(text) > MAX_MESSAGE_LENGTH:
            await event.reply(f"❌ متن خیلی طولانیه (حداکثر {MAX_MESSAGE_LENGTH} کاراکتر)")
            return

        now = time.time()
        first_run = now + random.uniform(5, 15)
        task_id = await generate_unique_task_id()
        target_type = 'id' if str(state['target']).lstrip('-').isdigit() else 'link'
        interval_secs = state['interval'] * 60 if isinstance(state['interval'], int) else state['interval']
        await db_execute(
            """INSERT INTO tasks
               (id, message, interval_minutes, interval_seconds, target, target_type, target_display,
                enabled, last_sent, next_run, delete_after, total_sent, fail_count, notify, created_at, retry_after)
               VALUES (?,?,?,?,?,?,?,1,0,?,?,0,0,1,?,0)""",
            (task_id, text, max(1, interval_secs // 60), interval_secs, state['target'], target_type,
             state['target_display'], first_run, state['delete_after'], now)
        )
        del_label = f"{state['delete_after']} ثانیه بعد" if state['delete_after'] else 'غیرفعال'
        target_display = state['target_display']
        interval = state['interval']
        panel_state.pop(event.sender_id, None)

        await event.reply(
            f"✅ **تسک {task_id} ساخته شد**\n"
            f"📍 مقصد: {target_display}\n"
            f"⏱ فاصله: هر {interval} دقیقه\n"
            f"🗑 حذف خودکار: {del_label}\n"
            f"⏳ اولین ارسال طی چند ثانیه آینده انجام می‌شود",
            buttons=[
                [Button.inline("➕ افزودن تسک دیگر", b"addtask_start", style='success')],
                [Button.inline("📋 لیست تسک‌ها", b"list", style='primary')],
                [Button.inline("🔙 منوی اصلی", b"back")],
            ]
        )
        return


# ===================== حالت Inline (استفاده از هرجای تلگرام) =====================
async def get_inline_peer_type(event):
    """تشخیص اینکه inline query از کجا صدا زده شده: پیوی/گروه/کانال. برای تصمیم به نمایش
    کامل پنل (فقط تو پیوی امنه) یا یه پیام امن با لینک به پیوی (تو گروه/کانال)."""
    try:
        pt = event.query.peer_type
        cls_name = pt.__class__.__name__
        if 'PM' in cls_name or 'SameBotPM' in cls_name:
            return 'private'
        return 'group'
    except Exception:
        return 'unknown'  # اگه نتونستیم تشخیص بدیم، برای امنیت مثل گروه رفتار می‌کنیم


@bot_client.on(events.InlineQuery)
async def inline_query_handler(event):
    if not await is_authorized_admin(event.sender_id):
        denied_result = event.builder.article(
            title="🚫 این قابلیت فقط برای مالک ربات فعاله",
            description="این یه ربات کاملاً شخصیه؛ حتی inline mode هم قفله رو تو",
            text=build_stranger_message_html(),
            parse_mode='html'
        )
        await event.answer([denied_result], cache_time=0)
        return

    query = (event.text or '').strip()
    query_lower = query.lower()
    peer_type = await get_inline_peer_type(event)
    bot_me = await bot_client.get_me()

    async def safe_or_full(title, description, full_text, full_buttons, safe_note):
        """تو پیوی محتوای کامل و زنده رو برمی‌گردونه؛ تو گروه/کانال یه پیام امن با دکمه‌ی
        بازکردن تو پیوی، چون محتوای پنل شامل اطلاعات حساسه و نباید تو گروه پخش بشه."""
        if peer_type == 'private':
            return event.builder.article(
                title=title, description=description,
                text=full_text, buttons=full_buttons, parse_mode='html'
            )
        safe_text = f"🔒 <b>{esc(title)}</b>\n<blockquote>{esc(safe_note)}</blockquote>"
        safe_buttons = [[Button.url("🔓 باز کردن در پیوی", f"https://t.me/{bot_me.username}")]]
        return event.builder.article(
            title=f"🔒 {title} (فقط تو پیوی)", description="برای امنیت، فقط تو پیوی نشون داده می‌شه",
            text=safe_text, buttons=safe_buttons, parse_mode='html'
        )

    results = []

    if query_lower in ('', 'panel'):
        results.append(await safe_or_full(
            "📋 پنل مدیریت ربات", "باز کردن پنل کامل تسک‌ها",
            MAIN_PANEL_TEXT, build_main_panel_buttons(),
            "پنل شامل اطلاعات تسک‌ها و منشن‌هاست؛ برای امنیت فقط تو پیوی باز می‌شه."
        ))

    if query_lower in ('', 'help'):
        idx_btns = []
        for key in HELP_CATEGORIES:
            idx_btns.append([Button.switch_inline(f"📖 {HELP_CATEGORIES[key][0]}", f"help {key}", same_peer=True)])
        results.append(event.builder.article(
            title="📚 راهنمای کامل", description="فهرست بخش‌ها یا .help <بخش> بزن",
            text=build_help_index(), buttons=idx_btns, parse_mode='html'
        ))

    if query_lower.startswith('help '):
        key = query_lower[5:].strip()
        text = build_help_category(key)
        if text:
            results.append(event.builder.article(
                title=f"📚 راهنما: {key}", description="نمایش این بخش از راهنما همینجا",
                text=text, parse_mode='html'
            ))

    if not results and query:
        results.append(event.builder.article(
            title="❌ چیزی پیدا نشد",
            description="گزینه‌های معتبر: panel یا help یا help <بخش>",
            text="از گزینه‌های <code>panel</code> یا <code>help</code> استفاده کن.",
            parse_mode='html'
        ))

    await event.answer(results, cache_time=0)



    global START_TIME
    if API_ID == 1234567 or OWNER_ID == 123456789:
        logger.warning("⚠️ تنظیمات پیش‌فرض (API_ID/OWNER_ID) هنوز جایگزین نشده‌اند!")

    await init_db()
    await user_client.start(phone=PHONE)
    await bot_client.start(bot_token=BOT_TOKEN)
    me = await get_me_cached()
    rows = await get_all_tasks()
    START_TIME = time.time()

    logger.info(f"✅ ربات فعال شد به‌عنوان {me.first_name} (@{me.username})")
    logger.info(f"📊 تعداد تسک‌ها: {len(rows)} | فعال: {sum(1 for t in rows if t['enabled'])}")

    await notify_owner(
        f"🟢 <b>ربات روشن شد</b>\n"
        f"🕐 {format_nice_datetime()}\n"
        f"📋 تعداد تسک‌ها: {len(rows)} | فعال: {sum(1 for t in rows if t['enabled'])}\n"
        f"اگه این پیام رو بدون اینکه خودت عمداً ری‌استارتش کرده باشی می‌بینی، یعنی یه‌بار قطع شده بوده.",
        respect_mute=False,
        parse_mode='html'
    )

    asyncio.create_task(auto_sender())
    asyncio.create_task(spam_check_loop())
    asyncio.create_task(daily_report_loop())
    await user_client.run_until_disconnected()


if __name__ == '__main__':
    asyncio.run(main())
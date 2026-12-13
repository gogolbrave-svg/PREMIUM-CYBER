import asyncio
import datetime
import logging
import math
import os
import random
import re
import sqlite3

from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.base import StorageKey
from aiogram.types import (
    BotCommand,
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
)
from aiohttp import ClientSession, ClientTimeout, web
from dotenv import load_dotenv

try:
  import asyncpg
except ImportError:
  asyncpg = None

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
CRYPTO_BOT_TOKEN = os.getenv("CRYPTO_BOT_TOKEN")
DATABASE_URL = os.getenv("DATABASE_URL")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0") or 0)
MANAGER_ID = int(os.getenv("MANAGER_ID", "0") or 0)
STARS_PAYOUT_USD_RATE = float(os.getenv("STARS_PAYOUT_USD_RATE", "0.0171") or 0.0171)

# Опциональные ID кастомных эмодзи Telegram (если бот/аккаунт использует custom emoji в HTML)
EMOJI_CRYPTO = os.getenv("EMOJI_CRYPTO_ID", "").strip()
EMOJI_CARD = os.getenv("EMOJI_CARD_ID", "").strip()
EMOJI_STARS = os.getenv("EMOJI_STARS_ID", "").strip()
EMOJI_BRAND = os.getenv("EMOJI_BRAND_ID", "").strip()

if not BOT_TOKEN:
  raise ValueError("BOT_TOKEN не найден в окружении.")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("arena_bot")


def ico(custom_id: str, fallback: str) -> str:
  """Возвращает кастомный эмодзи Telegram (если задан ID) или аккуратный символ/эмодзи."""
  if custom_id:
    return f'<tg-emoji emoji-id="{custom_id}">{fallback}</tg-emoji>'
  return fallback


ICO_BRAND = ico(EMOJI_BRAND, "◈")
ICO_CRYPTO = ico(EMOJI_CRYPTO, "₮")
ICO_CARD = ico(EMOJI_CARD, "💳")
ICO_STARS = ico(EMOJI_STARS, "✦")

# === ВАЛЮТЫ ДЛЯ ОПЛАТЫ КАРТОЙ ===
# code: (символ, кнопка, название, резервный курс к USD)
CARD_CURRENCIES: dict[str, tuple[str, str, str, float]] = {
    "RUB": ("₽", "RUB · Рубли", "Российский рубль", 83.0),
    "UAH": ("₴", "UAH · Гривны", "Украинская гривна", 45.2),
    "KZT": ("₸", "KZT · Тенге", "Казахстанский тенге", 470.0),
    "MDL": ("лей", "MDL · Леи", "Молдавский лей", 18.6),
    "UZS": ("сум", "UZS · Сумы", "Узбекский сум", 12140.0),
    "GEL": ("₾", "GEL · Лари", "Грузинский лари", 2.6),
}

CATALOG_SERVICES: list[tuple[str, str, int, str]] = [
    ("dox", "Доксинг", 20, "primary"),
    ("snos_acc", "Снос Telegram аккаунта", 50, "danger"),
    ("ddos", "DDoS-атака сайта", 80, "danger"),
    ("ig", "Взлом Instagram", 120, "primary"),
    ("tg_acc", "Взлом Telegram аккаунта", 150, "danger"),
    ("snos_tg", "Снос TG канала или бота", 200, "primary"),
    ("snos_site", "Снос сайта", 300, "danger"),
]

STEP_LABELS = {
    "catalog": "Каталог",
    "service_selected": "Выбор услуги",
    "target_entered": "Данные цели",
    "summary": "Сводка",
    "payment_menu": "Оплата",
    "payment_method_selected": "Способ оплаты",
    "receipt_requested": "Чек оплаты",
}

STEP_RANK = {k: i + 1 for i, k in enumerate(STEP_LABELS)}

# === СОСТОЯНИЕ И КЭШ ===
PG_POOL = None
DP_INSTANCE: Dispatcher | None = None
_HTTP_SESSION: ClientSession | None = None
_BANNER_MAP: dict[str, str] | None = None
_DB_LOCK = asyncio.Lock()
_PREHEAT_LOCK = asyncio.Lock()

KNOWN_USERS: dict[int, datetime.datetime] = {}
LAST_BROADCAST: dict[int, datetime.datetime] = {}
USER_MAPPING: dict[int | str, int | str | None] = {}
BANNED_USERS: set[int] = set()
BANNER_CACHE: dict[str, str] = {}
PENDING_BILLS: dict[int, dict] = {}
LOCKED_AMOUNTS: dict[int, dict] = {}
CARD_REQUESTS: dict[int, dict] = {}
ABANDONED_TASKS: dict[int, asyncio.Task] = {}
ACTIVE_THREADS: dict[int, dict] = {}
CLIENT_JOURNEY: dict[int, dict] = {}
CLOSED_TICKETS: set[tuple[int, str]] = set()

_FX_CACHE: dict[str, float] = {}
_FX_UPDATED_AT: datetime.datetime | None = None
REPUTATION_ANCHOR = datetime.date(2026, 12, 1)

router = Router()


# === FSM ===
class OrderForm(StatesGroup):
  service = State()
  target_username = State()
  special_link = State()
  special_confirm = State()
  receipt = State()


class SupportForm(StatesGroup):
  reason = State()
  photo = State()


class ClientReplyForm(StatesGroup):
  waiting_reply = State()


class StaffReplyForm(StatesGroup):
  waiting_reply = State()
  waiting_bill = State()
  waiting_both = State()
  waiting_card_bill = State()


# === СЕТЕВЫЕ И ФОРМАТИРУЮЩИЕ УТИЛИТЫ ===
async def get_http() -> ClientSession:
  global _HTTP_SESSION
  if _HTTP_SESSION is None or _HTTP_SESSION.closed:
    _HTTP_SESSION = ClientSession(
        timeout=ClientTimeout(total=4.5, connect=1.5, sock_read=3.0)
    )
  return _HTTP_SESSION


def fmt_price(amount: float | int) -> str:
  val = float(amount)
  return str(int(val)) if val.is_integer() else f"{val:.2f}".rstrip("0").rstrip(".")


def fmt_step(step: int, total: int, label: str) -> str:
  pct = max(0, min(100, round((step / total) * 100)))
  bars = 12
  filled = max(1, round((pct / 100) * bars)) if step > 0 else 0
  bar = "▪" * filled + "▫" * (bars - filled)
  return f"<code>{bar}</code> <b>{step}/{total}</b> · <i>{label}</i>\n\n"


def calc_stars(amount_usd: float) -> int:
  if amount_usd <= 0:
    return 1
  rate = STARS_PAYOUT_USD_RATE if STARS_PAYOUT_USD_RATE > 0 else 0.0171
  return max(1, math.ceil(float(amount_usd) / rate))


async def get_fx_rates() -> dict[str, float]:
  global _FX_CACHE, _FX_UPDATED_AT
  now = datetime.datetime.now()
  if _FX_CACHE and _FX_UPDATED_AT and (now - _FX_UPDATED_AT).total_seconds() < 900:
    return dict(_FX_CACHE)

  rates = {code: cfg[3] for code, cfg in CARD_CURRENCIES.items()}
  try:
    session = await get_http()
    async with session.get("https://open.er-api.com/v6/latest/USD") as resp:
      if resp.status == 200:
        payload = await resp.json()
        api_rates = payload.get("rates") or {}
        for code in CARD_CURRENCIES:
          val = api_rates.get(code)
          if isinstance(val, (int, float)) and val > 0:
            rates[code] = float(val)
  except Exception as e:
    logger.warning(f"Резервные курсы валют: {e}")

  _FX_CACHE = dict(rates)
  _FX_UPDATED_AT = now
  return rates


async def convert_usd(amount_usd: float, code: str) -> tuple[float, str, str]:
  code = code.upper().strip()
  symbol, _, _, fallback = CARD_CURRENCIES.get(code, ("", code, code, 1.0))
  rates = await get_fx_rates()
  converted = float(amount_usd) * float(rates.get(code, fallback))
  rounded = int(round(converted))
  sep = " " if code in {"UZS", "KZT"} else ","
  formatted = f"{rounded:,}".replace(",", sep)
  return float(rounded), f"{formatted} {symbol}".strip(), symbol


# === БАЗА ДАННЫХ (POSTGRESQL + SQLITE) ===
def _sqlite_init():
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    cur = conn.cursor()
    cur.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                service_name TEXT,
                total_price REAL,
                status TEXT,
                created_at TEXT,
                target_info TEXT
            )
        """)
    cur.execute("CREATE TABLE IF NOT EXISTS banned_users (user_id INTEGER PRIMARY KEY)")
    cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                last_seen TEXT,
                last_broadcast TEXT
            )
        """)
    cols = [r[1] for r in cur.execute("PRAGMA table_info(users)").fetchall()]
    if "last_broadcast" not in cols:
      cur.execute("ALTER TABLE users ADD COLUMN last_broadcast TEXT")
    cur.execute("""
            CREATE TABLE IF NOT EXISTS pending_bills (
                user_id BIGINT PRIMARY KEY,
                service_name TEXT,
                total_price REAL,
                target_username TEXT
            )
        """)
    cur.execute("""
            CREATE TABLE IF NOT EXISTS abandoned_reminders (
                user_id BIGINT PRIMARY KEY,
                remind_at TEXT
            )
        """)
    conn.commit()


async def init_db():
  global PG_POOL
  await asyncio.to_thread(_sqlite_init)
  if DATABASE_URL and asyncpg:
    try:
      PG_POOL = await asyncpg.create_pool(
          dsn=DATABASE_URL, min_size=2, max_size=15, command_timeout=10.0
      )
      async with PG_POOL.acquire() as conn:
        await conn.execute("""
                    CREATE TABLE IF NOT EXISTS orders (
                        id SERIAL PRIMARY KEY,
                        user_id BIGINT,
                        service_name TEXT,
                        total_price DOUBLE PRECISION,
                        status TEXT,
                        created_at TEXT,
                        target_info TEXT
                    )
                """)
        await conn.execute("CREATE TABLE IF NOT EXISTS banned_users (user_id BIGINT PRIMARY KEY)")
        await conn.execute("""
                    CREATE TABLE IF NOT EXISTS users (
                        user_id BIGINT PRIMARY KEY,
                        username TEXT,
                        last_seen TEXT,
                        last_broadcast TEXT
                    )
                """)
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_broadcast TEXT")
        await conn.execute("""
                    CREATE TABLE IF NOT EXISTS pending_bills (
                        user_id BIGINT PRIMARY KEY,
                        service_name TEXT,
                        total_price DOUBLE PRECISION,
                        target_username TEXT
                    )
                """)
        await conn.execute("""
                    CREATE TABLE IF NOT EXISTS abandoned_reminders (
                        user_id BIGINT PRIMARY KEY,
                        remind_at TEXT
                    )
                """)
      logger.info("PostgreSQL подключена.")
    except Exception as e:
      logger.warning(f"PostgreSQL недоступна, используется SQLite: {e}")
      PG_POOL = None


def register_mapping(uid: int, username: str | None):
  uid = int(uid)
  if username:
    clean = username.lstrip("@")
    USER_MAPPING[uid] = clean
    USER_MAPPING[clean.lower()] = uid
  elif uid not in USER_MAPPING:
    USER_MAPPING[uid] = None


def is_banned_fast(user_id: int, username: str | None = None) -> bool:
  if int(user_id) in BANNED_USERS:
    return True
  if username:
    mapped = USER_MAPPING.get(username.lower().lstrip("@"))
    if mapped and int(mapped) in BANNED_USERS:
      return True
  return False


def _sqlite_load_state():
  mapping, known, bcast, bills, banned = {}, {}, {}, {}, set()
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cur = conn.cursor()
    for (b_uid,) in cur.execute("SELECT user_id FROM banned_users").fetchall():
      banned.add(int(b_uid))
    for uid, uname, last_seen, last_bcast in cur.execute(
        "SELECT user_id, username, last_seen, last_broadcast FROM users"
    ).fetchall():
      uid_i = int(uid)
      if uname:
        clean = uname.lstrip("@")
        mapping[uid_i] = clean
        mapping[clean.lower()] = uid_i
      elif uid_i not in mapping:
        mapping[uid_i] = None
      if last_seen:
        try:
          known[uid_i] = datetime.datetime.fromisoformat(last_seen)
        except Exception:
          known[uid_i] = datetime.datetime.now()
      if last_bcast:
        try:
          bcast[uid_i] = datetime.datetime.fromisoformat(last_bcast)
        except Exception:
          pass
    for uid, sname, price, tuser in cur.execute(
        "SELECT user_id, service_name, total_price, target_username FROM pending_bills"
    ).fetchall():
      bills[int(uid)] = {
          "service_name": sname,
          "total_price": float(price),
          "base_price": float(price),
          "target_username": tuser,
      }
    reminders = [
        (int(r[0]), r[1])
        for r in cur.execute("SELECT user_id, remind_at FROM abandoned_reminders").fetchall()
    ]
  return mapping, known, bcast, bills, reminders, banned


async def load_state(bot: Bot | None = None):
  USER_MAPPING.clear()
  KNOWN_USERS.clear()
  LAST_BROADCAST.clear()
  BANNED_USERS.clear()
  PENDING_BILLS.clear()
  LOCKED_AMOUNTS.clear()

  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      for r in await conn.fetch("SELECT user_id FROM banned_users"):
        BANNED_USERS.add(int(r["user_id"]))
      for r in await conn.fetch("SELECT user_id, username, last_seen, last_broadcast FROM users"):
        uid = int(r["user_id"])
        register_mapping(uid, r["username"])
        if r["last_seen"]:
          try:
            KNOWN_USERS[uid] = datetime.datetime.fromisoformat(r["last_seen"])
          except Exception:
            KNOWN_USERS[uid] = datetime.datetime.now()
        if r["last_broadcast"]:
          try:
            LAST_BROADCAST[uid] = datetime.datetime.fromisoformat(r["last_broadcast"])
          except Exception:
            pass
      for r in await conn.fetch(
          "SELECT user_id, service_name, total_price, target_username FROM pending_bills"
      ):
        uid_i = int(r["user_id"])
        entry = {
            "service_name": r["service_name"],
            "total_price": float(r["total_price"]),
            "base_price": float(r["total_price"]),
            "target_username": r["target_username"],
        }
        PENDING_BILLS[uid_i] = dict(entry)
        LOCKED_AMOUNTS[uid_i] = dict(entry)
      reminders = [
          (int(r["user_id"]), r["remind_at"])
          for r in await conn.fetch("SELECT user_id, remind_at FROM abandoned_reminders")
      ]
  else:
    mapping, known, bcast, bills, reminders, banned = await asyncio.to_thread(_sqlite_load_state)
    BANNED_USERS.update(banned)
    USER_MAPPING.update(mapping)
    KNOWN_USERS.update(known)
    LAST_BROADCAST.update(bcast)
    PENDING_BILLS.update(bills)
    for uid_i, entry in bills.items():
      LOCKED_AMOUNTS[uid_i] = dict(entry)

  if bot:
    now = datetime.datetime.now()
    for uid, remind_str in reminders:
      if is_banned_fast(uid, USER_MAPPING.get(uid)):
        await delete_reminder_db(uid)
        continue
      try:
        delay = max(0.0, (datetime.datetime.fromisoformat(remind_str) - now).total_seconds())
      except Exception:
        delay = 0.0
      old = ABANDONED_TASKS.pop(uid, None)
      if old:
        old.cancel()
      ABANDONED_TASKS[uid] = asyncio.create_task(abandoned_reminder_worker(bot, uid, delay))


async def save_user(user):
  if not user or is_banned_fast(user.id, user.username):
    return
  now = datetime.datetime.now()
  iso = now.isoformat()
  KNOWN_USERS[user.id] = now
  clean = user.username.lstrip("@") if user.username else None
  register_mapping(user.id, clean)

  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
                INSERT INTO users (user_id, username, last_seen, last_broadcast)
                VALUES ($1, $2, $3, NULL)
                ON CONFLICT (user_id) DO UPDATE
                SET username = COALESCE(EXCLUDED.username, users.username),
                    last_seen = EXCLUDED.last_seen
            """,
          user.id,
          clean,
          iso,
      )
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute(
            """
                    INSERT INTO users (user_id, username, last_seen, last_broadcast)
                    VALUES (?, ?, ?, NULL)
                    ON CONFLICT(user_id) DO UPDATE SET
                        username = COALESCE(excluded.username, users.username),
                        last_seen = excluded.last_seen
                """,
            (user.id, clean, iso),
        )
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def save_last_broadcast(user_id: int, dt: datetime.datetime):
  LAST_BROADCAST[user_id] = dt
  iso = dt.isoformat()
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
                INSERT INTO users (user_id, username, last_seen, last_broadcast)
                VALUES ($1, NULL, $2, $2)
                ON CONFLICT (user_id) DO UPDATE SET last_broadcast = EXCLUDED.last_broadcast
            """,
          user_id,
          iso,
      )
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute(
            """
                    INSERT INTO users (user_id, username, last_seen, last_broadcast)
                    VALUES (?, NULL, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET last_broadcast = excluded.last_broadcast
                """,
            (user_id, iso, iso),
        )
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def save_reminder_db(user_id: int, remind_at: datetime.datetime):
  if is_banned_fast(user_id, USER_MAPPING.get(user_id)):
    return
  iso = remind_at.isoformat()
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
                INSERT INTO abandoned_reminders (user_id, remind_at)
                VALUES ($1, $2)
                ON CONFLICT (user_id) DO UPDATE SET remind_at = EXCLUDED.remind_at
            """,
          user_id,
          iso,
      )
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute(
            """
                    INSERT INTO abandoned_reminders (user_id, remind_at)
                    VALUES (?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET remind_at = excluded.remind_at
                """,
            (user_id, iso),
        )
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def delete_reminder_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM abandoned_reminders WHERE user_id = $1", user_id)
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute("DELETE FROM abandoned_reminders WHERE user_id = ?", (user_id,))
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def save_bill_db(user_id: int, bill: dict):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
                INSERT INTO pending_bills (user_id, service_name, total_price, target_username)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (user_id) DO UPDATE SET
                    service_name = EXCLUDED.service_name,
                    total_price = EXCLUDED.total_price,
                    target_username = EXCLUDED.target_username
            """,
          user_id,
          bill["service_name"],
          bill["total_price"],
          bill["target_username"],
      )
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute(
            """
                    INSERT INTO pending_bills (user_id, service_name, total_price, target_username)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        service_name = excluded.service_name,
                        total_price = excluded.total_price,
                        target_username = excluded.target_username
                """,
            (user_id, bill["service_name"], bill["total_price"], bill["target_username"]),
        )
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def delete_bill_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM pending_bills WHERE user_id = $1", user_id)
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute("DELETE FROM pending_bills WHERE user_id = ?", (user_id,))
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def add_order(
    user_id: int, service_name: str, total_price: float, status: str, target_info: str
):
  date_str = datetime.datetime.now().strftime("%d.%m.%Y")
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      row = await conn.fetchrow(
          """
                INSERT INTO orders (user_id, service_name, total_price, status, created_at, target_info)
                VALUES ($1, $2, $3, $4, $5, $6) RETURNING id
            """,
          user_id,
          service_name,
          total_price,
          status,
          date_str,
          target_info,
      )
      return row["id"] if row else None

  def _sync():
    with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
      cur = conn.cursor()
      cur.execute(
          """
                INSERT INTO orders (user_id, service_name, total_price, status, created_at, target_info)
                VALUES (?, ?, ?, ?, ?, ?)
            """,
          (user_id, service_name, total_price, status, date_str, target_info),
      )
      conn.commit()
      return cur.lastrowid

  async with _DB_LOCK:
    return await asyncio.to_thread(_sync)


async def get_user_orders(user_id: int) -> list[dict]:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      rows = await conn.fetch(
          """
                SELECT id, service_name, total_price, status, created_at, target_info
                FROM orders WHERE user_id = $1 ORDER BY id DESC
            """,
          user_id,
      )
      return [dict(r) for r in rows]

  def _sync():
    with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
      rows = conn.execute(
          """
                SELECT id, service_name, total_price, status, created_at, target_info
                FROM orders WHERE user_id = ? ORDER BY id DESC
            """,
          (user_id,),
      ).fetchall()
      return [
          {
              "id": r[0],
              "service_name": r[1],
              "total_price": r[2],
              "status": r[3],
              "created_at": r[4],
              "target_info": r[5],
          }
          for r in rows
      ]

  return await asyncio.to_thread(_sync)


async def get_all_orders() -> list[dict]:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      rows = await conn.fetch(
          """
                SELECT id, user_id, service_name, total_price, status, created_at, target_info
                FROM orders ORDER BY id DESC
            """
      )
      return [dict(r) for r in rows]

  def _sync():
    with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
      rows = conn.execute(
          """
                SELECT id, user_id, service_name, total_price, status, created_at, target_info
                FROM orders ORDER BY id DESC
            """
      ).fetchall()
      return [
          {
              "id": r[0],
              "user_id": int(r[1]),
              "service_name": r[2],
              "total_price": r[3],
              "status": r[4],
              "created_at": r[5],
              "target_info": r[6],
          }
          for r in rows
      ]

  return await asyncio.to_thread(_sync)


async def set_orders_status(user_id: int, new_status: str) -> tuple[int, list[str]]:
  names: list[str] = []
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      rows = await conn.fetch("SELECT service_name FROM orders WHERE user_id = $1", user_id)
      for r in rows:
        if r["service_name"] and r["service_name"] not in names:
          names.append(r["service_name"])
      res = await conn.execute(
          "UPDATE orders SET status = $1 WHERE user_id = $2", new_status, user_id
      )
      try:
        cnt = int(res.split()[-1])
      except Exception:
        cnt = len(rows)
      return cnt, names

  def _sync():
    with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
      cur = conn.cursor()
      rows = cur.execute("SELECT service_name FROM orders WHERE user_id = ?", (user_id,)).fetchall()
      for r in rows:
        if r[0] and r[0] not in names:
          names.append(r[0])
      cur.execute("UPDATE orders SET status = ? WHERE user_id = ?", (new_status, user_id))
      conn.commit()
      return cur.rowcount

  async with _DB_LOCK:
    cnt = await asyncio.to_thread(_sync)
    return cnt, names


async def get_stats() -> tuple[int, int, int]:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      u = await conn.fetchval("SELECT COUNT(*) FROM users")
      p = await conn.fetchval("""
                SELECT COUNT(*) FROM orders
                WHERE status LIKE '%Оплач%' OR status LIKE '%работе%' OR status LIKE '%Выполнен%'
            """)
      b = await conn.fetchval("SELECT COUNT(*) FROM banned_users")
      return int(u or 0), int(p or 0), int(b or 0)

  def _sync():
    with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
      u = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
      p = conn.execute("""
                SELECT COUNT(*) FROM orders
                WHERE status LIKE '%Оплач%' OR status LIKE '%работе%' OR status LIKE '%Выполнен%'
            """).fetchone()[0]
      b = conn.execute("SELECT COUNT(*) FROM banned_users").fetchone()[0]
      return int(u or 0), int(p or 0), int(b or 0)

  return await asyncio.to_thread(_sync)


async def ban_user(user_id: int):
  user_id = int(user_id)
  BANNED_USERS.add(user_id)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          "INSERT INTO banned_users (user_id) VALUES ($1) ON CONFLICT DO NOTHING", user_id
      )
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute("INSERT OR IGNORE INTO banned_users (user_id) VALUES (?)", (user_id,))
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def unban_user(user_id: int):
  user_id = int(user_id)
  BANNED_USERS.discard(user_id)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM banned_users WHERE user_id = $1", user_id)
  else:
    def _sync():
      with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
        conn.execute("DELETE FROM banned_users WHERE user_id = ?", (user_id,))
        conn.commit()
    async with _DB_LOCK:
      await asyncio.to_thread(_sync)


async def purge_user(bot: Bot, user_id: int):
  user_id = int(user_id)
  task = ABANDONED_TASKS.pop(user_id, None)
  if task:
    task.cancel()
  await delete_reminder_db(user_id)
  thread = ACTIVE_THREADS.pop(user_id, None)
  if thread:
    thread["closed"] = True
  PENDING_BILLS.pop(user_id, None)
  LOCKED_AMOUNTS.pop(user_id, None)
  CARD_REQUESTS.pop(user_id, None)
  await delete_bill_db(user_id)
  if DP_INSTANCE and bot:
    try:
      ctx = FSMContext(
          storage=DP_INSTANCE.storage,
          key=StorageKey(bot_id=bot.id, chat_id=user_id, user_id=user_id),
      )
      await ctx.clear()
    except Exception:
      pass


# === ПРАВА И БЕЗОПАСНОСТЬ ===
def is_admin(uid: int) -> bool:
  return bool(ADMIN_ID) and uid == ADMIN_ID


def is_staff(uid: int) -> bool:
  return uid in {x for x in (ADMIN_ID, MANAGER_ID) if x}


def is_pure_manager(uid: int) -> bool:
  return bool(MANAGER_ID) and uid == MANAGER_ID and uid != ADMIN_ID


def staff_ids() -> list[int]:
  return [x for x in dict.fromkeys((ADMIN_ID, MANAGER_ID)) if x]


def user_badge(uid: int, username: str | None = None) -> str:
  uname = username or USER_MAPPING.get(uid)
  return f"@{uname.lstrip('@')} (<code>{uid}</code>)" if uname else f"<code>{uid}</code>"


def resolve_user(raw: str) -> int | None:
  s = raw.strip()
  if not s:
    return None
  if s.isdigit():
    return int(s)
  mapped = USER_MAPPING.get(s.lstrip("@").lower())
  return int(mapped) if mapped else None


_WALLET_RE = [
    re.compile(r"\bT[1-9A-HJ-NP-Za-km-z]{33}\b"),
    re.compile(r"\b0x[a-fA-F0-9]{40}\b"),
    re.compile(r"\b(?:UQ|EQ|kQ|0Q)[A-Za-z0-9_-]{46}\b"),
    re.compile(r"\b(?:bc1|[13])[a-zA-HJ-NP-Z0-9]{25,62}\b"),
]
_CARD_RE = re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)")
_LINK_RE = re.compile(
    r"(?:https?://|www\.|t\.me/|telegram\.me/|ton\.me/)\S*", re.IGNORECASE
)


def check_manager_text(text: str) -> str | None:
  if not text:
    return None
  if _LINK_RE.search(text):
    return "ссылки запрещены"
  compact = re.sub(r"[\s.,_/*|\\~`'\";:()\[\]{}<>-]+", "", text)
  for variant in (text, compact):
    for rx in _WALLET_RE:
      if rx.search(variant):
        return "обнаружен криптокошелёк"
    for m in _CARD_RE.finditer(variant):
      if 13 <= len(re.sub(r"\D", "", m.group(0))) <= 19:
        return "обнаружен номер карты"
  return None


# === ВОРОНКА И БАННЕРЫ ===
async def track_step(
    user,
    step_key: str,
    service_name: str | None = None,
    price: float | int | None = None,
    target: str | None = None,
    special_details: str | None = None,
    order_status: str | None = None,
    problem_kind: str | None = None,
    problem_query: str | None = None,
    unpaid: bool | None = None,
):
  if not user or is_banned_fast(user.id, user.username):
    return
  uid = user.id
  if user.username:
    register_mapping(uid, user.username)

  prev = CLIENT_JOURNEY.get(uid) or {}
  rank = STEP_RANK.get(step_key, 0)
  max_rank = max(prev.get("step_rank", 0), rank)
  max_step = step_key if rank >= prev.get("step_rank", 0) else prev.get("max_step", step_key)

  locked = LOCKED_AMOUNTS.get(uid) or {}
  if price is not None and float(price) > 0:
    resolved_price = float(price)
  elif locked.get("total_price"):
    resolved_price = float(locked["total_price"])
  elif price is not None:
    resolved_price = float(price)
  else:
    resolved_price = prev.get("price", 0)

  CLIENT_JOURNEY[uid] = {
      "user_id": uid,
      "username": user.username or prev.get("username") or USER_MAPPING.get(uid),
      "step": step_key,
      "step_label": STEP_LABELS.get(step_key, step_key),
      "max_step": max_step,
      "max_step_label": STEP_LABELS.get(max_step, max_step),
      "step_rank": max_rank,
      "service_name": service_name
      or locked.get("service_name")
      or prev.get("service_name")
      or "—",
      "price": resolved_price,
      "target": target or locked.get("target_username") or prev.get("target") or "—",
      "special_details": special_details
      if special_details is not None
      else prev.get("special_details", "—"),
      "order_status": order_status or prev.get("order_status") or "Не оформлен",
      "problem_kind": problem_kind
      if problem_kind is not None
      else prev.get("problem_kind"),
      "problem_query": problem_query
      if problem_query is not None
      else prev.get("problem_query"),
      "has_unpaid_active": unpaid
      if unpaid is not None
      else (rank >= STEP_RANK["summary"] or prev.get("has_unpaid_active", False)),
      "updated_at": datetime.datetime.now().strftime("%d.%m %H:%M"),
  }


async def journey_card(uid: int, status_override: str | None = None) -> str:
  j = CLIENT_JOURNEY.get(uid) or {}
  bill = PENDING_BILLS.get(uid) or LOCKED_AMOUNTS.get(uid)
  price_val = bill["total_price"] if bill else j.get("price", 0)
  price_str = f"{fmt_price(price_val)}$" if price_val else "По расчёту"
  srv = bill["service_name"] if bill else j.get("service_name", "—")
  tgt = j.get("target", "—")
  status = status_override or j.get("order_status") or ("Ожидает оплаты" if bill else "Без заказа")
  step = j.get("step_label", "Старт")
  return (
      f"◈ <b>Карточка клиента</b> · {user_badge(uid, j.get('username'))}\n"
      f"▸ Этап: <b>{step}</b> · Статус: <b>{status}</b>\n"
      f"▸ Услуга: <b>{srv}</b> ({price_str})\n"
      f"▸ Цель: <code>{tgt}</code>"
  )


def get_banner_map() -> dict[str, str]:
  global _BANNER_MAP
  if _BANNER_MAP is not None:
    return _BANNER_MAP
  res: dict[str, str] = {}
  if os.path.isdir("banners"):
    for fname in sorted(os.listdir("banners")):
      fpath = os.path.join("banners", fname)
      if os.path.isfile(fpath):
        res[os.path.splitext(fname)[0].lower()] = fpath
  _BANNER_MAP = res
  return res


def banner_path(name: str) -> str | None:
  return get_banner_map().get(os.path.splitext(name)[0].lower())


async def preheat_banners(bot: Bot, admin_id: int | None = None, force: bool = False) -> dict:
  target = int(admin_id or ADMIN_ID or 0)
  if not target:
    return {"total": 0, "cached": 0, "failed": []}
  async with _PREHEAT_LOCK:
    global _BANNER_MAP
    if force:
      BANNER_CACHE.clear()
      _BANNER_MAP = None
    bmap = get_banner_map()
    cached = 0
    failed: list[str] = []
    for key, fpath in bmap.items():
      if not force and key in BANNER_CACHE:
        cached += 1
        continue
      msg = None
      try:
        msg = await bot.send_photo(chat_id=target, photo=FSInputFile(fpath), caption=key)
        if msg.photo:
          BANNER_CACHE[key] = msg.photo[-1].file_id
          cached += 1
        else:
          failed.append(key)
      except Exception:
        failed.append(key)
      finally:
        if msg:
          try:
            await msg.delete()
          except Exception:
            pass
      await asyncio.sleep(0.05)
    return {"total": len(bmap), "cached": cached, "failed": failed}


async def render_step(
    event: Message | CallbackQuery,
    state: FSMContext,
    banner: str,
    text: str,
    markup: InlineKeyboardMarkup,
):
  bot = event.bot
  chat_id = event.chat.id if isinstance(event, Message) else event.message.chat.id
  data = await state.get_data()
  msg_id = data.get("bot_msg_id")

  bkey = os.path.splitext(banner)[0].lower()
  photo = BANNER_CACHE.get(bkey) or (
      FSInputFile(p) if (p := banner_path(banner)) else None
  )

  if isinstance(event, CallbackQuery):
    try:
      await event.answer()
    except Exception:
      pass
    msg = event.message
    try:
      if photo:
        sent = await msg.edit_media(
            media=InputMediaPhoto(media=photo, caption=text, parse_mode="HTML"),
            reply_markup=markup,
        )
        if bkey not in BANNER_CACHE and getattr(sent, "photo", None):
          BANNER_CACHE[bkey] = sent.photo[-1].file_id
      else:
        await msg.edit_text(text, reply_markup=markup, parse_mode="HTML")
      await state.update_data(bot_msg_id=msg.message_id)
      return
    except Exception as e:
      if "message is not modified" in str(e).lower():
        return
      try:
        await msg.delete()
      except Exception:
        pass
    try:
      if photo:
        sent = await bot.send_photo(
            chat_id=chat_id, photo=photo, caption=text, reply_markup=markup, parse_mode="HTML"
        )
        if bkey not in BANNER_CACHE and sent.photo:
          BANNER_CACHE[bkey] = sent.photo[-1].file_id
      else:
        sent = await bot.send_message(
            chat_id=chat_id, text=text, reply_markup=markup, parse_mode="HTML"
        )
      await state.update_data(bot_msg_id=sent.message_id)
    except Exception as e:
      logger.error(f"Ошибка рендера (callback): {e}")
    return

  try:
    await event.delete()
  except Exception:
    pass

  if msg_id:
    try:
      if photo:
        sent = await bot.edit_message_media(
            chat_id=chat_id,
            message_id=msg_id,
            media=InputMediaPhoto(media=photo, caption=text, parse_mode="HTML"),
            reply_markup=markup,
        )
        if bkey not in BANNER_CACHE and getattr(sent, "photo", None):
          BANNER_CACHE[bkey] = sent.photo[-1].file_id
      else:
        await bot.edit_message_text(
            chat_id=chat_id, message_id=msg_id, text=text, reply_markup=markup, parse_mode="HTML"
        )
      return
    except Exception as e:
      if "message is not modified" in str(e).lower():
        return

  try:
    if photo:
      sent = await bot.send_photo(
          chat_id=chat_id, photo=photo, caption=text, reply_markup=markup, parse_mode="HTML"
      )
      if bkey not in BANNER_CACHE and sent.photo:
        BANNER_CACHE[bkey] = sent.photo[-1].file_id
    else:
      sent = await bot.send_message(
          chat_id=chat_id, text=text, reply_markup=markup, parse_mode="HTML"
      )
    await state.update_data(bot_msg_id=sent.message_id)
  except Exception as e:
    logger.error(f"Ошибка рендера (message): {e}")


# === КЛАВИАТУРЫ И КОНТЕКСТ ОПЛАТЫ ===
def kb_main() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Оформить заказ", callback_data="catalog_services", style="primary")],
          [
              InlineKeyboardButton(text="Мои заказы", callback_data="my_orders", style="danger"),
              InlineKeyboardButton(text="Гарантия", callback_data="about_service", style="danger"),
          ],
          [InlineKeyboardButton(text="Поддержка", callback_data="contact_admin", style="primary")],
      ]
  )


def kb_catalog() -> InlineKeyboardMarkup:
  rows = [
      [
          InlineKeyboardButton(
              text=f"{name} · {price}$",
              callback_data=f"srv_{code}_{price}",
              style=style,
          )
      ]
      for code, name, price, style in CATALOG_SERVICES
  ]
  rows.append(
      [
          InlineKeyboardButton(
              text="Особый заказ · Расчёт",
              callback_data="srv_special_order",
              style="primary",
          )
      ]
  )
  rows.append([InlineKeyboardButton(text="Назад", callback_data="back_home", style="danger")])
  return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_payment() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Оплата картой", callback_data="pay_card", style="primary")],
          [InlineKeyboardButton(text="Telegram Stars", callback_data="pay_stars", style="primary")],
          [InlineKeyboardButton(text="CryptoBot", callback_data="pay_cryptobot", style="primary")],
          [InlineKeyboardButton(text="Назад", callback_data="back_from_payment", style="danger")],
      ]
  )


def kb_currencies() -> InlineKeyboardMarkup:
  codes = list(CARD_CURRENCIES.keys())
  rows = []
  for i in range(0, len(codes), 2):
    row = []
    for c in codes[i : i + 2]:
      row.append(
          InlineKeyboardButton(
              text=CARD_CURRENCIES[c][1],
              callback_data=f"card_curr_{c}",
              style="primary",
          )
      )
    rows.append(row)
  rows.append([InlineKeyboardButton(text="Назад", callback_data="go_to_payment", style="danger")])
  return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_client_thread(client_id: int) -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(
                  text="Ответить",
                  callback_data=f"client_reply_mgr_{client_id}",
                  style="primary",
              ),
              InlineKeyboardButton(
                  text="Закрыть",
                  callback_data=f"client_close_thr_{client_id}",
                  style="danger",
              ),
          ]
      ]
  )


def kb_staff_ticket(client_id: int, kind: str = "order") -> InlineKeyboardMarkup:
  rows = [
      [
          InlineKeyboardButton(
              text="Ответить",
              callback_data=f"staff_ans_ticket_{kind}_{client_id}",
              style="primary",
          ),
          InlineKeyboardButton(
              text="Выставить счёт",
              callback_data=f"staff_bill_ticket_{kind}_{client_id}",
              style="primary",
          ),
      ]
  ]
  if kind != "payment":
    rows.append([
        InlineKeyboardButton(
            text="Ответ + счёт",
            callback_data=f"staff_both_ticket_{kind}_{client_id}",
            style="primary",
        )
    ])
    rows.append([
        InlineKeyboardButton(
            text="В работу", callback_data=f"staff_set_work_{client_id}", style="success"
        ),
        InlineKeyboardButton(
            text="Выполнен", callback_data=f"staff_set_done_{client_id}", style="success"
        ),
    ])
  rows.append([
      InlineKeyboardButton(
          text="Закрыть",
          callback_data=f"staff_close_ticket_{kind}_{client_id}",
          style="danger",
      )
  ])
  return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_staff_card(client_id: int, currency_code: str) -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(
                  text="Отправить реквизиты",
                  callback_data=f"mgr_card_bill_{client_id}_{currency_code}",
                  style="primary",
              )
          ],
          [
              InlineKeyboardButton(
                  text="Написать",
                  callback_data=f"staff_ans_ticket_payment_{client_id}",
                  style="primary",
              ),
              InlineKeyboardButton(
                  text="Закрыть",
                  callback_data=f"staff_close_ticket_payment_{client_id}",
                  style="danger",
              ),
          ],
      ]
  )


async def get_pay_ctx(user_id: int, state: FSMContext) -> dict:
  data = await state.get_data()
  bill = PENDING_BILLS.get(user_id) or {}
  locked = LOCKED_AMOUNTS.get(user_id) or {}
  journey = CLIENT_JOURNEY.get(user_id) or {}

  raw_price = data.get("total_price")
  if raw_price is None or (
      float(raw_price) <= 0 and (bill.get("total_price") or locked.get("total_price"))
  ):
    raw_price = bill.get("total_price") or locked.get("total_price") or journey.get("price") or 60

  price = float(raw_price)
  service = (
      data.get("service_name")
      or bill.get("service_name")
      or locked.get("service_name")
      or "Особый заказ"
  )
  target = (
      data.get("target_username")
      or bill.get("target_username")
      or locked.get("target_username")
      or "По счёту"
  )
  if price > 0:
    await state.update_data(total_price=price, service_name=service, target_username=target)
  return {
      "total_price": price,
      "service_name": service,
      "target_username": target,
      "invoice_id": data.get("invoice_id"),
  }


async def lock_amount(
    user_id: int, total_price: float, service_name: str | None = None, target: str | None = None
):
  uid = int(user_id)
  prev = LOCKED_AMOUNTS.get(uid) or {}
  entry = {
      "service_name": service_name or prev.get("service_name") or "Особый заказ",
      "total_price": float(total_price) if total_price > 0 else float(prev.get("total_price") or 0),
      "base_price": float(total_price) if total_price > 0 else float(prev.get("base_price") or 0),
      "target_username": target or prev.get("target_username") or "По счёту",
  }
  LOCKED_AMOUNTS[uid] = entry
  PENDING_BILLS[uid] = dict(entry)
  asyncio.create_task(save_bill_db(uid, entry))


# === ЭКРАНЫ КЛИЕНТА ===
async def show_main(event: Message | CallbackQuery, state: FSMContext):
  await state.clear()
  if event.from_user and event.from_user.id not in KNOWN_USERS:
    KNOWN_USERS[event.from_user.id] = datetime.datetime.now()
  text = (
      f"{ICO_BRAND} <b>ARENA SHOP</b>\n"
      "<i>Конфиденциально · Быстро · 24/7</i>\n\n"
      "Выберите нужный раздел:"
  )
  await render_step(event, state, "main.jpg", text, kb_main())


async def show_catalog(event: Message | CallbackQuery, state: FSMContext):
  uid = event.from_user.id
  task = ABANDONED_TASKS.pop(uid, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_reminder_db(uid))
  await track_step(event.from_user, "catalog")
  await state.set_state(OrderForm.service)
  text = f"{fmt_step(1, 4, 'Каталог')}<b>Услуги</b>\nВыберите позицию:"
  await render_step(event, state, "catalog.jpg", text, kb_catalog())


async def show_target_step(event: Message | CallbackQuery, state: FSMContext):
  data = await state.get_data()
  locked = LOCKED_AMOUNTS.get(event.from_user.id) or {}
  price = data.get("total_price") or locked.get("total_price") or 0
  service = data.get("service_name") or locked.get("service_name") or "Услуга"
  await state.set_state(OrderForm.target_username)

  back_kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Назад", callback_data="back_to_catalog", style="danger")]
      ]
  )
  if not price:
    saved = f"\n<i>Ранее:</i> <code>{data['special_task']}</code>" if data.get("special_task") else ""
    text = (
        f"{fmt_step(2, 3, 'Задача')}<b>{service}</b>\n\n"
        f"Опишите задачу одним сообщением:{saved}"
    )
    await render_step(event, state, "target_data.jpg", text, back_kb)
    return

  link_only = {"снос сайта", "снос tg канала или бота", "ddos-атака сайта"}
  prompt = (
      "Отправьте ссылку на ресурс:"
      if service.lower() in link_only
      else "Отправьте @username или ссылку на цель:"
  )
  saved = f"\n<i>Ранее:</i> <code>{data['target_username']}</code>" if data.get("target_username") else ""
  text = (
      f"{fmt_step(2, 4, 'Цель')}<b>{service}</b> · <b>{fmt_price(price)}$</b>\n\n"
      f"{prompt}{saved}"
  )
  await render_step(event, state, "target_data.jpg", text, back_kb)


async def show_summary(event: Message | CallbackQuery, state: FSMContext):
  ctx = await get_pay_ctx(event.from_user.id, state)
  text = (
      f"{fmt_step(3, 4, 'Сводка')}<b>Сводка заказа</b>\n\n"
      f"▸ Услуга: <b>{ctx['service_name']}</b>\n"
      f"▸ Цель: <code>{ctx['target_username']}</code>\n"
      f"▸ К оплате: <b>{fmt_price(ctx['total_price'])}$</b>"
  )
  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Перейти к оплате", callback_data="go_to_payment", style="primary")],
          [InlineKeyboardButton(text="Назад", callback_data="back_to_target", style="danger")],
      ]
  )
  await render_step(event, state, "summary.jpg", text, kb)


async def show_payment_menu(event: Message | CallbackQuery, state: FSMContext):
  uid = event.from_user.id
  ctx = await get_pay_ctx(uid, state)
  await lock_amount(uid, ctx["total_price"], ctx["service_name"], ctx["target_username"])
  await track_step(
      event.from_user,
      "payment_menu",
      service_name=ctx["service_name"],
      price=ctx["total_price"],
      target=ctx["target_username"],
      unpaid=True,
  )

  old = ABANDONED_TASKS.pop(uid, None)
  if old:
    old.cancel()
  remind_at = datetime.datetime.now() + datetime.timedelta(minutes=20)
  asyncio.create_task(save_reminder_db(uid, remind_at))
  ABANDONED_TASKS[uid] = asyncio.create_task(abandoned_reminder_worker(event.bot, uid, 1200.0))

  text = (
      f"{fmt_step(4, 4, 'Оплата')}<b>Оплата заказа</b>\n\n"
      f"▸ Услуга: <b>{ctx['service_name']}</b>\n"
      f"▸ Сумма: <b>{fmt_price(ctx['total_price'])}$</b>\n\n"
      "Выберите способ оплаты:"
  )
  await render_step(event, state, "payment.jpg", text, kb_payment())


# === MIDDLEWARE ===
@router.message.middleware()
async def mw_msg_ban(handler, event, data):
  if event.from_user:
    if is_admin(event.from_user.id) and (event.text or "").strip().startswith("/unban"):
      return await handler(event, data)
    if is_banned_fast(event.from_user.id, event.from_user.username):
      return
  return await handler(event, data)


@router.callback_query.middleware()
async def mw_cb_ban(handler, event, data):
  if event.from_user and is_banned_fast(event.from_user.id, event.from_user.username):
    return
  return await handler(event, data)


# === КОМАНДЫ И НАВИГАЦИЯ КЛИЕНТА ===
@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
  await save_user(message.from_user)
  await show_main(message, state)


@router.message(Command("restart"))
async def cmd_restart(message: Message, state: FSMContext):
  await show_main(message, state)


@router.message(Command("order"))
async def cmd_order(message: Message, state: FSMContext):
  await save_user(message.from_user)
  await show_catalog(message, state)


@router.message(Command("my_orders"))
async def cmd_my_orders(message: Message, state: FSMContext):
  await save_user(message.from_user)
  orders = await get_user_orders(message.from_user.id)
  if not orders:
    text = "<b>Мои заказы</b>\n\nЗаказов пока нет."
  else:
    lines = ["<b>Мои заказы</b>\n"]
    for o in orders[:10]:
      lines.append(
          f"#{o['id']} · <b>{o['service_name']}</b> · <b>{fmt_price(o['total_price'])}$</b>\n"
          f"<i>{o['status']} · {o['created_at']}</i>\n"
      )
    text = "\n".join(lines)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(message, state, "my_orders.jpg", text, kb)


@router.message(Command("reputation"))
async def cmd_reputation(message: Message, state: FSMContext):
  await save_user(message.from_user)
  days = max(0, (datetime.date.today() - REPUTATION_ANCHOR).days)
  done = 7248 + days * 256
  active = random.randint(110, 200)
  today_cnt = random.randint(245, 315)
  text = (
      "<b>Гарантии и показатели</b>\n\n"
      f"▸ Выполнено задач: <b>{done:,}</b>\n"
      f"▸ В работе сейчас: <b>{active}</b>\n"
      f"▸ Заявок за сутки: <b>{today_cnt}</b>\n\n"
      "<i>Полная конфиденциальность данных.</i>"
  )
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(message, state, "reputation.jpg", text, kb)


@router.callback_query(F.data == "back_home")
async def cb_back_home(callback: CallbackQuery, state: FSMContext):
  uid = callback.from_user.id
  task = ABANDONED_TASKS.pop(uid, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_reminder_db(uid))
  await show_main(callback, state)


@router.callback_query(F.data.in_(["catalog_services", "start_order", "back_to_catalog"]))
async def cb_catalog(callback: CallbackQuery, state: FSMContext):
  await show_catalog(callback, state)


@router.callback_query(F.data == "back_to_target")
async def cb_back_target(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  if not data.get("total_price") and data.get("special_task"):
    await state.set_state(OrderForm.special_link)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Назад", callback_data="back_to_target_reset", style="danger")]
        ]
    )
    await render_step(
        callback, state, "target_data.jpg", "Отправьте ссылку на цель:", kb
    )
    return
  await show_target_step(callback, state)


@router.callback_query(F.data == "back_to_target_reset")
async def cb_back_target_reset(callback: CallbackQuery, state: FSMContext):
  await show_target_step(callback, state)


@router.callback_query(F.data == "back_from_payment")
async def cb_back_from_payment(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  if data.get("service_name") and data.get("target_username"):
    await show_summary(callback, state)
    return
  await show_catalog(callback, state)


@router.callback_query(F.data == "back_to_payment_step")
async def cb_back_to_payment(callback: CallbackQuery, state: FSMContext):
  await show_payment_menu(callback, state)


@router.callback_query(F.data == "about_service")
async def cb_about(callback: CallbackQuery, state: FSMContext):
  days = max(0, (datetime.date.today() - REPUTATION_ANCHOR).days)
  done = 7248 + days * 256
  text = (
      "<b>Гарантии и показатели</b>\n\n"
      f"▸ Выполнено задач: <b>{done:,}</b>\n"
      f"▸ В работе сейчас: <b>{random.randint(110, 200)}</b>\n"
      f"▸ Заявок за сутки: <b>{random.randint(245, 315)}</b>\n\n"
      "<i>Полная конфиденциальность данных.</i>"
  )
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(callback, state, "reputation.jpg", text, kb)


@router.callback_query(F.data == "my_orders")
async def cb_my_orders(callback: CallbackQuery, state: FSMContext):
  orders = await get_user_orders(callback.from_user.id)
  if not orders:
    text = "<b>Мои заказы</b>\n\nЗаказов пока нет."
  else:
    lines = ["<b>Мои заказы</b>\n"]
    for o in orders[:10]:
      lines.append(
          f"#{o['id']} · <b>{o['service_name']}</b> · <b>{fmt_price(o['total_price'])}$</b>\n"
          f"<i>{o['status']} · {o['created_at']}</i>\n"
      )
    text = "\n".join(lines)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(callback, state, "my_orders.jpg", text, kb)


# === ВЫБОР УСЛУГИ И ЗАПОЛНЕНИЕ ЗАЯВКИ ===
@router.callback_query(OrderForm.service, F.data == "srv_special_order")
async def cb_special_service(callback: CallbackQuery, state: FSMContext):
  name = "Особый заказ"
  await state.update_data(service_name=name, total_price=0)
  await track_step(
      callback.from_user,
      "service_selected",
      service_name=name,
      price=0,
      problem_kind="special",
      unpaid=True,
  )
  await show_target_step(callback, state)


@router.callback_query(OrderForm.service, F.data.startswith("srv_"))
async def cb_select_service(callback: CallbackQuery, state: FSMContext):
  parts = callback.data.split("_")
  price = float(parts[-1])
  code = parts[1]
  service_name = next(
      (n for c, n, _, _ in CATALOG_SERVICES if c == code),
      " ".join(parts[2:-1]).replace("_", " ") or "Услуга",
  )
  await state.update_data(service_name=service_name, total_price=price)
  await lock_amount(callback.from_user.id, price, service_name)
  await track_step(
      callback.from_user,
      "service_selected",
      service_name=service_name,
      price=price,
      unpaid=True,
  )
  await show_target_step(callback, state)


@router.message(OrderForm.target_username, F.text)
async def msg_target(message: Message, state: FSMContext):
  await save_user(message.from_user)
  data = await state.get_data()
  price = data.get("total_price") or 0
  val = message.text.strip()

  if not price:
    await state.update_data(special_task=val)
    await track_step(
        message.from_user,
        "target_entered",
        service_name=data.get("service_name"),
        price=0,
        target=val,
        special_details=val,
        problem_kind="special",
        problem_query=val,
        unpaid=True,
    )
    await state.set_state(OrderForm.special_link)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Назад", callback_data="back_to_target_reset", style="danger")]
        ]
    )
    await render_step(
        message,
        state,
        "target_data.jpg",
        f"{fmt_step(3, 3, 'Ссылка')}Отправьте ссылку на цель:",
        kb,
    )
    return

  await state.update_data(target_username=val)
  await lock_amount(message.from_user.id, float(price), data.get("service_name"), val)
  await track_step(
      message.from_user,
      "summary",
      service_name=data.get("service_name"),
      price=float(price),
      target=val,
      unpaid=True,
  )
  await show_summary(message, state)


@router.message(OrderForm.special_link, F.text)
async def msg_special_link(message: Message, state: FSMContext):
  await save_user(message.from_user)
  link = message.text.strip()
  await state.update_data(special_link=link)
  data = await state.get_data()
  task = data.get("special_task", "")
  await track_step(
      message.from_user,
      "target_entered",
      service_name="Особый заказ",
      price=0,
      target=link,
      special_details=f"{task} | {link}",
      problem_kind="special",
      problem_query=task or link,
      unpaid=True,
  )
  await state.set_state(OrderForm.special_confirm)
  text = (
      "<b>Подтверждение особого заказа</b>\n\n"
      f"▸ Задача: <b>{task}</b>\n"
      f"▸ Ссылка: <code>{link}</code>"
  )
  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Отправить заявку", callback_data="submit_special_order", style="primary")],
          [InlineKeyboardButton(text="Назад", callback_data="back_to_target", style="danger")],
      ]
  )
  await render_step(message, state, "summary.jpg", text, kb)


@router.callback_query(OrderForm.special_confirm, F.data == "submit_special_order")
async def cb_submit_special(callback: CallbackQuery, state: FSMContext):
  user = callback.from_user
  data = await state.get_data()
  task = data.get("special_task", "—")
  link = data.get("special_link", "—")

  ACTIVE_THREADS[user.id] = {"closed": False, "kind": "special"}
  card = await journey_card(user.id, "Заявка на расчёт")
  staff_msg = (
      f"<b>Особый заказ</b>\n\n"
      f"▸ Задача: <b>{task}</b>\n"
      f"▸ Ссылка: <code>{link}</code>\n\n{card}"
  )
  for uid in staff_ids():
    try:
      await callback.bot.send_message(
          uid, staff_msg, reply_markup=kb_staff_ticket(user.id, "special"), parse_mode="HTML"
      )
    except Exception:
      pass

  await state.clear()
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(
      callback,
      state,
      "main.jpg",
      "<b>Заявка отправлена</b>\n\nМенеджер свяжется с вами для расчёта стоимости.",
      kb,
  )


# === ОПЛАТА: КАРТА, TELEGRAM STARS, CRYPTOBOT ===
@router.callback_query(F.data == "go_to_payment")
async def cb_go_payment(callback: CallbackQuery, state: FSMContext):
  await show_payment_menu(callback, state)


@router.callback_query(F.data == "pay_card")
async def cb_pay_card(callback: CallbackQuery, state: FSMContext):
  ctx = await get_pay_ctx(callback.from_user.id, state)
  await track_step(
      callback.from_user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=ctx["total_price"],
      target=ctx["target_username"],
      unpaid=True,
  )
  text = (
      f"{ICO_CARD} <b>Оплата картой</b>\n\n"
      f"▸ Сумма: <b>{fmt_price(ctx['total_price'])}$</b>\n"
      "Выберите валюту:"
  )
  await render_step(callback, state, "money.jpg", text, kb_currencies())


@router.callback_query(F.data.startswith("card_curr_"))
async def cb_card_currency(callback: CallbackQuery, state: FSMContext):
  code = callback.data.removeprefix("card_curr_").strip().upper()
  if code not in CARD_CURRENCIES:
    return
  symbol, btn_label, curr_name, _ = CARD_CURRENCIES[code]
  user = callback.from_user
  ctx = await get_pay_ctx(user.id, state)
  price_usd = ctx["total_price"]
  _, local_str, _ = await convert_usd(price_usd, code)

  await state.update_data(card_currency=code, card_local_amount=local_str)
  await track_step(
      user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=price_usd,
      target=ctx["target_username"],
      problem_kind="payment",
      problem_query=f"Карта {code}: {local_str}",
      unpaid=True,
  )
  ACTIVE_THREADS[user.id] = {"closed": False, "kind": "payment"}
  CARD_REQUESTS[user.id] = {
      "currency_code": code,
      "symbol": symbol,
      "formatted_amount": local_str,
  }

  client_text = (
      f"{ICO_CARD} <b>Оплата картой · {curr_name}</b>\n\n"
      f"▸ К оплате: <b>{local_str}</b> (<code>{fmt_price(price_usd)}$</code>)\n\n"
      "Запрос реквизитов отправлен. Ожидайте на этом экране до 10 минут."
  )
  client_kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Назад к оплате", callback_data="go_to_payment", style="danger")]
      ]
  )
  await render_step(callback, state, "money.jpg", client_text, client_kb)

  card = await journey_card(user.id, "Запрос реквизитов картой")
  staff_text = (
      f"{ICO_CARD} <b>Запрос реквизитов картой</b>\n\n"
      f"▸ Валюта: <b>{btn_label}</b>\n"
      f"▸ Сумма: <b>{local_str}</b> (<code>{fmt_price(price_usd)}$</code>)\n\n{card}"
  )
  for uid in staff_ids():
    try:
      await callback.bot.send_message(
          uid, staff_text, reply_markup=kb_staff_card(user.id, code), parse_mode="HTML"
      )
    except Exception:
      pass


@router.callback_query(F.data == "pay_stars")
async def cb_pay_stars(callback: CallbackQuery, state: FSMContext):
  ctx = await get_pay_ctx(callback.from_user.id, state)
  stars = calc_stars(ctx["total_price"])
  await track_step(
      callback.from_user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=ctx["total_price"],
      target=ctx["target_username"],
      unpaid=True,
  )
  text = (
      f"{ICO_STARS} <b>Telegram Stars</b>\n\n"
      f"▸ Сумма: <b>{stars} ★</b>\n"
      "Оплатите счёт в форме ниже."
  )
  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Назад", callback_data="go_to_payment", style="danger")]
      ]
  )
  await render_step(callback, state, "money.jpg", text, kb)
  try:
    await callback.bot.send_invoice(
        chat_id=callback.message.chat.id,
        title=ctx["service_name"][:32],
        description=f"{ctx['service_name']} ({fmt_price(ctx['total_price'])}$)",
        payload=f"stars:{callback.from_user.id}:{ctx['total_price']}",
        provider_token="",
        currency="XTR",
        prices=[LabeledPrice(label=ctx["service_name"][:64], amount=stars)],
    )
  except Exception as e:
    logger.error(f"Ошибка Stars invoice: {e}")


@router.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
  await query.answer(ok=True)


async def complete_paid_order(bot: Bot, user, state: FSMContext, method_label: str):
  uid = user.id
  task = ABANDONED_TASKS.pop(uid, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_reminder_db(uid))

  ctx = await get_pay_ctx(uid, state)
  await add_order(
      uid,
      ctx["service_name"],
      ctx["total_price"],
      f"Оплачено ({method_label})",
      f"Цель: {ctx['target_username']}",
  )
  PENDING_BILLS.pop(uid, None)
  LOCKED_AMOUNTS.pop(uid, None)
  CARD_REQUESTS.pop(uid, None)
  asyncio.create_task(delete_bill_db(uid))
  ACTIVE_THREADS[uid] = {"closed": False, "kind": "order"}

  if uid in CLIENT_JOURNEY:
    CLIENT_JOURNEY[uid]["has_unpaid_active"] = False
    CLIENT_JOURNEY[uid]["order_status"] = f"Оплачено ({method_label})"

  card = await journey_card(uid, f"Оплачено ({method_label})")
  for staff_id in staff_ids():
    try:
      await bot.send_message(
          staff_id,
          f"<b>Новая оплата · {method_label}</b>\n\n{card}",
          reply_markup=kb_staff_ticket(uid, "order"),
          parse_mode="HTML",
      )
    except Exception:
      pass

  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="На главную", callback_data="back_home", style="primary")]]
  )
  await state.clear()
  if isinstance(bot, Bot):
    try:
      await bot.send_message(
          uid,
          "<b>Оплата прошла</b>\n\nЗаказ принят в работу.",
          reply_markup=kb,
          parse_mode="HTML",
      )
    except Exception:
      pass


@router.message(F.successful_payment)
async def msg_successful_stars(message: Message, state: FSMContext):
  await complete_paid_order(message.bot, message.from_user, state, "Stars")


async def create_crypto_invoice(amount_usd: float, desc: str) -> tuple[str, int | None]:
  if not CRYPTO_BOT_TOKEN:
    return "", None
  try:
    session = await get_http()
    async with session.post(
        "https://pay.crypt.bot/api/createInvoice",
        json={"asset": "USDT", "amount": str(amount_usd), "description": desc},
        headers={"Crypto-Pay-API-Token": CRYPTO_BOT_TOKEN},
    ) as resp:
      if resp.status == 200:
        data = await resp.json()
        if data.get("ok"):
          res = data["result"]
          return res["pay_url"], res["invoice_id"]
  except Exception as e:
    logger.error(f"CryptoBot createInvoice: {e}")
  return "", None


async def check_crypto_invoice(invoice_id: int | None) -> bool:
  if not CRYPTO_BOT_TOKEN or not invoice_id:
    return True
  try:
    session = await get_http()
    async with session.get(
        "https://pay.crypt.bot/api/getInvoices",
        params={"invoice_ids": str(invoice_id)},
        headers={"Crypto-Pay-API-Token": CRYPTO_BOT_TOKEN},
    ) as resp:
      if resp.status == 200:
        data = await resp.json()
        items = (data.get("result") or {}).get("items") or []
        return bool(items and items[0].get("status") == "paid")
  except Exception as e:
    logger.error(f"CryptoBot getInvoices: {e}")
  return False


@router.callback_query(F.data == "pay_cryptobot")
async def cb_pay_cryptobot(callback: CallbackQuery, state: FSMContext):
  ctx = await get_pay_ctx(callback.from_user.id, state)
  await track_step(
      callback.from_user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=ctx["total_price"],
      target=ctx["target_username"],
      unpaid=True,
  )
  pay_url, inv_id = await create_crypto_invoice(ctx["total_price"], ctx["service_name"])
  if not pay_url:
    await callback.answer("CryptoBot недоступен.", show_alert=True)
    return

  await state.update_data(invoice_id=inv_id)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Оплатить счёт", url=pay_url, style="primary")],
          [
              InlineKeyboardButton(
                  text="Проверить оплату",
                  callback_data="cryptobot_check_success",
                  style="success",
              )
          ],
          [InlineKeyboardButton(text="Назад", callback_data="go_to_payment", style="danger")],
      ]
  )
  text = (
      f"{ICO_CRYPTO} <b>CryptoBot · USDT</b>\n\n"
      f"▸ Сумма: <b>{fmt_price(ctx['total_price'])} USDT</b>\n"
      "После оплаты нажмите проверку."
  )
  await render_step(callback, state, "money.jpg", text, kb)


@router.callback_query(F.data == "cryptobot_check_success")
async def cb_crypto_check(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  if not await check_crypto_invoice(data.get("invoice_id")):
    await callback.answer("Платёж ещё не поступил.", show_alert=True)
    return
  await complete_paid_order(callback.bot, callback.from_user, state, "CryptoBot")


@router.callback_query(F.data == "ask_for_receipt")
async def cb_ask_receipt(callback: CallbackQuery, state: FSMContext):
  await state.set_state(OrderForm.receipt)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Назад", callback_data="go_to_payment", style="danger")]]
  )
  await render_step(
      callback, state, "check.jpg", "Отправьте фото или файл чека следующим сообщением:", kb
  )


@router.message(OrderForm.receipt, F.photo | F.document)
async def msg_receipt(message: Message, state: FSMContext):
  file_id = message.photo[-1].file_id if message.photo else message.document.file_id
  is_photo = bool(message.photo)
  await complete_paid_order(message.bot, message.from_user, state, "Чек")
  for uid in staff_ids():
    try:
      if is_photo:
        await message.bot.send_photo(uid, file_id, caption=f"Чек от {user_badge(message.from_user.id, message.from_user.username)}", parse_mode="HTML")
      else:
        await message.bot.send_document(uid, file_id, caption=f"Чек от {user_badge(message.from_user.id, message.from_user.username)}", parse_mode="HTML")
    except Exception:
      pass


# === ПОДДЕРЖКА И ПЕРЕПИСКА ===
@router.callback_query(F.data == "contact_admin")
async def cb_support(callback: CallbackQuery, state: FSMContext):
  await state.set_state(SupportForm.reason)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Отмена", callback_data="back_home", style="danger")]]
  )
  await render_step(callback, state, "support.jpg", "<b>Поддержка</b>\n\nОпишите вопрос:", kb)


@router.message(SupportForm.reason, F.text)
async def msg_support_reason(message: Message, state: FSMContext):
  await save_user(message.from_user)
  await state.update_data(reason=message.text.strip())
  await state.set_state(SupportForm.photo)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Пропустить", callback_data="skip_support_photo", style="primary")],
          [InlineKeyboardButton(text="Назад", callback_data="contact_admin", style="danger")],
      ]
  )
  await render_step(message, state, "support.jpg", "Прикрепите фото или нажмите «Пропустить»:", kb)


async def send_support_ticket(bot: Bot, user, reason: str, photo_id: str | None = None):
  if is_banned_fast(user.id, user.username):
    return
  ACTIVE_THREADS[user.id] = {"closed": False, "kind": "support"}
  card = await journey_card(user.id, "Обращение в поддержку")
  msg_text = f"<b>Поддержка</b>\n\n▸ Вопрос: {reason}\n\n{card}"
  for uid in staff_ids():
    try:
      if photo_id:
        await bot.send_photo(
            uid, photo_id, caption=msg_text, reply_markup=kb_staff_ticket(user.id, "support"), parse_mode="HTML"
        )
      else:
        await bot.send_message(
            uid, msg_text, reply_markup=kb_staff_ticket(user.id, "support"), parse_mode="HTML"
        )
    except Exception:
      pass


@router.message(SupportForm.photo, F.photo | F.text)
async def msg_support_photo(message: Message, state: FSMContext):
  data = await state.get_data()
  reason = data.get("reason") or (message.text.strip() if message.text else "Без текста")
  photo_id = message.photo[-1].file_id if message.photo else None
  await send_support_ticket(message.bot, message.from_user, reason, photo_id)
  await state.clear()
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", "Обращение отправлено.", kb)


@router.callback_query(SupportForm.photo, F.data == "skip_support_photo")
async def cb_skip_photo(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  await send_support_ticket(callback.bot, callback.from_user, data.get("reason") or "Без текста", None)
  await state.clear()
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(callback, state, "main.jpg", "Обращение отправлено.", kb)


@router.callback_query(F.data.startswith("client_reply_mgr_"))
async def cb_client_reply(callback: CallbackQuery, state: FSMContext):
  cid = int(callback.data.split("_")[-1])
  if callback.from_user.id != cid:
    return
  if not ACTIVE_THREADS.get(cid) or ACTIVE_THREADS[cid].get("closed"):
    await callback.answer("Диалог закрыт.", show_alert=True)
    return
  await callback.answer()
  await state.set_state(ClientReplyForm.waiting_reply)
  await state.update_data(reply_thread_client_id=cid)
  await callback.message.reply("Напишите сообщение (можно с фото):")


@router.message(ClientReplyForm.waiting_reply, F.text | F.photo)
async def msg_client_reply(message: Message, state: FSMContext):
  cid = message.from_user.id
  thread = ACTIVE_THREADS.get(cid)
  if not thread or thread.get("closed"):
    await state.clear()
    return
  kind = thread.get("kind", "order")
  body = (message.caption or message.text or "[Фото]").strip()
  card = await journey_card(cid)
  out = f"<b>Ответ клиента</b> · {user_badge(cid, message.from_user.username)}\n▸ {body}\n\n{card}"
  for uid in staff_ids():
    try:
      if message.photo:
        await message.bot.send_photo(
            uid, message.photo[-1].file_id, caption=out, reply_markup=kb_staff_ticket(cid, kind), parse_mode="HTML"
        )
      else:
        await message.bot.send_message(
            uid, out, reply_markup=kb_staff_ticket(cid, kind), parse_mode="HTML"
        )
    except Exception:
      pass
  await state.clear()
  await message.reply("Отправлено.")


@router.callback_query(F.data.startswith("client_close_thr_"))
async def cb_client_close(callback: CallbackQuery, state: FSMContext):
  cid = int(callback.data.split("_")[-1])
  if callback.from_user.id != cid:
    return
  ACTIVE_THREADS.pop(cid, None)
  await callback.answer("Закрыто.")
  await show_main(callback, state)


# === КОМАНДЫ И ДЕЙСТВИЯ ПЕРСОНАЛА ===
@router.callback_query(F.data == "staff_cancel_input")
async def cb_staff_cancel(callback: CallbackQuery, state: FSMContext):
  if not is_staff(callback.from_user.id):
    return
  await state.clear()
  await callback.answer("Отменено.")
  try:
    await callback.message.edit_text("Отменено.")
  except Exception:
    pass


def cancel_kb() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="Отмена", callback_data="staff_cancel_input", style="danger")]]
  )


async def issue_bill(
    bot: Bot, staff_uid: int, target_uid: int, service: str, amount: float, note: str | None = None
) -> tuple[bool, str]:
  if is_pure_manager(staff_uid):
    err = check_manager_text(service) or (check_manager_text(note) if note else None)
    if err:
      return False, f"Запрещено: {err}."

  entry = {
      "service_name": service or "Особый заказ",
      "total_price": float(amount),
      "base_price": float(amount),
      "target_username": (CLIENT_JOURNEY.get(target_uid) or {}).get("target") or "По счёту",
  }
  PENDING_BILLS[target_uid] = dict(entry)
  LOCKED_AMOUNTS[target_uid] = dict(entry)
  asyncio.create_task(save_bill_db(target_uid, entry))
  ACTIVE_THREADS[target_uid] = {"closed": False, "kind": "order"}

  parts = []
  if note:
    parts.append(f"{note}\n")
  parts.append(
      f"<b>Счёт на оплату</b>\n\n"
      f"▸ Услуга: <b>{entry['service_name']}</b>\n"
      f"▸ Сумма: <b>{fmt_price(amount)}$</b>"
  )
  rows = list(kb_payment().inline_keyboard) + list(kb_client_thread(target_uid).inline_keyboard)
  await bot.send_message(
      target_uid,
      "\n".join(parts),
      reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
      parse_mode="HTML",
  )
  return True, f"Счёт на <b>{entry['service_name']}</b> (<b>{fmt_price(amount)}$</b>) отправлен <code>{target_uid}</code>."


@router.message(Command("bill"))
async def cmd_bill(message: Message):
  if not is_staff(message.from_user.id):
    return
  parts = (message.text or "").split(maxsplit=1)
  if len(parts) < 2:
    await message.reply("Формат: <code>/bill @user Услуга 100$</code>", parse_mode="HTML")
    return
  tokens = parts[1].strip().split()
  if len(tokens) < 2:
    return
  uid = resolve_user(tokens[0])
  if not uid or is_banned_fast(uid):
    await message.reply("Пользователь не найден или заблокирован.")
    return
  try:
    amount = float(tokens[-1].rstrip("$").replace(",", "."))
  except ValueError:
    await message.reply("Неверная сумма.")
    return
  service = " ".join(tokens[1:-1]).strip() or "Особый заказ"
  ok, res = await issue_bill(message.bot, message.from_user.id, uid, service, amount)
  await message.reply(res, parse_mode="HTML")


@router.message(Command("send"))
async def cmd_send(message: Message):
  if not is_staff(message.from_user.id):
    return
  parts = (message.text or "").split(maxsplit=2)
  if len(parts) < 3:
    await message.reply("Формат: <code>/send @user Текст</code>", parse_mode="HTML")
    return
  uid = resolve_user(parts[1])
  txt = parts[2].strip()
  if not uid or is_banned_fast(uid):
    await message.reply("Пользователь не найден или заблокирован.")
    return
  if is_pure_manager(message.from_user.id) and (err := check_manager_text(txt)):
    await message.reply(f"Запрещено: {err}.")
    return
  ACTIVE_THREADS[uid] = {"closed": False, "kind": "order"}
  await message.bot.send_message(
      uid, f"<b>Сообщение менеджера</b>\n\n{txt}", reply_markup=kb_client_thread(uid), parse_mode="HTML"
  )
  await message.reply(f"Отправлено <code>{uid}</code>.", parse_mode="HTML")


@router.message(Command("roll"))
async def cmd_roll(message: Message):
  if not is_staff(message.from_user.id):
    return
  lines = ["<b>Воронка клиентов</b>\n"]
  for uid, j in list(CLIENT_JOURNEY.items())[:25]:
    if is_banned_fast(uid):
      continue
    lines.append(
        f"▸ {user_badge(uid, j.get('username'))} · <b>{j.get('step_label')}</b> · "
        f"<b>{j.get('service_name')}</b> ({fmt_price(j.get('price', 0))}$)"
    )
  await message.reply("\n".join(lines) if len(lines) > 1 else "Пусто.", parse_mode="HTML")


@router.message(Command("aid"))
async def cmd_aid(message: Message):
  if not is_staff(message.from_user.id):
    return
  lines = ["<b>Особые заказы и обращения</b>\n"]
  for uid, j in CLIENT_JOURNEY.items():
    if is_banned_fast(uid):
      continue
    if j.get("problem_kind") in {"special", "payment", "support"} or "особый" in (
        j.get("service_name") or ""
    ).lower():
      lines.append(
          f"▸ {user_badge(uid, j.get('username'))} · <b>{j.get('problem_kind') or 'special'}</b> · "
          f"<i>{j.get('problem_query') or j.get('special_details') or '—'}</i>"
      )
  await message.reply("\n".join(lines) if len(lines) > 1 else "Нет активных.", parse_mode="HTML")


@router.message(Command("list"))
async def cmd_list(message: Message):
  if not is_admin(message.from_user.id):
    return
  u, p, b = await get_stats()
  await message.reply(
      f"<b>Статистика</b>\n\n▸ Пользователей: <b>{u}</b>\n▸ Оплаченных: <b>{p}</b>\n▸ В бане: <b>{b}</b>",
      parse_mode="HTML",
  )


@router.message(Command("ban"))
async def cmd_ban(message: Message):
  if not is_admin(message.from_user.id):
    return
  parts = (message.text or "").split(maxsplit=1)
  if len(parts) < 2 or not (uid := resolve_user(parts[1])):
    await message.reply("Формат: <code>/ban @user или ID</code>", parse_mode="HTML")
    return
  await ban_user(uid)
  await purge_user(message.bot, uid)
  await message.reply(f"Заблокирован: <code>{uid}</code>.", parse_mode="HTML")


@router.message(Command("unban"))
async def cmd_unban(message: Message):
  if not is_admin(message.from_user.id):
    return
  parts = (message.text or "").split(maxsplit=1)
  if len(parts) < 2 or not (uid := resolve_user(parts[1])):
    await message.reply("Формат: <code>/unban @user или ID</code>", parse_mode="HTML")
    return
  await unban_user(uid)
  await message.reply(f"Разблокирован: <code>{uid}</code>.", parse_mode="HTML")


@router.message(Command("work"))
async def cmd_work(message: Message):
  if not is_staff(message.from_user.id):
    return
  parts = (message.text or "").split(maxsplit=1)
  if len(parts) < 2 or not (uid := resolve_user(parts[1])):
    return
  cnt, _ = await set_orders_status(uid, "В работе")
  if cnt > 0 and not is_banned_fast(uid):
    await message.bot.send_message(uid, "Ваш заказ переведён в статус <b>В работе</b>.", parse_mode="HTML")
  await message.reply(f"Обновлено заказов: {cnt}.")


@router.message(Command("preheat_banners"))
async def cmd_preheat(message: Message):
  if not is_admin(message.from_user.id):
    return
  force = "force" in (message.text or "").lower()
  stats = await preheat_banners(message.bot, message.from_user.id, force=force)
  await message.reply(
      f"Баннеры в кэше: <b>{stats['cached']}/{stats['total']}</b>", parse_mode="HTML"
  )


@router.callback_query(F.data.startswith("staff_ans_ticket_"))
async def cb_staff_ans(callback: CallbackQuery, state: FSMContext):
  if not is_staff(callback.from_user.id):
    return
  parts = callback.data.split("_")
  await callback.answer()
  await state.set_state(StaffReplyForm.waiting_reply)
  await state.update_data(target_client_id=int(parts[4]), ticket_kind=parts[3])
  await callback.message.reply("Введите ответ клиенту:", reply_markup=cancel_kb())


@router.callback_query(F.data.startswith("staff_bill_ticket_"))
async def cb_staff_bill(callback: CallbackQuery, state: FSMContext):
  if not is_staff(callback.from_user.id):
    return
  parts = callback.data.split("_")
  await callback.answer()
  await state.set_state(StaffReplyForm.waiting_bill)
  await state.update_data(target_client_id=int(parts[4]), ticket_kind=parts[3])
  await callback.message.reply("Введите услугу и сумму, например: <code>Особый заказ 150$</code>", reply_markup=cancel_kb(), parse_mode="HTML")


@router.callback_query(F.data.startswith("staff_both_ticket_"))
async def cb_staff_both(callback: CallbackQuery, state: FSMContext):
  if not is_staff(callback.from_user.id):
    return
  parts = callback.data.split("_")
  await callback.answer()
  await state.set_state(StaffReplyForm.waiting_both)
  await state.update_data(target_client_id=int(parts[4]), ticket_kind=parts[3])
  await callback.message.reply(
      "Введите текст и последней строкой услугу + сумму (<code>Особый заказ 150$</code>):",
      reply_markup=cancel_kb(),
      parse_mode="HTML",
  )


@router.callback_query(F.data.startswith("mgr_card_bill_"))
async def cb_mgr_card(callback: CallbackQuery, state: FSMContext):
  if not is_staff(callback.from_user.id):
    return
  raw = callback.data.removeprefix("mgr_card_bill_")
  cid_s, code = raw.rsplit("_", 1)
  cid = int(cid_s)
  sug = (CARD_REQUESTS.get(cid) or {}).get("formatted_amount") or "1000 ₽"
  await callback.answer()
  await state.set_state(StaffReplyForm.waiting_card_bill)
  await state.update_data(target_client_id=cid, card_currency_code=code)
  await callback.message.reply(
      f"Отправьте реквизиты в формате:\n<code>Сумма: {sug}\nБанк: ...\nРеквизиты: ...</code>",
      reply_markup=cancel_kb(),
      parse_mode="HTML",
  )


@router.message(StaffReplyForm.waiting_card_bill, F.text)
async def msg_staff_card_bill(message: Message, state: FSMContext):
  if not is_staff(message.from_user.id):
    return
  data = await state.get_data()
  cid = int(data["target_client_id"])
  lines = [x.strip() for x in message.text.strip().splitlines() if x.strip()]
  if len(lines) < 3:
    await message.reply("Укажите 3 строки: Сумма, Банк, Реквизиты.")
    return
  amt = lines[0].split(":", 1)[-1].strip()
  bank = lines[1].split(":", 1)[-1].strip()
  req = lines[2].split(":", 1)[-1].strip()

  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="Прикрепить чек", callback_data="ask_for_receipt", style="primary")],
          [InlineKeyboardButton(text="Написать менеджеру", callback_data=f"client_reply_mgr_{cid}", style="primary")],
      ]
  )
  await message.bot.send_message(
      cid,
      f"{ICO_CARD} <b>Реквизиты для оплаты</b>\n\n"
      f"▸ Сумма: <b>{amt}</b>\n"
      f"▸ Банк: <b>{bank}</b>\n"
      f"▸ Реквизиты: <code>{req}</code>\n\n"
      "<i>Перевод в течение 10 минут, затем прикрепите чек.</i>",
      reply_markup=kb,
      parse_mode="HTML",
  )
  await state.clear()
  await message.reply("Реквизиты отправлены.")


@router.message(StaffReplyForm.waiting_reply, F.text)
async def msg_staff_reply(message: Message, state: FSMContext):
  if not is_staff(message.from_user.id):
    return
  data = await state.get_data()
  cid = int(data["target_client_id"])
  txt = message.text.strip()
  if is_pure_manager(message.from_user.id) and (err := check_manager_text(txt)):
    await message.reply(f"Запрещено: {err}.")
    return
  ACTIVE_THREADS[cid] = {"closed": False, "kind": data.get("ticket_kind", "order")}
  await message.bot.send_message(
      cid, f"<b>Ответ специалиста</b>\n\n{txt}", reply_markup=kb_client_thread(cid), parse_mode="HTML"
  )
  await state.clear()
  await message.reply("Отправлено.")


@router.message(StaffReplyForm.waiting_bill, F.text)
async def msg_staff_bill(message: Message, state: FSMContext):
  if not is_staff(message.from_user.id):
    return
  data = await state.get_data()
  cid = int(data["target_client_id"])
  parts = message.text.strip().split()
  try:
    amount = float(parts[-1].rstrip("$").replace(",", "."))
  except ValueError:
    await message.reply("Неверная сумма.")
    return
  service = " ".join(parts[:-1]).strip() or "Особый заказ"
  ok, res = await issue_bill(message.bot, message.from_user.id, cid, service, amount)
  if ok:
    await state.clear()
  await message.reply(res, parse_mode="HTML")


@router.message(StaffReplyForm.waiting_both, F.text)
async def msg_staff_both(message: Message, state: FSMContext):
  if not is_staff(message.from_user.id):
    return
  data = await state.get_data()
  cid = int(data["target_client_id"])
  lines = [x.strip() for x in message.text.strip().splitlines() if x.strip()]
  parts = lines[-1].split()
  try:
    amount = float(parts[-1].rstrip("$").replace(",", "."))
  except ValueError:
    await message.reply("В последней строке укажите сумму, например: <code>Особый заказ 150$</code>", parse_mode="HTML")
    return
  service = " ".join(parts[:-1]).strip() or "Особый заказ"
  note = "\n".join(lines[:-1]).strip() or None
  ok, res = await issue_bill(message.bot, message.from_user.id, cid, service, amount, note=note)
  if ok:
    await state.clear()
  await message.reply(res, parse_mode="HTML")


@router.callback_query(F.data.startswith("staff_set_work_"))
async def cb_staff_work(callback: CallbackQuery):
  if not is_staff(callback.from_user.id):
    return
  cid = int(callback.data.split("_")[-1])
  cnt, _ = await set_orders_status(cid, "В работе")
  if cnt > 0 and not is_banned_fast(cid):
    await callback.bot.send_message(cid, "Ваш заказ переведён в статус <b>В работе</b>.", parse_mode="HTML")
  await callback.answer("Статус: В работе")


@router.callback_query(F.data.startswith("staff_set_done_"))
async def cb_staff_done(callback: CallbackQuery):
  if not is_staff(callback.from_user.id):
    return
  cid = int(callback.data.split("_")[-1])
  cnt, _ = await set_orders_status(cid, "Выполнен")
  if cnt > 0 and not is_banned_fast(cid):
    await callback.bot.send_message(cid, "Ваш заказ выполнен. Спасибо за обращение.", parse_mode="HTML")
  await callback.answer("Статус: Выполнен")


@router.callback_query(F.data.startswith("staff_close_ticket_"))
async def cb_staff_close(callback: CallbackQuery, state: FSMContext):
  if not is_staff(callback.from_user.id):
    return
  cid = int(callback.data.split("_")[-1])
  await state.clear()
  PENDING_BILLS.pop(cid, None)
  CARD_REQUESTS.pop(cid, None)
  ACTIVE_THREADS.pop(cid, None)
  asyncio.create_task(delete_bill_db(cid))
  await callback.answer("Закрыто")
  try:
    await callback.message.edit_reply_markup(reply_markup=None)
  except Exception:
    pass


# === ФОНОВЫЕ ЗАДАЧИ И ЗАПУСК ===
async def abandoned_reminder_worker(bot: Bot, user_id: int, delay: float = 1200.0):
  try:
    if delay > 0:
      await asyncio.sleep(delay)
    if is_banned_fast(user_id):
      return
    has_unpaid = user_id in PENDING_BILLS or bool(
        (CLIENT_JOURNEY.get(user_id) or {}).get("has_unpaid_active")
    )
    if not has_unpaid:
      return
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Вернуться к оплате", callback_data="back_to_payment_step", style="primary")],
            [InlineKeyboardButton(text="Поддержка", callback_data="contact_admin", style="danger")],
        ]
    )
    await bot.send_message(
        user_id,
        "<b>Заказ ждёт оплаты</b>\n\nВы остановились на шаге оплаты.",
        reply_markup=kb,
        parse_mode="HTML",
    )
  except asyncio.CancelledError:
    pass
  finally:
    ABANDONED_TASKS.pop(user_id, None)
    await delete_reminder_db(user_id)


async def broadcast_worker(bot: Bot):
  months = [
      "", "января", "февраля", "марта", "апреля", "мая", "июня",
      "июля", "августа", "сентября", "октября", "ноября", "декабря",
  ]
  while True:
    await asyncio.sleep(3600)
    now = datetime.datetime.now()
    target_date = datetime.date.today() + datetime.timedelta(days=3)
    for uid, last_seen in list(KNOWN_USERS.items()):
      if is_banned_fast(uid):
        continue
      ref = LAST_BROADCAST.get(uid) or last_seen
      if ref and (now - ref).total_seconds() >= 48 * 3600:
        try:
          kb = InlineKeyboardMarkup(
              inline_keyboard=[
                  [InlineKeyboardButton(text="Оформить заказ", callback_data="catalog_services", style="primary")],
                  [InlineKeyboardButton(text="На главную", callback_data="back_home", style="danger")],
              ]
          )
          await bot.send_message(
              uid,
              f"<b>Специальное предложение</b>\n\nСкидка <b>-20%</b> до <b>{target_date.day} {months[target_date.month]}</b>.",
              reply_markup=kb,
              parse_mode="HTML",
          )
          await save_last_broadcast(uid, now)
          await asyncio.sleep(0.05)
        except Exception:
          pass


async def start_web():
  app = web.Application()
  app.router.add_get("/", lambda req: web.Response(text="OK"))
  runner = web.AppRunner(app)
  await runner.setup()
  port = int(os.getenv("PORT", 10000))
  await web.TCPSite(runner, "0.0.0.0", port).start()


async def main():
  global DP_INSTANCE
  await init_db()
  bot = Bot(token=BOT_TOKEN)
  await load_state(bot=bot)
  dp = Dispatcher()
  DP_INSTANCE = dp
  dp.include_router(router)

  try:
    await bot.set_my_commands([
        BotCommand(command="start", description="Главное меню"),
        BotCommand(command="order", description="Каталог услуг"),
        BotCommand(command="my_orders", description="Мои заказы"),
        BotCommand(command="reputation", description="Гарантии"),
    ])
  except Exception:
    pass

  asyncio.create_task(start_web())
  asyncio.create_task(broadcast_worker(bot))
  if ADMIN_ID:
    asyncio.create_task(preheat_banners(bot, ADMIN_ID))

  try:
    while True:
      try:
        await dp.start_polling(
            bot, allowed_updates=["message", "callback_query", "pre_checkout_query"]
        )
      except Exception as e:
        logger.error(f"Ошибка поллинга: {e}")
        await asyncio.sleep(0.5)
  finally:
    if _HTTP_SESSION and not _HTTP_SESSION.closed:
      await _HTTP_SESSION.close()


if __name__ == "__main__":
  asyncio.run(main())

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
ADMIN_ID_env = os.getenv("ADMIN_ID")
ADMIN_ID = int(ADMIN_ID_env) if ADMIN_ID_env and ADMIN_ID_env.isdigit() else 0
MANAGER_ID_env = os.getenv("MANAGER_ID")
MANAGER_ID = int(MANAGER_ID_env) if MANAGER_ID_env and MANAGER_ID_env.isdigit() else 0
STARS_PAYOUT_USD_RATE = float(os.getenv("STARS_PAYOUT_USD_RATE", "0.0171"))

if not BOT_TOKEN:
  raise ValueError("❌ BOT_TOKEN не найден!")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PG_POOL = None
DP_INSTANCE: Dispatcher | None = None
_HTTP_SESSION: ClientSession | None = None
_BANNER_FILES_CACHE: dict[str, str] | None = None
BANNED_USERS_CACHE: set[int] = set()
_DB_WRITE_LOCK = asyncio.Lock()
_BANNER_PREHEAT_LOCK = asyncio.Lock()

# Поддерживаемые валюты для оплаты картой: (код, символ, название, резервный курс к 1 USD)
CARD_CURRENCIES: dict[str, tuple[str, str, str, float]] = {
    "RUB": ("₽", "РУБ", "Российский рубль", 98.0),
    "UAH": ("грн", "ГРН", "Украинская гривна", 41.5),
    "KZT": ("₸", "ТЕНГЕ", "Казахстанский тенге", 495.0),
    "MDL": ("лей", "ЛЕИ", "Молдавский лей", 17.8),
    "UZS": ("сум", "СУМ", "Узбекский сум", 12850.0),
    "GEL": ("₾", "ЛАРИ", "Грузинский лари", 2.75),
}

_FX_RATES_CACHE: dict[str, float] = {}
_FX_RATES_UPDATED_AT: datetime.datetime | None = None


async def _get_http_session() -> ClientSession:
  global _HTTP_SESSION
  if _HTTP_SESSION is None or _HTTP_SESSION.closed:
    timeout = ClientTimeout(total=4.0, connect=1.5, sock_read=2.5)
    _HTTP_SESSION = ClientSession(timeout=timeout)
  return _HTTP_SESSION


async def _run_db_sync(func, *args, **kwargs):
  return await asyncio.to_thread(func, *args, **kwargs)


async def get_usd_exchange_rates() -> dict[str, float]:
  """Возвращает курсы 1 USD -> валюта (с кэшированием на 15 минут и фолбэком)."""
  global _FX_RATES_CACHE, _FX_RATES_UPDATED_AT
  now = datetime.datetime.now()
  if _FX_RATES_CACHE and _FX_RATES_UPDATED_AT and (now - _FX_RATES_UPDATED_AT).total_seconds() < 900:
    return dict(_FX_RATES_CACHE)

  rates: dict[str, float] = {code: cfg[3] for code, cfg in CARD_CURRENCIES.items()}
  try:
    session = await _get_http_session()
    async with session.get("https://open.er-api.com/v6/latest/USD") as resp:
      if resp.status == 200:
        data = await resp.json()
        api_rates = data.get("rates") or {}
        for code in CARD_CURRENCIES:
          val = api_rates.get(code)
          if isinstance(val, (int, float)) and val > 0:
            rates[code] = float(val)
  except Exception as e:
    logger.warning(f"Не удалось получить актуальные курсы валют, используются резервные: {e}")

  _FX_RATES_CACHE = dict(rates)
  _FX_RATES_UPDATED_AT = now
  return rates


async def convert_usd_to_currency(amount_usd: float, currency_code: str) -> tuple[float, str, str]:
  """Конвертирует сумму из USD в выбранную валюту. Возвращает (сумма, отформатированная_строка, символ)."""
  code = currency_code.strip().upper()
  symbol, _, _, fallback_rate = CARD_CURRENCIES.get(code, ("", code, code, 1.0))
  rates = await get_usd_exchange_rates()
  rate = rates.get(code, fallback_rate)
  converted = float(amount_usd) * float(rate)

  if code in {"UZS", "KZT"}:
    rounded_val = int(round(converted))
    formatted_num = f"{rounded_val:,}".replace(",", " ")
    return float(rounded_val), f"{formatted_num} {symbol}".strip(), symbol

  rounded_val = int(round(converted))
  formatted_num = f"{rounded_val:,}"
  return float(rounded_val), f"{formatted_num} {symbol}".strip(), symbol


def format_step_progress(step: int, total: int, title: str) -> str:
  """Формирует дизайновый прогресс-бар шагов оформления заказа."""
  pct = min(100, max(0, round((step / total) * 100)))
  bar_len = 14
  filled = max(1, round((pct / 100) * bar_len)) if step > 0 else 0
  bar = "▰" * filled + "▱" * (bar_len - filled)
  return (
      f"❖ <b>ЭТАП {step:02d} / {total:02d} · {title.upper()}</b>\n"
      f"<code>{bar}</code> <b>{pct}%</b>\n"
      f"\u00a0\n"
  )


def calculate_stars_for_usd(amount_usd: float) -> int:
  """Рассчитывает количество звёзд так, чтобы чистый вывод равнялся заданной сумме в USD."""
  if amount_usd <= 0:
    return 1
  rate = STARS_PAYOUT_USD_RATE if STARS_PAYOUT_USD_RATE > 0 else 0.0171
  return max(1, math.ceil(float(amount_usd) / rate))


class OrderForm(StatesGroup):
  service = State()
  target_username = State()
  special_link = State()
  special_confirm = State()
  receipt = State()


class SupportForm(StatesGroup):
  reason = State()
  photo = State()


class ClientThreadReplyForm(StatesGroup):
  waiting_reply = State()


class StaffQuickReplyForm(StatesGroup):
  waiting_reply = State()
  waiting_bill = State()
  waiting_reply_and_bill = State()
  waiting_card_bill = State()


# Словари и кэши в памяти (синхронизируются с БД)
KNOWN_USERS = {}
LAST_BROADCAST = {}
USER_MAPPING = {}
ABANDONED_CHECKOUTS = {}
BANNER_CACHE = {}
PENDING_BILLS = {}
LOCKED_ORDER_AMOUNTS = {}
CARD_PAYMENT_REQUESTS = {}

# Активные треды / обращения и отслеживание шагов клиентов
ACTIVE_SEND_THREADS = {}
CLIENT_JOURNEY = {}
CLOSED_TICKETS = set()

STEP_RANK = {
    "catalog": 1,
    "service_selected": 2,
    "target_entered": 3,
    "summary": 4,
    "payment_menu": 5,
    "payment_method_selected": 6,
    "receipt_requested": 7,
}

STEP_LABELS = {
    "catalog": "1. Каталог услуг",
    "service_selected": "2. Выбор услуги / описание задачи",
    "target_entered": "3. Ввод данных цели / ссылки",
    "summary": "4. Сводка заказа",
    "payment_menu": "5. Переход к оплате",
    "payment_method_selected": "6. Выбор способа оплаты / реквизитов",
    "receipt_requested": "7. Ожидание отправки чека",
}

router = Router()


# === ИНИЦИАЛИЗАЦИЯ БД (PostgreSQL с fallback на SQLite) ===
def _init_sqlite_db():
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    cursor = conn.cursor()
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS orders (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              user_id INTEGER,
              service_name TEXT,
              total_price REAL,
              status TEXT,
              created_at TEXT,
              target_info TEXT
          )
      """
    )
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS banned_users (
              user_id INTEGER PRIMARY KEY
          )
      """
    )
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS users (
              user_id BIGINT PRIMARY KEY,
              username TEXT,
              last_seen TEXT,
              last_broadcast TEXT
          )
      """
    )
    cols = [row[1] for row in cursor.execute("PRAGMA table_info(users)").fetchall()]
    if "last_broadcast" not in cols:
      cursor.execute("ALTER TABLE users ADD COLUMN last_broadcast TEXT")

    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS pending_bills (
              user_id BIGINT PRIMARY KEY,
              service_name TEXT,
              total_price REAL,
              target_username TEXT
          )
      """
    )
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS abandoned_reminders (
              user_id BIGINT PRIMARY KEY,
              remind_at TEXT
          )
      """
    )
    conn.commit()


async def init_db():
  global PG_POOL
  await _run_db_sync(_init_sqlite_db)
  if DATABASE_URL and asyncpg:
    try:
      PG_POOL = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=2, max_size=15, command_timeout=10.0)
      async with PG_POOL.acquire() as conn:
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS orders (
                  id SERIAL PRIMARY KEY,
                  user_id BIGINT,
                  service_name TEXT,
                  total_price DOUBLE PRECISION,
                  status TEXT,
                  created_at TEXT,
                  target_info TEXT
              )
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS banned_users (
                  user_id BIGINT PRIMARY KEY
              )
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS users (
                  user_id BIGINT PRIMARY KEY,
                  username TEXT,
                  last_seen TEXT,
                  last_broadcast TEXT
              )
          """
        )
        await conn.execute(
            """
              ALTER TABLE users ADD COLUMN IF NOT EXISTS last_broadcast TEXT
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS pending_bills (
                  user_id BIGINT PRIMARY KEY,
                  service_name TEXT,
                  total_price DOUBLE PRECISION,
                  target_username TEXT
              )
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS abandoned_reminders (
                  user_id BIGINT PRIMARY KEY,
                  remind_at TEXT
              )
          """
        )
      logger.info("✅ PostgreSQL подключена и таблицы инициализированы.")
    except Exception as e:
      logger.error(f"❌ Ошибка подключения к PostgreSQL, используется SQLite: {e}")
      PG_POOL = None


def _register_user_mapping(uid: int, username: str | None):
  uid = int(uid)
  if username:
    clean = username.lstrip("@")
    USER_MAPPING[uid] = clean
    USER_MAPPING[clean.lower()] = uid
  elif uid not in USER_MAPPING:
    USER_MAPPING[uid] = None


def _load_sqlite_state_sync():
  local_mapping = {}
  local_known = {}
  local_last_bcast = {}
  local_bills = {}
  local_banned = set()

  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    for (b_uid,) in cursor.execute("SELECT user_id FROM banned_users").fetchall():
      local_banned.add(int(b_uid))

    for uid, uname, last_seen, last_broadcast in cursor.execute(
        "SELECT user_id, username, last_seen, last_broadcast FROM users"
    ).fetchall():
      uid_int = int(uid)
      if uname:
        clean = uname.lstrip("@")
        local_mapping[uid_int] = clean
        local_mapping[clean.lower()] = uid_int
      elif uid_int not in local_mapping:
        local_mapping[uid_int] = None
      if last_seen:
        try:
          local_known[uid_int] = datetime.datetime.fromisoformat(last_seen)
        except Exception:
          local_known[uid_int] = datetime.datetime.now()
      if last_broadcast:
        try:
          local_last_bcast[uid_int] = datetime.datetime.fromisoformat(last_broadcast)
        except Exception:
          pass

    for (uid,) in cursor.execute("SELECT DISTINCT user_id FROM orders WHERE user_id IS NOT NULL").fetchall():
      uid_int = int(uid)
      if uid_int not in local_mapping:
        local_mapping[uid_int] = None
      if uid_int not in local_known:
        local_known[uid_int] = datetime.datetime.now()

    for uid, sname, price, tuser in cursor.execute(
        "SELECT user_id, service_name, total_price, target_username FROM pending_bills"
    ).fetchall():
      local_bills[int(uid)] = {
          "service_name": sname,
          "total_price": float(price),
          "base_price": float(price),
          "target_username": tuser,
      }

    reminders_data = [
        (int(r[0]), r[1])
        for r in cursor.execute("SELECT user_id, remind_at FROM abandoned_reminders").fetchall()
    ]

  return (
      local_mapping,
      local_known,
      local_last_bcast,
      local_bills,
      reminders_data,
      local_banned,
  )


async def load_persistent_state(bot: Bot | None = None):
  USER_MAPPING.clear()
  KNOWN_USERS.clear()
  LAST_BROADCAST.clear()
  BANNED_USERS_CACHE.clear()

  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      b_rows = await conn.fetch("SELECT user_id FROM banned_users")
      for r in b_rows:
        BANNED_USERS_CACHE.add(int(r["user_id"]))

      u_rows = await conn.fetch("SELECT user_id, username, last_seen, last_broadcast FROM users")
      for r in u_rows:
        uid = int(r["user_id"])
        _register_user_mapping(uid, r["username"])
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

      o_u_rows = await conn.fetch("SELECT DISTINCT user_id FROM orders WHERE user_id IS NOT NULL")
      for r in o_u_rows:
        uid = int(r["user_id"])
        if uid not in USER_MAPPING:
          _register_user_mapping(uid, None)
        if uid not in KNOWN_USERS:
          KNOWN_USERS[uid] = datetime.datetime.now()

      b_rows = await conn.fetch("SELECT user_id, service_name, total_price, target_username FROM pending_bills")
      PENDING_BILLS.clear()
      LOCKED_ORDER_AMOUNTS.clear()
      for r in b_rows:
        uid_int = int(r["user_id"])
        entry = {
            "service_name": r["service_name"],
            "total_price": float(r["total_price"]),
            "base_price": float(r["total_price"]),
            "target_username": r["target_username"],
        }
        PENDING_BILLS[uid_int] = dict(entry)
        LOCKED_ORDER_AMOUNTS[uid_int] = dict(entry)

      rem_rows = await conn.fetch("SELECT user_id, remind_at FROM abandoned_reminders")
      reminders_data = [(int(r["user_id"]), r["remind_at"]) for r in rem_rows]
  else:
    (
        local_mapping,
        local_known,
        local_last_bcast,
        local_bills,
        reminders_data,
        local_banned,
    ) = await _run_db_sync(_load_sqlite_state_sync)
    BANNED_USERS_CACHE.update(local_banned)
    USER_MAPPING.update(local_mapping)
    KNOWN_USERS.update(local_known)
    LAST_BROADCAST.update(local_last_bcast)
    PENDING_BILLS.clear()
    PENDING_BILLS.update(local_bills)
    LOCKED_ORDER_AMOUNTS.clear()
    for uid_int, entry in local_bills.items():
      LOCKED_ORDER_AMOUNTS[uid_int] = dict(entry)

  if bot:
    now = datetime.datetime.now()
    for uid, remind_at_str in reminders_data:
      if _is_banned_fast(uid, USER_MAPPING.get(uid)):
        await delete_abandoned_reminder_db(uid)
        continue
      try:
        remind_at = datetime.datetime.fromisoformat(remind_at_str)
        delay = max(0.0, (remind_at - now).total_seconds())
      except Exception:
        delay = 0.0
      old_task = ABANDONED_CHECKOUTS.pop(uid, None)
      if old_task:
        old_task.cancel()
      ABANDONED_CHECKOUTS[uid] = asyncio.create_task(
          delayed_abandoned_cart_reminder(bot, uid, delay_seconds=delay)
      )


def _save_user_sqlite_sync(user_id: int, clean_username: str | None, now_iso: str):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute(
        """
          INSERT INTO users (user_id, username, last_seen, last_broadcast)
          VALUES (?, ?, ?, NULL)
          ON CONFLICT(user_id) DO UPDATE SET
              username = COALESCE(excluded.username, users.username),
              last_seen = excluded.last_seen
      """,
        (user_id, clean_username, now_iso),
    )
    conn.commit()


async def save_user_to_db(user):
  if not user:
    return
  now_dt = datetime.datetime.now()
  now_iso = now_dt.isoformat()
  KNOWN_USERS[user.id] = now_dt
  clean_username = user.username.lstrip("@") if user.username else None
  _register_user_mapping(user.id, clean_username)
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
          clean_username,
          now_iso,
      )
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_save_user_sqlite_sync, user.id, clean_username, now_iso)


def _save_last_broadcast_sqlite_sync(user_id: int, iso_str: str):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute(
        """
          INSERT INTO users (user_id, username, last_seen, last_broadcast)
          VALUES (?, NULL, ?, ?)
          ON CONFLICT(user_id) DO UPDATE SET
              last_broadcast = excluded.last_broadcast
      """,
        (user_id, iso_str, iso_str),
    )
    conn.commit()


async def save_last_broadcast_db(user_id: int, dt: datetime.datetime):
  LAST_BROADCAST[user_id] = dt
  iso_str = dt.isoformat()
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
            INSERT INTO users (user_id, username, last_seen, last_broadcast)
            VALUES ($1, NULL, $2, $2)
            ON CONFLICT (user_id) DO UPDATE
            SET last_broadcast = EXCLUDED.last_broadcast
        """,
          user_id,
          iso_str,
      )
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_save_last_broadcast_sqlite_sync, user_id, iso_str)


def _save_abandoned_reminder_sqlite_sync(user_id: int, iso_str: str):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute(
        """
          INSERT INTO abandoned_reminders (user_id, remind_at)
          VALUES (?, ?)
          ON CONFLICT(user_id) DO UPDATE SET remind_at = excluded.remind_at
      """,
        (user_id, iso_str),
    )
    conn.commit()


async def save_abandoned_reminder_db(user_id: int, remind_at: datetime.datetime):
  if _is_banned_fast(user_id, USER_MAPPING.get(user_id)):
    return
  iso_str = remind_at.isoformat()
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
            INSERT INTO abandoned_reminders (user_id, remind_at)
            VALUES ($1, $2)
            ON CONFLICT (user_id) DO UPDATE SET remind_at = EXCLUDED.remind_at
        """,
          user_id,
          iso_str,
      )
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_save_abandoned_reminder_sqlite_sync, user_id, iso_str)


def _delete_abandoned_reminder_sqlite_sync(user_id: int):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute("DELETE FROM abandoned_reminders WHERE user_id = ?", (user_id,))
    conn.commit()


async def delete_abandoned_reminder_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM abandoned_reminders WHERE user_id = $1", user_id)
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_delete_abandoned_reminder_sqlite_sync, user_id)


def _add_order_sqlite_sync(
    user_id: int, service_name: str, total_price: float, status: str, date_str: str, target_info: str
):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    cursor.execute(
        """
          INSERT INTO orders (user_id, service_name, total_price, status, created_at, target_info)
          VALUES (?, ?, ?, ?, ?, ?)
      """,
        (user_id, service_name, total_price, status, date_str, target_info),
    )
    conn.commit()
    return cursor.lastrowid


async def add_order_to_db(
    user_id: int, service_name: str, total_price: float, status: str, target_info: str
):
  date_str = datetime.datetime.now().strftime("%d %B")
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      row = await conn.fetchrow(
          """
            INSERT INTO orders (user_id, service_name, total_price, status, created_at, target_info)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id
        """,
          user_id,
          service_name,
          total_price,
          status,
          date_str,
          target_info,
      )
      return row["id"] if row else None
  async with _DB_WRITE_LOCK:
    return await _run_db_sync(
        _add_order_sqlite_sync, user_id, service_name, total_price, status, date_str, target_info
    )


def _set_user_orders_status_sqlite_sync(user_id: int, new_status: str) -> tuple[int, list[str]]:
  service_names: list[str] = []
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    rows = cursor.execute("SELECT service_name FROM orders WHERE user_id = ?", (user_id,)).fetchall()
    for r in rows:
      if r[0] and r[0] not in service_names:
        service_names.append(r[0])
    cursor.execute(
        "UPDATE orders SET status = ? WHERE user_id = ?",
        (new_status, user_id),
    )
    conn.commit()
    return cursor.rowcount, service_names


async def set_user_orders_status_db(user_id: int, new_status: str) -> tuple[int, list[str]]:
  service_names: list[str] = []
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      rows = await conn.fetch("SELECT service_name FROM orders WHERE user_id = $1", user_id)
      for r in rows:
        if r["service_name"] and r["service_name"] not in service_names:
          service_names.append(r["service_name"])
      result = await conn.execute(
          "UPDATE orders SET status = $1 WHERE user_id = $2",
          new_status,
          user_id,
      )
      try:
        cnt = int(result.split()[-1])
      except Exception:
        cnt = len(rows)
      return cnt, service_names
  async with _DB_WRITE_LOCK:
    return await _run_db_sync(_set_user_orders_status_sqlite_sync, user_id, new_status)


async def set_user_orders_in_work_db(user_id: int) -> tuple[int, list[str]]:
  return await set_user_orders_status_db(user_id, "⚙️ В работе")


async def set_user_orders_completed_db(user_id: int) -> tuple[int, list[str]]:
  return await set_user_orders_status_db(user_id, "✅ Выполнен")


def _get_user_orders_sqlite_sync(user_id: int):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    cursor.execute(
        """
          SELECT id, service_name, total_price, status, created_at, target_info 
          FROM orders WHERE user_id = ? ORDER BY id DESC
      """,
        (user_id,),
    )
    rows = cursor.fetchall()
    return [
        {
            "id": row[0],
            "service_name": row[1],
            "total_price": row[2],
            "status": row[3],
            "created_at": row[4],
            "target_info": row[5],
        }
        for row in rows
    ]


async def get_user_orders_from_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      rows = await conn.fetch(
          """
            SELECT id, service_name, total_price, status, created_at, target_info
            FROM orders WHERE user_id = $1 ORDER BY id DESC
        """,
          user_id,
      )
      return [
          {
              "id": r["id"],
              "service_name": r["service_name"],
              "total_price": r["total_price"],
              "status": r["status"],
              "created_at": r["created_at"],
              "target_info": r["target_info"],
          }
          for r in rows
      ]
  return await _run_db_sync(_get_user_orders_sqlite_sync, user_id)


def _get_all_orders_sqlite_sync():
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    rows = cursor.execute(
        """
          SELECT id, user_id, service_name, total_price, status, created_at, target_info
          FROM orders ORDER BY id DESC
      """
    ).fetchall()
    return [
        {
            "id": row[0],
            "user_id": int(row[1]),
            "service_name": row[2],
            "total_price": row[3],
            "status": row[4],
            "created_at": row[5],
            "target_info": row[6],
        }
        for row in rows
    ]


async def get_all_orders_from_db():
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      rows = await conn.fetch(
          """
            SELECT id, user_id, service_name, total_price, status, created_at, target_info
            FROM orders ORDER BY id DESC
        """
      )
      return [
          {
              "id": r["id"],
              "user_id": int(r["user_id"]),
              "service_name": r["service_name"],
              "total_price": r["total_price"],
              "status": r["status"],
              "created_at": r["created_at"],
              "target_info": r["target_info"],
          }
          for r in rows
      ]
  return await _run_db_sync(_get_all_orders_sqlite_sync)


def _get_admin_list_stats_sqlite_sync() -> tuple[int, int, int]:
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    users_row = cursor.execute("SELECT COUNT(*) FROM users").fetchone()
    bans_row = cursor.execute("SELECT COUNT(*) FROM banned_users").fetchone()
    paid_row = cursor.execute(
        """
          SELECT COUNT(*) FROM orders
          WHERE status LIKE '%Оплач%' OR status LIKE '%В работе%' OR status LIKE '%Выполнен%'
      """
    ).fetchone()
    return (
        int(users_row[0] if users_row else 0),
        int(paid_row[0] if paid_row else 0),
        int(bans_row[0] if bans_row else 0),
    )


async def get_admin_list_stats() -> tuple[int, int, int]:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      users_cnt = await conn.fetchval("SELECT COUNT(*) FROM users")
      paid_cnt = await conn.fetchval(
          """
            SELECT COUNT(*) FROM orders
            WHERE status LIKE '%Оплач%' OR status LIKE '%В работе%' OR status LIKE '%Выполнен%'
        """
      )
      bans_cnt = await conn.fetchval("SELECT COUNT(*) FROM banned_users")
      return int(users_cnt or 0), int(paid_cnt or 0), int(bans_cnt or 0)
  return await _run_db_sync(_get_admin_list_stats_sqlite_sync)


def _is_banned_fast(user_id: int, username: str | None = None) -> bool:
  uid = int(user_id)
  if uid in BANNED_USERS_CACHE:
    return True
  if username:
    mapped_id = USER_MAPPING.get(username.lower().lstrip("@"))
    if mapped_id and int(mapped_id) in BANNED_USERS_CACHE:
      return True
  return False


def _is_user_banned_sqlite_sync(target_ids: list[int]) -> bool:
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    cursor = conn.cursor()
    for tid in target_ids:
      cursor.execute("SELECT 1 FROM banned_users WHERE user_id = ?", (tid,))
      if cursor.fetchone() is not None:
        return True
    return False


async def is_user_banned(user_id: int, username: str | None = None) -> bool:
  if _is_banned_fast(user_id, username):
    return True
  target_ids = {int(user_id)}
  if username:
    mapped_id = USER_MAPPING.get(username.lower().lstrip("@"))
    if mapped_id:
      target_ids.add(int(mapped_id))

  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      for tid in target_ids:
        row = await conn.fetchrow("SELECT 1 FROM banned_users WHERE user_id = $1", tid)
        if row is not None:
          BANNED_USERS_CACHE.add(int(tid))
          return True
      return False
  res = await _run_db_sync(_is_user_banned_sqlite_sync, list(target_ids))
  if res:
    for tid in target_ids:
      BANNED_USERS_CACHE.add(int(tid))
  return res


def _ban_user_sqlite_sync(user_id: int):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute("INSERT OR IGNORE INTO banned_users (user_id) VALUES (?)", (user_id,))
    conn.commit()


async def ban_user_in_db(user_id: int):
  user_id = int(user_id)
  BANNED_USERS_CACHE.add(user_id)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("INSERT INTO banned_users (user_id) VALUES ($1) ON CONFLICT DO NOTHING", user_id)
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_ban_user_sqlite_sync, user_id)


def _unban_user_sqlite_sync(user_id: int):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute("DELETE FROM banned_users WHERE user_id = ?", (user_id,))
    conn.commit()


async def unban_user_in_db(user_id: int):
  user_id = int(user_id)
  BANNED_USERS_CACHE.discard(user_id)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM banned_users WHERE user_id = $1", user_id)
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_unban_user_sqlite_sync, user_id)


async def _purge_user_active_processes(bot: Bot, user_id: int):
  """Полное отключение любой обработки пользователя при бане."""
  user_id = int(user_id)
  rem_task = ABANDONED_CHECKOUTS.pop(user_id, None)
  if rem_task:
    rem_task.cancel()
  await delete_abandoned_reminder_db(user_id)

  thread = ACTIVE_SEND_THREADS.pop(user_id, None)
  if thread:
    thread["closed"] = True
    if thread.get("task"):
      thread["task"].cancel()

  PENDING_BILLS.pop(user_id, None)
  LOCKED_ORDER_AMOUNTS.pop(user_id, None)
  CARD_PAYMENT_REQUESTS.pop(user_id, None)
  await delete_pending_bill_db(user_id)

  for key in [k for k in CLOSED_TICKETS if k[0] == user_id]:
    CLOSED_TICKETS.discard(key)
  journey = CLIENT_JOURNEY.get(user_id)
  if journey is not None:
    journey["problem_kind"] = None
    journey["problem_query"] = None
    journey["step"] = "banned"
    journey["step_label"] = "Заблокирован"

  if DP_INSTANCE and bot:
    try:
      fsm_key = StorageKey(bot_id=bot.id, chat_id=user_id, user_id=user_id)
      ctx = FSMContext(storage=DP_INSTANCE.storage, key=fsm_key)
      await ctx.clear()
    except Exception as e:
      logger.warning(f"Не удалось очистить FSM забаненного {user_id}: {e}")


def _save_pending_bill_sqlite_sync(user_id: int, service_name: str, total_price: float, target_username: str):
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
        (user_id, service_name, total_price, target_username),
    )
    conn.commit()


async def save_pending_bill_db(user_id: int, bill: dict):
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
    async with _DB_WRITE_LOCK:
      await _run_db_sync(
          _save_pending_bill_sqlite_sync,
          user_id,
          bill["service_name"],
          bill["total_price"],
          bill["target_username"],
      )


def _delete_pending_bill_sqlite_sync(user_id: int):
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    conn.execute("DELETE FROM pending_bills WHERE user_id = ?", (user_id,))
    conn.commit()


async def delete_pending_bill_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM pending_bills WHERE user_id = $1", user_id)
  else:
    async with _DB_WRITE_LOCK:
      await _run_db_sync(_delete_pending_bill_sqlite_sync, user_id)


async def _lock_order_amount_for_user(
    user_id: int,
    total_price: float | int,
    base_price: float | int | None = None,
    service_name: str | None = None,
    target_username: str | None = None,
):
  """Фиксирует сумму заказа пользователя, чтобы она не сбрасывалась при перезапуске или поддержке."""
  uid = int(user_id)
  amount_val = float(total_price)
  existing = LOCKED_ORDER_AMOUNTS.get(uid) or {}
  locked_entry = {
      "service_name": service_name or existing.get("service_name") or "Особый заказ",
      "total_price": amount_val if amount_val > 0 else float(existing.get("total_price") or amount_val),
      "base_price": float(base_price) if base_price is not None else float(existing.get("base_price") or amount_val),
      "target_username": target_username or existing.get("target_username") or "По счету менеджера",
  }
  if amount_val <= 0 and existing.get("total_price"):
    locked_entry["total_price"] = float(existing["total_price"])
  LOCKED_ORDER_AMOUNTS[uid] = locked_entry
  PENDING_BILLS[uid] = dict(locked_entry)
  asyncio.create_task(save_pending_bill_db(uid, locked_entry))


# === ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ===
def is_admin_authorized(user_id: int) -> bool:
  return bool(ADMIN_ID) and user_id == ADMIN_ID


def is_manager_authorized(user_id: int) -> bool:
  allowed_ids = {uid for uid in (MANAGER_ID, ADMIN_ID) if uid}
  if not allowed_ids:
    return False
  return user_id in allowed_ids


def is_pure_manager(user_id: int) -> bool:
  return bool(MANAGER_ID) and user_id == MANAGER_ID and user_id != ADMIN_ID


def _get_staff_notify_ids() -> list[int]:
  ids = []
  for uid in (ADMIN_ID, MANAGER_ID):
    if uid and uid not in ids:
      ids.append(uid)
  return ids


def _format_user_badge(user_id: int, username: str | None = None) -> str:
  uname = username or USER_MAPPING.get(user_id)
  if uname:
    return f"@{uname.lstrip('@')} (<code>{user_id}</code>)"
  return f"ID: <code>{user_id}</code>"


def _resolve_user_target(raw: str) -> int | None:
  cleaned = raw.strip()
  if not cleaned:
    return None
  if cleaned.isdigit():
    return int(cleaned)
  uname_key = cleaned.lstrip("@").lower()
  mapped = USER_MAPPING.get(uname_key)
  return int(mapped) if mapped else None


def _format_price(amount: float | int) -> str:
  if isinstance(amount, float) and amount.is_integer():
    return str(int(amount))
  return str(amount)


def _cancel_button_keyboard(callback_data: str = "staff_cancel_input") -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="❌ Отмена", callback_data=callback_data, style="danger")]]
  )


def _staff_commands_cheat_sheet() -> str:
  return (
      "📌 <b>Шпаргалка по ручным командам (запасной вариант):</b>\n"
      "• Сообщение: <code>/send &lt;ID или @ник&gt; &lt;текст&gt;</code>\n"
      "• Счёт: <code>/bill &lt;ID или @ник&gt; &lt;услуга&gt; &lt;сумма$&gt;</code>\n"
      "• Воронка: <code>/roll</code> | Проблемные: <code>/aid</code>"
  )


# === ПРОВЕРКА ЗАПРЕЩЁННЫХ РЕКВИЗИТОВ И ССЫЛОК ДЛЯ МЕНЕДЖЕРА ===
_WALLET_PATTERNS = [
    r"\bT[1-9A-HJ-NP-Za-km-z]{33}\b",
    r"\b0x[a-fA-F0-9]{40}\b",
    r"\b(?:UQ|EQ|kQ|0Q)[A-Za-z0-9_-]{46}\b",
    r"\b(?:bc1|[13])[a-zA-HJ-NP-Z0-9]{25,62}\b",
    r"\b[LM3][a-km-zA-HJ-NP-Z1-9]{26,33}\b",
    r"\b[1-9A-HJ-NP-Za-km-z]{32,44}\b",
]
_CARD_PATTERN = re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)")
_PHONE_PATTERN = re.compile(r"(?<!\w)(?:\+?\d[\d\s().-]{7,16}\d)(?!\w)")
_LINK_PATTERN = re.compile(
    r"(?:https?://|www\.|t\.me/|telegram\.me/|telegram\.dog/|ton\.me/|vk\.com/|instagram\.com/)\S*",
    re.IGNORECASE,
)


def _compact_text_for_requisites(text: str) -> str:
  """Убирает лишние пробелы и разделители между символами для защиты от обхода фильтра."""
  compact = re.sub(r"[\s\u00a0\u200b\u200c\u200d\ufeff.,_/*|\\~`'\";:()\[\]{}<>-]+", "", text)
  return compact


def _check_manager_forbidden_requisites(text: str) -> str | None:
  """Проверяет текст менеджера на ссылки, номера карт, телефонов и криптокошельков."""
  if not text:
    return None

  if _LINK_PATTERN.search(text):
    return "запрещена отправка любых ссылок"

  variants = [text, _compact_text_for_requisites(text)]

  for variant in variants:
    for pattern in _WALLET_PATTERNS:
      if re.search(pattern, variant):
        return "обнаружен адрес криптокошелька"

    for m in _CARD_PATTERN.finditer(variant):
      digits = re.sub(r"\D", "", m.group(0))
      if 13 <= len(digits) <= 19:
        return "обнаружен номер карты"

    for m in _PHONE_PATTERN.finditer(variant):
      start, end = m.span()
      prefix = variant[max(0, start - 3) : start].lower()
      if any(tag in prefix for tag in ("id:", "id ", "код ", "#")):
        continue
      digits = re.sub(r"\D", "", m.group(0))
      if 10 <= len(digits) <= 15:
        return "обнаружен номер телефона"

  return None


# === ОТСЛЕЖИВАНИЕ ШАГОВ КЛИЕНТА ===
async def _has_unpaid_order_or_bill(user_id: int) -> bool:
  """Проверяет наличие незавершённого заказа / счёта / выбранного пункта каталога без оплаты (для дожима)."""
  if _is_banned_fast(user_id, USER_MAPPING.get(user_id)):
    return False
  if user_id in PENDING_BILLS:
    return True
  journey = CLIENT_JOURNEY.get(user_id)
  if journey and (journey.get("has_unpaid_active") or journey.get("service_selected")):
    return True
  return False


async def track_client_step(
    bot: Bot,
    user,
    step_key: str,
    service_name: str | None = None,
    price: float | int | None = None,
    target: str | None = None,
    special_details: str | None = None,
    order_status: str | None = None,
    problem_kind: str | None = None,
    problem_query: str | None = None,
    has_unpaid_active: bool | None = None,
    country: str | None = None,
):
  if not user:
    return
  if _is_banned_fast(user.id, user.username):
    return
  uid = user.id
  if user.username:
    _register_user_mapping(uid, user.username)
  rank = STEP_RANK.get(step_key, 0)
  prev = CLIENT_JOURNEY.get(uid) or {}
  max_rank = max(prev.get("step_rank", 0), rank)
  max_step_key = step_key if rank >= prev.get("step_rank", 0) else prev.get("max_step", step_key)

  catalog_reached = bool(prev.get("catalog_reached")) or (step_key == "catalog") or (rank >= STEP_RANK["catalog"])
  service_selected = bool(prev.get("service_selected")) or (step_key == "service_selected") or (service_name is not None)

  unpaid_flag = has_unpaid_active if has_unpaid_active is not None else prev.get("has_unpaid_active", False)
  if rank >= STEP_RANK["summary"]:
    unpaid_flag = True

  locked_entry = LOCKED_ORDER_AMOUNTS.get(uid) or {}
  if price is not None and float(price) > 0:
    resolved_price = float(price)
  elif locked_entry.get("total_price"):
    resolved_price = float(locked_entry["total_price"])
  elif price is not None:
    resolved_price = float(price)
  else:
    resolved_price = prev.get("price", 0)

  CLIENT_JOURNEY[uid] = {
      "user_id": uid,
      "username": user.username or prev.get("username") or USER_MAPPING.get(uid),
      "first_seen": prev.get("first_seen") or datetime.datetime.now().strftime("%d.%m.%Y %H:%M"),
      "country": country if country is not None else prev.get("country", "—"),
      "catalog_reached": catalog_reached,
      "service_selected": service_selected,
      "step": step_key,
      "step_label": STEP_LABELS.get(step_key, step_key),
      "max_step": max_step_key,
      "max_step_label": STEP_LABELS.get(max_step_key, max_step_key),
      "step_rank": max_rank,
      "service_name": service_name if service_name is not None else (locked_entry.get("service_name") or prev.get("service_name", "—")),
      "price": resolved_price,
      "target": target if target is not None else (locked_entry.get("target_username") or prev.get("target", "—")),
      "special_details": special_details if special_details is not None else prev.get("special_details", "—"),
      "order_status": order_status if order_status is not None else prev.get("order_status", "Не оформлен"),
      "problem_kind": problem_kind if problem_kind is not None else prev.get("problem_kind"),
      "problem_query": problem_query if problem_query is not None else prev.get("problem_query"),
      "has_unpaid_active": unpaid_flag,
      "updated_at": datetime.datetime.now().strftime("%d.%m %H:%M"),
  }


def _get_journey_order_stats_sqlite_sync(user_id: int) -> tuple[int, str | None]:
  with sqlite3.connect("bot_database.db", timeout=10.0) as conn:
    row = conn.execute("SELECT COUNT(*) FROM orders WHERE user_id = ?", (user_id,)).fetchone()
    orders_count = int(row[0]) if row else 0
    last_row = conn.execute(
        "SELECT status, service_name, total_price, target_info FROM orders WHERE user_id = ? ORDER BY id DESC LIMIT 1",
        (user_id,),
    ).fetchone()
    last_order_status = last_row[0] if last_row else None
    return orders_count, last_order_status


async def _build_client_journey_summary(user_id: int, order_status_override: str | None = None) -> str:
  j = CLIENT_JOURNEY.get(user_id) or {}
  pending_bill = PENDING_BILLS.get(user_id) or LOCKED_ORDER_AMOUNTS.get(user_id)
  orders_count = 0
  last_order_status = None
  try:
    orders_count, last_order_status = await _run_db_sync(_get_journey_order_stats_sqlite_sync, user_id)
  except Exception:
    pass

  badge = _format_user_badge(user_id, j.get("username"))
  price_val = pending_bill["total_price"] if pending_bill else j.get("price", 0)
  price_str = f"{_format_price(price_val)}$" if price_val else "По расчёту"
  max_label = j.get("max_step_label") or "Вход в бота"
  cur_label = j.get("step_label") or max_label
  srv = pending_bill["service_name"] if pending_bill else (j.get("service_name") or "—")
  tgt = j.get("target") or "—"
  special_det = j.get("special_details") or "—"
  status_str = (
      order_status_override
      or j.get("order_status")
      or ("⏳ Ожидает оплаты счёта" if pending_bill else None)
      or last_order_status
      or "Не оформлен"
  )
  upd = j.get("updated_at") or datetime.datetime.now().strftime("%d.%m %H:%M")

  lines = [
      "📊 <b>Сводка по клиенту и заказу:</b>",
      f"• Клиент: {badge}",
      f"• ID: <code>{user_id}</code>",
      f"• Услуга: <b>{srv}</b> ({price_str})",
      f"• Данные цели: <b>{tgt}</b>",
  ]
  if special_det and special_det != "—":
    lines.append(f"• Детали особого заказа: <b>{special_det}</b>")
  lines.extend([
      f"• Сумма: <b>{price_str}</b>",
      f"• Текущий этап: <b>{cur_label}</b> (макс.: <b>{max_label}</b>)",
      f"• Статус заказа: <b>{status_str}</b>",
      f"• Заказов в истории: <b>{orders_count}</b>",
      f"• Обновлено: <i>{upd}</i>",
  ])
  return "\n".join(lines)


# === КЛАВИАТУРЫ ОБРАЩЕНИЙ, ЗАКАЗОВ И НЕПРЫВНОЙ ПЕРЕПИСКИ ===
def _client_send_thread_keyboard(client_id: int) -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="💬 Ответить менеджеру", callback_data=f"client_reply_mgr_{client_id}", style="primary")],
          [InlineKeyboardButton(text="🔒 Закрыть обращение", callback_data=f"client_close_thr_{client_id}", style="danger")],
      ]
  )


def _staff_payment_help_keyboard(client_id: int) -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(
                  text="✍️ Написать клиенту",
                  callback_data=f"staff_ans_ticket_payment_{client_id}",
                  style="primary",
              ),
              InlineKeyboardButton(
                  text="🔒 Закрыть обращение",
                  callback_data=f"staff_close_ticket_payment_{client_id}",
                  style="danger",
              ),
          ]
      ]
  )


def _staff_support_keyboard(client_id: int) -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(
                  text="💬 Ответить клиенту",
                  callback_data=f"staff_ans_ticket_support_{client_id}",
                  style="primary",
              ),
              InlineKeyboardButton(
                  text="🧾 Выставить счёт",
                  callback_data=f"staff_bill_ticket_support_{client_id}",
                  style="primary",
              ),
          ],
          [
              InlineKeyboardButton(
                  text="🔒 Закрыть обращение",
                  callback_data=f"staff_close_ticket_support_{client_id}",
                  style="danger",
              ),
          ],
      ]
  )


def _staff_order_or_special_keyboard(client_id: int, kind: str = "order") -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(
                  text="💬 Ответить клиенту",
                  callback_data=f"staff_ans_ticket_{kind}_{client_id}",
                  style="primary",
              ),
              InlineKeyboardButton(
                  text="🧾 Выставить счёт",
                  callback_data=f"staff_bill_ticket_{kind}_{client_id}",
                  style="primary",
              ),
          ],
          [
              InlineKeyboardButton(
                  text="💬🧾 Ответить и выставить счёт",
                  callback_data=f"staff_both_ticket_{kind}_{client_id}",
                  style="primary",
              ),
          ],
          [
              InlineKeyboardButton(
                  text="⚙️ В работе",
                  callback_data=f"staff_set_work_{client_id}",
                  style="success",
              ),
              InlineKeyboardButton(
                  text="✅ Выполнен",
                  callback_data=f"staff_set_done_{client_id}",
                  style="success",
              ),
          ],
          [
              InlineKeyboardButton(
                  text="🔒 Закрыть обращение",
                  callback_data=f"staff_close_ticket_{kind}_{client_id}",
                  style="danger",
              ),
          ],
      ]
  )


def _staff_card_invoice_keyboard(client_id: int, currency_code: str) -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(
                  text="🧾 Выставить счёт",
                  callback_data=f"mgr_card_bill_{client_id}_{currency_code}",
                  style="primary",
              ),
          ],
          [
              InlineKeyboardButton(
                  text="💬 Написать клиенту",
                  callback_data=f"staff_ans_ticket_payment_{client_id}",
                  style="primary",
              ),
              InlineKeyboardButton(
                  text="🔒 Закрыть обращение",
                  callback_data=f"staff_close_ticket_payment_{client_id}",
                  style="danger",
              ),
          ],
      ]
  )


def _staff_ticket_keyboard(client_id: int, ticket_kind: str) -> InlineKeyboardMarkup:
  if ticket_kind == "payment":
    return _staff_payment_help_keyboard(client_id)
  if ticket_kind == "support":
    return _staff_support_keyboard(client_id)
  return _staff_order_or_special_keyboard(client_id, ticket_kind)


def _staff_paid_order_keyboard(client_id: int) -> InlineKeyboardMarkup:
  return _staff_order_or_special_keyboard(client_id, "order")


async def _activate_send_thread(bot: Bot, client_id: int, kind: str = "send"):
  if _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    return
  old = ACTIVE_SEND_THREADS.pop(client_id, None)
  if old and old.get("task"):
    old["task"].cancel()
  ACTIVE_SEND_THREADS[client_id] = {
      "task": None,
      "expires_at": None,
      "closed": False,
      "kind": kind,
  }


async def _close_send_thread(bot: Bot, client_id: int, notify_client: bool = False, custom_text: str | None = None):
  thread = ACTIVE_SEND_THREADS.pop(client_id, None)
  if thread and thread.get("task"):
    thread["task"].cancel()
  if notify_client and not _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    try:
      await bot.send_message(
          chat_id=client_id,
          text=custom_text or "🔒 <b>Обращение закрыто.</b>",
          parse_mode="HTML",
      )
    except Exception:
      pass


async def _deliver_to_client_safely(bot: Bot, target_user_id: int, text: str, reply_markup: InlineKeyboardMarkup | None = None):
  """Надёжная доставка сообщения клиенту с учётом кэша и повторной попыткой при сбое."""
  if target_user_id not in KNOWN_USERS:
    KNOWN_USERS[target_user_id] = datetime.datetime.now()
  try:
    return await bot.send_message(
        chat_id=target_user_id,
        text=text,
        reply_markup=reply_markup,
        parse_mode="HTML",
    )
  except Exception:
    await asyncio.sleep(0.08)
    return await bot.send_message(
        chat_id=target_user_id,
        text=text,
        reply_markup=reply_markup,
        parse_mode="HTML",
    )


async def _issue_bill_to_client(
    bot: Bot,
    staff_user_id: int,
    target_user_id: int,
    service_name: str,
    amount: float,
    accompanying_text: str | None = None,
) -> tuple[bool, str]:
  """Выставляет счёт клиенту, сохраняет его в памяти/БД и запускает непрерывный тред."""
  if not service_name:
    service_name = "Особый заказ"
  if is_pure_manager(staff_user_id):
    forbidden_reason = _check_manager_forbidden_requisites(service_name)
    if forbidden_reason:
      return False, f"❌ Отправка запрещена: {forbidden_reason}."
    if accompanying_text:
      forbidden_msg = _check_manager_forbidden_requisites(accompanying_text)
      if forbidden_msg:
        return False, f"❌ Отправка запрещена: {forbidden_msg}."

  final_amount = float(amount)
  prev_target = (CLIENT_JOURNEY.get(target_user_id) or {}).get("target") or "По счету менеджера"
  bill_obj = {
      "service_name": service_name,
      "total_price": final_amount,
      "base_price": final_amount,
      "target_username": prev_target,
  }
  PENDING_BILLS[target_user_id] = dict(bill_obj)
  LOCKED_ORDER_AMOUNTS[target_user_id] = dict(bill_obj)
  asyncio.create_task(save_pending_bill_db(target_user_id, bill_obj))
  await _activate_send_thread(bot, target_user_id, kind="bill")

  journey = CLIENT_JOURNEY.get(target_user_id)
  if journey is not None:
    journey["step"] = "payment_menu"
    journey["step_label"] = STEP_LABELS["payment_menu"]
    journey["service_name"] = service_name
    journey["price"] = final_amount
    journey["base_price"] = final_amount
    journey["has_unpaid_active"] = True
    journey["service_selected"] = True
    journey["order_status"] = "⏳ Ожидает оплаты счёта"

  price_line = f"💵 <b>Сумма к оплате: {_format_price(final_amount)}$</b>"

  parts_text = []
  if accompanying_text:
    parts_text.append(f"💬 <b>Сообщение от менеджера:</b>\n{accompanying_text}\n")
  parts_text.append(
      f"🧾 <b>Вам выставлен счет на {service_name}</b>\n\n"
      f"• Услуга: <b>{service_name}</b>\n"
      f"{price_line}\n\n"
      f"Выберите способ оплаты ниже:"
  )
  bill_text = "\n".join(parts_text)

  pay_kb = _build_payment_keyboard()
  thread_kb = _client_send_thread_keyboard(target_user_id)
  combined_rows = list(pay_kb.inline_keyboard) + list(thread_kb.inline_keyboard)
  combined_kb = InlineKeyboardMarkup(inline_keyboard=combined_rows)

  await _deliver_to_client_safely(
      bot,
      target_user_id=target_user_id,
      text=bill_text,
      reply_markup=combined_kb,
  )
  return True, f"✅ Счет на <b>{service_name}</b> (<b>{_format_price(final_amount)}$</b>) отправлен пользователю <code>{target_user_id}</code>."


def _parse_bill_input_text(raw_text: str) -> tuple[str, float] | None:
  """Парсит ввод вида '<услуга> <сумма$>' или '<сумма$>'."""
  cleaned = raw_text.strip()
  if not cleaned:
    return None
  parts = cleaned.split()
  raw_amount = parts[-1].rstrip("$").strip().replace(",", ".")
  try:
    amount = float(raw_amount)
  except ValueError:
    return None
  if amount <= 0:
    return None
  service_name = " ".join(parts[:-1]).strip() if len(parts) > 1 else "Особый заказ"
  if not service_name:
    service_name = "Особый заказ"
  return service_name, amount


def _parse_card_bill_input(raw_text: str) -> tuple[str, str, str] | None:
  """Парсит ввод менеджера: Сумма, Банк, Реквизиты."""
  lines = [ln.strip() for ln in raw_text.strip().splitlines() if ln.strip()]
  amount_str = ""
  bank_str = ""
  requisites_str = ""

  for ln in lines:
    low = ln.lower()
    if low.startswith("сумма"):
      amount_str = ln.split(":", 1)[-1].strip() if ":" in ln else ln[5:].strip()
    elif low.startswith("банк"):
      bank_str = ln.split(":", 1)[-1].strip() if ":" in ln else ln[4:].strip()
    elif low.startswith("реквизиты"):
      requisites_str = ln.split(":", 1)[-1].strip() if ":" in ln else ln[9:].strip()

  if not (amount_str and bank_str and requisites_str) and len(lines) >= 3:
    amount_str = amount_str or lines[0]
    bank_str = bank_str or lines[1]
    requisites_str = requisites_str or " ".join(lines[2:])

  if not (amount_str and bank_str and requisites_str):
    return None
  return amount_str, bank_str, requisites_str


def _build_catalog_keyboard() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="🔍 Доксинг — 50$", callback_data="srv_Доксинг_50", style="primary")],
          [InlineKeyboardButton(text="💣 Снос Telegram аккаунта — 100$", callback_data="srv_Снос_Telegram_аккаунта_100", style="danger")],
          [InlineKeyboardButton(text="⚡️ DDos-атака сайта — 150$", callback_data="srv_DDos-атака_сайта_150", style="danger")],
          [InlineKeyboardButton(text="📸 Взлом Instagram — 200$", callback_data="srv_Взлом_Instagram_200", style="primary")],
          [InlineKeyboardButton(text="💬 Взлом Telegram аккаунта — 300$", callback_data="srv_Взлом_Telegram_аккаунта_300", style="danger")],
          [InlineKeyboardButton(text="💣 Снос TG канала или бота — 650$", callback_data="srv_Снос_TG_канала_или_бота_650", style="primary")],
          [InlineKeyboardButton(text="🌐 Снос сайта — 1000$", callback_data="srv_Снос_сайта_1000", style="danger")],
          [InlineKeyboardButton(text="🛠 Особый заказ — Рассчитать стоимость", callback_data="srv_special_order", style="primary")],
          [InlineKeyboardButton(text="📖 О услугах", url="https://telegra.ph/Podrobnyj-gajd-po-uslugam-i-oformleniyu-zakaza-11-20-2")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_home", style="danger")],
      ]
  )


def _build_card_currency_keyboard() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(text="РУБ", callback_data="card_curr_RUB", style="primary"),
              InlineKeyboardButton(text="ГРН", callback_data="card_curr_UAH", style="primary"),
          ],
          [
              InlineKeyboardButton(text="ТЕНГЕ", callback_data="card_curr_KZT", style="primary"),
              InlineKeyboardButton(text="ЛЕИ", callback_data="card_curr_MDL", style="primary"),
          ],
          [
              InlineKeyboardButton(text="СУМ", callback_data="card_curr_UZS", style="primary"),
              InlineKeyboardButton(text="ЛАРИ", callback_data="card_curr_GEL", style="primary"),
          ],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")],
      ]
  )


async def _get_payment_context(user_id: int, state: FSMContext) -> dict:
  data = await state.get_data()
  bill = PENDING_BILLS.get(user_id) or {}
  locked = LOCKED_ORDER_AMOUNTS.get(user_id) or {}
  journey = CLIENT_JOURNEY.get(user_id) or {}

  raw_price = data.get("total_price")
  if raw_price is None or (float(raw_price) <= 0 and (bill.get("total_price") or locked.get("total_price"))):
    raw_price = bill.get("total_price")
  if raw_price is None or (float(raw_price) <= 0 and locked.get("total_price")):
    raw_price = locked.get("total_price")
  if raw_price is None:
    raw_price = journey.get("price")
  if raw_price is None:
    raw_price = 60

  base_price = data.get("base_price")
  if base_price is None:
    base_price = bill.get("base_price") if bill.get("base_price") is not None else locked.get("base_price", raw_price)

  final_price = float(raw_price)
  service_name = (
      data.get("service_name")
      or bill.get("service_name")
      or locked.get("service_name")
      or (journey.get("service_name") if journey.get("service_name") and journey.get("service_name") != "—" else None)
      or "Особый заказ"
  )
  target_username = (
      data.get("target_username")
      or bill.get("target_username")
      or locked.get("target_username")
      or (journey.get("target") if journey.get("target") and journey.get("target") != "—" else None)
      or "По счету менеджера"
  )
  payment_method = data.get("payment_method") or "card"

  if final_price > 0:
    await state.update_data(
        total_price=final_price,
        base_price=float(base_price),
        service_name=service_name,
        target_username=target_username,
    )

  return {
      "total_price": final_price,
      "base_price": float(base_price),
      "service_name": service_name,
      "target_username": target_username,
      "payment_method": payment_method,
  }


def _build_payment_keyboard() -> InlineKeyboardMarkup:
  rows: list[list[InlineKeyboardButton]] = [
      [InlineKeyboardButton(text="💳 Оплата картой", callback_data="pay_card", style="primary")],
      [InlineKeyboardButton(text="⭐ Оплата звёздами", callback_data="pay_stars", style="primary")],
      [InlineKeyboardButton(text="🤖 CryptoBot", callback_data="pay_cryptobot", style="primary")],
      [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_from_payment", style="danger")],
  ]
  return InlineKeyboardMarkup(inline_keyboard=rows)


# === MIDDLEWARE ДЛЯ ПРОВЕРКИ БАНА ===
@router.message.middleware()
async def ban_middleware(handler, event, data):
  if event.from_user:
    if is_admin_authorized(event.from_user.id) and event.text and event.text.strip().startswith("/unban"):
      return await handler(event, data)
    if _is_banned_fast(event.from_user.id, event.from_user.username):
      return
  return await handler(event, data)


@router.callback_query.middleware()
async def ban_callback_middleware(handler, event, data):
  if event.from_user and _is_banned_fast(event.from_user.id, event.from_user.username):
    return
  return await handler(event, data)


async def track_user(user):
  if user:
    if _is_banned_fast(user.id, user.username):
      return
    now_dt = datetime.datetime.now()
    KNOWN_USERS[user.id] = now_dt
    clean_username = user.username.lstrip("@") if user.username else None
    _register_user_mapping(user.id, clean_username)
    asyncio.create_task(save_user_to_db(user))


# === ГАРАНТИЯ И ПОКАЗАТЕЛИ ===
REPUTATION_ANCHOR_DATE = datetime.date(2026, 12, 1)


def get_reputation_stats():
  current_date = datetime.date.today()
  days_passed = max(0, (current_date - REPUTATION_ANCHOR_DATE).days)
  completed = 7248 + days_passed * 256
  in_progress = random.randint(109, 203)
  new_requests = random.randint(246, 317)
  return completed, in_progress, new_requests


# === ВСПОМОГАТЕЛЬНАЯ ФУНКЦИЯ ПОИСКА И ПРЕДПРОГРЕВА БАННЕРОВ ===
def _get_banner_map() -> dict[str, str]:
  global _BANNER_FILES_CACHE
  if _BANNER_FILES_CACHE is not None:
    return _BANNER_FILES_CACHE
  mapping: dict[str, str] = {}
  if os.path.exists("banners"):
    for filename in sorted(os.listdir("banners")):
      filepath = os.path.join("banners", filename)
      if not os.path.isfile(filepath):
        continue
      name_without_ext = os.path.splitext(filename)[0]
      mapping[name_without_ext.lower()] = filepath
  _BANNER_FILES_CACHE = mapping
  return mapping


def get_banner_path(banner_name: str):
  base_name = os.path.splitext(banner_name)[0].lower()
  return _get_banner_map().get(base_name)


async def preheat_banners_for_admin(bot: Bot, admin_id: int | None = None, force: bool = False) -> dict:
  """Прогревает все баннеры через чат администратора и сохраняет их file_id в BANNER_CACHE."""
  target_admin = int(admin_id or ADMIN_ID or 0)
  if not target_admin:
    return {"ok": False, "total": 0, "cached": 0, "failed": [], "reason": "ADMIN_ID не задан"}

  async with _BANNER_PREHEAT_LOCK:
    if force:
      BANNER_CACHE.clear()
      global _BANNER_FILES_CACHE
      _BANNER_FILES_CACHE = None

    banner_map = _get_banner_map()
    if not banner_map:
      return {"ok": True, "total": 0, "cached": 0, "failed": []}

    cached_count = 0
    failed: list[str] = []

    for base_key, filepath in banner_map.items():
      ext = os.path.splitext(filepath)[1].lower()
      cache_keys = {base_key, f"{base_key}{ext}"}
      if not force and any(k in BANNER_CACHE for k in cache_keys):
        cached_count += 1
        continue

      temp_msg = None
      try:
        temp_msg = await bot.send_photo(
            chat_id=target_admin,
            photo=FSInputFile(filepath),
            caption=f"🔥 Предпрогрев баннера: <code>{os.path.basename(filepath)}</code>",
            parse_mode="HTML",
        )
        if temp_msg.photo:
          file_id = temp_msg.photo[-1].file_id
          for k in cache_keys:
            BANNER_CACHE[k] = file_id
          cached_count += 1
        else:
          failed.append(os.path.basename(filepath))
      except Exception as e:
        logger.warning(f"Не удалось прогреть баннер {filepath}: {e}")
        failed.append(os.path.basename(filepath))
      finally:
        if temp_msg:
          try:
            await temp_msg.delete()
          except Exception:
            pass
      await asyncio.sleep(0.05)

    return {
        "ok": len(failed) == 0,
        "total": len(banner_map),
        "cached": cached_count,
        "failed": failed,
    }


@router.message(Command("preheat_banners"))
async def cmd_preheat_banners(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  force = "force" in (message.text or "").lower()
  wait_msg = await message.reply("🔥 Запускаю предпрогрев баннеров через админа...")
  stats = await preheat_banners_for_admin(message.bot, admin_id=message.from_user.id, force=force)
  if stats.get("total", 0) == 0:
    await wait_msg.edit_text("ℹ️ В папке <code>banners</code> не найдено файлов для предпрогрева.", parse_mode="HTML")
    return

  failed_list = stats.get("failed") or []
  lines = [
      "✅ <b>Предпрогрев баннеров завершён!</b>",
      f"• Всего баннеров: <b>{stats['total']}</b>",
      f"• В кэше (file_id): <b>{stats['cached']}</b>",
  ]
  if failed_list:
    lines.append(f"• Ошибки ({len(failed_list)}): <code>{', '.join(failed_list)}</code>")
  kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🔄 Перепрогреть", callback_data="admin_preheat_banners", style="primary")]]
  )
  await wait_msg.edit_text("\n".join(lines), reply_markup=kb, parse_mode="HTML")


@router.callback_query(F.data == "admin_preheat_banners")
async def cb_admin_preheat_banners(callback: CallbackQuery):
  if not is_admin_authorized(callback.from_user.id):
    return
  await callback.answer("Прогреваю баннеры...")
  stats = await preheat_banners_for_admin(callback.bot, admin_id=callback.from_user.id, force=True)
  await callback.message.reply(
      f"✅ Баннеры прогреты: <b>{stats['cached']}/{stats['total']}</b>.",
      parse_mode="HTML",
  )


# === РЕНДЕРИНГ ЭКРАНОВ ===
async def render_step(
    event: Message | CallbackQuery,
    state: FSMContext,
    banner_name: str,
    text: str,
    reply_markup: InlineKeyboardMarkup,
):
  bot = event.bot
  chat_id = event.chat.id if isinstance(event, Message) else event.message.chat.id

  data = await state.get_data()
  bot_msg_id = data.get("bot_msg_id")

  photo_source = None
  if banner_name in BANNER_CACHE:
    photo_source = BANNER_CACHE[banner_name]
  else:
    banner_path = get_banner_path(banner_name)
    if banner_path:
      photo_source = FSInputFile(banner_path)

  if isinstance(event, CallbackQuery):
    try:
      await event.answer()
    except Exception:
      pass
    msg = event.message
    try:
      if photo_source:
        sent_msg = await msg.edit_media(
            media=InputMediaPhoto(media=photo_source, caption=text, parse_mode="HTML"),
            reply_markup=reply_markup,
        )
        if banner_name not in BANNER_CACHE and hasattr(sent_msg, "photo") and sent_msg.photo:
          BANNER_CACHE[banner_name] = sent_msg.photo[-1].file_id
        await state.update_data(bot_msg_id=msg.message_id)
        return
      await msg.edit_text(text, reply_markup=reply_markup, parse_mode="HTML")
      await state.update_data(bot_msg_id=msg.message_id)
      return
    except Exception as edit_err:
      err_str = str(edit_err).lower()
      if "message is not modified" in err_str:
        await state.update_data(bot_msg_id=msg.message_id)
        return
      try:
        await msg.delete()
      except Exception:
        pass

    try:
      if photo_source:
        new_msg = await bot.send_photo(
            chat_id=chat_id, photo=photo_source, caption=text, reply_markup=reply_markup, parse_mode="HTML"
        )
        if banner_name not in BANNER_CACHE and new_msg.photo:
          BANNER_CACHE[banner_name] = new_msg.photo[-1].file_id
      else:
        new_msg = await bot.send_message(chat_id=chat_id, text=text, reply_markup=reply_markup, parse_mode="HTML")
      await state.update_data(bot_msg_id=new_msg.message_id)
    except Exception as e:
      logger.error(f"Ошибка отправки в render_step (callback fallback): {e}")
  else:
    try:
      await event.delete()
    except Exception:
      pass

    edited_successfully = False
    if bot_msg_id:
      try:
        if photo_source:
          sent_msg = await bot.edit_message_media(
              chat_id=chat_id,
              message_id=bot_msg_id,
              media=InputMediaPhoto(media=photo_source, caption=text, parse_mode="HTML"),
              reply_markup=reply_markup,
          )
          if banner_name not in BANNER_CACHE and hasattr(sent_msg, "photo") and sent_msg.photo:
            BANNER_CACHE[banner_name] = sent_msg.photo[-1].file_id
          edited_successfully = True
        else:
          await bot.edit_message_text(
              chat_id=chat_id,
              message_id=bot_msg_id,
              text=text,
              reply_markup=reply_markup,
              parse_mode="HTML",
          )
          edited_successfully = True
      except Exception as edit_err:
        if "message is not modified" in str(edit_err).lower():
          edited_successfully = True

    if not edited_successfully:
      try:
        if photo_source:
          new_msg = await bot.send_photo(
              chat_id=chat_id, photo=photo_source, caption=text, reply_markup=reply_markup, parse_mode="HTML"
          )
          if banner_name not in BANNER_CACHE and new_msg.photo:
            BANNER_CACHE[banner_name] = new_msg.photo[-1].file_id
        else:
          new_msg = await bot.send_message(chat_id=chat_id, text=text, reply_markup=reply_markup, parse_mode="HTML")
        await state.update_data(bot_msg_id=new_msg.message_id)
      except Exception as e:
        logger.error(f"Ошибка отправки нового сообщения в render_step (message fallback): {e}")


# === ГЛАВНОЕ МЕНЮ ===
async def show_main_menu(event: Message | CallbackQuery, state: FSMContext):
  user_id = event.from_user.id
  await state.clear()

  if user_id not in KNOWN_USERS:
    KNOWN_USERS[user_id] = datetime.datetime.now()

  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="👾 Заказать", callback_data="catalog_services", style="primary")],
          [
              InlineKeyboardButton(text="📋 Мои заказы", callback_data="my_orders", style="danger"),
              InlineKeyboardButton(text="🛡 Гарантия", callback_data="about_service", style="danger"),
          ],
          [InlineKeyboardButton(text="👨‍💻 Поддержка", callback_data="contact_admin", style="primary")],
      ]
  )
  text = (
      "💻 <b>ARENA SHOP — КИБЕР</b>\n\n"
      "<i>Добро пожаловать в сервис. Все конфиденциально, быстро и безопасно. Работаем 24/7.</i>\n\n"
      "<b>👇 Выберите пункт меню ниже:</b>"
  )
  await render_step(event, state, "main.jpg", text, keyboard)


# === ВСПОМОГАТЕЛЬНЫЙ РЕНДЕР ШАГОВ ОФОРМЛЕНИЯ ЗАКАЗА С СОХРАНЕНИЕМ ДАННЫХ ===
async def _render_target_step(event: Message | CallbackQuery, state: FSMContext):
  data = await state.get_data()
  locked = LOCKED_ORDER_AMOUNTS.get(event.from_user.id) or {}
  price = data.get("base_price") if data.get("base_price") is not None else data.get("total_price", 0)
  if not price and locked.get("total_price"):
    price = locked.get("total_price")
  service_name = data.get("service_name") or locked.get("service_name") or "Услуга"
  saved_target = data.get("target_username") or locked.get("target_username")
  saved_special = data.get("special_task")

  if not price:
    await state.set_state(OrderForm.target_username)
    hint = f"\n\n<i>Ранее введено описание:</i> <code>{saved_special}</code>" if saved_special else ""
    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_catalog_keep_data", style="danger")]]
    )
    progress_hdr = format_step_progress(2, 4, "Описание задачи")
    text = (
        f"{progress_hdr}"
        f"🛠 Услуга: <b>{service_name}</b>\n\n"
        f"📝 <b>Описание задачи</b>\n\n"
        f"Опишите задачу следующим сообщением:{hint}"
    )
    await render_step(event, state, "target_data.jpg", text, keyboard)
    return

  await state.set_state(OrderForm.target_username)
  link_services = ["снос сайта", "снос tg канала или бота", "ddos-атака сайта"]
  if service_name.lower() in link_services:
    target_prompt = "Введите ссылку на ресурс цели следующим сообщением:"
  else:
    target_prompt = "Введите юзернейм или ссылку на профиль цели следующим сообщением:"

  hint = f"\n\n<i>Ранее введено:</i> <code>{saved_target}</code>" if saved_target else ""
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_catalog_keep_data", style="danger")]]
  )
  progress_hdr = format_step_progress(2, 5, "Данные цели")
  text = (
      f"{progress_hdr}"
      f"⚡️ Услуга: <b>{service_name} ({_format_price(price)}$)</b>\n\n"
      f"🎯 <b>Данные цели</b>\n\n"
      f"{target_prompt}{hint}"
  )
  await render_step(event, state, "target_data.jpg", text, keyboard)


async def _render_special_link_step(event: Message | CallbackQuery, state: FSMContext):
  data = await state.get_data()
  service_name = data.get("service_name") or "Особый заказ — Рассчитать стоимость"
  saved_task = data.get("special_task") or "—"
  saved_link = data.get("special_link")
  await state.set_state(OrderForm.special_link)
  link_hint = f"\n<i>Ранее указанная ссылка:</i> <code>{saved_link}</code>" if saved_link else ""
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_special_desc", style="danger")]]
  )
  progress_hdr = format_step_progress(3, 4, "Ссылка на цель")
  text = (
      f"{progress_hdr}"
      f"🛠 Услуга: <b>{service_name}</b>\n\n"
      f"📝 <b>Описание задачи:</b> {saved_task}\n\n"
      f"🔗 <b>Ссылка на цель</b>\n\n"
      f"Отправьте ссылку на цель следующим сообщением:{link_hint}"
  )
  await render_step(event, state, "target_data.jpg", text, keyboard)


async def _render_special_confirm_step(event: Message | CallbackQuery, state: FSMContext):
  data = await state.get_data()
  service_name = data.get("service_name") or "Особый заказ — Рассчитать стоимость"
  task_desc = data.get("special_task") or "—"
  link = data.get("special_link") or "—"
  await state.set_state(OrderForm.special_confirm)
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="✅ Отправить заявку", callback_data="submit_special_order", style="primary")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_special_link", style="danger")],
      ]
  )
  progress_hdr = format_step_progress(4, 4, "Подтверждение заявки")
  text = (
      f"{progress_hdr}"
      f"🛠 <b>{service_name}</b>\n\n"
      f"📝 <b>Описание задачи:</b> {task_desc}\n"
      f"🔗 <b>Ссылка на цель:</b> <code>{link}</code>\n\n"
      f"Проверьте данные и нажмите кнопку ниже для отправки заявки:"
  )
  await render_step(event, state, "summary.jpg", text, keyboard)


async def _render_summary_step(event: Message | CallbackQuery, state: FSMContext):
  updated_data = await state.get_data()
  ctx = await _get_payment_context(event.from_user.id, state)
  progress_hdr = format_step_progress(3, 5, "Сводка заказа")
  summary_text = (
      f"{progress_hdr}"
      "✨ <b>Сводка заказа:</b>\n\n"
      f"• Услуга: <b>{updated_data.get('service_name') or ctx['service_name']}</b>\n"
      f"{get_order_details_text({'target_username': updated_data.get('target_username') or ctx['target_username']})}"
      f"💵 <b>Сумма к оплате: <b>{_format_price(ctx['total_price'])}$</b></b>"
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="💳 Перейти к оплате", callback_data="go_to_payment", style="primary")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_target_step", style="danger")],
      ]
  )
  await render_step(event, state, "summary.jpg", summary_text, keyboard)


# === АДМИНСКИЕ И МЕНЕДЖЕРСКИЕ КОМАНДЫ ===
@router.message(Command("bill"))
async def cmd_manager_bill(message: Message):
  if not is_manager_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply(
        "❌ Использование: `/bill <user_id или @username> <услуга> <сумма$>`\nПример: `/bill 282810030 особый заказ 220$`",
        parse_mode="Markdown",
    )
    return

  parts = args[1].strip().split()
  if len(parts) < 2:
    await message.reply("❌ Неверный формат. Пример: `/bill 282810030 особый заказ 220$`", parse_mode="Markdown")
    return

  target_user_id = _resolve_user_target(parts[0])
  if not target_user_id:
    await message.reply("❌ Неверный ID или @username пользователя.")
    return

  if _is_banned_fast(target_user_id, USER_MAPPING.get(target_user_id)):
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return

  raw_amount = parts[-1].rstrip("$").strip().replace(",", ".")
  try:
    amount = float(raw_amount)
  except ValueError:
    await message.reply("❌ Неверная сумма. Пример: `/bill 282810030 особый заказ 220$`", parse_mode="Markdown")
    return

  service_name = " ".join(parts[1:-1]).strip() if len(parts) > 2 else "Особый заказ"
  ok, status_msg = await _issue_bill_to_client(
      message.bot,
      staff_user_id=message.from_user.id,
      target_user_id=target_user_id,
      service_name=service_name,
      amount=amount,
  )
  if ok:
    await message.reply(status_msg, parse_mode="HTML")
  else:
    await message.reply(status_msg)


@router.message(Command("send"))
async def cmd_manager_send(message: Message):
  if not is_manager_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=2)
  if len(args) < 3:
    await message.reply(
        "❌ Использование: `/send <user_id или @username> <сообщение>`\nПример: `/send 282810030 Привет! Счет готов.`",
        parse_mode="Markdown",
    )
    return

  target_user_id = _resolve_user_target(args[1].strip())
  if not target_user_id:
    await message.reply("❌ Неверный ID или @username пользователя.")
    return

  if _is_banned_fast(target_user_id, USER_MAPPING.get(target_user_id)):
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return

  out_text = args[2].strip()
  if not out_text:
    await message.reply("❌ Сообщение не может быть пустым.")
    return

  if is_pure_manager(message.from_user.id):
    forbidden_reason = _check_manager_forbidden_requisites(out_text)
    if forbidden_reason:
      await message.reply(f"❌ Отправка запрещена: {forbidden_reason}.")
      return

  try:
    await _activate_send_thread(message.bot, target_user_id, kind="send")
    await _deliver_to_client_safely(
        message.bot,
        target_user_id=target_user_id,
        text=f"💬 <b>Сообщение от менеджера:</b>\n\n{out_text}",
        reply_markup=_client_send_thread_keyboard(target_user_id),
    )
    await message.reply(f"✅ Сообщение отправлено пользователю <code>{target_user_id}</code>.", parse_mode="HTML")
  except Exception as e:
    await message.reply(f"❌ Ошибка отправки пользователю <code>{target_user_id}</code>: {e}", parse_mode="HTML")


@router.message(Command("roll"))
async def cmd_roll_funnel(message: Message):
  if not is_manager_authorized(message.from_user.id):
    return
  all_orders = await get_all_orders_from_db()
  orders_by_user: dict[int, list[dict]] = {}
  for o in all_orders:
    orders_by_user.setdefault(o["user_id"], []).append(o)

  user_ids = sorted(set(CLIENT_JOURNEY.keys()) | set(orders_by_user.keys()))
  lines = ["📈 <b>Активность и воронка клиентов (/roll):</b>\n"]
  shown = 0
  for uid in user_ids:
    if _is_banned_fast(uid, USER_MAPPING.get(uid)):
      continue
    j = CLIENT_JOURNEY.get(uid) or {}
    u_orders = orders_by_user.get(uid) or []
    badge = _format_user_badge(uid, j.get("username"))
    step_lbl = j.get("step_label") or ("Оформлен заказ" if u_orders else "Активность")
    srv = j.get("service_name") or (u_orders[0]["service_name"] if u_orders else "—")
    tgt = j.get("target") or (u_orders[0]["target_info"] if u_orders else "—")
    status_str = j.get("order_status") or (u_orders[0]["status"] if u_orders else "Без заказа")
    price_val = j.get("price") or (u_orders[0]["total_price"] if u_orders else 0)
    price_str = f"{_format_price(price_val)}$" if price_val else "—"
    upd = j.get("updated_at") or (u_orders[0]["created_at"] if u_orders else "—")

    lines.append(
        f"• {badge} | ID: <code>{uid}</code>\n"
        f"  Этап: <b>{step_lbl}</b> | Статус: <b>{status_str}</b>\n"
        f"  Услуга: <b>{srv}</b> ({price_str}) | Цель/данные: <b>{tgt}</b> (<i>{upd}</i>)"
    )
    shown += 1
    if shown >= 30:
      lines.append("\n<i>Показаны первые 30 записей.</i>")
      break

  if shown == 0:
    lines.append("<i>Активных клиентов в воронке пока нет.</i>")

  await message.reply("\n".join(lines), parse_mode="HTML")


@router.message(Command("aid"))
async def cmd_aid_problem_clients(message: Message):
  if not is_manager_authorized(message.from_user.id):
    return
  lines = ["🚨 <b>Проблемные клиенты — особый заказ / оплата / поддержка (/aid):</b>\n"]
  found = 0
  for uid, j in list(CLIENT_JOURNEY.items()):
    if _is_banned_fast(uid, j.get("username")):
      continue
    p_kind = j.get("problem_kind")
    srv_low = (j.get("service_name") or "").lower()
    is_special = p_kind == "special" or "особый заказ" in srv_low
    is_problem = p_kind in {"payment", "support", "special"} or is_special
    if not is_problem:
      continue

    kind_map = {
        "special": "🛠 Особый заказ",
        "payment": "💳 Проблема с оплатой",
        "support": "💬 Поддержка",
    }
    kind_label = kind_map.get(p_kind, "🛠 Особый заказ" if is_special else "⚠️ Обращение")
    badge = _format_user_badge(uid, j.get("username"))
    step_lbl = j.get("step_label") or "—"
    query_txt = j.get("problem_query") or j.get("special_details") or "—"
    filled_data = f"Услуга: {j.get('service_name') or '—'} | Цель: {j.get('target') or '—'} | Детали: {j.get('special_details') or '—'}"

    lines.append(
        f"• {kind_label} — {badge} | ID: <code>{uid}</code>\n"
        f"  Этап: <b>{step_lbl}</b>\n"
        f"  Запрос: <b>{query_txt}</b>\n"
        f"  Данные: <i>{filled_data}</i>"
    )
    found += 1

  if found == 0:
    lines.append("<i>Проблемных обращений или особых заказов сейчас нет.</i>")

  await message.reply("\n".join(lines), parse_mode="HTML")


# === ОТМЕНА РЕЖИМА ВВОДА СОТРУДНИКА ===
@router.callback_query(F.data == "staff_cancel_input")
async def cb_staff_cancel_input(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  await state.clear()
  await callback.answer("Ввод отменён.")
  try:
    await callback.message.edit_text("❌ Ввод отменён.")
  except Exception:
    await callback.message.reply("❌ Ввод отменён.")


# === КНОПКИ КЛИЕНТА ПОД СООБЩЕНИЕМ МЕНЕДЖЕРА И НЕПРЕРЫВНАЯ ПЕРЕПИСКА ===
@router.callback_query(F.data.startswith("client_reply_mgr_"))
async def cb_client_reply_to_manager(callback: CallbackQuery, state: FSMContext):
  try:
    client_id = int(callback.data.split("_")[-1])
  except ValueError:
    return
  if callback.from_user.id != client_id:
    await callback.answer("Эта кнопка не для вас.", show_alert=True)
    return

  thread = ACTIVE_SEND_THREADS.get(client_id)
  if not thread or thread.get("closed"):
    await callback.answer("Обращение уже закрыто.", show_alert=True)
    return

  await callback.answer()
  await state.set_state(ClientThreadReplyForm.waiting_reply)
  await state.update_data(reply_thread_client_id=client_id)
  kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="🔒 Закрыть обращение", callback_data=f"client_close_thr_{client_id}", style="danger")]
      ]
  )
  await callback.message.reply(
      "✍️ Напишите ваш вопрос или сообщение менеджеру (можно прикрепить фото):",
      reply_markup=kb,
  )


@router.message(ClientThreadReplyForm.waiting_reply, F.text | F.photo)
async def process_client_thread_reply(message: Message, state: FSMContext):
  if _is_banned_fast(message.from_user.id, message.from_user.username):
    await state.clear()
    return
  await track_user(message.from_user)
  client_id = message.from_user.id
  thread = ACTIVE_SEND_THREADS.get(client_id)
  if not thread or thread.get("closed"):
    await state.clear()
    await message.reply("🔒 Это обращение уже закрыто.")
    return

  ticket_kind = thread.get("kind") or "send"
  await _activate_send_thread(message.bot, client_id, kind=ticket_kind)

  user_badge = _format_user_badge(client_id, message.from_user.username)
  body_text = (message.caption or message.text or "").strip()
  summary = await _build_client_journey_summary(client_id)
  header = (
      f"📩 <b>Ответ клиента</b>\n"
      f"• От кого: {user_badge}\n"
      f"• Сообщение: {body_text if body_text else '<i>[Фото]</i>'}\n\n"
      f"{summary}"
  )
  staff_kb = _staff_ticket_keyboard(client_id, ticket_kind)

  for uid in _get_staff_notify_ids():
    try:
      if message.photo:
        await message.bot.send_photo(
            chat_id=uid,
            photo=message.photo[-1].file_id,
            caption=header,
            reply_markup=staff_kb,
            parse_mode="HTML",
        )
      else:
        await message.bot.send_message(
            chat_id=uid,
            text=header,
            reply_markup=staff_kb,
            parse_mode="HTML",
        )
    except Exception as e:
      logger.warning(f"Не удалось переслать ответ клиента ({uid}): {e}")

  await state.clear()
  await message.reply("✅ Ваше сообщение отправлено менеджеру.")


@router.callback_query(F.data.startswith("client_close_thr_"))
async def cb_client_close_send_thread(callback: CallbackQuery, state: FSMContext):
  try:
    client_id = int(callback.data.split("_")[-1])
  except ValueError:
    return
  if callback.from_user.id != client_id:
    await callback.answer("Эта кнопка не для вас.", show_alert=True)
    return

  await _close_send_thread(callback.bot, client_id, notify_client=False)
  for uid in _get_staff_notify_ids():
    try:
      await callback.bot.send_message(
          chat_id=uid,
          text=f"🔒 Клиент {_format_user_badge(client_id, callback.from_user.username)} закрыл обращение.",
          parse_mode="HTML",
      )
    except Exception:
      pass

  await callback.answer("Обращение закрыто.")
  await show_main_menu(callback, state)


# === ВЫСТАВЛЕНИЕ СЧЁТА ПО КАРТЕ МЕНЕДЖЕРОМ ===
@router.callback_query(F.data.startswith("mgr_card_bill_"))
async def cb_mgr_card_bill(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  raw = callback.data.removeprefix("mgr_card_bill_")
  parts = raw.rsplit("_", 1)
  if len(parts) != 2:
    return
  try:
    client_id = int(parts[0])
  except ValueError:
    return
  currency_code = parts[1].strip().upper()

  if _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    await callback.answer("Пользователь заблокирован.", show_alert=True)
    return

  req_info = CARD_PAYMENT_REQUESTS.get(client_id) or {}
  suggested_amount = req_info.get("formatted_amount") or "14,942 ₽"
  symbol = req_info.get("symbol") or (CARD_CURRENCIES.get(currency_code, ("₽",))[0])

  await callback.answer()
  await state.set_state(StaffQuickReplyForm.waiting_card_bill)
  await state.update_data(
      target_client_id=client_id,
      card_currency_code=currency_code,
  )
  guide_text = (
      f"🧾 <b>Выставление счёта по карте</b> ({_format_user_badge(client_id)})\n\n"
      f"Введите сумму, банк и реквизиты в формате:\n"
      f"<code>Сумма: {suggested_amount}\n"
      f"Банк: Тбанк\n"
      f"Реквизиты: номер карты или телефона</code>\n\n"
      f"<i>Валюта клиента: <b>{currency_code}</b> ({symbol})</i>"
  )
  await callback.message.reply(guide_text, reply_markup=_cancel_button_keyboard(), parse_mode="HTML")


@router.message(StaffQuickReplyForm.waiting_card_bill, F.text)
async def process_staff_card_bill(message: Message, state: FSMContext):
  if not is_manager_authorized(message.from_user.id):
    return
  data = await state.get_data()
  target_client_id = data.get("target_client_id")
  currency_code = data.get("card_currency_code") or "RUB"
  if not target_client_id:
    await state.clear()
    await message.reply("❌ Не найден ID клиента.")
    return

  parsed = _parse_card_bill_input(message.text)
  if not parsed:
    await message.reply(
        "❌ Неверный формат. Укажите:\n"
        "<code>Сумма: 14,942 ₽\n"
        "Банк: Тбанк\n"
        "Реквизиты: номер карты или телефона</code>",
        parse_mode="HTML",
    )
    return

  amount_str, bank_str, requisites_str = parsed
  client_int_id = int(target_client_id)
  if _is_banned_fast(client_int_id, USER_MAPPING.get(client_int_id)):
    await state.clear()
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return

  await _activate_send_thread(message.bot, client_int_id, kind="order")
  journey = CLIENT_JOURNEY.get(client_int_id)
  if journey is not None:
    journey["step"] = "payment_method_selected"
    journey["step_label"] = STEP_LABELS["payment_method_selected"]
    journey["has_unpaid_active"] = True
    journey["order_status"] = "⏳ Ожидает перевода по карте"

  client_text = (
      "💳 <b>Реквизиты для оплаты картой</b>\n\n"
      f"• Сумма: <b>{amount_str}</b>\n"
      f"• Банк: <b>{bank_str}</b>\n"
      f"• Реквизиты: <code>{requisites_str}</code>\n\n"
      "⏳ <b>Перевод нужно сделать в течение 10 минут.</b>\n"
      "После оплаты нажмите кнопку ниже и прикрепите чек (скриншот или файл квитанции)."
  )
  client_kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="✅ Прикрепить чек", callback_data="ask_for_receipt", style="primary")],
          [InlineKeyboardButton(text="💬 Написать менеджеру", callback_data=f"client_reply_mgr_{client_int_id}", style="primary")],
      ]
  )

  try:
    await _deliver_to_client_safely(
        message.bot,
        target_user_id=client_int_id,
        text=client_text,
        reply_markup=client_kb,
    )
    await state.clear()
    await message.reply(
        f"✅ Реквизиты для оплаты картой отправлены клиенту <code>{client_int_id}</code>.",
        parse_mode="HTML",
    )
  except Exception as e:
    await message.reply(f"❌ Ошибка отправки реквизитов клиенту <code>{client_int_id}</code>: {e}", parse_mode="HTML")


# === МЕНЮ ТИКЕТОВ У МЕНЕДЖЕРА / АДМИНА ===
@router.callback_query(F.data.startswith("staff_ans_ticket_"))
async def cb_staff_answer_ticket(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  parts = callback.data.split("_")
  if len(parts) < 5:
    return
  kind = parts[3]
  try:
    client_id = int(parts[4])
  except ValueError:
    return

  if _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    await callback.answer("Пользователь заблокирован.", show_alert=True)
    return

  await callback.answer()
  await state.set_state(StaffQuickReplyForm.waiting_reply)
  await state.update_data(target_client_id=client_id, ticket_kind=kind)
  guide_text = (
      f"✍️ <b>Ответ клиенту</b> ({_format_user_badge(client_id)})\n\n"
      f"<b>Гайд:</b> Напишите текст ответа одним сообщением — он уйдёт клиенту с кнопками непрерывного диалога.\n\n"
      f"{_staff_commands_cheat_sheet()}"
  )
  await callback.message.reply(guide_text, reply_markup=_cancel_button_keyboard(), parse_mode="HTML")


@router.callback_query(F.data.startswith("staff_bill_ticket_"))
async def cb_staff_bill_ticket(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  parts = callback.data.split("_")
  if len(parts) < 5:
    return
  kind = parts[3]
  try:
    client_id = int(parts[4])
  except ValueError:
    return

  if _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    await callback.answer("Пользователь заблокирован.", show_alert=True)
    return

  await callback.answer()
  await state.set_state(StaffQuickReplyForm.waiting_bill)
  await state.update_data(target_client_id=client_id, ticket_kind=kind)
  guide_text = (
      f"🧾 <b>Выставление счёта клиенту</b> ({_format_user_badge(client_id)})\n\n"
      f"<b>Гайд:</b> Укажите услугу и сумму в долларах одним сообщением:\n"
      f"• <code>особый заказ 220$</code>\n"
      f"• <code>Доксинг 60$</code>\n\n"
      f"{_staff_commands_cheat_sheet()}"
  )
  await callback.message.reply(guide_text, reply_markup=_cancel_button_keyboard(), parse_mode="HTML")


@router.callback_query(F.data.startswith("staff_both_ticket_"))
async def cb_staff_both_ticket(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  parts = callback.data.split("_")
  if len(parts) < 5:
    return
  kind = parts[3]
  try:
    client_id = int(parts[4])
  except ValueError:
    return

  if _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    await callback.answer("Пользователь заблокирован.", show_alert=True)
    return

  await callback.answer()
  await state.set_state(StaffQuickReplyForm.waiting_reply_and_bill)
  await state.update_data(target_client_id=client_id, ticket_kind=kind)
  guide_text = (
      f"✍️🧾 <b>Ответ и выставление счёта клиенту</b> ({_format_user_badge(client_id)})\n\n"
      f"<b>Гайд:</b> Отправьте сообщение в формате:\n"
      f"Первая строка (или текст) — сообщение клиенту, а в конце укажите услугу и сумму, например:\n"
      f"<code>Задача оценена, берём в работу.\nособый заказ 220$</code>\n\n"
      f"{_staff_commands_cheat_sheet()}"
  )
  await callback.message.reply(guide_text, reply_markup=_cancel_button_keyboard(), parse_mode="HTML")


@router.message(StaffQuickReplyForm.waiting_reply, Command("cancel"))
@router.message(StaffQuickReplyForm.waiting_bill, Command("cancel"))
@router.message(StaffQuickReplyForm.waiting_reply_and_bill, Command("cancel"))
@router.message(StaffQuickReplyForm.waiting_card_bill, Command("cancel"))
async def cmd_cancel_staff_reply(message: Message, state: FSMContext):
  if not is_manager_authorized(message.from_user.id):
    return
  await state.clear()
  await message.reply("❌ Действие отменено.")


@router.message(StaffQuickReplyForm.waiting_reply, F.text)
async def process_staff_quick_reply(message: Message, state: FSMContext):
  if not is_manager_authorized(message.from_user.id):
    return
  data = await state.get_data()
  target_client_id = data.get("target_client_id")
  kind = data.get("ticket_kind") or "support"
  reply_text = message.text.strip()

  if not target_client_id:
    await state.clear()
    await message.reply("❌ Не найден ID клиента.")
    return

  client_int_id = int(target_client_id)
  if _is_banned_fast(client_int_id, USER_MAPPING.get(client_int_id)):
    await state.clear()
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return

  if is_pure_manager(message.from_user.id):
    forbidden_reason = _check_manager_forbidden_requisites(reply_text)
    if forbidden_reason:
      await message.reply(f"❌ Отправка запрещена: {forbidden_reason}.")
      return

  try:
    await _activate_send_thread(message.bot, client_int_id, kind=kind)
    await _deliver_to_client_safely(
        message.bot,
        target_user_id=client_int_id,
        text=f"💬 <b>Сообщение от менеджера:</b>\n\n{reply_text}",
        reply_markup=_client_send_thread_keyboard(client_int_id),
    )
    await state.clear()
    await message.reply(f"✅ Ответ отправлен клиенту <code>{client_int_id}</code>.", parse_mode="HTML")
  except Exception as e:
    await message.reply(f"❌ Ошибка отправки клиенту <code>{target_user_id}</code>: {e}", parse_mode="HTML")


@router.message(StaffQuickReplyForm.waiting_bill, F.text)
async def process_staff_quick_bill(message: Message, state: FSMContext):
  if not is_manager_authorized(message.from_user.id):
    return
  data = await state.get_data()
  target_client_id = data.get("target_client_id")
  if not target_client_id:
    await state.clear()
    await message.reply("❌ Не найден ID клиента.")
    return

  parsed = _parse_bill_input_text(message.text)
  if not parsed:
    await message.reply(
        "❌ Неверный формат. Укажите услугу и сумму, например: <code>особый заказ 220$</code>",
        parse_mode="HTML",
    )
    return

  service_name, amount = parsed
  client_int_id = int(target_client_id)
  if _is_banned_fast(client_int_id, USER_MAPPING.get(client_int_id)):
    await state.clear()
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return

  try:
    ok, status_msg = await _issue_bill_to_client(
        message.bot,
        staff_user_id=message.from_user.id,
        target_user_id=client_int_id,
        service_name=service_name,
        amount=amount,
    )
    if ok:
      await state.clear()
      await message.reply(status_msg, parse_mode="HTML")
    else:
      await message.reply(status_msg)
  except Exception as e:
    await message.reply(f"❌ Ошибка выставления счёта клиенту <code>{client_int_id}</code>: {e}", parse_mode="HTML")


@router.message(StaffQuickReplyForm.waiting_reply_and_bill, F.text)
async def process_staff_reply_and_bill(message: Message, state: FSMContext):
  if not is_manager_authorized(message.from_user.id):
    return
  data = await state.get_data()
  target_client_id = data.get("target_client_id")
  if not target_client_id:
    await state.clear()
    await message.reply("❌ Не найден ID клиента.")
    return

  lines = [ln.strip() for ln in message.text.strip().splitlines() if ln.strip()]
  if not lines:
    await message.reply("❌ Пустое сообщение.")
    return

  parsed = _parse_bill_input_text(lines[-1])
  if not parsed:
    await message.reply(
        "❌ В последней строке укажите услугу и сумму, например: <code>особый заказ 220$</code>",
        parse_mode="HTML",
    )
    return

  service_name, amount = parsed
  accompanying_text = "\n".join(lines[:-1]).strip() if len(lines) > 1 else None
  client_int_id = int(target_client_id)
  if _is_banned_fast(client_int_id, USER_MAPPING.get(client_int_id)):
    await state.clear()
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return

  try:
    ok, status_msg = await _issue_bill_to_client(
        message.bot,
        staff_user_id=message.from_user.id,
        target_user_id=client_int_id,
        service_name=service_name,
        amount=amount,
        accompanying_text=accompanying_text,
    )
    if ok:
      await state.clear()
      await message.reply(
          f"✅ Ответ и счёт отправлены клиенту <code>{client_int_id}</code> (<b>{service_name}</b> — <b>{_format_price(amount)}$</b>).",
          parse_mode="HTML",
      )
    else:
      await message.reply(status_msg)
  except Exception as e:
    await message.reply(f"❌ Ошибка отправки клиенту <code>{client_int_id}</code>: {e}", parse_mode="HTML")


@router.callback_query(F.data.startswith("staff_close_ticket_"))
async def cb_staff_close_ticket(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  parts = callback.data.split("_")
  if len(parts) < 5:
    return
  kind = parts[3]
  try:
    client_id = int(parts[4])
  except ValueError:
    return

  await state.clear()
  CLOSED_TICKETS.add((client_id, kind))
  PENDING_BILLS.pop(client_id, None)
  CARD_PAYMENT_REQUESTS.pop(client_id, None)
  asyncio.create_task(delete_pending_bill_db(client_id))
  journey = CLIENT_JOURNEY.get(client_id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["problem_kind"] = None
  await _close_send_thread(callback.bot, client_id, notify_client=False)

  await callback.answer("Обращение закрыто.")
  try:
    await callback.message.edit_reply_markup(reply_markup=None)
  except Exception:
    pass
  await callback.message.reply(f"🔒 Обращение клиента <code>{client_id}</code> закрыто.", parse_mode="HTML")


@router.callback_query(F.data.startswith("staff_set_work_"))
async def cb_staff_set_order_in_work(callback: CallbackQuery):
  if not is_manager_authorized(callback.from_user.id):
    return
  try:
    client_id = int(callback.data.split("_")[-1])
  except ValueError:
    return

  updated_count, service_names = await set_user_orders_in_work_db(client_id)
  if updated_count <= 0:
    await callback.answer("Заказы для обновления не найдены.", show_alert=True)
    return

  journey = CLIENT_JOURNEY.get(client_id)
  if journey is not None:
    journey["order_status"] = "⚙️ В работе"
    journey["has_unpaid_active"] = False

  services_label = ", ".join(f"<b>{s}</b>" for s in service_names) if service_names else "<b>ваш заказ</b>"
  if not _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    try:
      await callback.bot.send_message(
          chat_id=client_id,
          text=f"⚙️ Ваш заказ {services_label} переведён в статус: <b>В работе</b>.",
          parse_mode="HTML",
      )
    except Exception as e:
      logger.warning(f"Не удалось уведомить клиента {client_id} о статусе 'В работе': {e}")

  await callback.answer("Статус обновлён: В работе.")
  try:
    await callback.message.edit_reply_markup(reply_markup=_staff_order_or_special_keyboard(client_id, "order"))
  except Exception:
    pass
  await callback.message.reply(
      f"⚙️ Статус заказа клиента <code>{client_id}</code> ({services_label}) переведён в <b>В работе</b>.",
      parse_mode="HTML",
  )


@router.callback_query(F.data.startswith("staff_set_done_"))
async def cb_staff_set_order_completed(callback: CallbackQuery):
  if not is_manager_authorized(callback.from_user.id):
    return
  try:
    client_id = int(callback.data.split("_")[-1])
  except ValueError:
    return

  updated_count, service_names = await set_user_orders_completed_db(client_id)
  if updated_count <= 0:
    await callback.answer("Заказы для обновления не найдены.", show_alert=True)
    return

  journey = CLIENT_JOURNEY.get(client_id)
  if journey is not None:
    journey["order_status"] = "✅ Выполнен"
    journey["has_unpaid_active"] = False

  services_label = ", ".join(f"<b>{s}</b>" for s in service_names) if service_names else "<b>ваш заказ</b>"
  if not _is_banned_fast(client_id, USER_MAPPING.get(client_id)):
    try:
      await callback.bot.send_message(
          chat_id=client_id,
          text=f"✅ Ваш заказ {services_label} выполнен! Спасибо, что выбрали нас.",
          parse_mode="HTML",
      )
    except Exception as e:
      logger.warning(f"Не удалось уведомить клиента {client_id} о статусе 'Выполнен': {e}")

  await callback.answer("Статус обновлён: Выполнен.")
  try:
    await callback.message.edit_reply_markup(reply_markup=_staff_order_or_special_keyboard(client_id, "order"))
  except Exception:
    pass
  await callback.message.reply(
      f"✅ Статус заказа клиента <code>{client_id}</code> ({services_label}) обновлён на <b>Выполнен</b>.",
      parse_mode="HTML",
  )


@router.message(Command("work"))
async def cmd_manager_work(message: Message):
  if not is_manager_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply(
        "❌ Использование: `/work <user_id или @username>`\nПример: `/work 4324324`",
        parse_mode="Markdown",
    )
    return

  target_user_id = _resolve_user_target(args[1])
  if not target_user_id:
    await message.reply("❌ Пользователь не найден.")
    return

  updated_count, service_names = await set_user_orders_in_work_db(target_user_id)
  if updated_count <= 0:
    await message.reply(
        f"❌ У пользователя <code>{target_user_id}</code> не найдено заказов для перевода в статус «В работе».",
        parse_mode="HTML",
    )
    return

  journey = CLIENT_JOURNEY.get(target_user_id)
  if journey is not None:
    journey["order_status"] = "⚙️ В работе"
    journey["has_unpaid_active"] = False

  services_label = ", ".join(f"<b>{s}</b>" for s in service_names) if service_names else "<b>ваш заказ</b>"
  if not _is_banned_fast(target_user_id, USER_MAPPING.get(target_user_id)):
    try:
      await message.bot.send_message(
          chat_id=target_user_id,
          text=f"⚙️ Ваш заказ {services_label} переведён в статус: <b>В работе</b>.",
          parse_mode="HTML",
      )
    except Exception as e:
      logger.warning(f"Не удалось уведомить пользователя {target_user_id} о статусе заказа: {e}")

  await message.reply(
      f"✅ Статус заказа(ов) пользователя <code>{target_user_id}</code> переведен в <b>В работе</b> (обновлено записей: {updated_count}).",
      parse_mode="HTML",
  )


@router.message(Command("ban"))
async def cmd_ban_user(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply("❌ Использование: `/ban <user_id или @username>`", parse_mode="Markdown")
    return
  target_user_id = _resolve_user_target(args[1])
  if target_user_id:
    await ban_user_in_db(target_user_id)
    await _purge_user_active_processes(message.bot, target_user_id)
    await message.reply(
        f"✅ Пользователь с ID <code>{target_user_id}</code> заблокирован, все активные процессы остановлены.",
        parse_mode="HTML",
    )
  else:
    await message.reply("❌ Пользователь не найден.")


@router.message(Command("unban"))
async def cmd_unban_user(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply("❌ Использование: `/unban <user_id или @username>`", parse_mode="Markdown")
    return
  target_user_id = _resolve_user_target(args[1])
  if target_user_id:
    await unban_user_in_db(target_user_id)
    await message.reply(f"✅ Пользователь с ID <code>{target_user_id}</code> разблокирован.", parse_mode="HTML")
  else:
    await message.reply("❌ Пользователь не найден.")


@router.message(Command("ans"))
async def cmd_admin_answer(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=2)
  if len(args) < 3:
    await message.reply("❌ Использование: `/ans <user_id> <текст ответа>`", parse_mode="Markdown")
    return
  target_user_id_str = args[1].strip()
  reply_text = args[2].strip()
  if not target_user_id_str.isdigit():
    await message.reply("❌ Неверный ID пользователя.")
    return
  target_user_id = int(target_user_id_str)
  if _is_banned_fast(target_user_id, USER_MAPPING.get(target_user_id)):
    await message.reply("❌ Пользователь заблокирован, отправка отменена.")
    return
  try:
    await _activate_send_thread(message.bot, target_user_id, kind="support")
    await message.bot.send_message(
        chat_id=target_user_id,
        text=f"💬 <b>Сообщение от службы поддержки:</b>\n\n{reply_text}",
        reply_markup=_client_send_thread_keyboard(target_user_id),
        parse_mode="HTML",
    )
    await message.reply(f"✅ Ответ успешно отправлен пользователю <code>{target_user_id}</code>.", parse_mode="HTML")
  except Exception as e:
    await message.reply(f"❌ Ошибка отправки: {e}")


@router.message(F.from_user.id == ADMIN_ID, F.reply_to_message)
async def admin_reply_handler(message: Message, state: FSMContext):
  if not is_admin_authorized(message.from_user.id):
    return
  await state.clear()

  reply_msg = message.reply_to_message
  text_to_parse = (reply_msg.text or "") + (reply_msg.caption or "")

  match = re.search(r"\(?<code>(\d+)<\/code>\)?", text_to_parse)
  if not match:
    match = re.search(r"ID:\s*(\d+)", text_to_parse)
  if not match:
    match = re.search(r"\b(\d{6,12})\b", text_to_parse)

  if match:
    target_user_id = int(match.group(1))
    if _is_banned_fast(target_user_id, USER_MAPPING.get(target_user_id)):
      await message.reply("❌ Пользователь заблокирован, отправка отменена.")
      return
    try:
      await _activate_send_thread(message.bot, target_user_id, kind="support")
      await message.bot.send_message(
          chat_id=target_user_id,
          text=f"💬 <b>Сообщение от службы поддержки:</b>\n\n{message.text}",
          reply_markup=_client_send_thread_keyboard(target_user_id),
          parse_mode="HTML",
      )
      await message.reply(
          f"✅ Ответ отправлен пользователю <code>{target_user_id}</code>. Активный режим ответа сброшен.",
          parse_mode="HTML",
      )
    except Exception as e:
      await message.reply(f"❌ Не удалось отправить сообщение пользователю: {e}")
  else:
    await message.reply("❌ Не удалось определить ID пользователя из сообщения, на которое вы ответили.")


@router.message(Command("clear_cache"))
async def cmd_clear_cache(message: Message):
  global _BANNER_FILES_CACHE
  if not is_admin_authorized(message.from_user.id):
    return
  BANNER_CACHE.clear()
  _BANNER_FILES_CACHE = None
  await message.reply("✅ Кеш баннеров успешно очищен.")


@router.message(Command("list"))
async def cmd_list_stats(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return

  users_in_db_count, paid_orders_count, bans_count = await get_admin_list_stats()

  lines = [
      "📊 <b>Статистика бота (/list)</b>",
      f"• Пользователей в боте: <b>{users_in_db_count}</b>",
      f"• Оплаченных заказов: <b>{paid_orders_count}</b>",
      f"• Забаненных пользователей: <b>{bans_count}</b>",
  ]
  await message.reply("\n".join(lines), parse_mode="HTML")


# === CRYPTOBOT ИНТЕГРАЦИЯ ===
async def create_cryptobot_invoice(amount_usd: float, description: str):
  if not CRYPTO_BOT_TOKEN:
    return "", None
  url = "https://pay.crypt.bot/api/createInvoice"
  headers = {"Crypto-Pay-API-Token": CRYPTO_BOT_TOKEN}
  payload = {
      "asset": "USDT",
      "amount": str(amount_usd),
      "description": description,
      "payload": "order_payment",
  }
  try:
    session = await _get_http_session()
    async with session.post(url, json=payload, headers=headers) as resp:
      if resp.status == 200:
        data = await resp.json()
        if data.get("ok"):
          res = data["result"]
          return res["pay_url"], res["invoice_id"]
  except Exception as e:
    logger.error(f"Ошибка CryptoBot: {e}")
  return "", None


async def check_cryptobot_invoice_status(invoice_id: int) -> bool:
  if not CRYPTO_BOT_TOKEN or not invoice_id:
    return True
  url = "https://pay.crypt.bot/api/getInvoices"
  headers = {"Crypto-Pay-API-Token": CRYPTO_BOT_TOKEN}
  params = {"invoice_ids": str(invoice_id)}
  try:
    session = await _get_http_session()
    async with session.get(url, params=params, headers=headers) as resp:
      if resp.status == 200:
        data = await resp.json()
        if data.get("ok"):
          items = data.get("result", {}).get("items", [])
          if items:
            return items[0].get("status") == "paid"
  except Exception as e:
    logger.error(f"Ошибка проверки инвойса: {e}")
  return False


# === ФОНОВЫЕ ЗАДАЧИ ===
async def scheduled_broadcast(bot: Bot):
  while True:
    await asyncio.sleep(3600)
    now = datetime.datetime.now()
    banner_path = get_banner_path("special_offer.jpg")
    for user_id, last_time in list(KNOWN_USERS.items()):
      if _is_banned_fast(user_id, USER_MAPPING.get(user_id)):
        continue
      ref_time = LAST_BROADCAST.get(user_id) or last_time
      if ref_time is None or (now - ref_time).total_seconds() >= 48 * 3600:
        if _is_banned_fast(user_id, USER_MAPPING.get(user_id)):
          continue
        try:
          today = datetime.date.today()
          target_date = today + datetime.timedelta(days=3)
          months_ru = [
              "",
              "января",
              "февраля",
              "марта",
              "апреля",
              "мая",
              "июня",
              "июля",
              "августа",
              "сентября",
              "октября",
              "ноября",
              "декабря",
          ]
          text = (
              "✨ <b>Специальное предложение</b>\n\n"
              f"Действует персональная скидка -20% до <b>{target_date.day} {months_ru[target_date.month]}</b>.\n\n"
              "Ждем вас в боте 👇"
          )
          keyboard = InlineKeyboardMarkup(
              inline_keyboard=[
                  [InlineKeyboardButton(text="✨ Оформить заказ", callback_data="catalog_services", style="primary")],
                  [InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="danger")],
              ]
          )

          if "special_offer.jpg" in BANNER_CACHE:
            photo = BANNER_CACHE["special_offer.jpg"]
            await bot.send_photo(chat_id=user_id, photo=photo, caption=text, reply_markup=keyboard, parse_mode="HTML")
          elif banner_path:
            photo = FSInputFile(banner_path)
            sent = await bot.send_photo(chat_id=user_id, photo=photo, caption=text, reply_markup=keyboard, parse_mode="HTML")
            if sent.photo:
              BANNER_CACHE["special_offer.jpg"] = sent.photo[-1].file_id
          else:
            await bot.send_message(chat_id=user_id, text=text, reply_markup=keyboard, parse_mode="HTML")

          await save_last_broadcast_db(user_id, now)
          await asyncio.sleep(0.05)
        except Exception as e:
          logger.error(f"Ошибка рассылки: {e}")


async def delayed_abandoned_cart_reminder(bot: Bot, user_id: int, delay_seconds: float = 1200.0):
  try:
    if delay_seconds > 0:
      await asyncio.sleep(delay_seconds)
    if _is_banned_fast(user_id, USER_MAPPING.get(user_id)):
      ABANDONED_CHECKOUTS.pop(user_id, None)
      await delete_abandoned_reminder_db(user_id)
      return
    if not await _has_unpaid_order_or_bill(user_id):
      ABANDONED_CHECKOUTS.pop(user_id, None)
      await delete_abandoned_reminder_db(user_id)
      return
    if user_id in ABANDONED_CHECKOUTS:
      reminder_text = (
          "👋 <b>Завершите оформление заказа!</b>\n\nВы остановились на этапе оплаты. Возвращайтесь к заказу 👇"
      )
      keyboard = InlineKeyboardMarkup(
          inline_keyboard=[
              [InlineKeyboardButton(text="🛒 Вернуться к заказу", callback_data="back_to_payment_step", style="primary")],
              [InlineKeyboardButton(text="💬 Поддержка", callback_data="contact_admin", style="primary")],
          ]
      )

      banner_path = get_banner_path("abandoned_cart.jpg")
      if "abandoned_cart.jpg" in BANNER_CACHE:
        photo = BANNER_CACHE["abandoned_cart.jpg"]
        await bot.send_photo(chat_id=user_id, photo=photo, caption=reminder_text, reply_markup=keyboard, parse_mode="HTML")
      elif banner_path:
        photo = FSInputFile(banner_path)
        sent = await bot.send_photo(
            chat_id=user_id, photo=photo, caption=reminder_text, reply_markup=keyboard, parse_mode="HTML"
        )
        if sent.photo:
          BANNER_CACHE["abandoned_cart.jpg"] = sent.photo[-1].file_id
      else:
        await bot.send_message(chat_id=user_id, text=reminder_text, reply_markup=keyboard, parse_mode="HTML")

      ABANDONED_CHECKOUTS.pop(user_id, None)
      await delete_abandoned_reminder_db(user_id)
  except asyncio.CancelledError:
    pass


def get_order_details_text(data):
  return f"• Цель: <b>{data.get('target_username')}</b>\n"


# === ОБРАБОТЧИКИ КОМАНД ===
@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
  await track_user(message.from_user)
  await show_main_menu(message, state)


@router.message(Command("restart"))
async def cmd_restart(message: Message, state: FSMContext):
  await message.reply("🔄 Бот перезапущен, состояние очищено.")
  await show_main_menu(message, state)


@router.message(Command("order"))
async def cmd_order(message: Message, state: FSMContext):
  await track_user(message.from_user)
  user_id = message.from_user.id
  if user_id not in KNOWN_USERS:
    KNOWN_USERS[user_id] = datetime.datetime.now()
  await track_client_step(message.bot, message.from_user, "catalog")
  await state.set_state(OrderForm.service)
  progress_hdr = format_step_progress(1, 5, "Выбор услуги")
  text = f"{progress_hdr}🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(message, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.message(Command("my_orders"))
async def cmd_my_orders_msg(message: Message, state: FSMContext):
  await track_user(message.from_user)
  user_id = message.from_user.id
  orders = await get_user_orders_from_db(user_id)
  if not orders:
    text = "📋 <b>Мои заказы</b>\n\nУ вас пока нет активных или завершенных заказов."
  else:
    text = "📋 <b>История ваших заказов:</b>\n\n"
    for ord_data in orders:
      text += (
          f"<b>Заказ #{ord_data['id']}</b>\n"
          f"• Услуга: {ord_data['service_name']}\n"
          f"• Сумма: {_format_price(ord_data['total_price'])}$\n"
          f"• Статус: {ord_data['status']}\n\n"
      )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(message, state, "my_orders.jpg", text, keyboard)


@router.message(Command("reputation"))
async def cmd_reputation_msg(message: Message, state: FSMContext):
  await track_user(message.from_user)
  completed, in_progress, new_requests = get_reputation_stats()
  text = (
      "🛡 <b>Гарантия сервиса</b>\n\n"
      f"• Успешно выполнено задач: <b>{completed:,}</b>\n"
      f"• В активной работе: <b>{in_progress}</b>\n"
      f"• Новых заявок сегодня: <b>{new_requests}</b>\n\n"
      "<i>Конфиденциальность и безопасность гарантированы.</i>"
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(message, state, "reputation.jpg", text, keyboard)


@router.callback_query(F.data == "back_home")
async def back_home(callback: CallbackQuery, state: FSMContext):
  user_id = callback.from_user.id
  task = ABANDONED_CHECKOUTS.pop(user_id, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_abandoned_reminder_db(user_id))
  await show_main_menu(callback, state)


@router.callback_query(F.data == "about_service")
async def show_reputation(callback: CallbackQuery, state: FSMContext):
  completed, in_progress, new_requests = get_reputation_stats()
  text = (
      "🛡 <b>Гарантия сервиса</b>\n\n"
      f"• Успешно выполнено задач: <b>{completed:,}</b>\n"
      f"• В активной работе: <b>{in_progress}</b>\n"
      f"• Новых заявок сегодня: <b>{new_requests}</b>\n\n"
      "<i>Конфиденциальность и безопасность гарантированы.</i>"
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(callback, state, "reputation.jpg", text, keyboard)


@router.callback_query(F.data == "my_orders")
async def show_my_orders(callback: CallbackQuery, state: FSMContext):
  user_id = callback.from_user.id
  orders = await get_user_orders_from_db(user_id)
  if not orders:
    text = "📋 <b>Мои заказы</b>\n\nУ вас пока нет активных или завершенных заказов."
  else:
    text = "📋 <b>История ваших заказов:</b>\n\n"
    for ord_data in orders:
      text += (
          f"<b>Заказ #{ord_data['id']}</b>\n"
          f"• Услуга: {ord_data['service_name']}\n"
          f"• Сумма: {_format_price(ord_data['total_price'])}$\n"
          f"• Статус: {ord_data['status']}\n\n"
      )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_home", style="danger")]]
  )
  await render_step(callback, state, "my_orders.jpg", text, keyboard)


@router.callback_query(F.data == "contact_admin")
async def contact_admin_info(callback: CallbackQuery, state: FSMContext):
  await state.set_state(SupportForm.reason)
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Отмена", callback_data="back_home", style="primary")]]
  )
  text = (
      "💬 <b>Служба поддержки</b>\n\n"
      "Опишите вашу ситуацию или задайте вопрос (оплата, статус заказа и т.д.):"
  )
  await render_step(callback, state, "support.jpg", text, keyboard)


@router.message(SupportForm.reason, F.text)
async def process_support_reason(message: Message, state: FSMContext):
  await track_user(message.from_user)
  reason_val = message.text.strip()
  await state.update_data(reason=reason_val)
  await track_client_step(
      message.bot,
      message.from_user,
      (CLIENT_JOURNEY.get(message.from_user.id) or {}).get("step") or "catalog",
      problem_kind="support",
      problem_query=reason_val,
  )
  await state.set_state(SupportForm.photo)
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="⏩ Пропустить", callback_data="skip_support_photo", style="danger")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_support_reason", style="primary")],
      ]
  )
  text = "📸 Отправьте фото при необходимости или нажмите пропустить:"
  await render_step(message, state, "support.jpg", text, keyboard)


@router.callback_query(F.data == "back_to_support_reason")
async def back_to_support_reason(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  saved_reason = data.get("reason")
  await state.set_state(SupportForm.reason)
  hint = f"\n\n<i>Ранее введено:</i> <code>{saved_reason}</code>" if saved_reason else ""
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Отмена", callback_data="back_home", style="primary")]]
  )
  text = (
      "💬 <b>Служба поддержки</b>\n\n"
      f"Опишите вашу ситуацию или задайте вопрос (оплата, статус заказа и т.д.):{hint}"
  )
  await render_step(callback, state, "support.jpg", text, keyboard)


async def _send_support_ticket_to_staff(bot: Bot, user, reason_text: str, photo_id: str | None = None):
  if _is_banned_fast(user.id, user.username):
    return
  await _activate_send_thread(bot, user.id, kind="support")
  user_badge = _format_user_badge(user.id, user.username)
  journey_summary = await _build_client_journey_summary(user.id)
  ticket_text = (
      f"📩 <b>Новое обращение в поддержку</b>\n\n"
      f"• От кого: {user_badge}\n"
      f"• Вопрос: {reason_text}\n\n"
      f"{journey_summary}"
  )
  kb = _staff_support_keyboard(user.id)
  for uid in _get_staff_notify_ids():
    try:
      if photo_id:
        await bot.send_photo(chat_id=uid, photo=photo_id, caption=ticket_text, reply_markup=kb, parse_mode="HTML")
      else:
        await bot.send_message(chat_id=uid, text=ticket_text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
      logger.error(f"Ошибка отправки обращения в поддержку ({uid}): {e}")


@router.message(SupportForm.photo, F.photo)
async def process_support_photo(message: Message, state: FSMContext):
  await track_user(message.from_user)
  photo_id = message.photo[-1].file_id
  data = await state.get_data()
  reason_text = data.get("reason") or "Без описания"
  await _send_support_ticket_to_staff(message.bot, message.from_user, reason_text, photo_id=photo_id)
  text = "✅ Обращение отправлено! Специалист скоро свяжется с вами."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", text, keyboard)
  await state.clear()


@router.message(SupportForm.photo, F.text)
async def process_support_photo_text_fallback(message: Message, state: FSMContext):
  await track_user(message.from_user)
  data = await state.get_data()
  prev_reason = data.get("reason") or ""
  extra = message.text.strip()
  combined = f"{prev_reason}\n{extra}".strip() if prev_reason else extra
  await _send_support_ticket_to_staff(message.bot, message.from_user, combined, photo_id=None)
  text = "✅ Обращение отправлено! Специалист скоро свяжется с вами."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await state.clear()
  await render_step(message, state, "main.jpg", text, keyboard)


@router.callback_query(SupportForm.photo, F.data == "skip_support_photo")
async def skip_support_photo(callback: CallbackQuery, state: FSMContext):
  await track_user(callback.from_user)
  data = await state.get_data()
  reason_text = (
      data.get("reason")
      or (callback.message.caption if callback.message and callback.message.caption else "Обращение без текста")
  )
  await _send_support_ticket_to_staff(callback.bot, callback.from_user, reason_text, photo_id=None)
  text = "✅ Обращение отправлено! Специалист скоро свяжется с вами."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await state.clear()
  await render_step(callback, state, "main.jpg", text, keyboard)


# === КАТАЛОГ И ОФОРМЛЕНИЕ ЗАКАЗА (С ПОСЛЕДОВАТЕЛЬНЫМ ВОЗВРАТОМ И СОХРАНЕНИЕМ ДАННЫХ) ===
@router.callback_query(F.data.in_(["catalog_services", "start_order"]))
async def process_start_order(callback: CallbackQuery, state: FSMContext):
  user_id = callback.from_user.id
  task = ABANDONED_CHECKOUTS.pop(user_id, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_abandoned_reminder_db(user_id))
  await track_client_step(callback.bot, callback.from_user, "catalog")

  await state.set_state(OrderForm.service)
  progress_hdr = format_step_progress(1, 5, "Выбор услуги")
  text = f"{progress_hdr}🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(callback, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.callback_query(F.data == "back_to_catalog_keep_data")
async def back_to_catalog_keep_data(callback: CallbackQuery, state: FSMContext):
  """Возврат в каталог из шага ввода цели/описания с сохранением уже введённых данных в FSM."""
  await state.set_state(OrderForm.service)
  await track_client_step(callback.bot, callback.from_user, "catalog")
  progress_hdr = format_step_progress(1, 5, "Выбор услуги")
  text = f"{progress_hdr}🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(callback, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.callback_query(F.data == "back_to_special_desc")
async def back_to_special_desc(callback: CallbackQuery, state: FSMContext):
  """Возврат с шага ссылки особого заказа на шаг описания задачи с сохранением данных."""
  await _render_target_step(callback, state)


@router.callback_query(F.data == "back_to_special_link")
async def back_to_special_link(callback: CallbackQuery, state: FSMContext):
  """Возврат с финального подтверждения особого заказа на шаг ссылки с сохранением данных."""
  await _render_special_link_step(callback, state)


@router.callback_query(F.data == "back_to_target_step")
async def back_to_target_step(callback: CallbackQuery, state: FSMContext):
  """Возврат со сводки заказа на шаг ввода данных цели с сохранением данных."""
  data = await state.get_data()
  if not data.get("total_price") and data.get("special_task"):
    await _render_special_link_step(callback, state)
    return
  await _render_target_step(callback, state)


@router.callback_query(F.data == "back_from_payment")
async def back_from_payment(callback: CallbackQuery, state: FSMContext):
  """Последовательный возврат с экрана оплаты на предыдущий шаг (сводку заказа или каталог)."""
  data = await state.get_data()
  if data.get("service_name") and data.get("target_username"):
    await _render_summary_step(callback, state)
    return
  await state.set_state(OrderForm.service)
  progress_hdr = format_step_progress(1, 5, "Выбор услуги")
  text = f"{progress_hdr}🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(callback, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.callback_query(F.data == "back_to_payment_step")
async def back_to_payment_step(callback: CallbackQuery, state: FSMContext):
  await process_go_to_payment(callback, state)


@router.callback_query(OrderForm.service, F.data == "srv_special_order")
async def process_special_order_service(callback: CallbackQuery, state: FSMContext):
  service_name = "Особый заказ — Рассчитать стоимость"
  await state.update_data(
      service_name=service_name,
      total_price=0,
      base_price=0,
  )
  await track_client_step(
      callback.bot,
      callback.from_user,
      "service_selected",
      service_name=service_name,
      price=0,
      problem_kind="special",
      has_unpaid_active=True,
  )
  await _render_target_step(callback, state)


@router.callback_query(OrderForm.service, F.data.startswith("srv_"))
async def process_service(callback: CallbackQuery, state: FSMContext):
  parts = callback.data.split("_")
  base_price = int(parts[-1])
  service_name = " ".join(parts[1:-1]).replace("_", " ")
  final_price = float(base_price)

  await state.update_data(
      service_name=service_name,
      total_price=final_price,
      base_price=float(base_price),
  )
  await _lock_order_amount_for_user(
      callback.from_user.id,
      total_price=final_price,
      base_price=float(base_price),
      service_name=service_name,
  )
  await track_client_step(
      callback.bot,
      callback.from_user,
      "service_selected",
      service_name=service_name,
      price=final_price,
      has_unpaid_active=True,
  )
  await _render_target_step(callback, state)


@router.message(OrderForm.target_username, F.text)
async def process_target_username(message: Message, state: FSMContext):
  await track_user(message.from_user)
  data = await state.get_data()
  price = data.get("base_price") if data.get("base_price") is not None else data.get("total_price", 0)

  if not price:
    special_task_text = message.text.strip()
    await state.update_data(special_task=special_task_text)
    await track_client_step(
        message.bot,
        message.from_user,
        "target_entered",
        service_name=data.get("service_name"),
        price=0,
        target=special_task_text,
        special_details=special_task_text,
        problem_kind="special",
        problem_query=special_task_text,
        has_unpaid_active=True,
    )
    await _render_special_link_step(message, state)
    return

  target_val = message.text.strip()
  await state.update_data(target_username=target_val)
  updated_data = await state.get_data()
  ctx = await _get_payment_context(message.from_user.id, state)
  await _lock_order_amount_for_user(
      message.from_user.id,
      total_price=ctx["total_price"],
      base_price=ctx["base_price"],
      service_name=updated_data.get("service_name") or ctx["service_name"],
      target_username=target_val,
  )
  await track_client_step(
      message.bot,
      message.from_user,
      "summary",
      service_name=updated_data.get("service_name"),
      price=ctx["total_price"],
      target=target_val,
      has_unpaid_active=True,
  )
  await _render_summary_step(message, state)


@router.message(OrderForm.special_link, F.text)
async def process_special_order_link(message: Message, state: FSMContext):
  await track_user(message.from_user)
  link = message.text.strip()
  await state.update_data(special_link=link)
  data = await state.get_data()
  task_desc = data.get("special_task", "")
  combined_details = f"Задача: {task_desc} | Ссылка: {link}"
  await track_client_step(
      message.bot,
      message.from_user,
      "target_entered",
      service_name=data.get("service_name") or "Особый заказ",
      price=0,
      target=link,
      special_details=combined_details,
      problem_kind="special",
      problem_query=task_desc or link,
      has_unpaid_active=True,
  )
  await _render_special_confirm_step(message, state)


@router.callback_query(OrderForm.special_confirm, F.data == "submit_special_order")
async def process_submit_special_order(callback: CallbackQuery, state: FSMContext):
  await track_user(callback.from_user)
  data = await state.get_data()
  task_desc = data.get("special_task", "")
  link = data.get("special_link", "")
  user = callback.from_user
  user_badge = _format_user_badge(user.id, user.username)
  combined_details = f"Задача: {task_desc} | Ссылка: {link}"
  await track_client_step(
      callback.bot,
      user,
      "target_entered",
      service_name=data.get("service_name") or "Особый заказ",
      price=0,
      target=link,
      special_details=combined_details,
      problem_kind="special",
      problem_query=task_desc or link,
      has_unpaid_active=True,
  )
  await _activate_send_thread(callback.bot, user.id, kind="special")
  journey_summary = await _build_client_journey_summary(user.id)

  ticket_text = (
      f"🛠 <b>Заявка на особый заказ (Рассчитать стоимость)</b>\n\n"
      f"• Клиент: {user_badge}\n"
      f"• Задача: {task_desc}\n"
      f"• Ссылка: {link}\n\n"
      f"{journey_summary}\n\n"
      f"{_staff_commands_cheat_sheet()}"
  )
  kb = _staff_order_or_special_keyboard(user.id, "special")
  for uid in _get_staff_notify_ids():
    try:
      await callback.bot.send_message(chat_id=uid, text=ticket_text, reply_markup=kb, parse_mode="HTML")
    except Exception:
      pass

  text = "✅ Заявка отправлена менеджеру! В течение 25 минут с вами свяжется специалист для расчёта стоимости."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await state.clear()
  await render_step(callback, state, "main.jpg", text, keyboard)


@router.callback_query(F.data == "go_to_payment")
async def process_go_to_payment(callback: CallbackQuery, state: FSMContext):
  user_id = callback.from_user.id
  ctx = await _get_payment_context(user_id, state)
  total_price = ctx["total_price"]
  await _lock_order_amount_for_user(
      user_id,
      total_price=total_price,
      base_price=ctx["base_price"],
      service_name=ctx["service_name"],
      target_username=ctx["target_username"],
  )
  await track_client_step(
      callback.bot,
      callback.from_user,
      "payment_menu",
      service_name=ctx["service_name"],
      price=total_price,
      target=ctx["target_username"],
      has_unpaid_active=True,
  )

  if user_id in ABANDONED_CHECKOUTS:
    task = ABANDONED_CHECKOUTS.pop(user_id, None)
    if task:
      task.cancel()
  remind_at = datetime.datetime.now() + datetime.timedelta(seconds=1200)
  asyncio.create_task(save_abandoned_reminder_db(user_id, remind_at))
  ABANDONED_CHECKOUTS[user_id] = asyncio.create_task(
      delayed_abandoned_cart_reminder(callback.bot, user_id, delay_seconds=1200.0)
  )

  amount_line = f"💵 <b>Сумма к оплате: {_format_price(total_price)}$</b>"

  progress_hdr = format_step_progress(4, 5, "Способ оплаты")
  payment_text = (
      f"{progress_hdr}"
      "⏳ <b>Оплата заказа</b>\n\n"
      f"{amount_line}\n\n"
      "Выберите способ оплаты ниже 👇"
  )
  await render_step(callback, state, "payment.jpg", payment_text, _build_payment_keyboard())


@router.callback_query(F.data == "pay_card")
async def process_pay_card_select_currency(callback: CallbackQuery, state: FSMContext):
  ctx = await _get_payment_context(callback.from_user.id, state)
  total_price = ctx["total_price"]
  await state.update_data(payment_method="card")
  await track_client_step(
      callback.bot,
      callback.from_user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=total_price,
      target=ctx["target_username"],
      has_unpaid_active=True,
  )

  progress_hdr = format_step_progress(5, 5, "Выбор валюты карты")
  text = (
      f"{progress_hdr}"
      "💳 <b>Оплата картой</b>\n\n"
      f"💵 Сумма к оплате: <b>{_format_price(total_price)}$</b>\n\n"
      "Выберите валюту для получения реквизитов:"
  )
  await render_step(callback, state, "money.jpg", text, _build_card_currency_keyboard())


@router.callback_query(F.data.startswith("card_curr_"))
async def process_card_currency_chosen(callback: CallbackQuery, state: FSMContext):
  currency_code = callback.data.removeprefix("card_curr_").strip().upper()
  if currency_code not in CARD_CURRENCIES:
    return

  symbol, curr_btn_label, curr_name, _ = CARD_CURRENCIES[currency_code]
  user = callback.from_user
  ctx = await _get_payment_context(user.id, state)
  total_price_usd = ctx["total_price"]
  service_name = ctx["service_name"]
  target_username = ctx["target_username"]

  _, formatted_local_amount, _ = await convert_usd_to_currency(total_price_usd, currency_code)

  await state.update_data(
      payment_method="card",
      card_currency=currency_code,
      card_local_amount=formatted_local_amount,
  )
  await track_client_step(
      callback.bot,
      user,
      "payment_method_selected",
      service_name=service_name,
      price=total_price_usd,
      target=target_username,
      problem_kind="payment",
      problem_query=f"Запрос реквизитов картой ({curr_btn_label}): {formatted_local_amount}",
      has_unpaid_active=True,
      country=curr_name,
  )
  await _activate_send_thread(callback.bot, user.id, kind="payment")

  CARD_PAYMENT_REQUESTS[user.id] = {
      "currency_code": currency_code,
      "currency_label": curr_btn_label,
      "symbol": symbol,
      "usd_amount": total_price_usd,
      "formatted_amount": formatted_local_amount,
      "service_name": service_name,
      "target_username": target_username,
  }

  progress_hdr = format_step_progress(5, 5, f"Оплата картой ({curr_btn_label})")
  client_text = (
      f"{progress_hdr}"
      f"💳 <b>Оплата картой · {curr_name} ({curr_btn_label})</b>\n\n"
      f"💰 Сумма к оплате: <b>{formatted_local_amount}</b> (<code>{_format_price(total_price_usd)}$</code>)\n\n"
      "📩 Вы отправили запрос на получение реквизитов для оплаты.\n"
      "⏳ <b>Ожидайте на этом шаге 5–10 минут, не выходите с экрана оплаты.</b>\n"
      "Ниже появятся реквизиты для перевода."
  )
  client_kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="✅ Прикрепить чек", callback_data="ask_for_receipt", style="primary")],
          [InlineKeyboardButton(text="💬 Написать менеджеру", callback_data=f"client_reply_mgr_{user.id}", style="primary")],
          [InlineKeyboardButton(text="⬅️ Выбрать другую валюту", callback_data="pay_card", style="danger")],
      ]
  )
  await render_step(callback, state, "money.jpg", client_text, client_kb)

  user_badge = _format_user_badge(user.id, user.username)
  journey_summary = await _build_client_journey_summary(user.id, order_status_override="⏳ Запрошены реквизиты картой")
  staff_text = (
      f"💳 <b>Запрос реквизитов на оплату картой</b>\n\n"
      f"• Клиент: {user_badge}\n"
      f"• Валюта: <b>{curr_btn_label}</b> ({curr_name})\n"
      f"• Сумма к оплате: <b>{formatted_local_amount}</b> (<code>{_format_price(total_price_usd)}$</code>)\n\n"
      f"<b>Пример выставления счёта:</b>\n"
      f"<code>Сумма: {formatted_local_amount}\n"
      f"Банк: Тбанк\n"
      f"Реквизиты: номер карты или телефона</code>\n\n"
      f"{journey_summary}"
  )
  staff_kb = _staff_card_invoice_keyboard(user.id, currency_code)
  for uid in _get_staff_notify_ids():
    try:
      await callback.bot.send_message(chat_id=uid, text=staff_text, reply_markup=staff_kb, parse_mode="HTML")
    except Exception as e:
      logger.error(f"Ошибка отправки запроса реквизитов персоналу ({uid}): {e}")


@router.callback_query(F.data == "pay_stars")
async def process_pay_stars(callback: CallbackQuery, state: FSMContext):
  ctx = await _get_payment_context(callback.from_user.id, state)
  total_price = ctx["total_price"]
  service_name = ctx["service_name"]
  stars_amount = calculate_stars_for_usd(total_price)

  await state.update_data(payment_method="stars", stars_amount=stars_amount)
  await track_client_step(
      callback.bot,
      callback.from_user,
      "payment_method_selected",
      service_name=service_name,
      price=total_price,
      target=ctx["target_username"],
      has_unpaid_active=True,
      country="STARS",
  )

  progress_hdr = format_step_progress(5, 5, "Оплата в Telegram Stars")
  text = (
      f"{progress_hdr}"
      f"💵 <b>Сумма к оплате: {stars_amount} ⭐</b>\n\n"
      "Оплатите счёт в Telegram Stars ниже. После успешной оплаты заказ перейдёт в работу."
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")]]
  )
  await render_step(callback, state, "money.jpg", text, keyboard)

  try:
    await callback.bot.send_invoice(
        chat_id=callback.message.chat.id,
        title=service_name[:32],
        description=f"Оплата заказа: {service_name} ({_format_price(total_price)}$)",
        payload=f"order_stars:{callback.from_user.id}:{total_price}:{stars_amount}",
        provider_token="",
        currency="XTR",
        prices=[LabeledPrice(label=service_name[:64], amount=stars_amount)],
    )
  except Exception as e:
    logger.error(f"Ошибка отправки Stars инвойса: {e}")
    await callback.message.reply("❌ Не удалось выставить инвойс в Telegram Stars. Попробуйте позже или выберите другой способ.")


@router.pre_checkout_query()
async def process_stars_pre_checkout(pre_checkout_query: PreCheckoutQuery):
  await pre_checkout_query.answer(ok=True)


@router.message(F.successful_payment)
async def process_stars_successful_payment(message: Message, state: FSMContext):
  user = message.from_user
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_abandoned_reminder_db(user.id))

  ctx = await _get_payment_context(user.id, state)
  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username}"

  await add_order_to_db(user.id, service_name, total_price, "✅ Оплачено в Telegram Stars", target_info)
  PENDING_BILLS.pop(user.id, None)
  LOCKED_ORDER_AMOUNTS.pop(user.id, None)
  CARD_PAYMENT_REQUESTS.pop(user.id, None)
  asyncio.create_task(delete_pending_bill_db(user.id))
  await _activate_send_thread(message.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = "✅ Оплачено в Telegram Stars"

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = await _build_client_journey_summary(user.id, order_status_override="✅ Оплачено в Telegram Stars")
  for uid in notify_ids:
    try:
      await message.bot.send_message(
          chat_id=uid,
          text=(
              f"⭐ <b>Успешная оплата в Telegram Stars</b>\n\n"
              f"{summary_card}\n\n"
              f"{_staff_commands_cheat_sheet()}"
          ),
          reply_markup=order_kb,
          parse_mode="HTML",
      )
    except Exception:
      pass

  text = "✅ <b>Оплата подтверждена!</b>\n\nВаша заявка принята в работу."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", text, keyboard)
  await state.clear()


@router.callback_query(F.data == "pay_cryptobot")
async def process_pay_cryptobot(callback: CallbackQuery, state: FSMContext):
  ctx = await _get_payment_context(callback.from_user.id, state)
  total_price = ctx["total_price"]
  await track_client_step(
      callback.bot,
      callback.from_user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=total_price,
      target=ctx["target_username"],
      has_unpaid_active=True,
  )

  pay_url, inv_id = await create_cryptobot_invoice(total_price, "Оплата услуг")
  if not pay_url:
    await callback.answer("❌ Сервис недоступен.", show_alert=True)
    return

  await state.update_data(invoice_id=inv_id)
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="🔗 Оплатить счет", url=pay_url, style="primary")],
          [InlineKeyboardButton(text="✅ Проверить оплату", callback_data="cryptobot_check_success", style="danger")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")],
      ]
  )
  progress_hdr = format_step_progress(5, 5, "Оплата через CryptoBot")
  text = (
      f"{progress_hdr}"
      f"🤖 <b>CryptoBot</b>\n\n"
      f"💵 <b>Сумма к оплате: {_format_price(total_price)} USDT</b>\n\n"
      f"После оплаты нажмите кнопку проверки:"
  )
  await render_step(callback, state, "money.jpg", text, keyboard)


@router.callback_query(F.data == "cryptobot_check_success")
async def process_cryptobot_check(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  inv_id = data.get("invoice_id")

  is_paid = await check_cryptobot_invoice_status(inv_id)
  if not is_paid:
    await callback.answer("⏳ Платеж еще не поступил. Попробуйте через минуту.", show_alert=True)
    return

  user = callback.from_user
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_abandoned_reminder_db(user.id))

  ctx = await _get_payment_context(user.id, state)
  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username}"

  await add_order_to_db(user.id, service_name, total_price, "✅ Оплачено через CryptoBot", target_info)
  PENDING_BILLS.pop(user.id, None)
  LOCKED_ORDER_AMOUNTS.pop(user.id, None)
  CARD_PAYMENT_REQUESTS.pop(user.id, None)
  asyncio.create_task(delete_pending_bill_db(user.id))
  await _activate_send_thread(callback.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = "✅ Оплачено через CryptoBot"

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = await _build_client_journey_summary(user.id, order_status_override="✅ Оплачено через CryptoBot")
  for uid in notify_ids:
    try:
      await callback.bot.send_message(
          chat_id=uid,
          text=(
              f"🤖 <b>Успешная оплата CryptoBot</b>\n\n"
              f"{summary_card}\n\n"
              f"{_staff_commands_cheat_sheet()}"
          ),
          reply_markup=order_kb,
          parse_mode="HTML",
      )
    except Exception:
      pass

  text = "✅ <b>Оплата подтверждена!</b>\n\nВаша заявка принята в работу."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(callback, state, "main.jpg", text, keyboard)
  await state.clear()


@router.callback_query(F.data == "ask_for_receipt")
async def ask_for_receipt(callback: CallbackQuery, state: FSMContext):
  await state.set_state(OrderForm.receipt)
  ctx = await _get_payment_context(callback.from_user.id, state)
  await track_client_step(
      callback.bot,
      callback.from_user,
      "receipt_requested",
      service_name=ctx["service_name"],
      price=ctx["total_price"],
      target=ctx["target_username"],
      has_unpaid_active=True,
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")]]
  )
  progress_hdr = format_step_progress(5, 5, "Подтверждение оплаты")
  text = f"{progress_hdr}🧾 Отправьте фото чека или документ квитанции об оплате следующим сообщением:"
  await render_step(callback, state, "check.jpg", text, keyboard)


async def _finalize_receipt_submission(message: Message, state: FSMContext, media_type: str, file_id: str):
  user = message.from_user
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  asyncio.create_task(delete_abandoned_reminder_db(user.id))

  ctx = await _get_payment_context(user.id, state)
  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username}"

  order_status = "⚙️ В работе"
  await add_order_to_db(user.id, service_name, total_price, order_status, target_info)
  PENDING_BILLS.pop(user.id, None)
  LOCKED_ORDER_AMOUNTS.pop(user.id, None)
  CARD_PAYMENT_REQUESTS.pop(user.id, None)
  asyncio.create_task(delete_pending_bill_db(user.id))
  await _activate_send_thread(message.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = order_status

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = await _build_client_journey_summary(user.id, order_status_override=order_status)
  staff_caption = (
      f"🛒 <b>Получен чек — заказ в работе</b>\n\n"
      f"{summary_card}\n\n"
      f"{_staff_commands_cheat_sheet()}"
  )
  for uid in notify_ids:
    try:
      if media_type == "photo":
        await message.bot.send_photo(
            chat_id=uid,
            photo=file_id,
            caption=staff_caption,
            reply_markup=order_kb,
            parse_mode="HTML",
        )
      else:
        await message.bot.send_document(
            chat_id=uid,
            document=file_id,
            caption=staff_caption,
            reply_markup=order_kb,
            parse_mode="HTML",
        )
    except Exception:
      pass

  text = "✅ <b>Счёт оплачен! Ваш заказ в работе.</b>\n\nКвитанция получена, специалист уже приступил к выполнению задачи."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", text, keyboard)
  await state.clear()


@router.message(OrderForm.receipt, F.photo)
async def process_receipt_photo(message: Message, state: FSMContext):
  await _finalize_receipt_submission(message, state, media_type="photo", file_id=message.photo[-1].file_id)


@router.message(OrderForm.receipt, F.document)
async def process_receipt_document(message: Message, state: FSMContext):
  await _finalize_receipt_submission(message, state, media_type="document", file_id=message.document.file_id)


# === ЗАЩИТНЫЕ (FALLBACK) ХЕНДЛЕРЫ ===
@router.message(OrderForm.target_username)
async def fallback_target_username(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте текстовое сообщение с описанием задачи.")


@router.message(OrderForm.special_link)
async def fallback_special_link(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте текстовое сообщение со ссылкой на цель.")


@router.message(OrderForm.receipt)
async def fallback_order_receipt(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте фото чека или документ квитанции об оплате.")


@router.message(SupportForm.reason)
async def fallback_support_message(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте ваше сообщение текстовым форматом.")


# === WEB SERVER FOR RENDER / RAILWAY ===
async def handle_ping(request):
  return web.Response(text="Bot is running!")


async def start_web_server():
  app = web.Application()
  app.router.add_get("/", handle_ping)
  runner = web.AppRunner(app)
  await runner.setup()
  port = int(os.getenv("PORT", 10000))
  site = web.TCPSite(runner, "0.0.0.0", port)
  await site.start()


async def main():
  global DP_INSTANCE, _HTTP_SESSION
  await init_db()
  bot = Bot(token=BOT_TOKEN)
  await load_persistent_state(bot=bot)
  dp = Dispatcher()
  DP_INSTANCE = dp
  dp.include_router(router)

  try:
    await bot.set_my_commands([
        BotCommand(command="start", description="Главное меню"),
        BotCommand(command="order", description="Заказать услугу"),
        BotCommand(command="my_orders", description="Мои заказы"),
        BotCommand(command="reputation", description="Гарантия"),
    ])
  except Exception as e:
    logger.warning(f"Не удалось установить команды: {e}")

  asyncio.create_task(start_web_server())
  asyncio.create_task(scheduled_broadcast(bot))
  if ADMIN_ID:
    asyncio.create_task(preheat_banners_for_admin(bot, admin_id=ADMIN_ID))

  try:
    while True:
      try:
        logger.info("Запуск поллинга кибер-бота...")
        await dp.start_polling(
            bot,
            allowed_updates=[
                "message",
                "callback_query",
                "pre_checkout_query",
            ],
        )
      except Exception as e:
        logger.error(f"Ошибка поллинга: {e}. Переподключение через 0.5 секунды...")
        await asyncio.sleep(0.5)
  finally:
    if _HTTP_SESSION and not _HTTP_SESSION.closed:
      await _HTTP_SESSION.close()


if __name__ == "__main__":
  asyncio.run(main())

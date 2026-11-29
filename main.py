import asyncio
import datetime
import logging
import math
import os
import random
import re
import sqlite3
import uuid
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
from aiohttp import ClientSession, web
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

# Стоимость 1 звезды при выводе с баланса бота в USD (по умолчанию $0.013 за 1 Star)
STARS_WITHDRAW_RATE_env = os.getenv("STARS_WITHDRAW_USD_PER_STAR", "0.013")
try:
  STARS_WITHDRAW_USD_PER_STAR = float(STARS_WITHDRAW_RATE_env.replace(",", "."))
  if STARS_WITHDRAW_USD_PER_STAR <= 0:
    STARS_WITHDRAW_USD_PER_STAR = 0.013
except ValueError:
  STARS_WITHDRAW_USD_PER_STAR = 0.013

if not BOT_TOKEN:
  raise ValueError("❌ BOT_TOKEN не найден!")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PG_POOL = None
DP_INSTANCE: Dispatcher | None = None

PROMO_CODES: dict[str, int] = {
    "BLOODYEAR": 30,
    "ARENA10": 10,
    "ARENA15": 15,
    "ARENA20": 20,
    "ARENA25": 25,
    "ARENA30": 30,
    "ARENA40": 40,
    "ARENA50": 50,
    "FIRST10": 10,
    "FIRST15": 15,
    "FIRST20": 20,
    "FIRST25": 25,
    "FIRST30": 30,
    "FIRST50": 50,
    "START": 20,
}

PENDING_PROMO_REQUESTS: dict[str, dict] = {}
GRANTED_PROMO_DISCOUNTS: dict[int, dict] = {}


def usd_to_stars_for_withdrawal(amount_usd: float | int) -> int:
  """Переводит сумму заказа в USD в количество звёзд с учётом стоимости вывода."""
  amt = float(amount_usd)
  if amt <= 0:
    return 1
  return max(1, math.ceil(amt / STARS_WITHDRAW_USD_PER_STAR))


class OrderForm(StatesGroup):
  service = State()
  target_username = State()
  special_link = State()
  special_confirm = State()
  promocode = State()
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


# Словари и кэши в памяти (синхронизируются с БД)
KNOWN_USERS = {}
LAST_BROADCAST = {}
USER_MAPPING = {}
ABANDONED_CHECKOUTS = {}
CARD_DETAILS = []
CARD_POINTERS = {}
CRYPTO_WALLETS = []
CRYPTO_POINTERS = {}
BANNER_CACHE = {}
PENDING_BILLS = {}

# Активные треды / обращения и отслеживание шагов клиентов
ACTIVE_SEND_THREADS = {}  # client_id -> {"task": asyncio.Task | None, "expires_at": datetime.datetime | None, "closed": bool, "kind": str}
CLIENT_JOURNEY = {}  # user_id -> dict
UNPAID_FOLLOWUP_TASKS = {}  # user_id -> asyncio.Task
CLOSED_TICKETS = set()  # (client_id, ticket_kind)
UNPAID_ALERT_COUNTER = 0
UNPAID_ALERT_SENT_KEYS = set()  # (user_id, trigger_key)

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
    "payment_method_selected": "10. Выбор способа оплаты / реквизитов",
    "receipt_requested": "11. Ожидание отправки чека",
}

router = Router()


# === ИНИЦИАЛИЗАЦИЯ БД (PostgreSQL с fallback на SQLite) ===
def _init_sqlite_db():
  with sqlite3.connect("bot_database.db") as conn:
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
          CREATE TABLE IF NOT EXISTS card_details (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              details TEXT,
              bank TEXT,
              country TEXT,
              frozen_until TEXT
          )
      """
    )
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS crypto_wallets (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              address TEXT,
              asset TEXT,
              network TEXT,
              frozen_until TEXT
          )
      """
    )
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
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS promo_granted (
              user_id BIGINT PRIMARY KEY,
              promo_code TEXT,
              discount_pct INTEGER,
              granted_at TEXT
          )
      """
    )
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS promo_redemptions (
              user_id BIGINT PRIMARY KEY,
              promo_code TEXT,
              discount_pct INTEGER,
              redeemed_at TEXT
          )
      """
    )
    cursor.execute(
        """
          CREATE TABLE IF NOT EXISTS promo_requests (
              request_id TEXT PRIMARY KEY,
              user_id BIGINT,
              promo_code TEXT,
              discount_pct INTEGER,
              base_amount REAL,
              service_name TEXT,
              target_info TEXT,
              status TEXT,
              created_at TEXT
          )
      """
    )
    conn.commit()


async def init_db():
  global PG_POOL
  _init_sqlite_db()
  if DATABASE_URL and asyncpg:
    try:
      PG_POOL = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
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
              CREATE TABLE IF NOT EXISTS card_details (
                  id SERIAL PRIMARY KEY,
                  details TEXT,
                  bank TEXT,
                  country TEXT,
                  frozen_until TEXT
              )
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS crypto_wallets (
                  id SERIAL PRIMARY KEY,
                  address TEXT,
                  asset TEXT,
                  network TEXT,
                  frozen_until TEXT
              )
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
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS promo_granted (
                  user_id BIGINT PRIMARY KEY,
                  promo_code TEXT,
                  discount_pct INTEGER,
                  granted_at TEXT
              )
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS promo_redemptions (
                  user_id BIGINT PRIMARY KEY,
                  promo_code TEXT,
                  discount_pct INTEGER,
                  redeemed_at TEXT
              )
          """
        )
        await conn.execute(
            """
              CREATE TABLE IF NOT EXISTS promo_requests (
                  request_id TEXT PRIMARY KEY,
                  user_id BIGINT,
                  promo_code TEXT,
                  discount_pct INTEGER,
                  base_amount DOUBLE PRECISION,
                  service_name TEXT,
                  target_info TEXT,
                  status TEXT,
                  created_at TEXT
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


async def load_persistent_state(bot: Bot | None = None):
  USER_MAPPING.clear()
  KNOWN_USERS.clear()
  LAST_BROADCAST.clear()
  PENDING_PROMO_REQUESTS.clear()
  GRANTED_PROMO_DISCOUNTS.clear()

  if PG_POOL:
    async with PG_POOL.acquire() as conn:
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

      c_rows = await conn.fetch("SELECT details, bank, country, frozen_until FROM card_details")
      CARD_DETAILS.clear()
      for r in c_rows:
        CARD_DETAILS.append({
            "details": r["details"],
            "bank": r["bank"],
            "country": r["country"],
            "frozen_until": datetime.datetime.fromisoformat(r["frozen_until"]) if r["frozen_until"] else None,
        })

      w_rows = await conn.fetch("SELECT address, asset, network, frozen_until FROM crypto_wallets")
      CRYPTO_WALLETS.clear()
      for r in w_rows:
        CRYPTO_WALLETS.append({
            "address": r["address"],
            "asset": r["asset"],
            "network": r["network"],
            "frozen_until": datetime.datetime.fromisoformat(r["frozen_until"]) if r["frozen_until"] else None,
        })

      b_rows = await conn.fetch("SELECT user_id, service_name, total_price, target_username FROM pending_bills")
      PENDING_BILLS.clear()
      for r in b_rows:
        PENDING_BILLS[int(r["user_id"])] = {
            "service_name": r["service_name"],
            "total_price": float(r["total_price"]),
            "base_price": float(r["total_price"]),
            "target_username": r["target_username"],
        }

      rem_rows = await conn.fetch("SELECT user_id, remind_at FROM abandoned_reminders")
      reminders_data = [(int(r["user_id"]), r["remind_at"]) for r in rem_rows]

      pg_rows = await conn.fetch("SELECT user_id, promo_code, discount_pct, granted_at FROM promo_granted")
      for r in pg_rows:
        uid = int(r["user_id"])
        GRANTED_PROMO_DISCOUNTS[uid] = {
            "user_id": uid,
            "promo_code": r["promo_code"],
            "discount_pct": int(r["discount_pct"]),
            "granted_at": r["granted_at"],
        }

      pr_rows = await conn.fetch(
          """
            SELECT request_id, user_id, promo_code, discount_pct, base_amount,
                   service_name, target_info, status, created_at
            FROM promo_requests WHERE status = 'pending'
        """
      )
      for r in pr_rows:
        PENDING_PROMO_REQUESTS[r["request_id"]] = {
            "request_id": r["request_id"],
            "user_id": int(r["user_id"]),
            "promo_code": r["promo_code"],
            "discount_pct": int(r["discount_pct"]),
            "base_amount": float(r["base_amount"]),
            "service_name": r["service_name"],
            "target_info": r["target_info"],
            "status": r["status"],
            "created_at": r["created_at"],
        }
  else:
    with sqlite3.connect("bot_database.db") as conn:
      cursor = conn.cursor()
      for uid, uname, last_seen, last_broadcast in cursor.execute(
          "SELECT user_id, username, last_seen, last_broadcast FROM users"
      ).fetchall():
        uid_int = int(uid)
        _register_user_mapping(uid_int, uname)
        if last_seen:
          try:
            KNOWN_USERS[uid_int] = datetime.datetime.fromisoformat(last_seen)
          except Exception:
            KNOWN_USERS[uid_int] = datetime.datetime.now()
        if last_broadcast:
          try:
            LAST_BROADCAST[uid_int] = datetime.datetime.fromisoformat(last_broadcast)
          except Exception:
            pass

      for (uid,) in cursor.execute("SELECT DISTINCT user_id FROM orders WHERE user_id IS NOT NULL").fetchall():
        uid_int = int(uid)
        if uid_int not in USER_MAPPING:
          _register_user_mapping(uid_int, None)
        if uid_int not in KNOWN_USERS:
          KNOWN_USERS[uid_int] = datetime.datetime.now()

      CARD_DETAILS.clear()
      for details, bank, country, frozen_until in cursor.execute(
          "SELECT details, bank, country, frozen_until FROM card_details"
      ).fetchall():
        CARD_DETAILS.append({
            "details": details,
            "bank": bank,
            "country": country,
            "frozen_until": datetime.datetime.fromisoformat(frozen_until) if frozen_until else None,
        })

      CRYPTO_WALLETS.clear()
      for address, asset, network, frozen_until in cursor.execute(
          "SELECT address, asset, network, frozen_until FROM crypto_wallets"
      ).fetchall():
        CRYPTO_WALLETS.append({
            "address": address,
            "asset": asset,
            "network": network,
            "frozen_until": datetime.datetime.fromisoformat(frozen_until) if frozen_until else None,
        })

      PENDING_BILLS.clear()
      for uid, sname, price, tuser in cursor.execute(
          "SELECT user_id, service_name, total_price, target_username FROM pending_bills"
      ).fetchall():
        PENDING_BILLS[int(uid)] = {
            "service_name": sname,
            "total_price": float(price),
            "base_price": float(price),
            "target_username": tuser,
        }

      reminders_data = [
          (int(r[0]), r[1])
          for r in cursor.execute("SELECT user_id, remind_at FROM abandoned_reminders").fetchall()
      ]

      for uid, pcode, dpct, gat in cursor.execute(
          "SELECT user_id, promo_code, discount_pct, granted_at FROM promo_granted"
      ).fetchall():
        uid_int = int(uid)
        GRANTED_PROMO_DISCOUNTS[uid_int] = {
            "user_id": uid_int,
            "promo_code": pcode,
            "discount_pct": int(dpct),
            "granted_at": gat,
        }

      for row in cursor.execute(
          """
            SELECT request_id, user_id, promo_code, discount_pct, base_amount,
                   service_name, target_info, status, created_at
            FROM promo_requests WHERE status = 'pending'
        """
      ).fetchall():
        PENDING_PROMO_REQUESTS[row[0]] = {
            "request_id": row[0],
            "user_id": int(row[1]),
            "promo_code": row[2],
            "discount_pct": int(row[3]),
            "base_amount": float(row[4]),
            "service_name": row[5],
            "target_info": row[6],
            "status": row[7],
            "created_at": row[8],
        }

  for uid, promo_info in list(GRANTED_PROMO_DISCOUNTS.items()):
    if uid in PENDING_BILLS:
      base_p = float(PENDING_BILLS[uid].get("base_price") or PENDING_BILLS[uid].get("total_price") or 0)
      PENDING_BILLS[uid]["base_price"] = base_p
      PENDING_BILLS[uid]["total_price"] = _calculate_discounted_price(base_p, int(promo_info["discount_pct"]))
      PENDING_BILLS[uid]["promo_code"] = promo_info["promo_code"]
      PENDING_BILLS[uid]["discount_pct"] = int(promo_info["discount_pct"])

  if bot:
    now = datetime.datetime.now()
    for uid, remind_at_str in reminders_data:
      if await is_user_banned(uid, USER_MAPPING.get(uid)):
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
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          """
            INSERT INTO users (user_id, username, last_seen, last_broadcast)
            VALUES (?, ?, ?, NULL)
            ON CONFLICT(user_id) DO UPDATE SET
                username = COALESCE(excluded.username, users.username),
                last_seen = excluded.last_seen
        """,
          (user.id, clean_username, now_iso),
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
    with sqlite3.connect("bot_database.db") as conn:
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


async def save_abandoned_reminder_db(user_id: int, remind_at: datetime.datetime):
  if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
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
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          """
            INSERT INTO abandoned_reminders (user_id, remind_at)
            VALUES (?, ?)
            ON CONFLICT(user_id) DO UPDATE SET remind_at = excluded.remind_at
        """,
          (user_id, iso_str),
      )
      conn.commit()


async def delete_abandoned_reminder_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM abandoned_reminders WHERE user_id = $1", user_id)
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("DELETE FROM abandoned_reminders WHERE user_id = ?", (user_id,))
      conn.commit()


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
  with sqlite3.connect("bot_database.db") as conn:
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
  else:
    with sqlite3.connect("bot_database.db") as conn:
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


async def set_user_orders_in_work_db(user_id: int) -> tuple[int, list[str]]:
  return await set_user_orders_status_db(user_id, "⚙️ В работе")


async def set_user_orders_completed_db(user_id: int) -> tuple[int, list[str]]:
  return await set_user_orders_status_db(user_id, "✅ Выполнен")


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

  with sqlite3.connect("bot_database.db") as conn:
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

  with sqlite3.connect("bot_database.db") as conn:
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


async def get_users_and_bans_counts() -> tuple[int, int]:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      users_cnt = await conn.fetchval("SELECT COUNT(*) FROM users")
      bans_cnt = await conn.fetchval("SELECT COUNT(*) FROM banned_users")
      return int(users_cnt or 0), int(bans_cnt or 0)

  with sqlite3.connect("bot_database.db") as conn:
    cursor = conn.cursor()
    users_row = cursor.execute("SELECT COUNT(*) FROM users").fetchone()
    bans_row = cursor.execute("SELECT COUNT(*) FROM banned_users").fetchone()
    return int(users_row[0] if users_row else 0), int(bans_row[0] if bans_row else 0)


async def is_user_banned(user_id: int, username: str | None = None) -> bool:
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
          return True
      return False
  with sqlite3.connect("bot_database.db") as conn:
    cursor = conn.cursor()
    for tid in target_ids:
      cursor.execute("SELECT 1 FROM banned_users WHERE user_id = ?", (tid,))
      if cursor.fetchone() is not None:
        return True
    return False


async def ban_user_in_db(user_id: int):
  user_id = int(user_id)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("INSERT INTO banned_users (user_id) VALUES ($1) ON CONFLICT DO NOTHING", user_id)
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("INSERT OR IGNORE INTO banned_users (user_id) VALUES (?)", (user_id,))
      conn.commit()


async def unban_user_in_db(user_id: int):
  user_id = int(user_id)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM banned_users WHERE user_id = $1", user_id)
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("DELETE FROM banned_users WHERE user_id = ?", (user_id,))
      conn.commit()


async def _purge_user_active_processes(bot: Bot, user_id: int):
  """Полное отключение любой обработки пользователя при бане."""
  user_id = int(user_id)
  _cancel_unpaid_followup(user_id)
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
  await delete_pending_bill_db(user_id)

  for key in [k for k in CLOSED_TICKETS if k[0] == user_id]:
    CLOSED_TICKETS.discard(key)
  for key in [k for k in UNPAID_ALERT_SENT_KEYS if k[0] == user_id]:
    UNPAID_ALERT_SENT_KEYS.discard(key)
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
    with sqlite3.connect("bot_database.db") as conn:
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


async def delete_pending_bill_db(user_id: int):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM pending_bills WHERE user_id = $1", user_id)
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("DELETE FROM pending_bills WHERE user_id = ?", (user_id,))
      conn.commit()


# === ЛОГИКА ПРОМОКОДОВ (ПЕРВЫЙ ЗАКАЗ, ОДИН РАЗ, РУЧНОЕ ОДОБРЕНИЕ, СОХРАНЕНИЕ ДО ОПЛАТЫ) ===
async def _user_has_any_order_db(user_id: int) -> bool:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      cnt = await conn.fetchval("SELECT COUNT(*) FROM orders WHERE user_id = $1", int(user_id))
      return int(cnt or 0) > 0
  with sqlite3.connect("bot_database.db") as conn:
    row = conn.execute("SELECT COUNT(*) FROM orders WHERE user_id = ?", (int(user_id),)).fetchone()
    return int(row[0] if row else 0) > 0


async def _save_granted_promo_db(user_id: int, promo_code: str, discount_pct: int):
  uid = int(user_id)
  now_str = datetime.datetime.now().strftime("%d.%m.%Y %H:%M")
  GRANTED_PROMO_DISCOUNTS[uid] = {
      "user_id": uid,
      "promo_code": promo_code,
      "discount_pct": int(discount_pct),
      "granted_at": now_str,
  }
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
            INSERT INTO promo_granted (user_id, promo_code, discount_pct, granted_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (user_id) DO UPDATE SET
                promo_code = EXCLUDED.promo_code,
                discount_pct = EXCLUDED.discount_pct,
                granted_at = EXCLUDED.granted_at
        """,
          uid,
          promo_code,
          int(discount_pct),
          now_str,
      )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          """
            INSERT OR REPLACE INTO promo_granted (user_id, promo_code, discount_pct, granted_at)
            VALUES (?, ?, ?, ?)
        """,
          (uid, promo_code, int(discount_pct), now_str),
      )
      conn.commit()


async def _delete_granted_promo_db(user_id: int):
  uid = int(user_id)
  GRANTED_PROMO_DISCOUNTS.pop(uid, None)
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute("DELETE FROM promo_granted WHERE user_id = $1", uid)
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("DELETE FROM promo_granted WHERE user_id = ?", (uid,))
      conn.commit()


async def _get_active_granted_promo(user_id: int) -> dict | None:
  uid = int(user_id)
  if await _user_has_any_order_db(uid):
    if uid in GRANTED_PROMO_DISCOUNTS:
      await _delete_granted_promo_db(uid)
    return None
  if await _get_promo_redemption_db(uid):
    if uid in GRANTED_PROMO_DISCOUNTS:
      await _delete_granted_promo_db(uid)
    return None

  cached = GRANTED_PROMO_DISCOUNTS.get(uid)
  if cached:
    return cached

  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      row = await conn.fetchrow(
          "SELECT user_id, promo_code, discount_pct, granted_at FROM promo_granted WHERE user_id = $1",
          uid,
      )
      if row:
        info = {
            "user_id": int(row["user_id"]),
            "promo_code": row["promo_code"],
            "discount_pct": int(row["discount_pct"]),
            "granted_at": row["granted_at"],
        }
        GRANTED_PROMO_DISCOUNTS[uid] = info
        return info
  else:
    with sqlite3.connect("bot_database.db") as conn:
      row = conn.execute(
          "SELECT user_id, promo_code, discount_pct, granted_at FROM promo_granted WHERE user_id = ?",
          (uid,),
      ).fetchone()
      if row:
        info = {
            "user_id": int(row[0]),
            "promo_code": row[1],
            "discount_pct": int(row[2]),
            "granted_at": row[3],
        }
        GRANTED_PROMO_DISCOUNTS[uid] = info
        return info
  return None


async def _get_promo_redemption_db(user_id: int) -> dict | None:
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      row = await conn.fetchrow(
          "SELECT user_id, promo_code, discount_pct, redeemed_at FROM promo_redemptions WHERE user_id = $1",
          int(user_id),
      )
      if row:
        return {
            "user_id": int(row["user_id"]),
            "promo_code": row["promo_code"],
            "discount_pct": int(row["discount_pct"]),
            "redeemed_at": row["redeemed_at"],
        }
      return None
  with sqlite3.connect("bot_database.db") as conn:
    row = conn.execute(
        "SELECT user_id, promo_code, discount_pct, redeemed_at FROM promo_redemptions WHERE user_id = ?",
        (int(user_id),),
    ).fetchone()
    if row:
      return {
          "user_id": int(row[0]),
          "promo_code": row[1],
          "discount_pct": int(row[2]),
          "redeemed_at": row[3],
      }
    return None


async def _record_promo_redemption_db(user_id: int, promo_code: str, discount_pct: int):
  now_str = datetime.datetime.now().strftime("%d.%m.%Y %H:%M")
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
            INSERT INTO promo_redemptions (user_id, promo_code, discount_pct, redeemed_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (user_id) DO NOTHING
        """,
          int(user_id),
          promo_code,
          int(discount_pct),
          now_str,
      )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          """
            INSERT OR IGNORE INTO promo_redemptions (user_id, promo_code, discount_pct, redeemed_at)
            VALUES (?, ?, ?, ?)
        """,
          (int(user_id), promo_code, int(discount_pct), now_str),
      )
      conn.commit()


async def _consume_promo_discount_after_payment(user_id: int):
  """Списывает одноразовую скидку на первый заказ после оплаты услуги."""
  uid = int(user_id)
  granted = GRANTED_PROMO_DISCOUNTS.get(uid)
  if granted:
    await _record_promo_redemption_db(uid, granted["promo_code"], int(granted["discount_pct"]))
  await _delete_granted_promo_db(uid)

  journey = CLIENT_JOURNEY.get(uid)
  if journey is not None:
    journey.pop("promo_code", None)
    journey.pop("discount_pct", None)
    journey.pop("base_price", None)


async def _save_promo_request_db(req: dict):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          """
            INSERT INTO promo_requests (
                request_id, user_id, promo_code, discount_pct, base_amount,
                service_name, target_info, status, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (request_id) DO UPDATE SET status = EXCLUDED.status
        """,
          req["request_id"],
          int(req["user_id"]),
          req["promo_code"],
          int(req["discount_pct"]),
          float(req["base_amount"]),
          req["service_name"],
          req["target_info"],
          req["status"],
          req["created_at"],
      )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          """
            INSERT OR REPLACE INTO promo_requests (
                request_id, user_id, promo_code, discount_pct, base_amount,
                service_name, target_info, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
          (
              req["request_id"],
              int(req["user_id"]),
              req["promo_code"],
              int(req["discount_pct"]),
              float(req["base_amount"]),
              req["service_name"],
              req["target_info"],
              req["status"],
              req["created_at"],
          ),
      )
      conn.commit()


def _calculate_discounted_price(base_price: float | int, discount_pct: int) -> float:
  base = float(base_price)
  discounted = round(base * (1.0 - (int(discount_pct) / 100.0)), 2)
  if discounted < 0:
    discounted = 0.0
  if discounted.is_integer():
    return float(int(discounted))
  return discounted


async def add_card_db(details: str, bank: str, country: str):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          "INSERT INTO card_details (details, bank, country, frozen_until) VALUES ($1, $2, $3, NULL)",
          details,
          bank,
          country,
      )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          "INSERT INTO card_details (details, bank, country, frozen_until) VALUES (?, ?, ?, NULL)",
          (details, bank, country),
      )
      conn.commit()


async def add_crypto_wallet_db(address: str, asset: str, network: str):
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      await conn.execute(
          "INSERT INTO crypto_wallets (address, asset, network, frozen_until) VALUES ($1, $2, $3, NULL)",
          address,
          asset,
          network,
      )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute(
          "INSERT INTO crypto_wallets (address, asset, network, frozen_until) VALUES (?, ?, ?, NULL)",
          (address, asset, network),
      )
      conn.commit()


async def sync_crypto_wallets_db():
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      async with conn.transaction():
        await conn.execute("DELETE FROM crypto_wallets")
        for w in CRYPTO_WALLETS:
          await conn.execute(
              "INSERT INTO crypto_wallets (address, asset, network, frozen_until) VALUES ($1, $2, $3, $4)",
              w["address"],
              w["asset"],
              w["network"],
              w["frozen_until"].isoformat() if w["frozen_until"] else None,
          )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("DELETE FROM crypto_wallets")
      for w in CRYPTO_WALLETS:
        conn.execute(
            "INSERT INTO crypto_wallets (address, asset, network, frozen_until) VALUES (?, ?, ?, ?)",
            (
                w["address"],
                w["asset"],
                w["network"],
                w["frozen_until"].isoformat() if w["frozen_until"] else None,
            ),
        )
      conn.commit()


async def sync_card_details_db():
  if PG_POOL:
    async with PG_POOL.acquire() as conn:
      async with conn.transaction():
        await conn.execute("DELETE FROM card_details")
        for c in CARD_DETAILS:
          await conn.execute(
              "INSERT INTO card_details (details, bank, country, frozen_until) VALUES ($1, $2, $3, $4)",
              c["details"],
              c["bank"],
              c["country"],
              c["frozen_until"].isoformat() if c["frozen_until"] else None,
          )
  else:
    with sqlite3.connect("bot_database.db") as conn:
      conn.execute("DELETE FROM card_details")
      for c in CARD_DETAILS:
        conn.execute(
            "INSERT INTO card_details (details, bank, country, frozen_until) VALUES (?, ?, ?, ?)",
            (
                c["details"],
                c["bank"],
                c["country"],
                c["frozen_until"].isoformat() if c["frozen_until"] else None,
            ),
        )
      conn.commit()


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


# === ОТСЛЕЖИВАНИЕ ШАГОВ КЛИЕНТА И НЕОПЛАЧЕННЫХ ЗАКАЗОВ ===
async def _has_unpaid_order_or_bill(user_id: int) -> bool:
  """Проверяет наличие незавершённого заказа / счёта / выбранного пункта каталога без оплаты."""
  if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
    return False
  if user_id in PENDING_BILLS:
    return True
  journey = CLIENT_JOURNEY.get(user_id)
  if journey and (journey.get("has_unpaid_active") or journey.get("service_selected")):
    return True
  return False


def _next_unpaid_ticket_number() -> int:
  global UNPAID_ALERT_COUNTER
  UNPAID_ALERT_COUNTER += 1
  return UNPAID_ALERT_COUNTER


def _build_unpaid_screenshot_message(user_id: int, ticket_num: int, reason_note: str | None = None) -> str:
  j = CLIENT_JOURNEY.get(user_id) or {}
  pending_bill = PENDING_BILLS.get(user_id)
  uname = j.get("username") or USER_MAPPING.get(user_id)
  client_handle = f"@{uname.lstrip('@')}" if uname else f"ID: <code>{user_id}</code>"

  orders_count = 0
  try:
    with sqlite3.connect("bot_database.db") as conn:
      row = conn.execute("SELECT COUNT(*) FROM orders WHERE user_id = ?", (user_id,)).fetchone()
      if row:
        orders_count = int(row[0])
  except Exception:
    pass

  srv = pending_bill["service_name"] if pending_bill else (j.get("service_name") or "Не выбрана")
  price_val = pending_bill["total_price"] if pending_bill else j.get("price", 0)
  price_str = f"{_format_price(price_val)}$" if price_val else "Не указана"
  stage_str = j.get("step_label") or STEP_LABELS.get(j.get("step") or "catalog", "1. Каталог услуг")
  order_status_str = "Выставлен счёт" if pending_bill else (j.get("order_status") or "Не оплачен")
  first_seen_str = j.get("first_seen") or datetime.datetime.now().strftime("%d.%m.%Y %H:%M")
  last_active_dt = KNOWN_USERS.get(user_id)
  activity_str = last_active_dt.strftime("%d.%m.%Y %H:%M") if last_active_dt else datetime.datetime.now().strftime("%d.%m.%Y %H:%M")
  country_str = j.get("country") or "—"

  lines = [
      "⚠️ <b>Неоплаченный заказ — требуется ведение клиента</b>",
      f"📦 Обращение #{ticket_num} | Статус: 🟢 <b>Открыто</b>",
      "",
      f"• Клиент: {client_handle} (ID: <code>{user_id}</code>)",
      "• Статус: текущий заказ или счёт не оплачен.",
      "• Рекомендация: проведите клиента дальше по оплате или свяжитесь с ним.",
  ]
  if reason_note:
    lines.append(f"• Причина: {reason_note}")

  lines.extend([
      "",
      "📋 <b>Сводка по клиенту и заказу:</b>",
      f"• Клиент: {client_handle} | ID: <code>{user_id}</code>",
      f"• Услуга: <b>{srv}</b>",
      f"• Этап: <b>{stage_str}</b> | Статус заказа: 🧾 <b>{order_status_str}</b>",
      f"• Первый вход: <b>{first_seen_str}</b> | Активность: <b>{activity_str}</b>",
      f"• Заказов в истории: <b>{orders_count}</b>",
      f"• Страна: <b>{country_str}</b>",
      f"• Сумма: <b>{price_str}</b>",
  ])
  return "\n".join(lines)


async def _send_unpaid_order_manager_alert(
    bot: Bot,
    user_id: int,
    trigger_key: str,
    reason_note: str | None = None,
    allow_repeat_back: bool = False,
):
  """Отправляет уведомление о неоплаченном заказе менеджеру и админу строго один раз за заход на выбор способа оплаты."""
  if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
    return
  if not allow_repeat_back and (user_id, "unpaid") in CLOSED_TICKETS:
    return
  dedup_key = (user_id, trigger_key)
  if dedup_key in UNPAID_ALERT_SENT_KEYS:
    return

  j = CLIENT_JOURNEY.get(user_id) or {}
  if not (j.get("service_selected") or j.get("has_unpaid_active") or user_id in PENDING_BILLS):
    return

  cycle_seq = int(j.get("payment_cycle_seq", 0))
  cycle_sent_key = (user_id, f"payment_method_alert_cycle_{cycle_seq}")
  if cycle_sent_key in UNPAID_ALERT_SENT_KEYS:
    return

  UNPAID_ALERT_SENT_KEYS.add(dedup_key)
  UNPAID_ALERT_SENT_KEYS.add(cycle_sent_key)
  j["problem_kind"] = "unpaid"
  j["has_unpaid_active"] = True
  await _activate_send_thread(bot, user_id, kind="unpaid")

  ticket_num = _next_unpaid_ticket_number()
  msg_text = _build_unpaid_screenshot_message(user_id, ticket_num=ticket_num, reason_note=reason_note)
  kb = _staff_order_or_special_keyboard(user_id, "unpaid")

  for uid in _get_staff_notify_ids():
    try:
      if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
        return
      await bot.send_message(chat_id=uid, text=msg_text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
      logger.warning(f"Не удалось отправить уведомление о неоплаченном заказе ({uid}): {e}")


async def _unpaid_followup_job(bot: Bot, user_id: int, delay_seconds: float = 900.0, cycle_seq: int = 0):
  try:
    if delay_seconds > 0:
      await asyncio.sleep(delay_seconds)
    if UNPAID_FOLLOWUP_TASKS.get(user_id) is asyncio.current_task():
      UNPAID_FOLLOWUP_TASKS.pop(user_id, None)

    if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
      return

    if not await _has_unpaid_order_or_bill(user_id):
      return

    journey = CLIENT_JOURNEY.get(user_id) or {}
    if journey.get("step") != "payment_menu":
      return
    if int(journey.get("payment_cycle_seq", 0)) != cycle_seq:
      return

    stage_label = journey.get("step_label") or STEP_LABELS["payment_menu"]
    await _send_unpaid_order_manager_alert(
        bot=bot,
        user_id=user_id,
        trigger_key=f"payment_method_timeout_15m_cycle_{cycle_seq}",
        reason_note=f"прошло 15 минут бездействия на этапе выбора способа оплаты («{stage_label}»), оплата не поступила.",
        allow_repeat_back=True,
    )
  except asyncio.CancelledError:
    pass


def _cancel_unpaid_followup(user_id: int):
  task = UNPAID_FOLLOWUP_TASKS.pop(user_id, None)
  if task:
    task.cancel()


def _schedule_unpaid_followup(bot: Bot, user_id: int, delay_seconds: float = 900.0, cycle_seq: int = 0):
  _cancel_unpaid_followup(user_id)
  UNPAID_FOLLOWUP_TASKS[user_id] = asyncio.create_task(
      _unpaid_followup_job(bot, user_id, delay_seconds=delay_seconds, cycle_seq=cycle_seq)
  )


async def _handle_payment_method_back_unpaid_alert(bot: Bot, user):
  """Вызывается при нажатии 'Назад' на этапе выбора способа оплаты — ровно один раз за этот заход."""
  if not user:
    return
  uid = user.id
  if await is_user_banned(uid, user.username):
    return
  j = CLIENT_JOURNEY.get(uid) or {}
  if j.get("step") != "payment_menu":
    return
  if not (j.get("service_selected") or j.get("has_unpaid_active") or uid in PENDING_BILLS):
    return
  if j.get("order_status") in {
      "✅ Оплачено через CryptoBot",
      "✅ Оплачено звёздами (XTR)",
      "⏳ Ожидает проверки чека",
      "⚙️ В работе",
      "✅ Выполнен",
  }:
    return
  _cancel_unpaid_followup(uid)
  j["has_unpaid_active"] = True
  cycle_seq = int(j.get("payment_cycle_seq", 0))
  await _send_unpaid_order_manager_alert(
      bot=bot,
      user_id=uid,
      trigger_key=f"payment_method_back_cycle_{cycle_seq}",
      reason_note="клиент нажал «Назад» на этапе выбора способа оплаты без оплаты.",
      allow_repeat_back=True,
  )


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
  if await is_user_banned(user.id, user.username):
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

  payment_cycle_seq = int(prev.get("payment_cycle_seq", 0))
  if step_key == "payment_menu" and prev.get("step") != "payment_menu":
    payment_cycle_seq += 1

  granted = await _get_active_granted_promo(uid)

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
      "service_name": service_name if service_name is not None else prev.get("service_name", "—"),
      "price": price if price is not None else prev.get("price", 0),
      "target": target if target is not None else prev.get("target", "—"),
      "special_details": special_details if special_details is not None else prev.get("special_details", "—"),
      "order_status": order_status if order_status is not None else prev.get("order_status", "Не оформлен"),
      "problem_kind": problem_kind if problem_kind is not None else prev.get("problem_kind"),
      "problem_query": problem_query if problem_query is not None else prev.get("problem_query"),
      "has_unpaid_active": unpaid_flag,
      "payment_cycle_seq": payment_cycle_seq,
      "promo_code": granted["promo_code"] if granted else None,
      "discount_pct": int(granted["discount_pct"]) if granted else 0,
      "updated_at": datetime.datetime.now().strftime("%d.%m %H:%M"),
  }

  if step_key == "payment_menu" and unpaid_flag:
    _schedule_unpaid_followup(bot, uid, delay_seconds=900.0, cycle_seq=payment_cycle_seq)
  elif step_key != "payment_menu":
    _cancel_unpaid_followup(uid)


def _build_client_journey_summary(user_id: int, order_status_override: str | None = None) -> str:
  j = CLIENT_JOURNEY.get(user_id) or {}
  pending_bill = PENDING_BILLS.get(user_id)
  orders_count = 0
  last_order_status = None
  try:
    with sqlite3.connect("bot_database.db") as conn:
      row = conn.execute("SELECT COUNT(*) FROM orders WHERE user_id = ?", (user_id,)).fetchone()
      if row:
        orders_count = int(row[0])
      last_row = conn.execute(
          "SELECT status, service_name, total_price, target_info FROM orders WHERE user_id = ? ORDER BY id DESC LIMIT 1",
          (user_id,),
      ).fetchone()
      if last_row:
        last_order_status = last_row[0]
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


# === КЛАВИАТУРЫ ОБРАЩЕНИЙ, ЗАКАЗОВ И НЕПРЕРЫВНОЙ ПЕРЕПИСКИ ===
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


def _staff_ticket_keyboard(client_id: int, ticket_kind: str) -> InlineKeyboardMarkup:
  if ticket_kind == "payment":
    return _staff_payment_help_keyboard(client_id)
  if ticket_kind == "support":
    return _staff_support_keyboard(client_id)
  return _staff_order_or_special_keyboard(client_id, ticket_kind)


def _staff_paid_order_keyboard(client_id: int) -> InlineKeyboardMarkup:
  return _staff_order_or_special_keyboard(client_id, "order")


async def _auto_close_send_thread(bot: Bot, client_id: int, delay_seconds: float = 3600.0):
  return


async def _activate_send_thread(bot: Bot, client_id: int, kind: str = "send"):
  if await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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
  if notify_client and not await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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
    await asyncio.sleep(0.4)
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

  granted = await _get_active_granted_promo(target_user_id)
  base_amount = float(amount)
  if granted:
    discount_pct = int(granted["discount_pct"])
    promo_code = granted["promo_code"]
    final_amount = _calculate_discounted_price(base_amount, discount_pct)
  else:
    discount_pct = 0
    promo_code = None
    final_amount = base_amount

  prev_target = (CLIENT_JOURNEY.get(target_user_id) or {}).get("target") or "По счету менеджера"
  bill_obj = {
      "service_name": service_name,
      "total_price": final_amount,
      "base_price": base_amount,
      "promo_code": promo_code,
      "discount_pct": discount_pct,
      "target_username": prev_target,
  }
  PENDING_BILLS[target_user_id] = bill_obj
  await save_pending_bill_db(target_user_id, bill_obj)
  await _activate_send_thread(bot, target_user_id, kind="bill")

  journey = CLIENT_JOURNEY.get(target_user_id)
  if journey is not None:
    cycle_seq = int(journey.get("payment_cycle_seq", 0)) + 1
    journey["payment_cycle_seq"] = cycle_seq
    journey["step"] = "payment_menu"
    journey["step_label"] = STEP_LABELS["payment_menu"]
    journey["service_name"] = service_name
    journey["price"] = final_amount
    journey["base_price"] = base_amount
    journey["promo_code"] = promo_code
    journey["discount_pct"] = discount_pct
    journey["has_unpaid_active"] = True
    journey["service_selected"] = True
    journey["order_status"] = "⏳ Ожидает оплаты счёта"
  else:
    cycle_seq = 1

  _schedule_unpaid_followup(bot, target_user_id, delay_seconds=900.0, cycle_seq=cycle_seq)

  if promo_code and discount_pct > 0 and base_amount > final_amount:
    price_line = (
        f"• К оплате: <s>{_format_price(base_amount)}$</s> → <b>{_format_price(final_amount)}$</b> "
        f"<i>(промокод <b>{promo_code}</b> -{discount_pct}%)</i>"
    )
  else:
    price_line = f"• К оплате: <b>{_format_price(final_amount)}$</b>"

  parts_text = []
  if accompanying_text:
    parts_text.append(f"💬 <b>Сообщение от менеджера:</b>\n{accompanying_text}\n")
  parts_text.append(
      f"🧾 <b>Вам выставлен счет на {service_name}</b>\n\n"
      f"• Услуга: <b>{service_name}</b>\n"
      f"{price_line}\n\n"
      f"Выберите способ оплаты ниже или примените промокод (на первый заказ):"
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


def _build_catalog_keyboard() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="🔍 Доксинг — 10$", callback_data="srv_Доксинг_10", style="primary")],
          [InlineKeyboardButton(text="💣 Снос Telegram аккаунта — 30$", callback_data="srv_Снос_Telegram_аккаунта_30", style="danger")],
          [InlineKeyboardButton(text="⚡️ DDos-атака сайта — 60$", callback_data="srv_DDos-атака_сайта_60", style="danger")],
          [InlineKeyboardButton(text="📸 Взлом Instagram — 80$", callback_data="srv_Взлом_Instagram_80", style="primary")],
          [InlineKeyboardButton(text="💬 Взлом Telegram аккаунта — 100$", callback_data="srv_Взлом_Telegram_аккаунта_100", style="danger")],
          [InlineKeyboardButton(text="🪪 Слив базы сайта — 150$", callback_data="srv_Слив_базы_сайта_150", style="danger")],
          [InlineKeyboardButton(text="💣 Снос TG канала или бота — 200$", callback_data="srv_Снос_TG_канала_или_бота_200", style="primary")],
          [InlineKeyboardButton(text="🌐 Снос сайта — 300$", callback_data="srv_Снос_сайта_300", style="danger")],
          [InlineKeyboardButton(text="🛠 Особый заказ — Рассчитать стоимость", callback_data="srv_special_order", style="primary")],
          [InlineKeyboardButton(text="📖 О услугах", url="https://telegra.ph/Podrobnyj-gajd-po-uslugam-i-oformleniyu-zakaza-11-20-2")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_home", style="danger")],
      ]
  )


async def _get_payment_context(user_id: int, state: FSMContext) -> dict:
  data = await state.get_data()
  bill = PENDING_BILLS.get(user_id, {})
  granted = await _get_active_granted_promo(user_id)

  raw_price = data.get("total_price")
  if raw_price is None:
    raw_price = bill.get("total_price", 60)

  base_price = data.get("base_price")
  if base_price is None:
    base_price = bill.get("base_price", raw_price)

  if granted:
    promo_code = granted["promo_code"]
    discount_pct = int(granted["discount_pct"])
  else:
    promo_code = None
    discount_pct = 0

  if promo_code and discount_pct > 0:
    final_price = _calculate_discounted_price(base_price, discount_pct)
  else:
    final_price = float(raw_price)
    base_price = float(base_price)

  service_name = data.get("service_name") or bill.get("service_name") or "Особый заказ"
  target_username = data.get("target_username") or bill.get("target_username") or "По счету менеджера"
  payment_method = data.get("payment_method") or "card"
  return {
      "total_price": final_price,
      "base_price": float(base_price),
      "promo_code": promo_code,
      "discount_pct": discount_pct,
      "service_name": service_name,
      "target_username": target_username,
      "payment_method": payment_method,
  }


def _format_amount_with_promo(ctx: dict) -> str:
  total_price = ctx["total_price"]
  base_price = ctx.get("base_price", total_price)
  promo_code = ctx.get("promo_code")
  discount_pct = int(ctx.get("discount_pct") or 0)
  if promo_code and discount_pct > 0 and float(base_price) > float(total_price):
    return (
        f"<s>{_format_price(base_price)}$</s> → <b>{_format_price(total_price)}$</b> "
        f"<b>(-{discount_pct}%)</b>"
    )
  return f"<b>{_format_price(total_price)}$</b>"


def _build_payment_keyboard() -> InlineKeyboardMarkup:
  return InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(text="💳 Рубли (RUB)", callback_data="pay_currency_RUB", style="primary"),
              InlineKeyboardButton(text="💳 Гривны (UAH)", callback_data="pay_currency_UAH", style="danger"),
          ],
          [
              InlineKeyboardButton(text="💳 Тенге (KZT)", callback_data="pay_currency_KZT", style="primary"),
          ],
          [InlineKeyboardButton(text="⭐️ Оплата звёздами", callback_data="pay_stars", style="primary")],
          [InlineKeyboardButton(text="🤖 Оплата через CryptoBot", callback_data="pay_cryptobot", style="primary")],
          [InlineKeyboardButton(text="🪙 Реквизиты (Крипта)", callback_data="crypto_expert", style="danger")],
          [InlineKeyboardButton(text="🎟 Промокод", callback_data="enter_promocode", style="primary")],
          [InlineKeyboardButton(text="💬 Нужна помощь", callback_data="payment_help_manager", style="primary")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_from_payment", style="danger")],
      ]
  )


# === MIDDLEWARE ДЛЯ ПРОВЕРКИ БАНА ===
@router.message.middleware()
async def ban_middleware(handler, event, data):
  if event.from_user:
    if is_admin_authorized(event.from_user.id) and event.text and event.text.strip().startswith("/unban"):
      return await handler(event, data)
    if await is_user_banned(event.from_user.id, event.from_user.username):
      return
  return await handler(event, data)


@router.callback_query.middleware()
async def ban_callback_middleware(handler, event, data):
  if event.from_user and await is_user_banned(event.from_user.id, event.from_user.username):
    return
  return await handler(event, data)


async def track_user(user):
  if user:
    if await is_user_banned(user.id, user.username):
      return
    _register_user_mapping(user.id, user.username)
    await save_user_to_db(user)


# === ВАЛЮТЫ ДЛЯ ОПЛАТЫ КАРТОЙ / БАНКОВСКИМ ПЕРЕВОДОМ ===
CURRENCY_CONFIG = {
    "RUB": {"country": "Россия", "name": "Рубли (RUB)", "symbol": "₽"},
    "BYN": {"country": "Беларусь", "name": "BYN", "symbol": "BYN"},
    "UAH": {"country": "Украина", "name": "Гривны (UAH)", "symbol": "грн."},
    "KZT": {"country": "Казахстан", "name": "Тенге (KZT)", "symbol": "₸"},
}

# === КРИПТОСЕТИ ===
CRYPTO_NETWORKS = {
    "trc20": {
        "name": "USDT (TRC-20)",
        "asset": "USDT",
        "network": "TRC-20",
    },
    "bep20": {
        "name": "USDT (BEP-20)",
        "asset": "USDT",
        "network": "BEP-20",
    },
    "ton": {
        "name": "USDT (TON)",
        "asset": "USDT",
        "network": "TON",
    },
    "btc": {
        "name": "Bitcoin (BTC)",
        "asset": "BTC",
        "network": "Bitcoin",
    },
}


def _normalize_network(net_str: str) -> str:
  return re.sub(r"[^a-z0-9]", "", net_str.lower())


def get_next_card(country: str):
  now = datetime.datetime.now()
  active = []
  for card in CARD_DETAILS:
    if card["country"].lower() == country.lower():
      if card["frozen_until"] and card["frozen_until"] > now:
        continue
      if card["frozen_until"] and card["frozen_until"] <= now:
        card["frozen_until"] = None
      active.append(card)
  if not active:
    return None
  if country not in CARD_POINTERS:
    CARD_POINTERS[country] = 0
  index = CARD_POINTERS[country] % len(active)
  chosen_card = active[index]
  CARD_POINTERS[country] = (index + 1) % len(active)
  return chosen_card


def _find_matching_wallets(net_key: str):
  net_info = CRYPTO_NETWORKS.get(net_key)
  if not net_info:
    return []
  target_net = _normalize_network(net_info["network"])
  target_asset = net_info["asset"].upper()
  now = datetime.datetime.now()
  active = []
  for wallet in CRYPTO_WALLETS:
    w_net = _normalize_network(wallet["network"])
    w_asset = wallet["asset"].upper()
    matched = (w_net == target_net and w_asset == target_asset) or (
        net_key == "ton" and w_net == "ton" and w_asset == "USDT"
    )
    if matched:
      if wallet["frozen_until"] and wallet["frozen_until"] > now:
        continue
      if wallet["frozen_until"] and wallet["frozen_until"] <= now:
        wallet["frozen_until"] = None
      active.append(wallet)
  return active


def get_next_crypto_wallet(net_key: str):
  active = _find_matching_wallets(net_key)
  if not active:
    return None
  if net_key not in CRYPTO_POINTERS:
    CRYPTO_POINTERS[net_key] = 0
  index = CRYPTO_POINTERS[net_key] % len(active)
  chosen = active[index]
  CRYPTO_POINTERS[net_key] = (index + 1) % len(active)
  return chosen


async def get_exchange_rate(target_currency: str) -> float:
  url = "https://open.er-api.com/v6/latest/USD"
  try:
    async with ClientSession() as session:
      async with session.get(url, timeout=5) as response:
        if response.status == 200:
          data = await response.json()
          rates = data.get("rates", {})
          if target_currency in rates:
            return float(rates[target_currency])
  except Exception as e:
    logger.warning(f"Не удалось получить курс для {target_currency}: {e}")

  fallback_rates = {
      "RUB": 95.0,
      "BYN": 3.3,
      "KZT": 480.0,
      "UAH": 41.5,
  }
  return fallback_rates.get(target_currency, 1.0)


# === РЕПУТАЦИЯ ===
REPUTATION_ANCHOR_DATE: datetime.date | None = None


def get_reputation_stats():
  global REPUTATION_ANCHOR_DATE
  current_date = datetime.date.today()
  if REPUTATION_ANCHOR_DATE is None:
    REPUTATION_ANCHOR_DATE = current_date
  days_passed = max(0, (current_date - REPUTATION_ANCHOR_DATE).days)
  completed = 7248 + days_passed * 237
  rng = random.Random(current_date.toordinal())
  in_progress = rng.randint(104, 238)
  new_requests = rng.randint(212, 396)
  return completed, in_progress, new_requests


# === ВСПОМОГАТЕЛЬНАЯ ФУНКЦИЯ ПОИСКА БАННЕРА ===
def get_banner_path(banner_name: str):
  base_name = os.path.splitext(banner_name)[0]
  if os.path.exists("banners"):
    for filename in os.listdir("banners"):
      name_without_ext = os.path.splitext(filename)[0]
      if name_without_ext.lower() == base_name.lower():
        return os.path.join("banners", filename)
  return None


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
  banner_path = get_banner_path(banner_name)

  if banner_name in BANNER_CACHE:
    photo_source = BANNER_CACHE[banner_name]
  elif banner_path and os.path.exists(banner_path):
    photo_source = FSInputFile(banner_path)

  if isinstance(event, CallbackQuery):
    try:
      await event.answer()
    except Exception:
      pass
    msg = event.message
    try:
      if photo_source:
        try:
          sent_msg = await msg.edit_media(
              media=InputMediaPhoto(media=photo_source, caption=text, parse_mode="HTML"),
              reply_markup=reply_markup,
          )
          if banner_name not in BANNER_CACHE and hasattr(sent_msg, "photo") and sent_msg.photo:
            BANNER_CACHE[banner_name] = sent_msg.photo[-1].file_id
          await state.update_data(bot_msg_id=msg.message_id)
          return
        except Exception:
          try:
            await msg.delete()
          except Exception:
            pass
      else:
        try:
          await msg.edit_text(text, reply_markup=reply_markup, parse_mode="HTML")
          await state.update_data(bot_msg_id=msg.message_id)
          return
        except Exception:
          try:
            await msg.delete()
          except Exception:
            pass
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
      except Exception:
        pass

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
  granted = await _get_active_granted_promo(user_id)
  await state.clear()
  if granted:
    await state.update_data(
        promo_code=granted["promo_code"],
        discount_pct=int(granted["discount_pct"]),
    )
    journey = CLIENT_JOURNEY.get(user_id)
    if journey is not None:
      journey["promo_code"] = granted["promo_code"]
      journey["discount_pct"] = int(granted["discount_pct"])

  if user_id not in KNOWN_USERS:
    KNOWN_USERS[user_id] = datetime.datetime.now()

  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="🛒 Заказать", callback_data="catalog_services", style="primary")],
          [
              InlineKeyboardButton(text="📦 В работе", callback_data="my_orders", style="danger"),
              InlineKeyboardButton(text="📊 Репутация", callback_data="about_service", style="danger"),
          ],
          [InlineKeyboardButton(text="💬 Поддержка", callback_data="contact_admin", style="primary")],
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
  price = data.get("base_price") if data.get("base_price") is not None else data.get("total_price", 0)
  service_name = data.get("service_name") or "Услуга"
  saved_target = data.get("target_username")
  saved_special = data.get("special_task")

  if not price:
    await state.set_state(OrderForm.target_username)
    hint = f"\n\n<i>Ранее введено описание:</i> <code>{saved_special}</code>" if saved_special else ""
    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_catalog_keep_data", style="danger")]]
    )
    text = (
        f"🛠 Услуга: <b>{service_name}</b>\n\n"
        f"📝 <b>Описание задачи</b>\n\n"
        f"Опишите задачу следующим сообщением:{hint}"
    )
    await render_step(event, state, "target_data.jpg", text, keyboard)
    return

  await state.set_state(OrderForm.target_username)
  link_services = ["снос сайта", "снос tg канала или бота", "ddos-атака сайта", "слив базы сайта"]
  if service_name.lower() in link_services:
    target_prompt = "Введите ссылку на ресурс цели следующим сообщением:"
  else:
    target_prompt = "Введите юзернейм или ссылку на профиль цели следующим сообщением:"

  hint = f"\n\n<i>Ранее введено:</i> <code>{saved_target}</code>" if saved_target else ""
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_catalog_keep_data", style="danger")]]
  )
  text = (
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
  text = (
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
  text = (
      f"🛠 <b>{service_name}</b>\n\n"
      f"📝 <b>Описание задачи:</b> {task_desc}\n"
      f"🔗 <b>Ссылка на цель:</b> <code>{link}</code>\n\n"
      f"Проверьте данные и нажмите кнопку ниже для отправки заявки:"
  )
  await render_step(event, state, "summary.jpg", text, keyboard)


async def _render_summary_step(event: Message | CallbackQuery, state: FSMContext):
  updated_data = await state.get_data()
  ctx = await _get_payment_context(event.from_user.id, state)
  summary_text = (
      "✨ <b>Сводка заказа:</b>\n\n"
      f"• Услуга: <b>{updated_data.get('service_name')}</b>\n"
      f"{get_order_details_text(updated_data)}"
      f"💵 <b>К оплате: {_format_amount_with_promo(ctx)}</b>"
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="💳 Перейти к оплате", callback_data="go_to_payment", style="primary")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_target_step", style="danger")],
      ]
  )
  await render_step(event, state, "summary.jpg", summary_text, keyboard)


# === ПРОМОКОДЫ: ВВОД И РУЧНОЕ ПОДТВЕРЖДЕНИЕ АДМИНОМ / МЕНЕДЖЕРОМ ===
@router.callback_query(F.data == "enter_promocode")
async def cb_enter_promocode(callback: CallbackQuery, state: FSMContext):
  await track_user(callback.from_user)
  user_id = callback.from_user.id
  back_kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Вернуться к заказу", callback_data="back_to_payment_step", style="danger")]]
  )

  if await _user_has_any_order_db(user_id):
    await render_step(
        callback,
        state,
        "payment.jpg",
        "⚠️ Промокод действует <b>только на первый заказ</b>.",
        back_kb,
    )
    return

  if await _get_promo_redemption_db(user_id):
    await render_step(
        callback,
        state,
        "payment.jpg",
        "⚠️ Вы уже использовали промокод. Промокод применяется <b>строго один раз</b> для каждого клиента.",
        back_kb,
    )
    return

  granted = await _get_active_granted_promo(user_id)
  if granted:
    await render_step(
        callback,
        state,
        "payment.jpg",
        f"✅ У вас уже активирована одноразовая скидка <b>-{granted['discount_pct']}%</b> "
        f"по промокоду <b>{granted['promo_code']}</b> на первый заказ.",
        back_kb,
    )
    return

  ctx = await _get_payment_context(user_id, state)
  if not ctx.get("base_price"):
    await state.update_data(base_price=ctx["total_price"], total_price=ctx["total_price"])

  await state.set_state(OrderForm.promocode)
  text = (
      "🎟 <b>Активация промокода</b>\n\n"
      "Впиши промокод <b>одним словом</b> следующим сообщением.\n\n"
      "<i>Не знаешь как получить — пиши менеджеру (актуальный юзернейм менеджера вы всегда можете найти в нашем телеграм канале) "
      "и получи секретный промокод на скидку от -10% до -50% на первый заказ!</i>"
  )
  await render_step(callback, state, "promocode.jpg", text, back_kb)


@router.message(OrderForm.promocode, F.text)
async def process_promocode_input(message: Message, state: FSMContext):
  await track_user(message.from_user)
  user = message.from_user
  raw_code = message.text.strip()
  back_kb = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="⬅️ Вернуться к заказу", callback_data="back_to_payment_step", style="danger")]]
  )

  # Промокод должен быть одним словом и существовать в списке валидных промокодов
  if not raw_code or len(raw_code.split()) != 1:
    await render_step(
        message,
        state,
        "payment.jpg",
        "❌ <b>Неправильный промокод</b> — АРЕНУ не обманешь)",
        back_kb,
    )
    return

  code_upper = raw_code.upper()
  discount_pct = PROMO_CODES.get(code_upper)
  if not discount_pct:
    await render_step(
        message,
        state,
        "payment.jpg",
        "❌ <b>Неправильный промокод</b> — АРЕНУ не обманешь)",
        back_kb,
    )
    return

  # Строго на первый заказ и строго один раз для каждого клиента
  if await _user_has_any_order_db(user.id):
    await render_step(
        message,
        state,
        "payment.jpg",
        "⚠️ Промокод действует <b>только на первый заказ</b>.",
        back_kb,
    )
    return

  existing_redemption = await _get_promo_redemption_db(user.id)
  if existing_redemption:
    await render_step(
        message,
        state,
        "payment.jpg",
        "⚠️ Вы уже использовали промокод. Промокод применяется <b>строго один раз</b> для каждого клиента.",
        back_kb,
    )
    return

  existing_granted = await _get_active_granted_promo(user.id)
  if existing_granted:
    await render_step(
        message,
        state,
        "payment.jpg",
        f"✅ У вас уже активирована одноразовая скидка <b>-{existing_granted['discount_pct']}%</b> "
        f"по промокоду <b>{existing_granted['promo_code']}</b> на первый заказ.",
        back_kb,
    )
    return

  ctx = await _get_payment_context(user.id, state)
  base_amount = float(ctx.get("base_price") or ctx.get("total_price") or 0)
  if base_amount <= 0:
    await render_step(
        message,
        state,
        "payment.jpg",
        "⚠️ Сумма заказа ещё не определена. Дождитесь выставления счёта или выберите услугу в каталоге.",
        back_kb,
    )
    return

  # Защита от дублирования заявки в ожидании
  for req in PENDING_PROMO_REQUESTS.values():
    if req["user_id"] == user.id and req["status"] == "pending":
      await render_step(
          message,
          state,
          "payment.jpg",
          "⏳ Заявка на активацию промокода уже отправлена! Ожидайте подтверждения менеджера или администратора.",
          back_kb,
      )
      return

  req_id = uuid.uuid4().hex[:12]
  req_obj = {
      "request_id": req_id,
      "user_id": user.id,
      "promo_code": code_upper,
      "discount_pct": int(discount_pct),
      "base_amount": base_amount,
      "service_name": ctx["service_name"],
      "target_info": ctx["target_username"],
      "status": "pending",
      "created_at": datetime.datetime.now().strftime("%d.%m.%Y %H:%M"),
  }
  PENDING_PROMO_REQUESTS[req_id] = req_obj
  await _save_promo_request_db(req_obj)

  await track_client_step(
      message.bot,
      user,
      (CLIENT_JOURNEY.get(user.id) or {}).get("step") or "payment_menu",
      service_name=ctx["service_name"],
      price=ctx["total_price"],
      target=ctx["target_username"],
      has_unpaid_active=True,
  )
  j = CLIENT_JOURNEY.get(user.id)
  if j is not None:
    j["step_label"] = "Запросил промокод"

  user_badge = _format_user_badge(user.id, user.username)
  staff_text = (
      "🎟 <b>Запрос активации промокода</b>\n\n"
      f"• Клиент: {user_badge}\n"
      f"• User ID: <code>{user.id}</code>\n"
      f"• Промокод: <b>{code_upper}</b> (-{discount_pct}%)\n"
      f"• Услуга: <b>{ctx['service_name']}</b>\n"
      f"• Данные заказа / цель: <b>{ctx['target_username']}</b>\n"
      f"• Текущая сумма заказа: <b>{_format_price(base_amount)}$</b>\n"
      f"• Статус / шаг: <b>Запросил промокод</b>"
  )
  staff_kb = InlineKeyboardMarkup(
      inline_keyboard=[
          [
              InlineKeyboardButton(text="✅ Подтвердить", callback_data=f"promo_approve_{req_id}", style="success"),
              InlineKeyboardButton(text="❌ Отменить", callback_data=f"promo_reject_{req_id}", style="danger"),
          ]
      ]
  )
  for uid in _get_staff_notify_ids():
    try:
      await message.bot.send_message(chat_id=uid, text=staff_text, reply_markup=staff_kb, parse_mode="HTML")
    except Exception as e:
      logger.warning(f"Не удалось отправить запрос промокода ({uid}): {e}")

  await render_step(
      message,
      state,
      "payment.jpg",
      "⏳ <b>Заявка на активацию промокода отправлена!</b>\n\n"
      "Промокод применится после проверки и подтверждения менеджером или администратором.",
      back_kb,
  )


@router.callback_query(F.data.startswith("promo_approve_"))
async def cb_promo_approve(callback: CallbackQuery):
  if not is_manager_authorized(callback.from_user.id):
    return
  req_id = callback.data.removeprefix("promo_approve_")
  req = PENDING_PROMO_REQUESTS.get(req_id)
  if not req or req.get("status") != "pending":
    await callback.answer("Заявка уже обработана или не найдена.", show_alert=True)
    return

  client_id = int(req["user_id"])
  if await _user_has_any_order_db(client_id):
    req["status"] = "rejected"
    await _save_promo_request_db(req)
    PENDING_PROMO_REQUESTS.pop(req_id, None)
    await callback.answer("У клиента уже есть заказ — промокод только на первый заказ.", show_alert=True)
    try:
      await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
      pass
    return

  if await _get_promo_redemption_db(client_id):
    req["status"] = "rejected"
    await _save_promo_request_db(req)
    PENDING_PROMO_REQUESTS.pop(req_id, None)
    await callback.answer("Клиент уже использовал промокод ранее.", show_alert=True)
    try:
      await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
      pass
    return

  req["status"] = "approved"
  await _save_promo_request_db(req)
  PENDING_PROMO_REQUESTS.pop(req_id, None)

  discount_pct = int(req["discount_pct"])
  promo_code = req["promo_code"]
  await _save_granted_promo_db(client_id, promo_code, discount_pct)

  base_amount = float(req["base_amount"])
  discounted_price = _calculate_discounted_price(base_amount, discount_pct)

  # Обновляем PENDING_BILLS (если выставлен счёт)
  if client_id in PENDING_BILLS:
    PENDING_BILLS[client_id]["base_price"] = base_amount
    PENDING_BILLS[client_id]["total_price"] = discounted_price
    PENDING_BILLS[client_id]["promo_code"] = promo_code
    PENDING_BILLS[client_id]["discount_pct"] = discount_pct
    await save_pending_bill_db(client_id, PENDING_BILLS[client_id])

  # Обновляем FSM клиента (если активен)
  if DP_INSTANCE:
    try:
      fsm_key = StorageKey(bot_id=callback.bot.id, chat_id=client_id, user_id=client_id)
      client_ctx = FSMContext(storage=DP_INSTANCE.storage, key=fsm_key)
      cur_data = await client_ctx.get_data()
      cur_base = float(cur_data.get("base_price") or cur_data.get("total_price") or base_amount)
      cur_disc = _calculate_discounted_price(cur_base, discount_pct)
      await client_ctx.update_data(
          base_price=cur_base,
          total_price=cur_disc,
          promo_code=promo_code,
          discount_pct=discount_pct,
      )
      if cur_base != base_amount:
        base_amount = cur_base
        discounted_price = cur_disc
    except Exception as e:
      logger.warning(f"Не удалось обновить FSM клиента {client_id} при подтверждении промокода: {e}")

  journey = CLIENT_JOURNEY.get(client_id)
  if journey is not None:
    journey["base_price"] = base_amount
    journey["price"] = discounted_price
    journey["promo_code"] = promo_code
    journey["discount_pct"] = discount_pct

  if not await is_user_banned(client_id, USER_MAPPING.get(client_id)):
    try:
      await callback.bot.send_message(
          chat_id=client_id,
          text=(
              f"🎉 <b>Поздравляем! Вы получили скидку -{discount_pct}% на один первый заказ!</b>\n\n"
              f"• Промокод: <b>{promo_code}</b>\n"
              f"• Сумма: <s>{_format_price(base_amount)}$</s> → <b>{_format_price(discounted_price)}$</b> (-{discount_pct}%)"
          ),
          reply_markup=InlineKeyboardMarkup(
              inline_keyboard=[[InlineKeyboardButton(text="💳 Перейти к оплате", callback_data="back_to_payment_step", style="primary")]]
          ),
          parse_mode="HTML",
      )
    except Exception as e:
      logger.warning(f"Не удалось уведомить клиента {client_id} об одобрении промокода: {e}")

  await callback.answer("Промокод подтверждён и сохранён на один первый заказ.")
  try:
    await callback.message.edit_reply_markup(reply_markup=None)
  except Exception:
    pass
  await callback.message.reply(
      f"✅ Промокод <b>{promo_code}</b> (-{discount_pct}%) подтверждён для клиента <code>{client_id}</code>. "
      f"Новая сумма: <b>{_format_price(discounted_price)}$</b>.",
      parse_mode="HTML",
  )


@router.callback_query(F.data.startswith("promo_reject_"))
async def cb_promo_reject(callback: CallbackQuery):
  if not is_manager_authorized(callback.from_user.id):
    return
  req_id = callback.data.removeprefix("promo_reject_")
  req = PENDING_PROMO_REQUESTS.get(req_id)
  if not req or req.get("status") != "pending":
    await callback.answer("Заявка уже обработана или не найдена.", show_alert=True)
    return

  client_id = int(req["user_id"])
  req["status"] = "rejected"
  await _save_promo_request_db(req)
  PENDING_PROMO_REQUESTS.pop(req_id, None)

  if not await is_user_banned(client_id, USER_MAPPING.get(client_id)):
    try:
      await callback.bot.send_message(
          chat_id=client_id,
          text=(
              "❌ <b>Вы не выполнили условия акции для активации скидки</b> — условия не соблюдены.\n\n"
              "Напишите менеджеру (актуальный юзернейм менеджера вы всегда можете найти в нашем телеграм канале) "
              "и выполните условия, чтобы получить персональную скидку."
          ),
          reply_markup=InlineKeyboardMarkup(
              inline_keyboard=[[InlineKeyboardButton(text="⬅️ Вернуться к заказу", callback_data="back_to_payment_step", style="primary")]]
          ),
          parse_mode="HTML",
      )
    except Exception as e:
      logger.warning(f"Не удалось уведомить клиента {client_id} об отклонении промокода: {e}")

  await callback.answer("Заявка на промокод отклонена.")
  try:
    await callback.message.edit_reply_markup(reply_markup=None)
  except Exception:
    pass
  await callback.message.reply(
      f"❌ Заявка на промокод <b>{req['promo_code']}</b> клиента <code>{client_id}</code> отклонена.",
      parse_mode="HTML",
  )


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

  if await is_user_banned(target_user_id, USER_MAPPING.get(target_user_id)):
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

  if await is_user_banned(target_user_id, USER_MAPPING.get(target_user_id)):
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
    if await is_user_banned(uid, USER_MAPPING.get(uid)):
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
    if await is_user_banned(uid, j.get("username")):
      continue
    p_kind = j.get("problem_kind")
    srv_low = (j.get("service_name") or "").lower()
    is_special = p_kind == "special" or "особый заказ" in srv_low
    is_problem = p_kind in {"payment", "support", "special", "unpaid"} or is_special
    if not is_problem:
      continue

    kind_map = {
        "special": "🛠 Особый заказ",
        "payment": "💳 Проблема с оплатой",
        "support": "💬 Поддержка",
        "unpaid": "⏳ Неоплаченный заказ",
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
  if await is_user_banned(message.from_user.id, message.from_user.username):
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
  summary = _build_client_journey_summary(client_id)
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

  if await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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

  if await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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

  if await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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
  if await is_user_banned(client_int_id, USER_MAPPING.get(client_int_id)):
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
    await message.reply(f"❌ Ошибка отправки клиенту <code>{target_client_id}</code>: {e}", parse_mode="HTML")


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
  if await is_user_banned(client_int_id, USER_MAPPING.get(client_int_id)):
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
  if await is_user_banned(client_int_id, USER_MAPPING.get(client_int_id)):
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
  if kind != "unpaid":
    CLOSED_TICKETS.add((client_id, kind))
  _cancel_unpaid_followup(client_id)
  PENDING_BILLS.pop(client_id, None)
  await delete_pending_bill_db(client_id)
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
  if not await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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
  if not await is_user_banned(client_id, USER_MAPPING.get(client_id)):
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


# === КНОПКИ УПРАВЛЕНИЯ НЕОПЛАЧЕННЫМИ ЗАКАЗАМИ У МЕНЕДЖЕРА / АДМИНА ===
@router.callback_query(F.data.startswith("staff_reply_unpaid_"))
async def cb_staff_reply_unpaid(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  try:
    client_id = int(callback.data.split("_")[-1])
  except ValueError:
    return
  await callback.answer()
  await state.set_state(StaffQuickReplyForm.waiting_reply)
  await state.update_data(target_client_id=client_id, ticket_kind="unpaid")
  await callback.message.reply(
      f"✍️ Введите сообщение для клиента <code>{client_id}</code> по неоплаченному заказу:\n\n{_staff_commands_cheat_sheet()}",
      reply_markup=_cancel_button_keyboard(),
      parse_mode="HTML",
  )


@router.callback_query(F.data.startswith("staff_cancel_unpaid_"))
async def cb_staff_cancel_unpaid(callback: CallbackQuery, state: FSMContext):
  if not is_manager_authorized(callback.from_user.id):
    return
  try:
    client_id = int(callback.data.split("_")[-1])
  except ValueError:
    return
  await state.clear()
  _cancel_unpaid_followup(client_id)
  PENDING_BILLS.pop(client_id, None)
  await delete_pending_bill_db(client_id)
  journey = CLIENT_JOURNEY.get(client_id)
  if journey is not None:
    journey["has_unpaid_active"] = False
  await callback.answer("Отменено.")
  try:
    await callback.message.edit_reply_markup(reply_markup=None)
  except Exception:
    pass
  await callback.message.reply(f"❌ Неоплаченный заказ / лид клиента <code>{client_id}</code> отменён.", parse_mode="HTML")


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
  if not await is_user_banned(target_user_id, USER_MAPPING.get(target_user_id)):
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
  if await is_user_banned(target_user_id, USER_MAPPING.get(target_user_id)):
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
    if await is_user_banned(target_user_id, USER_MAPPING.get(target_user_id)):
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
  if not is_admin_authorized(message.from_user.id):
    return
  BANNER_CACHE.clear()
  await message.reply("✅ Кеш баннеров успешно очищен.")


def _parse_wallet_args(raw: str):
  parts = raw.strip().split()
  if len(parts) < 3:
    return None
  address = parts[0]
  asset = parts[1].upper()
  network = " ".join(parts[2:])
  return address, asset, network


def _is_crypto_asset_and_network(asset: str, network: str) -> bool:
  known_assets = {"USDT", "TON", "BTC", "BITCOIN", "ETH", "LTC"}
  norm_net = _normalize_network(network)
  known_nets = {"trc20", "bep20", "ton", "btc", "bitcoin", "erc20", "sol", "solana"}
  return asset.upper() in known_assets or norm_net in known_nets


@router.message(Command("add"))
async def cmd_add_requisites(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply(
        "❌ Использование:\n"
        "• Крипта: `/add UQDwk7PZoWr0zHv-BItBEGxnq4uyj81z6BlIw74heDgF-Shd USDT TON`\n"
        "• Крипта: `/add TYd1ekJgTHnFfgAVYXsi7689GaG5oZN3Xe USDT TRC-20`\n"
        "• Карта/СБП: `/add +79990001122 ОзонБанк Россия`",
        parse_mode="Markdown",
    )
    return

  parsed = _parse_wallet_args(args[1])
  if not parsed:
    await message.reply("❌ Неверный формат.")
    return
  first, second, rest = parsed

  if _is_crypto_asset_and_network(second, rest):
    CRYPTO_WALLETS.append({
        "address": first,
        "asset": second,
        "network": rest,
        "frozen_until": None,
    })
    await add_crypto_wallet_db(first, second, rest)
    await message.reply(
        f"✅ Криптореквизиты добавлены!\n🪙 {second} | 🌐 {rest}\n<code>{first}</code>",
        parse_mode="HTML",
    )
  else:
    parts = args[1].split()
    country = parts[-1]
    bank = parts[-2]
    details = " ".join(parts[:-2])
    CARD_DETAILS.append({
        "details": details,
        "bank": bank,
        "country": country,
        "frozen_until": None,
    })
    await add_card_db(details, bank, country)
    await message.reply(
        f"✅ Реквизиты добавлены!\n🌍 {country} | 🏦 {bank}\n<code>{details}</code>",
        parse_mode="HTML",
    )


@router.message(Command("delete"))
async def cmd_delete_requisites(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  global CARD_DETAILS, CRYPTO_WALLETS
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply("❌ Использование: `/delete <реквизиты/адрес> <валюта/банк> <сеть/страна>`", parse_mode="Markdown")
    return
  parsed = _parse_wallet_args(args[1])
  if not parsed:
    await message.reply("❌ Неверный формат.")
    return
  first, second, rest = parsed

  if _is_crypto_asset_and_network(second, rest):
    target_net = _normalize_network(rest)
    initial_len = len(CRYPTO_WALLETS)
    CRYPTO_WALLETS = [
        w
        for w in CRYPTO_WALLETS
        if not (
            w["address"] == first
            and w["asset"].upper() == second
            and _normalize_network(w["network"]) == target_net
        )
    ]
    if len(CRYPTO_WALLETS) < initial_len:
      await sync_crypto_wallets_db()
      await message.reply("✅ Криптореквизиты удалены.")
      return

  parts = args[1].split()
  country = parts[-1]
  bank = parts[-2]
  details = " ".join(parts[:-2])
  initial_card_len = len(CARD_DETAILS)
  CARD_DETAILS = [
      c
      for c in CARD_DETAILS
      if not (c["details"] == details and c["bank"] == bank and c["country"].lower() == country.lower())
  ]
  if len(CARD_DETAILS) < initial_card_len:
    await sync_card_details_db()
    await message.reply("✅ Удалено.")
  else:
    await message.reply("❌ Не найдено.")


@router.message(Command("freeze"))
async def cmd_freeze_requisites(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return
  args = message.text.split(maxsplit=1)
  if len(args) < 2:
    await message.reply("❌ Использование: `/freeze <реквизиты/адрес> <валюта/банк> <сеть/страна>`", parse_mode="Markdown")
    return
  parsed = _parse_wallet_args(args[1])
  if not parsed:
    await message.reply("❌ Неверный формат.")
    return
  first, second, rest = parsed
  until_dt = datetime.datetime.now() + datetime.timedelta(hours=24)

  if _is_crypto_asset_and_network(second, rest):
    target_net = _normalize_network(rest)
    found = False
    for w in CRYPTO_WALLETS:
      if (
          w["address"] == first
          and w["asset"].upper() == second
          and _normalize_network(w["network"]) == target_net
      ):
        w["frozen_until"] = until_dt
        found = True
        break
    if found:
      await sync_crypto_wallets_db()
      await message.reply("✅ Криптореквизиты зафрижены на 24 часа.")
      return

  parts = args[1].split()
  country = parts[-1]
  bank = parts[-2]
  details = " ".join(parts[:-2])
  found_card = False
  for card in CARD_DETAILS:
    if card["details"] == details and card["bank"] == bank and card["country"].lower() == country.lower():
      card["frozen_until"] = until_dt
      found_card = True
      break
  if found_card:
    await sync_card_details_db()
    await message.reply("✅ Зафрижено на 24 часа.")
  else:
    await message.reply("❌ Не найдено.")


@router.message(Command("list"))
async def cmd_list_requisites(message: Message):
  if not is_admin_authorized(message.from_user.id):
    return

  now = datetime.datetime.now()
  cards_changed = False
  wallets_changed = False

  active_cards = []
  frozen_cards = []
  for card in CARD_DETAILS:
    frozen_until = card.get("frozen_until")
    if frozen_until and frozen_until > now:
      frozen_cards.append((card, frozen_until))
    else:
      if frozen_until is not None:
        card["frozen_until"] = None
        cards_changed = True
      active_cards.append(card)

  active_wallets = []
  frozen_wallets = []
  for wallet in CRYPTO_WALLETS:
    frozen_until = wallet.get("frozen_until")
    if frozen_until and frozen_until > now:
      frozen_wallets.append((wallet, frozen_until))
    else:
      if frozen_until is not None:
        wallet["frozen_until"] = None
        wallets_changed = True
      active_wallets.append(wallet)

  if cards_changed:
    await sync_card_details_db()
  if wallets_changed:
    await sync_crypto_wallets_db()

  users_in_db_count, bans_count = await get_users_and_bans_counts()

  lines = [
      "📋 <b>Реестр реквизитов</b>",
      f"• Активных карт/СБП: <b>{len(active_cards)}</b> | Заморожено: <b>{len(frozen_cards)}</b>",
      f"• Активных криптокошельков: <b>{len(active_wallets)}</b> | Заморожено: <b>{len(frozen_wallets)}</b>",
      f"• Пользователей в базе: <b>{users_in_db_count}</b> (банов: <b>{bans_count}</b>)\n",
      "━━━━━━━━━━━━━━━━━━━━",
      "💳 <b>Актуальные карты / СБП / номера:</b>",
  ]
  if active_cards:
    for idx, c in enumerate(active_cards, start=1):
      lines.append(f"  {idx}. 🌍 <b>{c['country']}</b> · 🏦 <b>{c['bank']}</b>\n      └ <code>{c['details']}</code>")
  else:
    lines.append("  <i>Нет активных реквизитов.</i>")

  lines.append("\n━━━━━━━━━━━━━━━━━━━━")
  lines.append("🪙 <b>Актуальные криптокошельки:</b>")
  if active_wallets:
    for idx, w in enumerate(active_wallets, start=1):
      lines.append(f"  {idx}. 🪙 <b>{w['asset']}</b> · 🌐 <b>{w['network']}</b>\n      └ <code>{w['address']}</code>")
  else:
    lines.append("  <i>Нет активных кошельков.</i>")

  lines.append("\n━━━━━━━━━━━━━━━━━━━━")
  lines.append("❄️ <b>Зафриженные на 24 часа:</b>")
  has_frozen = bool(frozen_cards or frozen_wallets)
  if not has_frozen:
    lines.append("  <i>Нет зафриженных реквизитов.</i>")
  else:
    if frozen_cards:
      lines.append("  💳 <i>Карты / СБП / номера:</i>")
      for idx, (c, until_dt) in enumerate(frozen_cards, start=1):
        rem = until_dt - now
        rem_hours = max(1, int(rem.total_seconds() // 3600))
        rem_mins = int((rem.total_seconds() % 3600) // 60)
        lines.append(
            f"    {idx}. 🌍 <b>{c['country']}</b> · 🏦 <b>{c['bank']}</b> — <code>{c['details']}</code>\n"
            f"        └ до {until_dt.strftime('%d.%m %H:%M')} (ост. {rem_hours}ч {rem_mins}м)"
        )
    if frozen_wallets:
      lines.append("  🪙 <i>Крипта:</i>")
      for idx, (w, until_dt) in enumerate(frozen_wallets, start=1):
        rem = until_dt - now
        rem_hours = max(1, int(rem.total_seconds() // 3600))
        rem_mins = int((rem.total_seconds() % 3600) // 60)
        lines.append(
            f"    {idx}. 🪙 <b>{w['asset']}</b> · 🌐 <b>{w['network']}</b> — <code>{w['address']}</code>\n"
            f"        └ до {until_dt.strftime('%d.%m %H:%M')} (ост. {rem_hours}ч {rem_mins}м)"
        )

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
    async with ClientSession() as session:
      async with session.post(url, json=payload, headers=headers, timeout=10) as resp:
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
    async with ClientSession() as session:
      async with session.get(url, params=params, headers=headers, timeout=10) as resp:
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
      if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
        continue
      ref_time = LAST_BROADCAST.get(user_id) or last_time
      if ref_time is None or (now - ref_time).total_seconds() >= 48 * 3600:
        if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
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
              f"Твой персональный промокод <b>START</b> на скидку <b>-20%</b> — действует до <b>{target_date.day} {months_ru[target_date.month]}</b>.\n"
              "Используй промокод <code>START</code> на этапе оплаты — укажи его в разделе промокода при оформлении заказа.\n\n"
              "Ждем вас в боте 👇"
          )
          keyboard = InlineKeyboardMarkup(
              inline_keyboard=[
                  [InlineKeyboardButton(text="✨ Оформить со скидкой", callback_data="catalog_services", style="primary")],
                  [InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="danger")],
              ]
          )

          if "special_offer.jpg" in BANNER_CACHE:
            photo = BANNER_CACHE["special_offer.jpg"]
            await bot.send_photo(chat_id=user_id, photo=photo, caption=text, reply_markup=keyboard, parse_mode="HTML")
          elif banner_path and os.path.exists(banner_path):
            photo = FSInputFile(banner_path)
            sent = await bot.send_photo(chat_id=user_id, photo=photo, caption=text, reply_markup=keyboard, parse_mode="HTML")
            if sent.photo:
              BANNER_CACHE["special_offer.jpg"] = sent.photo[-1].file_id
          else:
            await bot.send_message(chat_id=user_id, text=text, reply_markup=keyboard, parse_mode="HTML")

          await save_last_broadcast_db(user_id, now)
        except Exception as e:
          logger.error(f"Ошибка рассылки: {e}")


async def delayed_abandoned_cart_reminder(bot: Bot, user_id: int, delay_seconds: float = 1800.0):
  try:
    if delay_seconds > 0:
      await asyncio.sleep(delay_seconds)
    if await is_user_banned(user_id, USER_MAPPING.get(user_id)):
      ABANDONED_CHECKOUTS.pop(user_id, None)
      await delete_abandoned_reminder_db(user_id)
      return
    if not await _has_unpaid_order_or_bill(user_id):
      ABANDONED_CHECKOUTS.pop(user_id, None)
      await delete_abandoned_reminder_db(user_id)
      return
    if user_id in ABANDONED_CHECKOUTS:
      reminder_text = (
          "👋 <b>Завершить заказ со скидкой -20%?</b>\n\nВы остановились на этапе оплаты. Возвращайтесь к оформлению 👇"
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
      elif banner_path and os.path.exists(banner_path):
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
  text = "🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(message, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.message(Command("my_orders"))
async def cmd_my_orders_msg(message: Message, state: FSMContext):
  await track_user(message.from_user)
  user_id = message.from_user.id
  orders = await get_user_orders_from_db(user_id)
  if not orders:
    text = "📦 <b>Мои заказы</b>\n\nУ вас пока нет активных или завершенных заказов."
  else:
    text = "📦 <b>История ваших заказов:</b>\n\n"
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
      "📊 <b>Репутация сервиса</b>\n\n"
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
  await delete_abandoned_reminder_db(user_id)
  _cancel_unpaid_followup(user_id)
  await show_main_menu(callback, state)


@router.callback_query(F.data == "about_service")
async def show_reputation(callback: CallbackQuery, state: FSMContext):
  completed, in_progress, new_requests = get_reputation_stats()
  text = (
      "📊 <b>Репутация сервиса</b>\n\n"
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
    text = "📦 <b>Мои заказы</b>\n\nУ вас пока нет активных или завершенных заказов."
  else:
    text = "📦 <b>История ваших заказов:</b>\n\n"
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
  if await is_user_banned(user.id, user.username):
    return
  await _activate_send_thread(bot, user.id, kind="support")
  user_badge = _format_user_badge(user.id, user.username)
  journey_summary = _build_client_journey_summary(user.id)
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
  await delete_abandoned_reminder_db(user_id)
  await track_client_step(callback.bot, callback.from_user, "catalog")

  await state.set_state(OrderForm.service)
  text = "🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(callback, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.callback_query(F.data == "back_to_catalog_keep_data")
async def back_to_catalog_keep_data(callback: CallbackQuery, state: FSMContext):
  """Возврат в каталог из шага ввода цели/описания с сохранением уже введённых данных в FSM."""
  await state.set_state(OrderForm.service)
  await track_client_step(callback.bot, callback.from_user, "catalog")
  text = "🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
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
  await _handle_payment_method_back_unpaid_alert(callback.bot, callback.from_user)
  data = await state.get_data()
  if data.get("service_name") and data.get("target_username"):
    await _render_summary_step(callback, state)
    return
  await state.set_state(OrderForm.service)
  text = "🛒 <b>Каталог услуг</b>\n\nВыберите подходящий вариант из списка ниже:"
  await render_step(callback, state, "catalog.jpg", text, _build_catalog_keyboard())


@router.callback_query(F.data == "back_to_payment_step")
async def back_to_payment_step(callback: CallbackQuery, state: FSMContext):
  await process_go_to_payment(callback, state)


@router.callback_query(OrderForm.service, F.data == "srv_special_order")
async def process_special_order_service(callback: CallbackQuery, state: FSMContext):
  service_name = "Особый заказ — Рассчитать стоимость"
  granted = await _get_active_granted_promo(callback.from_user.id)
  promo_code = granted["promo_code"] if granted else None
  discount_pct = int(granted["discount_pct"]) if granted else 0
  await state.update_data(
      service_name=service_name,
      total_price=0,
      base_price=0,
      promo_code=promo_code,
      discount_pct=discount_pct,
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

  granted = await _get_active_granted_promo(callback.from_user.id)
  if granted:
    promo_code = granted["promo_code"]
    discount_pct = int(granted["discount_pct"])
    final_price = _calculate_discounted_price(base_price, discount_pct)
  else:
    promo_code = None
    discount_pct = 0
    final_price = float(base_price)

  await state.update_data(
      service_name=service_name,
      total_price=final_price,
      base_price=float(base_price),
      promo_code=promo_code,
      discount_pct=discount_pct,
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
  journey_summary = _build_client_journey_summary(user.id)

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
  granted = await _get_active_granted_promo(user.id)
  await state.clear()
  if granted:
    await state.update_data(promo_code=granted["promo_code"], discount_pct=int(granted["discount_pct"]))
  await render_step(callback, state, "main.jpg", text, keyboard)


@router.callback_query(F.data == "go_to_payment")
async def process_go_to_payment(callback: CallbackQuery, state: FSMContext):
  user_id = callback.from_user.id
  ctx = await _get_payment_context(user_id, state)
  total_price = ctx["total_price"]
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
  remind_at = datetime.datetime.now() + datetime.timedelta(seconds=1800)
  await save_abandoned_reminder_db(user_id, remind_at)
  ABANDONED_CHECKOUTS[user_id] = asyncio.create_task(
      delayed_abandoned_cart_reminder(callback.bot, user_id, delay_seconds=1800.0)
  )

  promo_line = ""
  if ctx.get("promo_code") and int(ctx.get("discount_pct") or 0) > 0:
    promo_line = f"\n🎟 Промокод <b>{ctx['promo_code']}</b> (-{ctx['discount_pct']}%): {_format_amount_with_promo(ctx)}"
  else:
    promo_line = f"\nК оплате: <b>{_format_price(total_price)}$</b>"

  payment_text = (
      "⏳ <b>Оплата заказа</b>\n"
      "Время на завершение: <b><u>20:00</u></b>\n\n"
      f"💳 <b>Выберите способ оплаты</b>{promo_line}"
  )
  await render_step(callback, state, "payment.jpg", payment_text, _build_payment_keyboard())


@router.callback_query(F.data == "pay_stars")
async def process_pay_stars(callback: CallbackQuery, state: FSMContext):
  """Оплата любого заказа или счёта звёздами Telegram (XTR) без ограничений по сумме."""
  user = callback.from_user
  ctx = await _get_payment_context(user.id, state)
  total_price = float(ctx["total_price"])
  if total_price <= 0:
    await callback.answer("❌ Сумма заказа не определена.", show_alert=True)
    return

  stars_amount = usd_to_stars_for_withdrawal(total_price)
  await state.update_data(payment_method="stars")
  await track_client_step(
      callback.bot,
      user,
      "payment_method_selected",
      service_name=ctx["service_name"],
      price=total_price,
      target=ctx["target_username"],
      has_unpaid_active=True,
  )

  try:
    await callback.answer()
  except Exception:
    pass

  title = str(ctx["service_name"])[:32]
  description = (
      f"Оплата заказа: {ctx['service_name']} ({_format_price(total_price)}$)"
  )[:255]
  invoice_payload = f"stars_order:{user.id}:{uuid.uuid4().hex[:10]}"

  try:
    await callback.bot.send_invoice(
        chat_id=user.id,
        title=title,
        description=description,
        payload=invoice_payload,
        currency="XTR",
        prices=[LabeledPrice(label=f"{stars_amount} ⭐️", amount=stars_amount)],
    )
  except Exception as e:
    logger.error(f"Ошибка выставления счёта в звёздах пользователю {user.id}: {e}")
    await callback.bot.send_message(
        chat_id=user.id,
        text="❌ Не удалось сформировать счёт в звёздах. Попробуйте позже или выберите другой способ оплаты.",
    )


@router.pre_checkout_query()
async def process_stars_pre_checkout(pre_checkout_query: PreCheckoutQuery):
  if pre_checkout_query.invoice_payload.startswith("stars_order:"):
    await pre_checkout_query.answer(ok=True)
  else:
    await pre_checkout_query.answer(ok=False, error_message="Некорректный платёж.")


@router.message(F.successful_payment)
async def process_stars_successful_payment(message: Message, state: FSMContext):
  sp = message.successful_payment
  if not sp or not sp.invoice_payload.startswith("stars_order:"):
    return

  user = message.from_user
  await track_user(user)
  _cancel_unpaid_followup(user.id)
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  await delete_abandoned_reminder_db(user.id)

  ctx = await _get_payment_context(user.id, state)
  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username} | Звёзд: {sp.total_amount} ⭐️"
  status_label = "✅ Оплачено звёздами (XTR)"

  await add_order_to_db(user.id, service_name, total_price, status_label, target_info)
  await _consume_promo_discount_after_payment(user.id)
  PENDING_BILLS.pop(user.id, None)
  await delete_pending_bill_db(user.id)
  await _activate_send_thread(message.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = status_label

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = _build_client_journey_summary(user.id, order_status_override=status_label)
  for uid in notify_ids:
    try:
      await message.bot.send_message(
          chat_id=uid,
          text=(
              f"⭐️ <b>Успешная оплата звёздами (XTR)</b>\n"
              f"• Списано звёзд: <b>{sp.total_amount} ⭐️</b> (эквивалент вывода: <b>{_format_price(total_price)}$</b>)\n\n"
              f"{summary_card}\n\n"
              f"{_staff_commands_cheat_sheet()}"
          ),
          reply_markup=order_kb,
          parse_mode="HTML",
      )
    except Exception:
      pass

  text = "✅ <b>Оплата звёздами подтверждена!</b>\n\nВаша заявка принята в работу."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", text, keyboard)
  await state.clear()


@router.callback_query(F.data.startswith("pay_currency_"))
async def process_pay_currency(callback: CallbackQuery, state: FSMContext):
  await state.update_data(payment_method="card")
  curr_code = callback.data.split("_")[2]
  config = CURRENCY_CONFIG.get(curr_code, {"country": "Россия", "name": "Рубли", "symbol": "₽"})
  country = config["country"]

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
      country=country,
  )
  rate = await get_exchange_rate(curr_code)
  local_amount = round(total_price * rate)

  card = get_next_card(country)
  if not card:
    text = (
        f"❌ <b>Реквизиты временно недоступны</b>\n\n"
        f"Сейчас реквизиты для оплаты в <b>{config['name']}</b> временно недоступны, мы решаем эту проблему. "
        f"Оплатите другим способом (звёзды, CryptoBot или криптовалюта) 👇"
    )
    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="⭐️ Оплата звёздами", callback_data="pay_stars", style="primary")],
            [InlineKeyboardButton(text="🤖 Оплата через CryptoBot", callback_data="pay_cryptobot", style="primary")],
            [InlineKeyboardButton(text="🪙 Реквизиты (Крипта)", callback_data="crypto_expert", style="danger")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")],
        ]
    )
    await render_step(callback, state, "payment.jpg", text, keyboard)
    return

  if curr_code == "RUB":
    text = (
        f"💳 <b>Оплата ({config['name']})</b>\n\n"
        f"• Итого к оплате: <b>{local_amount:,} {config['symbol']}</b> <i>({_format_amount_with_promo(ctx)})</i>\n\n"
        f"💡 Сделайте банковский перевод на реквизиты ниже. Перевод необходимо совершить именно в <b>российских рублях (RUB)</b> — этот вариант также действует для оплаты из Беларуси.\n\n"
        f"<b>Банк:</b> {card['bank']}\n"
        f"<b>Реквизиты:</b> <code>{card['details']}</code>\n\n"
        "💡 <i>После перевода нажмите кнопку ниже для отправки чека или квитанции.</i>"
    )
  else:
    text = (
        f"💳 <b>Оплата ({config['name']})</b>\n\n"
        f"• Итого к оплате: <b>{local_amount:,} {config['symbol']}</b> <i>({_format_amount_with_promo(ctx)})</i>\n\n"
        f"💡 Просто совершите банковский перевод на эти реквизиты:\n\n"
        f"<b>Банк:</b> {card['bank']}\n"
        f"<b>Реквизиты:</b> <code>{card['details']}</code>\n\n"
        "💡 <i>После перевода нажмите кнопку ниже для отправки чека или квитанции.</i>"
    )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="✅ Прикрепить чек", callback_data="ask_for_receipt", style="primary")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")],
      ]
  )
  await render_step(callback, state, "payment.jpg", text, keyboard)


@router.callback_query(F.data == "payment_help_manager")
async def process_payment_help_manager(callback: CallbackQuery):
  user = callback.from_user
  await track_client_step(
      callback.bot,
      user,
      (CLIENT_JOURNEY.get(user.id) or {}).get("step") or "payment_menu",
      problem_kind="payment",
      problem_query="Проблема / запрос помощи с оплатой",
      has_unpaid_active=True,
  )
  await _activate_send_thread(callback.bot, user.id, kind="payment")
  user_badge = _format_user_badge(user.id, user.username)
  journey_summary = _build_client_journey_summary(user.id)
  help_text = (
      f"🚨 <b>Проблема / запрос помощи с оплатой</b>\n\n"
      f"• Клиент: {user_badge}\n\n"
      f"{journey_summary}\n\n"
      f"{_staff_commands_cheat_sheet()}"
  )
  kb = _staff_payment_help_keyboard(user.id)
  for uid in _get_staff_notify_ids():
    try:
      await callback.bot.send_message(chat_id=uid, text=help_text, reply_markup=kb, parse_mode="HTML")
    except Exception:
      pass
  await callback.answer("✅ Менеджер уведомлен, скоро свяжется с вами.", show_alert=True)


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
  text = (
      f"🤖 <b>Оплата через CryptoBot</b>\n\n"
      f"К оплате: <b>{_format_price(total_price)} USDT</b> <i>({_format_amount_with_promo(ctx)})</i>\n\n"
      f"После оплаты нажмите кнопку проверки:"
  )
  await render_step(callback, state, "payment.jpg", text, keyboard)


@router.callback_query(F.data == "cryptobot_check_success")
async def process_cryptobot_check(callback: CallbackQuery, state: FSMContext):
  data = await state.get_data()
  inv_id = data.get("invoice_id")

  is_paid = await check_cryptobot_invoice_status(inv_id)
  if not is_paid:
    await callback.answer("⏳ Платеж еще не поступил. Попробуйте через минуту.", show_alert=True)
    return

  user = callback.from_user
  _cancel_unpaid_followup(user.id)
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  await delete_abandoned_reminder_db(user.id)

  ctx = await _get_payment_context(user.id, state)
  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username}"

  await add_order_to_db(user.id, service_name, total_price, "✅ Оплачено через CryptoBot", target_info)
  await _consume_promo_discount_after_payment(user.id)
  PENDING_BILLS.pop(user.id, None)
  await delete_pending_bill_db(user.id)
  await _activate_send_thread(callback.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = "✅ Оплачено через CryptoBot"

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = _build_client_journey_summary(user.id, order_status_override="✅ Оплачено через CryptoBot")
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


@router.callback_query(F.data == "crypto_expert")
async def process_crypto_expert(callback: CallbackQuery, state: FSMContext):
  await state.update_data(payment_method="crypto")
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="💎 USDT (TRC-20)", callback_data="pay_crypto_trc20", style="primary")],
          [InlineKeyboardButton(text="💵 USDT (BEP-20)", callback_data="pay_crypto_bep20", style="danger")],
          [InlineKeyboardButton(text="🪙 USDT (TON)", callback_data="pay_crypto_ton", style="primary")],
          [InlineKeyboardButton(text="🪙 Bitcoin (BTC)", callback_data="pay_crypto_btc", style="danger")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_to_payment", style="danger")],
      ]
  )
  text = "🪙 <b>Реквизиты (Крипта)</b>\n\nВыберите криптовалютную сеть для перевода:"
  await render_step(callback, state, "payment.jpg", text, keyboard)


@router.callback_query(F.data.startswith("pay_crypto_"))
async def process_pay_crypto(callback: CallbackQuery, state: FSMContext):
  await state.update_data(payment_method="crypto")
  net_key = callback.data.split("_")[2]
  net_info = CRYPTO_NETWORKS.get(net_key)
  if not net_info:
    await callback.answer("Сеть не найдена", show_alert=True)
    return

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
  wallet = get_next_crypto_wallet(net_key)

  if not wallet:
    text = (
        "❌ <b>Реквизиты временно недоступны</b>\n\n"
        "Сейчас реквизиты временно недоступны, мы решаем эту проблему. "
        "Оплатите другим способом (CryptoBot или карта/валюта) 👇"
    )
    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🤖 Оплата через CryptoBot", callback_data="pay_cryptobot", style="primary")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="crypto_expert", style="danger")],
        ]
    )
    await render_step(callback, state, "payment.jpg", text, keyboard)
    return

  amount_display = (
      f"{_format_price(total_price)}$"
      if net_key == "btc"
      else f"{_format_price(total_price)} USDT"
  )
  text = (
      f"💳 <b>Оплата {net_info['name']}</b>\n\n"
      f"• К оплате: <b>{amount_display}</b> <i>({_format_amount_with_promo(ctx)})</i>\n"
      f"• Монета: <b>{wallet['asset']}</b>\n"
      f"• Сеть: <b>{wallet['network']}</b>\n"
      f"• Реквизиты:\n<code>{wallet['address']}</code>\n\n"
      "💡 <i>После перевода прикрепите скриншот оплаты перевода.</i>"
  )
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[
          [InlineKeyboardButton(text="✅ Прикрепить чек", callback_data="ask_for_receipt", style="primary")],
          [InlineKeyboardButton(text="⬅️ Назад", callback_data="crypto_expert", style="danger")],
      ]
  )
  await render_step(callback, state, "payment.jpg", text, keyboard)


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
  if ctx["payment_method"] == "crypto":
    text = "🧾 Отправьте фото скриншот оплаты перевода следующим сообщением:"
  else:
    text = "🧾 Отправьте фото чека или документ квитанции об оплате следующим сообщением:"
  await render_step(callback, state, "payment.jpg", text, keyboard)


@router.message(OrderForm.receipt, F.photo)
async def process_receipt_photo(message: Message, state: FSMContext):
  user = message.from_user
  _cancel_unpaid_followup(user.id)
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  await delete_abandoned_reminder_db(user.id)

  ctx = await _get_payment_context(user.id, state)
  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username}"

  await add_order_to_db(user.id, service_name, total_price, "⏳ Ожидает проверки чека", target_info)
  await _consume_promo_discount_after_payment(user.id)
  PENDING_BILLS.pop(user.id, None)
  await delete_pending_bill_db(user.id)
  await _activate_send_thread(message.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = "⏳ Ожидает проверки чека"

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = _build_client_journey_summary(user.id, order_status_override="⏳ Ожидает проверки чека")
  for uid in notify_ids:
    try:
      await message.bot.send_photo(
          chat_id=uid,
          photo=message.photo[-1].file_id,
          caption=(
              f"🛒 <b>Новый чек на оплату</b>\n\n"
              f"{summary_card}\n\n"
              f"{_staff_commands_cheat_sheet()}"
          ),
          reply_markup=order_kb,
          parse_mode="HTML",
      )
    except Exception:
      pass

  text = "✅ Чек получен! Менеджер проверит платеж в течение 25 минут."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", text, keyboard)
  await state.clear()


@router.message(OrderForm.receipt, F.document)
async def process_receipt_document(message: Message, state: FSMContext):
  ctx = await _get_payment_context(message.from_user.id, state)
  if ctx["payment_method"] == "crypto":
    await message.reply("⚠️ Для оплаты криптой отправьте, пожалуйста, фото скриншот оплаты перевода.")
    return

  user = message.from_user
  _cancel_unpaid_followup(user.id)
  task = ABANDONED_CHECKOUTS.pop(user.id, None)
  if task:
    task.cancel()
  await delete_abandoned_reminder_db(user.id)

  service_name = ctx["service_name"]
  total_price = ctx["total_price"]
  target_username = ctx["target_username"]
  target_info = f"Цель: {target_username}"

  await add_order_to_db(user.id, service_name, total_price, "⏳ Ожидает проверки чека", target_info)
  await _consume_promo_discount_after_payment(user.id)
  PENDING_BILLS.pop(user.id, None)
  await delete_pending_bill_db(user.id)
  await _activate_send_thread(message.bot, user.id, kind="order")

  journey = CLIENT_JOURNEY.get(user.id)
  if journey is not None:
    journey["has_unpaid_active"] = False
    journey["order_status"] = "⏳ Ожидает проверки чека"

  notify_ids = {uid for uid in (ADMIN_ID, MANAGER_ID) if uid}
  order_kb = _staff_paid_order_keyboard(user.id)
  summary_card = _build_client_journey_summary(user.id, order_status_override="⏳ Ожидает проверки чека")
  for uid in notify_ids:
    try:
      await message.bot.send_document(
          chat_id=uid,
          document=message.document.file_id,
          caption=(
              f"🛒 <b>Новая квитанция (документ)</b>\n\n"
              f"{summary_card}\n\n"
              f"{_staff_commands_cheat_sheet()}"
          ),
          reply_markup=order_kb,
          parse_mode="HTML",
      )
    except Exception:
      pass

  text = "✅ Квитанция получена! Менеджер проверит платеж в течение 25 минут."
  keyboard = InlineKeyboardMarkup(
      inline_keyboard=[[InlineKeyboardButton(text="🏠 На главную", callback_data="back_home", style="primary")]]
  )
  await render_step(message, state, "main.jpg", text, keyboard)
  await state.clear()


# === ЗАЩИТНЫЕ (FALLBACK) ХЕНДЛЕРЫ ===
@router.message(OrderForm.promocode)
async def fallback_promocode(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте промокод одним словом в текстовом сообщении.")


@router.message(OrderForm.target_username)
async def fallback_target_username(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте текстовое сообщение с описанием задачи.")


@router.message(OrderForm.special_link)
async def fallback_special_link(message: Message):
  await message.reply("⚠️ Пожалуйста, отправьте текстовое сообщение со ссылкой на цель.")


@router.message(OrderForm.receipt)
async def fallback_order_receipt(message: Message, state: FSMContext):
  ctx = await _get_payment_context(message.from_user.id, state)
  if ctx["payment_method"] == "crypto":
    await message.reply("⚠️ Пожалуйста, отправьте фото скриншот оплаты перевода.")
  else:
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
  global DP_INSTANCE
  await init_db()
  bot = Bot(token=BOT_TOKEN)
  await load_persistent_state(bot=bot)
  dp = Dispatcher()
  DP_INSTANCE = dp
  dp.include_router(router)

  try:
    await bot.set_my_commands([
        BotCommand(command="start", description="Главное меню"),
        BotCommand(command="restart", description="🔄 Перезапуск / Сброс бота"),
        BotCommand(command="order", description="Заказать услугу"),
        BotCommand(command="my_orders", description="Мои заказы"),
        BotCommand(command="reputation", description="Репутация"),
    ])
  except Exception as e:
    logger.warning(f"Не удалось установить команды: {e}")

  asyncio.create_task(start_web_server())
  asyncio.create_task(scheduled_broadcast(bot))
  await bot.delete_webhook(drop_pending_updates=True)

  while True:
    try:
      logger.info("Запуск поллинга кибер-бота...")
      await dp.start_polling(bot)
    except Exception as e:
      logger.error(f"Ошибка поллинга: {e}. Переподключение через 5 секунд...")
      await asyncio.sleep(5)


if __name__ == "__main__":
  asyncio.run(main())

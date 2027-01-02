        
# ===============================================================================
#  Hollywood FILE SENDER / DOWNLOADER BOT  —  main.py  v6.0
#  Dedicated entirely to Hollywood Database.
# ===============================================================================

import os
import re
import io
import csv
import time
import base64
import hmac
import hashlib
import asyncio
import logging
import sys
import signal
from datetime import datetime, timedelta, timezone

from aiohttp import web
from motor.motor_asyncio import AsyncIOMotorClient
from dotenv import load_dotenv
from pyrogram import Client, filters, enums
from pyrogram.errors import (
    FloodWait,
    FileReferenceExpired,
    UserIsBlocked,
    PeerIdInvalid,
    UserNotParticipant,
    MessageNotModified,
    RPCError
)
from pyrogram.types import (
    Message,
    CallbackQuery,
    InlineKeyboardMarkup,
    InlineKeyboardButton
)
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s - %(levelname)s] - %(message)s'
)
LOGGER = logging.getLogger(__name__)
logging.getLogger("pyrogram").setLevel(logging.WARNING)


# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

class Config:
    API_ID    = int(os.environ.get("API_ID", 0))
    API_HASH  = os.environ.get("API_HASH", "")
    BOT_TOKEN = os.environ.get("BOT_TOKEN", "")

    raw_admins = os.environ.get("ADMIN_IDS", "").strip()
    ADMIN_IDS  = (
        [int(x.strip()) for x in re.split(r"[,\s]+", raw_admins) if x.strip()]
        if raw_admins else []
    )

    MONGO_URI      = os.environ.get("MONGO_URI", "")
    LOG_CHANNEL_ID = int(os.environ.get("LOG_CHANNEL_ID", 0))
    KC_LINK_SECRET = os.environ.get(
        "KC_LINK_SECRET",
        "6f9b2d41a7c48f3e8c1e94b2d0f7a9c8b3e1f62a9d4e7f1b2c3a4d5e6f708192"
    )

    TOKEN_EXPIRY_SECONDS = int(os.environ.get("TOKEN_EXPIRY_SECONDS", 1800))
    FILE_DELETE_HOURS    = int(os.environ.get("FILE_DELETE_HOURS", 12))

    WORKER_TOKEN_SKEW_SECONDS = int(os.environ.get("WORKER_TOKEN_SKEW_SECONDS", 120))
    WORKER_TOKEN_MAX_TTL      = int(os.environ.get("WORKER_TOKEN_MAX_TTL", 86400))

    # Hollywood specific website URL
    WEBSITE_URL         = os.environ.get("WEBSITE_URL", "https://www.keralacaptain.site")
    WEBSITE_BUTTON_TEXT = os.environ.get("WEBSITE_BUTTON_TEXT", "🎬 Get Movis & wab series Link")

    PORT = int(os.environ.get("PORT", 8080))


if not all([Config.API_ID, Config.API_HASH, Config.BOT_TOKEN,
            Config.MONGO_URI, Config.LOG_CHANNEL_ID]):
    LOGGER.critical("FATAL: Missing required environment variables.")
    sys.exit(1)

if Config.KC_LINK_SECRET == "6f9b2d41a7c48f3e8c1e94b2d0f7a9c8b3e1f62a9d4e7f1b2c3a4d5e6f708192":
    LOGGER.warning("WARNING: Using default KC_LINK_SECRET. Change it!")

if not Config.ADMIN_IDS:
    LOGGER.warning("No ADMIN_IDS configured — admin commands will be disabled.")


# ─────────────────────────────────────────────────────────────────────────────
# MONGODB SETUP - EXCLUSIVELY Hollywood
# ─────────────────────────────────────────────────────────────────────────────

try:
    db_client = AsyncIOMotorClient(Config.MONGO_URI)
    
    # Connect directly to the Hollywood Database
    db = db_client["KeralaCaptainBotDB"]
    LOGGER.info(f"Connected exclusively to DB: {db.name}")

except Exception as e:
    LOGGER.critical(f"Could not connect to MongoDB: {e}", exc_info=True)
    sys.exit(1)

# Map all collections to the Hollywood database
media_collection   = db["media"]  # 
users_col          = db["users"]
sent_files_log_col = db["sent_files_log"]
settings_col       = db["bot_settings"]
conversations_col  = db["conversations"]
issued_tokens_col  = db["issued_tokens"]
temp_tokens_col    = db["temp_tokens"]
download_stats_col = db["download_stats"] # 


# ─────────────────────────────────────────────────────────────────────────────
# BOT CLIENT
# ─────────────────────────────────────────────────────────────────────────────

SETTINGS: dict = {}

bot = Client(
    name="HollywoodSenderBot",
    api_id=Config.API_ID,
    api_hash=Config.API_HASH,
    bot_token=Config.BOT_TOKEN,
)

start_time = time.time()

BOT_USERNAME = ""


async def get_bot_username() -> str:
    global BOT_USERNAME
    if BOT_USERNAME:
        return BOT_USERNAME
    info = await bot.get_me()
    BOT_USERNAME = info.username or ""
    return BOT_USERNAME


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE SETUP
# ─────────────────────────────────────────────────────────────────────────────

async def create_db_indices():
    try:
        # issued_tokens
        existing = [i["name"] for i in await issued_tokens_col.list_indexes().to_list(None)]
        if "hash_1" not in existing:
            await issued_tokens_col.create_index("hash", unique=True, name="hash_1")
        if "expire_at_1" not in existing:
            await issued_tokens_col.create_index("expire_at", expireAfterSeconds=0, name="expire_at_1")

        # users
        existing = [i["name"] for i in await users_col.list_indexes().to_list(None)]
        if "limit_window_start_1" not in existing:
            await users_col.create_index("limit_window_start", name="limit_window_start_1")
        if "is_whitelisted_1" not in existing:
            await users_col.create_index("is_whitelisted", name="is_whitelisted_1")

        # media (Movies)
        names = [i["name"] for i in await media_collection.list_indexes().to_list(None)]
        if "wp_post_id_1" not in names:
            await media_collection.create_index("wp_post_id", name="wp_post_id_1")

        # temp_tokens TTL
        existing = [i["name"] for i in await temp_tokens_col.list_indexes().to_list(None)]
        if "expiry_1" not in existing:
            await temp_tokens_col.create_index("expiry", expireAfterSeconds=0, name="expiry_1")

        # download_stats: index on date for fast range queries
        existing = [i["name"] for i in await download_stats_col.list_indexes().to_list(None)]
        if "date_1" not in existing:
            await download_stats_col.create_index("date", name="date_1")

        LOGGER.info("DB indices ensured successfully.")
    except Exception as e:
        LOGGER.error(f"Error creating indices: {e}", exc_info=True)


async def load_settings_from_db():
    global SETTINGS
    try:
        doc = await settings_col.find_one({"_id": "bot_config"})
        if doc:
            SETTINGS = doc
        else:
            default_settings = {
                "_id": "bot_config",
                "force_sub_enabled": False,
                "force_sub_channel_id": 0,
                "protect_content_enabled": True,
                "daily_limit": 5,
                "file_delete_hours": Config.FILE_DELETE_HOURS,
                "token_expiry_seconds": Config.TOKEN_EXPIRY_SECONDS,
                "single_use_tokens": True,
            }
            await settings_col.insert_one(default_settings)
            SETTINGS = default_settings
        SETTINGS["file_delete_hours"]    = Config.FILE_DELETE_HOURS
        SETTINGS["token_expiry_seconds"] = Config.TOKEN_EXPIRY_SECONDS
        LOGGER.info("Bot Settings loaded.")
    except Exception as e:
        LOGGER.error(f"Could not load settings: {e}", exc_info=True)
        SETTINGS.update({
            "force_sub_enabled": False, "force_sub_channel_id": 0,
            "protect_content_enabled": True, "daily_limit": 5,
            "file_delete_hours": Config.FILE_DELETE_HOURS,
            "token_expiry_seconds": Config.TOKEN_EXPIRY_SECONDS,
            "single_use_tokens": True,
        })


async def update_db_setting(key: str, value):
    SETTINGS[key] = value
    try:
        await settings_col.update_one(
            {"_id": "bot_config"}, {"$set": {key: value}}, upsert=True
        )
    except Exception as e:
        LOGGER.error(f"Failed to update setting {key}: {e}", exc_info=True)


# ─────────────────────────────────────────────────────────────────────────────
# USER HELPERS
# ─────────────────────────────────────────────────────────────────────────────

async def get_user_data(user_id: int):
    user_data = await users_col.find_one({"_id": user_id})
    if not user_data:
        new_user = {
            "_id": user_id,
            "join_date": datetime.now(timezone.utc),
            "daily_file_count": 0,
            "limit_window_start": None,
            "is_banned": False,
            "is_whitelisted": False,
        }
        try:
            await users_col.insert_one(new_user)
            user_data = new_user
        except Exception:
            user_data = await users_col.find_one({"_id": user_id}) or new_user
    return user_data


async def update_user_data(user_id: int, update_query: dict):
    try:
        await users_col.update_one({"_id": user_id}, update_query, upsert=True)
    except Exception as e:
        LOGGER.error(f"Failed to update user {user_id}: {e}", exc_info=True)


async def get_total_users_count():
    try:
        return await users_col.count_documents({})
    except Exception:
        return 0


async def get_today_users_count():
    try:
        today = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        return await users_col.count_documents({"join_date": {"$gte": today}})
    except Exception:
        return 0


async def get_banned_users_count():
    try:
        return await users_col.count_documents({"is_banned": True})
    except Exception:
        return 0


async def get_all_user_ids():
    cursor = users_col.find({"is_banned": False}, {"_id": 1})
    return [doc["_id"] async for doc in cursor]


# ─────────────────────────────────────────────────────────────────────────────
# PERSISTENT DOWNLOAD STATS
# ─────────────────────────────────────────────────────────────────────────────

async def record_download_stat(user_id: int, file_name: str, post_id: int | None):
    """Record one download event. Used by stats panel."""
    try:
        now = datetime.now(timezone.utc)
        await download_stats_col.insert_one({
            "user_id":   user_id,
            "file_name": file_name or "unknown",
            "post_id":   post_id,
            "date":      now,
            "date_day":  now.strftime("%Y-%m-%d"),
        })
    except Exception as e:
        LOGGER.error(f"record_download_stat error: {e}")


async def get_stats_for_period(start: datetime, end: datetime | None = None) -> dict:
    """Return download stats for a given time range."""
    match = {"date": {"$gte": start}}
    if end:
        match["date"]["$lt"] = end

    count = await download_stats_col.count_documents(match)

    # Top file in period
    top_file_pipe = [
        {"$match": match},
        {"$group": {"_id": "$file_name", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 1},
    ]
    top_files = await download_stats_col.aggregate(top_file_pipe).to_list(1)

    # Top user in period
    top_user_pipe = [
        {"$match": match},
        {"$group": {"_id": "$user_id", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 1},
    ]
    top_users = await download_stats_col.aggregate(top_user_pipe).to_list(1)

    return {
        "count":          count,
        "top_file":       top_files[0]["_id"]    if top_files else "—",
        "top_file_count": top_files[0]["count"]  if top_files else 0,
        "top_user":       top_users[0]["_id"]    if top_users else "—",
        "top_user_count": top_users[0]["count"]  if top_users else 0,
    }


# ─────────────────────────────────────────────────────────────────────────────
# CONVERSATION HELPERS
# ─────────────────────────────────────────────────────────────────────────────

async def set_admin_conv(chat_id, stage):
    await conversations_col.update_one(
        {"_id": chat_id}, {"$set": {"stage": stage}}, upsert=True
    )

async def get_admin_conv(chat_id):
    return await conversations_col.find_one({"_id": chat_id})

async def clear_admin_conv(chat_id):
    await conversations_col.delete_one({"_id": chat_id})


# ─────────────────────────────────────────────────────────────────────────────
# MEDIA / FILE-ID LOOKUP (Hollywood ONLY)
# ─────────────────────────────────────────────────────────────────────────────

async def get_media_by_post_id(post_id: int):
    """Search only in Hollywood database."""
    try:
        doc = await media_collection.find_one({"wp_post_id": post_id})
        if doc:
            return doc, "Hollywood"
        return None, None
    except Exception as e:
        LOGGER.error(f"get_media_by_post_id {post_id}: {e}", exc_info=True)
        return None, None


async def update_media_links_in_db(post_id: int, new_message_ids, stream_link: str = ""):
    """Update message IDs in the Hollywood collection."""
    try:
        await media_collection.update_one(
            {"wp_post_id": post_id},
            {"$set": {"message_ids": new_message_ids}},
        )
        LOGGER.info(f"Updated media links for post {post_id} in Hollywood DB")
    except Exception as e:
        LOGGER.error(f"update_media_links_in_db {post_id}: {e}", exc_info=True)


async def get_post_id_from_msg_id(msg_id: int):
    """Search only in the Hollywood collection."""
    try:
        # Hollywood typically uses a dictionary for qualities
        cursor = media_collection.find({})
        async for document in cursor:
            qualities = document.get("qualities", {})
            if isinstance(qualities, dict):
                if msg_id in qualities.values():
                    return document.get("wp_post_id")
            
            # Fallback format for safety
            mid = document.get("message_ids", {})
            if isinstance(mid, dict):
                for v in mid.values():
                    cid = v if isinstance(v, int) else (v.get("id") if isinstance(v, dict) else None)
                    if cid == msg_id:
                        return document.get("wp_post_id")
            elif isinstance(mid, list):
                for item in mid:
                    if isinstance(item, dict) and item.get("id") == msg_id:
                        return document.get("wp_post_id")

        return None
    except Exception as e:
        LOGGER.error(f"get_post_id_from_msg_id {msg_id}: {e}", exc_info=True)
        return None


# ─────────────────────────────────────────────────────────────────────────────
# TOKEN HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def _base64url_decode(s: str) -> bytes:
    padding = "=" * (-len(s) % 4)
    return base64.urlsafe_b64decode(s + padding)

def token_hash_raw(token_raw: str) -> str:
    return hashlib.sha256(token_raw.encode()).hexdigest()

def compute_expected_hmac(payload: str) -> str:
    return hmac.new(Config.KC_LINK_SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()

def parse_token_raw(token_b64: str):
    try:
        token_raw = _base64url_decode(token_b64).decode()
        return token_raw, None
    except Exception as e:
        return None, str(e)


async def verify_token_basic(token_b64: str, expected_bot_username: str):
    if not token_b64:
        return None, None
    token_raw, err = parse_token_raw(token_b64)
    if not token_raw:
        LOGGER.warning(f"Token decode error: {err}")
        return None, None
    try:
        if ":" not in token_raw:
            return None, None
        payload, sig_from_token = token_raw.rsplit(":", 1)
        if not hmac.compare_digest(compute_expected_hmac(payload), sig_from_token):
            LOGGER.warning("Invalid token signature.")
            return None, None
        parts = payload.split(":", 3)
        if len(parts) != 4:
            return None, None
        msg_id_s, expiry_s, bot_username, nonce = parts
        if bot_username.lower() != expected_bot_username.lower():
            return None, None
        if time.time() > int(expiry_s):
            LOGGER.warning(f"Expired token for msg {msg_id_s}.")
            return None, None
        return int(msg_id_s), token_raw
    except Exception as e:
        LOGGER.error(f"Token verification error: {e}", exc_info=True)
        return None, None


WORKER_TOKEN_RE      = re.compile(r"w[A-Za-z0-9_-]{51}")
WORKER_TOKEN_CONTEXT = b"kcw1|"


def is_worker_token(token: str) -> bool:
    return bool(token) and WORKER_TOKEN_RE.fullmatch(token) is not None


def verify_worker_token(token: str, expected_bot_username: str):
    if not is_worker_token(token) or not expected_bot_username:
        return None
    try:
        encoded = token[1:]
        raw = _base64url_decode(encoded)
        if len(raw) != 38 or raw[0] != 1:
            return None
        if base64.urlsafe_b64encode(raw).rstrip(b"=").decode() != encoded:
            return None
        body, signature = raw[:22], raw[22:]
        context  = WORKER_TOKEN_CONTEXT + expected_bot_username.lower().encode() + b"|"
        expected = hmac.new(
            Config.KC_LINK_SECRET.encode(), context + body, hashlib.sha256
        ).digest()[:16]
        if not hmac.compare_digest(expected, signature):
            LOGGER.warning("Invalid worker token signature.")
            return None
        message_id = int.from_bytes(body[1:6], "big")
        post_id    = int.from_bytes(body[6:10], "big")
        expiry     = int.from_bytes(body[10:14], "big")
        if message_id <= 0:
            return None
        now  = time.time()
        skew = Config.WORKER_TOKEN_SKEW_SECONDS
        if now > expiry + skew:
            LOGGER.warning(f"Expired worker token for msg {message_id}.")
            return None
        if expiry - now > Config.WORKER_TOKEN_MAX_TTL + skew:
            LOGGER.warning("Worker token expiry too far in the future.")
            return None
        return {
            "message_id": message_id,
            "post_id":    post_id or None,
            "expiry":     expiry,
            "hash":       hashlib.sha256(WORKER_TOKEN_CONTEXT + raw).hexdigest(),
        }
    except Exception as e:
        LOGGER.error(f"Worker token verification error: {e}", exc_info=True)
        return None


async def claim_worker_token(token_hash: str, user_id: int, expiry: int) -> bool:
    now_utc = datetime.now(timezone.utc)
    try:
        await issued_tokens_col.insert_one({
            "hash":      token_hash,
            "kind":      "worker_v1",
            "used":      True,
            "used_by":   user_id,
            "used_at":   now_utc,
            "expire_at": datetime.fromtimestamp(
                expiry + Config.WORKER_TOKEN_SKEW_SECONDS + 3600, timezone.utc
            ),
        })
        return True
    except DuplicateKeyError:
        return False


async def release_worker_token(token_hash: str, user_id: int):
    try:
        await issued_tokens_col.delete_one(
            {"hash": token_hash, "kind": "worker_v1", "used_by": user_id}
        )
    except Exception as e:
        LOGGER.error(f"release_worker_token: {e}", exc_info=True)


async def kc_generate_short_id(length=9):
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
    b_bytes = os.urandom(length)
    return "".join(alphabet[b % len(alphabet)] for b in b_bytes)


async def create_short_token_for_msg(
    message_id: int, bot_username: str, signature: str, post_id: int | None = None
) -> str | None:
    expiry_seconds = SETTINGS.get("token_expiry_seconds", Config.TOKEN_EXPIRY_SECONDS)
    expiry_ts  = int(time.time() + expiry_seconds)
    expiry_dt  = datetime.fromtimestamp(expiry_ts, timezone.utc)
    nonce      = hashlib.sha256(os.urandom(16)).hexdigest()[:16]

    for _ in range(5):
        short_id = await kc_generate_short_id()
        doc = {
            "_id":        short_id,
            "message_id": message_id,
            "expiry":     expiry_dt,
            "expiry_ts":  expiry_ts,
            "bot":        bot_username,
            "nonce":      nonce,
            "signature":  signature,
            "created_at": datetime.now(timezone.utc),
            "post_id":    post_id,
        }
        try:
            await temp_tokens_col.insert_one(doc)
            return short_id
        except DuplicateKeyError:
            await asyncio.sleep(0.01)
        except Exception as e:
            LOGGER.error(f"API Token Insert Failed: {e}", exc_info=True)
            return None
    LOGGER.error("Failed to generate unique short_id after 5 attempts.")
    return None


async def resolve_short_token(short_id: str, expected_bot_username: str):
    try:
        doc = await temp_tokens_col.find_one({"_id": short_id})
        if not doc:
            return None
        bot_for = doc.get("bot")
        if bot_for and bot_for.lower() != expected_bot_username.lower():
            LOGGER.warning(f"Short token bot mismatch.")
            return None
        expiry_ts = doc.get("expiry_ts")
        if expiry_ts and time.time() > int(expiry_ts):
            LOGGER.warning("Short token expired.")
            return None
        return doc
    except Exception as e:
        LOGGER.error(f"resolve_short_token {short_id}: {e}", exc_info=True)
        return None


async def claim_and_delete_short_token(short_id: str, user_id: int):
    try:
        return await temp_tokens_col.find_one_and_delete({"_id": short_id})
    except Exception as e:
        LOGGER.error(f"claim_and_delete_short_token {short_id}: {e}", exc_info=True)
        return None


async def refresh_file_reference(bot_client: Client, expired_msg_id: int):
    LOGGER.warning(f"Refreshing expired msg {expired_msg_id}")
    try:
        post_id = await get_post_id_from_msg_id(expired_msg_id)
        if not post_id:
            LOGGER.error(f"No post_id for {expired_msg_id}")
            return
        original_msg = await bot_client.get_messages(Config.LOG_CHANNEL_ID, expired_msg_id)
        if not original_msg:
            return
        refreshed = await original_msg.forward(Config.LOG_CHANNEL_ID)
        new_msg_id = refreshed.id
        LOGGER.info(f"Refreshed: {expired_msg_id} → {new_msg_id}")
        media_doc, source = await get_media_by_post_id(post_id)
        if not media_doc:
            return
        old_q = media_doc.get("message_ids", {}) or media_doc.get("qualities", {})
        new_q = None
        found = False
        if isinstance(old_q, list):
            new_q = []
            for item in old_q:
                ni = item.copy()
                if ni.get("id") == expired_msg_id:
                    ni["id"] = new_msg_id
                    found = True
                new_q.append(ni)
        elif isinstance(old_q, dict):
            new_q = old_q.copy()
            for k, v in old_q.items():
                cid = v if isinstance(v, int) else (v.get("id") if isinstance(v, dict) else None)
                if cid == expired_msg_id:
                    new_q[k] = new_msg_id if isinstance(v, int) else {**v, "id": new_msg_id}
                    found = True
                    break
        if found:
            await update_media_links_in_db(post_id, new_q, media_doc.get("stream_link", ""))
    except Exception as e:
        LOGGER.critical(f"Unhandled error during refresh: {e}", exc_info=True)


# ─────────────────────────────────────────────────────────────────────────────
# FORCE SUBSCRIBE
# ─────────────────────────────────────────────────────────────────────────────

async def check_force_sub(user_id: int) -> bool:
    fsub_channel = SETTINGS.get("force_sub_channel_id", 0)
    if not SETTINGS.get("force_sub_enabled") or not fsub_channel:
        return True
    try:
        await bot.get_chat_member(fsub_channel, user_id)
        return True
    except UserNotParticipant:
        return False
    except RPCError as e:
        LOGGER.error(f"check_force_sub: {e}", exc_info=True)
        return False
    except Exception as e:
        LOGGER.error(f"check_force_sub unexpected: {e}", exc_info=True)
        return False


def build_fsub_keyboard(invite_url: str) -> InlineKeyboardMarkup:
    """Buttons updated as per user request"""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✅Join Channel✅", url=invite_url)],
        [InlineKeyboardButton("♻️try again ♻️", callback_data="fsub_try_again")],
    ])


# ─────────────────────────────────────────────────────────────────────────────
# SENT FILE LOGGING
# ─────────────────────────────────────────────────────────────────────────────

async def log_sent_file_for_deletion(
    user_id: int, message_obj: Message,
    original_message_id: int, post_id: int | None = None,
    file_name: str | None = None,
):
    try:
        delete_hours = SETTINGS.get("file_delete_hours", Config.FILE_DELETE_HOURS)
        delete_at    = datetime.now(timezone.utc) + timedelta(hours=delete_hours)

        if not file_name:
            if getattr(message_obj, "document", None):
                file_name = getattr(message_obj.document, "file_name", None)
            if not file_name and message_obj.caption:
                file_name = message_obj.caption.strip().split("\n", 1)[0][:200]
            file_name = file_name or "your file"

        await sent_files_log_col.insert_one({
            "user_id":                user_id,
            "telegram_message_id":    message_obj.id,
            "log_channel_message_id": original_message_id,
            "file_name":              file_name,
            "sent_at":                datetime.now(timezone.utc),
            "delete_at":              delete_at,
            "post_id":                post_id,
        })

        await record_download_stat(user_id, file_name, post_id)

    except Exception as e:
        LOGGER.error(f"log_sent_file_for_deletion: {e}", exc_info=True)


# ─────────────────────────────────────────────────────────────────────────────
# AUTO-DELETE TASK 
# ─────────────────────────────────────────────────────────────────────────────

async def auto_delete_task():
    await asyncio.sleep(60)
    LOGGER.info("Auto-delete task started.")
    while True:
        try:
            now_utc          = datetime.now(timezone.utc)
            one_hour_later   = now_utc + timedelta(hours=1)

            # ── 1-hour pre-delete notification ────────────────────────────────
            cursor_notify = sent_files_log_col.find({
                "delete_at":              {"$lte": one_hour_later, "$gt": now_utc},
                "notified_before_delete": {"$ne": True},
            })
            async for record in cursor_notify:
                try:
                    prev = await sent_files_log_col.find_one_and_update(
                        {"_id": record["_id"], "notified_before_delete": {"$ne": True}},
                        {"$set": {"notified_before_delete": True}},
                        return_document=ReturnDocument.BEFORE,
                    )
                except Exception:
                    prev = None
                if not prev:
                    continue

                uid       = record.get("user_id")
                fname     = record.get("file_name", "your file")
                
                # Short message with the new URL
                remind_msg = (
                    f"⏰ <b>1 hour left!</b> <i>{fname}</i> will be deleted soon.\n"
                    f"Download now 👉 {Config.WEBSITE_URL}"
                )
                try:
                    await bot.send_message(uid, remind_msg, parse_mode=enums.ParseMode.HTML)
                except Exception:
                    pass

            # ── Delete expired files ──────────────────────────────────────────
            cursor = sent_files_log_col.find({"delete_at": {"$lte": now_utc}})
            async for record in cursor:
                uid    = record.get("user_id")
                tmsg   = record.get("telegram_message_id")
                fname  = record.get("file_name", "your file")

                # Delete from user's Telegram chat
                try:
                    await bot.delete_messages(chat_id=uid, message_ids=tmsg)
                except (UserIsBlocked, PeerIdInvalid, MessageNotModified):
                    pass
                except Exception as e:
                    LOGGER.error(f"Delete msg {tmsg} for {uid}: {e}", exc_info=True)

                # Short expiry notification with new website link
                expiry_msg = (
                    f"🗑 <b>File Deleted</b>\n\n"
                    f"<i>{fname}</i> has been removed due to copyright.\n\n"
                    f"🎬 Get a fresh download link:\n{Config.WEBSITE_URL}"
                )
                try:
                    await bot.send_message(
                        uid, expiry_msg,
                        parse_mode=enums.ParseMode.HTML,
                        reply_markup=InlineKeyboardMarkup([
                            [InlineKeyboardButton(
                                Config.WEBSITE_BUTTON_TEXT,
                                url=Config.WEBSITE_URL
                            )]
                        ]),
                    )
                except (UserIsBlocked, PeerIdInvalid):
                    pass
                except Exception as e:
                    LOGGER.error(f"Expiry notification to {uid}: {e}", exc_info=True)

                # Remove log record
                try:
                    await sent_files_log_col.delete_one({"_id": record["_id"]})
                except Exception as e:
                    LOGGER.error(f"Delete sent_files_log record: {e}", exc_info=True)

        except Exception as e:
            LOGGER.critical(f"auto_delete_task loop error: {e}", exc_info=True)

        await asyncio.sleep(60)


# ─────────────────────────────────────────────────────────────────────────────
# COMMANDS
# ─────────────────────────────────────────────────────────────────────────────

_START_RE = re.compile(r'^/start(?:@[\w_]+)?(?:[ =])?(.+)?$', flags=re.IGNORECASE)

@bot.on_message(filters.command("start") & filters.private)
async def start_command_handler(client: Client, message: Message):
    user_id = message.from_user.id

    if user_id in Config.ADMIN_IDS:
        m = _START_RE.match((message.text or "").strip())
        if not (m and m.group(1)):
            await admin_panel_handler(client, message)
            return

    user_data = await get_user_data(user_id)
    if user_data.get("is_banned", False):
        await message.reply_text(
            "❌ <b>You are banned from using this bot.</b>",
            parse_mode=enums.ParseMode.HTML,
        )
        return

    LOGGER.info(f"[START] user={user_id} text={message.text!r}")

    token = None
    text  = (message.text or "").strip()
    m     = _START_RE.match(text)
    if m and m.group(1):
        token = m.group(1).strip()
    if not token:
        await message.reply_text(
            "👋 <b>Welcome!</b>\n\n"
            "Visit our website to find movies and click the download button.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
            ]),
            parse_mode=enums.ParseMode.HTML,
        )
        return

    is_worker          = is_worker_token(token)
    is_short           = (not is_worker) and bool(re.fullmatch(r'[A-Za-z0-9]{4,20}', token))
    bot_username       = await get_bot_username()
    msg_id_to_send     = None
    token_raw_claim    = None
    post_id_for_log    = None
    worker_claim       = None

    if is_worker:
        worker_claim = verify_worker_token(token, bot_username)
        if not worker_claim:
            await message.reply_text(
                "⏳ <b>Link expired.</b>\n\nGet a fresh link from the website.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                ]),
                parse_mode=enums.ParseMode.HTML,
            )
            return
        msg_id_to_send  = worker_claim["message_id"]
        post_id_for_log = worker_claim["post_id"]
    elif is_short:
        doc = await resolve_short_token(token, bot_username)
        if not doc:
            await message.reply_text(
                "⏳ <b>Link expired.</b>\n\nGet a fresh link from the website.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                ]),
                parse_mode=enums.ParseMode.HTML,
            )
            return
        msg_id_to_send  = int(doc.get("message_id"))
        token_raw_claim = token
        post_id_for_log = doc.get("post_id")
    else:
        msg_id_to_send, legacy_raw = await verify_token_basic(token, bot_username)
        if not msg_id_to_send:
            await message.reply_text(
                "⏳ <b>Link expired.</b>\n\nGet a fresh link from the website.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                ]),
                parse_mode=enums.ParseMode.HTML,
            )
            return
        token_raw_claim = legacy_raw

    # ── Force Subscribe check ─────────────────────────────────────────────────
    if SETTINGS.get("force_sub_enabled"):
        is_joined = await check_force_sub(user_id)
        if not is_joined:
            fsub_channel = SETTINGS.get("force_sub_channel_id")
            invite_url   = Config.WEBSITE_URL
            try:
                if isinstance(fsub_channel, str) and fsub_channel.startswith("@"):
                    invite_url = f"https://t.me/{fsub_channel.lstrip('@')}"
                else:
                    ch = await client.get_chat(fsub_channel)
                    invite_url = (
                        ch.invite_link
                        or (f"https://t.me/{ch.username}" if ch.username else Config.WEBSITE_URL)
                    )
            except Exception as e:
                LOGGER.error(f"build_invite: {e}")

            # Save the pending token so Try Again can resume
            await conversations_col.update_one(
                {"_id": user_id},
                {"$set": {"pending_token": token, "pending_is_short": is_short}},
                upsert=True,
            )

            await message.reply_text(
                "🔔 <b>Join Required</b>\n\n"
                "Please join our channel to download movies.\n",
                reply_markup=build_fsub_keyboard(invite_url),
                parse_mode=enums.ParseMode.HTML,
            )
            return

    await _send_file_to_user(
        client, message, user_id, user_data,
        msg_id_to_send, token_raw_claim, is_short, post_id_for_log,
        worker_claim=worker_claim,
    )


@bot.on_callback_query(filters.regex("^fsub_try_again$"))
async def fsub_try_again(client: Client, cb: CallbackQuery):
    await cb.answer()
    user_id   = cb.from_user.id
    user_data = await get_user_data(user_id)

    if user_data.get("is_banned"):
        return await cb.answer("You are banned.", show_alert=True)

    is_joined = await check_force_sub(user_id)
    if not is_joined:
        return await cb.answer(
            "❌ You haven't joined the channel yet!", show_alert=True
        )

    conv_doc = await conversations_col.find_one({"_id": user_id})
    token    = conv_doc.get("pending_token") if conv_doc else None
    is_short = conv_doc.get("pending_is_short", True) if conv_doc else True

    if not token:
        try:
            await cb.message.edit_text(
                "✅ You have joined! Please use the download link from the website again.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                ]),
            )
        except Exception:
            pass
        return

    await conversations_col.update_one(
        {"_id": user_id},
        {"$unset": {"pending_token": "", "pending_is_short": ""}},
    )

    bot_username = await get_bot_username()

    msg_id_to_send  = None
    token_raw_claim = None
    post_id_for_log = None
    worker_claim    = None

    if is_worker_token(token):
        is_short     = False
        worker_claim = verify_worker_token(token, bot_username)
        if not worker_claim:
            try:
                await cb.message.edit_text(
                    "⏳ <b>Link expired.</b> Get a fresh one from the website.",
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                    ]),
                )
            except Exception:
                pass
            return
        msg_id_to_send  = worker_claim["message_id"]
        post_id_for_log = worker_claim["post_id"]
    elif is_short:
        doc = await resolve_short_token(token, bot_username)
        if not doc:
            try:
                await cb.message.edit_text(
                    "⏳ <b>Link expired.</b> Get a fresh one from the website.",
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                    ]),
                )
            except Exception:
                pass
            return
        msg_id_to_send  = int(doc.get("message_id"))
        token_raw_claim = token
        post_id_for_log = doc.get("post_id")
    else:
        msg_id_to_send, legacy_raw = await verify_token_basic(token, bot_username)
        if not msg_id_to_send:
            try:
                await cb.message.edit_text(
                    "⏳ <b>Link expired.</b> Get a fresh one from the website.",
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                    ]),
                )
            except Exception:
                pass
            return
        token_raw_claim = legacy_raw

    try:
        await cb.message.delete()
    except Exception:
        pass

    fake_msg = cb.message
    await _send_file_to_user(
        client, fake_msg, user_id, user_data,
        msg_id_to_send, token_raw_claim, is_short, post_id_for_log,
        worker_claim=worker_claim,
    )


async def _send_file_to_user(
    client, message, user_id: int, user_data: dict,
    msg_id_to_send: int, token_raw_claim, is_short: bool,
    post_id_for_log: int | None,
    worker_claim: dict | None = None,
):
    status_msg = await message.reply_text(
        "✅ <b>Verified. Sending file…</b>",
        parse_mode=enums.ParseMode.HTML,
    )

    claimed_worker_hash = None
    delivered           = False

    try:
        protect_default  = SETTINGS.get("protect_content_enabled", True)
        is_whitelisted   = user_data.get("is_whitelisted", False)
        protect_final    = protect_default and not is_whitelisted

        if worker_claim and SETTINGS.get("single_use_tokens", True):
            if not await claim_worker_token(
                worker_claim["hash"], user_id, worker_claim["expiry"]
            ):
                await status_msg.edit_text(
                    "❌ <b>Link already used.</b> Get a fresh link.",
                    parse_mode=enums.ParseMode.HTML,
                )
                return
            claimed_worker_hash = worker_claim["hash"]

        sent_file_msg = await client.copy_message(
            chat_id=user_id,
            from_chat_id=Config.LOG_CHANNEL_ID,
            message_id=msg_id_to_send,
            protect_content=protect_final,
        )
        if not sent_file_msg:
            await status_msg.edit_text(
                "❌ <b>Could not send file. Please try again.</b>",
                parse_mode=enums.ParseMode.HTML,
            )
            return

        delivered = True

        # ── Claim token ───────────────────────────────────────────────────────
        claimed = True
        if SETTINGS.get("single_use_tokens", True) and not worker_claim:
            if is_short:
                doc_claimed = await claim_and_delete_short_token(token_raw_claim, user_id)
                if not doc_claimed:
                    try:
                        await bot.delete_messages(user_id, sent_file_msg.id)
                    except Exception:
                        pass
                    await status_msg.edit_text(
                        "❌ <b>Link already used.</b> Get a fresh link.",
                        parse_mode=enums.ParseMode.HTML,
                    )
                    return
            else:
                try:
                    raw_hash = token_hash_raw(token_raw_claim)
                    now_utc  = datetime.now(timezone.utc)
                    filt     = {"hash": raw_hash, "$or": [{"used": False}, {"used": {"$exists": False}}]}
                    upd      = {"$set": {"used": True, "used_by": user_id, "used_at": now_utc}}
                    doc = await issued_tokens_col.find_one_and_update(
                        filt, upd, return_document=ReturnDocument.AFTER
                    )
                    if not doc:
                        try:
                            await issued_tokens_col.insert_one({
                                "hash": raw_hash, "issued_raw": token_raw_claim,
                                "used": True, "used_by": user_id,
                                "used_at": now_utc, "issued_at": now_utc,
                            })
                        except DuplicateKeyError:
                            existing = await issued_tokens_col.find_one({"hash": raw_hash})
                            if existing and existing.get("used"):
                                claimed = False
                except Exception as e:
                    LOGGER.error(f"Claim legacy token: {e}", exc_info=True)
                    claimed = False

                if not claimed:
                    try:
                        await bot.delete_messages(user_id, sent_file_msg.id)
                    except Exception:
                        pass
                    await status_msg.edit_text(
                        "❌ <b>Link already used.</b> Get a fresh link.",
                        parse_mode=enums.ParseMode.HTML,
                    )
                    return

        # ── Log for auto-delete ───────────────────────────────────────────────
        await log_sent_file_for_deletion(
            user_id, sent_file_msg, msg_id_to_send, post_id_for_log
        )

        try:
            await status_msg.delete()
        except Exception:
            pass

        # ── Custom After-Send Messages ────────────────────────────────────────
        delete_hours = SETTINGS.get("file_delete_hours", Config.FILE_DELETE_HOURS)
        if protect_final:
            after_text = "Why Can't I Forward Because Telegram Is Copyright⚠️"
        else:
            after_text = (
                f"You Can Forward This File Please Download Immediately Watch\n\n"
                f"This File Deleted with in {delete_hours} hour please forward your personal Chat"
            )

        try:
            await sent_file_msg.reply_text(
                after_text,
                parse_mode=enums.ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton(Config.WEBSITE_BUTTON_TEXT, url=Config.WEBSITE_URL)]
                ]),
            )
        except Exception:
            pass

    except FileReferenceExpired:
        LOGGER.warning(f"FileReferenceExpired for {msg_id_to_send}.")
        try:
            await status_msg.edit_text(
                "⏳ <b>File reference expired. Refreshing…</b> Try again in 1 minute.",
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass
        asyncio.create_task(refresh_file_reference(client, msg_id_to_send))

    except (UserIsBlocked, PeerIdInvalid):
        LOGGER.warning(f"User {user_id} blocked or invalid.")
        try:
            await status_msg.delete()
        except Exception:
            pass

    except FloodWait as e:
        wait = int(getattr(e, "x", None) or getattr(e, "value", 10))
        LOGGER.warning(f"FloodWait {wait}s for {user_id}.")
        try:
            await status_msg.edit_text(
                f"⚡ <b>Please wait {wait} seconds.</b>",
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass
        await asyncio.sleep(wait + 1)
        try:
            await status_msg.delete()
        except Exception:
            pass

    except Exception as e:
        LOGGER.error(f"_send_file_to_user {msg_id_to_send} → {user_id}: {e}", exc_info=True)
        try:
            await status_msg.edit_text(
                "❌ <b>Error. Please try again later.</b>",
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass

    finally:
        if claimed_worker_hash and not delivered:
            await release_worker_token(claimed_worker_hash, user_id)


# ─────────────────────────────────────────────────────────────────────────────
# NEW FEATURE: PING COMMAND
# ─────────────────────────────────────────────────────────────────────────────
@bot.on_message(filters.command("ping") & filters.user(Config.ADMIN_IDS))
async def ping_handler(client: Client, message: Message):
    """A new feature added to check bot response time."""
    start_time_ping = time.time()
    reply = await message.reply_text("Pinging...")
    end_time_ping = time.time()
    ping_time = round((end_time_ping - start_time_ping) * 1000, 3)
    await reply.edit_text(f"🏓 Pong!\nResponse time: `{ping_time} ms`")


# ─────────────────────────────────────────────────────────────────────────────
# MISC COMMANDS
# ─────────────────────────────────────────────────────────────────────────────

@bot.on_message(filters.command(["myid", "id"]) & filters.private)
async def myid_handler(client: Client, message: Message):
    await message.reply_text(
        f"<b>Your Telegram ID:</b> <code>{message.from_user.id}</code>",
        parse_mode=enums.ParseMode.HTML,
    )


@bot.on_message(
    filters.command("inspect_token") &
    filters.user(Config.ADMIN_IDS) &
    filters.private
)
async def inspect_token_cmd(client, message: Message):
    if len(message.command) < 2:
        await message.reply_text("Usage: /inspect_token <shortid_or_token>")
        return
    token = message.text.split(" ", 1)[1].strip()
    if re.fullmatch(r"[A-Za-z0-9]{4,20}", token):
        doc = await temp_tokens_col.find_one({"_id": token})
        await message.reply_text(f"<pre>{doc}</pre>", parse_mode=enums.ParseMode.HTML)
        return
    raw, err = parse_token_raw(token)
    if not raw:
        await message.reply_text(f"Decode error: {err}", parse_mode=enums.ParseMode.HTML)
        return
    h   = token_hash_raw(raw)
    doc = await issued_tokens_col.find_one({"hash": h})
    await message.reply_text(
        f"<pre>{raw}</pre>\nhash: {h}\nDB: {doc}",
        parse_mode=enums.ParseMode.HTML,
    )


@bot.on_message(
    filters.command("revoke_short") &
    filters.user(Config.ADMIN_IDS) &
    filters.private
)
async def revoke_short_cmd(client, message: Message):
    if len(message.command) < 2:
        await message.reply_text("Usage: /revoke_short <shortid>")
        return
    short = message.text.split(" ", 1)[1].strip()
    res   = await temp_tokens_col.delete_one({"_id": short})
    await message.reply_text(
        "✅ Short token revoked." if res.deleted_count else "Token not found."
    )


# ─────────────────────────────────────────────────────────────────────────────
# ADMIN PANEL 
# ─────────────────────────────────────────────────────────────────────────────

def get_main_admin_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Statistics",      callback_data="admin_stats")],
        [InlineKeyboardButton("📅 Detailed Stats", callback_data="admin_stats_detail")],
        [InlineKeyboardButton("⚙️ Settings",       callback_data="admin_settings")],
        [InlineKeyboardButton("📣 Broadcast",      callback_data="admin_broadcast")],
        [
            InlineKeyboardButton("🚫 Ban User",   callback_data="admin_ban"),
            InlineKeyboardButton("✅ Unban User", callback_data="admin_unban"),
        ],
    ])


def get_settings_keyboard():
    fsub_s    = "✅ ON" if SETTINGS.get("force_sub_enabled")        else "❌ OFF"
    prot_s    = "✅ ON" if SETTINGS.get("protect_content_enabled") else "❌ OFF"
    single_s  = "✅ ON" if SETTINGS.get("single_use_tokens", True) else "❌ OFF"
    del_h     = SETTINGS.get("file_delete_hours", Config.FILE_DELETE_HOURS)
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"Force Subscribe: {fsub_s}",    callback_data="admin_toggle_fsub")],
        [InlineKeyboardButton(f"Protect Content: {prot_s}",   callback_data="admin_toggle_protect")],
        [InlineKeyboardButton(f"Single-Use Tokens: {single_s}", callback_data="admin_toggle_single_use")],
        [InlineKeyboardButton("Manage Whitelist ➡️",            callback_data="admin_whitelist_menu")],
        [InlineKeyboardButton(f"Delete Time: {del_h}h",        callback_data="admin_set_delete_time")],
        [InlineKeyboardButton("Set ForceSub Channel",          callback_data="admin_set_fsub_channel")],
        [InlineKeyboardButton("⬅️ Back",                       callback_data="admin_main_menu")],
    ])


def get_whitelist_keyboard():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("➕ Add User",    callback_data="admin_wl_add"),
            InlineKeyboardButton("❌ Remove User", callback_data="admin_wl_remove"),
        ],
        [
            InlineKeyboardButton("🔍 Check User",   callback_data="admin_wl_check"),
            InlineKeyboardButton("📊 Total",        callback_data="admin_wl_total"),
        ],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="admin_settings")],
    ])


@bot.on_message(
    filters.command("admin") &
    filters.user(Config.ADMIN_IDS) &
    filters.private
)
async def admin_panel_handler(client, message: Message):
    await message.reply_text("Admin Panel", reply_markup=get_main_admin_keyboard())


# ─────────────────────────────────────────────────────────────────────────────
# ADMIN STATS 
# ─────────────────────────────────────────────────────────────────────────────

def _fmt(n):
    try:
        return f"{int(n):,}"
    except Exception:
        return str(n)


async def handle_admin_stats(callback: CallbackQuery):
    await callback.answer()
    total_users     = await get_total_users_count()
    today_users     = await get_today_users_count()
    banned_count    = await get_banned_users_count()
    whitelist_count = await users_col.count_documents({"is_whitelisted": True})

    now       = datetime.now(timezone.utc)
    today_s   = now.replace(hour=0, minute=0, second=0, microsecond=0)

    td = await get_stats_for_period(today_s)

    text = (
        f"<b>📊 Quick Stats</b>\n\n"
        f"👥 Total users: <b>{_fmt(total_users)}</b>\n"
        f"🆕 New today:   <b>{_fmt(today_users)}</b>\n"
        f"🚫 Banned:      <b>{_fmt(banned_count)}</b>\n"
        f"⭐ Whitelisted: <b>{_fmt(whitelist_count)}</b>\n\n"
        f"⬇️ Downloads today: <b>{_fmt(td['count'])}</b>\n"
        f"🏆 Top file today: <b>{td['top_file']}</b> ({_fmt(td['top_file_count'])}×)\n"
        f"👤 Top user today: <code>{td['top_user']}</code> ({_fmt(td['top_user_count'])} files)\n\n"
        f"Tap <b>📅 Detailed Stats</b> for week/month/year breakdown."
    )
    try:
        await callback.message.edit_text(
            text, reply_markup=get_main_admin_keyboard(), parse_mode=enums.ParseMode.HTML
        )
    except Exception:
        await callback.message.reply_text(
            text, reply_markup=get_main_admin_keyboard(), parse_mode=enums.ParseMode.HTML
        )


async def handle_admin_stats_detail(callback: CallbackQuery):
    await callback.answer("Loading detailed stats…")
    now = datetime.now(timezone.utc)

    def _start(delta_days=0, week=False, month=False, year=False):
        if week:
            return now - timedelta(days=now.weekday())
        if month:
            return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        if year:
            return now.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
        base = now.replace(hour=0, minute=0, second=0, microsecond=0)
        return base - timedelta(days=delta_days)

    today_s     = _start(0)
    yesterday_s = _start(1)
    week_s      = _start(week=True)
    month_s     = _start(month=True)
    year_s      = _start(year=True)

    td  = await get_stats_for_period(today_s)
    yd  = await get_stats_for_period(yesterday_s, today_s)
    wk  = await get_stats_for_period(week_s)
    mo  = await get_stats_for_period(month_s)
    yr  = await get_stats_for_period(year_s)
    all_time_count = await download_stats_col.count_documents({})

    text = (
        f"<b>📅 Detailed Download Stats</b>\n\n"
        f"<b>Today</b>      ➜  {_fmt(td['count'])} downloads\n"
        f"  Top file: <i>{td['top_file']}</i> ({td['top_file_count']}×)\n"
        f"  Top user: <code>{td['top_user']}</code> ({td['top_user_count']} files)\n\n"
        f"<b>Yesterday</b>  ➜  {_fmt(yd['count'])} downloads\n"
        f"  Top file: <i>{yd['top_file']}</i> ({yd['top_file_count']}×)\n\n"
        f"<b>This Week</b>  ➜  {_fmt(wk['count'])} downloads\n"
        f"  Top file: <i>{wk['top_file']}</i> ({wk['top_file_count']}×)\n\n"
        f"<b>This Month</b> ➜  {_fmt(mo['count'])} downloads\n"
        f"  Top user: <code>{mo['top_user']}</code> ({mo['top_user_count']} files)\n\n"
        f"<b>This Year</b>  ➜  {_fmt(yr['count'])} downloads\n\n"
        f"<b>All Time</b>   ➜  {_fmt(all_time_count)} downloads"
    )
    back_btn = InlineKeyboardMarkup([
        [InlineKeyboardButton("⬅️ Back", callback_data="admin_main_menu")]
    ])
    try:
        await callback.message.edit_text(
            text, reply_markup=back_btn, parse_mode=enums.ParseMode.HTML
        )
    except Exception:
        await callback.message.reply_text(
            text, reply_markup=back_btn, parse_mode=enums.ParseMode.HTML
        )


# ─────────────────────────────────────────────────────────────────────────────
# ADMIN CALLBACK ROUTER
# ─────────────────────────────────────────────────────────────────────────────

@bot.on_callback_query()
async def admin_callback_router(client: Client, callback: CallbackQuery):
    data    = callback.data or ""
    user_id = callback.from_user.id

    if user_id not in Config.ADMIN_IDS:
        try:
            await callback.answer("Unauthorized", show_alert=True)
        except Exception:
            pass
        return

    if data == "admin_stats":
        await handle_admin_stats(callback)

    elif data == "admin_stats_detail":
        await handle_admin_stats_detail(callback)

    elif data == "admin_settings":
        await callback.answer()
        try:
            await callback.message.edit_text(
                "Settings", reply_markup=get_settings_keyboard(),
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass

    elif data == "admin_broadcast":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_broadcast")
        await callback.message.edit_text(
            "Please send the message to broadcast to all users."
        )

    elif data == "admin_ban":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_ban_id")
        await callback.message.edit_text("Send the User ID to <b>ban</b>.",
                                          parse_mode=enums.ParseMode.HTML)

    elif data == "admin_unban":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_unban_id")
        await callback.message.edit_text("Send the User ID to <b>unban</b>.",
                                          parse_mode=enums.ParseMode.HTML)

    elif data.startswith("admin_toggle_"):
        key = data.replace("admin_toggle_", "")
        setting_map = {
            "fsub":       "force_sub_enabled",
            "protect":    "protect_content_enabled",
            "single_use": "single_use_tokens",
        }
        sk = setting_map.get(key)
        if sk:
            new_val = not SETTINGS.get(sk, True)
            await update_db_setting(sk, new_val)
            await callback.answer(f"{sk} → {new_val}")
            try:
                await callback.message.edit_reply_markup(
                    reply_markup=get_settings_keyboard()
                )
            except Exception:
                pass
        else:
            await callback.answer("Unknown toggle", show_alert=True)

    elif data == "admin_set_delete_time":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_delete_time")
        await callback.message.edit_text("Send the new delete time in hours (e.g., 12).")

    elif data == "admin_set_fsub_channel":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_fsub_channel")
        await callback.message.edit_text(
            "Send the channel ID (e.g., -1001234567890) or username (@channelname)."
        )

    elif data == "admin_whitelist_menu":
        await callback.answer()
        await callback.message.edit_text(
            "<b>Manage Whitelist</b>\n\n"
            "Whitelisted users bypass content protection and can forward files.",
            reply_markup=get_whitelist_keyboard(),
            parse_mode=enums.ParseMode.HTML,
        )

    elif data == "admin_wl_add":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_wl_add_id")
        await callback.message.edit_text("Send the User ID to <b>add</b> to whitelist.",
                                          parse_mode=enums.ParseMode.HTML)

    elif data == "admin_wl_remove":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_wl_remove_id")
        await callback.message.edit_text("Send the User ID to <b>remove</b> from whitelist.",
                                          parse_mode=enums.ParseMode.HTML)

    elif data == "admin_wl_check":
        await callback.answer()
        await set_admin_conv(user_id, "awaiting_wl_check_id")
        await callback.message.edit_text("Send the User ID to <b>check</b>.",
                                          parse_mode=enums.ParseMode.HTML)

    elif data == "admin_wl_total":
        await callback.answer("Checking…")
        count = await users_col.count_documents({"is_whitelisted": True})
        try:
            await callback.message.edit_text(
                f"📊 <b>{_fmt(count)}</b> users on the whitelist.",
                reply_markup=get_whitelist_keyboard(),
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass

    elif data == "admin_main_menu":
        await callback.answer()
        try:
            await callback.message.edit_text(
                "Admin Panel", reply_markup=get_main_admin_keyboard(),
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass

    else:
        await callback.answer()


# ─────────────────────────────────────────────────────────────────────────────
# ADMIN CONVERSATION TEXT HANDLER
# ─────────────────────────────────────────────────────────────────────────────

@bot.on_message(
    filters.private &
    filters.user(Config.ADMIN_IDS) &
    ~filters.regex(r"^/") &
    filters.text
)
async def admin_conversation_handler(client: Client, message: Message):
    admin_id = message.from_user.id
    conv     = await get_admin_conv(admin_id)
    if not conv:
        return

    stage = conv.get("stage")
    text  = (message.text or "").strip()

    if stage == "awaiting_wl_add_id":
        try:
            uid = int(text)
            await users_col.update_one({"_id": uid}, {"$set": {"is_whitelisted": True}}, upsert=True)
            await clear_admin_conv(admin_id)
            await message.reply_text(f"✅ User `{uid}` added to whitelist.",
                                      reply_markup=get_whitelist_keyboard())
            try:
                await client.send_message(uid, "🎉 You've been added to the whitelist. You can now forward files!")
            except (UserIsBlocked, PeerIdInvalid):
                pass
        except ValueError:
            await message.reply_text("Invalid ID. Numbers only.")

    elif stage == "awaiting_wl_remove_id":
        try:
            uid = int(text)
            await users_col.update_one({"_id": uid}, {"$set": {"is_whitelisted": False}})
            await clear_admin_conv(admin_id)
            await message.reply_text(f"🗑️ User `{uid}` removed from whitelist.",
                                      reply_markup=get_whitelist_keyboard())
        except ValueError:
            await message.reply_text("Invalid ID.")

    elif stage == "awaiting_wl_check_id":
        try:
            uid       = int(text)
            user_data = await users_col.find_one({"_id": uid})
            await clear_admin_conv(admin_id)
            status = "✅ IS" if (user_data and user_data.get("is_whitelisted")) else "❌ NOT"
            await message.reply_text(f"User `{uid}` {status} on the whitelist.",
                                      reply_markup=get_whitelist_keyboard())
        except ValueError:
            await message.reply_text("Invalid ID.")

    elif stage == "awaiting_delete_time":
        try:
            new_time = int(text)
            if new_time <= 0:
                raise ValueError
            await update_db_setting("file_delete_hours", new_time)
            await clear_admin_conv(admin_id)
            SETTINGS["file_delete_hours"] = new_time
            await message.reply_text(f"✅ Delete time set to {new_time}h.",
                                      reply_markup=get_settings_keyboard())
        except ValueError:
            await message.reply_text("Must be a positive integer.")

    elif stage == "awaiting_fsub_channel":
        try:
            ch_id = text if text.startswith("@") else int(text)
            await client.get_chat(ch_id)
            await update_db_setting("force_sub_channel_id", ch_id)
            SETTINGS["force_sub_channel_id"] = ch_id
            await clear_admin_conv(admin_id)
            await message.reply_text(f"✅ ForceSub channel set to `{ch_id}`.",
                                      reply_markup=get_settings_keyboard())
        except (ValueError, RPCError) as e:
            await message.reply_text(f"❌ Error: {e}\nMake sure the bot is an admin in that channel.")

    elif stage == "awaiting_ban_id":
        try:
            uid = int(text)
            await users_col.update_one({"_id": uid}, {"$set": {"is_banned": True}}, upsert=True)
            await clear_admin_conv(admin_id)
            await message.reply_text(f"🚫 User `{uid}` banned.",
                                      reply_markup=get_main_admin_keyboard())
        except ValueError:
            await message.reply_text("Invalid ID.")

    elif stage == "awaiting_unban_id":
        try:
            uid = int(text)
            await users_col.update_one({"_id": uid}, {"$set": {"is_banned": False}})
            await clear_admin_conv(admin_id)
            await message.reply_text(f"✅ User `{uid}` unbanned.",
                                      reply_markup=get_main_admin_keyboard())
        except ValueError:
            await message.reply_text("Invalid ID.")

    elif stage == "awaiting_broadcast":
        await clear_admin_conv(admin_id)
        await message.reply_text("📣 Broadcasting…")
        user_ids      = await get_all_user_ids()
        success_count = 0
        fail_count    = 0
        for uid in user_ids:
            try:
                await bot.send_message(uid, text, parse_mode=enums.ParseMode.HTML)
                success_count += 1
                await asyncio.sleep(0.05)
            except (UserIsBlocked, PeerIdInvalid):
                fail_count += 1
            except FloodWait as e:
                await asyncio.sleep(getattr(e, "x", 5) + 1)
            except Exception:
                fail_count += 1
        await message.reply_text(
            f"✅ Broadcast done.\nSent: {success_count}  |  Failed: {fail_count}",
            reply_markup=get_main_admin_keyboard(),
        )


# ─────────────────────────────────────────────────────────────────────────────
# WEB SERVER 
# ─────────────────────────────────────────────────────────────────────────────

routes = web.RouteTableDef()

@routes.get("/", allow_head=True)
async def root_handler(request):
    uptime   = timedelta(seconds=int(time.time() - start_time))
    username = f"@{BOT_USERNAME}" if BOT_USERNAME else "Starting"
    return web.Response(
        text=f"Bot: {username}\nUptime: {uptime}",
        content_type="text/plain",
    )

@routes.get("/health")
async def health_handler(request):
    return web.Response(text="OK", content_type="text/plain")

@routes.get("/admin/export_stats")
async def export_stats_csv(request):
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        return web.Response(status=401, text="Unauthorized")
    if not hmac.compare_digest(auth.split(" ", 1)[1], Config.KC_LINK_SECRET):
        return web.Response(status=403, text="Forbidden")

    params   = request.rel_url.query
    try:
        date_from = params.get("date_from")
        date_to   = params.get("date_to")
        dt_from   = (
            datetime.fromisoformat(date_from).replace(tzinfo=timezone.utc)
            if date_from else datetime.now(timezone.utc) - timedelta(days=7)
        )
        dt_to = (
            datetime.fromisoformat(date_to).replace(tzinfo=timezone.utc) + timedelta(days=1)
            if date_to else datetime.now(timezone.utc) + timedelta(days=1)
        )
    except Exception:
        return web.Response(status=400, text="Bad date format")

    pipeline = [
        {"$match": {"date": {"$gte": dt_from, "$lt": dt_to}}},
        {"$project": {"user_id": 1, "file_name": 1, "date": 1, "post_id": 1}},
    ]
    rows = []
    async for r in download_stats_col.aggregate(pipeline):
        rows.append(r)

    buf    = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["user_id", "file_name", "date", "post_id"])
    for r in rows:
        writer.writerow([r.get("user_id"), r.get("file_name"),
                         r.get("date", "").isoformat() if r.get("date") else "",
                         r.get("post_id")])
    return web.Response(text=buf.getvalue(), content_type="text/csv")


@routes.post("/api/create_token")
async def create_token_handler(request: web.Request):
    LOGGER.info("POST /api/create_token")

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        return web.json_response({"error": "Authorization header missing."}, status=401)
    if not hmac.compare_digest(auth_header.split(" ", 1)[1], Config.KC_LINK_SECRET):
        LOGGER.warning("Invalid secret on /api/create_token")
        return web.json_response({"error": "Invalid secret."}, status=401)

    try:
        data            = await request.json()
        qualities_list  = data.get("qualities_list")
        bot_username    = data.get("bot_username")
        post_id         = data.get("post_id")
        if not qualities_list or not bot_username:
            return web.json_response({"error": "Missing qualities_list or bot_username."}, status=400)
    except Exception as e:
        LOGGER.error(f"create_token JSON parse: {e}")
        return web.json_response({"error": "Invalid JSON."}, status=400)

    download_links = []
    for item in qualities_list:
        try:
            quality    = str(item.get("quality", "Unknown"))
            message_id = int(item.get("id", 0))
            size       = int(item.get("size", 0))
            if not message_id:
                continue
            expiry_ts  = int(time.time() + SETTINGS.get("token_expiry_seconds", Config.TOKEN_EXPIRY_SECONDS))
            payload    = f"{message_id}:{expiry_ts}:{bot_username}:api_v2"
            signature  = compute_expected_hmac(payload)
            short_id   = await create_short_token_for_msg(
                message_id, bot_username, signature, post_id=post_id
            )
            if short_id:
                download_links.append({
                    "quality": quality,
                    "size":    size,
                    "link":    f"https://t.me/{bot_username}?start={short_id}",
                })
        except Exception as e:
            LOGGER.error(f"create_token item {item}: {e}", exc_info=True)

    if not download_links:
        return web.json_response({"error": "No links generated."}, status=500)

    LOGGER.info(f"Generated {len(download_links)} links for {bot_username}.")
    return web.json_response({"links": download_links}, status=200)


async def start_web_server():
    app    = web.Application()
    app.add_routes(routes)
    runner = web.AppRunner(app)
    await runner.setup()
    site   = web.TCPSite(runner, "0.0.0.0", Config.PORT)
    try:
        await site.start()
        LOGGER.info(f"Web server on port {Config.PORT}.")
    except Exception as e:
        LOGGER.error(f"Web server failed to start: {e}", exc_info=True)
        if bot.is_connected:
            await bot.stop()
        sys.exit(1)


# ─────────────────────────────────────────────────────────────────────────────
# STARTUP
# ─────────────────────────────────────────────────────────────────────────────

async def main_startup_logic():
    global start_time
    start_time = time.time()
    LOGGER.info("Starting Hollywood File Sender Bot v6.0")

    await start_web_server()

    await load_settings_from_db()
    await create_db_indices()

    try:
        await bot.start()
        LOGGER.info(f"Bot @{await get_bot_username()} started successfully.")
    except Exception as e:
        LOGGER.critical(f"Failed to start bot: {e}", exc_info=True)
        sys.exit(1)

    asyncio.create_task(auto_delete_task())

    if Config.ADMIN_IDS:
        try:
            await bot.send_message(
                Config.ADMIN_IDS[0],
                "<b>✅ Hollywood File Sender Bot v6.0 started.</b>\n\n"
                "• Dedicated Hollywood DB Active\n"
                "• Auto-delete & Expiry active\n"
                "• Persistent stats active\n"
                "• Force Sub fixed\n"
                "• /ping command added for speed test",
                parse_mode=enums.ParseMode.HTML,
            )
        except Exception:
            pass

    LOGGER.info("Bot is running.")
    await asyncio.Event().wait()


# ─────────────────────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    loop = asyncio.get_event_loop()

    async def shutdown_handler(sig):
        LOGGER.info(f"Signal {sig.name} — shutting down.")
        if bot and bot.is_connected:
            try:
                await bot.stop()
            except Exception:
                pass
        tasks = [t for t in asyncio.all_tasks(loop) if t is not asyncio.current_task()]
        if tasks:
            [t.cancel() for t in tasks]
            await asyncio.gather(*tasks, return_exceptions=True)
        loop.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(
                sig, lambda s=sig: asyncio.create_task(shutdown_handler(s))
            )
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(main_startup_logic())
        loop.run_forever()
    except KeyboardInterrupt:
        LOGGER.info("KeyboardInterrupt.")
    except Exception as e:
        LOGGER.critical(f"Critical error: {e}", exc_info=True)
    finally:
        LOGGER.info("Cleanup and exit.")
        if loop.is_running():
            loop.stop()
        if not loop.is_closed():
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()
        LOGGER.info("Shutdown complete.")

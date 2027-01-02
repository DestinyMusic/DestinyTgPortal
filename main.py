# -*- coding: utf-8 -*-
import os
import psutil
import time
import asyncio
import json
import update  # Runs auto-update on boot if AUTO_UPDATE=true

# --- 1. EVENT LOOP INITIALIZATION (FOR PYROFORK/WZGRAM) ---
try:
    import uvloop
    uvloop.install()
except ImportError:
    pass
try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())
# ----------------------------------------------------------

# --- 1.5. THUNDER-STYLE WZGRAM ENV LOADER (PRE-IMPORT) ---
def _load_optional_env_file(path: str = "config.env") -> None:
    if not os.path.isfile(path):
        return
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                key = key.strip()
                val = val.strip().strip('"').strip("'")
                if key and val:
                    os.environ.setdefault(key, val)
    except OSError:
        pass

for _ef in (".env", os.getenv("CONFIG_FILE", "config.env")):
    _load_optional_env_file(_ef)

def _detect_container_ram_gb() -> float:
    ram_b = psutil.virtual_memory().total
    for cg in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            v = open(cg, "r", encoding="utf-8").read().strip()
            if v.isdigit() and 0 < int(v) < ram_b:
                ram_b = int(v)
                break
        except Exception:
            pass
    return ram_b / (1024 ** 3)

_DETECTED_RAM_GB = _detect_container_ram_gb()
_env_tier = os.environ.get("DESTINY_RAM_TIER", "").strip().lower()
if _env_tier in ("low", "medium", "high"):
    DESTINY_RAM_TIER = _env_tier
elif _DETECTED_RAM_GB <= 1.0:
    DESTINY_RAM_TIER = "low"
elif _DETECTED_RAM_GB <= 2.5:
    DESTINY_RAM_TIER = "medium"
else:
    DESTINY_RAM_TIER = "high"

def _auto_read_ahead() -> str:
    gb = _DETECTED_RAM_GB
    if gb <= 0.6:
        return "32"
    if gb <= 1.2:
        return "64"
    if gb <= 2.5:
        return "128"
    return "256"

_raw_ra = os.environ.get("WZGRAM_MAX_READ_AHEAD", "").strip()
if not _raw_ra.isdigit() or int(_raw_ra) <= 0:
    os.environ["WZGRAM_MAX_READ_AHEAD"] = _auto_read_ahead()

# Socket stability & crypto threads (prevents mid-packet desyncs)
os.environ.setdefault("WZGRAM_TCP_TIMEOUT", "30")
os.environ.setdefault("WZGRAM_TCP_CONNECT_TIMEOUT", "20")
os.environ.setdefault("WZGRAM_MEDIA_TIMEOUT", "45")
os.environ.setdefault("WZGRAM_MEDIA_SESSION_IDLE_TIMEOUT", "600")
os.environ.setdefault("WZGRAM_MAX_INFLIGHT_MEDIA", "8")
os.environ.setdefault("WZGRAM_CRYPTO_WORKERS", "2")

# Bot download pool (Stremio / Music / multi-bot HyperDL)
os.environ.setdefault("WZGRAM_DL_POOL_BOT", "5")
os.environ.setdefault("WZGRAM_DL_WORKERS_BOT", "3")
os.environ.setdefault("WZGRAM_DL_RATE_BOT", "16")
os.environ.setdefault("WZGRAM_DL_BURST_BOT", "8")

# User session download pool (Restricted chats / PIPELINED-SINGLE)
os.environ.setdefault("WZGRAM_DL_POOL_USER", "4")
os.environ.setdefault("WZGRAM_DL_WORKERS_USER", "3")
os.environ.setdefault("WZGRAM_DL_RATE_USER", "16")
os.environ.setdefault("WZGRAM_DL_BURST_USER", "8")

# Premium user download pool (auto-used when Telegram account has Premium)
os.environ.setdefault("WZGRAM_DL_POOL_PREMIUM", "6")
os.environ.setdefault("WZGRAM_DL_WORKERS_PREMIUM", "3")
os.environ.setdefault("WZGRAM_DL_RATE_PREMIUM", "32")
os.environ.setdefault("WZGRAM_DL_BURST_PREMIUM", "16")

# Bot upload pool & pacing (Task Bot batch uploads)
os.environ.setdefault("WZGRAM_UPLOAD_POOL_BOT", "14")
os.environ.setdefault("WZGRAM_UPLOAD_RATE_BOT", "128")
os.environ.setdefault("WZGRAM_UPLOAD_POOL_USER", "12")
os.environ.setdefault("WZGRAM_UPLOAD_RATE_USER", "64")
# ----------------------------------------------------------

# --- 2. BULLETPROOF KURIGRAM CRASH FIX ---
import pyrogram.enums
if not hasattr(pyrogram.enums, "ButtonStyle"):
    class DummyButtonStyle:
        DEFAULT = 0
    pyrogram.enums.ButtonStyle = DummyButtonStyle

import pyrogram.types
if not hasattr(pyrogram.types.RichText, "lstrip"):
    def _richtext_lstrip(self, chars=None):
        # Safely extract text from nested RichText objects to prevent .lstrip() crashes
        if hasattr(self, "text"):
            if isinstance(self.text, str):
                return self.text.lstrip(chars)
            if hasattr(self.text, "lstrip"):
                return self.text.lstrip(chars)
        return "Unknown"
    pyrogram.types.RichText.lstrip = _richtext_lstrip

# Fix wzgram 3.1.8 (Layer 237) constructor ID mismatches (channelDifference#2064674e & forumTopics#367617d3)
try:
    import pyrogram.raw.all as _raw_all
    from pyrogram.raw.types.updates import ChannelDifference as _RawChannelDiff
    from pyrogram.raw.types.messages import ForumTopics as _RawForumTopics
    _raw_all.objects.setdefault(0x2064674E, _RawChannelDiff)
    _raw_all.objects.setdefault(0x367617D3, _RawForumTopics)
except Exception:
    pass
# -----------------------------------------

import re
import shutil
import subprocess
import gc
import datetime
import uuid
from pathlib import Path
from collections import defaultdict, OrderedDict
import motor.motor_asyncio

from pyrogram import Client, filters, enums, idle
from pyrogram.handlers import MessageHandler
from pyrogram.raw.functions.messages import GetDialogs
from pyrogram.raw.types import InputPeerEmpty

# --- UNIVERSAL FORK & PYROMOD SUBSCRIPTABLE PATCH ---
# This bridges the gap between Pyromod's dictionary expectations 
# and modern Telegram forks' custom ListenerRegistry objects.
try:
    from pyrogram.dispatcher import ListenerRegistry
    
    if not hasattr(ListenerRegistry, "__getitem__"):
        def _reg_getitem(self, key):
            for attr in ["registry", "_registry", "data", "_data", "listeners"]:
                val = getattr(self, attr, None)
                if isinstance(val, dict):
                    return val[key]
            return getattr(self, key, {})
        ListenerRegistry.__getitem__ = _reg_getitem

    if not hasattr(ListenerRegistry, "__setitem__"):
        def _reg_setitem(self, key, value):
            for attr in ["registry", "_registry", "data", "_data", "listeners"]:
                val = getattr(self, attr, None)
                if isinstance(val, dict):
                    val[key] = value
                    return
            setattr(self, key, value)
        ListenerRegistry.__setitem__ = _reg_setitem

    if not hasattr(ListenerRegistry, "get"):
        def _reg_get(self, key, default=None):
            try:
                return self[key]
            except (KeyError, TypeError):
                return default
        ListenerRegistry.get = _reg_get
except ImportError:
    pass
# --------------------------------------------------

from pyrogram.errors import (
    FloodWait, UserIsBlocked, InputUserDeactivated, UserAlreadyParticipant,
    InviteHashExpired, UsernameNotOccupied, FileReferenceExpired, UserNotParticipant,
    ApiIdInvalid, PhoneNumberInvalid, PhoneCodeInvalid, PhoneCodeExpired,
    SessionPasswordNeeded, PasswordHashInvalid, PeerIdInvalid, AuthKeyUnregistered, UserDeactivated
)
from pyrogram import StopPropagation
from pyrogram.types import (
    InlineKeyboardMarkup, InlineKeyboardButton, Message, 
    BotCommand, BotCommandScopeDefault, BotCommandScopeChat, CallbackQuery
)
from pyrogram.storage.sqlite_storage import SQLiteStorage
from concurrent.futures import ThreadPoolExecutor

# 🟢 FIX: Patch Pyrogram SQLite storage for Python 3.11+ collectible usernames
_orig_update_usernames = SQLiteStorage.update_usernames
async def _safe_update_usernames(self, parsed_usernames):
    if not parsed_usernames:
        return
    try:
        sanitized = [
            (int(p[0]), str(p[1]))
            for p in parsed_usernames
            if isinstance(p, (tuple, list)) and len(p) >= 2 and p[0] is not None and p[1] is not None
        ]
        if sanitized:
            await _orig_update_usernames(self, sanitized)
    except Exception:
        pass
SQLiteStorage.update_usernames = _safe_update_usernames
import traceback                        
import html
import math
import aiohttp
from urllib.parse import unquote, urlparse, quote
import platform
import socket
import logging
from logging.handlers import RotatingFileHandler                          
from telegraph import Telegraph
from bson.objectid import ObjectId      # <-- REQUIRED FOR UNIQUE ROUTING
import speedtest                        # <-- REQUIRED FOR SPEEDTEST
from PIL import Image, ImageDraw, ImageFont
from mutagen import File as MutagenFile
import base64

# --- MASTER LOGGING SETUP ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        RotatingFileHandler("bot.log", maxBytes=5 * 1024 * 1024, backupCount=1, encoding="utf-8"), 
        logging.StreamHandler()                           
    ]
)
logger = logging.getLogger("BotLogger")
logger.info(
    "⚡ [WZGRAM] RAM=%.2f GB (tier=%s) | read_ahead=%s | tg_max_wz_per_bot=%s | env=%s",
    _DETECTED_RAM_GB,
    DESTINY_RAM_TIER,
    Client.MAX_READ_AHEAD_CHUNKS,
    os.environ.get("TG_MAX_WZ_PER_BOT", "2"),
    {k: v for k, v in sorted(os.environ.items()) if k.startswith("WZGRAM_")},
)

# 🟢 FIX: Completely silence ALL Pyrogram internal connection, auth, and session spam!
# Only actual CRITICAL errors will break through.
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
logging.getLogger("pyrogram").setLevel(logging.ERROR)
# ----------------------------

# --- TELEGRAPH SETUP FOR MEDIAINFO ---
telegraph = Telegraph(domain="graph.org") # Bypasses Cloudflare Datacenter IP Blocks!

def load_telegraph_token():
    token_file = Path("./telegraph_token.txt")
    if token_file.exists():
        with open(token_file, "r") as f:
            return f.read().strip()
    try:
        response = telegraph.create_account(short_name='MediaInfoBot')
        token = response.get('access_token')
        if token:
            tmp = token_file.with_suffix(".tmp")
            with open(tmp, "w") as f:
                f.write(token)
            tmp.replace(token_file)
            return token
    except Exception as e:
        logger.error(f"[Telegraph] Failed to create account: {e}", exc_info=True)
    return None

saved_token = load_telegraph_token()
if saved_token:
    try:
        telegraph.access_token = saved_token
    except Exception:
        pass


# ------------------------------------------------------------------------------
# DestinyRestrict split loader
# The original script is intentionally executed in one shared global namespace.
# This keeps cross-section references, decorators, mutable state, and function
# lookup semantics equivalent to the original monolithic file.
# ------------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent

def _load_split_file(relative_path):
    path = BASE_DIR / relative_path
    source = path.read_text(encoding="utf-8")
    exec(compile(source, str(path), "exec"), globals(), globals())

_load_split_file("config.py")
_load_split_file("database/sqlite_cache.py")
_load_split_file("database/mongo.py")

# ==============================================================================
# --- CLIENT & GLOBAL STATE ---
# ==============================================================================

import inspect
import os

def get_transmission_kwargs(workers: int = 8, is_bot: bool = False) -> dict:
    """
    Dynamically detects fork support for concurrent transmissions.
    Bots use a high transmission slot limit (matching Thunder) because wzgram's
    WZGRAM_MAX_READ_AHEAD bounds RAM; user sessions stay at 1 to avoid flood/bufferbloat.
    """
    sig = inspect.signature(Client.__init__)
    if "max_concurrent_transmissions" not in sig.parameters:
        return {}

    # 🟢 CRITICAL FIX: User sessions MUST use 1 concurrent transmission
    if not is_bot:
        return {"max_concurrent_transmissions": 1}

    env_val = os.environ.get("MAX_CONCURRENT_TRANSMISSIONS", "").strip()
    if env_val.isdigit() and int(env_val) > 0:
        val = int(env_val)
    elif _DETECTED_RAM_GB <= 1.0:
        val = 64
    else:
        val = 256

    return {"max_concurrent_transmissions": val}

# 🟢 FIX: Scale Pyrogram workers down drastically if container lacks RAM
bot_workers = 6 if _DETECTED_RAM_GB <= 1.0 else min(16, max(6, _cpu_cores * 4))

app = Client(
    name="RestrictedBot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    workers=bot_workers,
    sleep_threshold=120, 
    ipv6=False,
    hide_password=True,        # 🟢 FIX: Keeps logs clean
    **get_transmission_kwargs(workers=bot_workers, is_bot=True) 
)

import random

REACTIONS = [
    "👍", "👎", "❤", "🔥", "🥰", "👏", "😁", "🤔", "🤯", "😱", 
    "🤬", "😢", "🎉", "🤩", "🤮", "💩", "🙏", "👌", "🕊", "🤡", 
    "🥱", "🥴", "😍", "🐳", "❤‍🔥", "🌚", "🌭", "💯", "🤣", "⚡", 
    "🍌", "🏆", "💔", "🤨", "😐", "🍓", "🍾", "💋", "🖕", "😈", 
    "😴", "😭", "🤓", "👻", "👨‍💻", "👀", "🎃", "🙈", "😇", "😨", 
    "🤝", "✍", "🤗", "🫡", "🎅", "🎄", "☃", "💅", "🤪", "🗿", 
    "🆒", "💘", "🙉", "🦄", "😘", "💊", "🙊", "😎", "👾", "🤷‍♂️", 
    "🤷", "🤷‍♀️", "😡"
]

ALL_COMMANDS = [
    "start", "help", "login", "logout", "dl", "watch", "unwatch", 
    "watchers", "cancel", "broadcast", "botstats", "status", 
    "log", "pixel", "sos", "mediainfo", "mi", "chats", "speedtest", "update", "restart", "spectrogram", "spec"
]

@app.on_message(filters.command(ALL_COMMANDS), group=-1)
async def global_command_reactor(client: Client, message: Message):
    try:
        await message.react(emoji=random.choice(REACTIONS), big=True)
    except Exception as e:
        logger.debug(f"Reaction failed for msg {message.id}: {e}")

@app.on_message(filters.private | filters.group, group=-2)
async def access_control_guard(client: Client, message: Message):
    if message.from_user:
        user_id = message.from_user.id
    elif message.sender_chat:
        user_id = message.sender_chat.id
    else:
        return

    # 1. Stop if not approved or currently suspended
    if not await db.is_user_approved(user_id):
        raise StopPropagation

    # 2. Strict 3-tier RBAC + per-user feature restriction gates
    if message.text and message.text.startswith("/"):
        cmd = message.text.split()[0].lower().lstrip("/").split("@", 1)[0]

        # Owner/Admin-ONLY commands (Sudo is strictly blocked)
        strict_admin_cmds = {
            "log", "broadcast", "update", "restart",
            "adduser", "removeuser", "restrict", "killuser", "canceluser",
        }
        if cmd in strict_admin_cmds:
            if not await db.is_user_admin(user_id):
                raise StopPropagation

        # Sudo + Admin ops/utility commands
        sudo_cmds = {"pixel", "speedtest", "status", "botstats", "sos", "spectrogram", "spec", "mi", "mediainfo"}
        if cmd in sudo_cmds:
            if not await db.is_user_sudo(user_id):
                raise StopPropagation

        # Per-user DL & Watch feature restrictions (Admin always bypasses via has_permission)
        if cmd in {"dl", "queue"} and not await db.has_permission(user_id, "allow_dl"):
            try:
                await message.reply("⛔ **Downloads are restricted on your account by the Administrator.**")
            except Exception:
                pass
            raise StopPropagation

        if cmd in {"watch", "watchers", "unwatch"} and not await db.has_permission(user_id, "allow_watch"):
            try:
                await message.reply("⛔ **Watchers are restricted on your account by the Administrator.**")
            except Exception:
                pass
            raise StopPropagation

BOT_START_TIME = time.time()
WATCHER_LAST_RUN = {} # Tracks strict delays between live watcher messages
ACTIVE_PROCESSES = defaultdict(dict)  
CANCEL_FLAGS = {} 
ACTIVE_TASK_OBJECTS = {} # 🟢 Holds real asyncio.Task objects for hard cancellation

def cleanup_task_memory(user_id, task_uuid):
    CANCEL_FLAGS.pop(task_uuid, None)
    task_obj = ACTIVE_TASK_OBJECTS.pop(task_uuid, None)
    if task_obj and not task_obj.done():
        task_obj.cancel()
    PROGRESS.pop(f"{task_uuid}:down", None)
    PROGRESS.pop(f"{task_uuid}:up", None)
    if user_id in ACTIVE_PROCESSES:
        ACTIVE_PROCESSES[user_id].pop(task_uuid, None)
        if not ACTIVE_PROCESSES[user_id]:
            ACTIVE_PROCESSES.pop(user_id, None)

batch_temp = type("BT", (), {})()
batch_temp.ACTIVE_TASKS = defaultdict(int)
batch_temp.IS_BATCH = defaultdict(bool)
batch_temp.SKIP_IDS = defaultdict(set) # ALBUM BATCHING TRACKER
WATCHER_MEDIA_GROUPS = {}              # ALBUM WATCHER TRACKER
WATCHER_DEDUPE_CACHE = defaultdict(OrderedDict)  # bounded per-watcher event dedupe
WATCHER_DEDUPE_LIMIT = 2000

# 👇 NEW: Instant Memory Cache & Firewall Filter
GLOBAL_WATCHER_SOURCES = set() 

async def check_if_watched(_, __, message):
    return bool(message.chat and message.chat.id in GLOBAL_WATCHER_SOURCES)

# 🟢 FIX: Explicitly bind both incoming & outgoing traffic so manual user forwards are caught instantly!
is_watched_chat = filters.create(check_if_watched) & (filters.incoming | filters.outgoing)
# 👆 END NEW

# 🟢 FIX: Apply the dynamic RAM-based limits to prevent server nukes
SERVER_UPLOAD_LIMIT = asyncio.Semaphore(int(os.environ.get("SERVER_UPLOAD_LIMIT", DYNAMIC_GLOBAL_UPLOADS))) 
USER_SEMAPHORE_LIMIT = DYNAMIC_USER_UPLOADS 
USER_SEMAPHORES = defaultdict(lambda: asyncio.Semaphore(USER_SEMAPHORE_LIMIT))
USER_DOWNLOAD_SEMAPHORES = defaultdict(lambda: asyncio.Semaphore(DYNAMIC_USER_UPLOADS))

from collections import defaultdict

class FloodController:
    def __init__(self):
        self.locked_until = 0

    async def wait_if_locked(self):
        now = time.time()
        if now < self.locked_until:
            wait_time = self.locked_until - now
            print(f"🚦 User Rate Limit! Task pausing for {wait_time:.1f}s.")
            await asyncio.sleep(wait_time)

    def set_lock(self, wait_seconds):
        unlock_time = time.time() + wait_seconds
        if unlock_time > self.locked_until:
            self.locked_until = unlock_time

USER_FLOOD_LOCKS = defaultdict(FloodController)

# --- PAUSE & WAIT INTERCEPTOR ---
from pyrogram.errors import ChatWriteForbidden, ChatAdminRequired, ChannelPrivate, UserBannedInChannel, PeerIdInvalid, FloodWait

BOT_WARNING_SENT = set() # Remembers if we already warned you about a broken destination

async def check_dest_access(client_to_use, dest_chat_id):
    """Silently tests if the client still has access to the destination."""
    if str(dest_chat_id).startswith("-"):
        try:
            await client_to_use.get_chat(dest_chat_id)
            return True
        except Exception:
            return False
    return True

async def wait_for_access(client_to_use, dest_chat_id, user_id, error_str, task_uuid=None):
    warning_msg = (
        f"🛑 **CRITICAL: User Session Disconnected!**\n\n"
        f"Task fully paused because your **User Session** ALSO lost Admin rights or was removed from the destination (`{dest_chat_id}`).\n"
        f"**Error:** `{error_str}`\n\n"
        f"🔄 **Action Required:** Please ensure your account has access and Admin rights in the destination. The task will resume automatically."
    )
    notify = None
    try: notify = await app.send_message(user_id, warning_msg)
    except: pass

    while True:
        if task_uuid and CANCEL_FLAGS.get(task_uuid): raise Exception("CANCELLED_BY_USER")
        if batch_temp.IS_BATCH.get(user_id): raise Exception("CANCELLED_BY_USER")
            
        await asyncio.sleep(10)
        if await check_dest_access(client_to_use, dest_chat_id): break 
            
    try:
        if notify: await notify.edit_text("✅ **User Session Access Restored! Resuming task...**")
    except: pass

import builtins as _tg_builtins

_TG_SESSION_RESET_LOCKS = {}
_TG_SESSION_RESET_TS = {}

def _is_tg_conn_error(exc) -> bool:
    if isinstance(exc, (ConnectionError, TimeoutError, OSError)):
        return True
    msg = str(exc).lower()
    return any(k in msg for k in (
        "session is stopped",
        "connection closed",
        "connection reset",
        "desynchronised",
        "desynchronized",
        "request timed out",
        "broken pipe",
        "not connected",
        "client has not been started",
    ))

async def _reset_tg_client_session(client):
    """
    Evicts dead Pyrogram media_sessions and rebuilds main session in-place if stopped or wedged.
    Never calls client.disconnect() so in_memory=True MemoryStorage is preserved.
    """
    if client is None:
        return
    cid = id(client)
    lock = _TG_SESSION_RESET_LOCKS.setdefault(cid, asyncio.Lock())
    async with lock:
        now_m = time.monotonic()
        if (now_m - _TG_SESSION_RESET_TS.get(cid, 0.0)) < 10.0:
            return
        _TG_SESSION_RESET_TS[cid] = now_m
        # 1. Evict all cached DC media_sessions (handles single Session or list/pool values)
        ms = getattr(client, "media_sessions", None)
        cleared = 0
        if isinstance(ms, dict) and ms:
            for dc_id, sess_val in list(ms.items()):
                ms.pop(dc_id, None)
                items = sess_val if isinstance(sess_val, (list, tuple, set)) else [sess_val]
                for sess in items:
                    cleared += 1
                    try:
                        await asyncio.wait_for(sess.stop(), timeout=3)
                    except Exception:
                        pass
        if cleared:
            logger.info(f"🧹 [SessionGuard] Cleared {cleared} stale media_session(s) on {getattr(client, 'name', 'client')}.")

        # 2. Properly check asyncio.Event.is_set() and rebuild main session if dead OR if no media_sessions existed
        main_sess = getattr(client, "session", None)
        is_started_attr = getattr(main_sess, "is_started", None) if main_sess is not None else None
        if isinstance(is_started_attr, asyncio.Event):
            sess_running = is_started_attr.is_set()
        elif is_started_attr is None:
            sess_running = False
        else:
            sess_running = bool(is_started_attr)

        main_dead = (
            main_sess is None
            or not sess_running
            or not getattr(client, "is_connected", False)
        )
        if main_dead:
            if main_sess is not None:
                try:
                    await asyncio.wait_for(main_sess.stop(), timeout=5)
                except Exception:
                    pass
            await asyncio.sleep(1.5)
            try:
                from pyrogram.session import Session
                dc_id = await client.storage.dc_id()
                auth_key = await client.storage.auth_key()
                test_mode = await client.storage.test_mode()
                if dc_id and auth_key:
                    new_sess = Session(client, dc_id, auth_key, test_mode)
                    await asyncio.wait_for(new_sess.start(), timeout=15)
                    client.session = new_sess
                    client.is_connected = True
                    logger.info(f"🔌 [SessionGuard] Rebuilt main session for {getattr(client, 'name', 'client')} (DC {dc_id}).")
            except Exception as recon_err:
                logger.warning(f"⚠️ [SessionGuard] Main session rebuild failed for {getattr(client, 'name', 'client')}: {recon_err}")

_tg_builtins._is_tg_conn_error = _is_tg_conn_error
_tg_builtins._reset_tg_client_session = _reset_tg_client_session

async def safe_send(client_to_use, user_id, dest_chat_id, task_uuid, is_bot, coro_func, *args, **kwargs):
    """Wraps Pyrogram methods. Falls back to User Session if Bot fails. Pauses if User Session fails."""
    conn_retries = 0
    while True:
        try:
            res = await coro_func(*args, **kwargs)
            
            # If the Bot successfully sent it, check if we were previously broken.
            warning_key = f"{user_id}_{dest_chat_id}"
            if is_bot and warning_key in BOT_WARNING_SENT:
                BOT_WARNING_SENT.remove(warning_key) # Clear the warning flag
                try: await app.send_message(user_id, f"✅ **Bot Access Restored to `{dest_chat_id}`!**\nResuming high-speed Bot routing.")
                except: pass
                
            return res
            
        except Exception as e:
            if isinstance(e, FloodWait):
                raise e # Let FloodWaits be handled safely by the outer loops

            if "CANCELLED" in str(e).upper():
                raise e

            if _is_tg_conn_error(e) and conn_retries < 3:
                conn_retries += 1
                logger.warning(
                    f"🔌 [SafeSend] Transient session error on {getattr(client_to_use, 'name', 'client')} "
                    f"({type(e).__name__}: {e}) — resetting media_sessions & retrying ({conn_retries}/3)..."
                )
                await _reset_tg_client_session(client_to_use)
                await asyncio.sleep(3 * conn_retries)
                continue
                
            err_str = str(e)
            has_dest_access = await check_dest_access(client_to_use, dest_chat_id)
            
            # If we lost destination access, OR we got a write error (kicked/demoted)
            if not has_dest_access or isinstance(e, (ChatWriteForbidden, ChatAdminRequired, UserBannedInChannel)):
                if is_bot:
                    warning_key = f"{user_id}_{dest_chat_id}"
                    if warning_key not in BOT_WARNING_SENT:
                        msg = (f"⚠️ **Bot Removed or Demoted!**\n\n"
                               f"I lost Admin rights or was removed from `{dest_chat_id}`. I am smoothly falling back to your **User Session** to continue forwarding!\n\n"
                               f"🔄 **Note:** I will keep testing the Bot in the background. If you promote me back to Admin, I will instantly switch back to high-speed Bot routing.")
                        try: await app.send_message(user_id, msg)
                        except: pass
                        BOT_WARNING_SENT.add(warning_key)
                    # Bubble the error up so the main script immediately triggers the User Session Fallback!
                    raise e 
                else:
                    # The User Session ALSO failed. Now we must TRULY pause.
                    await wait_for_access(client_to_use, dest_chat_id, user_id, err_str, task_uuid)
                    continue
            else:
                # Source error (ChannelPrivate). Bubble up to User Session.
                raise e
# --------------------------------

PENDING_TASKS = {}
PROGRESS = {}
LAST_UI_EDIT = {}  # 🟢 NEW: Global UI Clock
SESSION_STRING_SIZE = 351

MAX_CONCURRENT_TASKS_PER_USER = int(os.environ.get("MAX_TASKS_PER_USER", "3"))
USER_CLIENTS = {}
ALL_MSG_TYPES = ["Video", "Document", "Text", "Audio", "Photo", "Voice", "Animation", "Sticker"]


_load_split_file("bot/utils.py")
_load_split_file("media/editor.py")
_load_split_file("bot/plugins/downloader.py")
_load_split_file("bot/plugins/admin.py")
_load_split_file("bot/plugins/watchers.py")
_load_split_file("core/batch_engine.py")
_load_split_file("core/router.py")
_load_split_file("streaming/direct_stream.py")
_load_split_file("media/probe.py")
_load_split_file("media/transcode.py")
_load_split_file("streaming/tg_stream.py")
_load_split_file("core/hyper_dl.py")
_load_split_file("streaming/zip_engine.py")
_load_split_file("streaming/tenant_ctx.py")
_load_split_file("streaming/music_addon.py")
_load_split_file("streaming/video_addon.py")
_load_split_file("streaming/gdrive_addon.py")
_load_split_file("streaming/http_index_addon.py")
_load_split_file("web/server.py")
_load_split_file("media/dsp_analyzer.py")
_load_split_file("core/live_engine.py")
_load_split_file("database/backup_engine.py")

# --- DASHBOARD UPDATER ---
# ==============================================================================
import datetime

# ==============================================================================
# --- ADMIN GOD-MODE: CROSS-USER CANCEL, STOP & REVOKE HELPERS ---
# ==============================================================================
async def _refresh_global_watcher_sources():
    """Rebuilds GLOBAL_WATCHER_SOURCES from active watchers in MongoDB."""
    new_sources = set()
    try:
        cursor = await db.get_all_watchers()
        async for w in cursor:
            if w.get("source_id") is not None:
                new_sources.add(int(w["source_id"]))
    except Exception:
        pass
    GLOBAL_WATCHER_SOURCES.clear()
    GLOBAL_WATCHER_SOURCES.update(new_sources)


async def force_cancel_user_task(target_user_id: int, task_uuid: str) -> bool:
    """Cancels an active or queued download/batch task for any target user."""
    uid = int(target_user_id)
    tid = str(task_uuid or "").strip()
    if not tid:
        return False
    found = False

    # 1. Active running task
    if tid in ACTIVE_PROCESSES.get(uid, {}) or tid in ACTIVE_TASK_OBJECTS:
        CANCEL_FLAGS[tid] = True
        cleanup_task_memory(uid, tid)
        found = True

    # 2. Queued task
    q = TASK_QUEUE.get(uid)
    if q:
        before = len(q)
        TASK_QUEUE[uid] = [item for item in q if str(item.get("task_uuid", "")) != tid]
        if len(TASK_QUEUE[uid]) < before:
            found = True

    # 3. Auto-resume DB checkpoint
    try:
        res = await db.db.active_tasks.delete_one({"task_uuid": tid, "user_id": uid})
        if res.deleted_count > 0:
            found = True
    except Exception:
        pass

    return found


async def force_cancel_all_user_tasks(target_user_id: int) -> dict:
    """Hard-cancels ALL active, queued, and editor tasks for a target user."""
    uid = int(target_user_id)
    active_ids = list(ACTIVE_PROCESSES.get(uid, {}).keys())
    for tid in active_ids:
        CANCEL_FLAGS[tid] = True
        cleanup_task_memory(uid, tid)

    batch_temp.IS_BATCH[uid] = True
    queued_count = len(TASK_QUEUE.get(uid, []))
    TASK_QUEUE.pop(uid, None)

    editor_cancelled = 0
    if "EDITOR_ACTIVE_TASKS" in globals():
        for eid, einfo in list(EDITOR_ACTIVE_TASKS.items()):
            if int(einfo.get("user_id", 0)) == uid:
                t = einfo.get("task")
                if t and not t.done():
                    t.cancel()
                editor_cancelled += 1

    try:
        await db.db.active_tasks.delete_many({"user_id": uid})
    except Exception:
        pass

    return {
        "active_cancelled": len(active_ids),
        "queued_cleared": queued_count,
        "editor_cancelled": editor_cancelled,
    }


async def force_stop_user_watcher(target_user_id: int, watcher_id: str) -> bool:
    """Deletes a specific watcher for any user, kills its worker task, and cancels active watcher jobs."""
    uid = int(target_user_id)
    wid = str(watcher_id or "").strip()
    if not wid:
        return False
    try:
        oid = ObjectId(wid)
    except Exception:
        return False

    watcher = await db.db.watchers.find_one({"_id": oid, "user_id": uid})
    if not watcher:
        return False

    await db.db.watchers.delete_one({"_id": oid, "user_id": uid})

    # Cancel live worker task & drain queue
    if "WATCHER_WORKERS" in globals():
        w_task = WATCHER_WORKERS.pop(wid, None)
        if w_task and not w_task.done():
            w_task.cancel()
    if "WATCHER_QUEUES" in globals():
        WATCHER_QUEUES.pop(wid, None)

    # Cancel any currently forwarding task spawned by this watcher
    src_id = watcher.get("source_id")
    for tid, info in list(ACTIVE_PROCESSES.get(uid, {}).items()):
        if info.get("is_watcher") and info.get("source_id") == src_id:
            CANCEL_FLAGS[tid] = True
            cleanup_task_memory(uid, tid)

    await _refresh_global_watcher_sources()
    return True


async def force_stop_all_user_watchers(target_user_id: int) -> int:
    """Stops and removes ALL watchers belonging to target_user_id."""
    uid = int(target_user_id)
    wids = []
    cursor = await db.get_user_watchers(uid)
    async for w in cursor:
        wids.append(str(w["_id"]))
    stopped = 0
    for wid in wids:
        if await force_stop_user_watcher(uid, wid):
            stopped += 1
    return stopped


async def force_disconnect_user_runtime(target_user_id: int, stop_watchers: bool = True, purge_sessions: bool = False) -> dict:
    """
    Full Admin Kill-Switch for a revoked or suspended user:
    cancels all DL/Editor tasks, stops watchers, stops user client & worker bots,
    and closes their Multi-MongoDB connections & addon caches.
    """
    uid = int(target_user_id)
    task_res = await force_cancel_all_user_tasks(uid)
    watchers_stopped = await force_stop_all_user_watchers(uid) if stop_watchers else 0

    # Stop user's Pyrogram session
    uclient = USER_CLIENTS.pop(uid, None)
    if uclient is not None:
        try:
            await uclient.stop()
        except Exception:
            pass

    # Stop user's worker bot pools
    bots_stopped = 0
    for pool_name in ("USER_TASK_BOTS", "USER_STREAM_BOTS", "USER_MUSIC_BOTS"):
        pool = globals().get(pool_name)
        if isinstance(pool, dict) and uid in pool:
            for b in list(pool.pop(uid, [])):
                bots_stopped += 1
                try:
                    await b.stop()
                except Exception:
                    pass

    # Stop active addon scans/states FIRST, then close SQLite & Multi-MongoDB pools
    for hook_name in ("unload_user_video_state", "unload_user_music_state", "unload_user_http_index_state"):
        fn = globals().get(hook_name)
        if callable(fn):
            try:
                await fn(uid)
            except Exception:
                pass
    if "sqlite_cache" in globals() and sqlite_cache is not None:
        sqlite_cache.close_user(uid)
    if "user_storage" in globals() and user_storage is not None:
        await user_storage.invalidate_user(uid)

    if purge_sessions:
        await db.set_session(uid, None)

    return {
        **task_res,
        "watchers_stopped": watchers_stopped,
        "bots_stopped": bots_stopped,
    }


# ==============================================================================
# --- MAIN ENTRY POINT ---
# ==============================================================================

INSTANCE_ID = uuid.uuid4().hex[:8]

async def cleanup_startup():
    removed = 0
    for old_dir in Path(".").glob("downloads_*"):
        if old_dir.is_dir():
            try:
                shutil.rmtree(old_dir)
                removed += 1
            except Exception:
                pass
    if removed:
        logger.info(f"🧹 Startup: Cleared {removed} old temporary downloads folder(s).")
    Path(f"./downloads_{INSTANCE_ID}").mkdir(parents=True, exist_ok=True)

# 👇 NEW: AUTO-WIPE DEAD SESSION HELPER
async def auto_wipe_dead_session(client, user_id):
    logger.error(f"🚨 Session dead for user {user_id}. Auto-wiping from database...")
    if client in USER_CLIENTS.values():
        USER_CLIENTS.pop(user_id, None)
    try: await client.stop()
    except Exception: pass
    
    await db.set_session(user_id, None)
    await db.set_api_id(user_id, None)
    await db.set_api_hash(user_id, None)
    
    user_tasks = list(ACTIVE_PROCESSES.get(user_id, {}).keys())
    for tid in user_tasks: CANCEL_FLAGS[tid] = True
    batch_temp.IS_BATCH[user_id] = True
    try: await db.db.active_tasks.delete_many({"user_id": user_id})
    except Exception: pass
# 👆 END NEW
    
async def main():
    global USER_CLIENTS
    
    await cleanup_startup()
    asyncio.create_task(start_koyeb_health_check())
    asyncio.create_task(cleanup_watchdog())
    logger.info("🛡️ Auto-Cleanup Watchdog Started") 

    # Attach the listener to the main bot so it functions without a User Session!
    app.add_handler(MessageHandler(user_watcher_handler, is_watched_chat))

    import glob, sqlite3
    try:
        await app.start()
    except sqlite3.OperationalError as e:
        if "no such table" in str(e).lower() or "database" in str(e).lower():
            logger.warning(f"⚠️ Corrupt SQLite session ({e}). Clearing stale .session* files and retrying...")
            try:
                await app.storage.close()
            except Exception:
                pass
            for sess_file in glob.glob("*.session*"):
                try:
                    os.remove(sess_file)
                except Exception:
                    pass
            await app.start()
        else:
            raise
    logger.info("🤖 Bot Started")

    db_ready = await db.ensure_connected()
    if not db_ready:
        logger.error("❌ MongoDB unreachable at startup. Continuing without DB bootstrap.")

    if os.path.exists(".restart_msg.json"):
        try:
            import json
            with open(".restart_msg.json", "r", encoding="utf-8") as f:
                r_data = json.load(f)
            os.remove(".restart_msg.json")

            if r_data.get("chat_id") and r_data.get("msg_id") and r_data.get("text"):
                try:
                    await app.edit_message_text(
                        chat_id=r_data["chat_id"],
                        message_id=r_data["msg_id"],
                        text=r_data["text"]
                    )
                except Exception:
                    pass

            b_text = r_data.get("broadcast_text")
            if b_text:
                async def _notify_all_users_restart(msg_text):
                    try:
                        cursor = await db.get_all_users()
                        async for u in cursor:
                            uid = int(u.get("id", 0))
                            if uid <= 0:
                                continue
                            try:
                                await app.send_message(chat_id=uid, text=msg_text)
                                await asyncio.sleep(0.15)
                            except FloodWait as fw:
                                await asyncio.sleep(fw.value + 1)
                                try:
                                    await app.send_message(chat_id=uid, text=msg_text)
                                except Exception:
                                    pass
                            except Exception:
                                pass
                    except Exception as be:
                        logger.warning(f"Restart broadcast error: {be}")

                asyncio.create_task(_notify_all_users_restart(b_text))
        except Exception:
            pass
            
    # 🟢 Auto-Restore saved Netscape cookies from MongoDB onto the local filesystem
    logger.info("🍪 Restoring Per-Site Cookies from Database...")
    try:
        cookies_doc = await db.get_all_cookies()
        restored_count = 0
        for site, text in cookies_doc.items():
            if site == "_id":
                continue
            filename = f"{site}.txt" if site != "general" else "cookies.txt"
            with open(filename, "w", encoding="utf-8") as f:
                f.write(text)
            restored_count += 1
        logger.info(f"✅ Restored {restored_count} cookie files to disk.")
    except Exception as e:
        logger.error(f"Failed to restore cookies from DB: {e}")
    
    logger.info("📝 Updating Bot Commands...")
    try:
        public_commands = [
            BotCommand("start", "⚡ Check if bot is alive"),
            BotCommand("help", "📚 View the detailed usage guide"),
            BotCommand("chats", "💬 List your chat & channel IDs"),
            BotCommand("dl", "📥 Download or forward from a link"),
            BotCommand("watch", "👀 Setup a live auto-forwarder"),
            BotCommand("watchers", "📋 List your active watchers"),
            BotCommand("unwatch", "🗑 Stop watching a source"),
            BotCommand("cancel", "🚫 Cancel an ongoing task"),
            BotCommand("login", "🔑 Login to your Telegram session"),
            BotCommand("logout", "🚪 Logout from your session")
        ]

        admin_commands = public_commands + [
            BotCommand("broadcast", "🗞 Broadcast a message to users"),
            BotCommand("botstats", "📊 Check detailed user & task stats"),
            BotCommand("status", "🖥 Check system RAM/CPU/Uptime"),
            BotCommand("log", "📄 Fetch backend bot logs"),
            BotCommand("pixel", "✨ Bypass Pixeldrain links"),
            BotCommand("sos", "⚙️ Deep System Statistics"),
            BotCommand("mediainfo", "🔍 Technical File MetaData"),
            BotCommand("speedtest", "🚀 Test Server Speed"),
            BotCommand("spectrogram", "📉 Audio Spectrogram"),
            BotCommand("update", "⏳ Pull latest updates & restart (Admin)"),
            BotCommand("restart", "🚦 Restart bot server (Admin)")
        ]

        sudo_commands = public_commands + [
            BotCommand("botstats", "📊 Check detailed user & task stats"),
            BotCommand("status", "🖥 Check system RAM/CPU/Uptime"),
            BotCommand("pixel", "✨ Bypass Pixeldrain links"),
            BotCommand("sos", "⚙️ Deep System Statistics"),
            BotCommand("mediainfo", "🔍 Technical File MetaData"),
            BotCommand("speedtest", "🚀 Test Server Speed"),
            BotCommand("spectrogram", "📉 Audio Spectrogram"),
        ]

        await app.set_bot_commands(public_commands, scope=BotCommandScopeDefault())

        eff_admins, eff_sudos, _, _ = await db.get_access_control()
        for admin_id in set(eff_admins):
            try:
                await app.set_bot_commands(admin_commands, scope=BotCommandScopeChat(chat_id=admin_id))
            except Exception as e:
                logger.warning(f"⚠️ Could not set commands for Admin {admin_id}: {e}")

        for sudo_id in set(eff_sudos) - set(eff_admins):
            try:
                await app.set_bot_commands(sudo_commands, scope=BotCommandScopeChat(chat_id=sudo_id))
            except Exception as e:
                logger.warning(f"⚠️ Could not set commands for Sudo {sudo_id}: {e}")
                
        logger.info("✅ Commands Updated: Public vs Admin scopes set!")
        
    except Exception as e:
        logger.error(f"⚠️ Failed to set commands: {e}", exc_info=True)
    
    logger.info("🔄 Loading User Sessions & Active Watchers...")
    
    active_watcher_users = set()
    if db_ready:
        try:
            cursor = await db.get_all_watchers()
            async for w in cursor:
                active_watcher_users.add(w['user_id'])
                GLOBAL_WATCHER_SOURCES.add(w['source_id'])

            # 🟢 FIX: Also load ALL logged-in user sessions from DB so DL & Web UI work immediately on boot!
            async for u_doc in db.col.find({"session": {"$exists": True, "$ne": None}}):
                if u_doc.get("id") and u_doc.get("session"):
                    active_watcher_users.add(int(u_doc["id"]))
        except Exception as e:
            logger.error(f"Failed to load watchers/sessions from DB: {e}")

    async def _init_single_watcher(user_id):
        if not await db.is_user_approved(user_id):
            logger.info(f"⛔ Skipping session boot for suspended/revoked user {user_id}.")
            return
        user_session = await db.get_session(user_id)
        if not user_session or user_id in USER_CLIENTS:
            return
            
        user_client = None
        try:
            logger.info(f"👤 Starting User Session for: {user_id}")
            
            # 🟢 FIX: Uses our unified smart helper to boot up the session flawlessly
            user_client = await ensure_user_client(user_id)
            if user_client:
                logger.info(f"✅ Active: {user_id}")
                
        except (AuthKeyUnregistered, UserDeactivated):
            logger.warning(f"❌ Session {user_id} was revoked. Auto-deleting...")
            await auto_wipe_dead_session(user_client, user_id)
        except Exception as e:
            logger.error(f"❌ Failed to load {user_id}: {e}")

    watcher_tasks = [_init_single_watcher(uid) for uid in active_watcher_users]
    if watcher_tasks:
        logger.info(f"⚡ Igniting {len(watcher_tasks)} watcher sessions concurrently...")
        await asyncio.gather(*watcher_tasks)

    logger.info(f"🔥 Total Live Listeners: {len(USER_CLIENTS)}")

    # Initialize per-user worker bots on startup
    if db_ready:
        try:
            await init_worker_bots()
        except Exception as e:
            logger.error(f"Failed to initialize worker bots from DB: {e}")

    # Boot Per-User Saved Messages Auto-Backup Scheduler & Multi-MongoDB Keep-Alive
    bg_tasks = []
    if db_ready:
        bg_tasks.append(asyncio.create_task(run_user_backup_scheduler()))
        bg_tasks.append(asyncio.create_task(run_storage_keepalive_loop()))

    # Boot Music Addon (creates per-tenant indexes, hydrates SQLite & binds live listener)
    if db_ready and "init_music_addon_service" in globals():
        asyncio.create_task(init_music_addon_service())

    # Boot Video / Stremio Cinema Addon
    if db_ready and "init_video_addon_service" in globals():
        asyncio.create_task(init_video_addon_service())
    
    # ==========================================
    # --- 🟢 WATCHER CATCH-UP ENGINE ---
    # ==========================================
    if db_ready:
        logger.info("🔄 Checking Watchers for missed messages (Catch-Up Engine)...")
        try:
            watcher_cursor = await db.get_all_watchers()
            async for w in watcher_cursor:
                wid = str(w["_id"])
                source_id = w["source_id"]
                source_thread = w.get("source_thread")
                last_processed = int(w.get("last_msg_id", 0) or 0)
                owner_id = w["user_id"]

                if not await db.has_permission(owner_id, "allow_watch"):
                    logger.info(f"⛔ Skipping Watcher {wid} for restricted/suspended user {owner_id}.")
                    continue

                owner_client = USER_CLIENTS.get(owner_id)
                fetcher = owner_client if (owner_client and owner_client.is_connected) else app

                # Always start the worker, even when history is temporarily unavailable.
                await start_watcher_worker(wid)

                if last_processed <= 0:
                    continue

                try:
                    # 🟢 FIX: Safely resolve the peer BEFORE fetching history to prevent PEER_ID_INVALID
                    await resolve_and_cache_peer(fetcher, source_id)
                    
                    # IMPORTANT: do not manufacture every integer message ID. Telegram
                    # message IDs can have gaps (deleted messages, service messages, etc.).
                    # Queue actual messages returned by history, oldest first.
                    missed = []
                    async for m in fetcher.get_chat_history(source_id):
                        if not m or m.empty:
                            continue
                        if m.id <= last_processed:
                            break
                        missed.append(m.id)

                    if missed:
                        missed.reverse()
                        logger.info(
                            f"⚡ Watcher {wid} found {len(missed)} actual missed messages "
                            f"after ID {last_processed}. Queueing chronologically..."
                        )
                        for missing_id in missed:
                            await WATCHER_QUEUES[wid].put(int(missing_id))

                except Exception as e:
                    logger.warning(f"Could not fetch history for Watcher Catch-up {wid}: {e}")
        except Exception as e:
            logger.error(f"Watcher Catch-Up Engine skipped due to DB error: {e}")

    # ==========================================
    # --- 🟢 BATCH AUTO-RESUME ENGINE ---
    # ==========================================
    if db_ready:
        logger.info("🔄 Checking database for interrupted batch tasks...")
        try:
            pending_tasks = await db.get_all_active_tasks()
            
            async def _resume_single_task(task):
                t_user_id = task["user_id"]
                t_uuid = task["task_uuid"]
                if not await db.has_permission(t_user_id, "allow_dl"):
                    logger.info(f"⛔ Skipping Auto-Resume task {t_uuid} for restricted/suspended user {t_user_id}.")
                    return
                
                log_msg = (
                    f"♻️ **AUTO-RESUME ACTIVATED!**\n"
                    f"🤖 **User ID:** `{t_user_id}`\n"
                    f"📁 **Source:** `{task.get('source_title', 'Unknown')}`\n"
                    f"🎯 **Destination:** `{task.get('dest_title', 'Unknown')}`\n"
                    f"▶️ **Resuming From ID:** `{task['current_msg_id']}`"
                )
                
                await send_log(log_msg)
                try:
                    await app.send_message(t_user_id, log_msg)
                except Exception:
                    pass
                    
                asyncio.create_task(
                    process_links_logic(
                        client=app,
                        message=None,
                        text=task["link"],
                        dest_chat_id=task["dest_chat_id"],
                        dest_thread_id=task["dest_thread_id"],
                        dest_title=task["dest_title"],
                        delay=task["delay"],
                        acc_user_id=t_user_id,
                        task_uuid=t_uuid,
                        is_restricted=task["is_restricted"],
                        allowed_types=task["allowed_types"],
                        resume_from_id=task["current_msg_id"],
                        saved_source_title=task.get("source_title"),
                        include_keywords=task.get("include_keywords", []),
                        exclude_keywords=task.get("exclude_keywords", []),
                        cleanup_keywords=task.get("cleanup_keywords", []), # 🟢 ADDED THIS
                        thumb_file_id=task.get("thumb_file_id"),
                        thumb_b64=task.get("thumb_b64"),
                    )
                )
                logger.info(f"▶️ Auto-Resumed task {t_uuid} for User {t_user_id}")

            resuming_tasks = []
            async for task in pending_tasks:
                resuming_tasks.append(_resume_single_task(task))
                
            if resuming_tasks:
                await asyncio.gather(*resuming_tasks)
        except Exception as e:
            logger.error(f"Batch Auto-Resume Engine skipped due to DB error: {e}")

    await idle()

    logger.info("🛑 Shutting down clients and web server...")
    try:
        if "stop_music_scan" in globals() and MUSIC_STATE.get("scanning"):
            await stop_music_scan()
        if "stop_video_scan" in globals() and VIDEO_STATE.get("scanning"):
            await stop_video_scan()
        if "stop_gdrive_sync" in globals() and GDRIVE_STATE.get("syncing"):
            await stop_gdrive_sync()
        if "_VIDEO_HTTP_SESSION" in globals() and _VIDEO_HTTP_SESSION and not _VIDEO_HTTP_SESSION.closed:
            await _VIDEO_HTTP_SESSION.close()
    except Exception:
        pass
    try:
        if WEB_RUNNER:
            await WEB_RUNNER.cleanup()
    except Exception:
        pass

    for pool in (USER_TASK_BOTS, USER_STREAM_BOTS, globals().get("USER_MUSIC_BOTS") or {}):
        for bots in pool.values():
            for b in bots:
                try:
                    await b.stop()
                except Exception:
                    pass

    for uid, client in list(USER_CLIENTS.items()):
        try:
            await client.stop()
        except Exception:
            pass

    try:
        await app.stop()
    except Exception:
        pass

    for t in bg_tasks:
        if not t.done():
            t.cancel()
    try:
        if "sqlite_cache" in globals() and sqlite_cache is not None:
            for uid_k in list(sqlite_cache._stores.keys()):
                sqlite_cache.close_user(uid_k)
    except Exception:
        pass
    try:
        if "user_storage" in globals() and user_storage is not None:
            for pool in list(user_storage._pools.values()):
                pool.close()
    except Exception:
        pass
    try:
        db._client.close()
    except Exception:
        pass
        
if __name__ == "__main__":
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

    try:
        loop.run_until_complete(main())
    except (KeyboardInterrupt, SystemExit):
        pass

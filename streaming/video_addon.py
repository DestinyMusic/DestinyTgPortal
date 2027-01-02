# ==============================================================================
# --- MULTI-SOURCE STREMIO, WEBDAV & M3U CINEMA ENGINE (MOVIES/SERIES/ANIME) ---
# ==============================================================================
import asyncio
import base64
import ctypes
import gc
import gzip
import hashlib
import hmac
import html as _html
import io
import json
import os
import random
import re
import secrets
import sys
import time
import unicodedata
from collections import OrderedDict
from contextlib import aclosing
from difflib import SequenceMatcher
try:
    from rapidfuzz import fuzz as _v_rfuzz
except Exception:
    _v_rfuzz = None
from datetime import datetime as _v_dt, timezone as _v_tz
from email.utils import formatdate as _v_http_date
from urllib.parse import quote, unquote, parse_qs

import aiohttp
from aiohttp import web
from PIL import Image, ImageDraw
from pyrogram import filters, raw
from pyrogram.errors import FloodWait, AuthKeyUnregistered, UserDeactivated
from pyrogram.handlers import MessageHandler

VIDEO_ADDON_VERSION = "1.0.0"
_V_RAM_TIER = globals().get("DESTINY_RAM_TIER", "low" if ("_total_ram_gb" in globals() and _total_ram_gb <= 1.0) else "medium")
VIDEO_FAST_START_BYTES = (
    1 * 1024 * 1024 if _V_RAM_TIER == "low"
    else (2 * 1024 * 1024 if _V_RAM_TIER == "medium" else 4 * 1024 * 1024)
)
VIDEO_HEAD_SLICE_BYTES = 256 * 1024        # 256 KB header probe cache
VIDEO_TAIL_SLICE_BYTES = 512 * 1024        # 512 KB tail cache (MP4 moov / MKV Cues)

VIDEO_FILE_EXTS = {
    "mkv", "mk3d", "mp4", "m4v", "avi", "mov", "webm", "ts", "m2ts", "mts",
    "flv", "wmv", "3gp", "3g2", "mpg", "mpeg", "ogv", "vob", "divx", "iso",
}
VIDEO_AUDIO_ONLY_EXTS = {
    "flac", "alac", "wav", "aiff", "aif", "dsf", "dff", "wv", "ape",
    "mp3", "m4a", "aac", "ogg", "opus", "wma", "ac3", "eac3", "ec3", "ac4", "dts",
}
VIDEO_EXT_TO_MIME = {
    "mkv": "video/x-matroska", "mk3d": "video/x-matroska", "mp4": "video/mp4", "m4v": "video/mp4",
    "webm": "video/webm", "mov": "video/quicktime", "avi": "video/x-msvideo",
    "ts": "video/mp2t", "m2ts": "video/mp2t", "mts": "video/mp2t",
    "flv": "video/x-flv", "wmv": "video/x-ms-wmv", "mpg": "video/mpeg",
    "mpeg": "video/mpeg", "3gp": "video/3gpp", "ogv": "video/ogg",
    "vob": "video/mpeg", "iso": "application/octet-stream",
}

_V_LOW_RAM = (_V_RAM_TIER == "low")

class _VideoLRU:
    def __init__(self, max_size=4):
        self.max_size = max_size
        self._data = OrderedDict()

    def get(self, key):
        k = str(key)
        if k not in self._data:
            return None
        self._data.move_to_end(k)
        return self._data[k]

    def set(self, key, value):
        k = str(key)
        if k in self._data:
            self._data.move_to_end(k)
        self._data[k] = value
        while len(self._data) > self.max_size:
            self._data.popitem(last=False)

    def has(self, key):
        return str(key) in self._data

    def delete(self, key):
        self._data.pop(str(key), None)

    def clear(self):
        self._data.clear()

    def __len__(self):
        return len(self._data)


_VIDEO_HANDLERS_BOUND = set()     # Global set of bound Pyrogram client IDs
_VIDEO_CHAT_TENANTS = {}          # Global dict[chat_id, set[uid]] for realtime routing


def _video_new_state() -> dict:
    return {
        "config": {},
        "loaded": False,
        "ready": False,
        "scanning": False,
        "stop_requested": False,
        "scan_task": None,
        "active_source_key": "",
        "active_source_title": "",
        "current_item": "",
        "flood_wait_until": 0.0,
        "recent_errors": [],
        "owner_user_id": get_current_tenant_uid(0) or 0,
        "handlers_bound": _VIDEO_HANDLERS_BOUND,
        "live_last_ts": 0.0,
        "live_flush_task": None,
    }


VIDEO_STATE = TenantDictProxy(_video_new_state, group="stremio")
VIDEO_SOURCE_CHAT_IDS = set()     # Global union of all tenants' monitored chat_ids


def _video_store(uid=None):
    eff = int(uid) if uid is not None else (get_current_tenant_uid() or int(VIDEO_STATE.get("owner_user_id") or 0) or (db.primary_owner_id() if "db" in globals() else 0))
    return sqlite_cache.get(eff)


def _video_source_maps(cfg=None):
    sources = (cfg if cfg is not None else (VIDEO_STATE.get("config") or {})).get("sources", [])
    by_key = {str(s.get("key") or ""): _v_sanitize_dav(s.get("title") or s.get("key") or "Cinema") for s in sources}
    by_cid = {str(s.get("chat_id") or ""): _v_sanitize_dav(s.get("title") or str(s.get("chat_id"))) for s in sources}
    src_cats = {str(s.get("key") or ""): (s.get("category") or "auto") for s in sources}
    return by_key, by_cid, src_cats


class _SQLiteVideoItemMap:
    """Zero-RAM dict-compatible adapter backed directly by per-user SQLite."""
    def get(self, iid, default=None):
        it = _video_store().get_video_item(str(iid))
        return it if it is not None else default
    def __contains__(self, iid):
        return _video_store().has_video_item(str(iid))
    def __getitem__(self, iid):
        it = _video_store().get_video_item(str(iid))
        if it is None:
            raise KeyError(iid)
        return it
    def __setitem__(self, iid, val):
        pass
    def pop(self, iid, default=None):
        return default
    def clear(self):
        pass
    def __len__(self):
        return _video_store().count_video()[0]


class _SQLiteVideoCanonicalMap:
    """Zero-RAM canonical/IMDb/TMDB/Kitsu/AniList lookup backed by SQLite indexes."""
    def get(self, key, default=None):
        res = _video_store().find_videos_by_canonical(str(key))
        return res if res else (default if default is not None else [])


class _SQLiteVideoSubMap:
    def get(self, sid, default=None):
        s = _video_store().get_video_subtitle(str(sid))
        return s if s is not None else default
    def __contains__(self, sid):
        return _video_store().has_video_subtitle(str(sid))


class _SQLiteVideoSubsCanonicalMap:
    def get(self, key, default=None):
        res = _video_store().find_subtitles_by_canonical(str(key))
        return res if res else (default if default is not None else [])


VIDEO_BY_ID = _SQLiteVideoItemMap()
VIDEO_BY_CANONICAL = _SQLiteVideoCanonicalMap()
VIDEO_SUB_BY_ID = _SQLiteVideoSubMap()
VIDEO_SUBS_BY_CANONICAL = _SQLiteVideoSubsCanonicalMap()

_V_FS_CAP = 2 if _V_RAM_TIER == "low" else (3 if _V_RAM_TIER == "medium" else 6)
_V_CATALOG_CACHE = TenantDictProxy(dict, group="stremio")
_V_DAV_INDEX_CACHE = TenantDictProxy(dict, group="stremio")
_V_IMDB_LISTS = {
    "popular_movie": {},
    "popular_series": {},
    "top_movie": {},
    "top_series": {},
    "fetched_at": 0.0,
    "ver": 0,
}
_V_IMDB_REFRESH_TASK = None


async def _v_refresh_imdb_lists(force: bool = False):
    """Fetches free IMDb Popular & Top Rated IDs from Cinemeta (refreshes every 6h, <50 KB RAM)."""
    now = time.time()
    if not force and _V_IMDB_LISTS["fetched_at"] and (now - _V_IMDB_LISTS["fetched_at"]) < 21600:
        return
    try:
        sess = await _video_http()
        endpoints = [
            ("popular_movie", "https://v3-cinemeta.strem.io/catalog/movie/top.json", 0),
            ("popular_movie", "https://v3-cinemeta.strem.io/catalog/movie/top/skip=100.json", 100),
            ("popular_movie", "https://v3-cinemeta.strem.io/catalog/movie/top/skip=200.json", 200),
            ("popular_series", "https://v3-cinemeta.strem.io/catalog/series/top.json", 0),
            ("popular_series", "https://v3-cinemeta.strem.io/catalog/series/top/skip=100.json", 100),
            ("top_movie", "https://v3-cinemeta.strem.io/catalog/movie/imdbRating.json", 0),
            ("top_series", "https://v3-cinemeta.strem.io/catalog/series/imdbRating.json", 0),
        ]

        async def _pull(bucket, url, base_rank):
            try:
                async with sess.get(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status != 200:
                        return bucket, {}
                    metas = (await r.json()).get("metas") or []
                    out = {}
                    for idx, m in enumerate(metas):
                        iid = str(m.get("imdb_id") or m.get("id") or "").strip().lower()
                        if iid.startswith("tt"):
                            out[iid] = base_rank + idx + 1
                    return bucket, out
            except Exception:
                return bucket, {}

        results = await asyncio.gather(*(_pull(b, u, br) for b, u, br in endpoints))
        merged = {"popular_movie": {}, "popular_series": {}, "top_movie": {}, "top_series": {}}
        for bucket, d in results:
            for iid, rnk in d.items():
                if iid not in merged[bucket] or rnk < merged[bucket][iid]:
                    merged[bucket][iid] = rnk

        if any(merged.values()):
            for k, v in merged.items():
                if v:
                    _V_IMDB_LISTS[k] = v
            _V_IMDB_LISTS["fetched_at"] = time.time()
            _V_IMDB_LISTS["ver"] += 1
            logger.info(
                f"⭐ [VideoAddon] IMDb lists synced: "
                f"{len(_V_IMDB_LISTS['popular_movie'])} pop movies, "
                f"{len(_V_IMDB_LISTS['popular_series'])} pop series."
            )
    except Exception as exc:
        logger.debug(f"[VideoAddon] IMDb list refresh skipped: {exc}")


def _v_ensure_imdb_lists_bg():
    global _V_IMDB_REFRESH_TASK
    if (time.time() - _V_IMDB_LISTS["fetched_at"]) < 21600:
        return
    if _V_IMDB_REFRESH_TASK is None or _V_IMDB_REFRESH_TASK.done():
        _V_IMDB_REFRESH_TASK = asyncio.create_task(_v_refresh_imdb_lists())
_V_HEAD_CAP = 6 if _V_RAM_TIER == "low" else (20 if _V_RAM_TIER == "medium" else 64)
_V_TAIL_CAP = 4 if _V_RAM_TIER == "low" else (14 if _V_RAM_TIER == "medium" else 48)
_V_SUB_CAP = 6 if _V_RAM_TIER == "low" else (24 if _V_RAM_TIER == "medium" else 64)
_V_META_CAP = 100 if _V_RAM_TIER == "low" else (500 if _V_RAM_TIER == "medium" else 2000)

VIDEO_SUB_BYTES_CACHE = TenantLRUProxy(lambda: _VideoLRU(_V_SUB_CAP), group="stremio")
VIDEO_META_CACHE = TenantLRUProxy(lambda: _VideoLRU(_V_META_CAP), group="stremio")

VIDEO_SUBTITLE_EXTS = (".srt", ".vtt", ".ass", ".ssa", ".sub")
_V_SPLIT_EXTS_RX = r"mkv|mk3d|mp4|avi|ts|m4v|mov|wmv|webm|flv|m2ts|mts|mpg|mpeg|vob|iso|zip"
_V_TRAILING_SPLIT_RE = re.compile(rf"(?i)\.({_V_SPLIT_EXTS_RX})\.(\d{{2,3}})(?=$|\D)")
# Only stitch pre-extension part001 for ZIPs; standalone part001.mkv / part002.mkv stay separate Part 1 / Part 2
_V_PART_BEFORE_EXT_RE = re.compile(r"(?i)[._\-\s]part(\d{2,3})\.(zip)$")
_V_NORM_SPLIT_RE = re.compile(r"[\.\-_ ]+")
_V_SEGMENT_PART_RE = re.compile(
    r"(?:^|[\s._-])(?:part|cd|disc|disk)[\s._-]*0*(\d{1,3})(?=[\s._-]|\.\w+$|$)", re.I
)
_V_COMBINED_EP_RE = re.compile(
    r"E(?:P|PISODE)?[\s._-]*0*(\d{1,4})[\s._-]*(?:-|–|~|\+|&|,|to)+[\s._-]*(?:E(?:P|PISODE)?[\s._-]*)?0*(\d{1,4})(?=\D|$)",
    re.I,
)
_V_COMBINED_SEASON_RE = re.compile(r"S(?:EASON)?[\s._-]*0*(\d{1,3})", re.I)
_V_SPLIT_SCAN_WINDOW = 20
VIDEO_FAST_START_CACHE = TenantLRUProxy(lambda: _VideoLRU(_V_FS_CAP), group="stremio")
VIDEO_HEAD_CACHE = TenantLRUProxy(lambda: _VideoLRU(_V_HEAD_CAP), group="stremio")
VIDEO_TAIL_CACHE = TenantLRUProxy(lambda: _VideoLRU(_V_TAIL_CAP), group="stremio")
VIDEO_PREWARM_TASKS = TenantDictProxy(dict, group="stremio")

_VIDEO_CFG_LOCK = TenantLockProxy(group="stremio")
_VIDEO_SYNC_LOCK = TenantLockProxy(group="stremio")
_VIDEO_LIVE_INFLIGHT = TenantSetProxy(set, group="stremio")
_VIDEO_LIVE_SEM = asyncio.Semaphore(1 if _V_RAM_TIER == "low" else (2 if _V_RAM_TIER == "medium" else 3))
_VIDEO_LIVE_QUEUE = TenantDictProxy(dict, group="stremio")
_VIDEO_LIVE_DEBOUNCE_SEC = 25.0
_VIDEO_LIVE_QUEUE_MAX = 150


async def _v_sync_memory_async():
    pass  # SQLite is updated write-through on every upsert/delete

def _v_is_system_busy_for_live() -> bool:
    if VIDEO_STATE.get("scanning"):
        return True
    ms = globals().get("MUSIC_STATE")
    if ms is not None and ms.get("scanning"):
        return True
    for gname in ("ACTIVE_TASK_OBJECTS", "EDITOR_ACTIVE_TASKS"):
        d = globals().get(gname)
        if isinstance(d, dict) and len(d) > 0:
            return True
    bt = globals().get("batch_temp")
    active_map = getattr(bt, "ACTIVE_TASKS", None) if bt is not None else None
    if isinstance(active_map, dict) and any(int(v or 0) > 0 for v in active_map.values()):
        return True
    tq = globals().get("TASK_QUEUE")
    if isinstance(tq, dict) and any(bool(v) for v in tq.values()):
        return True
    wq = globals().get("WATCHER_QUEUES")
    if isinstance(wq, dict) and any(hasattr(q, "empty") and not q.empty() for q in wq.values()):
        return True
    for mname in ("core.live_engine", "bot.plugins.downloader", "core.batch_engine"):
        mod = sys.modules.get(mname)
        if not mod:
            continue
        mwq = getattr(mod, "WATCHER_QUEUES", None)
        if isinstance(mwq, dict) and any(hasattr(q, "empty") and not q.empty() for q in mwq.values()):
            return True
        mtq = getattr(mod, "TASK_QUEUE", None)
        if isinstance(mtq, dict) and any(bool(v) for v in mtq.values()):
            return True
        mao = getattr(mod, "ACTIVE_TASK_OBJECTS", None)
        if isinstance(mao, dict) and len(mao) > 0:
            return True
    return False


def _v_cancel_live_queue(source_key: str = None):
    if source_key:
        for k in [k for k, v in list(_VIDEO_LIVE_QUEUE.items()) if v[2] == source_key]:
            _VIDEO_LIVE_QUEUE.pop(k, None)
            _VIDEO_LIVE_INFLIGHT.discard(_v_make_item_id(k[0], k[1]))
        return
    _VIDEO_LIVE_QUEUE.clear()
    _VIDEO_LIVE_INFLIGHT.clear()
    t = VIDEO_STATE.get("live_flush_task")
    if t and not t.done():
        t.cancel()
    VIDEO_STATE["live_flush_task"] = None
_VIDEO_DEFAULT_ICON_BYTES = None
_VIDEO_HTTP_SESSION = None
_VIDEO_STREAM_HTTP_SESSION = None
_VIDEO_META_INFLIGHT = {}


async def _video_http():
    global _VIDEO_HTTP_SESSION
    if _VIDEO_HTTP_SESSION is None or _VIDEO_HTTP_SESSION.closed:
        _VIDEO_HTTP_SESSION = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=40, limit_per_host=12, ttl_dns_cache=300),
            timeout=aiohttp.ClientTimeout(total=12),
            headers={"User-Agent": "DestinyTG-Cinema/1.0"},
        )
    return _VIDEO_HTTP_SESSION


async def _video_stream_http():
    global _VIDEO_STREAM_HTTP_SESSION
    if _VIDEO_STREAM_HTTP_SESSION is None or _VIDEO_STREAM_HTTP_SESSION.closed:
        _VIDEO_STREAM_HTTP_SESSION = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=64, limit_per_host=16, ttl_dns_cache=300),
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=60),
            headers={"User-Agent": "DestinyTG-Cinema/1.0"},
        )
    return _VIDEO_STREAM_HTTP_SESSION

async def _video_save_config_safe(cfg=None):
    async with _VIDEO_CFG_LOCK:
        target = cfg if cfg is not None else VIDEO_STATE.get("config") or {}
        await db.set_video_addon_config(target)


async def _video_interruptible_sleep(seconds: float):
    end_at = time.monotonic() + max(0.0, float(seconds))
    while time.monotonic() < end_at:
        if VIDEO_STATE["stop_requested"]:
            return
        await asyncio.sleep(min(0.5, end_at - time.monotonic()))


_V_FLOOD_RX = re.compile(r"(?:FLOOD(?:_PREMIUM)?|SLOWMODE)_WAIT[_ ](\d+)", re.I)
try:
    _V_LIBC_TRIM = ctypes.CDLL("libc.so.6")
except Exception:
    _V_LIBC_TRIM = None


def _v_extract_flood_seconds(exc) -> int:
    if "_tg_extract_flood_seconds" in globals():
        return _tg_extract_flood_seconds(exc)
    if exc is None:
        return 0
    cls_name = type(exc).__name__.lower()
    if any(k in cls_name for k in ("flood", "slowmode")):
        for attr in ("value", "x", "seconds"):
            v = getattr(exc, attr, None)
            if isinstance(v, (int, float)) and v > 0:
                return int(v)
    m = _V_FLOOD_RX.search(str(exc))
    return int(m.group(1)) if m else 0


async def _v_pace_client(client, base_gap: float = 0.75):
    if "_tg_pace_client" in globals():
        await _tg_pace_client(client, base_gap=base_gap, stop_check=lambda: VIDEO_STATE["stop_requested"])
    else:
        await asyncio.sleep(base_gap * random.uniform(0.85, 1.18))


def _v_trim_ram(aggressive: bool = False):
    try:
        high_mem = aggressive
        if not high_mem and "psutil" in globals():
            high_mem = psutil.virtual_memory().percent >= 76.0
        if high_mem:
            VIDEO_FAST_START_CACHE.clear()
            VIDEO_HEAD_CACHE.clear()
            VIDEO_TAIL_CACHE.clear()
            VIDEO_SUB_BYTES_CACHE.clear()
        gc.collect()
        if _V_LIBC_TRIM is not None:
            _V_LIBC_TRIM.malloc_trim(0)
    except Exception:
        pass


async def _video_sleep_floodwait(wait_sec: int, owner_id: int = 0, client=None):
    wait_sec = max(1, int(wait_sec))
    pad = random.randint(2, 5)
    total_wait = wait_sec + pad
    unlock_ts = time.time() + total_wait
    if client is not None and "_tg_mark_client_flood" in globals():
        _tg_mark_client_flood(client, wait_sec)
    VIDEO_STATE["flood_wait_until"] = max(VIDEO_STATE.get("flood_wait_until", 0.0), unlock_ts)
    if owner_id and "USER_FLOOD_LOCKS" in globals():
        USER_FLOOD_LOCKS[owner_id].set_lock(total_wait)
    if total_wait >= 60:
        _v_trim_ram(aggressive=True)
    logger.warning(f"⏳ [VideoAddon] FloodWait cooldown for {total_wait}s (base {wait_sec}s + {pad}s jitter)...")
    await _video_interruptible_sleep(total_wait)
    if time.time() >= VIDEO_STATE.get("flood_wait_until", 0.0):
        VIDEO_STATE["flood_wait_until"] = 0.0


async def _video_wait_user_flood_lock(owner_id: int):
    if owner_id and "USER_FLOOD_LOCKS" in globals():
        rem = USER_FLOOD_LOCKS[owner_id].locked_until - time.time()
        if rem > 0:
            VIDEO_STATE["flood_wait_until"] = max(VIDEO_STATE.get("flood_wait_until", 0.0), USER_FLOOD_LOCKS[owner_id].locked_until)
            await _video_interruptible_sleep(rem)
            if time.time() >= VIDEO_STATE.get("flood_wait_until", 0.0):
                VIDEO_STATE["flood_wait_until"] = 0.0


def _v_make_item_id(chat_id: int, msg_id: int, zip_idx=None) -> str:
    base = f"v{str(int(chat_id)).replace('-', 'n')}_{int(msg_id)}"
    return f"{base}_z{int(zip_idx)}" if zip_idx is not None else base


def _v_make_source_key(chat_id: int, topic_id=None) -> str:
    return f"{int(chat_id)}/{int(topic_id)}" if topic_id is not None else str(int(chat_id))


_V_PCT_RE = re.compile(r"%[0-9A-Fa-f]{2}")


def _v_decode_percent(text):
    if not text:
        return text
    s = str(text)
    for _ in range(2):
        if not _V_PCT_RE.search(s):
            break
        decoded = unquote(s)
        if decoded == s:
            break
        s = decoded
    return s


def _v_parse_split_info(filename: str, caption: str = ""):
    """
    Returns (norm_group_key, part_num, stripped_name, is_zip) for:
      - trailing splits: .mkv.001, .mkv.01, .zip.001, .zip.01 (in filename OR caption)
      - bot-renamed splits: _part001.mkv, .part001.mkv, _part001.zip, .part01.zip
    """
    def _match_line(text: str):
        s = re.sub(r"^[^\w\[(\"]+", "", _v_decode_percent(text or "").strip())
        if not s:
            return None
        m = _V_TRAILING_SPLIT_RE.search(s)
        if m:
            ext, pnum = m.group(1).lower(), int(m.group(2))
            if pnum > 0:
                stripped = s[:m.start()] + "." + ext
                norm_key = _V_NORM_SPLIT_RE.sub(".", stripped).strip(".").lower()
                return norm_key, pnum, stripped, (ext == "zip")
        m2 = _V_PART_BEFORE_EXT_RE.search(s)
        if m2:
            pnum, ext = int(m2.group(1)), m2.group(2).lower()
            if pnum > 0:
                stripped = s[:m2.start()] + "." + ext
                norm_key = _V_NORM_SPLIT_RE.sub(".", stripped).strip(".").lower()
                return norm_key, pnum, stripped, (ext == "zip")
        return None

    # 1. Prefer caption if it holds the original .mkv.001 / .zip.001 name
    if caption:
        for line in str(caption).splitlines():
            hit = _match_line(line)
            if hit:
                return hit
    # 2. Fall back to media file_name (.mkv.001, .zip.001, _part001.mkv, _part001.zip)
    if filename:
        return _match_line(filename)
    return None


def _v_is_zip_filename(fname: str, caption: str = "") -> bool:
    sp = _v_parse_split_info(fname, caption)
    if sp:
        return bool(sp[3])
    low = str(fname or "").lower().strip()
    return low.endswith(".zip")


def _v_is_split_video_any(fname: str, caption: str = "") -> bool:
    sp = _v_parse_split_info(fname, caption)
    return bool(sp and not sp[3])

def _v_parse_combined_episodes(filename: str):
    """Detects E01-E04 / S01E01-E03 multi-episode packs."""
    if not filename:
        return None
    m = _V_COMBINED_EP_RE.search(filename)
    if not m:
        return None
    start, end = int(m.group(1)), int(m.group(2))
    if 1 <= start < end <= 2000 and (end - start) <= 200:
        sm = _V_COMBINED_SEASON_RE.search(filename)
        return {"season": int(sm.group(1)) if sm else 1, "start": start, "end": end}
    return None


def _v_is_subtitle_filename(fname: str) -> bool:
    return bool(fname) and str(fname).lower().strip().endswith(VIDEO_SUBTITLE_EXTS)


def _v_subtitle_ext(fname: str) -> str:
    low = str(fname or "").lower()
    for ext in VIDEO_SUBTITLE_EXTS:
        if low.endswith(ext):
            return ext
    return ".srt"


_V_SUB_LANGS = [
    ("eng", "English", ("english", "eng", "en")), ("hin", "Hindi", ("hindi", "hin", "hi")),
    ("tel", "Telugu", ("telugu", "tel", "te")), ("tam", "Tamil", ("tamil", "tam", "ta")),
    ("kan", "Kannada", ("kannada", "kan", "kn")), ("mal", "Malayalam", ("malayalam", "mal", "ml")),
    ("ben", "Bengali", ("bengali", "bangla", "ben", "bn")), ("mar", "Marathi", ("marathi", "mar", "mr")),
    ("guj", "Gujarati", ("gujarati", "guj", "gu")), ("pan", "Punjabi", ("punjabi", "panjabi", "pan", "pa")),
    ("urd", "Urdu", ("urdu", "urd", "ur")), ("ori", "Odia", ("odia", "oriya", "ori", "or")),
    ("asm", "Assamese", ("assamese", "asm", "as")), ("bho", "Bhojpuri", ("bhojpuri", "bho")),
    ("jpn", "Japanese", ("japanese", "jpn", "ja")), ("kor", "Korean", ("korean", "kor", "ko")),
    ("chi", "Chinese", ("chinese", "mandarin", "cantonese", "chi", "zho", "zh")),
    ("spa", "Spanish", ("spanish", "espanol", "spa", "es")), ("fre", "French", ("french", "francais", "fre", "fra", "fr")),
    ("ger", "German", ("german", "deutsch", "ger", "deu", "de")), ("ita", "Italian", ("italian", "italiano", "ita", "it")),
    ("por", "Portuguese", ("portuguese", "portugues", "por", "pt")), ("rus", "Russian", ("russian", "rus", "ru")),
    ("ara", "Arabic", ("arabic", "ara", "ar")), ("tha", "Thai", ("thai", "tha", "th")),
    ("vie", "Vietnamese", ("vietnamese", "vie", "vi")), ("ind", "Indonesian", ("indonesian", "bahasa", "ind", "id")),
    ("tur", "Turkish", ("turkish", "turkce", "tur", "tr")), ("pol", "Polish", ("polish", "polski", "pol", "pl")),
    ("dut", "Dutch", ("dutch", "nederlands", "dut", "nld", "nl")), ("ukr", "Ukrainian", ("ukrainian", "ukr", "uk")),
    ("heb", "Hebrew", ("hebrew", "heb", "he")), ("per", "Persian", ("persian", "farsi", "per", "fas", "fa")),
]
_V_SUB_LANG_MAP = {a: (c, lbl) for c, lbl, aliases in _V_SUB_LANGS for a in aliases}
_V_SUB_IGNORE_TOKS = {"forced", "sdh", "cc", "full", "default", "hearing", "impaired", "dubbed", "dub", "sub", "subs", "subtitle", "subtitles"}
_V_SUB_EXT_TOKS = {e.lstrip(".") for e in VIDEO_SUBTITLE_EXTS}


def _v_detect_subtitle_lang(fname: str):
    toks = [t for t in re.split(r"[^a-z0-9]+", (fname or "").lower()) if t and t not in _V_SUB_EXT_TOKS]
    while toks and toks[-1] in _V_SUB_IGNORE_TOKS:
        toks.pop()
    for t in reversed(toks):
        if len(t) >= 4 and t in _V_SUB_LANG_MAP:
            return _V_SUB_LANG_MAP[t]
    for t in reversed(toks):
        if len(t) == 3 and t in _V_SUB_LANG_MAP:
            return _V_SUB_LANG_MAP[t]
    if toks and len(toks[-1]) == 2 and toks[-1] in _V_SUB_LANG_MAP:
        return _V_SUB_LANG_MAP[toks[-1]]
    return "und", "Unknown"


def _v_format_duration(seconds) -> str:
    sec = int(seconds or 0)
    if sec <= 0:
        return ""
    h, rem = divmod(sec, 3600)
    m = rem // 60
    return f"{h}h {m:02d}m" if h > 0 else f"{m}m"

def _v_cors_headers(extra=None):
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, POST, OPTIONS, PROPFIND",
        "Access-Control-Allow-Headers": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges, Content-Type, ETag",
    }
    if extra:
        headers.update(extra)
    return headers


def _v_sanitize_dav(name: str) -> str:
    cleaned = _v_decode_percent(name or "")
    return re.sub(r"\s+", " ", re.sub(r'[/\\?%*:|"<>]', "_", cleaned)).strip()

def _v_pretty_size(n: int) -> str:
    n = int(n or 0)
    if n <= 0:
        return "?"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.2f} {unit}" if unit in ("GB", "TB") else f"{n:.1f} {unit}"
        n /= 1024.0
    return "?"


def _v_strip_internal(item: dict) -> dict:
    return {k: v for k, v in item.items() if not k.startswith("_") and v is not None}


# ------------------------------------------------------------------------------
# Smart Movie / Series / Anime Release Parser
# ------------------------------------------------------------------------------

_RE_SE_PATTERNS = [
    re.compile(r"\bS(\d{1,2})[\s._-]*E(\d{1,4})(?:v\d+|end)?\b", re.I),
    re.compile(r"\b(\d{1,2})x(\d{1,4})(?:v\d+)?\b", re.I),
    re.compile(r"\bSeason[\s._-]*(\d{1,2})[\s._-]*(?:Episode|Ep)[\s._-]*(\d{1,4})(?:v\d+|end)?\b", re.I),
]
_RE_SPECIAL_EP_RE = re.compile(r"\b(?:OVA|OAD|SP|Special)[\s._-]*0*(\d{1,3})(?:v\d+)?\b", re.I)
_RE_EP_ONLY_PATTERNS = [
    re.compile(r"\b(?:Episode|Ep)[\s._-]*0*(\d{1,4})(?:v\d+|end)?\b", re.I),
    re.compile(r"\bE0*(\d{1,4})(?:v\d+|end)?\b", re.I),
    re.compile(r"(?:^|\s)[-|–—]\s*0*(\d{1,4})(?:v\d+|end)?(?=$|\s|\[|\(|\||\.|_)", re.I),
    re.compile(r"\|\s*0*(\d{1,4})\s*\|"),
]
_RE_BARE_DRAMA_EP_RE = re.compile(
    r"(?:^|\s)0*(\d{1,3})(?:v\d+|end)?(?=\s+(?:2160p?|1440p?|1080p?|720p?|576p?|480p?|360p?|4k|web|bluray|hdtv|hdrip|x264|x265|hevc|av1|10bit|aac|ddp|nf|amzn|viki|wetv|iqiyi|youku|raw|sub|esub)\b|\s*$)",
    re.I,
)
_RE_ORDINAL_SEASON_RE = re.compile(r"\b(\d{1,2})(?:st|nd|rd|th)\s+Season\b", re.I)
_RE_COUR_PART_RE = re.compile(r"\b(?:Cour|Part)[\s._-]*(\d{1,2})\b", re.I)
_RE_SEASON_ONLY = re.compile(r"\b(?:Season[\s._-]*(\d{1,2})|S0*(\d{1,2})|(\d{1,2})(?:st|nd|rd|th)\s+Season)\b", re.I)
_RE_SEASON_PACK_ONLY = re.compile(r"\b(?:Season[\s._-]*0*(\d{1,2})|S0*(\d{1,2})|(\d{1,2})(?:st|nd|rd|th)\s+Season)(?=$|[\s._\-\[\(])", re.I)
_V_NON_LATIN_CHAR_RE = re.compile(r"[\u0600-\uFFFF]")
_V_EAST_ASIAN_LANGS = frozenset({"ko", "zh", "cn", "ja", "th", "vi", "tl", "yue"})
_V_EAST_ASIAN_COUNTRIES = frozenset({
    "south korea", "korea", "republic of korea", "north korea",
    "japan", "china", "taiwan", "hong kong", "thailand", "vietnam", "philippines",
})
_V_COUNTRY_TO_ISO = {
    "south korea": "ko", "korea": "ko", "republic of korea": "ko",
    "japan": "ja", "china": "zh", "taiwan": "zh", "hong kong": "zh",
    "thailand": "th", "vietnam": "vi", "philippines": "tl",
    "india": "hi", "united states": "en", "usa": "en", "united kingdom": "en",
    "uk": "en", "canada": "en", "australia": "en", "france": "fr",
    "germany": "de", "spain": "es", "italy": "it", "russia": "ru",
    "turkey": "tr", "indonesia": "id", "brazil": "pt", "mexico": "es",
}


def _v_split_bilingual_titles(title: str) -> list:
    """Splits mixed native+English titles ('눈물의 여왕 Queen of Tears') into clean lookup candidates."""
    t = (title or "").strip()
    if not t or not _V_NON_LATIN_CHAR_RE.search(t):
        return [t] if t else []
    latin_only = re.sub(r"[\u0600-\uFFFF]+", " ", t)
    latin_only = re.sub(r"^[\s._\-–—:|~/()\[\]]+|[\s._\-–—:|~/()\[\]]+$", "", latin_only)
    latin_only = re.sub(r"\s+", " ", latin_only).strip()
    native_only = re.sub(r"[A-Za-z0-9]+", " ", t)
    native_only = re.sub(r"^[\s._\-–—:|~/()\[\]]+|[\s._\-–—:|~/()\[\]]+$", "", native_only)
    native_only = re.sub(r"\s+", " ", native_only).strip()

    out = []
    if len(re.findall(r"[A-Za-z]", latin_only)) >= 3:
        out.append(latin_only)
    if len(native_only) >= 2:
        out.append(native_only)
    if t not in out:
        out.append(t)
    return out
_RE_BARE_RES = re.compile(r"(?<=\s)(2160|1440|1080|720|576|480|360)(?=$|\s|[\[\(\-_])")
_RE_YEAR = re.compile(r"(?:^|[\s.(_\[-])((?:19[3-9]\d|20[0-3]\d))(?=$|[\s.)_\]-])")
_RE_ANIME_HINT = re.compile(
    r"\b(subsplease|erai[-\s]?raws|horriblesubs|judas|ember|asw|nyaa|dkb|varyg|mtbb|commie|anime|hi10p|ova|ona|donghua)\b",
    re.I,
)
_RE_ASIAN_DRAMA_HINT = re.compile(
    r"\b(k[-\s]?drama|c[-\s]?drama|j[-\s]?drama|tw[-\s]?drama|thai[-\s]?drama|asian[-\s]?drama|lakorn|viki|iqiyi|wetv|youku|tvn|jtbc|sbs|mbc|kbs)\b",
    re.I,
)
_RE_TECH_CUT = re.compile(
    r"\b(2160p|216op|1440p|1080p|1o8op|720p|72op|576p|480p|360p|4k|uhd|"
    r"web[-\s]?dl|webrip|bluray|blu[-\s]?ray|bdrip|brrip|remux|hdrip|dvdrip|dvd9|dvd5|bd25|bd50|bdmv|untouched|hdtv|camrip|hdcam|hdtc|hdts|telesync|"
    r"nf|amzn|atvp|dsnp|jhs|hmax|zee5|sliv|"
    r"x265|h\.?265|hevc|x264|h\.?264|avc|av1|vp9|10bit|8bit|hi10p|ddp?[ .\-_]?(?:7\.1|5\.1|2\.0))\b",
    re.I,
)
_RE_NOISE_CUT = re.compile(
    r"\b(2160p|216op|1440p|1080p|1o8op|720p|72op|576p|480p|360p|4k|uhd|hdr10\+?|hdr|dv|dovi|dolby\s*vision|hlg|"
    r"web[-\s]?dl|webrip|bluray|blu[-\s]?ray|bdrip|brrip|remux|hdrip|dvdrip|dvd9|dvd5|dvd|bd25|bd50|bdmv|untouched|hdtv|cam|camrip|hdcam|hdtc|hdts|ts|telesync|"
    r"nf|amzn|atvp|dsnp|jhs|hmax|zee5|sliv|"
    r"x265|h\.?265|hevc|x264|h\.?264|avc|av1|vp9|10bit|8bit|hi10p|"
    r"atmos|truehd|dts[-\s]?hd|dts|ddp?[ .\-_]?(?:7\.1|5\.1|2\.0)|ddp|dd\+|eac3|ec3|ac3|aac|flac|opus|mp3|5\.1|7\.1|2\.0|"
    r"dual\s*audio|multi\s*audio|esub|msub|hcsub|uncut|unrated|extended|director'?s\s*cut|imax|proper|repack|"
    r"telugu|hindi|tamil|malayalam|kannada|english|japanese|korean|bengali|marathi|punjabi)\b",
    re.I,
)

def _v_tag_rx(pat: str):
    return re.compile(r"(?<![^\s\[(_\-.,])(" + pat + r")(?=[\s\[()\]_.\-,]|$)", re.I)


_V_LANG_DEFS = [
    ("Telugu", "🇮🇳", r"telugu|tel"), ("Hindi", "🇮🇳", r"hindi|hin"),
    ("Tamil", "🇮🇳", r"tamil|tam"), ("Malayalam", "🇮🇳", r"malayalam|mal"),
    ("Kannada", "🇮🇳", r"kannada|kan"), ("Bengali", "🇧🇩", r"bengali|ben(?![ .\-_]?the[ .\-_]?men)"),
    ("Marathi", "🇮🇳", r"marathi|mar"), ("Gujarati", "🇮🇳", r"gujarati|guj"),
    ("Punjabi", "🇵🇰", r"punjabi|pan"), ("English", "🇬🇧", r"english|eng"),
    ("Japanese", "🇯🇵", r"japanese|jap|jpn"), ("Korean", "🇰🇷", r"korean|kor"),
    ("Chinese", "🇨🇳", r"chinese|chi"), ("Spanish", "🇪🇸", r"spanish|spa|esp"),
    ("French", "🇫🇷", r"french|fra|truefrench"), ("German", "🇩🇪", r"german|ger|deu"),
    ("Italian", "🇮🇹", r"italian|ita"), ("Russian", "🇷🇺", r"russian|rus"),
    ("Portuguese", "🇵🇹", r"portuguese|por"), ("Arabic", "🇸🇦", r"arabic|ara"),
    ("Thai", "🇹🇭", r"thai|tha"), ("Indonesian", "🇮🇩", r"indonesian|ind"),
    ("Turkish", "🇹🇷", r"turkish|tur"), ("Dual Audio", "🔊", r"dual[ .\-_]?(?:audio|lang)"),
    ("Multi", "🌎", r"multi(?:[ .\-_]?audio)?"),
]
_V_LANG_RX = [(name, emo, _v_tag_rx(pat + r"(?![ .\-_]?sub(?:title)?s?)")) for name, emo, pat in _V_LANG_DEFS]
_V_LANG_EMOJI_MAP = {name: emo for name, emo, _ in _V_LANG_DEFS}

_V_VISUAL_TAGS = [
    ("DV", _v_tag_rx(r"do?(?:lby)?[ .\-_]?vi?(?:sion)?|dv")),
    ("HDR10+", _v_tag_rx(r"hdr[ .\-_]?10[ .\-_]?(?:p(?:lus)?|[+])")),
    ("HDR10", _v_tag_rx(r"hdr[ .\-_]?10(?![ .\-_]?(?:\+|p(?:lus)?|bit|hi))")),
    ("HDR", _v_tag_rx(r"hdr(?![ .\-_]?(?:10(?![ .\-_]?(?:bit|hi))|\+|p(?:lus)?))")),
    ("HLG", _v_tag_rx(r"hlg")),
    ("10bit", _v_tag_rx(r"10[ .\-_]?bit|hi10p?")),
    ("IMAX", _v_tag_rx(r"imax")),
    ("3D", _v_tag_rx(r"(?:bd)?(?:3|three)[ .\-_]?(?:d(?:imension)?(?:al)?)")),
    ("H-SBS", _v_tag_rx(r"h?(?:alf)?[ .\-_]?(?:sbs|side[ .\-_]?by[ .\-_]?side)")),
    ("H-OU", _v_tag_rx(r"h?(?:alf)?[ .\-_]?(?:ou|over[ .\-_]?under)")),
]
_V_AUDIO_TAGS = [
    ("Atmos", _v_tag_rx(r"atmos|ddpa\d?")),
    ("TrueHD", _v_tag_rx(r"true[ .\-_]?hd")),
    ("DTS:X", _v_tag_rx(r"dts[ .\-:_]?x")),
    ("DTS-HD MA", _v_tag_rx(r"dts[ .\-_]?hd[ .\-_]?ma")),
    ("DTS-HD", _v_tag_rx(r"dts[ .\-_]?hd(?![ .\-_]?ma)")),
    ("DTS", _v_tag_rx(r"dts(?![ .\-:_]?(?:x|hd))")),
    ("DD+", _v_tag_rx(r"dd\+|ddp(?:a?\d?)?|e[ .\-_]?ac[ .\-_]?3|dolby[ .\-_]?digital[ .\-_]?plus")),
    ("DD", _v_tag_rx(r"(?<!e)(?<!e[ .\-_])ac[ .\-_]?3|dd[ .\-_]?(?:5\.1|2\.0)")),
    ("FLAC", _v_tag_rx(r"flac")),
    ("Opus", _v_tag_rx(r"opus")),
    ("AAC", _v_tag_rx(r"q?aac(?:[ .\-_]?2)?")),
    ("PCM", _v_tag_rx(r"l?pcm")),
]
_V_CHANNELS_TAGS = [
    ("7.1", _v_tag_rx(r"(?:ddp?|ac3)?7[ .\-_]?1(?:ch)?")),
    ("6.1", _v_tag_rx(r"(?:ddp?|ac3)?6[ .\-_]?1(?:ch)?")),
    ("5.1", _v_tag_rx(r"(?:ddp?|ac3)?5[ .\-_]?1(?:ch)?")),
    ("2.0", _v_tag_rx(r"(?:ddp?|ac3)?2[ .\-_]?0(?:ch)?")),
]
_V_EDITIONS_TAGS = [
    ("Extended", _v_tag_rx(r"extended(?:[ .\-_]?(?:cut|edition))?")),
    ("Director's Cut", _v_tag_rx(r"director'?s?[ .\-_]?cut")),
    ("IMAX", _v_tag_rx(r"imax(?:[ .\-_]?edition)?")),
    ("Remastered", _v_tag_rx(r"remaster(?:ed)?")),
    ("Uncut", _v_tag_rx(r"uncut")),
    ("Unrated", _v_tag_rx(r"unrated")),
]
_V_NETWORK_TAGS = [
    ("Netflix", _v_tag_rx(r"nf|netflix")), ("Prime Video", _v_tag_rx(r"amzn|amazon|prime[ .\-_]?video")),
    ("Hotstar", _v_tag_rx(r"jhs|hs|hotstar|jiohotstar|dsnp|disney\+?")),
    ("Apple TV", _v_tag_rx(r"atvp|aptv|apple[ .\-_]?tv\+?")), ("HBO", _v_tag_rx(r"hmax|hbo")),
    ("JioCinema", _v_tag_rx(r"jc|jiocinema")), ("ZEE5", _v_tag_rx(r"zee5")),
    ("SonyLIV", _v_tag_rx(r"sonyliv|sliv")), ("Crunchyroll", _v_tag_rx(r"cr|crunchyroll")),
]


_V_STRIP_EXT_RE = re.compile(
    r"(?:\.(?:mkv|mk3d|mp4|m4v|avi|mov|webm|ts|m2ts|mts|flv|wmv|mpg|mpeg|3gp|ogv|vob|divx|xvid|rmvb|asf|f4v|iso|zip|rar|7z))+$",
    re.I,
)
# Unambiguous non-English-word TLDs safe for inline/space stripping (never eats "Jurassic.World", "Fight.Club", "Player.One", "Lost.in")
_V_STRICT_TLDS = (
    "com|org|net|info|xyz|site|vip|pw|nl|cc|biz|icu|cyou|cfd|sbs|mobi|lat|wiki|"
    "ws|sx|bz|su|ru|eu|de|online|surf|click|asia|today|buzz|lol"
)
# Broader TLD list ONLY allowed at index 0 of a single hostname before an explicit spaced delimiter ("HDHub4u.Ms - ", "Pahe.in - ")
_V_LEADING_TLDS = (
    _V_STRICT_TLDS + "|in|to|me|co|uk|tv|io|ms|fi|mx|sh|gg|la|pro|vin|band|pics|"
    "store|club|fun|top|app|dev|tech|rocks|tube|cam|hd|mkv|movies|stream|download"
)
_V_PREFIX_SEP = r"(?:\s+[-–—]+\s+|\s*[:|~•]+\s*|\s+)"
_V_LEADING_PREFIX_RES = (
    re.compile(r"^[\s._\-–—:|~•★☆🎬🎥📺🔥📥📌➡️▶]+"),
    re.compile(rf"^(?:https?://|t\.me/|www\.)\S+{_V_PREFIX_SEP}", re.I),
    re.compile(rf"^@[A-Za-z0-9_]{{2,}}{_V_PREFIX_SEP}"),
    re.compile(r"^[\[\(\{【][^\]\)\}】]{1,65}[\]\)\}】]\s*(?:[-–—:|~_]+\s*)?"),
    # Single hostname + TLD before spaced dash or : | ~ • (NEVER matches dot-separated "Rauls.S01E01...WEB-DL")
    re.compile(rf"^(?:www\.)?[A-Za-z0-9][A-Za-z0-9-]{{2,30}}\.(?:{_V_LEADING_TLDS})(?:\s+[-–—]+\s+|\s*[:|~•]+\s*)", re.I),
    # Single hostname + strict non-word TLD followed by space/underscore/dot/dash ("Site.com_Title")
    re.compile(rf"^(?:www\.)?[A-Za-z0-9][A-Za-z0-9-]{{3,30}}\.(?:{_V_STRICT_TLDS})[\s._\-–—:|~•]+", re.I),
)
_V_INLINE_DOMAIN_RE = re.compile(
    rf"(?<![A-Za-z0-9])(?:https?://\S+|t\.me/\S+|www\.[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{{2,10}}|"
    rf"[a-z0-9][a-z0-9-]{{3,30}}\.(?:{_V_STRICT_TLDS}))(?![A-Za-z0-9])",
    re.I,
)
_V_HARD_TITLE_NOISE = frozenset({
    "hindi", "tamil", "telugu", "malayalam", "kannada", "bengali", "bangla", "marathi",
    "punjabi", "gujarati", "odia", "oriya", "assamese", "bhojpuri", "dubbed", "dub",
    "dual", "audio", "multi", "org", "hq", "esub", "esubs", "msub", "msubs", "hcsub",
    "hcsubs", "subs", "subbed", "uncut", "unrated", "extended", "remastered", "proper",
    "repack", "complete", "hd", "fhd", "uhd", "4k", "cam", "hdcam", "hdts", "predvd",
    "dvdscr", "dvdrip", "dvd9", "dvd5", "dvd", "bd25", "bd50", "bdmv", "untouched",
    "iso", "zip", "bdrip", "brrip", "webrip", "webdl", "hdtv", "hdrip", "bluray",
    "remux", "aac", "ddp", "atmos", "hevc", "x264", "x265", "av1", "10bit", "8bit",
})
_V_SOFT_TITLE_NOISE = frozenset({
    "english", "korean", "japanese", "chinese", "mandarin", "cantonese", "spanish",
    "french", "german", "italian", "russian", "urdu", "turkish", "thai", "arabic",
    "portuguese", "indonesian", "full", "movie",
})
_V_YEAR_SPAN_NOISE = _V_HARD_TITLE_NOISE | _V_SOFT_TITLE_NOISE | {
    "us", "uk", "au", "nz", "ca", "in", "web", "season", "episode", "series",
}
_V_ARTICLES = frozenset({"the", "a", "an"})
_V_GENERIC_TITLE_RE = re.compile(
    r"^(?:untitled|video|video[\s._-]*ts|vts[\s._-]*\d+|disc|disk|dvd\d*|file|movie|clip|doc|document|media|download|sample|part|"
    r"ep|episode|vid|img|iso|mkv|mp4|stream|channel|telegram|s\d{1,2}e\d{1,3})[\s._-]*\d*$",
    re.I,
)
_V_CAP_PROMO_RE = re.compile(
    r"(?:join\s*@|subscribe|follow\s+us|backup\s*channel|request\s+here|powered\s+by|"
    r"uploaded\s+by|credit\s*:|share\s+and\s+support|t\.me/|https?://|^@\w+$|^#\w+)",
    re.I,
)
_V_CAP_SIZE_ONLY_RE = re.compile(r"^\s*\d+(?:[.,]\d+)?\s*(?:gb|mb|kb|tb)\b.*$", re.I)
_V_CAP_LABEL_RE = re.compile(r"^(?:title|movie|series|show|anime|name|file\s*name)\s*[:\-–—]\s*", re.I)
_V_CAP_META_SKIP_RE = re.compile(
    r"^(?:audio|language|lang|subtitle|subtitles|subs|quality|resolution|size|format|"
    r"codec|rating|imdb|genre|genres|cast|director|plot|synopsis|story|duration|runtime)\s*[:\-–—]",
    re.I,
)


def _v_strip_leading_prefixes(text: str) -> str:
    out = (text or "").strip()
    for _ in range(5):
        before = out
        for rx in _V_LEADING_PREFIX_RES:
            m = rx.match(out)
            if not m:
                continue
            stripped = out[m.end():].strip()
            # Protect bracketed real titles like "[REC] 2007 BluRay"
            tok = m.group(0).strip()
            if tok[:1] in "[({【" and re.match(r"^(?:(?:19|20)\d{2}|\d{3,4}p|bluray|web|hdtv|hdrip)\b", stripped, re.I):
                continue
            if stripped and re.search(r"[A-Za-z0-9]{2,}", stripped):
                out = stripped
        if out == before:
            break
    return out


def _v_strip_trailing_title_noise(title: str) -> str:
    words = (title or "").split()
    stripped = False
    while len(words) > 1:
        last = re.sub(r"\W", "", words[-1].lower())
        if not (last in _V_HARD_TITLE_NOISE or (stripped and last in _V_SOFT_TITLE_NOISE)):
            break
        rest = words[:-1]
        if all(w.lower() in _V_ARTICLES for w in rest):
            break
        words, stripped = rest, True
    return " ".join(words) if words else (title or "")


def _v_extract_caption_candidate(caption: str) -> str:
    if not caption or not caption.strip():
        return ""
    clean_lines = []
    explicit_title = ""
    extra_year = None
    extra_se = None
    for raw_ln in caption.splitlines():
        ln = re.sub(r"^[\s•★☆🎬🎥📺🔥📥📌➡️▶\-–—]+", "", raw_ln).strip()
        if not ln:
            continue
        if _V_CAP_PROMO_RE.search(ln) or _V_CAP_SIZE_ONLY_RE.match(ln):
            continue
        if not extra_year:
            ym = re.search(r"\b(?:year|released?)\s*[:\-–—]?\s*((?:19|20)\d{2})\b", ln, re.I)
            if ym:
                extra_year = ym.group(1)
                if re.match(r"^(?:year|released?)\b", ln, re.I):
                    continue
        if not extra_se:
            sem = re.search(r"\b(S\d{1,2}[._\s-]*E\d{1,3}(?:\s*[-–—]\s*E?\d{1,3})?)\b", ln, re.I)
            if sem:
                extra_se = sem.group(1)
            else:
                sm = re.search(r"\bseason\s*0*(\d{1,2})\b.*\b(?:ep|episode)\s*0*(\d{1,3})\b", ln, re.I)
                if sm:
                    extra_se = f"S{int(sm.group(1)):02d}E{int(sm.group(2)):02d}"
        if _V_CAP_LABEL_RE.match(ln):
            val = _V_CAP_LABEL_RE.sub("", ln).strip()
            if val and not explicit_title and re.search(r"[A-Za-z0-9]{2,}", val):
                explicit_title = val
            continue
        if _V_CAP_META_SKIP_RE.match(ln):
            continue
        if re.search(r"[A-Za-z0-9]{2,}", ln):
            clean_lines.append(ln)

    base = explicit_title or (clean_lines[0] if clean_lines else "")
    if not base:
        return ""
    # Pick up bare year on line 2/3 (e.g. Line 1: "Movie Name", Line 2: "2008 1080p Bluray")
    if not extra_year and not _RE_YEAR.search(base):
        for nxt in clean_lines[1:3]:
            ym2 = _RE_YEAR.search(nxt)
            if ym2:
                extra_year = ym2.group(1)
                break
    if extra_year and extra_year not in base:
        base = f"{base} {extra_year}"
    if extra_se and not re.search(r"\bS\d{1,2}[._\s-]*E\d{1,3}\b", base, re.I):
        base = f"{base} {extra_se}"
    return base.strip()


def _v_score_parsed_candidate(parsed: dict, raw_source: str, is_caption: bool = False) -> int:
    title = (parsed.get("clean_title") or "").strip()
    if not title or _V_GENERIC_TITLE_RE.match(title) or len(re.findall(r"[A-Za-z0-9]", title)) < 2:
        return -100
    score = 20
    if parsed.get("year"):
        score += 20
    if parsed.get("season") is not None or parsed.get("episode") is not None:
        score += 25
    if len(title.split()) >= 2:
        score += 8
    raw_s = (raw_source or "").strip()
    # Penalize truncated filenames like "SSRmovies.COM - The Curious Case Of Benjamin..."
    if raw_s.endswith("...") or raw_s.endswith("…") or re.search(r"\.\.\.\s*(?:\.[a-z0-9]{2,4})?$", raw_s, re.I):
        score -= 40
    if not is_caption:
        score += 5
    return score


def _video_parse_release_info(file_name: str, caption: str = "", source_category: str = "auto", width: int = 0, height: int = 0):
    raw_name = _v_decode_percent(file_name or "").strip()
    sp_info = _v_parse_split_info(raw_name, "")
    if sp_info:
        raw_name = sp_info[2]
    stem = _V_STRIP_EXT_RE.sub("", raw_name)
    combined = f"{stem} {caption or ''}"

    # Detect standalone segmented parts (.part001.mkv, CD1.mkv, or "Part 01" in caption) — NEVER byte-stitched!
    seg_m = _V_SEGMENT_PART_RE.search(raw_name) or _V_SEGMENT_PART_RE.search(caption or "")
    segment_part = int(seg_m.group(1)) if seg_m else None

    # Iteratively strip leading @handles, site domains (any TLD), [Group] tags, and part001 markers
    clean = _v_strip_leading_prefixes(stem)
    clean = re.sub(r"@\w+", " ", clean)
    clean = _V_INLINE_DOMAIN_RE.sub(" ", clean)
    clean = _v_strip_leading_prefixes(clean)
    clean = re.sub(r"[_]+", " ", clean)
    clean = re.sub(r"(?<=[A-Za-z])\.(?=(?:19|20)\d{2}\b|\d{3,4}p\b)", " ", clean, flags=re.I)
    clean = re.sub(r"\.(?!\d)", " ", clean)

    cat = (source_category or "auto").lower()
    # Combined multi-episode range (E01-E04), Specials (OVA/SP), or single S/E detection
    season, episode, episode_end = None, None, None
    has_explicit_ep = False
    abs_episode = None
    cut_pos = len(clean)

    comb = _v_parse_combined_episodes(clean)
    if comb:
        season, episode, episode_end = comb["season"], comb["start"], comb["end"]
        has_explicit_ep = True
        cm = _V_COMBINED_EP_RE.search(clean)
        if cm:
            cut_pos = min(cut_pos, cm.start())
        sm = _V_COMBINED_SEASON_RE.search(clean[:cut_pos])
        if sm:
            cut_pos = min(cut_pos, sm.start())
    else:
        for pat in _RE_SE_PATTERNS:
            m = pat.search(clean)
            if m:
                season, episode = int(m.group(1)), int(m.group(2))
                has_explicit_ep = True
                cut_pos = min(cut_pos, m.start())
                break
        if episode is None:
            spm = _RE_SPECIAL_EP_RE.search(clean)
            if spm and spm.start() > 1:
                season, episode = 0, int(spm.group(1))
                has_explicit_ep = True
                cut_pos = min(cut_pos, spm.start())
        if episode is None:
            for pat in _RE_EP_ONLY_PATTERNS:
                m = pat.search(clean)
                if m:
                    ep_num = int(m.group(1))
                    if not (1930 <= ep_num <= 2035) and ep_num not in (360, 480, 576, 720, 1080, 1440, 2160):
                        episode = ep_num
                        has_explicit_ep = True
                        sm = _RE_SEASON_ONLY.search(clean[:m.start()])
                        if sm:
                            season = int(next(g for g in sm.groups() if g is not None))
                            cut_pos = min(cut_pos, sm.start())
                        else:
                            season = 1
                            if ep_num >= 13:
                                abs_episode = ep_num
                        cut_pos = min(cut_pos, m.start())
                        break
        if episode is None and cat in ("series", "anime", "asian_drama"):
            bm_ep = _RE_BARE_DRAMA_EP_RE.search(clean)
            if bm_ep and bm_ep.start() > 2:
                ep_num = int(bm_ep.group(1))
                if 1 <= ep_num <= 999 and not (1930 <= ep_num <= 2035) and ep_num not in (360, 480, 576, 720, 1080, 1440, 2160):
                    # Ensure it's not "Part 2" or "CD 1"
                    prev_tok = clean[:bm_ep.start()].strip().split()[-1].lower() if clean[:bm_ep.start()].strip() else ""
                    if prev_tok not in ("part", "cd", "disc", "disk", "season", "vol", "volume", "reply"):
                        episode = ep_num
                        has_explicit_ep = True
                        sm = _RE_SEASON_ONLY.search(clean[:bm_ep.start()])
                        season = int(next(g for g in sm.groups() if g is not None)) if sm else 1
                        cut_pos = min(cut_pos, sm.start() if sm else bm_ep.start())
        if season is None and episode is None:
            sm_pack = _RE_SEASON_PACK_ONLY.search(clean)
            if sm_pack and sm_pack.start() > 1:
                season = int(next(g for g in sm_pack.groups() if g is not None))
                cut_pos = min(cut_pos, sm_pack.start())

    # Preserve Part 2 / Cour 2 for episodic shows; only treat Part 1/CD1 as movie segment_part when non-episodic
    if has_explicit_ep or season is not None:
        segment_part = None
        cm_part = _RE_COUR_PART_RE.search(clean[:cut_pos])
        if cm_part and cm_part.start() > 1:
            cut_pos = min(cut_pos, cm_part.start())
    else:
        clean_seg = _V_SEGMENT_PART_RE.sub(" ", clean[:cut_pos])
        clean = clean_seg + clean[cut_pos:]
        cut_pos = len(clean_seg)

    se_cut_pos = cut_pos
    year = None
    year_title_alt = None
    year_matches = [m for m in _RE_YEAR.finditer(clean) if m.start() > 0]
    if year_matches:
        ym = year_matches[-1]
        cand_year = int(ym.group(1))
        fold_year_into_title = False
        if (season is not None or episode is not None) and ym.end() < se_cut_pos:
            between_toks = [t for t in re.split(r"[\s._\-–—]+", clean[ym.end():se_cut_pos]) if t]
            if between_toks and any(
                re.match(r"^[A-Za-z][A-Za-z'&]*$", t) and t.lower() not in _V_YEAR_SPAN_NOISE
                for t in between_toks
            ):
                fold_year_into_title = True
        if not fold_year_into_title:
            year = cand_year
            pre_y = re.sub(r"[\s._\-–—:|~]+$", "", clean[:ym.start()]).strip()
            if pre_y and len(pre_y.split()) <= 2:
                # Keep "Reply 1988" / "Blade Runner 2049" as fallback query if stripping year fails
                year_title_alt = f"{pre_y} {cand_year}"
            cut_pos = min(cut_pos, ym.start())

    noise_rx = _RE_NOISE_CUT if cut_pos == len(clean) else _RE_TECH_CUT
    nm = noise_rx.search(clean[:cut_pos])
    if nm and nm.start() > 1:
        cut_pos = min(cut_pos, nm.start())
    bm = _RE_BARE_RES.search(clean[:cut_pos])
    if bm and bm.start() > 1:
        cut_pos = min(cut_pos, bm.start())

    title_part = clean[:cut_pos]
    title_part = re.sub(r"\[[^\]]*\]|\([^)]*\)|【[^】]*】", " ", title_part)
    title_part = _RE_ORDINAL_SEASON_RE.sub(" ", title_part)
    title_part = re.sub(r"[\s._\-–—:|~]+$", "", title_part)
    title_part = re.sub(r"^[\s._\-–—:|~]+", "", title_part)
    title_part = re.sub(r"\s+", " ", title_part).strip()
    title_part = _v_strip_trailing_title_noise(title_part)
    if not title_part:
        title_part = re.sub(r"[._]+", " ", stem).strip()[:80] or "Untitled"

    # Cross-category smart initial classification (explicit episode markers override a 'movie' lock)
    if cat == "movie" and has_explicit_ep:
        if _RE_ANIME_HINT.search(combined):
            media_type = "anime"
        elif _RE_ASIAN_DRAMA_HINT.search(combined):
            media_type = "asian_drama"
        else:
            media_type = "series"
    elif cat in ("movie", "series", "anime", "asian_drama"):
        media_type = cat
    elif _RE_ANIME_HINT.search(combined) and (has_explicit_ep or "[" in raw_name):
        media_type = "anime"
    elif _RE_ASIAN_DRAMA_HINT.search(combined) and (has_explicit_ep or season is not None):
        media_type = "asian_drama"
    elif has_explicit_ep or season is not None:
        media_type = "series"
    else:
        media_type = "movie"

    is_anime_movie = (media_type == "anime" and not has_explicit_ep and season is None)
    is_asian_movie = (media_type == "asian_drama" and not has_explicit_ep and season is None)
    if has_explicit_ep and season is None:
        season = 1

    low_c = combined.lower()
    if re.search(r"\b(2160p|216op|4k|uhd)\b", low_c) or re.search(r"(?<=\S[\s._-])2160(?=$|[\s._\-\[\(])", low_c) or height >= 1800 or width >= 3400:
        resolution = "2160p"
    elif re.search(r"\b(1440p|2k)\b", low_c) or re.search(r"(?<=\S[\s._-])1440(?=$|[\s._\-\[\(])", low_c) or height >= 1300:
        resolution = "1440p"
    elif re.search(r"\b(1080p|1o8op|bd50|bd25|bdmv)\b", low_c) or re.search(r"(?<=\S[\s._-])1080(?=$|[\s._\-\[\(])", low_c) or height >= 900 or width >= 1700:
        resolution = "1080p"
    elif re.search(r"\b(720p|72op)\b", low_c) or re.search(r"(?<=\S[\s._-])720(?=$|[\s._\-\[\(])", low_c) or height >= 600 or width >= 1100:
        resolution = "720p"
    elif re.search(r"\b(480p|576p|dvd9|dvd5)\b", low_c) or re.search(r"(?<=\S[\s._-])(?:480|576)(?=$|[\s._\-\[\(])", low_c) or height >= 400:
        resolution = "480p"
    elif re.search(r"\b360p\b", low_c) or re.search(r"(?<=\S[\s._-])360(?=$|[\s._\-\[\(])", low_c) or height >= 300:
        resolution = "360p"
    else:
        resolution = "SD"

    visual_tags = [tag for tag, rx in _V_VISUAL_TAGS if rx.search(combined)]
    if "HDR10+" in visual_tags and "HDR10" in visual_tags:
        visual_tags.remove("HDR10")
    if ("HDR10+" in visual_tags or "HDR10" in visual_tags) and "HDR" in visual_tags:
        visual_tags.remove("HDR")
    hdr = " + ".join([t for t in visual_tags if t in ("DV", "HDR10+", "HDR10", "HDR", "HLG")]) or None

    if re.search(r"\bav1\b", low_c):
        vcodec = "AV1"
    elif re.search(r"\b(hevc|x265|h\.?265)\b", low_c):
        vcodec = "HEVC (x265)"
    elif re.search(r"\b(x264|h\.?264|avc)\b", low_c):
        vcodec = "AVC (x264)"
    elif re.search(r"\bvp9\b", low_c):
        vcodec = "VP9"
    else:
        vcodec = None

    audio_tags = [tag for tag, rx in _V_AUDIO_TAGS if rx.search(combined)]
    channels = [tag for tag, rx in _V_CHANNELS_TAGS if rx.search(combined)]
    audio = " ".join(audio_tags[:2] + channels[:1]) if audio_tags else (channels[0] if channels else None)

    if re.search(r"\bremux\b", low_c):
        rip = "BluRay REMUX"
    elif re.search(r"\b(bluray|blu[-\s]?ray|bdrip|brrip)\b", low_c):
        rip = "BluRay"
    elif re.search(r"\bweb[-\s]?dl\b", low_c):
        rip = "WEB-DL"
    elif re.search(r"\bwebrip\b", low_c):
        rip = "WEBRip"
    elif re.search(r"\bhdrip\b", low_c):
        rip = "HDRip"
    elif re.search(r"\bdvd9\b", low_c):
        rip = "DVD9"
    elif re.search(r"\bdvd5\b", low_c):
        rip = "DVD5"
    elif re.search(r"\bdvdrip\b", low_c):
        rip = "DVDRip"
    elif re.search(r"\bhdtv\b", low_c):
        rip = "HDTV"
    else:
        rip = None

    editions = [tag for tag, rx in _V_EDITIONS_TAGS if rx.search(combined)]
    network = next((tag for tag, rx in _V_NETWORK_TAGS if rx.search(combined)), None)
    langs = [name for name, _, rx in _V_LANG_RX if rx.search(combined)]
    subbed = bool(re.search(r"\b(esubs?|msubs?|hcsubs?|subbed)\b", low_c))

    return {
        "clean_title": title_part,
        "year": year,
        "year_title_alt": year_title_alt,
        "media_type": media_type,
        "is_anime_movie": is_anime_movie,
        "is_asian_movie": is_asian_movie,
        "has_explicit_ep": has_explicit_ep,
        "abs_episode": abs_episode,
        "season": season,
        "episode": episode,
        "episode_end": episode_end,
        "segment_part": segment_part,
        "resolution": resolution,
        "hdr": hdr,
        "visual_tags": visual_tags,
        "vcodec": vcodec,
        "audio": audio,
        "audio_tags": audio_tags,
        "audio_channels": channels,
        "rip": rip,
        "editions": editions,
        "network": network,
        "subbed": subbed,
        "languages": langs,
    }

def _video_quality_rank(item: dict) -> int:
    res_score = {"2160p": 5000, "1440p": 4000, "1080p": 3000, "720p": 2000, "480p": 1000, "360p": 750, "SD": 500}.get(item.get("resolution") or "SD", 500)
    rip_score = {"BluRay REMUX": 400, "REMUX": 400, "BluRay": 300, "WEB-DL": 250, "WEBRip": 200, "HDRip": 150}.get(item.get("rip") or "", 0)
    hdr_score = 120 if item.get("hdr") else 0
    return res_score + rip_score + hdr_score


def _v_refine_media_type(item: dict, source_category: str = "auto") -> dict:
    """
    Evidence-driven cross-checking classifier for ALL channel modes (auto, movie, series, anime, asian_drama).
    Corrects misfiled content (e.g., Series in Movies channel, non-Anime in Anime channel, Asian Movie in Drama channel).
    """
    cat = (source_category or "auto").lower()
    fb_type = (item.get("resolved_media_type") or "").lower()
    if fb_type in ("movie", "series", "anime", "asian_drama"):
        item["media_type"] = fb_type
        if item.get("resolved_is_anime_movie"):
            item["is_anime_movie"] = True
        else:
            item.pop("is_anime_movie", None)
        if item.get("resolved_is_asian_movie"):
            item["is_asian_movie"] = True
        else:
            item.pop("is_asian_movie", None)

    mtype = (item.get("media_type") or "movie").lower()
    olang = (item.get("original_language") or "").lower()
    country_l = (item.get("country") or "").lower()
    langs = {str(l).lower() for l in (item.get("languages") or [])}
    genres = {str(g).lower() for g in (item.get("genres") or [])}
    fname = str(item.get("fileName") or "")
    has_ep = bool(item.get("episode") is not None or item.get("season") is not None)
    is_matched = bool(item.get("matched"))

    is_animation = ("animation" in genres) or ("anime" in genres)
    is_east_asian_origin = (
        olang in _V_EAST_ASIAN_LANGS
        or any(c in country_l for c in _V_EAST_ASIAN_COUNTRIES)
    )
    has_anime_ids = bool(item.get("anilist_id") or item.get("kitsu_id") or item.get("mal_id"))
    has_mdl = bool(item.get("mdl_slug"))

    # 1. Strong Anime signal -> classify as Anime (Series or Movie)
    if has_anime_ids or (is_animation and (is_east_asian_origin or bool(langs & {"japanese", "chinese", "korean"}))):
        item["media_type"] = "anime"
        item.pop("is_asian_movie", None)
        if not has_ep:
            item["is_anime_movie"] = True
        else:
            item.pop("is_anime_movie", None)
        return item

    # 2. Non-Anime accidentally placed in an 'anime' channel -> reclassify cleanly
    if mtype == "anime" and is_matched and not has_anime_ids and not is_animation:
        item.pop("is_anime_movie", None)
        if is_east_asian_origin or has_mdl:
            item["media_type"] = "asian_drama"
            if not has_ep:
                item["is_asian_movie"] = True
            else:
                item.pop("is_asian_movie", None)
        else:
            item["media_type"] = "series" if has_ep else "movie"
            item.pop("is_asian_movie", None)
        return item

    # 3. Live-action East/SE Asian content -> Asian Drama (Series or Movie)
    is_asian_signal = (
        has_mdl
        or is_east_asian_origin
        or (cat == "asian_drama" and not (is_matched and olang and olang not in _V_EAST_ASIAN_LANGS and not is_east_asian_origin))
        or (not olang and bool(langs & {"korean", "chinese", "japanese", "thai"}) and not is_animation)
        or bool(_RE_ASIAN_DRAMA_HINT.search(fname))
    )
    if not is_animation and is_asian_signal:
        item["media_type"] = "asian_drama"
        item.pop("is_anime_movie", None)
        if not has_ep:
            item["is_asian_movie"] = True
        else:
            item.pop("is_asian_movie", None)
        return item

    # 4. Non-Asian live-action accidentally placed in an 'asian_drama' channel -> reclassify cleanly
    if mtype == "asian_drama" and is_matched and not has_mdl and not is_east_asian_origin and olang and olang not in _V_EAST_ASIAN_LANGS:
        item.pop("is_asian_movie", None)
        item["media_type"] = "series" if has_ep else "movie"
        return item

    # 5. Enforce movie vs series consistency with episode markers
    if mtype == "movie" and has_ep:
        item["media_type"] = "series"
    elif mtype == "series" and not has_ep and fb_type == "movie":
        item["media_type"] = "movie"
    return item

# ------------------------------------------------------------------------------
# TMDB + AniList Metadata Resolver (MongoDB + RAM Cached)
# ------------------------------------------------------------------------------

async def _tmdb_get(path: str, params: dict = None):
    cfg = VIDEO_STATE.get("config") or {}
    key = (cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip()
    if not key:
        return None
    sess = await _video_http()
    q = dict(params or {})
    headers = {"Accept": "application/json"}
    if len(key) > 45 or key.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {key}"
    else:
        q["api_key"] = key
    url = f"https://api.themoviedb.org/3{path}"
    for attempt in range(2):
        try:
            async with sess.get(url, params=q, headers=headers) as resp:
                if resp.status == 429:
                    await asyncio.sleep(1.5)
                    continue
                if resp.status == 200:
                    return await resp.json()
                return None
        except Exception:
            if attempt == 0:
                await asyncio.sleep(0.5)
    return None


_V_FRIBB_DB_PATH = os.path.join(os.environ.get("SQLITE_CACHE_DIR", "/app/data"), "fribb_anime_map.db")
_V_FRIBB_LOCK = asyncio.Lock()
_V_FRIBB_URLS = (
    "https://cdn.jsdelivr.net/gh/Fribb/anime-lists@master/anime-list-full.json",
    "https://raw.githubusercontent.com/Fribb/anime-lists/master/anime-list-full.json",
)
_V_FRIBB_LAST_FAIL = 0.0


def _v_fribb_build_db_sync(raw_json_bytes: bytes, db_path: str) -> int:
    import sqlite3 as _sq
    data = json.loads(raw_json_bytes.decode("utf-8", errors="ignore"))
    if not isinstance(data, list) or not data:
        return 0
    os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
    tmp_path = f"{db_path}.tmp"
    if os.path.exists(tmp_path):
        os.remove(tmp_path)
    conn = _sq.connect(tmp_path, timeout=30.0)
    try:
        conn.executescript("""
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            CREATE TABLE fribb_map (
                anidb_id INTEGER,
                anilist_id INTEGER,
                mal_id INTEGER,
                kitsu_id INTEGER,
                imdb_id TEXT,
                tmdb_id INTEGER,
                tmdb_kind TEXT,
                anime_type TEXT,
                season INTEGER,
                ep_offset INTEGER
            );
        """)
        rows = []
        for entry in data:
            if not isinstance(entry, dict):
                continue
            raw_imdb = entry.get("imdb_id")
            if isinstance(raw_imdb, list):
                imdb_s = next((str(x).strip().lower() for x in raw_imdb if str(x).strip().lower().startswith("tt")), "")
            else:
                imdb_s = str(raw_imdb or "").strip().lower()
                if not imdb_s.startswith("tt"):
                    imdb_s = ""

            raw_tmdb = entry.get("themoviedb_id")
            tmdb_id, tmdb_kind = 0, ""
            if isinstance(raw_tmdb, dict):
                if raw_tmdb.get("tv"):
                    tmdb_id, tmdb_kind = int(raw_tmdb["tv"]), "tv"
                elif raw_tmdb.get("movie"):
                    mv = raw_tmdb["movie"]
                    tmdb_id = int(mv[0]) if isinstance(mv, list) and mv else (int(mv) if str(mv).isdigit() else 0)
                    tmdb_kind = "movie" if tmdb_id else ""
            elif isinstance(raw_tmdb, int) or (isinstance(raw_tmdb, str) and raw_tmdb.isdigit()):
                tmdb_id = int(raw_tmdb)
                tmdb_kind = "movie" if str(entry.get("type") or "").upper() == "MOVIE" else "tv"

            raw_s = entry.get("season")
            if isinstance(raw_s, dict):
                s_val = raw_s.get("tmdb") if raw_s.get("tmdb") is not None else raw_s.get("tvdb")
            else:
                s_val = raw_s
            s_int = int(s_val) if (s_val is not None and str(s_val).lstrip("-").isdigit()) else -1

            raw_off = entry.get("episode_offset")
            if isinstance(raw_off, dict):
                off_val = raw_off.get("tmdb") if raw_off.get("tmdb") is not None else raw_off.get("tvdb")
            else:
                off_val = raw_off
            off_int = int(off_val) if (off_val is not None and str(off_val).lstrip("-").isdigit()) else 0

            rows.append((
                int(entry.get("anidb_id") or 0),
                int(entry.get("anilist_id") or 0),
                int(entry.get("mal_id") or 0),
                int(entry.get("kitsu_id") or 0),
                imdb_s,
                tmdb_id,
                tmdb_kind,
                str(entry.get("type") or "").upper(),
                s_int,
                off_int,
            ))
        conn.executemany("INSERT INTO fribb_map VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
        conn.executescript("""
            CREATE INDEX idx_fm_al ON fribb_map(anilist_id) WHERE anilist_id > 0;
            CREATE INDEX idx_fm_mal ON fribb_map(mal_id) WHERE mal_id > 0;
            CREATE INDEX idx_fm_kit ON fribb_map(kitsu_id) WHERE kitsu_id > 0;
            CREATE INDEX idx_fm_imdb ON fribb_map(imdb_id) WHERE imdb_id != '';
            CREATE INDEX idx_fm_tmdb ON fribb_map(tmdb_id) WHERE tmdb_id > 0;
        """)
        conn.commit()
    finally:
        conn.close()
    os.replace(tmp_path, db_path)
    return len(rows)


async def _v_fribb_ensure_db() -> bool:
    global _V_FRIBB_LAST_FAIL
    if os.path.isfile(_V_FRIBB_DB_PATH) and (time.time() - os.path.getmtime(_V_FRIBB_DB_PATH)) < 7 * 86400:
        return True
    if (time.time() - _V_FRIBB_LAST_FAIL) < 1800:
        return os.path.isfile(_V_FRIBB_DB_PATH)
    async with _V_FRIBB_LOCK:
        if os.path.isfile(_V_FRIBB_DB_PATH) and (time.time() - os.path.getmtime(_V_FRIBB_DB_PATH)) < 7 * 86400:
            return True
        sess = await _video_http()
        for url in _V_FRIBB_URLS:
            try:
                async with sess.get(url, timeout=aiohttp.ClientTimeout(total=25)) as resp:
                    if resp.status != 200:
                        continue
                    raw_b = await resp.read()
                    if len(raw_b) > 200_000:
                        cnt = await asyncio.to_thread(_v_fribb_build_db_sync, raw_b, _V_FRIBB_DB_PATH)
                        if cnt > 0:
                            logger.info(f"🎌 [VideoAddon] Synced Fribb offline anime bridge ({cnt} mappings -> SQLite).")
                            return True
            except Exception as exc:
                logger.debug(f"[VideoAddon] Fribb fetch failed ({url}): {exc}")
        _V_FRIBB_LAST_FAIL = time.time()
        return os.path.isfile(_V_FRIBB_DB_PATH)


def _v_fribb_lookup_sync(anilist_id=None, mal_id=None, kitsu_id=None, imdb_id=None, tmdb_id=None, season=None):
    import sqlite3 as _sq
    if not os.path.isfile(_V_FRIBB_DB_PATH):
        return None
    conn = _sq.connect(_V_FRIBB_DB_PATH, timeout=5.0)
    conn.row_factory = _sq.Row
    try:
        row = None
        if anilist_id:
            row = conn.execute("SELECT * FROM fribb_map WHERE anilist_id = ? LIMIT 1", (int(anilist_id),)).fetchone()
        if not row and kitsu_id:
            row = conn.execute("SELECT * FROM fribb_map WHERE kitsu_id = ? LIMIT 1", (int(kitsu_id),)).fetchone()
        if not row and mal_id:
            row = conn.execute("SELECT * FROM fribb_map WHERE mal_id = ? LIMIT 1", (int(mal_id),)).fetchone()
        if not row and imdb_id:
            iid = str(imdb_id).strip().lower()
            if season is not None:
                row = conn.execute("SELECT * FROM fribb_map WHERE imdb_id = ? AND season = ? LIMIT 1", (iid, int(season))).fetchone()
            if not row:
                row = conn.execute("SELECT * FROM fribb_map WHERE imdb_id = ? ORDER BY CASE WHEN season=1 THEN 0 ELSE 1 END, season ASC LIMIT 1", (iid,)).fetchone()
        if not row and tmdb_id:
            tid = int(tmdb_id)
            if season is not None:
                row = conn.execute("SELECT * FROM fribb_map WHERE tmdb_id = ? AND season = ? LIMIT 1", (tid, int(season))).fetchone()
            if not row:
                row = conn.execute("SELECT * FROM fribb_map WHERE tmdb_id = ? ORDER BY CASE WHEN season=1 THEN 0 ELSE 1 END, season ASC LIMIT 1", (tid,)).fetchone()
        return dict(row) if row else None
    except Exception:
        return None
    finally:
        conn.close()


async def _v_fribb_lookup(anilist_id=None, mal_id=None, kitsu_id=None, imdb_id=None, tmdb_id=None, season=None):
    if not await _v_fribb_ensure_db():
        return None
    return await asyncio.to_thread(_v_fribb_lookup_sync, anilist_id, mal_id, kitsu_id, imdb_id, tmdb_id, season)


async def _v_map_abs_episode_via_cinemeta(imdb_id: str, abs_ep: int):
    """Converts absolute anime episode (e.g. One Piece 1122) -> (season, episode) via Cinemeta episode list."""
    if not imdb_id or not str(imdb_id).startswith("tt") or not abs_ep or int(abs_ep) <= 0:
        return None, None
    det = await _cinemeta_detail(str(imdb_id).lower(), is_movie=False)
    videos = (det or {}).get("videos") or []
    if not videos:
        return None, None
    scounts = {}
    for v in videos:
        try:
            sn, en = int(v.get("season")), int(v.get("episode"))
            if sn > 0 and en > 0:
                scounts[sn] = max(scounts.get(sn, 0), en)
        except (TypeError, ValueError):
            continue
    if not scounts:
        return None, None
    rem = int(abs_ep)
    for sn in sorted(scounts.keys()):
        cnt = scounts[sn]
        if rem <= cnt:
            return sn, rem
        rem -= cnt
    return None, None


async def _anilist_search(title: str, year=None, is_movie: bool = False, season=None):
    sess = await _video_http()
    gql = """
    query ($search: String, $formatIn: [MediaFormat]) {
      Page(page: 1, perPage: 6) {
        media(search: $search, type: ANIME, format_in: $formatIn, sort: [SEARCH_MATCH, POPULARITY_DESC]) {
          id
          idMal
          title { romaji english native }
          synonyms
          description(asHtml: false)
          seasonYear
          averageScore
          genres
          episodes
          format
          coverImage { extraLarge large }
          bannerImage
        }
      }
    }
    """
    formats = ["MOVIE"] if is_movie else ["TV", "TV_SHORT", "OVA", "ONA", "SPECIAL"]
    q_search = f"{title} Season {int(season)}" if (not is_movie and season and int(season) > 1) else title
    try:
        async with sess.post(
            "https://graphql.anilist.co",
            json={"query": gql, "variables": {"search": q_search, "formatIn": formats}},
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        ) as resp:
            if resp.status == 429:
                await asyncio.sleep(1.5)
                return None
            if resp.status != 200:
                return None
            data = await resp.json()
            items = ((data.get("data") or {}).get("Page") or {}).get("media") or []
            if not items:
                return None
            best, best_sc = None, 0.0
            for m in items:
                titles = m.get("title") or {}
                primary = titles.get("english") or titles.get("romaji") or titles.get("native") or ""
                aliases = [titles.get("romaji"), titles.get("native")] + list(m.get("synonyms") or [])
                sc = _v_score_candidate_aliases(
                    title, year, primary, int(m.get("seasonYear") or 0),
                    aliases=aliases, year_reliable=is_movie, year_lower_bound=not is_movie,
                )
                if sc > best_sc:
                    best_sc, best = sc, m
            if not best or best_sc < 0.55:
                return None
            titles = best.get("title") or {}
            best_title = titles.get("english") or titles.get("romaji") or titles.get("native") or title
            desc = re.sub(r"<[^>]+>", "", str(best.get("description") or "")).strip()[:600]
            score = best.get("averageScore")
            return {
                "anilist_id": best.get("id"),
                "mal_id": best.get("idMal"),
                "title": best_title,
                "alt_title": titles.get("romaji"),
                "year": best.get("seasonYear") or year,
                "poster": (best.get("coverImage") or {}).get("extraLarge") or (best.get("coverImage") or {}).get("large"),
                "background": best.get("bannerImage"),
                "description": desc,
                "genres": list(best.get("genres") or [])[:6],
                "rating": f"{score / 10:.1f}" if score else None,
            }
    except Exception:
        return None

_V_TMDB_THRESHOLD = 0.55
_V_CINEMETA_THRESHOLD = 0.60
_V_STRONG_MATCH = 0.92
_V_EXACT_NAME = 0.92
_V_QUALIFIER_WEIGHT = 0.99
_V_ALT_TITLE_LOOKUPS = 5
_V_NEW_EPISODE_MARGIN = 2
_V_QUALIFIER_RE = re.compile(r"\s*\((?:(?:19|20)\d{2}|[A-Za-z]{2,3})\)\s*$")
_V_INDIAN_ISO1 = frozenset({"hi", "ta", "te", "ml", "kn", "bn", "mr", "pa", "gu", "or", "as"})
_V_INDIAN_LANG_NAMES = frozenset({"hindi", "tamil", "telugu", "malayalam", "kannada", "bengali", "marathi", "punjabi", "gujarati"})
_V_INDIAN_NETWORKS = frozenset({"Hotstar", "JioCinema", "ZEE5", "SonyLIV"})
_V_TMDB_ALT_CACHE = _VideoLRU(150 if _V_LOW_RAM else 300)
_V_CINEMETA_META_CACHE = _VideoLRU(150 if _V_LOW_RAM else 300)
_V_TVMAZE_CACHE = _VideoLRU(150 if _V_LOW_RAM else 300)
_V_LANG_NAME_TO_ISO1 = {
    "english": "en", "hindi": "hi", "telugu": "te", "tamil": "ta",
    "malayalam": "ml", "kannada": "kn", "bengali": "bn", "marathi": "mr",
    "gujarati": "gu", "punjabi": "pa", "urdu": "ur", "japanese": "ja",
    "korean": "ko", "chinese": "zh", "mandarin": "zh", "cantonese": "zh",
    "thai": "th", "spanish": "es", "french": "fr", "german": "de",
    "italian": "it", "portuguese": "pt", "russian": "ru", "arabic": "ar",
    "turkish": "tr", "indonesian": "id", "vietnamese": "vi", "tagalog": "tl",
}


async def _tvmaze_get(path: str, params=None):
    sess = await _video_http()
    url = f"https://api.tvmaze.com{path}"
    for attempt in range(2):
        try:
            async with sess.get(url, params=params, timeout=aiohttp.ClientTimeout(total=8)) as resp:
                if resp.status == 429 and attempt == 0:
                    await asyncio.sleep(2.0)
                    continue
                if resp.status != 200:
                    return None
                return await resp.json()
        except Exception:
            if attempt == 0:
                await asyncio.sleep(0.4)
    return None


async def _tvmaze_show_embedded(show_id: int):
    ck = f"show:{int(show_id)}"
    cached = _V_TVMAZE_CACHE.get(ck)
    if cached is not None:
        return cached
    data = await _tvmaze_get(f"/shows/{int(show_id)}", params=[("embed[]", "akas"), ("embed[]", "episodes")])
    if data:
        _V_TVMAZE_CACHE.set(ck, data)
    return data


async def _tvmaze_search(title: str, year=None, hints=None, season=None, episode=None):
    """Zero-key TV fallback with AKAs, IMDb IDs, language/country hints, and episode verification."""
    hits = await _tvmaze_get("/search/shows", params={"q": title})
    if not isinstance(hits, list) or not hits:
        return None

    cands = []
    for h in hits[:10]:
        show = (h or {}).get("show") or {}
        sid = show.get("id")
        if not sid:
            continue
        r_title = str(show.get("name") or "").strip()
        r_year = _v_year_from_str(show.get("premiered") or "")
        lang_name = str(show.get("language") or "").strip().lower()
        lang_iso = _V_LANG_NAME_TO_ISO1.get(lang_name, "")
        country_obj = (show.get("network") or {}).get("country") or (show.get("webChannel") or {}).get("country") or {}
        ccode = str(country_obj.get("code") or "").strip().upper()
        countries = [ccode] if ccode else []
        sc = _v_score_candidate(title, year, r_title, r_year, year_reliable=False, year_lower_bound=True)
        ns = _v_title_similarity(title, r_title)
        cands.append({
            "id": sid, "title": r_title, "year": r_year or None,
            "lang": lang_iso, "countries": countries,
            "indian": _v_is_indian_meta(lang_iso, countries),
            "score": sc, "name_score": ns, "show": show, "detail": None,
        })

    if not cands:
        return None

    # Fetch embedded AKAs + episodes for top candidates when primary score isn't already a strong match
    top_n = 3 if max((c["score"] for c in cands), default=0.0) < _V_STRONG_MATCH else 1
    for c in sorted(cands, key=lambda x: x["score"], reverse=True)[:top_n]:
        det = await _tvmaze_show_embedded(c["id"])
        if not det:
            continue
        c["detail"] = det
        akas = [
            str(a.get("name") or "").strip()
            for a in ((det.get("_embedded") or {}).get("akas") or [])
            if isinstance(a, dict) and a.get("name")
        ]
        if akas:
            c["score"] = max(
                c["score"],
                _v_score_candidate_aliases(title, year, c["title"], c["year"] or 0, aliases=akas, year_reliable=False, year_lower_bound=True),
            )
            c["name_score"] = max(c["name_score"], _v_alias_similarity(title, c["title"], akas))
        if c["score"] >= _V_STRONG_MATCH and season is None:
            break

    cands.sort(key=lambda x: x["score"], reverse=True)
    ordered = _v_order_candidates(cands, year=year, hints=hints, threshold=_V_CINEMETA_THRESHOLD)
    if not ordered:
        return None

    chosen_cand, chosen_det, ep_missing = ordered[0], None, False
    check_limit = 3 if (season is not None and episode is not None) else 1
    first_pair = None
    for cand in ordered[:check_limit]:
        det = cand.get("detail") or await _tvmaze_show_embedded(cand["id"]) or cand["show"]
        if first_pair is None:
            first_pair = (cand, det)
        if season is None or episode is None:
            chosen_cand, chosen_det, ep_missing = cand, det, False
            break
        scounts = {}
        for ep in ((det.get("_embedded") or {}).get("episodes") or []):
            try:
                sn, en = int(ep.get("season")), int(ep.get("number"))
                if sn >= 0 and en > 0:
                    scounts[sn] = max(scounts.get(sn, 0), en)
            except (TypeError, ValueError):
                continue
        if _v_episode_status(scounts, season, episode) != "missing":
            chosen_cand, chosen_det, ep_missing = cand, det, False
            break
    else:
        chosen_cand, chosen_det = first_pair
        ep_missing = True

    show = chosen_det or chosen_cand["show"]
    imdb_raw = str(((show.get("externals") or {}).get("imdb")) or "").strip().lower()
    imdb_id = imdb_raw if imdb_raw.startswith("tt") else None
    img = show.get("image") or {}
    rating_avg = (show.get("rating") or {}).get("average")
    desc = re.sub(r"<[^>]+>", "", str(show.get("summary") or "")).strip()[:600] or None
    return {
        "meta": {
            "imdb_id": imdb_id,
            "title": show.get("name") or chosen_cand["title"] or title,
            "year": _v_year_from_str(show.get("premiered") or "") or chosen_cand["year"] or year,
            "original_language": chosen_cand["lang"] or None,
            "poster": img.get("original") or img.get("medium") or None,
            "description": desc,
            "genres": list(show.get("genres") or [])[:6] or None,
            "rating": f"{float(rating_avg):.1f}" if rating_avg else None,
        },
        "name_score": chosen_cand["name_score"],
        "score": chosen_cand["score"],
        "ep_missing": ep_missing,
        "indian": chosen_cand["indian"],
    }

def _v_fold_accents(text: str) -> str:
    if not text or not all(ord(c) < 0x250 or unicodedata.combining(c) for c in text):
        return text
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


def _v_normalize_title(title: str) -> str:
    if not title:
        return ""
    t = _v_fold_accents(str(title)).lower().strip()
    t = re.sub(r"^\b(?:the|a|an)\b\s+", "", t)
    t = re.sub(r"[^\w\s]", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def _v_fuzzy_ratio(a: str, b: str) -> float:
    if not a or not b:
        return 0.0
    if _v_rfuzz is not None:
        try:
            set_ratio = _v_rfuzz.token_set_ratio(a, b) / 100.0
            sort_ratio = _v_rfuzz.token_sort_ratio(a, b) / 100.0
            at, bt = a.split(), b.split()
            cov = min(len(at), len(bt)) / max(len(at), len(bt)) if at and bt else 0.0
            return max(sort_ratio, set_ratio * cov)
        except Exception:
            pass
    at, bt = a.split(), b.split()
    if not at or not bt:
        return SequenceMatcher(None, a, b).ratio()
    sort_ratio = SequenceMatcher(None, " ".join(sorted(at)), " ".join(sorted(bt))).ratio()
    inter = sorted(set(at) & set(bt))
    if inter:
        inter_s = " ".join(inter)
        c1 = f"{inter_s} {' '.join(sorted(set(at) - set(inter)))}".strip()
        c2 = f"{inter_s} {' '.join(sorted(set(bt) - set(inter)))}".strip()
        set_ratio = max(
            SequenceMatcher(None, inter_s, c1).ratio(),
            SequenceMatcher(None, inter_s, c2).ratio(),
            SequenceMatcher(None, c1, c2).ratio(),
        )
    else:
        set_ratio = 0.0
    cov = min(len(at), len(bt)) / max(len(at), len(bt))
    return max(sort_ratio, set_ratio * cov)


def _v_title_similarity(t1: str, t2: str) -> float:
    n1, n2 = _v_normalize_title(t1), _v_normalize_title(t2)
    return _v_fuzzy_ratio(n1, n2) if n1 and n2 else 0.0


def _v_year_from_str(val) -> int:
    if not val:
        return 0
    m = re.search(r"(19\d\d|20\d\d)", str(val))
    return int(m.group(1)) if m else 0


def _v_weighted_titles(primary: str, aliases=None) -> list:
    best = {}
    raw_list = [primary] + (list(aliases) if aliases else [])
    for r in raw_list:
        t = str(r or "").strip()
        if not t:
            continue
        for cand, w in ((t, 1.0), (_V_QUALIFIER_RE.sub("", t).strip(), _V_QUALIFIER_WEIGHT)):
            key = cand.lower()
            if cand and w > best.get(key, (None, 0.0))[1]:
                best[key] = (cand, w)
    return list(best.values())


def _v_alias_similarity(query_title: str, primary: str, aliases=None) -> float:
    return max((_v_title_similarity(query_title, t) * w for t, w in _v_weighted_titles(primary, aliases)), default=0.0)


def _v_score_candidate(query_title: str, query_year, result_title: str, result_year: int,
                       year_reliable: bool = True, year_lower_bound: bool = False, weight: float = 1.0) -> float:
    score = _v_title_similarity(query_title, result_title) * weight
    if score < 0.50:
        return score
    if query_year and result_year:
        if year_lower_bound:
            diff = int(query_year) - int(result_year)
            if score >= 0.80:
                if abs(diff) <= 1:
                    score += 0.25
                elif diff > 1:
                    score += 0.15 / (1.0 + diff * 0.1)
            return score
        diff = abs(int(query_year) - int(result_year))
        if year_reliable:
            if diff > 2:
                score = max(0.0, score - 0.10 * (diff - 2))
            elif score >= 0.80:
                if diff == 0:
                    score = min(1.0, score + 0.20)
                elif diff == 1:
                    score = min(1.0, score + 0.07)
        elif diff == 0 and score >= 0.80:
            score = min(1.0, score + 0.05)
    elif query_year and year_reliable and not year_lower_bound:
        score = max(0.0, score - 0.20)
    return score


def _v_score_candidate_aliases(query_title: str, query_year, primary: str, result_year: int,
                               aliases=None, year_reliable: bool = True, year_lower_bound: bool = False) -> float:
    best = 0.0
    for t, w in _v_weighted_titles(primary, aliases):
        s = _v_score_candidate(query_title, query_year, t, result_year,
                               year_reliable=year_reliable, year_lower_bound=year_lower_bound, weight=w)
        if s > best:
            best = s
            if best >= _V_STRONG_MATCH:
                break
    return best


def _v_build_query_variants(title: str, year=None) -> list:
    variants = [title]
    if year:
        variants.append(f"{title} {year}")
    stripped = re.sub(r"\s+", " ", re.sub(r"[^\w\s]", " ", title)).strip()
    if stripped and stripped.lower() != title.lower():
        variants.append(stripped)
        if year:
            variants.append(f"{stripped} {year}")
    no_art = re.sub(r"^\b(?:the|a|an)\b\s+", "", title, flags=re.I).strip()
    if no_art and no_art.lower() != title.lower():
        variants.append(no_art)
    seen, out = set(), []
    for v in variants:
        k = v.lower()
        if v and k not in seen:
            seen.add(k)
            out.append(v)
    return out


def _v_is_indian_meta(lang=None, countries=None):
    l = str(lang or "").strip().lower()
    codes = {str(c).strip().upper() for c in (countries or []) if c}
    if not l and not codes:
        return None
    return l in _V_INDIAN_ISO1 or "IN" in codes or "IND" in codes


def _v_episode_status(counts, season, episode) -> str:
    if not counts or season is None or episode is None:
        return "unknown"
    try:
        s_i, e_i = int(season), int(episode)
        cmap = {int(k): int(v) for k, v in counts.items() if v is not None}
    except (TypeError, ValueError):
        return "unknown"
    regular = [s for s in cmap if s > 0]
    if not regular:
        return "unknown"
    if s_i not in cmap:
        return "missing"
    margin = _V_NEW_EPISODE_MARGIN if s_i == max(regular) else 0
    return "ok" if e_i <= cmap[s_i] + margin else "missing"


def _v_order_candidates(cands: list, year=None, hints=None, threshold: float = 0.0) -> list:
    hints = hints or {}
    pool = [c for c in cands if float(c.get("score") or 0) >= threshold]
    if not pool:
        return []
    exacts = [c for c in pool if float(c.get("name_score") or 0) >= _V_EXACT_NAME]
    if year:
        def _y_eq(c):
            try: return bool(c.get("year")) and int(c["year"]) == int(year)
            except Exception: return False
        def _y_near(c):
            try: return bool(c.get("year")) and abs(int(c["year"]) - int(year)) <= 1
            except Exception: return False
        group = [c for c in exacts if _y_eq(c)] or [c for c in exacts if _y_near(c)]
    else:
        group = exacts

    preferred = []
    if hints.get("indian") and group:
        preferred = [c for c in group if c.get("indian")]
    elif hints.get("prefer_langs") and group:
        preferred = [c for c in group if str(c.get("lang") or "").lower() in hints["prefer_langs"]]

    seen = {str(c.get("id")) for c in preferred}
    ordered = list(preferred)
    for c in group + pool:
        k = str(c.get("id"))
        if k not in seen:
            seen.add(k)
            ordered.append(c)
    return ordered


def _v_extract_explicit_id(text: str, msg=None):
    """Extracts explicit IMDb (tt...) or TMDB (/movie/123, /tv/123) ID from caption, entity URLs, or filename."""
    chunks = [text or ""]
    if msg is not None:
        for ent in (getattr(msg, "caption_entities", None) or []) + (getattr(msg, "entities", None) or []):
            u = getattr(ent, "url", None)
            if u:
                chunks.append(str(u))
    blob = "\n".join(chunks)
    m = re.search(r"\b(tt\d{7,10})\b", blob, re.I)
    if m:
        return ("imdb", m.group(1).lower())
    m2 = re.search(r"themoviedb\.org/(movie|tv)/(\d+)", blob, re.I)
    if m2:
        return ("tmdb", f"{m2.group(1).lower()}:{m2.group(2)}")
    return None


def _v_build_release_hints(parsed: dict) -> dict:
    langs = {str(l).lower() for l in (parsed.get("languages") or [])}
    net = parsed.get("network")
    title_l = (parsed.get("clean_title") or "").lower()
    # Ignore language words that are part of the title itself ("Hindi Medium", "English Vinglish")
    langs = {l for l in langs if l not in title_l}
    named_langs = langs - {"dual audio", "multi"}
    indian_net = net in _V_INDIAN_NETWORKS
    indian_audio = bool(named_langs) and named_langs.issubset(_V_INDIAN_LANG_NAMES)
    prefer_langs = {"ja", "jpn"} if parsed.get("media_type") == "anime" else None
    return {"indian": bool(indian_net or indian_audio), "prefer_langs": prefer_langs}


async def _tmdb_alt_titles(endpoint: str, tmdb_id) -> list:
    ck = f"{endpoint}:{tmdb_id}"
    cached = _V_TMDB_ALT_CACHE.get(ck)
    if cached is not None:
        return cached
    data = await _tmdb_get(f"/{endpoint}/{tmdb_id}/alternative_titles") or {}
    entries = list(data.get("titles") or []) + list(data.get("results") or [])
    titles = [str(e.get("title") or "").strip() for e in entries if isinstance(e, dict) and e.get("title")]
    _V_TMDB_ALT_CACHE.set(ck, titles)
    return titles


async def _tmdb_search_scored(query_title: str, is_movie: bool, year=None, hints=None, season=None, episode=None):
    endpoint = "movie" if is_movie else "tv"
    # Match Telegram-Stremio: only pass year to TMDB movie search (TV S02+ often has season year, not first-air year)
    params = {"query": query_title, "include_adult": "false"}
    if is_movie and year:
        params["year"] = int(year)
    res = await _tmdb_get(f"/search/{endpoint}", params)
    results = (res or {}).get("results") or []
    if not results and is_movie and year:
        params.pop("year", None)
        results = ((await _tmdb_get(f"/search/{endpoint}", params)) or {}).get("results") or []
    if not results:
        return None

    year_kw = {"year_reliable": is_movie, "year_lower_bound": not is_movie}
    cands = []
    for item in results[:12]:
        r_title = str(item.get("title") or item.get("name") or "").strip()
        orig = str(item.get("original_title") or item.get("original_name") or "").strip()
        r_year = _v_year_from_str(item.get("release_date") or item.get("first_air_date") or "")
        aliases = [orig] if orig and orig.lower() != r_title.lower() else []
        score = _v_score_candidate_aliases(query_title, year, r_title, r_year, aliases=aliases, **year_kw)
        name_score = _v_alias_similarity(query_title, r_title, aliases)
        lang = str(item.get("original_language") or "").lower()
        countries = list(item.get("origin_country") or [])
        cands.append({
            "id": item.get("id"), "title": r_title, "year": r_year or None,
            "lang": lang, "countries": countries, "indian": _v_is_indian_meta(lang, countries),
            "score": score, "name_score": name_score, "votes": int(item.get("vote_count") or 0),
            "item": item, "aliases": aliases,
        })

    # If no strong hit yet, pull official /alternative_titles for top candidates (catches "Rauls" -> "Grifters")
    if max((c["score"] for c in cands), default=0.0) < _V_STRONG_MATCH:
        for c in sorted(cands, key=lambda x: (x["score"], x["votes"]), reverse=True)[:_V_ALT_TITLE_LOOKUPS]:
            alts = await _tmdb_alt_titles(endpoint, c["id"])
            if not alts:
                continue
            merged = list(dict.fromkeys(c["aliases"] + alts))
            c["score"] = max(c["score"], _v_score_candidate_aliases(query_title, year, c["title"], c["year"] or 0, aliases=merged, **year_kw))
            c["name_score"] = max(c["name_score"], _v_alias_similarity(query_title, c["title"], merged))
            if c["score"] >= _V_STRONG_MATCH:
                break

    cands.sort(key=lambda c: (c["score"], c["votes"]), reverse=True)
    ordered = _v_order_candidates(cands, year=year, hints=hints, threshold=_V_TMDB_THRESHOLD)
    if not ordered:
        return None

    # For series, verify the requested SxxExx exists on the chosen show (checks up to 4 candidates)
    chosen_cand, chosen_detail, ep_missing = ordered[0], None, False
    check_limit = 4 if (not is_movie and season is not None and episode is not None) else 1
    first_detail = None
    for cand in ordered[:check_limit]:
        det = await _tmdb_get(f"/{endpoint}/{cand['id']}", {"append_to_response": "external_ids"}) or {}
        if first_detail is None:
            first_detail = (cand, det)
        if is_movie or season is None or episode is None:
            chosen_cand, chosen_detail, ep_missing = cand, det, False
            break
        scounts = {
            int(s["season_number"]): int(s["episode_count"])
            for s in (det.get("seasons") or [])
            if s.get("season_number") is not None and s.get("episode_count")
        }
        st = _v_episode_status(scounts, season, episode)
        if st != "missing":
            chosen_cand, chosen_detail, ep_missing = cand, det, False
            break
    else:
        chosen_cand, chosen_detail = first_detail
        ep_missing = True

    top = chosen_cand["item"]
    det = chosen_detail or {}
    ext_ids = det.get("external_ids") or await _tmdb_get(f"/{endpoint}/{chosen_cand['id']}/external_ids") or {}
    rel_date = top.get("release_date") or top.get("first_air_date") or det.get("release_date") or det.get("first_air_date") or ""
    meta = {
        "title": det.get("title") or det.get("name") or top.get("title") or top.get("name"),
        "tmdb_id": chosen_cand["id"],
        "imdb_id": str(ext_ids["imdb_id"]) if str(ext_ids.get("imdb_id", "")).startswith("tt") else None,
        "year": _v_year_from_str(rel_date) or chosen_cand["year"] or year,
        "original_language": top.get("original_language") or det.get("original_language"),
        "poster": f"https://image.tmdb.org/t/p/w500{top['poster_path']}" if top.get("poster_path") else None,
        "background": f"https://image.tmdb.org/t/p/w1280{top['backdrop_path']}" if top.get("backdrop_path") else None,
        "description": str(top.get("overview") or det.get("overview") or "")[:600] or None,
        "genres": [g.get("name") for g in (det.get("genres") or []) if g.get("name")][:6] or None,
        "rating": f"{float(top['vote_average']):.1f}" if top.get("vote_average") else None,
    }
    return {"meta": meta, "name_score": chosen_cand["name_score"], "score": chosen_cand["score"], "ep_missing": ep_missing, "indian": chosen_cand["indian"]}


async def _cinemeta_detail(imdb_id: str, is_movie: bool):
    ctype = "movie" if is_movie else "series"
    ck = f"{ctype}:{imdb_id}"
    cached = _V_CINEMETA_META_CACHE.get(ck)
    if cached is not None:
        return cached
    sess = await _video_http()
    try:
        async with sess.get(f"https://v3-cinemeta.strem.io/meta/{ctype}/{imdb_id}.json") as resp:
            if resp.status != 200:
                return None
            meta = (await resp.json()).get("meta") or None
            if meta:
                _V_CINEMETA_META_CACHE.set(ck, meta)
            return meta
    except Exception:
        return None


async def _cinemeta_search(title: str, year=None, is_movie: bool = True, season=None, episode=None):
    """Scored Stremio Cinemeta search (rejects weak/unrelated hits like 'DL' -> 'The Long Walk')."""
    sess = await _video_http()
    ctype = "movie" if is_movie else "series"
    search_year = year if is_movie else None
    variants = _v_build_query_variants(title, search_year)
    best_cand = None
    best_score = 0.0
    best_name_score = 0.0

    for qv in variants[:3]:
        norm_dot = ".".join(re.sub(r"[^\w\s\-'&:.]", " ", qv).strip().lower().split())
        urls = [
            f"https://v3-cinemeta.strem.io/catalog/{ctype}/imdb/search={quote(norm_dot, safe='.')}.json",
            f"https://v3-cinemeta.strem.io/catalog/{ctype}/top/search={quote(qv, safe='')}.json",
        ]
        for url in urls:
            try:
                async with sess.get(url) as resp:
                    if resp.status != 200:
                        continue
                    metas = (await resp.json()).get("metas") or []
                    if not metas:
                        continue
                    for m in metas[:8]:
                        iid = str(m.get("imdb_id") or m.get("id") or "")
                        if not iid.startswith("tt"):
                            continue
                        m_title = str(m.get("name") or "").strip()
                        m_year = _v_year_from_str(m.get("releaseInfo") or m.get("year") or "")
                        aliases = [a for a in (m.get("aliases") or m.get("aka") or []) if isinstance(a, str)]
                        sc = _v_score_candidate_aliases(
                            title, year, m_title, m_year, aliases=aliases,
                            year_reliable=is_movie, year_lower_bound=not is_movie,
                        )
                        ns = _v_alias_similarity(title, m_title, aliases)
                        if sc > best_score:
                            best_score, best_name_score, best_cand = sc, ns, m
                    if best_score >= _V_STRONG_MATCH:
                        break
            except Exception:
                continue
        if best_score >= _V_STRONG_MATCH:
            break

    if not best_cand or best_score < _V_CINEMETA_THRESHOLD:
        return None

    imdb_id = str(best_cand.get("imdb_id") or best_cand.get("id") or "")
    detail = await _cinemeta_detail(imdb_id, is_movie=is_movie) or best_cand
    ep_missing = False
    if not is_movie and season is not None and episode is not None:
        scounts = {}
        for v in (detail.get("videos") or []):
            try:
                sv, ev = int(v.get("season")), int(v.get("episode"))
                scounts[sv] = max(scounts.get(sv, 0), ev)
            except (TypeError, ValueError):
                continue
        ep_missing = _v_episode_status(scounts, season, episode) == "missing"

    cm_country = str(detail.get("country") or "").strip()
    cm_lang_raw = str(detail.get("language") or "").strip()
    cm_olang = ""
    if cm_lang_raw:
        first_lang = cm_lang_raw.split(",")[0].strip().lower()
        cm_olang = _V_LANG_NAME_TO_ISO1.get(first_lang, "")
    if not cm_olang and cm_country:
        first_c = cm_country.split(",")[0].strip().lower()
        cm_olang = _V_COUNTRY_TO_ISO.get(first_c, "")

    yr = _v_year_from_str(detail.get("releaseInfo") or detail.get("year") or best_cand.get("releaseInfo") or "")
    return {
        "meta": {
            "imdb_id": imdb_id,
            "title": detail.get("name") or best_cand.get("name") or title,
            "year": yr or year,
            "original_language": cm_olang or None,
            "country": cm_country or None,
            "poster": detail.get("poster") or best_cand.get("poster"),
            "background": detail.get("background") or best_cand.get("background"),
            "description": str(detail.get("description") or best_cand.get("description") or "")[:600] or None,
            "genres": list(detail.get("genres") or best_cand.get("genres") or [])[:6] or None,
            "rating": str(detail.get("imdbRating") or best_cand.get("imdbRating")) if (detail.get("imdbRating") or best_cand.get("imdbRating")) else None,
        },
        "name_score": best_name_score,
        "score": best_score,
        "ep_missing": ep_missing,
        "indian": _v_is_indian_meta(cm_olang, [cm_country] if cm_country else None),
    }

async def _imdb_suggest_search(title: str, year=None, is_movie: bool = True):
    """Strict type-filtered & similarity-checked IMDb autocomplete (never leaks movies into series)."""
    sess = await _video_http()
    q = f"{title} {year}".strip() if (year and is_movie) else title
    url = f"https://v3.sg.media-imdb.com/suggestion/x/{quote(q, safe='')}.json"
    try:
        async with sess.get(url) as resp:
            if resp.status != 200:
                return None
            items = [d for d in ((await resp.json()).get("d") or []) if str(d.get("id", "")).startswith("tt")]
            if not items:
                return None
            want_tv = not is_movie
            best, best_sc = None, 0.0
            for d in items[:8]:
                qid = str(d.get("qid") or "").lower()
                is_tv = qid in ("tvseries", "tvminiseries", "tvshort")
                is_mov = qid in ("movie", "tvmovie", "video", "short")
                if want_tv and not is_tv:
                    continue
                if not want_tv and not is_mov:
                    continue
                cand_title = str(d.get("l") or "").strip()
                cand_year = int(d.get("y") or 0)
                sc = _v_score_candidate(
                    title, year, cand_title, cand_year,
                    year_reliable=is_movie, year_lower_bound=not is_movie,
                )
                if sc > best_sc:
                    best_sc, best = sc, d
            if not best or best_sc < _V_CINEMETA_THRESHOLD:
                return None
            return {
                "imdb_id": str(best["id"]),
                "title": best.get("l") or title,
                "year": best.get("y") or year,
                "poster": (best.get("i") or {}).get("imageUrl"),
            }
    except Exception:
        return None

async def _omdb_search(title: str, year=None, is_movie: bool = True):
    """Optional OMDb API lookup when user supplies their own OMDb key."""
    cfg = VIDEO_STATE.get("config") or {}
    key = (cfg.get("omdb_api_key") or os.environ.get("OMDB_API_KEY") or "").strip()
    if not key:
        return None
    sess = await _video_http()
    params = {"apikey": key, "t": title, "type": "movie" if is_movie else "series"}
    if year:
        params["y"] = str(year)
    try:
        async with sess.get("https://www.omdbapi.com/", params=params) as resp:
            if resp.status != 200:
                return None
            d = await resp.json()
            if d.get("Response") != "True" or not str(d.get("imdbID", "")).startswith("tt"):
                return None
            yr_m = re.search(r"(19\d\d|20\d\d)", str(d.get("Year") or ""))
            poster = d.get("Poster") if d.get("Poster") and d.get("Poster") != "N/A" else None
            genres = [g.strip() for g in str(d.get("Genre") or "").split(",") if g.strip() and g.strip() != "N/A"]
            return {
                "imdb_id": str(d["imdbID"]),
                "title": d.get("Title") or title,
                "year": int(yr_m.group(1)) if yr_m else year,
                "poster": poster,
                "description": d.get("Plot") if d.get("Plot") != "N/A" else None,
                "genres": genres[:6] or None,
                "rating": d.get("imdbRating") if d.get("imdbRating") != "N/A" else None,
            }
    except Exception:
        return None


async def _kitsu_search(title: str, year=None, is_movie: bool = False):
    """Scored Kitsu JSON:API lookup (checks titles, canonicalTitle, abbreviatedTitles & year)."""
    sess = await _video_http()
    url = "https://kitsu.io/api/edge/anime"
    try:
        async with sess.get(
            url,
            params={"filter[text]": title, "page[limit]": "6"},
            headers={"Accept": "application/vnd.api+json"},
        ) as resp:
            if resp.status != 200:
                return None
            data = (await resp.json()).get("data") or []
            if not data:
                return None
            best, best_sc = None, 0.0
            for item in data:
                attr = item.get("attributes") or {}
                titles = attr.get("titles") or {}
                primary = titles.get("en") or titles.get("en_jp") or attr.get("canonicalTitle") or ""
                aliases = list(titles.values()) + [attr.get("canonicalTitle")] + list(attr.get("abbreviatedTitles") or [])
                yr_i = _v_year_from_str(attr.get("startDate") or "")
                sc = _v_score_candidate_aliases(
                    title, year, primary, yr_i,
                    aliases=aliases, year_reliable=is_movie, year_lower_bound=not is_movie,
                )
                if sc > best_sc:
                    best_sc, best = sc, item
            if not best or best_sc < 0.55:
                return None
            attr = best.get("attributes") or {}
            titles = attr.get("titles") or {}
            best_t = titles.get("en") or titles.get("en_jp") or attr.get("canonicalTitle") or title
            yr = _v_year_from_str(attr.get("startDate") or "") or year
            rating = attr.get("averageRating")
            return {
                "kitsu_id": str(best.get("id")),
                "title": best_t,
                "year": yr,
                "poster": (attr.get("posterImage") or {}).get("large") or (attr.get("posterImage") or {}).get("original"),
                "background": (attr.get("coverImage") or {}).get("large") or (attr.get("coverImage") or {}).get("original"),
                "description": str(attr.get("synopsis") or "")[:600] or None,
                "rating": f"{float(rating) / 10:.1f}" if rating else None,
            }
    except Exception:
        return None


async def _jikan_mal_search(title: str, year=None, is_movie: bool = False):
    """Scored Jikan v4 (MyAnimeList) lookup (3 req/s, 60 req/min) or official MAL v2 with Client ID."""
    sess = await _video_http()
    cfg = VIDEO_STATE.get("config") or {}
    mal_cid = (cfg.get("mal_client_id") or "").strip()
    try:
        if mal_cid:
            async with sess.get(
                "https://api.myanimelist.net/v2/anime",
                params={"q": title[:64], "limit": "6", "fields": "id,title,main_picture,synopsis,mean,start_date,genres"},
                headers={"X-MAL-CLIENT-ID": mal_cid},
            ) as resp:
                if resp.status == 200:
                    nodes = (await resp.json()).get("data") or []
                    best_n, best_sc = None, 0.0
                    for entry in nodes:
                        n = entry.get("node") or {}
                        yr_i = _v_year_from_str(n.get("start_date") or "")
                        sc = _v_score_candidate(title, year, n.get("title") or "", yr_i, year_reliable=is_movie, year_lower_bound=not is_movie)
                        if sc > best_sc:
                            best_sc, best_n = sc, n
                    if best_n and best_sc >= 0.55:
                        return {
                            "mal_id": best_n.get("id"),
                            "title": best_n.get("title") or title,
                            "year": _v_year_from_str(best_n.get("start_date") or "") or year,
                            "poster": (best_n.get("main_picture") or {}).get("large") or (best_n.get("main_picture") or {}).get("medium"),
                            "description": str(best_n.get("synopsis") or "")[:600] or None,
                            "genres": [g.get("name") for g in (best_n.get("genres") or []) if g.get("name")][:6] or None,
                            "rating": f"{float(best_n['mean']):.1f}" if best_n.get("mean") else None,
                        }
        for attempt in range(2):
            async with sess.get("https://api.jikan.moe/v4/anime", params={"q": title, "limit": "6"}) as resp:
                if resp.status == 429 and attempt == 0:
                    await asyncio.sleep(1.2)
                    continue
                if resp.status != 200:
                    return None
                items = (await resp.json()).get("data") or []
                if not items:
                    return None
                best, best_sc = None, 0.0
                for it in items:
                    primary = it.get("title_english") or it.get("title") or ""
                    aliases = [it.get("title"), it.get("title_japanese")] + list(it.get("title_synonyms") or []) + [
                        t.get("title") for t in (it.get("titles") or []) if isinstance(t, dict) and t.get("title")
                    ]
                    yr_i = int(it.get("year") or _v_year_from_str(((it.get("aired") or {}).get("from")) or ""))
                    sc = _v_score_candidate_aliases(
                        title, year, primary, yr_i,
                        aliases=aliases, year_reliable=is_movie, year_lower_bound=not is_movie,
                    )
                    if sc > best_sc:
                        best_sc, best = sc, it
                if not best or best_sc < 0.55:
                    return None
                imgs = (best.get("images") or {}).get("jpg") or {}
                return {
                    "mal_id": best.get("mal_id"),
                    "title": best.get("title_english") or best.get("title") or title,
                    "year": best.get("year") or _v_year_from_str(((best.get("aired") or {}).get("from")) or "") or year,
                    "poster": imgs.get("large_image_url") or imgs.get("image_url"),
                    "description": str(best.get("synopsis") or "")[:600] or None,
                    "genres": [g.get("name") for g in (best.get("genres") or []) if g.get("name")][:6] or None,
                    "rating": f"{float(best['score']):.1f}" if best.get("score") else None,
                }
    except Exception:
        return None


_V_KURYANA_HOSTS = ("https://kuryana.tbdh.app", "https://kuryana.vercel.app")


async def _mdl_kuryana_search(title: str, year=None, is_movie: bool = False):
    """Dual-host MyDramaList lookup via Kuryana v2 + /v2/dramas/{slug} AKA/country/genre enrichment."""
    sess = await _video_http()
    payload = None
    active_host = _V_KURYANA_HOSTS[0]
    for host in _V_KURYANA_HOSTS:
        try:
            async with sess.get(
                f"{host}/v2/search",
                params={"q": title, "page": "1"},
                timeout=aiohttp.ClientTimeout(total=6),
            ) as resp:
                if resp.status == 200:
                    payload = await resp.json()
                    active_host = host
                    break
        except Exception:
            continue
    if not isinstance(payload, dict):
        return None

    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    res = data.get("results") or payload.get("results") or {}
    dramas = res.get("dramas") if isinstance(res, dict) else (res if isinstance(res, list) else [])
    if not dramas:
        return None

    best, best_sc = None, 0.0
    for d in dramas[:10]:
        if not isinstance(d, dict):
            continue
        d_type = str(d.get("type") or "").lower()
        if is_movie and "drama" in d_type:
            continue
        if not is_movie and "movie" in d_type:
            continue
        d_title = str(d.get("title") or "").strip()
        d_year = _v_year_from_str(d.get("year") or "")
        sc = _v_score_candidate(
            title, year, d_title, d_year,
            year_reliable=is_movie, year_lower_bound=not is_movie,
        )
        if sc > best_sc:
            best_sc, best = sc, d
    if not best or best_sc < _V_CINEMETA_THRESHOLD:
        return None

    slug = str(best.get("slug") or "").strip().lstrip("/")
    yr_i = _v_year_from_str(best.get("year") or "")
    out = {
        "mdl_slug": slug or None,
        "title": best.get("title") or title,
        "year": yr_i or year,
        "poster": best.get("thumb") or best.get("poster") or None,
        "mdl_aliases": [],
    }

    # Pull /v2/dramas/{slug} for English AKAs, country, genres & synopsis
    if slug:
        try:
            async with sess.get(f"{active_host}/v2/dramas/{slug}", timeout=aiohttp.ClientTimeout(total=6)) as dresp:
                if dresp.status == 200:
                    dd = (await dresp.json()).get("data") or {}
                    details = dd.get("details") or {}
                    others = dd.get("others") or {}
                    country = str(details.get("country") or "").strip()
                    if country:
                        out["country"] = country
                        ol = _V_COUNTRY_TO_ISO.get(country.lower(), "")
                        if ol:
                            out["original_language"] = ol
                    if dd.get("poster"):
                        out["poster"] = dd["poster"]
                    if dd.get("synopsis"):
                        out["description"] = str(dd["synopsis"]).strip()[:600]
                    if dd.get("rating"):
                        try:
                            rv = float(dd["rating"])
                            if 0 < rv <= 10:
                                out["rating"] = f"{rv:.1f}"
                        except Exception:
                            pass
                    g_list = others.get("genres") or dd.get("genres") or []
                    if isinstance(g_list, list) and g_list:
                        out["genres"] = [str(g).strip() for g in g_list if str(g).strip()][:6]
                    akas = others.get("also_known_as") or []
                    if isinstance(akas, str):
                        akas = [x.strip() for x in akas.split(",") if x.strip()]
                    if isinstance(akas, list):
                        out["mdl_aliases"] = [str(a).strip() for a in akas if str(a).strip()][:6]
        except Exception:
            pass
    return out

def _v_merge_meta(dest: dict, src: dict, overwrite_title: bool = False):
    if not src:
        return
    for k, v in src.items():
        if v is None or v == "" or v == []:
            continue
        if k == "title" and overwrite_title:
            dest[k] = v
        elif not dest.get(k):
            dest[k] = v


def _v_fallback_types(primary_type: str, has_episode: bool) -> list:
    p = (primary_type or "movie").lower()
    if p == "movie":
        order = ["series", "asian_drama", "anime"] if has_episode else ["anime", "series", "asian_drama"]
    elif p == "series":
        order = ["asian_drama", "anime", "movie"] if has_episode else ["movie", "asian_drama", "anime"]
    elif p == "anime":
        order = ["series", "movie", "asian_drama"]
    elif p == "asian_drama":
        order = ["series", "movie", "anime"]
    else:
        order = ["movie", "series", "anime", "asian_drama"]
    return [t for t in order if t != p]


async def _resolve_video_metadata(
    clean_title: str, year=None, media_type: str = "movie", is_anime_movie: bool = False,
    is_asian_movie: bool = False, season=None, episode=None, hints=None, explicit_id=None,
    allow_type_fallback: bool = True, year_title_alt=None,
):
    bilingual_cands = _v_split_bilingual_titles(clean_title)
    eff_title = bilingual_cands[0] if bilingual_cands else clean_title
    norm_t = _v_normalize_title(eff_title)
    if not norm_t and not explicit_id:
        return {}
    hints = hints or {}
    exp_tag = f"{explicit_id[0]}:{explicit_id[1]}" if explicit_id else ""
    ind_tag = "1" if hints.get("indian") else "0"
    is_mov_flag = (media_type == "movie") or is_anime_movie or is_asian_movie
    se_tag = f"s{int(season)}" if (not is_mov_flag and season is not None) else ""
    cache_key = f"v4::{media_type}::{int(bool(is_anime_movie))}{int(bool(is_asian_movie))}::{norm_t}::{year or ''}::{ind_tag}::{se_tag}::{exp_tag}"

    cached = VIDEO_META_CACHE.get(cache_key)
    if cached is not None:
        return cached
    db_cached = await db.get_video_meta_cache(cache_key)
    if db_cached is not None:
        VIDEO_META_CACHE.set(cache_key, db_cached)
        return db_cached
    if cache_key in _VIDEO_META_INFLIGHT:
        return await _VIDEO_META_INFLIGHT[cache_key]

    async def _fetch():
        meta = {}
        sources_hit = []
        cfg = VIDEO_STATE.get("config") or {}
        use_cinemeta = bool(cfg.get("cinemeta_enabled", True))
        use_anilist = bool(cfg.get("anilist_enabled", True))
        use_kitsu = bool(cfg.get("kitsu_enabled", True))
        use_jikan = bool(cfg.get("jikan_enabled", True))
        use_tvmaze = bool(cfg.get("tvmaze_enabled", True))
        has_tmdb_key = bool((cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip())
        tmdb_is_movie = (media_type == "movie") or is_anime_movie or is_asian_movie
        tmdb_endpoint = "movie" if tmdb_is_movie else "tv"
        query_title = eff_title
        mdl_aliases = []

        # 0. Explicit IMDb/TMDB ID lock (from caption link or bare tt... ID)
        if explicit_id:
            ekind, eval_id = explicit_id
            if ekind == "imdb":
                detail = await _cinemeta_detail(eval_id, is_movie=tmdb_is_movie)
                if detail:
                    yr = _v_year_from_str(detail.get("releaseInfo") or detail.get("year") or "")
                    _v_merge_meta(meta, {
                        "imdb_id": eval_id,
                        "title": detail.get("name") or clean_title,
                        "year": yr or year,
                        "poster": detail.get("poster"),
                        "background": detail.get("background"),
                        "description": str(detail.get("description") or "")[:600] or None,
                        "genres": list(detail.get("genres") or [])[:6] or None,
                        "rating": str(detail.get("imdbRating")) if detail.get("imdbRating") else None,
                    }, overwrite_title=True)
                    sources_hit.append("cinemeta")
                if has_tmdb_key:
                    found = await _tmdb_get(f"/find/{eval_id}", {"external_source": "imdb_id"}) or {}
                    hits = found.get("movie_results" if tmdb_is_movie else "tv_results") or []
                    if hits:
                        h = hits[0]
                        _v_merge_meta(meta, {
                            "tmdb_id": h.get("id"),
                            "imdb_id": eval_id,
                            "title": h.get("title") or h.get("name"),
                            "year": _v_year_from_str(h.get("release_date") or h.get("first_air_date") or "") or year,
                            "original_language": h.get("original_language"),
                            "poster": f"https://image.tmdb.org/t/p/w500{h['poster_path']}" if h.get("poster_path") else None,
                            "background": f"https://image.tmdb.org/t/p/w1280{h['backdrop_path']}" if h.get("backdrop_path") else None,
                            "description": str(h.get("overview") or "")[:600] or None,
                            "rating": f"{float(h['vote_average']):.1f}" if h.get("vote_average") else None,
                        })
                        sources_hit.append("tmdb")
            elif ekind == "tmdb" and has_tmdb_key and ":" in str(eval_id):
                ep_kind, tid_s = str(eval_id).split(":", 1)
                det = await _tmdb_get(f"/{ep_kind}/{tid_s}", {"append_to_response": "external_ids"}) or {}
                if det.get("id"):
                    ext_ids = det.get("external_ids") or {}
                    _v_merge_meta(meta, {
                        "tmdb_id": det.get("id"),
                        "imdb_id": str(ext_ids["imdb_id"]) if str(ext_ids.get("imdb_id", "")).startswith("tt") else None,
                        "title": det.get("title") or det.get("name"),
                        "year": _v_year_from_str(det.get("release_date") or det.get("first_air_date") or "") or year,
                        "original_language": det.get("original_language"),
                        "poster": f"https://image.tmdb.org/t/p/w500{det['poster_path']}" if det.get("poster_path") else None,
                        "background": f"https://image.tmdb.org/t/p/w1280{det['backdrop_path']}" if det.get("backdrop_path") else None,
                        "description": str(det.get("overview") or "")[:600] or None,
                        "genres": [g.get("name") for g in (det.get("genres") or []) if g.get("name")][:6] or None,
                        "rating": f"{float(det['vote_average']):.1f}" if det.get("vote_average") else None,
                    }, overwrite_title=True)
                    sources_hit.append("tmdb")

        # 1. Anime / Asian Drama specialized APIs + Offline Fribb Cross-ID Bridge
        if not meta.get("imdb_id") and not meta.get("tmdb_id"):
            if media_type == "anime":
                if use_anilist:
                    ani = await _anilist_search(query_title, year=year, is_movie=is_anime_movie, season=season)
                    if ani:
                        _v_merge_meta(meta, ani, overwrite_title=True)
                        query_title = ani.get("title") or query_title
                        sources_hit.append("anilist")
                # Instant offline Fribb bridge -> exact IMDb/TMDB/Kitsu/MAL/Season/Offset (0 extra API calls)
                if meta.get("anilist_id") or meta.get("mal_id"):
                    fr = await _v_fribb_lookup(anilist_id=meta.get("anilist_id"), mal_id=meta.get("mal_id"))
                    if fr:
                        if fr.get("imdb_id"):
                            meta.setdefault("imdb_id", fr["imdb_id"])
                        if fr.get("tmdb_id"):
                            meta.setdefault("tmdb_id", fr["tmdb_id"])
                        if fr.get("kitsu_id"):
                            meta.setdefault("kitsu_id", str(fr["kitsu_id"]))
                        if fr.get("mal_id"):
                            meta.setdefault("mal_id", fr["mal_id"])
                        if int(fr.get("season") or -1) >= 0:
                            meta["fribb_season"] = int(fr["season"])
                        if int(fr.get("ep_offset") or 0) > 0:
                            meta["fribb_ep_offset"] = int(fr["ep_offset"])
                        sources_hit.append("fribb")
                if use_kitsu and not meta.get("kitsu_id"):
                    kit = await _kitsu_search(query_title, year=year, is_movie=is_anime_movie)
                    if kit:
                        _v_merge_meta(meta, kit)
                        sources_hit.append("kitsu")
                if use_jikan and (not meta.get("mal_id") or not meta.get("poster")):
                    mal = await _jikan_mal_search(query_title, year=year, is_movie=is_anime_movie)
                    if mal:
                        _v_merge_meta(meta, mal)
                        sources_hit.append("mal")
                # Second Fribb check if Kitsu/Jikan supplied the first ID
                if not meta.get("imdb_id") and (meta.get("kitsu_id") or meta.get("mal_id")):
                    fr2 = await _v_fribb_lookup(kitsu_id=meta.get("kitsu_id"), mal_id=meta.get("mal_id"))
                    if fr2:
                        if fr2.get("imdb_id"):
                            meta.setdefault("imdb_id", fr2["imdb_id"])
                        if fr2.get("tmdb_id"):
                            meta.setdefault("tmdb_id", fr2["tmdb_id"])
                        if fr2.get("anilist_id"):
                            meta.setdefault("anilist_id", fr2["anilist_id"])
                        if int(fr2.get("season") or -1) >= 0:
                            meta["fribb_season"] = int(fr2["season"])
                        if int(fr2.get("ep_offset") or 0) > 0:
                            meta["fribb_ep_offset"] = int(fr2["ep_offset"])
                        sources_hit.append("fribb")
            elif media_type == "asian_drama" and bool(cfg.get("mdl_enabled", True)):
                mdl = await _mdl_kuryana_search(query_title, year=year, is_movie=tmdb_is_movie)
                if mdl:
                    mdl_aliases = list(mdl.pop("mdl_aliases", None) or [])
                    _v_merge_meta(meta, mdl)
                    if mdl.get("title"):
                        query_title = mdl["title"]
                    sources_hit.append("mdl")

        # 2. Scored TMDB + Scored Cinemeta + Zero-Key TVMaze (TV only) cross-ranked
        tmdb_hit = None
        if has_tmdb_key and not meta.get("tmdb_id"):
            tmdb_hit = await _tmdb_search_scored(
                query_title, is_movie=tmdb_is_movie, year=year,
                hints=hints, season=season, episode=episode,
            )

        cm_hit = None
        need_cm = use_cinemeta and not meta.get("imdb_id") and (
            tmdb_hit is None
            or not tmdb_hit["meta"].get("imdb_id")
            or tmdb_hit["name_score"] < _V_EXACT_NAME
            or tmdb_hit["ep_missing"]
        )
        if need_cm:
            cm_hit = await _cinemeta_search(
                query_title, year=year, is_movie=tmdb_is_movie,
                season=season, episode=episode,
            )

        tv_hit = None
        cm_weak = (
            cm_hit is None
            or cm_hit["name_score"] < _V_EXACT_NAME
            or cm_hit["ep_missing"]
            or not cm_hit["meta"].get("imdb_id")
        )
        tm_weak = (
            tmdb_hit is None
            or tmdb_hit["name_score"] < _V_EXACT_NAME
            or tmdb_hit["ep_missing"]
            or not tmdb_hit["meta"].get("imdb_id")
        )
        need_tvmaze = (
            not tmdb_is_movie
            and use_tvmaze
            and not meta.get("imdb_id")
            and (tm_weak and (cm_weak or media_type == "asian_drama" or bool(hints.get("indian"))))
        )
        if need_tvmaze:
            tv_hit = await _tvmaze_search(
                query_title, year=year, hints=hints, season=season, episode=episode,
            )

        # Rank all available candidates: exact name > episode exists > hint fit > score
        def _hint_rank(hit):
            if not hints.get("indian") or hit.get("indian") is None:
                return 1
            return 2 if hit.get("indian") else 0

        ranked = []
        if tmdb_hit:
            ranked.append(("tmdb", tmdb_hit))
        if cm_hit:
            ranked.append(("cinemeta", cm_hit))
        if tv_hit:
            ranked.append(("tvmaze", tv_hit))

        if ranked:
            ranked.sort(
                key=lambda pair: (
                    pair[1]["name_score"] >= _V_EXACT_NAME,
                    not pair[1]["ep_missing"],
                    _hint_rank(pair[1]),
                    pair[1]["score"],
                    1 if pair[0] == "tmdb" else 0,
                ),
                reverse=True,
            )
            win_src, win_hit = ranked[0]
            _v_merge_meta(meta, win_hit["meta"], overwrite_title=(media_type != "anime" and not meta.get("title") or (win_src == "tmdb" and media_type != "anime")))
            sources_hit.append(win_src)

            # Backfill missing IMDb ID, original_language, or poster from matching runners-up
            for other_src, other_hit in ranked[1:]:
                same_imdb = bool(meta.get("imdb_id") and other_hit["meta"].get("imdb_id") == meta.get("imdb_id"))
                same_name = _v_title_similarity(meta.get("title") or "", other_hit["meta"].get("title") or "") >= 0.85
                if same_imdb or same_name:
                    _v_merge_meta(meta, other_hit["meta"])
                    sources_hit.append(other_src)

            # Enrich tmdb_id/original_language via IMDb ID when non-TMDB won and TMDB key exists
            if has_tmdb_key and win_src != "tmdb" and meta.get("imdb_id") and not meta.get("tmdb_id"):
                found = await _tmdb_get(f"/find/{meta['imdb_id']}", {"external_source": "imdb_id"}) or {}
                fhits = found.get("movie_results" if tmdb_is_movie else "tv_results") or []
                if fhits:
                    _v_merge_meta(meta, {"tmdb_id": fhits[0].get("id"), "original_language": fhits[0].get("original_language")})

        # 3. Strict IMDb Suggest fallback (never crosses movie <-> series, checks similarity)
        if use_cinemeta and not meta.get("imdb_id"):
            im = await _imdb_suggest_search(query_title, year=year, is_movie=tmdb_is_movie)
            if im:
                _v_merge_meta(meta, im, overwrite_title=(not meta.get("title")))
                sources_hit.append("imdb")

        # 4. Optional OMDb API (with similarity verification)
        if not meta.get("imdb_id") or not meta.get("poster"):
            om = await _omdb_search(query_title, year=year, is_movie=tmdb_is_movie)
            if om and _v_title_similarity(query_title, om.get("title") or "") >= _V_CINEMETA_THRESHOLD:
                _v_merge_meta(meta, om)
                sources_hit.append("omdb")

        # 4b. Retry Cinemeta/TMDB using MDL English AKA when romanized drama title missed IMDb
        if not meta.get("imdb_id") and mdl_aliases:
            for aka in mdl_aliases[:2]:
                if _v_normalize_title(aka) == _v_normalize_title(query_title):
                    continue
                if has_tmdb_key:
                    th_aka = await _tmdb_search_scored(aka, is_movie=tmdb_is_movie, year=year, hints=hints, season=season, episode=episode)
                    if th_aka and th_aka["meta"].get("imdb_id"):
                        _v_merge_meta(meta, th_aka["meta"])
                        sources_hit.append("tmdb_aka")
                        break
                if use_cinemeta:
                    cm_aka = await _cinemeta_search(aka, year=year, is_movie=tmdb_is_movie, season=season, episode=episode)
                    if cm_aka and cm_aka["meta"].get("imdb_id"):
                        _v_merge_meta(meta, cm_aka["meta"])
                        sources_hit.append("cinemeta_aka")
                        break

        # 4c. Auto-Detect Fribb check on IMDb/TMDB hits (zero-key Anime promotion even without TMDB key)
        if media_type != "anime" and (meta.get("imdb_id") or meta.get("tmdb_id")):
            fr_auto = await _v_fribb_lookup(imdb_id=meta.get("imdb_id"), tmdb_id=meta.get("tmdb_id"), season=season)
            if fr_auto and (fr_auto.get("anilist_id") or fr_auto.get("kitsu_id")):
                if fr_auto.get("anilist_id"):
                    meta.setdefault("anilist_id", fr_auto["anilist_id"])
                if fr_auto.get("kitsu_id"):
                    meta.setdefault("kitsu_id", str(fr_auto["kitsu_id"]))
                if fr_auto.get("mal_id"):
                    meta.setdefault("mal_id", fr_auto["mal_id"])
                if int(fr_auto.get("ep_offset") or 0) > 0:
                    meta["fribb_ep_offset"] = int(fr_auto["ep_offset"])
                sources_hit.append("fribb")

        # 5. Auto-Detect Anime Backfill: if TMDB/Cinemeta/TVMaze revealed East Asian Animation, pull AniList/Kitsu/MAL IDs too
        g_low = {str(g).lower() for g in (meta.get("genres") or [])}
        olang = str(meta.get("original_language") or "").lower()
        if media_type != "anime" and ("animation" in g_low or "anime" in g_low) and olang in ("ja", "zh", "cn", "ko"):
            ani_q = meta.get("title") or query_title
            if use_anilist and not meta.get("anilist_id"):
                ani = await _anilist_search(ani_q, year=meta.get("year") or year, is_movie=tmdb_is_movie)
                if ani:
                    _v_merge_meta(meta, ani)
                    sources_hit.append("anilist")
            if use_kitsu and not meta.get("kitsu_id"):
                kit = await _kitsu_search(ani_q, year=meta.get("year") or year, is_movie=tmdb_is_movie)
                if kit:
                    _v_merge_meta(meta, kit)
                    sources_hit.append("kitsu")
            if use_jikan and not meta.get("mal_id"):
                mal = await _jikan_mal_search(ani_q, year=meta.get("year") or year, is_movie=tmdb_is_movie)
                if mal:
                    _v_merge_meta(meta, mal)
                    sources_hit.append("mal")

        if sources_hit:
            meta["meta_source"] = "+".join(dict.fromkeys(sources_hit))

        is_matched = bool(meta.get("imdb_id") or meta.get("tmdb_id") or meta.get("kitsu_id") or meta.get("anilist_id"))
        if meta.get("imdb_id"):
            meta["canonical_id"] = meta["imdb_id"]
        elif meta.get("kitsu_id"):
            meta["canonical_id"] = f"kitsu:{meta['kitsu_id']}"
        elif meta.get("anilist_id"):
            meta["canonical_id"] = f"anilist:{meta['anilist_id']}"
        else:
            slug = hashlib.md5(f"{media_type}:{norm_t}:{year or ''}".encode()).hexdigest()[:12]
            meta["canonical_id"] = f"destiny_{'m' if tmdb_is_movie else 's'}_{slug}"

        # Retry with year folded into title ("Reply 1988", "Blade Runner 2049") before cross-type fallback
        if not is_matched and allow_type_fallback and year_title_alt and _v_normalize_title(year_title_alt) != norm_t:
            yr_meta = await _resolve_video_metadata(
                year_title_alt, year=None, media_type=media_type,
                is_anime_movie=is_anime_movie, is_asian_movie=is_asian_movie,
                season=season, episode=episode, hints=hints, explicit_id=None,
                allow_type_fallback=True, year_title_alt=None,
            )
            if yr_meta.get("imdb_id") or yr_meta.get("tmdb_id") or yr_meta.get("kitsu_id") or yr_meta.get("anilist_id"):
                meta = dict(yr_meta)
                is_matched = True

        if not is_matched and allow_type_fallback and not explicit_id and norm_t:
            has_ep = bool(season is not None or episode is not None)
            for fb_type in _v_fallback_types(media_type, has_ep):
                fb_is_ani_mov = (fb_type == "anime" and not has_ep)
                fb_is_asian_mov = (fb_type == "asian_drama" and not has_ep)
                fb_meta = await _resolve_video_metadata(
                    eff_title, year=year, media_type=fb_type,
                    is_anime_movie=fb_is_ani_mov, is_asian_movie=fb_is_asian_mov,
                    season=season, episode=episode, hints=hints, explicit_id=None,
                    allow_type_fallback=False,
                )
                if fb_meta.get("imdb_id") or fb_meta.get("tmdb_id") or fb_meta.get("kitsu_id") or fb_meta.get("anilist_id"):
                    fb_meta = dict(fb_meta)
                    fb_meta["resolved_media_type"] = fb_type
                    fb_meta["resolved_is_anime_movie"] = fb_is_ani_mov
                    fb_meta["resolved_is_asian_movie"] = fb_is_asian_mov
                    meta = fb_meta
                    is_matched = True
                    break

        VIDEO_META_CACHE.set(cache_key, meta)
        # Only persist positive matches to MongoDB (prevents transient API timeouts from poisoning cache)
        if is_matched:
            try:
                await db.set_video_meta_cache(cache_key, meta)
            except Exception:
                pass
        return meta

    task = asyncio.create_task(_fetch())
    _VIDEO_META_INFLIGHT[cache_key] = task
    try:
        return await task
    finally:
        _VIDEO_META_INFLIGHT.pop(cache_key, None)


# ------------------------------------------------------------------------------
# WebDAV Virtual Folder Tree & Memory Sync
# ------------------------------------------------------------------------------

def _v_get_source_folder(source_key=None, chat_id=None, fallback=None):
    sources = (VIDEO_STATE.get("config") or {}).get("sources", [])
    skey = str(source_key or "")
    cid_s = str(chat_id or "")
    for s in sources:
        if skey and str(s.get("key") or "") == skey:
            return _v_sanitize_dav(s.get("title") or skey) or "Cinema"
    for s in sources:
        if cid_s and str(s.get("chat_id") or "") == cid_s:
            return _v_sanitize_dav(s.get("title") or cid_s) or "Cinema"
    return _v_sanitize_dav(fallback or (f"Chat {cid_s}" if cid_s else "Cinema"))


def _v_quality_bucket(item: dict) -> str:
    res = item.get("resolution") or "SD"
    if res == "2160p":
        return "01 - 4K UHD (2160p)"
    if res in ("1440p", "1080p"):
        return "02 - Full HD (1080p)"
    if res == "720p":
        return "03 - HD (720p)"
    return "04 - SD & Other"


def _v_refresh_source_chat_set():
    uid = get_current_tenant_uid() or int(VIDEO_STATE.get("owner_user_id") or 0)
    for cid in list(_VIDEO_CHAT_TENANTS.keys()):
        _VIDEO_CHAT_TENANTS[cid].discard(uid)
        if not _VIDEO_CHAT_TENANTS[cid]:
            _VIDEO_CHAT_TENANTS.pop(cid, None)
    cfg = VIDEO_STATE.get("config") or {}
    if cfg.get("enabled") and cfg.get("auto_scan_new", False):
        for s in cfg.get("sources", []):
            if s.get("enabled", True) and s.get("chat_id"):
                _VIDEO_CHAT_TENANTS.setdefault(int(s["chat_id"]), set()).add(uid)
    VIDEO_SOURCE_CHAT_IDS.clear()
    VIDEO_SOURCE_CHAT_IDS.update(_VIDEO_CHAT_TENANTS.keys())

def _v_normalize_lookup_id(raw_id: str) -> str:
    s = str(raw_id or "").strip()
    if not s:
        return s
    parts = s.split(":")
    p0 = parts[0].lower()
    if p0.startswith("tt") and p0[2:].isdigit():
        parts[0] = p0
        return ":".join(parts)
    if p0 in ("tmdb", "kitsu", "anilist"):
        parts[0] = p0
        if p0 == "tmdb" and len(parts) >= 3 and parts[1].lower() in ("movie", "tv", "series"):
            return ":".join(["tmdb", *parts[2:]])
        return ":".join(parts)
    return s

# ------------------------------------------------------------------------------
# Message Inspection, History Scanner & Live Listener
# ------------------------------------------------------------------------------

def _v_is_zip_message(msg) -> bool:
    if not msg or getattr(msg, "empty", False):
        return False
    doc = getattr(msg, "document", None)
    if not doc:
        return False
    fname = getattr(doc, "file_name", None) or ""
    cap = getattr(msg, "caption", None) or getattr(msg, "text", None) or ""
    return _v_is_zip_filename(fname, cap) and int(getattr(doc, "file_size", 0) or 0) >= 64

def _v_is_subtitle_message(msg) -> bool:
    if not msg or getattr(msg, "empty", False):
        return False
    doc = getattr(msg, "document", None)
    if not doc:
        return False
    fname = getattr(doc, "file_name", None) or ""
    sz = int(getattr(doc, "file_size", 0) or 0)
    return _v_is_subtitle_filename(fname) and 0 < sz <= 10_000_000


_V_NON_VIDEO_EXTS = frozenset({
    "pdf", "epub", "apk", "exe", "dmg", "msi", "deb", "rpm", "img",
    "jpg", "jpeg", "png", "webp", "gif", "bmp", "svg", "txt", "nfo", "srt",
    "ass", "ssa", "vtt", "sub", "idx", "json", "xml", "html", "csv", "doc",
    "docx", "xls", "xlsx", "ppt", "pptx", "tar", "gz", "bz2", "xz",
})
_V_VIDEO_HINT_RE = re.compile(
    r"\b(?:2160p|1440p|1080p|720p|480p|4k|uhd|bluray|blu-?ray|bdrip|brrip|"
    r"web-?dl|webrip|hdrip|hdtv|remux|x264|x265|h\.?264|h\.?265|hevc|av1|"
    r"dual\s*audio|multi\s*audio|mkv|mp4|s\d{1,2}[._\s-]*e\d{1,3})\b",
    re.I,
)


def _v_safe_ext(fname: str) -> str:
    if not fname or "." not in fname:
        return ""
    tail = fname.rsplit(".", 1)[-1].strip().lower()
    return tail if (1 <= len(tail) <= 6 and tail.isalnum()) else ""


def _v_caption_looks_like_video(fname: str, cap: str, size_bytes: int, mime: str) -> bool:
    if size_bytes < 20 * 1024 * 1024:
        return False
    if mime and not (mime.startswith("video/") or mime in ("application/octet-stream", "application/x-matroska", "binary/octet-stream")):
        return False
    ext = _v_safe_ext(fname)
    if ext and (ext in VIDEO_AUDIO_ONLY_EXTS or ext in _V_NON_VIDEO_EXTS):
        return False
    return bool(_V_VIDEO_HINT_RE.search(f"{fname} {cap}"))


def _v_is_video_message(msg) -> bool:
    if not msg or getattr(msg, "empty", False):
        return False
    vid = getattr(msg, "video", None)
    if vid:
        return int(getattr(vid, "file_size", 0) or 0) > 0
    doc = getattr(msg, "document", None)
    if not doc:
        return False
    mime = (getattr(doc, "mime_type", None) or "").lower()
    fname = getattr(doc, "file_name", None) or ""
    cap = getattr(msg, "caption", None) or getattr(msg, "text", None) or ""
    size_bytes = int(getattr(doc, "file_size", 0) or 0)
    if _v_is_split_video_any(fname, cap):
        return size_bytes > 0
    ext = _v_safe_ext(fname)
    if ext in VIDEO_AUDIO_ONLY_EXTS:
        return False
    if ext in VIDEO_FILE_EXTS or mime.startswith("video/") or mime == "application/x-matroska":
        return size_bytes > 0
    return _v_caption_looks_like_video(fname, cap, size_bytes, mime)


def _v_raw_msg_is_candidate(rm) -> bool:
    media = getattr(rm, "media", None)
    doc = getattr(media, "document", None)
    if not doc:
        return False
    mime = (getattr(doc, "mime_type", None) or "").lower()
    cap = getattr(rm, "message", None) or ""
    size_bytes = int(getattr(doc, "size", 0) or getattr(doc, "file_size", 0) or 0)
    attrs = getattr(doc, "attributes", None) or []
    fname = ""
    has_video_attr = False
    for a in attrs:
        if isinstance(a, raw.types.DocumentAttributeFilename):
            fname = getattr(a, "file_name", "") or ""
        elif isinstance(a, raw.types.DocumentAttributeVideo):
            if not getattr(a, "round_message", False):
                has_video_attr = True
    if _v_is_subtitle_filename(fname):
        return True
    ext = _v_safe_ext(fname)
    if ext in VIDEO_AUDIO_ONLY_EXTS:
        return False
    return (
        has_video_attr
        or mime.startswith("video/")
        or mime == "application/x-matroska"
        or ext in VIDEO_FILE_EXTS
        or _v_is_split_video_any(fname, cap)
        or _v_is_zip_filename(fname, cap)
        or _v_caption_looks_like_video(fname, cap, size_bytes, mime)
    )


def _v_build_tg_msg_link(chat_id: int, msg_id: int, topic_id=None, username: str = "") -> str:
    uname = str(username or "").strip().lstrip("@")
    mid = int(msg_id or 0)
    tid = int(topic_id) if topic_id else 0
    if uname:
        return f"https://t.me/{uname}/{tid}/{mid}" if tid > 1 else f"https://t.me/{uname}/{mid}"
    cid_s = str(int(chat_id or 0))
    if cid_s.startswith("-100"):
        bare = cid_s[4:]
        return f"https://t.me/c/{bare}/{tid}/{mid}" if tid > 1 else f"https://t.me/c/{bare}/{mid}"
    return f"chat:{cid_s}#{mid}"


def _v_describe_raw_skip(rm):
    """Returns skip diagnostic metadata for skipped files/documents, or None for plain text/stickers/photos."""
    media = getattr(rm, "media", None)
    doc = getattr(media, "document", None)
    if not doc:
        return None
    attrs = getattr(doc, "attributes", None) or []
    fname = ""
    is_sticker = False
    is_animated = False
    is_voice = False
    is_round = False
    for a in attrs:
        if isinstance(a, raw.types.DocumentAttributeFilename):
            fname = _v_decode_percent(getattr(a, "file_name", "") or "").strip()
        elif isinstance(a, raw.types.DocumentAttributeSticker):
            is_sticker = True
        elif isinstance(a, raw.types.DocumentAttributeAnimated):
            is_animated = True
        elif isinstance(a, raw.types.DocumentAttributeAudio) and getattr(a, "voice", False):
            is_voice = True
        elif isinstance(a, raw.types.DocumentAttributeVideo) and getattr(a, "round_message", False):
            is_round = True
    if is_sticker or is_animated or is_voice or is_round:
        return None

    mime = (getattr(doc, "mime_type", None) or "").lower()
    size_bytes = int(getattr(doc, "size", 0) or getattr(doc, "file_size", 0) or 0)
    ext = _v_safe_ext(fname)
    cap = (getattr(rm, "message", None) or "").strip()

    if size_bytes <= 0:
        reason = "Empty file (0 bytes)"
    elif ext in VIDEO_AUDIO_ONLY_EXTS:
        reason = f"Audio-only file (.{ext}) — skipped by Stremio video scanner"
    elif ext in ("rar", "7z", "tar", "gz", "bz2", "xz"):
        reason = f"Unsupported archive format (.{ext}) — only .zip / .zip.001 is streamable"
    elif ext in _V_NON_VIDEO_EXTS:
        if ext in ("jpg", "jpeg", "png", "webp", "gif", "bmp", "svg") and size_bytes < 5 * 1024 * 1024:
            return None
        reason = f"Non-video document (.{ext})"
    elif size_bytes < 20 * 1024 * 1024:
        reason = f"Not recognized as video (ext=.{ext or 'none'}, mime={mime or 'none'}, size < 20 MB)"
    else:
        reason = f"Unrecognized video format (ext=.{ext or 'none'}, mime={mime or 'none'}, no video quality tag in name/caption)"

    return {
        "file_name": fname or (cap.splitlines()[0][:120] if cap else f"document_{getattr(rm, 'id', 0)}"),
        "mime_type": mime,
        "size_bytes": size_bytes,
        "reason": reason,
    }

async def _v_get_history_client():
    owner_id = get_current_tenant_uid() or int(VIDEO_STATE.get("owner_user_id") or 0)
    if owner_id:
        uclient = await ensure_user_client(owner_id)
        if uclient and getattr(uclient, "is_connected", False):
            await _v_bind_listeners()
            return uclient
        return None
    for uid in (ADMINS or []):
        uclient = await ensure_user_client(int(uid))
        if uclient and getattr(uclient, "is_connected", False):
            VIDEO_STATE["owner_user_id"] = int(uid)
            await _v_bind_listeners()
            return uclient
    return None

async def _v_gather_split_parts_window(client, chat_id: int, seed_msg, seed_fname: str, seed_caption: str = "", meta_out: dict = None):
    """
    Jumble- & interleave-aware split gatherer supporting .mkv.001/.zip.001 AND _part001.zip.
    Handles:
      - Out-of-order single uploads (.003, .001, .002) including wider gaps
      - Back-to-back same-name episodes (S01E01 001..008 then S01E02 001..005)
      - Interleaved parallel same-name uploads via media_group_id / caption / FIFO open-run tracking
    """
    sp = _v_parse_split_info(seed_fname, seed_caption)
    if not sp or client is None:
        return None, 0, seed_fname, False
    norm_key, seed_pnum, stripped_name, is_zip = sp
    owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
    seed_id = int(seed_msg.id)
    found_by_mid = {}

    seed_med = getattr(seed_msg, "document", None) or getattr(seed_msg, "video", None)
    seed_sz = int(getattr(seed_med, "file_size", 0) or 0) if seed_med else 0
    if seed_sz > 0:
        found_by_mid[seed_id] = {
            "part": seed_pnum,
            "size": seed_sz,
            "caption": seed_caption or "",
            "mgid": getattr(seed_msg, "media_group_id", None),
        }

    async def _scan_ids(id_list):
        if not id_list:
            return
        for attempt in range(3):
            if VIDEO_STATE["stop_requested"]:
                return
            try:
                await _v_pace_client(client, base_gap=0.75)
                if VIDEO_STATE["stop_requested"]:
                    return
                msgs = await client.get_messages(chat_id, id_list)
                if "_tg_mark_client_ok" in globals():
                    _tg_mark_client_ok(client, base_gap=0.75)
                if not isinstance(msgs, list):
                    msgs = [msgs]
                for m in msgs:
                    if not m or getattr(m, "empty", False):
                        continue
                    med = getattr(m, "document", None) or getattr(m, "video", None)
                    if not med:
                        continue
                    fn = getattr(med, "file_name", None) or ""
                    cap = getattr(m, "caption", None) or getattr(m, "text", None) or ""
                    inf = _v_parse_split_info(fn, cap)
                    if inf and inf[0] == norm_key:
                        sz = int(getattr(med, "file_size", 0) or 0)
                        if sz > 0:
                            found_by_mid[int(m.id)] = {
                                "part": inf[1],
                                "size": sz,
                                "caption": cap,
                                "mgid": getattr(m, "media_group_id", None),
                            }
                return
            except Exception as exc:
                fw_s = _v_extract_flood_seconds(exc)
                if fw_s > 0:
                    await _video_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                    continue
                logger.warning(f"[VideoAddon] Split gather failed for {chat_id} near #{seed_msg.id}: {exc}")
                return

    def _cap_ep_key(cap_txt: str):
        if not cap_txt:
            return None
        s_c, e1_c, _ = _v_extract_inner_se(cap_txt, is_multi_pack=False)
        return (s_c or 1, e1_c) if e1_c is not None else None

    def _is_run_closed(r: dict) -> bool:
        if 1 not in r or len(r) < 2:
            return False
        max_p = max(r.keys())
        return r[max_p]["size"] < int(r[1]["size"] * 0.95)

    def _segment_runs():
        # Count occurrences of each part number in the window to detect interleaved parallel uploads
        part_counts = {}
        for rec in found_by_mid.values():
            part_counts[rec["part"]] = part_counts.get(rec["part"], 0) + 1

        runs = []  # list of dicts: pnum -> {"msg_id", "size", "caption", "mgid", "epk"}
        for mid in sorted(found_by_mid.keys()):
            rec = found_by_mid[mid]
            pnum, sz, mgid = rec["part"], rec["size"], rec.get("mgid")
            epk = _cap_ep_key(rec.get("caption") or "")
            entry = {"msg_id": mid, "size": sz, "caption": rec.get("caption") or "", "mgid": mgid, "epk": epk}

            target = None
            # 1. Exact Telegram album (media_group_id) match
            if mgid is not None:
                for r in runs:
                    if pnum not in r and any(v.get("mgid") == mgid for v in r.values()):
                        target = r
                        break

            # 2. Exact SxxExx caption match
            if target is None and epk is not None:
                for r in reversed(runs):
                    if pnum not in r and any(v.get("epk") == epk for v in r.values()):
                        target = r
                        break

            # 3. Open-run slot matching (FIFO when interleaved duplicates exist; nearest otherwise)
            if target is None:
                if pnum == 1:
                    # Only attach part 1 to an existing run if it has NO part 1 yet (e.g. .002 arrived before .001)
                    elig = [
                        r for r in runs
                        if 1 not in r
                        and (mid - max(v["msg_id"] for v in r.values())) <= 40
                    ]
                    if elig:
                        target = elig[-1]
                else:
                    elig = [
                        r for r in runs
                        if pnum not in r
                        and not _is_run_closed(r)
                        and (mid - max(v["msg_id"] for v in r.values())) <= 60
                        and (epk is None or not any(v.get("epk") and v.get("epk") != epk for v in r.values()))
                    ]
                    if elig:
                        # Multiple copies of this part number -> interleaved parallel uploads -> FIFO (oldest open run)
                        # Single copy -> sequential upload (or abandoned earlier .001) -> nearest (latest open run)
                        target = elig[0] if (len(elig) > 1 and part_counts.get(pnum, 0) > 1) else elig[-1]

            if target is None:
                target = {}
                runs.append(target)
            target[pnum] = entry

        for r_idx, r in enumerate(runs):
            if any(v["msg_id"] == seed_id for v in r.values()):
                return runs, r_idx, r
        return runs, -1, {}

    win_start = max(1, seed_id - _V_SPLIT_SCAN_WINDOW)
    win_end = seed_id + _V_SPLIT_SCAN_WINDOW
    await _scan_ids(list(range(win_start, win_end + 1)))

    # Extend backward if run hasn't reached part 1 (allow 2 gap hops for non-contiguous uploads)
    back_misses = 0
    for _ in range(6):
        if VIDEO_STATE["stop_requested"] or win_start <= 1:
            break
        runs, r_idx, cur_run = _segment_runs()
        if not cur_run or 1 in cur_run or (r_idx > 0 and _is_run_closed(runs[r_idx - 1])):
            break
        prev_end = win_start - 1
        win_start = max(1, prev_end - _V_SPLIT_SCAN_WINDOW + 1)
        before_n = len(found_by_mid)
        await _scan_ids(list(range(win_start, prev_end + 1)))
        if len(found_by_mid) == before_n:
            back_misses += 1
            if back_misses >= 2:
                break
        else:
            back_misses = 0

    # Extend forward if run is still open/incomplete or touches the window edge
    fwd_misses = 0
    for _ in range(8):
        if VIDEO_STATE["stop_requested"]:
            break
        runs, r_idx, cur_run = _segment_runs()
        if not cur_run or len(cur_run) >= 100 or _is_run_closed(cur_run):
            break
        cnums = sorted(cur_run.keys())
        has_gap = (len(cnums) == 1) or (cnums != list(range(1, cnums[-1] + 1)))
        max_mid = max(p["msg_id"] for p in cur_run.values())
        if not has_gap and (r_idx < len(runs) - 1 or max_mid < win_end - 2):
            break
        nxt_start = win_end + 1
        win_end = nxt_start + _V_SPLIT_SCAN_WINDOW - 1
        before_n = len(found_by_mid)
        await _scan_ids(list(range(nxt_start, win_end + 1)))
        if len(found_by_mid) == before_n:
            fwd_misses += 1
            if fwd_misses >= 2:
                break
        else:
            fwd_misses = 0

    runs, _, parts_by_num = _segment_runs()
    nums = sorted(parts_by_num.keys())
    if isinstance(meta_out, dict):
        meta_out["all_found"] = dict(found_by_mid)
        meta_out["runs"] = runs
        meta_out["found_parts"] = nums

    if len(parts_by_num) < 2:
        if isinstance(meta_out, dict):
            meta_out["fail_reason"] = f"Incomplete split file — only found part {nums or [seed_pnum]} (missing other part(s))"
        logger.debug(f"[VideoAddon] Split '{stripped_name}' has only {len(parts_by_num)} part(s) so far.")
        return None, 0, stripped_name, is_zip
    if nums != list(range(1, len(nums) + 1)):
        if isinstance(meta_out, dict):
            meta_out["fail_reason"] = f"Incomplete split sequence — found parts {nums} (missing gap/part 1)"
        logger.warning(f"[VideoAddon] Incomplete split '{stripped_name}' in {chat_id}: found parts {nums}")
        return None, 0, stripped_name, is_zip

    if isinstance(meta_out, dict):
        caps = [parts_by_num[n]["caption"].strip() for n in nums if parts_by_num[n].get("caption", "").strip()]
        meta_out["caption"] = "\n".join(dict.fromkeys(caps))

    parts_map = []
    cum = 0
    for n in nums:
        p = parts_by_num[n]
        sz = p["size"]
        parts_map.append({"msg_id": p["msg_id"], "start": cum, "end": cum + sz, "size": sz})
        cum += sz
    return parts_map, cum, stripped_name, is_zip

# --- Zip64-Aware STORED Entry Resolver ---
def _v_u16(b, o): return int.from_bytes(b[o:o + 2], "little")
def _v_u32(b, o): return int.from_bytes(b[o:o + 4], "little")
def _v_u64(b, o): return int.from_bytes(b[o:o + 8], "little")


def _v_zip64_extra(extra, uncomp, comp, need_offset=False, offset=0):
    i = 0
    while i + 4 <= len(extra):
        hid, hsz = _v_u16(extra, i), _v_u16(extra, i + 2)
        body = extra[i + 4:i + 4 + hsz]
        if hid == 0x0001:
            vals = [_v_u64(body, j) for j in range(0, (len(body) // 8) * 8, 8)]
            k = 0
            if uncomp == 0xFFFFFFFF and k < len(vals):
                uncomp = vals[k]; k += 1
            if comp == 0xFFFFFFFF and k < len(vals):
                comp = vals[k]; k += 1
            if need_offset and offset == 0xFFFFFFFF and k < len(vals):
                offset = vals[k]; k += 1
            break
        i += 4 + hsz
    return uncomp, comp, offset


def _v_parse_local_zip_hdr(buf):
    if len(buf) < 30 or buf[:4] != b"PK\x03\x04":
        return None
    flag, method = _v_u16(buf, 6), _v_u16(buf, 8)
    comp, uncomp = _v_u32(buf, 18), _v_u32(buf, 22)
    nlen, elen = _v_u16(buf, 26), _v_u16(buf, 28)
    name = buf[30:30 + nlen].decode("utf-8", "ignore")
    extra = buf[30 + nlen:30 + nlen + elen]
    if uncomp == 0xFFFFFFFF or comp == 0xFFFFFFFF:
        uncomp, comp, _ = _v_zip64_extra(extra, uncomp, comp)
    return {
        "method": method,
        "name": name,
        "data_offset": 30 + nlen + elen,
        "size": uncomp,
        "comp_size": comp,
        "has_descriptor": bool(flag & 0x08),
    }


async def _v_resolve_zip64_entries(zip_read, zip_size: int, depth: int = 0, diag: dict = None):
    import zlib
    entries = []

    async def _unwrap_stored_nested_zip(d_off: int, inner_size: int):
        if depth >= 2 or inner_size < 64 or d_off + inner_size > zip_size:
            return
        async def _inner_read(off, length, _base=d_off, _lim=inner_size):
            if off < 0 or off >= _lim or length <= 0:
                return b""
            return await zip_read(_base + off, min(length, _lim - off))
        if not (await _inner_read(0, 4)).startswith(b"PK"):
            return
        for ne in await _v_resolve_zip64_entries(_inner_read, inner_size, depth=depth + 1):
            rec = dict(ne)
            if rec.get("outer_method") == 8:
                rec["outer_offset"] = d_off + int(rec.get("outer_offset") or 0)
            else:
                rec["data_offset"] = d_off + int(rec.get("data_offset") or 0)
            entries.append(rec)

    async def _unwrap_deflated_nested_zip(d_off: int, outer_comp: int, outer_uncomp: int):
        if depth >= 1 or outer_comp < 32 or d_off + outer_comp > zip_size:
            return
        try:
            peek_raw = await zip_read(d_off, min(65536, outer_comp))
            if not peek_raw:
                return
            inf = zlib.decompressobj(-zlib.MAX_WBITS).decompress(peek_raw, 65536)
            ilh = _v_parse_local_zip_hdr(inf)
            if not ilh or ilh["method"] not in (0, 8):
                return
            base_f = ilh["name"].split("/")[-1].split("\\")[-1]
            if not base_f or base_f.startswith("._"):
                return
            ext = base_f.rsplit(".", 1)[-1].lower() if "." in base_f else ""
            if ext not in VIDEO_FILE_EXTS:
                return
            est_size = ilh["size"] if ilh["size"] > 0 else max(0, outer_uncomp - ilh["data_offset"])
            if est_size <= 0:
                return
            entries.append({
                "name": ilh["name"],
                "base": base_f,
                "ext": ext,
                "data_offset": d_off,
                "size": est_size,
                "method": ilh["method"],
                "comp_size": ilh["comp_size"] if ilh["method"] == 8 else est_size,
                "outer_method": 8,
                "outer_offset": d_off,
                "outer_comp_size": outer_comp,
                "inner_skip": ilh["data_offset"],
            })
        except Exception:
            return

    tail_len = min(262144, zip_size)
    tail_base = zip_size - tail_len
    tail = await zip_read(tail_base, tail_len)
    if (not tail or tail.rfind(b"PK\x05\x06") < 0) and zip_size > tail_len:
        tail_len = min(524288, zip_size)
        tail_base = zip_size - tail_len
        tail = await zip_read(tail_base, tail_len)

    if diag is not None:
        diag["tail_len"] = len(tail) if tail else 0

    if tail:
        eocd = tail.rfind(b"PK\x05\x06")
        if diag is not None:
            diag["eocd_ok"] = (eocd >= 0)
        if eocd >= 0 and eocd + 22 <= len(tail):
            cd_size = _v_u32(tail, eocd + 12)
            cd_offset = _v_u32(tail, eocd + 16)
            z64loc = tail.rfind(b"PK\x06\x07", 0, eocd)
            if (cd_offset == 0xFFFFFFFF or cd_size == 0xFFFFFFFF) and z64loc >= 0 and z64loc + 20 <= len(tail):
                z64_off = _v_u64(tail, z64loc + 8)
                rel = z64_off - tail_base
                z64_buf = tail[rel:rel + 56] if (0 <= rel and rel + 56 <= len(tail)) else await zip_read(z64_off, 56)
                if len(z64_buf) >= 56 and z64_buf[:4] == b"PK\x06\x06":
                    cd_size = _v_u64(z64_buf, 40)
                    cd_offset = _v_u64(z64_buf, 48)
            rel_cd = cd_offset - tail_base
            if 0 <= rel_cd and rel_cd + cd_size <= len(tail):
                cd_buf = tail[rel_cd:rel_cd + cd_size]
            elif cd_size > 0 and cd_offset < zip_size:
                cd_buf = await zip_read(cd_offset, min(cd_size, 4 * 1024 * 1024))
            else:
                cd_buf = b""

            cd_candidates = []
            cd_total, cd_methods, cd_enc, cd_samples = 0, set(), 0, []
            pos = 0
            while pos + 46 <= len(cd_buf) and cd_buf[pos:pos + 4] == b"PK\x01\x02":
                cd_total += 1
                flag = _v_u16(cd_buf, pos + 8)
                method = _v_u16(cd_buf, pos + 10)
                comp, uncomp = _v_u32(cd_buf, pos + 20), _v_u32(cd_buf, pos + 24)
                nlen, elen, clen = _v_u16(cd_buf, pos + 28), _v_u16(cd_buf, pos + 30), _v_u16(cd_buf, pos + 32)
                loc_off = _v_u32(cd_buf, pos + 42)
                name = cd_buf[pos + 46:pos + 46 + nlen].decode("utf-8", "ignore")
                extra = cd_buf[pos + 46 + nlen:pos + 46 + nlen + elen]
                if uncomp == 0xFFFFFFFF or comp == 0xFFFFFFFF or loc_off == 0xFFFFFFFF:
                    uncomp, comp, loc_off = _v_zip64_extra(extra, uncomp, comp, need_offset=True, offset=loc_off)
                pos += 46 + nlen + elen + clen
                if not name.endswith(("/", "\\")):
                    cd_methods.add(method)
                    if flag & 0x01:
                        cd_enc += 1
                    if len(cd_samples) < 4:
                        _bn = name.split("/")[-1].split("\\")[-1]
                        _ex = _bn.rsplit(".", 1)[-1].lower() if "." in _bn else "?"
                        cd_samples.append(f"{_bn[:24]}..[{_ex}](m={method},sz={uncomp})")
                phys_sz = uncomp if method == 0 else comp
                if (flag & 0x01) or method not in (0, 8) or uncomp <= 0 or phys_sz <= 0:
                    continue
                if name.endswith(("/", "\\")) or "__MACOSX/" in name:
                    continue
                base_f = name.split("/")[-1].split("\\")[-1]
                if not base_f or base_f.startswith("._"):
                    continue
                ext = _v_safe_ext(base_f)
                if ext in VIDEO_FILE_EXTS or (ext == "zip" and depth < 2):
                    cd_candidates.append((method, comp, uncomp, loc_off, name, base_f, ext, phys_sz))
                elif uncomp >= 50 * 1024 * 1024 and ext not in VIDEO_AUDIO_ONLY_EXTS and ext not in _V_NON_VIDEO_EXTS:
                    cd_candidates.append((method, comp, uncomp, loc_off, name, f"{base_f}.mkv", "mkv", phys_sz))

            if diag is not None:
                diag.update({
                    "cd_total": cd_total,
                    "cd_candidates": len(cd_candidates),
                    "methods": sorted(cd_methods),
                    "encrypted": cd_enc,
                    "samples": cd_samples,
                })

            lh_sem = asyncio.Semaphore(4)

            async def _probe_cd(rec):
                method, comp, uncomp, loc_off, name, base_f, ext, phys_sz = rec
                async with lh_sem:
                    lh_buf = await zip_read(loc_off, min(4096, zip_size - loc_off))
                lh = _v_parse_local_zip_hdr(lh_buf)
                if not lh:
                    return None
                d_off = loc_off + lh["data_offset"]
                if d_off + phys_sz > zip_size:
                    return None
                return (method, comp, uncomp, d_off, name, base_f, ext, phys_sz)

            probed = await asyncio.gather(*(_probe_cd(r) for r in cd_candidates))
            for item_p in probed:
                if not item_p:
                    continue
                method, comp, uncomp, d_off, name, base_f, ext, phys_sz = item_p
                if ext == "zip":
                    if method == 0:
                        await _unwrap_stored_nested_zip(d_off, uncomp)
                    else:
                        await _unwrap_deflated_nested_zip(d_off, comp, uncomp)
                else:
                    entries.append({
                        "name": name,
                        "base": base_f,
                        "ext": ext,
                        "data_offset": d_off,
                        "size": uncomp,
                        "method": method,
                        "comp_size": phys_sz,
                    })

    if not entries:
        head = await zip_read(0, min(65536, zip_size))
        lh = _v_parse_local_zip_hdr(head)
        if lh and lh["method"] in (0, 8) and lh["size"] > 0 and not lh["has_descriptor"]:
            phys_sz = lh["size"] if lh["method"] == 0 else lh["comp_size"]
            if phys_sz > 0 and lh["data_offset"] + phys_sz <= zip_size:
                base_f = lh["name"].split("/")[-1].split("\\")[-1]
                if not base_f.startswith("._"):
                    ext = _v_safe_ext(base_f)
                    if ext in VIDEO_FILE_EXTS or (lh["size"] >= 50 * 1024 * 1024 and ext != "zip" and ext not in VIDEO_AUDIO_ONLY_EXTS and ext not in _V_NON_VIDEO_EXTS):
                        use_ext = ext if ext in VIDEO_FILE_EXTS else "mkv"
                        use_base = base_f if ext in VIDEO_FILE_EXTS else f"{base_f}.mkv"
                        entries.append({
                            "name": lh["name"],
                            "base": use_base,
                            "ext": use_ext,
                            "data_offset": lh["data_offset"],
                            "size": lh["size"],
                            "method": lh["method"],
                            "comp_size": phys_sz,
                        })
                    elif ext == "zip" and depth < 2:
                        if lh["method"] == 0:
                            await _unwrap_stored_nested_zip(lh["data_offset"], lh["size"])
                        else:
                            await _unwrap_deflated_nested_zip(lh["data_offset"], phys_sz, lh["size"])

    # Collapse zipped DVD VIDEO_TS (VTS_XX_1..N.VOB) or Blu-ray BDMV folders into 1 main-feature entry
    if depth == 0 and len(entries) > 1:
        vts_re = re.compile(r"^(?:.*/)?VTS_(\d{2})_([1-9]\d*)\.VOB$", re.I)
        dvd_vob_re = re.compile(r"^(?:.*/)?(?:VIDEO_TS\.VOB|VTS_\d{2}_\d+\.VOB)$", re.I)
        vts_groups = {}
        for e in entries:
            if int(e.get("method") or 0) == 0 and int(e.get("outer_method") or 0) == 0:
                m = vts_re.match(str(e.get("name") or e.get("base") or ""))
                if m:
                    vts_groups.setdefault(m.group(1), []).append((int(m.group(2)), e))
        if vts_groups:
            best_ts, best_list = max(vts_groups.items(), key=lambda kv: sum(int(x[1]["size"]) for x in kv[1]))
            best_list.sort(key=lambda x: (x[0], int(x[1]["data_offset"])))
            vobs = [x[1] for x in best_list]
            total_vob_sz = sum(int(v["size"]) for v in vobs)
            if len(vobs) >= 2 and total_vob_sz >= 10 * 1024 * 1024:
                contiguous = all(
                    int(vobs[i]["data_offset"]) + int(vobs[i]["size"]) == int(vobs[i + 1]["data_offset"])
                    for i in range(len(vobs) - 1)
                )
                combined = {
                    "name": f"VTS_{best_ts}.vob",
                    "base": f"VTS_{best_ts}.vob",
                    "ext": "vob",
                    "data_offset": int(vobs[0]["data_offset"]),
                    "size": total_vob_sz,
                    "method": 0,
                    "comp_size": total_vob_sz,
                    "iso_slices": None if contiguous else [[int(v["data_offset"]), int(v["size"])] for v in vobs],
                    "use_archive_name": True,
                }
                entries = [e for e in entries if not dvd_vob_re.match(str(e.get("name") or e.get("base") or ""))]
                entries.insert(0, combined)
        else:
            bd_m2ts = [e for e in entries if "BDMV/STREAM/" in f"/{str(e.get('name') or '').upper()}" and e.get("ext") == "m2ts"]
            if len(bd_m2ts) >= 2:
                main_m2ts = max(bd_m2ts, key=lambda x: int(x.get("size") or 0))
                if int(main_m2ts.get("size") or 0) >= 50 * 1024 * 1024:
                    main_copy = dict(main_m2ts)
                    main_copy["use_archive_name"] = True
                    entries = [e for e in entries if e not in bd_m2ts]
                    entries.insert(0, main_copy)
    return entries

async def _v_extract_iso_main_feature(iso_read, iso_size: int):
    """
    Pure-Python ISO-9660 + UDF 1.02 reader for DVD9/Blu-ray .iso images.
    Skips DVD menu clips (VIDEO_TS.VOB / VTS_*_0.VOB) and returns the main movie VOB/M2TS byte range(s).
    """
    if iso_size < 0x8800:
        return None

    def _pick_disc_feature(files):
        # 1. DVD-Video: group VTS_XX_1..N.VOB (explicitly skips _0.VOB menus & VIDEO_TS.VOB)
        vts_groups = {}
        for path_u, off, sz in files:
            m = re.match(r"^(?:.*/)?VIDEO_TS/VTS_(\d{2})_([1-9]\d*)\.VOB$", path_u)
            if m and sz > 0 and off >= 0 and off + sz <= iso_size:
                vts_groups.setdefault(m.group(1), []).append((int(m.group(2)), off, sz))
        if vts_groups:
            best_ts, best_list = max(vts_groups.items(), key=lambda kv: sum(x[2] for x in kv[1]))
            best_list.sort(key=lambda x: (x[0], x[1]))
            total_sz = sum(x[2] for x in best_list)
            if total_sz >= 10 * 1024 * 1024:
                contiguous = all(
                    best_list[i][1] + best_list[i][2] == best_list[i + 1][1]
                    for i in range(len(best_list) - 1)
                )
                return {
                    "ext": "vob",
                    "offset": best_list[0][1],
                    "size": total_sz,
                    "slices": None if contiguous else [[x[1], x[2]] for x in best_list],
                    "label": f"VIDEO_TS VTS_{best_ts} ({len(best_list)} VOBs)",
                }

        # 2. Blu-ray: largest BDMV/STREAM/*.m2ts
        m2ts = [
            (p, off, sz)
            for p, off, sz in files
            if p.endswith(".M2TS") and "BDMV/STREAM/" in f"/{p}" and sz >= 50 * 1024 * 1024 and off + sz <= iso_size
        ]
        if m2ts:
            best_p, b_off, b_sz = max(m2ts, key=lambda x: x[2])
            return {
                "ext": "m2ts",
                "offset": b_off,
                "size": b_sz,
                "slices": None,
                "label": f"BDMV {best_p.rsplit('/', 1)[-1]}",
            }
        return None

    # Prefetch ISO-9660 VDS and UDF AVDP in parallel (saves ~0.8-0.9s on high-latency indexes)
    prefetched_avdp = b""
    if iso_size > 0x80800:
        _r0, _r1 = await asyncio.gather(
            iso_read(0x8000, min(32768, iso_size - 0x8000)),
            iso_read(256 * 2048, 2048),
            return_exceptions=True,
        )
        vds = _r0 if isinstance(_r0, (bytes, bytearray)) else b""
        prefetched_avdp = _r1 if isinstance(_r1, (bytes, bytearray)) else b""
    else:
        vds = await iso_read(0x8000, min(32768, iso_size - 0x8000))

    # --- A. ISO-9660 Bridge reader (handles ~99% of DVD9 ISOs in 3 tiny reads) ---
    try:
        pvd = None
        for sec_off in range(0, len(vds) - 2047, 2048):
            dtype = vds[sec_off]
            if vds[sec_off + 1:sec_off + 6] != b"CD001":
                continue
            if dtype == 1:
                pvd = vds[sec_off:sec_off + 2048]
                break
            if dtype == 255:
                break

        if pvd is not None:
            root_lba = _v_u32(pvd, 158)
            root_len = _v_u32(pvd, 166)

            async def _iso9660_dir(lba: int, dlen: int):
                if lba <= 0 or dlen <= 0:
                    return []
                buf = await iso_read(lba * 2048, min(dlen, 262144))
                out = []
                pos = 0
                while pos < len(buf):
                    rlen = buf[pos]
                    if rlen == 0:
                        pos = ((pos // 2048) + 1) * 2048
                        continue
                    if rlen < 34 or pos + rlen > len(buf):
                        break
                    e_lba = _v_u32(buf, pos + 2)
                    e_len = _v_u32(buf, pos + 10)
                    flags = buf[pos + 25]
                    nlen = buf[pos + 32]
                    raw_n = buf[pos + 33:pos + 33 + nlen]
                    pos += rlen
                    if raw_n in (b"\x00", b"\x01"):
                        continue
                    name = raw_n.decode("latin-1", "ignore").split(";", 1)[0].strip().upper()
                    out.append((name, bool(flags & 0x02), e_lba, e_len))
                return out

            iso_files = []
            for name, is_dir, e_lba, e_len in await _iso9660_dir(root_lba, root_len):
                if is_dir and name == "VIDEO_TS":
                    for fn, fdir, flba, flen in await _iso9660_dir(e_lba, e_len):
                        if not fdir:
                            iso_files.append((f"VIDEO_TS/{fn}", flba * 2048, flen))
                elif is_dir and name == "BDMV":
                    for dn, ddir, dlba, dlen in await _iso9660_dir(e_lba, e_len):
                        if ddir and dn == "STREAM":
                            for fn, fdir, flba, flen in await _iso9660_dir(dlba, dlen):
                                if not fdir:
                                    iso_files.append((f"BDMV/STREAM/{fn}", flba * 2048, flen))
            hit = _pick_disc_feature(iso_files)
            if hit:
                return hit
    except Exception:
        pass

    # --- B. UDF 1.02 / 2.50 fallback (DVD9 + Blu-ray Metadata Partition ISOs) ---
    try:
        if iso_size <= 0x80800:
            return None
        avdp = prefetched_avdp or await iso_read(256 * 2048, 2048)
        if len(avdp) < 24 or _v_u16(avdp, 0) != 2:
            return None
        mvds_len, mvds_loc = _v_u32(avdp, 16), _v_u32(avdp, 20)
        if mvds_len < 2048 or mvds_loc <= 0:
            return None
        mvds = await iso_read(mvds_loc * 2048, min(mvds_len, 65536))
        phys_parts = {}
        part_maps = []
        part_start, block_size, fsd_lbn, fsd_pref = None, 2048, None, 0
        for p in range(0, len(mvds) - 2047, 2048):
            tag = _v_u16(mvds, p)
            if tag == 5:
                pnum = _v_u16(mvds, p + 22)
                pstart = _v_u32(mvds, p + 188)
                phys_parts[pnum] = pstart
                if part_start is None:
                    part_start = pstart
            elif tag == 6:
                bs = _v_u32(mvds, p + 212)
                if bs in (512, 1024, 2048, 4096):
                    block_size = bs
                fsd_lbn = _v_u32(mvds, p + 252)
                fsd_pref = _v_u16(mvds, p + 256)
                map_len = _v_u32(mvds, p + 264)
                mp = p + 440
                mp_end = min(p + 2048, mp + map_len)
                part_maps = []
                while mp + 2 <= mp_end:
                    mt, ml = mvds[mp], mvds[mp + 1]
                    if ml < 6 or mp + ml > mp_end:
                        break
                    if mt == 1:
                        part_maps.append({"type": 1, "pnum": _v_u16(mvds, mp + 4)})
                    elif mt == 2 and ml >= 64 and b"UDF Metadata Partition" in mvds[mp + 4:mp + 36]:
                        part_maps.append({
                            "type": 2,
                            "pnum": _v_u16(mvds, mp + 38),
                            "meta_loc": _v_u32(mvds, mp + 40),
                            "meta_mirror": _v_u32(mvds, mp + 44),
                            "extents": [],
                        })
                    else:
                        part_maps.append({"type": mt, "pnum": 0})
                    mp += ml
            elif tag == 8:
                break
        if part_start is None or fsd_lbn is None:
            return None

        def _phys_off(pnum: int, lbn: int) -> int:
            return (phys_parts.get(pnum, part_start) + lbn) * block_size

        def _parse_fe_ads(blk: bytes, default_pref: int, force_phys_pnum=None):
            if len(blk) < 176:
                return [], b""
            tag = _v_u16(blk, 0)
            if tag == 261:
                l_ea, l_ad, base_ad = _v_u32(blk, 168), _v_u32(blk, 172), 176
            elif tag == 266 and len(blk) >= 216:
                l_ea, l_ad, base_ad = _v_u32(blk, 208), _v_u32(blk, 212), 216
            else:
                return [], b""
            alloc_t = _v_u16(blk, 34) & 7
            ad = blk[base_ad + l_ea:base_ad + l_ea + l_ad]
            if alloc_t == 3:
                return [], ad
            step = 8 if alloc_t == 0 else (16 if alloc_t == 1 else 0)
            if not step:
                return [], b""
            exts = []
            for i in range(0, len(ad) - step + 1, step):
                raw_len = _v_u32(ad, i)
                if ((raw_len >> 30) & 3) != 0:
                    continue
                elen = raw_len & 0x3FFFFFFF
                elbn = _v_u32(ad, i + 4)
                if elen <= 0:
                    continue
                if force_phys_pnum is not None:
                    eo = _phys_off(force_phys_pnum, elbn)
                else:
                    epref = _v_u16(ad, i + 8) if alloc_t == 1 else default_pref
                    eo = _udf_lbn_to_off(epref, elbn)
                if eo is not None:
                    exts.append((eo, elen))
            return exts, b""

        def _udf_lbn_to_off(part_ref: int, lbn: int):
            if 0 <= part_ref < len(part_maps):
                pm = part_maps[part_ref]
                if pm["type"] == 2 and pm.get("extents"):
                    bpos = lbn * block_size
                    for m_start, p_off, m_len in pm["extents"]:
                        if m_start <= bpos < m_start + m_len:
                            return p_off + (bpos - m_start)
                    return None
                return _phys_off(pm["pnum"], lbn)
            return (part_start + lbn) * block_size

        # Prefetch UDF 2.50 Metadata Partition (typically 64 KB–1 MB contiguous) so all dir/FE reads hit RAM
        meta_bufs = []

        async def _meta_read(off: int, length: int) -> bytes:
            for b_start, b_data in meta_bufs:
                if b_start <= off and off + length <= b_start + len(b_data):
                    rel = off - b_start
                    return b_data[rel:rel + length]
            return await iso_read(off, length)

        # Resolve UDF 2.50 Metadata Partition extent map (if present)
        for pm in part_maps:
            if pm["type"] != 2 or "meta_loc" not in pm:
                continue
            m_blk = await iso_read(_phys_off(pm["pnum"], pm["meta_loc"]), block_size)
            if len(m_blk) < 176 or _v_u16(m_blk, 0) not in (261, 266):
                if pm.get("meta_mirror"):
                    m_blk = await iso_read(_phys_off(pm["pnum"], pm["meta_mirror"]), block_size)
            m_exts, _ = _parse_fe_ads(m_blk, 0, force_phys_pnum=pm["pnum"])
            cur_m = 0
            for p_off, m_len in m_exts:
                pm["extents"].append((cur_m, p_off, m_len))
                cur_m += m_len
            if pm["extents"]:
                first_poff, first_len = pm["extents"][0][1], pm["extents"][0][2]
                fetch_len = min(first_len, 4 * 1024 * 1024)
                if fetch_len > 0:
                    mb = await iso_read(first_poff, fetch_len)
                    if mb:
                        meta_bufs.append((first_poff, mb))

        fsd_off = _udf_lbn_to_off(fsd_pref, fsd_lbn)
        if fsd_off is None:
            return None
        fsd = await _meta_read(fsd_off, block_size)
        if len(fsd) < 416 or _v_u16(fsd, 0) != 256:
            return None
        root_lbn = _v_u32(fsd, 404)
        root_pref = _v_u16(fsd, 408)

        async def _udf_fe(icb_lbn: int, icb_pref: int):
            fe_off = _udf_lbn_to_off(icb_pref, icb_lbn)
            if fe_off is None:
                return [], b""
            blk = await _meta_read(fe_off, block_size)
            return _parse_fe_ads(blk, icb_pref)

        def _coalesce_exts(exts):
            merged = []
            for eo, el in exts:
                if merged and merged[-1][0] + merged[-1][1] == eo:
                    merged[-1][1] += el
                else:
                    merged.append([eo, el])
            return merged

        async def _udf_dir(icb_lbn: int, icb_pref: int):
            exts, inline = await _udf_fe(icb_lbn, icb_pref)
            if inline:
                data = inline
            else:
                buf = bytearray()
                for eo, el in _coalesce_exts(exts):
                    if len(buf) >= 262144:
                        break
                    buf.extend(await _meta_read(eo, min(el, 262144 - len(buf))))
                data = bytes(buf)
            entries_out = []
            pos = 0
            while pos + 38 <= len(data):
                if _v_u16(data, pos) != 257:
                    break
                flags = data[pos + 18]
                l_fi = data[pos + 19]
                c_lbn = _v_u32(data, pos + 24)
                c_pref = _v_u16(data, pos + 28)
                l_iu = _v_u16(data, pos + 36)
                raw_n = data[pos + 38 + l_iu:pos + 38 + l_iu + l_fi]
                pos += ((38 + l_iu + l_fi + 3) // 4) * 4
                if (flags & 0x04) or (flags & 0x08) or not raw_n:
                    continue
                cs = raw_n[0]
                if cs == 8:
                    nm = raw_n[1:].decode("latin-1", "ignore").strip().upper()
                elif cs == 16:
                    nm = raw_n[1:].decode("utf-16-be", "ignore").strip().upper()
                else:
                    nm = raw_n.decode("latin-1", "ignore").strip().upper()
                entries_out.append((nm, bool(flags & 0x02), c_lbn, c_pref))
            return entries_out

        udf_files = []
        for nm, is_dir, clbn, cpref in await _udf_dir(root_lbn, root_pref):
            if is_dir and nm == "VIDEO_TS":
                for fn, fdir, flbn, fpref in await _udf_dir(clbn, cpref):
                    if not fdir and fn.endswith(".VOB"):
                        fexts, _ = await _udf_fe(flbn, fpref)
                        for eo, el in _coalesce_exts(fexts):
                            udf_files.append((f"VIDEO_TS/{fn}", eo, el))
            elif is_dir and nm == "BDMV":
                for dn, ddir, dlbn, dpref in await _udf_dir(clbn, cpref):
                    if ddir and dn == "STREAM":
                        m2ts_items = [
                            (fn, flbn, fpref)
                            for fn, fdir, flbn, fpref in await _udf_dir(dlbn, dpref)
                            if not fdir and fn.endswith(".M2TS")
                        ][:200]
                        sem = asyncio.Semaphore(10)

                        async def _read_m2ts(fn, flbn, fpref):
                            async with sem:
                                fe_off = _udf_lbn_to_off(fpref, flbn)
                                if fe_off is None:
                                    return fn, 0, False, []
                                blk = await _meta_read(fe_off, block_size)
                                if len(blk) < 176:
                                    return fn, 0, False, []
                                info_len = int.from_bytes(blk[56:64], "little")
                                tag = _v_u16(blk, 0)
                                if tag == 261:
                                    l_ea, l_ad, base_ad = _v_u32(blk, 168), _v_u32(blk, 172), 176
                                elif tag == 266 and len(blk) >= 216:
                                    l_ea, l_ad, base_ad = _v_u32(blk, 208), _v_u32(blk, 212), 216
                                else:
                                    return fn, info_len, False, []
                                alloc_t = _v_u16(blk, 34) & 7
                                ad = blk[base_ad + l_ea:base_ad + l_ea + l_ad]
                                step = 8 if alloc_t == 0 else (16 if alloc_t == 1 else 0)
                                has_cont = any(
                                    ((_v_u32(ad, i) >> 30) & 3) == 3
                                    for i in range(0, len(ad) - step + 1, step)
                                ) if step else False
                                fexts, _ = _parse_fe_ads(blk, fpref)
                                return fn, info_len, has_cont, _coalesce_exts(fexts)

                        m2ts_meta = await asyncio.gather(*(_read_m2ts(*x) for x in m2ts_items))
                        if m2ts_meta:
                            m2ts_meta.sort(key=lambda x: x[1], reverse=True)
                            _top_fn, top_info, top_cont, top_merged = m2ts_meta[0]
                            best_contig = max(
                                (
                                    (info, mrg[0][0], mrg[0][1], _fn)
                                    for _fn, info, cont, mrg in m2ts_meta
                                    if not cont and len(mrg) == 1
                                ),
                                default=None,
                            )
                            # Refuse to unwrap a small extra if the largest .M2TS is fragmented/3D-interleaved
                            if best_contig and best_contig[2] >= int(top_info * 0.75):
                                return {
                                    "offset": best_contig[1],
                                    "size": best_contig[2],
                                    "ext": "m2ts",
                                    "slices": None,
                                    "label": f"BDMV {best_contig[3]}",
                                }
                            if not top_cont and len(top_merged) == 1:
                                return {
                                    "offset": top_merged[0][0],
                                    "size": top_merged[0][1],
                                    "ext": "m2ts",
                                    "slices": None,
                                    "label": f"BDMV {_top_fn}",
                                }
                            return None
        return _pick_disc_feature(udf_files)
    except Exception:
        return None

async def _v_parse_subtitle_message(msg, chat_id: int, topic_id=None, source_key: str = "", source_category: str = "auto"):
    if not _v_is_subtitle_message(msg):
        return None
    doc = msg.document
    fname = _v_decode_percent(getattr(doc, "file_name", None) or f"sub_{msg.id}.srt")
    code, label = _v_detect_subtitle_lang(fname)
    parsed = _video_parse_release_info(fname, caption=(msg.caption or ""), source_category=source_category)
    meta = await _resolve_video_metadata(
        parsed["clean_title"], year=parsed["year"],
        media_type=parsed["media_type"], is_anime_movie=parsed["is_anime_movie"],
        season=parsed.get("season"), episode=parsed.get("episode"),
        hints=_v_build_release_hints(parsed),
        explicit_id=_v_extract_explicit_id(f"{msg.caption or ''}\n{fname}", msg=msg),
    )
    if not meta.get("canonical_id"):
        return None
    return {
        "id": f"sub_{str(int(chat_id)).replace('-', 'n')}_{int(msg.id)}",
        "chat_id": int(chat_id),
        "msg_id": int(msg.id),
        "source_key": source_key or _v_make_source_key(chat_id, topic_id),
        "canonical_id": meta["canonical_id"],
        "imdb_id": meta.get("imdb_id"),
        "tmdb_id": meta.get("tmdb_id"),
        "kitsu_id": meta.get("kitsu_id"),
        "anilist_id": meta.get("anilist_id"),
        "media_type": parsed["media_type"],
        "season": parsed["season"],
        "episode": parsed["episode"],
        "lang_code": code,
        "lang_label": label,
        "fileName": fname,
        "ext": _v_subtitle_ext(fname),
        "added_at": int(time.time()),
    }


async def _v_parse_video_message(msg, chat_id: int, topic_id=None, source_key: str = "", source_category: str = "auto", client=None, skip_info: dict = None):
    if not _v_is_video_message(msg):
        if isinstance(skip_info, dict):
            skip_info["reason"] = "Message did not pass video file check"
        return None
    vid = getattr(msg, "video", None)
    doc = getattr(msg, "document", None)
    media = vid or doc

    orig_fname = _v_decode_percent(getattr(media, "file_name", None) or "").strip()
    raw_fname = orig_fname or f"video_{msg.id}.mkv"
    caption = msg.caption or msg.text or ""
    size_bytes = int(getattr(media, "file_size", 0) or 0)
    parts_map = None
    is_split_video = False
    anchor_msg_id = int(msg.id)

    sp = _v_parse_split_info(raw_fname, caption)
    if sp and not sp[3]:
        if client is None:
            if isinstance(skip_info, dict):
                skip_info["reason"] = "Split video requires active history client to gather parts"
            return None
        split_meta = {}
        stitched, stitched_sz, stripped_fn, _ = await _v_gather_split_parts_window(
            client, chat_id, msg, raw_fname, caption, meta_out=split_meta
        )
        if not stitched:
            if isinstance(skip_info, dict):
                skip_info["reason"] = split_meta.get("fail_reason") or "Incomplete split video parts"
            return None
        parts_map = stitched
        size_bytes = stitched_sz
        is_split_video = True
        anchor_msg_id = int(stitched[0]["msg_id"])
        file_name = stripped_fn
        for _p in parts_map:
            _video_store().add_video_msg_ref(int(chat_id), int(_p["msg_id"]), "split")
        if split_meta.get("caption") and split_meta["caption"] not in caption:
            caption = f"{split_meta['caption']}\n{caption}".strip()
    else:
        file_name = raw_fname

    raw_ext = _v_safe_ext(file_name)
    ext = raw_ext if raw_ext in VIDEO_FILE_EXTS else "mkv"
    iso_data_offset = 0
    iso_slices = None
    if ext == "iso" and size_bytes > 0x8006 and client is not None:
        owner_id_iso = int(VIDEO_STATE.get("owner_user_id") or 0)
        iso_parts = parts_map or [{"msg_id": anchor_msg_id, "start": 0, "end": size_bytes, "size": size_bytes}]
        async def _standalone_iso_read(off, length):
            return await _v_read_parts_range(owner_id_iso, chat_id, iso_parts, off, length, client)
        iso_res = await _v_extract_iso_main_feature(_standalone_iso_read, size_bytes)
        if iso_res:
            iso_data_offset = int(iso_res["offset"])
            iso_slices = iso_res.get("slices")
            size_bytes = int(iso_res["size"])
            ext = iso_res["ext"]
            raw_ext = ext
            file_name = re.sub(r"(?i)\.iso$", f".{ext}", file_name)
            logger.info(f"📀 [VideoAddon] ISO unwrapped -> {iso_res['label']} ({_v_pretty_size(size_bytes)})")
    width = int(getattr(vid, "width", 0) or 0)
    height = int(getattr(vid, "height", 0) or 0)
    duration = int(getattr(vid, "duration", 0) or 0) or None

    cap_candidate = _v_extract_caption_candidate(caption)
    parsed_fn = (
        _video_parse_release_info(file_name, caption=caption, source_category=source_category, width=width, height=height)
        if (orig_fname or is_split_video) else None
    )
    parsed_cap = (
        _video_parse_release_info(cap_candidate, caption=caption, source_category=source_category, width=width, height=height)
        if cap_candidate else None
    )

    primary, secondary = None, None
    if parsed_fn and parsed_cap:
        fn_score = _v_score_parsed_candidate(parsed_fn, file_name, is_caption=False)
        cap_score = _v_score_parsed_candidate(parsed_cap, cap_candidate, is_caption=True)
        fn_t = parsed_fn["clean_title"].lower()
        cap_t = parsed_cap["clean_title"].lower()
        # Prefer the fuller title when one is a truncated prefix of the other (e.g. "...Benjamin" vs "...Benjamin Button")
        if fn_t and cap_t and fn_t != cap_t:
            if cap_t.startswith(fn_t) and len(cap_t) > len(fn_t) + 2:
                cap_score += 35
            elif fn_t.startswith(cap_t) and len(fn_t) > len(cap_t) + 2:
                fn_score += 35
        if cap_score > fn_score:
            primary, secondary = parsed_cap, parsed_fn
        else:
            primary, secondary = parsed_fn, parsed_cap

        # Cross-merge missing year or SxxExx from the alternate source
        primary = dict(primary)
        if primary.get("year") is None and secondary.get("year") is not None:
            primary["year"] = secondary["year"]
        if primary.get("season") is None and primary.get("episode") is None and (
            secondary.get("season") is not None or secondary.get("episode") is not None
        ):
            primary["season"] = secondary["season"]
            primary["episode"] = secondary["episode"]
            primary["episode_end"] = secondary["episode_end"]
            if (source_category or "auto").lower() == "auto" and primary.get("media_type") == "movie":
                primary["media_type"] = secondary["media_type"]
                primary["is_anime_movie"] = secondary.get("is_anime_movie", False)
        if primary.get("segment_part") is None and parsed_fn.get("segment_part") is not None:
            primary["segment_part"] = parsed_fn["segment_part"]
    else:
        primary = parsed_fn or parsed_cap or _video_parse_release_info(
            file_name, caption=caption, source_category=source_category, width=width, height=height
        )

    parsed = primary
    explicit_id = _v_extract_explicit_id(f"{caption}\n{file_name}", msg=msg)
    meta = await _resolve_video_metadata(
        parsed["clean_title"], year=parsed["year"],
        media_type=parsed["media_type"], is_anime_movie=parsed.get("is_anime_movie", False),
        is_asian_movie=parsed.get("is_asian_movie", False),
        season=parsed.get("season"), episode=parsed.get("episode"),
        hints=_v_build_release_hints(parsed), explicit_id=explicit_id,
        year_title_alt=parsed.get("year_title_alt"),
    )
    if (
        not (meta.get("imdb_id") or meta.get("tmdb_id") or meta.get("kitsu_id") or meta.get("anilist_id"))
        and secondary is not None
        and _v_score_parsed_candidate(secondary, "", is_caption=False) > 0
        and (
            secondary["clean_title"].lower() != parsed["clean_title"].lower()
            or secondary.get("year") != parsed.get("year")
            or secondary.get("media_type") != parsed.get("media_type")
        )
    ):
        meta_alt = await _resolve_video_metadata(
            secondary["clean_title"], year=secondary["year"],
            media_type=secondary["media_type"], is_anime_movie=secondary.get("is_anime_movie", False),
            is_asian_movie=secondary.get("is_asian_movie", False),
            season=secondary.get("season") or parsed.get("season"),
            episode=secondary.get("episode") or parsed.get("episode"),
            hints=_v_build_release_hints(secondary), explicit_id=explicit_id,
            year_title_alt=secondary.get("year_title_alt"),
        )
        if meta_alt.get("imdb_id") or meta_alt.get("tmdb_id") or meta_alt.get("kitsu_id") or meta_alt.get("anilist_id"):
            meta = meta_alt
            alt = dict(secondary)
            if alt.get("season") is None and parsed.get("season") is not None:
                alt["season"] = parsed["season"]
                alt["episode"] = parsed["episode"]
                alt["episode_end"] = parsed["episode_end"]
            if alt.get("segment_part") is None and parsed.get("segment_part") is not None:
                alt["segment_part"] = parsed["segment_part"]
            parsed = alt

    skey = source_key or _v_make_source_key(chat_id, topic_id)
    item = {
        "id": _v_make_item_id(chat_id, anchor_msg_id),
        "chat_id": int(chat_id),
        "msg_id": anchor_msg_id,
        "topic_id": int(topic_id) if topic_id is not None else None,
        "source_key": skey,
        "sourceFolder": _v_get_source_folder(skey, chat_id),
        "is_split_video": True if is_split_video else None,
        "split_parts_count": len(parts_map) if parts_map else None,
        "zip_data_offset": iso_data_offset or None,
        "iso_slices": iso_slices or None,
        "zip_parts": parts_map,
        "media_type": parsed["media_type"],
        "is_anime_movie": True if parsed.get("is_anime_movie") else None,
        "is_asian_movie": True if parsed.get("is_asian_movie") else None,
        "clean_title": parsed["clean_title"],
        "title": meta.get("title") or parsed["clean_title"],
        "year": meta.get("year") or parsed["year"],
        "original_language": meta.get("original_language"),
        "country": meta.get("country"),
        "season": parsed["season"],
        "episode": parsed["episode"],
        "episode_end": parsed["episode_end"],
        "abs_episode": parsed.get("abs_episode"),
        "segment_part": None if is_split_video else parsed["segment_part"],
        "canonical_id": meta.get("canonical_id"),
        "imdb_id": meta.get("imdb_id"),
        "tmdb_id": meta.get("tmdb_id"),
        "kitsu_id": meta.get("kitsu_id"),
        "anilist_id": meta.get("anilist_id"),
        "mal_id": meta.get("mal_id"),
        "mdl_slug": meta.get("mdl_slug"),
        "poster": meta.get("poster"),
        "background": meta.get("background"),
        "description": meta.get("description"),
        "genres": meta.get("genres"),
        "rating": meta.get("rating"),
        "meta_source": meta.get("meta_source"),
        "resolved_media_type": meta.get("resolved_media_type"),
        "resolved_is_anime_movie": meta.get("resolved_is_anime_movie"),
        "resolved_is_asian_movie": meta.get("resolved_is_asian_movie"),
        "matched": bool(meta.get("imdb_id") or meta.get("tmdb_id") or meta.get("kitsu_id") or meta.get("anilist_id")),
        "resolution": parsed["resolution"],
        "hdr": parsed["hdr"],
        "visual_tags": parsed["visual_tags"] or None,
        "vcodec": parsed["vcodec"],
        "audio": parsed["audio"],
        "audio_tags": parsed["audio_tags"] or None,
        "audio_channels": parsed["audio_channels"] or None,
        "rip": parsed["rip"],
        "editions": parsed["editions"] or None,
        "network": parsed["network"],
        "subbed": True if parsed["subbed"] else None,
        "languages": parsed["languages"] or None,
        "duration": duration,
        "sizeBytes": size_bytes,
        "fileName": file_name,
        "mimeType": (
            VIDEO_EXT_TO_MIME[raw_ext]
            if raw_ext in VIDEO_EXT_TO_MIME
            else (getattr(media, "mime_type", None) if str(getattr(media, "mime_type", "") or "").startswith("video/") else "video/x-matroska")
        ),
        "added_at": int(time.time()),
    }
    _v_refine_media_type(item, source_category)
    # Convert absolute anime episode numbers (e.g. One Piece 1122) to IMDb (season, episode)
    if item.get("media_type") == "anime" and not item.get("is_anime_movie"):
        abs_ep = item.get("abs_episode")
        if abs_ep and item.get("imdb_id"):
            m_s, m_e = await _v_map_abs_episode_via_cinemeta(item["imdb_id"], abs_ep)
            if m_s is not None and m_e is not None:
                item["season"], item["episode"] = m_s, m_e
        elif meta.get("fribb_season") is not None and int(meta["fribb_season"]) > 1 and int(item.get("season") or 1) == 1 and not abs_ep:
            item["season"] = int(meta["fribb_season"])
            if int(meta.get("fribb_ep_offset") or 0) > 0 and item.get("episode"):
                item["episode"] = int(item["episode"]) + int(meta["fribb_ep_offset"])
    # Ensure final episodic items always have a valid season/episode (never leaves movies with S01E01)
    if item.get("media_type") in ("series", "anime", "asian_drama") and not item.get("is_anime_movie") and not item.get("is_asian_movie"):
        if item.get("season") is None:
            item["season"] = 1
        if item.get("episode") is None:
            item["episode"] = 1
    return {k: v for k, v in item.items() if v is not None}

async def _v_read_parts_range(owner_id, chat_id, parts_map, off, length, fallback_client, cached_pool=None):
    if length <= 0 or off < 0 or not parts_map:
        return b""
    total_sz = int(parts_map[-1]["end"])
    if off >= total_sz:
        return b""
    end = min(total_sz, off + length)
    buf = bytearray()
    pool = cached_pool
    if pool is None:
        pool, _ = await _get_working_tg_pool(owner_id, chat_id, int(parts_map[0]["msg_id"]))
    primary = pool[0] if pool else fallback_client
    async with aclosing(
        parallel_stream_generator(primary, chat_id, parts_map, off, end - off, valid_pool=pool)
    ) as stream:
        async for chunk in stream:
            buf.extend(chunk)
            if len(buf) >= length:
                break
    return bytes(buf[:length])


_V_ZIP_JUNK_CLIP_RE = re.compile(
    r"(?:^|[\s._\-\[\(])(?:sample|trailer|teaser|preview|featurette|ncop\d*|nced\d*|creditless|opening|ending)(?:$|[\s._\-\]\).])",
    re.I,
)
_V_ZIP_PACK_HINT_RE = re.compile(
    r"\b(?:S0*\d{1,2}(?:\s*[-–~]\s*S?0*\d{1,2})?|Season[\s._-]*0*\d{1,2}|Complete[\s._-]*Series|All[\s._-]*Seasons|E0*\d{1,3}[\s._-]*[-–~][\s._-]*E?0*\d{1,3})\b",
    re.I,
)


def _v_extract_inner_se(base_file: str, inner_path: str = "", is_multi_pack: bool = False) -> tuple:
    """Extracts (season, episode, episode_end) from an inner ZIP filename + parent subfolder path."""
    rel = _v_decode_percent(inner_path or base_file).replace("\\", "/")
    inner_dir = rel.rsplit("/", 1)[0] if "/" in rel else ""
    clean = re.sub(r"[._]+", " ", _V_STRIP_EXT_RE.sub("", _v_decode_percent(base_file))).strip()

    s_num, ep1, ep2 = None, None, None
    comb = _v_parse_combined_episodes(clean)
    if comb:
        s_num, ep1, ep2 = comb["season"], comb["start"], comb["end"]
    else:
        for pat in _RE_SE_PATTERNS:
            m = pat.search(clean)
            if m:
                s_num, ep1 = int(m.group(1)), int(m.group(2))
                break
        if ep1 is None:
            for pat in _RE_EP_ONLY_PATTERNS:
                m = pat.search(clean)
                if m and not (1930 <= int(m.group(1)) <= 2035):
                    ep1 = int(m.group(1))
                    sm = _RE_SEASON_ONLY.search(clean[:m.start()])
                    if sm:
                        s_num = int(next(g for g in sm.groups() if g is not None))
                    break
        if ep1 is None and is_multi_pack:
            m_num = re.match(r"^(?:ep(?:isode)?[\s._-]*)?0*(\d{1,4})(?=$|[\s._\-])", clean, re.I)
            if not m_num:
                no_br = re.sub(r"\[[^\]]*\]|\([^)]*\)", "", clean).strip()
                m_num = re.search(r"(?:^|\s)0*(\d{1,3})$", no_br)
            if m_num:
                val = int(m_num.group(1))
                if 1 <= val <= 2000 and val not in (360, 480, 576, 720, 1080, 1440, 2160) and not (1930 <= val <= 2035):
                    ep1 = val

    if s_num is None and inner_dir:
        m_ds = _RE_SEASON_PACK_ONLY.search(re.sub(r"[._/]+", " ", inner_dir))
        if m_ds:
            s_num = int(next(g for g in m_ds.groups() if g is not None))
    return s_num, ep1, ep2


def _v_plan_zip_entries(
    zip_name: str,
    entries: list,
    caption: str = "",
    source_category: str = "auto",
    folder_season=None,
    width: int = 0,
    height: int = 0,
) -> tuple:
    """
    Inspects the WHOLE ZIP archive before tagging anything:
      - Filters sample/trailer/NCOP/NCED junk clips when real videos exist
      - Distinguishes 'series_pack' vs 'multi_movie' (trilogy packs) vs 'single'
      - Respects explicit category locks (anime/series/asian_drama/movie), overriding
        'movie' -> 'auto' ONLY when the archive is unmistakably a multi-episode season pack.
    Returns (pack_kind, eff_cat, planned_list_of_(entry, parsed_dict, meta_group_key)).
    """
    if not entries:
        return "single", source_category, []

    non_junk = [e for e in entries if not _V_ZIP_JUNK_CLIP_RE.search(str(e.get("base") or e.get("fileName") or ""))]
    work = non_junk if non_junk else list(entries)
    work.sort(key=lambda x: str(x.get("name") or x.get("inner_path") or x.get("base") or x.get("fileName") or "").lower())

    n_files = len(work)
    cat_low = (source_category or "auto").lower()
    zip_clean_sp = re.sub(r"[._]+", " ", _v_decode_percent(zip_name or ""))
    zip_sm = _RE_SEASON_PACK_ONLY.search(zip_clean_sp)
    zip_season = int(next(g for g in zip_sm.groups() if g is not None)) if zip_sm else folder_season
    zip_has_pack_hint = bool(_V_ZIP_PACK_HINT_RE.search(zip_clean_sp))

    # Pass 1: probe every inner file's season/episode markers
    se_probes = []
    ep_hits = 0
    for e in work:
        bf = _v_decode_percent(e.get("base") or e.get("fileName") or "")
        ip = _v_decode_percent(e.get("name") or e.get("inner_path") or bf)
        s_n, e1, e2 = _v_extract_inner_se(bf, ip, is_multi_pack=(n_files >= 2))
        if e1 is not None or s_n is not None:
            ep_hits += 1
        se_probes.append((bf, ip, s_n, e1, e2))

    # Pass 2: classify whole archive
    if n_files == 1 and not zip_has_pack_hint and ep_hits == 0:
        pack_kind = "single"
    elif (
        zip_has_pack_hint
        or ep_hits >= max(1, (n_files + 1) // 2)
        or (n_files >= 2 and cat_low in ("series", "anime", "asian_drama"))
    ):
        pack_kind = "series_pack"
    elif n_files >= 2:
        pack_kind = "multi_movie"
    else:
        pack_kind = "single"

    # Respect user category lock; only override "movie" when archive is clearly a season/series pack
    eff_cat = "auto" if (pack_kind == "series_pack" and cat_low == "movie") else cat_low
    parsed_zip = _video_parse_release_info(zip_name, caption=caption, source_category=eff_cat, width=width, height=height)
    zip_score = _v_score_parsed_candidate(parsed_zip, zip_name, is_caption=True)

    planned = []
    for idx, (e, (bf, ip, inner_s, inner_e1, inner_e2)) in enumerate(zip(work, se_probes)):
        inner_dir = ip.replace("\\", "/").rsplit("/", 1)[0] if "/" in ip.replace("\\", "/") else ""
        full_cap = f"{zip_name}\n{inner_dir}\n{caption}".strip()
        parsed_fn = _video_parse_release_info(bf, caption=full_cap, source_category=eff_cat, width=width, height=height)
        fn_score = _v_score_parsed_candidate(parsed_fn, bf, is_caption=False)

        if pack_kind == "multi_movie":
            parsed = dict(parsed_fn)
            if parsed.get("year") is None and parsed_zip.get("year") is not None:
                parsed["year"] = parsed_zip["year"]
            meta_key = ("movie", _v_normalize_title(parsed["clean_title"]), parsed.get("year") or 0, idx)
        elif pack_kind == "series_pack":
            # Inherit show title from ZIP name when it scores >= inner filename (e.g. "Blue.Box.S01...zip" + "01.mkv")
            if zip_score >= fn_score and zip_score > 0:
                parsed = dict(parsed_zip)
                for tk in ("resolution", "hdr", "visual_tags", "vcodec", "audio", "audio_tags", "audio_channels", "rip", "languages", "network", "subbed"):
                    if parsed_fn.get(tk) and (not parsed.get(tk) or (tk == "resolution" and parsed.get(tk) == "SD")):
                        parsed[tk] = parsed_fn[tk]
            else:
                parsed = dict(parsed_fn)
                if parsed.get("year") is None and parsed_zip.get("year") is not None:
                    parsed["year"] = parsed_zip["year"]

            cap_s, cap_e1, cap_e2 = (None, None, None)
            if inner_e1 is None and n_files == 1 and caption:
                cap_s, cap_e1, cap_e2 = _v_extract_inner_se(caption, is_multi_pack=False)
            eff_season = inner_s or cap_s or parsed_fn.get("season") or zip_season or parsed_zip.get("season") or 1
            eff_ep = inner_e1 if inner_e1 is not None else (cap_e1 if cap_e1 is not None else (parsed_fn.get("episode") or (idx + 1)))
            parsed["season"] = eff_season
            parsed["episode"] = eff_ep
            parsed["episode_end"] = inner_e2 or cap_e2
            if parsed.get("media_type") == "movie":
                parsed["media_type"] = "series"
            parsed["is_anime_movie"] = False
            meta_key = ("series", _v_normalize_title(parsed["clean_title"]), parsed.get("year") or 0, eff_season, parsed["media_type"])
        else:
            if zip_score > fn_score:
                parsed = dict(parsed_zip)
                for tk in ("resolution", "hdr", "visual_tags", "vcodec", "audio", "audio_tags", "audio_channels", "rip", "languages", "network", "subbed"):
                    if parsed_fn.get(tk) and (not parsed.get(tk) or (tk == "resolution" and parsed.get(tk) == "SD")):
                        parsed[tk] = parsed_fn[tk]
                if inner_e1 is not None:
                    parsed["season"] = inner_s or zip_season or 1
                    parsed["episode"] = inner_e1
                    parsed["episode_end"] = inner_e2
            else:
                parsed = dict(parsed_fn)
                if parsed.get("year") is None and parsed_zip.get("year") is not None:
                    parsed["year"] = parsed_zip["year"]
            meta_key = ("single", _v_normalize_title(parsed["clean_title"]), parsed.get("year") or 0, parsed["media_type"])

        planned.append((e, parsed, meta_key))

    return pack_kind, eff_cat, planned


def _v_inspect_zip_tail_sig(tail: bytes):
    """Reads exact expected_total byte size & Entry #0 inner filename from a single tail part."""
    if not tail:
        return None
    eocd = tail.rfind(b"PK\x05\x06")
    if eocd < 0 or eocd + 22 > len(tail):
        return None
    cd_size = _v_u32(tail, eocd + 12)
    cd_offset = _v_u32(tail, eocd + 16)
    z64loc = tail.rfind(b"PK\x06\x07", 0, eocd)
    if cd_offset == 0xFFFFFFFF or cd_size == 0xFFFFFFFF:
        if z64loc < 0 or z64loc + 20 > len(tail):
            return None
        z64_off = _v_u64(tail, z64loc + 8)
        z64_rec = tail.rfind(b"PK\x06\x06", 0, z64loc)
        if z64_rec < 0 or z64_rec + 56 > len(tail):
            return None
        cd_size = _v_u64(tail, z64_rec + 40)
        cd_offset = _v_u64(tail, z64_rec + 48)
        expected_total = z64_off + (len(tail) - z64_rec)
        cd_end = z64_rec
    else:
        expected_total = cd_offset + cd_size + (len(tail) - eocd)
        cd_end = eocd

    first_name = ""
    if 0 < cd_size <= cd_end:
        cd_buf = tail[cd_end - cd_size:cd_end]
        pos = 0
        while pos + 46 <= len(cd_buf) and cd_buf[pos:pos + 4] == b"PK\x01\x02":
            nlen, elen, clen = _v_u16(cd_buf, pos + 28), _v_u16(cd_buf, pos + 30), _v_u16(cd_buf, pos + 32)
            loc_off = _v_u32(cd_buf, pos + 42)
            name = cd_buf[pos + 46:pos + 46 + nlen].decode("utf-8", "ignore")
            extra = cd_buf[pos + 46 + nlen:pos + 46 + nlen + elen]
            if loc_off == 0xFFFFFFFF:
                _, _, loc_off = _v_zip64_extra(extra, 0, 0, need_offset=True, offset=loc_off)
            if not first_name:
                first_name = name
            if loc_off == 0:
                first_name = name
                break
            pos += 46 + nlen + elen + clen
    return {"expected_total": int(expected_total), "first_name": first_name}


async def _v_parse_zip_message(msg, fallback_client, chat_id: int, topic_id=None, source_key: str = "", source_category: str = "auto", skip_info: dict = None):
    if not _v_is_zip_message(msg):
        return []
    doc = msg.document
    zip_name = _v_decode_percent(getattr(doc, "file_name", None) or f"archive_{msg.id}.zip")
    owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
    first_size = int(getattr(doc, "file_size", 0) or 0)

    zip_cap = msg.caption or msg.text or ""
    split_meta = {}
    sp = _v_parse_split_info(zip_name, zip_cap)
    if sp and sp[3]:
        parts_map, total_zip_size, zip_name, _ = await _v_gather_split_parts_window(
            fallback_client, chat_id, msg, zip_name, zip_cap, meta_out=split_meta
        )
        if not parts_map:
            if isinstance(skip_info, dict):
                skip_info["reason"] = split_meta.get("fail_reason") or "Incomplete split ZIP parts"
            return []
        anchor_msg_id = int(parts_map[0]["msg_id"])
        if split_meta.get("caption") and split_meta["caption"] not in zip_cap:
            zip_cap = f"{split_meta['caption']}\n{zip_cap}".strip()
    else:
        anchor_msg_id = int(msg.id)
        parts_map = [{"msg_id": anchor_msg_id, "start": 0, "end": first_size, "size": first_size}]
        total_zip_size = first_size

    cached_pool, _ = await _get_working_tg_pool(owner_id, chat_id, int(parts_map[0]["msg_id"]))

    async def zip_read(off, length):
        for _att in range(2):
            try:
                buf = await _v_read_parts_range(
                    owner_id, chat_id, parts_map, off, length, fallback_client, cached_pool=cached_pool
                )
                if buf or _att == 1:
                    return buf
            except Exception:
                if _att == 1:
                    return b""
            await asyncio.sleep(0.4)
        return b""

    zdiag = {}
    magic = await zip_read(0, 4)
    if not magic.startswith(b"PK"):
        iso_sig = await zip_read(0x8000, 6) if total_zip_size > 0x8006 else b""
        if iso_sig[1:6] in (b"CD001", b"BEA01") or zip_name.lower().endswith(".iso.zip"):
            raw_iso = zip_name[:-4] if zip_name.lower().endswith(".zip") else f"{zip_name}.iso"
            entries = [{"name": raw_iso, "base": raw_iso, "ext": "iso", "data_offset": 0, "size": total_zip_size}]
        else:
            if isinstance(skip_info, dict):
                skip_info["reason"] = f"Invalid ZIP header (magic={magic!r}, {len(parts_map)} part(s))"
            logger.warning(f"⚠️ [VideoAddon] ZIP skipped ({zip_name}, {len(parts_map)} part(s)): bad magic={magic!r}")
            return []
    else:
        entries = await _v_resolve_zip64_entries(zip_read, total_zip_size, diag=zdiag)

        # Self-heal jumbled/interleaved split ZIPs by matching Part 1's Entry #0 filename + exact Zip64 byte size
        if not entries and len(parts_map) > 1 and int(zdiag.get("cd_total") or 0) == 0:
            all_found = split_meta.get("all_found") or {}
            p1_mid = int(parts_map[0]["msg_id"])
            p1_sz = int(parts_map[0]["size"])
            lh0 = _v_parse_local_zip_hdr(await zip_read(0, 512))
            p1_inner_name = lh0["name"] if lh0 else ""
            cur_tail_mid = int(parts_map[-1]["msg_id"])

            _v_st = _video_store()
            cand_tails = [
                (m_id, rec) for m_id, rec in all_found.items()
                if m_id not in (p1_mid, cur_tail_mid)
                and rec["part"] >= 2
                and not _v_st.has_video_msg_ref(int(chat_id), int(m_id))
            ]
            cand_tails.sort(key=lambda kv: (0 if kv[1]["size"] < int(p1_sz * 0.98) else 1, abs(kv[0] - p1_mid)))

            for t_mid, t_rec in cand_tails[:8]:
                t_sz = int(t_rec["size"])
                t_len = min(262144, t_sz)
                t_buf = await _v_read_parts_range(
                    owner_id, chat_id,
                    [{"msg_id": t_mid, "start": 0, "end": t_sz, "size": t_sz}],
                    t_sz - t_len, t_len, fallback_client, cached_pool=cached_pool,
                )
                sig = _v_inspect_zip_tail_sig(t_buf)
                if not sig:
                    continue
                exp_tot = sig["expected_total"]
                rem_bytes = exp_tot - t_sz
                if rem_bytes <= 0 or p1_sz <= 0 or (rem_bytes % p1_sz) != 0:
                    continue
                need_full = rem_bytes // p1_sz
                need_n = need_full + 1
                if int(t_rec["part"]) != need_n:
                    continue
                if p1_inner_name and sig.get("first_name") and sig["first_name"] != p1_inner_name:
                    continue

                # Assemble verified 1..need_n map matching exact total_size
                healed_mids = {1: (p1_mid, p1_sz), need_n: (t_mid, t_sz)}
                cur_by_p = {i + 1: (int(p["msg_id"]), int(p["size"])) for i, p in enumerate(parts_map)}
                ok_mid = True
                for pn in range(2, need_n):
                    if pn in cur_by_p and cur_by_p[pn][1] == p1_sz and cur_by_p[pn][0] != t_mid:
                        healed_mids[pn] = cur_by_p[pn]
                    else:
                        cands_p = [
                            (m_id, r["size"]) for m_id, r in all_found.items()
                            if r["part"] == pn
                            and r["size"] == p1_sz
                            and m_id not in (p1_mid, t_mid)
                            and not _v_st.has_video_msg_ref(int(chat_id), int(m_id))
                        ]
                        if not cands_p:
                            ok_mid = False
                            break
                        cands_p.sort(key=lambda x: abs(x[0] - p1_mid) + abs(x[0] - t_mid))
                        healed_mids[pn] = cands_p[0]
                if not ok_mid:
                    continue

                new_map, cum = [], 0
                for pn in range(1, need_n + 1):
                    pm, psz = healed_mids[pn]
                    new_map.append({"msg_id": pm, "start": cum, "end": cum + psz, "size": psz})
                    cum += psz
                if cum != exp_tot:
                    continue

                parts_map[:] = new_map
                total_zip_size = cum
                zdiag.clear()
                entries = await _v_resolve_zip64_entries(zip_read, total_zip_size, diag=zdiag)
                if entries:
                    logger.info(
                        f"🩹 [VideoAddon] Self-healed jumbled split ZIP ({zip_name}): "
                        f"matched tail #{t_mid} ({len(parts_map)} parts, {_v_pretty_size(total_zip_size)})"
                    )
                    break

    if not entries:
        # Mark parts as seen ONLY if the ZIP was structurally valid (cd_total > 0) so we don't re-probe non-video ZIPs
        if len(parts_map) > 1 and int(zdiag.get("cd_total") or 0) > 0:
            for _p in parts_map:
                _video_store().add_video_msg_ref(int(chat_id), int(_p["msg_id"]), "split")
        head_dbg = await zip_read(0, 64)
        lh_dbg = _v_parse_local_zip_hdr(head_dbg)
        if isinstance(skip_info, dict):
            if int(zdiag.get("encrypted") or 0) > 0:
                skip_info["reason"] = f"Password-protected / encrypted ZIP ({zdiag['encrypted']} encrypted file(s))"
            elif zdiag.get("methods") and not (set(zdiag["methods"]) & {0, 8}):
                skip_info["reason"] = f"Unsupported ZIP compression method(s) {zdiag['methods']} (only STORED/DEFLATE supported)"
            elif int(zdiag.get("cd_total") or 0) > 0:
                samp = ", ".join(zdiag.get("samples") or [])
                skip_info["reason"] = f"ZIP contains 0 streamable video files ({zdiag['cd_total']} files; e.g. {samp})"
            else:
                skip_info["reason"] = f"Unreadable/truncated ZIP Central Directory (eocd={zdiag.get('eocd_ok')}, parts={len(parts_map)})"
        logger.warning(
            f"⚠️ [VideoAddon] ZIP skipped ({zip_name}, {len(parts_map)} part(s), total={_v_pretty_size(total_zip_size)}): "
            f"no streamable STORED/DEFLATE video entry (diag={zdiag}, local_hdr={lh_dbg})"
        )
        return []

    if len(parts_map) > 1:
        for _p in parts_map:
            _video_store().add_video_msg_ref(int(chat_id), int(_p["msg_id"]), "split")

    caption = zip_cap
    skey = source_key or _v_make_source_key(chat_id, topic_id)
    is_split = len(parts_map) > 1
    pack_kind, eff_cat, planned = _v_plan_zip_entries(
        zip_name, entries, caption=caption, source_category=source_category
    )
    pack_meta_cache = {}
    results = []

    for idx, (e, parsed, meta_key) in enumerate(planned):
        if VIDEO_STATE["stop_requested"]:
            break
        iid = _v_make_item_id(chat_id, anchor_msg_id, zip_idx=idx)
        base_file, ext = _v_decode_percent(e["base"]), e["ext"]
        entry_offset = int(e["data_offset"])
        entry_size = int(e["size"])
        iso_slices = e.get("iso_slices")
        if e.get("use_archive_name"):
            clean_arc = _V_STRIP_EXT_RE.sub("", zip_name).strip()
            if clean_arc:
                base_file = f"{clean_arc}.{ext}"

        if ext == "iso" and int(e.get("method") or 0) == 0 and int(e.get("outer_method") or 0) == 0 and entry_size > 0x8006:
            async def _zip_iso_read(off, length, _base=entry_offset, _lim=entry_size):
                if off < 0 or off >= _lim or length <= 0:
                    return b""
                return await zip_read(_base + off, min(length, _lim - off))
            iso_res = await _v_extract_iso_main_feature(_zip_iso_read, entry_size)
            if iso_res:
                if iso_res.get("slices"):
                    iso_slices = [[entry_offset + int(s[0]), int(s[1])] for s in iso_res["slices"]]
                entry_offset = entry_offset + int(iso_res["offset"])
                entry_size = int(iso_res["size"])
                ext = iso_res["ext"]
                base_file = re.sub(r"(?i)\.iso$", f".{ext}", base_file)
                logger.info(f"📀 [VideoAddon] ZIP+ISO unwrapped ({zip_name}) -> {iso_res['label']} ({_v_pretty_size(entry_size)})")

        prev = VIDEO_BY_ID.get(iid)
        if (
            prev
            and int(prev.get("split_parts_count") or 1) >= len(parts_map)
            and prev.get("matched")
            and not (pack_kind == "series_pack" and prev.get("media_type") == "movie")
            and not (str(prev.get("fileName") or "").lower().endswith(".iso") and ext != "iso")
            and not (iso_slices and not prev.get("iso_slices"))
            and int(prev.get("sizeBytes") or 0) >= entry_size
            and not (prev.get("resolution") == "SD" and parsed.get("resolution") not in (None, "", "SD"))
        ):
            kept = dict(prev)
            kept["_unchanged"] = True
            results.append(kept)
            continue

        VIDEO_STATE["current_item"] = f"#{anchor_msg_id} [ZIP {idx + 1}/{len(planned)}] • {base_file[:45]}"

        meta = pack_meta_cache.get(meta_key)
        if meta is None:
            meta = await _resolve_video_metadata(
                parsed["clean_title"], year=parsed["year"],
                media_type=parsed["media_type"], is_anime_movie=parsed.get("is_anime_movie", False),
                is_asian_movie=parsed.get("is_asian_movie", False),
                season=parsed.get("season"), episode=parsed.get("episode"),
                hints=_v_build_release_hints(parsed),
                explicit_id=_v_extract_explicit_id(f"{caption}\n{zip_name}\n{base_file}", msg=msg),
                year_title_alt=parsed.get("year_title_alt"),
            )
            pack_meta_cache[meta_key] = meta

        item = {
            "id": iid,
            "chat_id": int(chat_id),
            "msg_id": anchor_msg_id,
            "topic_id": int(topic_id) if topic_id is not None else None,
            "source_key": skey,
            "sourceFolder": _v_get_source_folder(skey, chat_id),
            "is_zip_entry": True,
            "is_split_video": True if is_split else None,
            "split_parts_count": len(parts_map) if is_split else None,
            "zip_idx": int(idx),
            "zip_data_offset": entry_offset,
            "iso_slices": iso_slices or None,
            "zip_method": int(e.get("method") or 0) or None,
            "zip_comp_size": int(e.get("comp_size") or 0) if int(e.get("method") or 0) == 8 else None,
            "zip_outer_method": int(e.get("outer_method") or 0) or None,
            "zip_outer_offset": int(e.get("outer_offset") or 0) if int(e.get("outer_method") or 0) == 8 else None,
            "zip_outer_comp_size": int(e.get("outer_comp_size") or 0) if int(e.get("outer_method") or 0) == 8 else None,
            "zip_inner_skip": int(e.get("inner_skip") or 0) if int(e.get("outer_method") or 0) == 8 else None,
            "zip_parts": parts_map if is_split else None,
            "media_type": parsed["media_type"],
            "is_anime_movie": True if parsed.get("is_anime_movie") else None,
            "is_asian_movie": True if parsed.get("is_asian_movie") else None,
            "clean_title": parsed["clean_title"],
            "title": meta.get("title") or parsed["clean_title"],
            "year": meta.get("year") or parsed["year"],
            "original_language": meta.get("original_language"),
            "country": meta.get("country"),
            "season": parsed["season"],
            "episode": parsed["episode"],
            "episode_end": parsed["episode_end"],
            "abs_episode": parsed.get("abs_episode"),
            "segment_part": None if is_split else parsed["segment_part"],
            "canonical_id": meta.get("canonical_id"),
            "imdb_id": meta.get("imdb_id"),
            "tmdb_id": meta.get("tmdb_id"),
            "kitsu_id": meta.get("kitsu_id"),
            "anilist_id": meta.get("anilist_id"),
            "mal_id": meta.get("mal_id"),
            "mdl_slug": meta.get("mdl_slug"),
            "poster": meta.get("poster"),
            "background": meta.get("background"),
            "description": meta.get("description"),
            "genres": meta.get("genres"),
            "rating": meta.get("rating"),
            "meta_source": meta.get("meta_source"),
            "resolved_media_type": meta.get("resolved_media_type"),
            "resolved_is_anime_movie": meta.get("resolved_is_anime_movie"),
            "resolved_is_asian_movie": meta.get("resolved_is_asian_movie"),
            "matched": bool(meta.get("imdb_id") or meta.get("tmdb_id") or meta.get("kitsu_id") or meta.get("anilist_id")),
            "resolution": parsed["resolution"],
            "hdr": parsed["hdr"],
            "visual_tags": parsed["visual_tags"] or None,
            "vcodec": parsed["vcodec"],
            "audio": parsed["audio"],
            "audio_tags": parsed["audio_tags"] or None,
            "audio_channels": parsed["audio_channels"] or None,
            "rip": parsed["rip"],
            "editions": parsed["editions"] or None,
            "network": parsed["network"],
            "subbed": True if parsed["subbed"] else None,
            "languages": parsed["languages"] or None,
            "sizeBytes": entry_size,
            "fileName": base_file,
            "mimeType": VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska"),
            "added_at": int(time.time()),
        }
        _v_refine_media_type(item, eff_cat)
        if item.get("media_type") == "anime" and not item.get("is_anime_movie"):
            abs_ep = item.get("abs_episode")
            if abs_ep and item.get("imdb_id"):
                m_s, m_e = await _v_map_abs_episode_via_cinemeta(item["imdb_id"], abs_ep)
                if m_s is not None and m_e is not None:
                    item["season"], item["episode"] = m_s, m_e
            elif meta.get("fribb_season") is not None and int(meta["fribb_season"]) > 1 and int(item.get("season") or 1) == 1 and not abs_ep:
                item["season"] = int(meta["fribb_season"])
                if int(meta.get("fribb_ep_offset") or 0) > 0 and item.get("episode"):
                    item["episode"] = int(item["episode"]) + int(meta["fribb_ep_offset"])
        if item.get("media_type") in ("series", "anime", "asian_drama") and not item.get("is_anime_movie") and not item.get("is_asian_movie"):
            if item.get("season") is None:
                item["season"] = 1
            if item.get("episode") is None:
                item["episode"] = 1
        results.append({k: v for k, v in item.items() if v is not None})
    return results

async def _v_iter_source_messages(client, chat_id, topic_id=None, start_after_id=0, owner_id=0, rescan_unmatched=False):
    peer = await client.resolve_peer(chat_id)
    floor_id = int(start_after_id or 0)
    use_topic_replies = topic_id is not None and int(topic_id) != 1
    if topic_id is not None and int(topic_id) > 1:
        floor_id = max(floor_id, int(topic_id) - 1)

    async def _ensure_connected():
        if not getattr(client, "is_connected", False):
            await client.connect()

    async def _invoke_page(offset_id: int, limit: int = 100):
        nonlocal use_topic_replies
        for attempt in range(5):
            if VIDEO_STATE["stop_requested"]:
                return []
            await _video_wait_user_flood_lock(owner_id)
            try:
                await _ensure_connected()
                await _v_pace_client(client, base_gap=0.75)
                if VIDEO_STATE["stop_requested"]:
                    return []
                if use_topic_replies:
                    res = await client.invoke(raw.functions.messages.GetReplies(
                        peer=peer, msg_id=int(topic_id), offset_id=int(offset_id),
                        offset_date=0, add_offset=0, limit=int(limit), max_id=0, min_id=0, hash=0,
                    ))
                else:
                    res = await client.invoke(raw.functions.messages.GetHistory(
                        peer=peer, offset_id=int(offset_id), offset_date=0,
                        add_offset=0, limit=int(limit), max_id=0, min_id=0, hash=0,
                    ))
                if "_tg_mark_client_ok" in globals():
                    _tg_mark_client_ok(client, base_gap=0.75)
                return list(getattr(res, "messages", None) or [])
            except (AuthKeyUnregistered, UserDeactivated):
                raise
            except Exception as exc:
                fw_s = _v_extract_flood_seconds(exc)
                if fw_s > 0:
                    await _video_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                    continue
                err_u = str(exc).upper()
                if use_topic_replies and any(k in err_u for k in ("MSG_ID_INVALID", "TOPIC", "PEER_ID_INVALID")):
                    use_topic_replies = False
                    continue
                if attempt == 4:
                    raise
                await _video_interruptible_sleep(min(30, 2 ** (attempt + 1)))
        return []

    async def _fetch_batch(msg_ids):
        for attempt in range(5):
            if VIDEO_STATE["stop_requested"]:
                return []
            await _video_wait_user_flood_lock(owner_id)
            try:
                await _ensure_connected()
                await _v_pace_client(client, base_gap=0.75)
                if VIDEO_STATE["stop_requested"]:
                    return []
                fetched = await client.get_messages(chat_id, msg_ids)
                if "_tg_mark_client_ok" in globals():
                    _tg_mark_client_ok(client, base_gap=0.75)
                if not isinstance(fetched, list):
                    fetched = [fetched]
                return sorted([m for m in fetched if m and not getattr(m, "empty", False)], key=lambda x: x.id)
            except (AuthKeyUnregistered, UserDeactivated):
                raise
            except Exception as exc:
                fw_s = _v_extract_flood_seconds(exc)
                if fw_s > 0:
                    await _video_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                    continue
                if attempt == 4:
                    raise
                await _video_interruptible_sleep(min(30, 2 ** (attempt + 1)))
        return []

    # 1. Probe actual latest message ID in this channel/topic
    top_msgs = await _invoke_page(offset_id=0, limit=1)
    top_id = max((int(getattr(m, "id", 0) or 0) for m in top_msgs), default=0)
    logger.info(f"🔎 [VideoAddon] Probe {chat_id} (topic={topic_id}): checkpoint=#{floor_id}, latest=#{top_id}")
    if top_id <= floor_id:
        return

    async def _yield_ordered(win_dict: dict):
        if not win_dict:
            return
        ordered = [win_dict[k] for k in sorted(win_dict.keys())]
        for chunk_start in range(0, len(ordered), 100):
            if VIDEO_STATE["stop_requested"]:
                return
            chunk = ordered[chunk_start:chunk_start + 100]
            plan, fetch_ids = [], []
            for rm in chunk:
                if VIDEO_STATE["stop_requested"]:
                    return
                if not use_topic_replies and "_raw_msg_matches_topic" in globals() and not _raw_msg_matches_topic(rm, topic_id):
                    continue
                rm_id = int(rm.id)
                if not _v_raw_msg_is_candidate(rm):
                    plan.append(("non_video", (rm_id, _v_describe_raw_skip(rm))))
                    continue
                iid = _v_make_item_id(chat_id, rm_id)
                sub_id = f"sub_{str(int(chat_id)).replace('-', 'n')}_{rm_id}"
                existing = VIDEO_BY_ID.get(iid)
                rm_cap = getattr(rm, "message", None) or ""
                unstitched_split = bool(
                    rescan_unmatched
                    and existing
                    and not existing.get("is_split_video")
                    and _v_parse_split_info(existing.get("fileName") or "", rm_cap)
                )
                stale_parse = False
                if rescan_unmatched and existing and existing.get("fileName"):
                    rep = _video_parse_release_info(existing.get("fileName") or "", caption=rm_cap)
                    old_clean = (existing.get("clean_title") or "").strip().lower()
                    new_clean = (rep.get("clean_title") or "").strip().lower()
                    stale_parse = (
                        (old_clean != new_clean and _v_title_similarity(old_clean, new_clean) < 0.75)
                        or (existing.get("media_type") != rep.get("media_type"))
                        or (existing.get("season") != rep.get("season"))
                        or (existing.get("episode") != rep.get("episode"))
                    )
                stale_iso = bool(rescan_unmatched and existing and str(existing.get("fileName") or "").lower().endswith(".iso"))
                if (
                    (existing and not unstitched_split and not stale_parse and not stale_iso and (not rescan_unmatched or existing.get("matched")))
                    or sub_id in VIDEO_SUB_BY_ID
                    or _video_store().has_video_msg_ref(int(chat_id), rm_id)
                ):
                    plan.append(("existing", rm_id))
                    continue
                plan.append(("fetch", rm_id))
                fetch_ids.append(rm_id)

            fetched_by_id = {}
            if fetch_ids:
                for m in await _fetch_batch(fetch_ids):
                    fetched_by_id[int(m.id)] = m

            for kind, rm_payload in plan:
                if VIDEO_STATE["stop_requested"]:
                    return
                if kind in ("non_video", "existing"):
                    yield (kind, rm_payload)
                else:
                    rm_id = int(rm_payload)
                    m = fetched_by_id.get(rm_id)
                    if not m:
                        yield ("non_video", (rm_id, {"file_name": f"msg_{rm_id}", "mime_type": "", "size_bytes": 0, "reason": "Message deleted or inaccessible during batch fetch"}))
                    elif use_topic_replies or ("_msg_matches_topic" not in globals()) or _msg_matches_topic(m, topic_id):
                        yield ("message", m)
                    else:
                        yield ("non_video", (rm_id, None))

            await _video_interruptible_sleep(0.25)

    # 2a. Gap-free top-down topic scan (zero wasted RPCs across sparse forum topic IDs)
    if use_topic_replies:
        pending_blocks = []
        win_raw = {}
        back_offset = 0
        while True:
            if VIDEO_STATE["stop_requested"]:
                return
            raw_msgs = await _invoke_page(offset_id=back_offset, limit=100)
            if not raw_msgs:
                break
            reached_floor = False
            oldest = None
            for rm in raw_msgs:
                mid = int(getattr(rm, "id", 0) or 0)
                if mid <= 0:
                    continue
                if oldest is None or mid < oldest:
                    oldest = mid
                if mid <= floor_id:
                    reached_floor = True
                else:
                    win_raw[mid] = rm
            if reached_floor or oldest is None or oldest <= 1 or oldest == back_offset:
                break
            back_offset = oldest
            if len(win_raw) >= 1000:
                pending_blocks.append((min(win_raw.keys()), max(win_raw.keys())))
                win_raw.clear()
            await _video_interruptible_sleep(0.2)

        async for item in _yield_ordered(win_raw):
            yield item
        win_raw.clear()

        for b_min, b_max in reversed(pending_blocks):
            if VIDEO_STATE["stop_requested"]:
                return
            rep_raw = {}
            rep_off = b_max + 1
            while True:
                if VIDEO_STATE["stop_requested"]:
                    return
                raw_msgs = await _invoke_page(offset_id=rep_off, limit=100)
                if not raw_msgs:
                    break
                reached_min = False
                oldest = None
                for rm in raw_msgs:
                    mid = int(getattr(rm, "id", 0) or 0)
                    if mid <= 0:
                        continue
                    if oldest is None or mid < oldest:
                        oldest = mid
                    if mid < b_min:
                        reached_min = True
                    elif mid <= b_max:
                        rep_raw[mid] = rm
                if reached_min or oldest is None or oldest <= 1 or oldest == rep_off:
                    break
                rep_off = oldest
                await _video_interruptible_sleep(0.2)
            async for item in _yield_ordered(rep_raw):
                yield item
        return

    # 2b. Normal channels / General topic: bounded 1,000-ID windows
    window_size = 1000
    cur_floor = floor_id
    while cur_floor < top_id:
        if VIDEO_STATE["stop_requested"]:
            return
        win_end = min(top_id, cur_floor + window_size)
        is_final_win = (win_end >= top_id)
        back_offset = 0 if is_final_win else (win_end + 1)
        win_raw = {}

        while True:
            if VIDEO_STATE["stop_requested"]:
                return
            raw_msgs = await _invoke_page(offset_id=back_offset, limit=100)
            if not raw_msgs:
                break
            reached_floor = False
            oldest = None
            for rm in raw_msgs:
                mid = int(getattr(rm, "id", 0) or 0)
                if mid <= 0:
                    continue
                if oldest is None or mid < oldest:
                    oldest = mid
                if mid <= cur_floor:
                    reached_floor = True
                elif is_final_win or mid <= win_end:
                    win_raw[mid] = rm
            if reached_floor or oldest is None or oldest <= 1 or oldest == back_offset:
                break
            back_offset = oldest
            await _video_interruptible_sleep(0.2)

        async for item in _yield_ordered(win_raw):
            yield item

        cur_floor = win_end

def _v_recalc_source_counts(src: dict):
    tot, m, um = _video_store().count_video(src["key"])
    src["indexed_count"] = tot
    src["matched_count"] = m
    src["unmatched_count"] = um


async def _v_purge_stale_split_docs(chat_id: int, anchor_msg_id: int, parts_map: list):
    if not parts_map or len(parts_map) < 2:
        return
    stale_ids = [
        _v_make_item_id(chat_id, int(p["msg_id"]))
        for p in parts_map
        if int(p["msg_id"]) != int(anchor_msg_id)
    ]
    store = _video_store()
    found = [sid for sid in stale_ids if store.has_video_item(sid)]
    if found:
        await db.delete_video_items(found)

async def _v_consolidate_existing_splits():
    """Auto-stitches unstitched consecutive split video parts already stored in MongoDB."""
    store = _video_store()

    def _scan_groups():
        g = {}
        for item in store.iter_video_items(batch_size=1000):
            if item.get("is_split_video") or item.get("is_zip_entry"):
                continue
            sp = _v_parse_split_info(item.get("fileName") or "")
            if not sp or sp[3]:
                continue
            norm_key, part_num, stripped_name, _ = sp
            chat_id = int(item.get("chat_id") or 0)
            if not chat_id:
                continue
            g.setdefault((chat_id, norm_key), []).append((part_num, stripped_name, item))
        return g

    groups = await asyncio.to_thread(_scan_groups)

    updated_anchors = []
    delete_ids = []
    for (chat_id, _norm_key), entries in groups.items():
        by_num = {}
        for part_num, stripped_name, item in sorted(entries, key=lambda x: int(x[2].get("msg_id") or 0)):
            by_num.setdefault(part_num, (stripped_name, item))
        if len(by_num) < 2:
            continue
        nums = sorted(by_num.keys())
        if nums != list(range(1, len(nums) + 1)):
            continue
        msg_ids = [int(by_num[n][1].get("msg_id") or 0) for n in nums]
        if max(msg_ids) - min(msg_ids) > 100:
            continue

        stripped_name, anchor = by_num[1]
        parts_map = []
        cum = 0
        for n in nums:
            it = by_num[n][1]
            sz = int(it.get("sizeBytes") or 0)
            if sz <= 0:
                parts_map = []
                break
            parts_map.append({"msg_id": int(it["msg_id"]), "start": cum, "end": cum + sz, "size": sz})
            cum += sz
        if len(parts_map) < 2:
            continue

        anchor["is_split_video"] = True
        anchor["split_parts_count"] = len(parts_map)
        anchor["zip_parts"] = parts_map
        anchor["sizeBytes"] = cum
        anchor["fileName"] = stripped_name
        anchor.pop("segment_part", None)
        updated_anchors.append(_v_strip_internal(anchor))

        for n in nums[1:]:
            delete_ids.append(str(by_num[n][1]["id"]))
        logger.info(f"🧩 [VideoAddon] Auto-stitched {len(parts_map)} part(s) -> {stripped_name} ({_v_pretty_size(cum)})")

    if not updated_anchors and not delete_ids:
        return 0

    if delete_ids:
        await db.delete_video_items(delete_ids)
    if updated_anchors:
        await db.bulk_upsert_video_items(updated_anchors)

    await _v_sync_memory_async()
    cfg = VIDEO_STATE.get("config") or {}
    for s in cfg.get("sources", []):
        _v_recalc_source_counts(s)
    await _video_save_config_safe(cfg)
    return len(updated_anchors)

_V_STANDALONE_PART_VIDEO_RE = re.compile(
    r"(?i)[._\-\s](?:part|cd|disc|disk)[\s._-]*0*(\d{1,3})\.(?:mkv|mp4|avi|ts|m4v|mov|wmv|webm|flv|m2ts|mts|mpg|mpeg)$"
)


async def _v_repair_existing_part_videos():
    """
    One-time startup repair for already-indexed items in MongoDB:
      1. Un-stitches previously stitched standalone part001.mkv / part002.mkv items
         back into separate Part 1 / Part 2 docs (keeping all TMDB/IMDb posters & metadata).
      2. Marks genuine .mkv.001 raw byte-splits as split_verified=True so future boots skip them.
      3. Backfills segment_part on standalone TG/GDrive part001.mkv / CD1.mkv files.
    """
    await asyncio.sleep(3)
    try:
        # 1. Inspect only unverified stitched non-ZIP video items
        store = _video_store()
        candidates = await asyncio.to_thread(lambda: [
            v for v in store.iter_video_items(batch_size=1000)
            if v.get("is_split_video")
            and not v.get("is_zip_entry")
            and not v.get("split_verified")
            and isinstance(v.get("zip_parts"), list)
            and len(v["zip_parts"]) >= 2
            and int(v.get("chat_id") or 0) != 0
        ])

        to_delete_ids = []
        to_upsert = []
        unpacked_count = 0

        if candidates:
            owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
            uclient = await _v_get_history_client()

            by_chat = {}
            for item in candidates:
                by_chat.setdefault(int(item["chat_id"]), []).append(item)

            for chat_id, items in by_chat.items():
                all_mids = sorted({
                    int(p["msg_id"])
                    for it in items
                    for p in it["zip_parts"]
                    if p.get("msg_id")
                })
                client = uclient
                if client is None and all_mids:
                    pool, _ = await _get_working_tg_pool(owner_id, chat_id, all_mids[0])
                    client = pool[0] if pool else None
                if client is None:
                    continue

                msg_map = {}
                for off in range(0, len(all_mids), 100):
                    batch_ids = all_mids[off:off + 100]
                    try:
                        msgs = await client.get_messages(chat_id, batch_ids)
                        if not isinstance(msgs, list):
                            msgs = [msgs]
                        for m in msgs:
                            if m and getattr(m, "id", None) and not getattr(m, "empty", False):
                                msg_map[int(m.id)] = m
                    except Exception as exc:
                        logger.warning(f"[VideoAddon] Split-repair lookup failed for {chat_id}: {exc}")

                for anchor in items:
                    parts = anchor["zip_parts"]
                    has_trailing_raw = False
                    has_pre_ext_video = False
                    part_infos = []

                    for idx, p in enumerate(parts):
                        pmid = int(p.get("msg_id") or 0)
                        m = msg_map.get(pmid)
                        media = (getattr(m, "document", None) or getattr(m, "video", None)) if m else None
                        orig_fn = (getattr(media, "file_name", None) or "").strip() if media else ""
                        cap = (getattr(m, "caption", None) or "").strip() if m else ""
                        dur = int(getattr(media, "duration", 0) or 0) or None if media else None
                        sz = int(p.get("size") or (getattr(media, "file_size", 0) if media else 0) or 0)

                        texts = [orig_fn, *cap.splitlines()]
                        for t in texts:
                            if not t:
                                continue
                            if _V_TRAILING_SPLIT_RE.search(t):
                                has_trailing_raw = True
                            pm = _V_STANDALONE_PART_VIDEO_RE.search(t.strip())
                            if pm:
                                has_pre_ext_video = True

                        seg_num = None
                        for t in texts:
                            pm = _V_STANDALONE_PART_VIDEO_RE.search((t or "").strip())
                            if pm and int(pm.group(1)) > 0:
                                seg_num = int(pm.group(1))
                                break

                        part_infos.append({
                            "msg_id": pmid,
                            "size": sz,
                            "file_name": orig_fn,
                            "duration": dur,
                            "seg_num": seg_num or (idx + 1),
                        })

                    if has_trailing_raw or not has_pre_ext_video:
                        # Real raw binary split (.mkv.001) — keep stitched and skip on future boots
                        if any(msg_map.get(int(p.get("msg_id") or 0)) for p in parts):
                            anchor["split_verified"] = True
                            to_upsert.append(_v_strip_internal(anchor))
                        continue

                    # Standalone part001.mkv / part002.mkv — un-stitch into separate Part 1 / Part 2 docs
                    to_delete_ids.append(str(anchor["id"]))
                    base_fn = anchor.get("fileName") or f"{anchor.get('title') or 'video'}.mkv"
                    stem, ext = base_fn.rsplit(".", 1) if "." in base_fn else (base_fn, "mkv")

                    for info in part_infos:
                        if not info["msg_id"] or info["size"] <= 0:
                            continue
                        doc = dict(_v_strip_internal(anchor))
                        doc.pop("is_split_video", None)
                        doc.pop("split_parts_count", None)
                        doc.pop("zip_parts", None)
                        doc.pop("split_verified", None)
                        doc["id"] = _v_make_item_id(chat_id, info["msg_id"])
                        doc["msg_id"] = info["msg_id"]
                        doc["sizeBytes"] = info["size"]
                        doc["fileName"] = info["file_name"] or f"{stem}.part{info['seg_num']:03d}.{ext}"
                        doc["segment_part"] = info["seg_num"]
                        if info["duration"]:
                            doc["duration"] = info["duration"]
                        to_upsert.append(doc)

                    unpacked_count += 1
                    logger.info(f"✂️ [VideoAddon] Un-stitched {len(part_infos)} standalone parts -> {base_fn} (Part 1..{len(part_infos)})")

        # 2. Backfill segment_part on already-indexed standalone files (TG + GDrive)
        def _scan_backfill():
            bf = []
            for item in store.iter_video_items(batch_size=1000):
                if item.get("is_split_video") or item.get("segment_part"):
                    continue
                fn = item.get("fileName") or ""
                m = _V_STANDALONE_PART_VIDEO_RE.search(fn)
                if m and int(m.group(1)) > 0:
                    item["segment_part"] = int(m.group(1))
                    bf.append(_v_strip_internal(item))
            return bf

        bf_docs = await asyncio.to_thread(_scan_backfill)
        backfilled = len(bf_docs)
        to_upsert.extend(bf_docs)

        if to_delete_ids or to_upsert:
            if to_delete_ids:
                await db.delete_video_items(list(set(to_delete_ids)))
            if to_upsert:
                dedup = {d["id"]: d for d in to_upsert}
                await db.bulk_upsert_video_items(list(dedup.values()))
            await _v_sync_memory_async()
            cfg = VIDEO_STATE.get("config") or {}
            for s in cfg.get("sources", []):
                _v_recalc_source_counts(s)
            if unpacked_count or backfilled:
                logger.info(f"✅ [VideoAddon] Part-file repair complete: un-stitched {unpacked_count} movie(s), backfilled {backfilled} standalone item(s).")
    except Exception as exc:
        logger.warning(f"[VideoAddon] Part-file repair skipped/error: {exc}")

async def _v_scan_single_source(client, src: dict, mode: str = "resume"):
    chat_id = int(src["chat_id"])
    topic_id = src.get("topic_id")
    source_key = src["key"]
    source_cat = src.get("category") or "auto"
    owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
    store = _video_store()

    if mode == "wipe":
        _v_cancel_live_queue(source_key=source_key)
        VIDEO_FAST_START_CACHE.clear()
        VIDEO_HEAD_CACHE.clear()
        VIDEO_TAIL_CACHE.clear()
        VIDEO_SUB_BYTES_CACHE.clear()
        _V_CATALOG_CACHE.clear()
        _V_DAV_INDEX_CACHE.clear()
        await db.delete_video_items_by_source(source_key)
        await db.delete_video_subtitles_by_source(source_key)
        await asyncio.to_thread(store.clear_scan_logs, "video", source_key)
        store.clear_video_msg_refs_for_chat(chat_id)
        src["resume_offset_id"] = 0
        src["highest_msg_id"] = 0
        src["completed"] = False
        src["scanned_count"] = 0
        src["indexed_count"] = 0
        src["matched_count"] = 0
        src["unmatched_count"] = 0
        src["skipped_non_video"] = 0
        src["skipped_existing"] = 0
        src["error_count"] = 0
        logger.info(f"🧹 [VideoAddon] Wiped source {source_key} ({src.get('title', source_key)}) for fresh scan.")
    elif mode == "full":
        src["resume_offset_id"] = 0
        src["completed"] = False
        src["scanned_count"] = 0
        src["skipped_non_video"] = 0
        src["skipped_existing"] = 0
        src["error_count"] = 0
        await asyncio.to_thread(store.clear_scan_logs, "video", source_key)
        store.clear_video_msg_refs_for_chat(chat_id)

    src["status"] = "scanning"
    src["last_error"] = ""
    VIDEO_STATE["active_source_key"] = source_key
    VIDEO_STATE["active_source_title"] = src.get("title", source_key)
    await _video_save_config_safe()

    chat_username = str(src.get("username") or "").strip().lstrip("@")
    try:
        ch_obj = await client.get_chat(chat_id)
        if getattr(ch_obj, "username", None):
            chat_username = str(ch_obj.username).strip().lstrip("@")
            src["username"] = chat_username
    except Exception:
        if "_music_warm_peer_from_dialogs" in globals():
            await _music_warm_peer_from_dialogs(client, chat_id)

    start_after_id = int(src.get("resume_offset_id") or 0)
    last_seen = start_after_id
    batch_upsert = []
    log_batch = []
    processed = 0
    src_title = src.get("title") or source_key

    def _queue_log(mid: int, fname: str, reason: str, category: str = "skipped", mime: str = "", sz: int = 0):
        log_batch.append({
            "service": "video",
            "source_key": source_key,
            "source_title": src_title,
            "chat_id": chat_id,
            "topic_id": int(topic_id or 0),
            "msg_id": int(mid),
            "msg_link": _v_build_tg_msg_link(chat_id, mid, topic_id=topic_id, username=chat_username),
            "file_name": str(fname or f"msg_{mid}"),
            "mime_type": str(mime or ""),
            "size_bytes": int(sz or 0),
            "category": category,
            "reason": str(reason or "Skipped"),
        })

    async def _flush_logs():
        if log_batch:
            to_write = list(log_batch)
            log_batch.clear()
            try:
                await asyncio.to_thread(store.record_scan_logs_bulk, to_write)
            except Exception:
                pass

    try:
        async for kind, item in _v_iter_source_messages(
            client, chat_id, topic_id=topic_id, start_after_id=start_after_id,
            owner_id=owner_id, rescan_unmatched=(mode in ("full", "wipe")),
        ):
            if VIDEO_STATE["stop_requested"]:
                break

            skip_meta = None
            if kind == "non_video":
                if isinstance(item, tuple):
                    msg_id, skip_meta = int(item[0]), item[1]
                else:
                    msg_id = int(item)
            elif kind == "existing":
                msg_id = int(item)
            else:
                msg_id = int(item.id)

            src["scanned_count"] = int(src.get("scanned_count") or 0) + 1
            if msg_id > last_seen:
                last_seen = int(msg_id)
            if msg_id > int(src.get("highest_msg_id") or 0):
                src["highest_msg_id"] = int(msg_id)

            if kind == "non_video":
                src["skipped_non_video"] = int(src.get("skipped_non_video") or 0) + 1
                if isinstance(skip_meta, dict):
                    _queue_log(
                        msg_id, skip_meta.get("file_name", ""), skip_meta.get("reason", "Skipped non-video"),
                        category="skipped", mime=skip_meta.get("mime_type", ""), sz=skip_meta.get("size_bytes", 0),
                    )
            elif kind == "existing":
                src["skipped_existing"] = int(src.get("skipped_existing") or 0) + 1
            else:
                msg = item
                if store.has_video_msg_ref(int(chat_id), int(msg.id)):
                    src["skipped_existing"] = int(src.get("skipped_existing") or 0) + 1
                    continue
                if _v_is_zip_message(msg):
                    zdoc = msg.document
                    zname = _v_decode_percent(getattr(zdoc, "file_name", None) or f"zip_{msg.id}.zip")
                    zsz = int(getattr(zdoc, "file_size", 0) or 0)
                    zmime = getattr(zdoc, "mime_type", None) or "application/zip"
                    VIDEO_STATE["current_item"] = f"#{msg.id} [ZIP] • {zname[:50]}"
                    z_skip = {}
                    try:
                        z_items = await _v_parse_zip_message(
                            msg, client, chat_id, topic_id=topic_id, source_key=source_key,
                            source_category=source_cat, skip_info=z_skip,
                        )
                        if not z_items:
                            src["skipped_non_video"] = int(src.get("skipped_non_video") or 0) + 1
                            _queue_log(msg.id, zname, z_skip.get("reason") or "ZIP contained no streamable video files", category="skipped", mime=zmime, sz=zsz)
                        else:
                            store.add_video_msg_ref(int(chat_id), int(msg.id), "zip", z_items[0]["id"])
                            if int(z_items[0]["msg_id"]) != int(msg.id):
                                store.add_video_msg_ref(int(chat_id), int(z_items[0]["msg_id"]), "zip", z_items[0]["id"])
                            keep_ids = {zi["id"] for zi in z_items}
                            anchor_ids = {int(zi["msg_id"]) for zi in z_items}
                            stale_z = store.find_stale_zip_video_ids(int(chat_id), anchor_ids, keep_ids)
                            if stale_z:
                                await db.delete_video_items(stale_z)
                            for zi in z_items:
                                if not zi.get("matched"):
                                    _queue_log(
                                        int(zi.get("msg_id") or msg.id),
                                        zi.get("fileName") or zname,
                                        f"Unmatched metadata (parsed title='{zi.get('clean_title')}', year={zi.get('year') or '-'}, type={zi.get('media_type')})",
                                        category="unmatched",
                                        mime=zi.get("mimeType") or zmime,
                                        sz=int(zi.get("sizeBytes") or zsz),
                                    )
                                if zi.get("_unchanged"):
                                    continue
                                if zi.get("zip_parts"):
                                    await _v_purge_stale_split_docs(chat_id, zi["msg_id"], zi["zip_parts"])
                                batch_upsert.append(_v_strip_internal(zi))
                    except Exception as e:
                        src["error_count"] = int(src.get("error_count") or 0) + 1
                        src["last_error"] = str(e)[:180]
                        _queue_log(msg.id, zname, f"ZIP parse error: {type(e).__name__}: {str(e)[:180]}", category="error", mime=zmime, sz=zsz)
                        logger.warning(f"⚠️ [VideoAddon] Parse failed on #{msg.id} in {source_key}: {e}")
                elif _v_is_subtitle_message(msg):
                    sdoc = msg.document
                    sname = _v_decode_percent(getattr(sdoc, "file_name", None) or f"sub_{msg.id}.srt")
                    ssz = int(getattr(sdoc, "file_size", 0) or 0)
                    try:
                        sub_doc = await _v_parse_subtitle_message(msg, chat_id, topic_id=topic_id, source_key=source_key, source_category=source_cat)
                        if sub_doc:
                            await db.upsert_video_subtitle(sub_doc)
                        else:
                            _queue_log(msg.id, sname, "Subtitle skipped — could not resolve matching title", category="skipped", mime="text/plain", sz=ssz)
                    except Exception as sub_e:
                        _queue_log(msg.id, sname, f"Subtitle parse error: {type(sub_e).__name__}: {str(sub_e)[:160]}", category="error", mime="text/plain", sz=ssz)
                elif _v_is_video_message(msg):
                    media = getattr(msg, "video", None) or getattr(msg, "document", None)
                    fname = _v_decode_percent(getattr(media, "file_name", None) or f"video_{msg.id}")
                    fsz = int(getattr(media, "file_size", 0) or 0)
                    fmime = getattr(media, "mime_type", None) or ""
                    VIDEO_STATE["current_item"] = f"#{msg.id} • {fname[:55]}"
                    v_skip = {}
                    try:
                        parsed = await _v_parse_video_message(
                            msg, chat_id, topic_id=topic_id, source_key=source_key,
                            source_category=source_cat, client=client, skip_info=v_skip,
                        )
                        if parsed:
                            if not parsed.get("matched"):
                                _queue_log(
                                    int(parsed.get("msg_id") or msg.id),
                                    parsed.get("fileName") or fname,
                                    f"Unmatched metadata (parsed title='{parsed.get('clean_title')}', year={parsed.get('year') or '-'}, type={parsed.get('media_type')})",
                                    category="unmatched",
                                    mime=parsed.get("mimeType") or fmime,
                                    sz=int(parsed.get("sizeBytes") or fsz),
                                )
                            if parsed.get("zip_parts"):
                                await _v_purge_stale_split_docs(chat_id, parsed["msg_id"], parsed["zip_parts"])
                            batch_upsert.append(_v_strip_internal(parsed))
                        else:
                            src["skipped_non_video"] = int(src.get("skipped_non_video") or 0) + 1
                            _queue_log(msg.id, fname, v_skip.get("reason") or "Video skipped by parser", category="skipped", mime=fmime, sz=fsz)
                    except Exception as e:
                        src["error_count"] = int(src.get("error_count") or 0) + 1
                        src["last_error"] = str(e)[:180]
                        _queue_log(msg.id, fname, f"Video parse error: {type(e).__name__}: {str(e)[:180]}", category="error", mime=fmime, sz=fsz)
                        logger.warning(f"⚠️ [VideoAddon] Parse failed on #{msg.id} in {source_key}: {e}")
                else:
                    src["skipped_non_video"] = int(src.get("skipped_non_video") or 0) + 1
                    med = getattr(msg, "document", None) or getattr(msg, "video", None)
                    if med:
                        _queue_log(
                            msg.id,
                            _v_decode_percent(getattr(med, "file_name", None) or f"file_{msg.id}"),
                            "Message did not match video, ZIP, or subtitle criteria",
                            category="skipped",
                            mime=getattr(med, "mime_type", None) or "",
                            sz=int(getattr(med, "file_size", 0) or 0),
                        )

            processed += 1
            if processed >= 25 or len(batch_upsert) >= 20:
                had_new = bool(batch_upsert)
                if batch_upsert:
                    await db.bulk_upsert_video_items(batch_upsert)
                    batch_upsert.clear()
                await _flush_logs()
                src["resume_offset_id"] = last_seen
                _v_recalc_source_counts(src)
                await _video_save_config_safe()
                if had_new:
                    await _v_sync_memory_async()
                    _v_trim_ram()
                processed = 0
                await asyncio.sleep(0.05)

        if batch_upsert:
            await db.bulk_upsert_video_items(batch_upsert)
            batch_upsert.clear()
        await _flush_logs()
        src["resume_offset_id"] = last_seen
        _v_recalc_source_counts(src)
        VIDEO_STATE["current_item"] = ""
        src["completed"] = not VIDEO_STATE["stop_requested"]
        src["status"] = "paused" if VIDEO_STATE["stop_requested"] else "completed"
        await _video_save_config_safe()
        await _v_sync_memory_async()
        await _v_consolidate_existing_splits()
    except asyncio.CancelledError:
        if batch_upsert:
            await db.bulk_upsert_video_items(batch_upsert)
        await _flush_logs()
        src["resume_offset_id"] = last_seen
        _v_recalc_source_counts(src)
        VIDEO_STATE["current_item"] = ""
        src["completed"] = False
        src["status"] = "paused"
        await _video_save_config_safe()
        await _v_sync_memory_async()
        raise
    except Exception as exc:
        if batch_upsert:
            await db.bulk_upsert_video_items(batch_upsert)
        await _flush_logs()
        src["resume_offset_id"] = last_seen
        _v_recalc_source_counts(src)
        VIDEO_STATE["current_item"] = ""
        src["status"] = "error"
        src["last_error"] = str(exc)[:200]
        await _video_save_config_safe()
        logger.error(f"[VideoAddon] Scan error on {source_key}: {exc}", exc_info=True)

async def run_video_scan_queue(mode: str = "resume", target_source_key=None):
    if VIDEO_STATE["scanning"]:
        return {"status": "already_scanning", "message": "A cinema scan is already running."}
    uclient = await _v_get_history_client()
    if not uclient:
        return {"status": "error", "message": "Connect your Telegram User Session in Settings first."}

    cfg = VIDEO_STATE.get("config") or {}
    sources = cfg.get("sources", [])
    queue = [s for s in sources if s.get("enabled", True) and (not target_source_key or s.get("key") == target_source_key)]
    if not queue:
        return {"status": "error", "message": "No enabled cinema sources to scan."}

    await _video_ensure_sqlite_hydrated(int(VIDEO_STATE.get("owner_user_id") or get_current_tenant_uid() or 0), cfg)

    cfg["scan_wanted"] = True
    if target_source_key:
        cfg["scan_target_key"] = target_source_key
    else:
        cfg.pop("scan_target_key", None)
    await _video_save_config_safe(cfg)

    VIDEO_STATE["scanning"] = True
    VIDEO_STATE["stop_requested"] = False

    async def _runner():
        import gc
        nonlocal uclient
        my_task = asyncio.current_task()
        try:
            for src in queue:
                if VIDEO_STATE["stop_requested"]:
                    break
                cur_mode = mode
                for attempt in range(3):
                    if VIDEO_STATE["stop_requested"]:
                        break
                    if not uclient or not getattr(uclient, "is_connected", False):
                        uclient = await _v_get_history_client()
                        if not uclient:
                            await _video_interruptible_sleep(15)
                            continue
                    await _v_scan_single_source(uclient, src, mode=cur_mode)
                    if src.get("status") != "error" or VIDEO_STATE["stop_requested"]:
                        break
                    cur_mode = "resume"
                    backoff = 15 * (attempt + 1)
                    logger.warning(f"🔁 [VideoAddon] Retrying {src['key']} in {backoff}s (attempt {attempt + 2}/3)...")
                    await _video_interruptible_sleep(backoff)
                gc.collect()

            if not VIDEO_STATE["stop_requested"]:
                cfg_now = VIDEO_STATE.get("config") or {}
                cfg_now["scan_wanted"] = False
                cfg_now.pop("scan_target_key", None)
                await _video_save_config_safe(cfg_now)
        except asyncio.CancelledError:
            pass
        finally:
            if VIDEO_STATE.get("scan_task") is my_task:
                VIDEO_STATE["scanning"] = False
                VIDEO_STATE["active_source_key"] = ""
                VIDEO_STATE["active_source_title"] = ""
                VIDEO_STATE["current_item"] = ""
                VIDEO_STATE["scan_task"] = None

    VIDEO_STATE["scan_task"] = asyncio.create_task(_runner())
    return {"status": "success", "message": f"Cinema scan started ({mode}) for {len(queue)} source(s)."}


async def stop_video_scan(preserve_resume=False, target_source_key=None):
    _v_cancel_live_queue(source_key=target_source_key)
    cfg = VIDEO_STATE.get("config") or {}
    if target_source_key and VIDEO_STATE.get("active_source_key") != target_source_key:
        for s in cfg.get("sources", []):
            if s.get("key") == target_source_key:
                s["status"] = "paused"
                s["completed"] = False
        await _video_save_config_safe(cfg)
        return {"status": "success", "message": f"Source paused ({target_source_key})."}

    VIDEO_STATE["stop_requested"] = True
    task = VIDEO_STATE.get("scan_task")
    if task and not task.done():
        task.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
        except Exception:
            pass
    if not preserve_resume:
        cfg["scan_wanted"] = False
        cfg.pop("scan_target_key", None)
    for s in cfg.get("sources", []):
        if s.get("status") == "scanning" or (target_source_key and s.get("key") == target_source_key):
            s["status"] = "paused"
            s["completed"] = False
    await _video_save_config_safe(cfg)
    VIDEO_STATE["scanning"] = False
    VIDEO_STATE["active_source_key"] = ""
    VIDEO_STATE["active_source_title"] = ""
    VIDEO_STATE["current_item"] = ""
    VIDEO_STATE["flood_wait_until"] = 0.0
    VIDEO_STATE["scan_task"] = None
    return {"status": "success", "message": "Cinema scan paused and checkpoint saved."}

async def _video_re_enrich_unmatched():
    """Re-runs TMDB/AniList lookups on all currently unmatched videos (after adding a TMDB key)."""
    if VIDEO_STATE["scanning"]:
        return {"status": "error", "message": "Pause the active scan first."}
    VIDEO_META_CACHE.clear()
    await db.clear_video_meta_cache()
    VIDEO_STATE["scanning"] = True
    VIDEO_STATE["stop_requested"] = False

    async def _worker():
        my_task = asyncio.current_task()
        try:
            batch = []
            targets = await asyncio.to_thread(_video_store().list_unmatched_videos)
            for idx, item in enumerate(targets, start=1):
                if VIDEO_STATE["stop_requested"]:
                    break
                src_cat = next((s.get("category") or "auto" for s in (VIDEO_STATE.get("config") or {}).get("sources", []) if s.get("key") == item.get("source_key")), "auto")
                if item.get("fileName"):
                    reparsed = _video_parse_release_info(item["fileName"], source_category=src_cat)
                    if _v_score_parsed_candidate(reparsed, item["fileName"], is_caption=False) > 0:
                        item["clean_title"] = reparsed["clean_title"]
                        if reparsed.get("year"):
                            item["year"] = reparsed["year"]
                        if reparsed.get("season") is not None and item.get("season") is None:
                            item["season"] = reparsed["season"]
                            item["episode"] = reparsed["episode"]
                            item["episode_end"] = reparsed["episode_end"]
                        if item.get("resolution") in (None, "", "SD") and reparsed.get("resolution") not in (None, "", "SD"):
                            item["resolution"] = reparsed["resolution"]
                VIDEO_STATE["current_item"] = f"TMDB/AniList {idx}/{len(targets)} • {item.get('clean_title', '')[:45]}"
                meta = await _resolve_video_metadata(
                    item.get("clean_title") or item.get("title") or "",
                    year=item.get("year"),
                    media_type=item.get("media_type") or "movie",
                    is_anime_movie=bool(item.get("is_anime_movie")),
                    is_asian_movie=bool(item.get("is_asian_movie")),
                    season=item.get("season"), episode=item.get("episode"),
                    hints=_v_build_release_hints(item),
                    explicit_id=_v_extract_explicit_id(item.get("fileName") or ""),
                )
                if meta:
                    for k in ("title", "year", "original_language", "country", "canonical_id", "imdb_id", "tmdb_id", "kitsu_id", "anilist_id", "mal_id", "mdl_slug", "poster", "background", "description", "genres", "rating", "meta_source", "resolved_media_type", "resolved_is_anime_movie", "resolved_is_asian_movie"):
                        if meta.get(k) is not None:
                            item[k] = meta[k]
                    item["matched"] = bool(meta.get("imdb_id") or meta.get("tmdb_id") or meta.get("kitsu_id") or meta.get("anilist_id"))
                    _v_refine_media_type(item, src_cat)
                    batch.append(_v_strip_internal(item))
                if len(batch) >= 25:
                    await db.bulk_upsert_video_items(batch)
                    batch.clear()
            if batch:
                await db.bulk_upsert_video_items(batch)
            for s in (VIDEO_STATE.get("config") or {}).get("sources", []):
                _v_recalc_source_counts(s)
            await _video_save_config_safe()
            await _v_sync_memory_async()
        finally:
            if VIDEO_STATE.get("scan_task") is my_task:
                VIDEO_STATE["scanning"] = False
                VIDEO_STATE["current_item"] = ""
                VIDEO_STATE["scan_task"] = None

    VIDEO_STATE["scan_task"] = asyncio.create_task(_worker())
    return {"status": "success", "message": "Refreshing TMDB/AniList metadata for unmatched items..."}


async def _v_is_monitored_chat(_, __, message):
    return bool(message.chat and int(message.chat.id) in VIDEO_SOURCE_CHAT_IDS)


_is_video_source_filter = filters.create(_v_is_monitored_chat)


async def _v_live_flush_worker():
    try:
        while _VIDEO_LIVE_QUEUE:
            # 1. Wait for quiet window after last burst message AND zero active DL/Batch/Watcher/Scan tasks
            while _VIDEO_LIVE_QUEUE:
                cfg = VIDEO_STATE.get("config") or {}
                if not cfg.get("enabled") or not cfg.get("auto_scan_new", False):
                    _VIDEO_LIVE_QUEUE.clear()
                    _VIDEO_LIVE_INFLIGHT.clear()
                    return
                if _v_is_system_busy_for_live():
                    await asyncio.sleep(5.0)
                    continue
                rem = _VIDEO_LIVE_DEBOUNCE_SEC - (time.monotonic() - float(VIDEO_STATE.get("live_last_ts") or 0.0))
                if rem > 0:
                    await asyncio.sleep(min(rem, 5.0))
                    continue
                break

            if not _VIDEO_LIVE_QUEUE:
                break

            # 2. Drain batch in chronological msg_id order
            batch_keys = sorted(_VIDEO_LIVE_QUEUE.keys(), key=lambda k: k[1])
            batch = [(k, _VIDEO_LIVE_QUEUE.pop(k)) for k in batch_keys]
            cfg = VIDEO_STATE.get("config") or {}
            src_by_key = {s.get("key"): s for s in cfg.get("sources", [])}
            touched_srcs = []
            upsert_items = []
            added_subs = 0

            async with _VIDEO_LIVE_SEM:
                for (chat_id, msg_id), (client, message, skey) in batch:
                    iid = _v_make_item_id(chat_id, msg_id)
                    try:
                        if not cfg.get("enabled") or not cfg.get("auto_scan_new", False):
                            break
                        if _v_is_system_busy_for_live():
                            # Re-queue unprocessed item and pause until DL/Watch finishes
                            _VIDEO_LIVE_QUEUE[(chat_id, msg_id)] = (client, message, skey)
                            continue
                        matched_src = src_by_key.get(skey)
                        if not matched_src or not matched_src.get("enabled", True) or matched_src.get("status") == "paused":
                            continue

                        _st = _video_store()
                        if _v_is_subtitle_message(message):
                            sub_doc = await _v_parse_subtitle_message(
                                message, chat_id, topic_id=matched_src.get("topic_id"),
                                source_key=matched_src["key"], source_category=matched_src.get("category") or "auto",
                            )
                            if sub_doc:
                                await db.upsert_video_subtitle(sub_doc)
                                added_subs += 1
                            continue

                        if _v_is_zip_message(message):
                            if _st.has_video_msg_ref(chat_id, msg_id):
                                continue
                            z_items = await _v_parse_zip_message(
                                message, client, chat_id, topic_id=matched_src.get("topic_id"),
                                source_key=matched_src["key"], source_category=matched_src.get("category") or "auto",
                            )
                            if not z_items:
                                continue
                            _st.add_video_msg_ref(chat_id, msg_id, "zip", z_items[0]["id"])
                            if int(z_items[0]["msg_id"]) != msg_id:
                                _st.add_video_msg_ref(chat_id, int(z_items[0]["msg_id"]), "zip", z_items[0]["id"])
                            for zi in z_items:
                                if zi.get("_unchanged"):
                                    continue
                                if zi.get("zip_parts"):
                                    await _v_purge_stale_split_docs(chat_id, zi["msg_id"], zi["zip_parts"])
                                upsert_items.append(_v_strip_internal(zi))
                            if msg_id > int(matched_src.get("highest_msg_id") or 0):
                                matched_src["highest_msg_id"] = msg_id
                            touched_srcs.append(matched_src)
                            continue

                        if _st.has_video_item(iid) or _st.has_video_msg_ref(chat_id, msg_id):
                            continue
                        item = await _v_parse_video_message(
                            message, chat_id, topic_id=matched_src.get("topic_id"),
                            source_key=matched_src["key"], source_category=matched_src.get("category") or "auto", client=client,
                        )
                        if not item:
                            continue
                        if item.get("zip_parts"):
                            await _v_purge_stale_split_docs(chat_id, item["msg_id"], item["zip_parts"])
                        upsert_items.append(_v_strip_internal(item))
                        if msg_id > int(matched_src.get("highest_msg_id") or 0):
                            matched_src["highest_msg_id"] = msg_id
                        touched_srcs.append(matched_src)
                        await asyncio.sleep(0.05)
                    except Exception as e:
                        logger.warning(f"[VideoAddon] Live batch error on #{msg_id}: {e}")
                    finally:
                        if (chat_id, msg_id) not in _VIDEO_LIVE_QUEUE:
                            _VIDEO_LIVE_INFLIGHT.discard(iid)

            if upsert_items or added_subs:
                if upsert_items:
                    await db.bulk_upsert_video_items(upsert_items)
                seen_k = set()
                for s in touched_srcs:
                    if s["key"] not in seen_k:
                        seen_k.add(s["key"])
                        _v_recalc_source_counts(s)
                await _v_sync_memory_async()
                await _video_save_config_safe(cfg)
                logger.info(f"🎬 [VideoAddon] Live-indexed {len(upsert_items)} video(s), {added_subs} sub(s) after idle quiet window.")
    except asyncio.CancelledError:
        pass
    finally:
        if VIDEO_STATE.get("live_flush_task") is asyncio.current_task():
            VIDEO_STATE["live_flush_task"] = None
        if _VIDEO_LIVE_QUEUE and (VIDEO_STATE.get("config") or {}).get("auto_scan_new", False):
            VIDEO_STATE["live_flush_task"] = asyncio.create_task(_v_live_flush_worker())


async def _video_realtime_handler(client, message):
    if not message.chat:
        return
    chat_id = int(message.chat.id)
    for t_uid in list(_VIDEO_CHAT_TENANTS.get(chat_id, ())):
        if client is not app and client is not USER_CLIENTS.get(t_uid):
            continue
        create_tenant_task(t_uid, _video_realtime_handler_tenant(t_uid, client, message))


async def _video_realtime_handler_tenant(t_uid: int, client, message):
    if not await db.has_permission(t_uid, "allow_stremio"):
        return
    try:
        cfg = VIDEO_STATE.get("config") or {}
        if not cfg.get("enabled") or not cfg.get("auto_scan_new", False):
            return
        if not message.chat:
            return
        is_zip = _v_is_zip_message(message)
        is_sub = _v_is_subtitle_message(message)
        if not is_zip and not is_sub and not _v_is_video_message(message):
            return
        chat_id = int(message.chat.id)
        matched_src = None
        for src in cfg.get("sources", []):
            if not src.get("enabled", True) or src.get("status") == "paused" or int(src.get("chat_id", 0)) != chat_id:
                continue
            if ("_msg_matches_topic" not in globals()) or _msg_matches_topic(message, src.get("topic_id")):
                matched_src = src
                break
        if not matched_src:
            return

        iid = _v_make_item_id(chat_id, message.id)
        if iid in VIDEO_BY_ID or iid in _VIDEO_LIVE_INFLIGHT:
            return
        if len(_VIDEO_LIVE_QUEUE) >= _VIDEO_LIVE_QUEUE_MAX:
            return
        _VIDEO_LIVE_INFLIGHT.add(iid)
        _VIDEO_LIVE_QUEUE[(chat_id, int(message.id))] = (client, message, matched_src["key"])
        VIDEO_STATE["live_last_ts"] = time.monotonic()
        ft = VIDEO_STATE.get("live_flush_task")
        if ft is None or ft.done():
            VIDEO_STATE["live_flush_task"] = asyncio.create_task(_v_live_flush_worker())
    except Exception as e:
        logger.warning(f"[VideoAddon] Live enqueue error: {e}")

async def _v_bind_listeners():
    clients = [app]
    owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
    if owner_id and owner_id in USER_CLIENTS:
        clients.append(USER_CLIENTS[owner_id])
    for c in clients:
        key = id(c)
        if key not in VIDEO_STATE["handlers_bound"]:
            c.add_handler(MessageHandler(_video_realtime_handler, _is_video_source_filter), group=3)
            VIDEO_STATE["handlers_bound"].add(key)


async def _auto_resume_video_scan(target_source_key=None):
    for attempt in range(6):
        await asyncio.sleep(8 if attempt == 0 else 10)
        cfg = VIDEO_STATE.get("config") or {}
        if not cfg.get("enabled") or not cfg.get("scan_wanted") or VIDEO_STATE.get("scanning"):
            return
        uclient = await _v_get_history_client()
        if uclient:
            logger.info("🔄 [VideoAddon] Auto-resuming interrupted background scan...")
            await run_video_scan_queue(mode="resume", target_source_key=target_source_key)
            return
    logger.warning("⚠️ [VideoAddon] Auto-resume skipped: Telegram User Session not ready.")


async def _boot_single_video_tenant(uid: int):
    uid = int(uid)
    perms = await db.get_user_permissions(uid)
    set_tenant_shared_workers_flag(uid, bool(perms.get("allow_shared_workers", False)))
    if not await db.has_permission(uid, "allow_stremio"):
        VIDEO_STATE["ready"] = False
        VIDEO_STATE["loaded"] = True
        return

    cfg = await db.get_video_addon_config()
    if not cfg and not perms.get("allow_core_db_fallback", False):
        VIDEO_STATE["config"] = {"enabled": False, "sources": []}
        VIDEO_STATE["owner_user_id"] = uid
        VIDEO_STATE["ready"] = False
        VIDEO_STATE["loaded"] = True
        return

    changed = False
    was_interrupted = False
    if not cfg.get("url_secret"):
        cfg["url_secret"] = (os.environ.get("VIDEO_URL_SECRET", "").strip() if db.is_owner(uid) else "") or secrets.token_hex(6)
        changed = True
    if "sources" not in cfg or not isinstance(cfg["sources"], list):
        cfg["sources"] = []
        changed = True
    if "auto_scan_new" not in cfg:
        cfg["auto_scan_new"] = False
        changed = True
    if "anilist_enabled" not in cfg:
        cfg["anilist_enabled"] = True
        changed = True
    for s in cfg.get("sources", []):
        if s.get("status") == "scanning":
            s["status"] = "paused"
            was_interrupted = True
            changed = True
    if was_interrupted and not cfg.get("scan_wanted"):
        cfg["scan_wanted"] = True
        changed = True
    cfg["owner_user_id"] = uid
    if changed:
        try:
            await _video_save_config_safe(cfg)
        except Exception:
            pass

    VIDEO_STATE["config"] = cfg
    VIDEO_STATE["owner_user_id"] = uid
    VIDEO_STATE["loaded"] = True
    register_tenant_route_keys("stremio", uid, cfg.get("url_secret", ""), cfg.get("auth_username", ""))

    if not cfg.get("enabled"):
        VIDEO_STATE["ready"] = False
        _v_refresh_source_chat_set()
        return

    try:
        v_cnt, s_cnt = await _video_ensure_sqlite_hydrated(uid, cfg)
    except Exception:
        VIDEO_STATE["ready"] = False
        return

    if v_cnt > 0:
        await _v_consolidate_existing_splits()
    for s in cfg.get("sources", []):
        _v_recalc_source_counts(s)
    logger.info(f"🎬 [VideoAddon] User {uid} ready on SQLite disk index ({v_cnt} video(s), {s_cnt} subtitle(s), tier={_V_RAM_TIER}).")

    _v_refresh_source_chat_set()
    VIDEO_STATE["ready"] = True
    await _v_bind_listeners()
    gd_init = globals().get("init_gdrive_addon_service")
    if gd_init:
        await gd_init(user_id=uid)
    hi_init = globals().get("init_http_index_service")
    if hi_init:
        await hi_init(user_id=uid)
    create_tenant_task(uid, _v_repair_existing_part_videos())
    if cfg.get("scan_wanted"):
        create_tenant_task(uid, _auto_resume_video_scan(cfg.get("scan_target_key")))


async def _video_ensure_sqlite_hydrated(uid: int, cfg: dict, force: bool = False) -> tuple:
    async with _VIDEO_SYNC_LOCK:
        store = sqlite_cache.get(uid)
        if not force and store.get_meta("video_synced") == "1":
            v_tot = store.count_video()[0]
            s_tot = store.count_video_subtitles()
            if v_tot > 0 or await db.count_video_items(user_id=uid) == 0:
                return v_tot, s_tot

        src_maps = _video_source_maps(cfg)
        await asyncio.to_thread(store.clear_video)
        await asyncio.to_thread(store.clear_video_subtitles)
        v_loaded, s_loaded = 0, 0
        seen_full = {}
        for attempt in range(1, 4):
            try:
                async for batch in db.iter_video_items_batches(user_id=uid, page_size=2000):
                    await asyncio.to_thread(store.upsert_video_items, batch, src_maps, seen_full, True)
                    v_loaded += len(batch)
                async for sbatch in db.iter_video_subtitles_batches(user_id=uid, page_size=2000):
                    await asyncio.to_thread(store.upsert_video_subtitles, sbatch)
                    s_loaded += len(sbatch)
                store.set_meta("video_synced", "1")
                _v_trim_ram()
                return v_loaded, s_loaded
            except Exception as exc:
                logger.warning(f"⚠️ [VideoAddon] User {uid} SQLite sync failed ({attempt}/3): {exc}")
                if attempt < 3:
                    await asyncio.sleep(3 * attempt)
                    await asyncio.to_thread(store.clear_video)
                    await asyncio.to_thread(store.clear_video_subtitles)
                    seen_full.clear()
                    v_loaded, s_loaded = 0, 0
                else:
                    raise
        return v_loaded, s_loaded

async def ensure_video_tenant_loaded(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        if not VIDEO_STATE.get("loaded"):
            await _boot_single_video_tenant(uid)
    finally:
        reset_tenant_uid(tok)


async def reload_user_video_state(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        VIDEO_STATE["loaded"] = False
        sqlite_cache.get(uid).set_meta("video_synced", "0")
        await _boot_single_video_tenant(uid)
    finally:
        reset_tenant_uid(tok)


async def unload_user_video_state(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        _v_cancel_live_queue()
        if VIDEO_STATE.get("scanning"):
            await stop_video_scan()
        if "stop_gdrive_sync" in globals() and GDRIVE_STATE.get("syncing"):
            await stop_gdrive_sync()
        unregister_tenant_route_keys("stremio", uid)
        for cid in list(_VIDEO_CHAT_TENANTS.keys()):
            _VIDEO_CHAT_TENANTS[cid].discard(uid)
            if not _VIDEO_CHAT_TENANTS[cid]:
                _VIDEO_CHAT_TENANTS.pop(cid, None)
        VIDEO_SOURCE_CHAT_IDS.clear()
        VIDEO_SOURCE_CHAT_IDS.update(_VIDEO_CHAT_TENANTS.keys())
        clear_tenant_proxies(uid, group="stremio")
        sqlite_cache.close_user(uid)
    finally:
        reset_tenant_uid(tok)

async def init_video_addon_service(user_id=None):
    _v_ensure_imdb_lists_bg()
    target_uids = [int(user_id)] if user_id is not None else await db.get_all_tenant_boot_uids()
    for uid in target_uids:
        if not await db.has_permission(uid, "allow_stremio"):
            continue
        tok = set_tenant_uid(uid)
        try:
            await db.ensure_video_indexes()
            await _boot_single_video_tenant(uid)
        except Exception as exc:
            logger.debug(f"[VideoAddon] Boot skipped for user {uid}: {exc}")
        finally:
            reset_tenant_uid(tok)

# ------------------------------------------------------------------------------
# Secret Verification, Username/Password Auth & Base URL Helpers
# ------------------------------------------------------------------------------

_VIDEO_AUTH_FAILS = {}
_VIDEO_AUTH_MAX_FAILS = 15
_VIDEO_AUTH_WINDOW_SEC = 60


def _video_client_ip(request) -> str:
    fwd = (request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
    return fwd or (request.remote or "unknown")


def _video_is_rate_limited(request) -> bool:
    ip = _video_client_ip(request)
    now = time.monotonic()
    hits = [ts for ts in _VIDEO_AUTH_FAILS.get(ip, []) if now - ts < _VIDEO_AUTH_WINDOW_SEC]
    if hits:
        _VIDEO_AUTH_FAILS[ip] = hits
    else:
        _VIDEO_AUTH_FAILS.pop(ip, None)
    return len(hits) >= _VIDEO_AUTH_MAX_FAILS


def _video_note_auth_result(request, ok: bool):
    ip = _video_client_ip(request)
    if ok:
        _VIDEO_AUTH_FAILS.pop(ip, None)
        return
    now = time.monotonic()
    hits = [ts for ts in _VIDEO_AUTH_FAILS.get(ip, []) if now - ts < _VIDEO_AUTH_WINDOW_SEC]
    hits.append(now)
    _VIDEO_AUTH_FAILS[ip] = hits
    if len(_VIDEO_AUTH_FAILS) > 500:
        _VIDEO_AUTH_FAILS.clear()


def _video_parse_basic_auth(request):
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Basic "):
        return None, None
    try:
        raw_creds = base64.b64decode(auth[6:].strip()).decode("utf-8", errors="ignore")
        if ":" not in raw_creds:
            return None, None
        user, _, pwd = raw_creds.partition(":")
        return user, pwd
    except Exception:
        return None, None


def _video_has_custom_login(cfg=None) -> bool:
    c = cfg if cfg is not None else (VIDEO_STATE.get("config") or {})
    return bool((c.get("auth_username") or "").strip() and (c.get("auth_password") or "").strip())


def _video_check_secret(request):
    cfg = VIDEO_STATE.get("config") or {}
    expected = (cfg.get("url_secret") or "").strip()
    if not expected:
        return True
    provided = (
        request.match_info.get("secret")
        or request.query.get("secret")
        or request.headers.get("X-Secret-Token", "")
    )
    if provided and hmac.compare_digest(str(provided), expected):
        return True
    auth = request.headers.get("Authorization", "")
    if auth == f"Bearer {expected}":
        return True
    user, pwd = _video_parse_basic_auth(request)
    if user is not None:
        if _video_has_custom_login(cfg):
            if hmac.compare_digest(user, cfg["auth_username"].strip()) and hmac.compare_digest(pwd, cfg["auth_password"].strip()):
                return True
        elif hmac.compare_digest(user, expected) or hmac.compare_digest(pwd, expected):
            return True
    return False


def _video_check_webdav_auth(request) -> bool:
    cfg = VIDEO_STATE.get("config") or {}
    if _video_has_custom_login(cfg):
        user, pwd = _video_parse_basic_auth(request)
        if user is None:
            return False
        return (
            hmac.compare_digest(user, cfg["auth_username"].strip())
            and hmac.compare_digest(pwd, cfg["auth_password"].strip())
        )
    return _video_check_secret(request)


def _video_root_url(request):
    fwd_host = request.headers.get("X-Forwarded-Host", "").split(",")[0].strip()
    if fwd_host:
        wp = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
        w_hosts = set()
        if wp is not None:
            for w in (getattr(wp, "_cfg", {}).get("workers") or []):
                u = str(w.get("url") or "")
                if "://" in u:
                    w_hosts.add(u.split("://", 1)[1].split("/", 1)[0].lower())
        if fwd_host.lower() in w_hosts or fwd_host.lower().endswith(".workers.dev"):
            return f"https://{fwd_host}/stremio"
    cfg = VIDEO_STATE.get("config") or {}
    pub = (cfg.get("public_url") or os.environ.get("VIDEO_PUBLIC_URL") or "").strip().rstrip("/")
    if not pub:
        proto = request.headers.get("X-Forwarded-Proto", request.scheme or "http").split(",")[0].strip()
        host = fwd_host or request.host
        pub = f"{proto}://{host}"
    return f"{pub}/stremio"

def _video_base_url(request):
    cfg = VIDEO_STATE.get("config") or {}
    secret = (cfg.get("url_secret") or "").strip()
    root = _video_root_url(request)
    return f"{root}/{secret}" if secret else root

# ------------------------------------------------------------------------------
# Stremio Addon Protocol (/stremio/{secret}/...)
# ------------------------------------------------------------------------------

async def _v_cors_preflight(request):
    extra = {"DAV": "1, 2", "MS-Author-Via": "DAV", "Allow": "OPTIONS, GET, HEAD, PROPFIND"} if "/dav" in request.path else {}
    return web.Response(status=200, headers=_v_cors_headers(extra))


async def _v_logo_handler(request):
    global _VIDEO_DEFAULT_ICON_BYTES
    if _VIDEO_DEFAULT_ICON_BYTES is None:
        size = 512
        img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        # Deep slate rounded background matching dashboard portal logo
        draw.rounded_rectangle((8, 8, size - 8, size - 8), radius=112, fill=(15, 23, 42, 255))
        # Subtle glowing cyan-to-violet gradient border ring
        for i in range(14):
            t = i / 13.0
            r = int(56 + (129 - 56) * t)
            g = int(189 + (140 - 189) * t)
            b = int(248 + (248 - 248) * t)
            draw.rounded_rectangle(
                (16 + i, 16 + i, size - 16 - i, size - 16 - i),
                radius=max(10, 102 - i),
                outline=(r, g, b, 230),
                width=2,
            )
        # Inner glow halo
        draw.ellipse((116, 116, size - 116, size - 116), fill=(56, 189, 248, 38))
        draw.ellipse((146, 146, size - 146, size - 146), fill=(129, 140, 248, 45))
        # Crisp white Telegram/Portal paper-plane emblem
        plane_outer = [(132, 254), (376, 152), (336, 362), (242, 312), (200, 352), (186, 286)]
        draw.polygon(plane_outer, fill=(255, 255, 255, 255))
        draw.polygon([(186, 286), (318, 194), (242, 312)], fill=(186, 230, 253, 255))
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        _VIDEO_DEFAULT_ICON_BYTES = buf.getvalue()
    return web.Response(
        body=_VIDEO_DEFAULT_ICON_BYTES,
        content_type="image/png",
        headers=_v_cors_headers({"Cache-Control": "public, max-age=86400"}),
    )

_V_AUTO_CAT_DEFS = [
    ("auto_latest", "Latest Releases"),
    ("auto_top_rated", "Top Rated"),
    ("auto_telugu", "Telugu"),
    ("auto_tamil", "Tamil"),
    ("auto_malayalam", "Malayalam"),
    ("auto_kannada", "Kannada"),
    ("auto_south_indian", "South Indian"),
    ("auto_bollywood", "Bollywood"),
    ("auto_hollywood", "Hollywood"),
    ("auto_kdrama", "K-Drama"),
    ("auto_cdrama", "C-Drama"),
    ("auto_jdrama", "J-Drama"),
    ("auto_thai_drama", "Thai Drama"),
    ("auto_netflix", "Netflix"),
    ("auto_prime", "Prime Video"),
    ("auto_hotstar", "Hotstar"),
    ("auto_crunchyroll", "Crunchyroll"),
]


def _v_item_auto_tags(item: dict) -> set:
    tags = set()
    olang = (item.get("original_language") or "").lower()
    langs = {l.lower() for l in (item.get("languages") or [])}
    net = (item.get("network") or "").lower()
    mtype = (item.get("media_type") or "movie").lower()

    is_foreign_show = mtype in ("anime", "asian_drama")
    if olang == "te" or ("telugu" in langs and not is_foreign_show):
        tags.update({"auto_telugu", "auto_south_indian"})
    if olang == "ta" or ("tamil" in langs and not is_foreign_show):
        tags.update({"auto_tamil", "auto_south_indian"})
    if olang == "ml" or ("malayalam" in langs and not is_foreign_show):
        tags.update({"auto_malayalam", "auto_south_indian"})
    if olang == "kn" or ("kannada" in langs and not is_foreign_show):
        tags.update({"auto_kannada", "auto_south_indian"})
    if olang == "hi" or ("hindi" in langs and not is_foreign_show and olang not in ("en", "ja", "ko", "zh", "cn", "th")):
        tags.add("auto_bollywood")
    if olang == "en":
        tags.add("auto_hollywood")
    if mtype in ("series", "asian_drama"):
        if olang == "ko" or "korean" in langs:
            tags.add("auto_kdrama")
        if olang in ("zh", "cn") or "chinese" in langs:
            tags.add("auto_cdrama")
        if olang == "ja" or "japanese" in langs:
            tags.add("auto_jdrama")
        if olang == "th" or "thai" in langs:
            tags.add("auto_thai_drama")

    try:
        if float(item.get("rating") or 0) >= 7.5:
            tags.add("auto_top_rated")
    except Exception:
        pass
    try:
        if int(item.get("year") or 0) >= _v_dt.now(_v_tz.utc).year - 1:
            tags.add("auto_latest")
    except Exception:
        pass

    if "netflix" in net:
        tags.add("auto_netflix")
    if "prime" in net or "amazon" in net:
        tags.add("auto_prime")
    if "hotstar" in net or "disney" in net:
        tags.add("auto_hotstar")
    if "crunchyroll" in net:
        tags.add("auto_crunchyroll")
    return tags


def _v_hub_folder_defs():
    return [
        ("folder-destiny-tg", "Telegram", lambda cid: cid.startswith("destiny_")),
        ("folder-destiny-gd", "Google Drive", lambda cid: cid.startswith("gdrive_")),
        ("folder-destiny-http", "HTTP Index", lambda cid: cid.startswith("httpidx_")),
        ("folder-destiny-imdb", "IMDb & Trending", lambda cid: cid.startswith(("imdb_popular_", "auto_latest_", "auto_top_rated_"))),
        ("folder-destiny-indian", "Indian Cinema", lambda cid: cid.startswith(("auto_telugu_", "auto_tamil_", "auto_malayalam_", "auto_kannada_", "auto_south_indian_", "auto_bollywood_"))),
        ("folder-destiny-hollywood", "Hollywood", lambda cid: cid.startswith("auto_hollywood_")),
        ("folder-destiny-asian", "Asian Dramas", lambda cid: cid.startswith(("auto_kdrama_", "auto_cdrama_", "auto_jdrama_", "auto_thai_drama_"))),
        ("folder-destiny-ott", "OTT Networks", lambda cid: cid.startswith(("auto_netflix_", "auto_prime_", "auto_hotstar_", "auto_crunchyroll_"))),
    ]


def _v_build_catalogs_list(compact: bool = False, include_hub: bool = False):
    cfg = VIDEO_STATE.get("config") or {}
    addon_name = (cfg.get("addon_name") or "Destiny TG").strip()
    gd_cfg = (globals().get("GDRIVE_STATE") or {}).get("config") or {}
    gd_enabled = bool(gd_cfg.get("enabled", True))
    gd_sep = gd_enabled and bool(gd_cfg.get("show_separate_catalogs", True))
    gd_prefix = (gd_cfg.get("catalog_prefix") or "GDrive").strip()
    auto_en = bool(cfg.get("auto_catalogs_enabled", True))
    hi_cfg = (globals().get("HTTP_INDEX_STATE") or {}).get("config") or {}
    hi_ready = bool(hi_cfg.get("enabled") and (hi_cfg.get("sources") or []))
    store = _video_store()
    ck = ("manifest_cats", store._video_ver, _V_IMDB_LISTS["ver"], addon_name, gd_enabled, gd_sep, gd_prefix, auto_en, hi_ready, compact, include_hub)
    hit = _V_CATALOG_CACHE.get(ck)
    if hit is not None:
        return hit

    genres_set, gd_genres_set = set(), set()
    has_any = False
    tg_flags = {"movie": False, "series": False, "anime": False, "anime_mov": False, "asian": False, "asian_mov": False}
    gd_flags = {"movie": False, "series": False, "anime": False, "anime_mov": False, "asian": False, "asian_mov": False}
    populated_m, populated_s = set(), set()

    for v in _video_store().iter_video_items(batch_size=1000):
        is_gd = (v.get("provider") == "gdrive")
        if is_gd and not gd_enabled:
            continue
        has_any = True
        mtype = (v.get("media_type") or "movie").lower()
        is_ani_mov = bool(v.get("is_anime_movie"))
        for g in (v.get("genres") or []):
            if g:
                genres_set.add(g)
                if gd_sep and is_gd:
                    gd_genres_set.add(g)
        target_f = gd_flags if (gd_sep and is_gd) else tg_flags
        if mtype == "movie":
            target_f["movie"] = True
        elif mtype == "series":
            target_f["series"] = True
        elif mtype == "anime":
            target_f["anime_mov" if is_ani_mov else "anime"] = True
        elif mtype == "asian_drama":
            target_f["asian_mov" if bool(v.get("is_asian_movie")) else "asian"] = True
        if auto_en:
            is_mov = (mtype == "movie") or is_ani_mov or bool(v.get("is_asian_movie"))
            for t in _v_item_auto_tags(v):
                (populated_m if is_mov else populated_s).add(t)

    genres = sorted(genres_set)[:30]
    base_extra = [{"name": "search", "isRequired": False}, {"name": "skip", "isRequired": False}]
    extra_g = base_extra + ([{"name": "genre", "isRequired": False, "options": genres}] if genres else [])
    tg_label = f"{addon_name} Telegram"
    gd_label = f"{addon_name} {gd_prefix}"

    catalogs = []
    if tg_flags["movie"] or not has_any:
        catalogs.append({"type": "movie", "id": "destiny_movies", "name": f"{tg_label} Movies", "extra": extra_g})
    if tg_flags["series"] or not has_any:
        catalogs.append({"type": "series", "id": "destiny_series", "name": f"{tg_label} Series", "extra": extra_g})
    if tg_flags["anime"]:
        catalogs.append({"type": "series", "id": "destiny_anime", "name": f"{tg_label} Anime", "extra": extra_g})
    if tg_flags["anime_mov"]:
        catalogs.append({"type": "movie", "id": "destiny_anime_movies", "name": f"{tg_label} Anime Movies", "extra": base_extra})
    if tg_flags["asian"]:
        catalogs.append({"type": "series", "id": "destiny_asian_dramas", "name": f"{tg_label} Asian Dramas", "extra": extra_g})
    if tg_flags["asian_mov"]:
        catalogs.append({"type": "movie", "id": "destiny_asian_movies", "name": f"{tg_label} Asian Movies", "extra": base_extra})

    if gd_sep and any(gd_flags.values()):
        gd_genres = sorted(gd_genres_set)[:30]
        gd_extra_g = base_extra + ([{"name": "genre", "isRequired": False, "options": gd_genres}] if gd_genres else [])
        if gd_flags["movie"]:
            catalogs.append({"type": "movie", "id": "gdrive_movies", "name": f"{gd_label} Movies", "extra": gd_extra_g})
        if gd_flags["series"]:
            catalogs.append({"type": "series", "id": "gdrive_series", "name": f"{gd_label} Series", "extra": gd_extra_g})
        if gd_flags["anime"]:
            catalogs.append({"type": "series", "id": "gdrive_anime", "name": f"{gd_label} Anime", "extra": gd_extra_g})
        if gd_flags["anime_mov"]:
            catalogs.append({"type": "movie", "id": "gdrive_anime_movies", "name": f"{gd_label} Anime Movies", "extra": base_extra})
        if gd_flags["asian"]:
            catalogs.append({"type": "series", "id": "gdrive_asian_dramas", "name": f"{gd_label} Asian Dramas", "extra": gd_extra_g})
        if gd_flags["asian_mov"]:
            catalogs.append({"type": "movie", "id": "gdrive_asian_movies", "name": f"{gd_label} Asian Movies", "extra": base_extra})

    if auto_en and has_any:
        if _V_IMDB_LISTS.get("popular_movie"):
            catalogs.append({"type": "movie", "id": "imdb_popular_m", "name": "🔥 Popular on IMDb Movies", "extra": base_extra})
        if _V_IMDB_LISTS.get("popular_series"):
            catalogs.append({"type": "series", "id": "imdb_popular_s", "name": "🔥 Popular on IMDb Series", "extra": base_extra})
        # In ?compact=1 mode, keep regional/OTT rows in Discover only (keeps Stremio Board clean)
        auto_extra = (
            [{"name": "genre", "isRequired": True, "options": ["All"] + genres[:20]}, *base_extra]
            if compact else base_extra
        )
        for cid, label in _V_AUTO_CAT_DEFS:
            if cid in populated_m:
                catalogs.append({"type": "movie", "id": f"{cid}_m", "name": f"{label} Movies", "extra": auto_extra})
            if cid in populated_s:
                catalogs.append({"type": "series", "id": f"{cid}_s", "name": f"{label} Series", "extra": auto_extra})
    if hi_ready:
        catalogs.append({"type": "movie", "id": "httpidx_movies", "name": f"{addon_name} HTTP Movies", "extra": base_extra})
        catalogs.append({"type": "series", "id": "httpidx_series", "name": f"{addon_name} HTTP Series", "extra": base_extra})
    if include_hub:
        catalogs.insert(0, {"type": "other", "id": "destiny_hub", "name": f"{addon_name} Hubs"})
    if len(_V_CATALOG_CACHE) > 48:
        _V_CATALOG_CACHE.clear()
    _V_CATALOG_CACHE[ck] = catalogs
    return catalogs
   
async def _v_manifest_handler(request):
    if not _video_check_secret(request):
        return web.json_response({"error": "Unauthorized"}, status=401, headers=_v_cors_headers())
    base = _video_base_url(request)
    addon_name = ((VIDEO_STATE.get("config") or {}).get("addon_name") or "Destiny TG").strip()

    logo_url = f"{base}/logo.png"
    try:
        branding = await db.get_app_branding()
        custom_logo = (branding.get("logo_url") or "").strip()
        if custom_logo.startswith(("http://", "https://")):
            logo_url = custom_logo
    except Exception:
        pass

    st_counts = await asyncio.to_thread(_video_store().video_dashboard_stats)
    gd_cnt = st_counts["gdrive"]
    tg_cnt = st_counts["total"] - gd_cnt
    desc_parts = [f"{tg_cnt} Telegram"]
    if gd_cnt > 0:
        desc_parts.append(f"{gd_cnt} Google Drive")

    compact_mode = request.query.get("compact") == "1"
    manifest = {
        "id": "com.destiny.tgcinema",
        "version": VIDEO_ADDON_VERSION,
        "name": addon_name,
        "description": f"{addon_name} • {' & '.join(desc_parts)} Movies, Series, Anime & Dramas",
        "logo": logo_url,
        "resources": [
            "catalog",
            {"name": "meta", "types": ["other", "movie", "series"], "idPrefixes": ["destiny_", "anilist:", "kitsu:", "tmdb:", "httpidx_"]},
            {"name": "stream", "types": ["movie", "series"], "idPrefixes": ["tt", "tmdb:", "kitsu:", "destiny_", "anilist:", "httpidx_"]},
            {"name": "subtitles", "types": ["movie", "series"], "idPrefixes": ["tt", "tmdb:", "kitsu:", "destiny_", "anilist:"]},
        ],
        "types": ["other", "movie", "series"],
        "idPrefixes": ["tt", "tmdb:", "kitsu:", "destiny_", "anilist:", "httpidx_"],
        "catalogs": await asyncio.to_thread(_v_build_catalogs_list, compact_mode, True),
        "behaviorHints": {"configurable": False, "configurationRequired": False},
    }
    return web.json_response(manifest, headers=_v_cors_headers({"Cache-Control": "public, max-age=300"}))

_V_NUVIO_ART_DIR = os.path.join(os.environ.get("SQLITE_CACHE_DIR", "/app/data"), "nuvio_art")
_V_NUVIO_ART_SEM = asyncio.Semaphore(1 if _V_LOW_RAM else 2)
_V_NUVIO_ART_STYLES = {
    "folder-destiny-tg":        ("TELEGRAM",        (42, 171, 238),  (10, 32, 54),  "destiny_movies"),
    "folder-destiny-gd":        ("GOOGLE DRIVE",    (52, 168, 83),   (14, 34, 28),  "gdrive_movies"),
    "folder-destiny-http":      ("HTTP INDEX",      (167, 139, 250), (28, 16, 52),  "destiny_movies"),
    "folder-destiny-imdb":      ("IMDb & TRENDING", (245, 197, 24),  (42, 32, 8),   "imdb_popular_m"),
    "folder-destiny-indian":    ("INDIAN CINEMA",   (255, 153, 51),  (44, 22, 10),  "auto_south_indian_m"),
    "folder-destiny-hollywood": ("HOLLYWOOD",       (96, 165, 250),  (14, 24, 48),  "auto_hollywood_m"),
    "folder-destiny-asian":     ("ASIAN DRAMAS",    (244, 114, 182), (46, 14, 34),  "auto_kdrama_s"),
    "folder-destiny-ott":       ("OTT NETWORKS",    (229, 9, 20),    (38, 10, 18),  "auto_netflix_m"),
}
_V_NUVIO_ENV_KEYS = {
    "folder-destiny-tg": "NUVIO_ART_TG",
    "folder-destiny-gd": "NUVIO_ART_GD",
    "folder-destiny-http": "NUVIO_ART_HTTP",
    "folder-destiny-imdb": "NUVIO_ART_IMDB",
    "folder-destiny-indian": "NUVIO_ART_INDIAN",
    "folder-destiny-hollywood": "NUVIO_ART_HOLLYWOOD",
    "folder-destiny-asian": "NUVIO_ART_ASIAN",
    "folder-destiny-ott": "NUVIO_ART_OTT",
}
_V_ART_MIME = {".gif": "image/gif", ".webp": "image/webp", ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg"}


def _v_find_custom_art(key: str):
    for ext in (".gif", ".webp", ".png", ".jpg", ".jpeg"):
        p = os.path.join(_V_NUVIO_ART_DIR, f"{key}{ext}")
        if os.path.isfile(p):
            return p, ext
    return None, None


def _v_load_bold_font(size: int):
    from PIL import ImageFont
    for fpath in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
    ):
        if os.path.isfile(fpath):
            try:
                return ImageFont.truetype(fpath, size)
            except Exception:
                pass
    try:
        return ImageFont.load_default(size=size)
    except Exception:
        return ImageFont.load_default()


def _v_draw_folder_emblem(img: Image.Image, fid: str, accent: tuple, pulse: float = 0.0, active_ott: int = -1):
    """Draws high-DPI antialiased vector brand emblems on a dark studio canvas."""
    import math
    from PIL import ImageFilter

    W, H = img.size
    cx, cy = W // 2, int(H * 0.43)
    s = min(W, H) / 450.0  # Scale factor relative to 800x450 base

    # Neon halo behind emblem
    glow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    gd = ImageDraw.Draw(glow)
    rad = int((115 + 18 * pulse) * s)
    gd.ellipse((cx - rad, cy - rad, cx + rad, cy + rad), fill=(*accent, int(75 + 45 * pulse)))
    glow = glow.filter(ImageFilter.GaussianBlur(radius=int(42 * s)))
    img.alpha_composite(glow)

    layer = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    d = ImageDraw.Draw(layer)

    if fid == "folder-destiny-tg":
        # Telegram circle + crisp paper plane
        r = int(86 * s)
        d.ellipse((cx - r, cy - r, cx + r, cy + r), fill=(36, 161, 222, 255), outline=(147, 224, 255, 220), width=max(2, int(4 * s)))
        shift = int(6 * pulse * s)
        pts = [
            (cx - int(46 * s) + shift, cy + int(2 * s) - shift // 2),
            (cx + int(44 * s) + shift, cy - int(36 * s) - shift // 2),
            (cx + int(26 * s) + shift, cy + int(42 * s) - shift // 2),
            (cx - int(6 * s) + shift, cy + int(18 * s) - shift // 2),
            (cx - int(22 * s) + shift, cy + int(34 * s) - shift // 2),
            (cx - int(26 * s) + shift, cy + int(10 * s) - shift // 2),
        ]
        d.polygon(pts, fill=(255, 255, 255, 255))
        d.polygon([pts[5], (cx + int(24 * s) + shift, cy - int(20 * s) - shift // 2), pts[3]], fill=(186, 230, 253, 255))

    elif fid == "folder-destiny-gd":
        # Google Drive tri-color ribbon triangle
        r = int(82 * s)
        top = (cx, cy - r)
        bl = (cx - int(r * 0.92), cy + int(r * 0.65))
        br = (cx + int(r * 0.92), cy + int(r * 0.65))
        t = int(28 * s)
        # Left green bar
        d.polygon([(top[0] - t // 2, top[1]), (top[0] + t // 2, top[1] + t), (bl[0] + t, bl[1]), (bl[0], bl[1] - t // 2)], fill=(15, 157, 88, 255))
        # Right yellow bar
        d.polygon([(top[0] - t // 2, top[1]), (top[0] + t // 2, top[1]), (br[0], br[1] - t // 2), (br[0] - t, br[1] - t // 2)], fill=(244, 180, 0, 255))
        # Bottom blue bar
        d.polygon([(bl[0] + t // 2, bl[1]), (br[0], br[1]), (br[0] - t // 2, br[1] - t), (bl[0] + t, bl[1] - t)], fill=(66, 133, 244, 255))

    elif fid == "folder-destiny-http":
        # Glowing web globe + fast lightning arrow
        r = int(76 * s)
        lw = max(2, int(5 * s))
        d.ellipse((cx - r, cy - r, cx + r, cy + r), outline=(196, 181, 253, 255), width=lw)
        d.ellipse((cx - int(r * 0.48), cy - r, cx + int(r * 0.48), cy + r), outline=(167, 139, 250, 220), width=max(2, int(4 * s)))
        d.line([(cx - r, cy), (cx + r, cy)], fill=(167, 139, 250, 220), width=max(2, int(4 * s)))
        d.line([(cx - int(r * 0.85), cy - int(r * 0.45)), (cx + int(r * 0.85), cy - int(r * 0.45))], fill=(167, 139, 250, 170), width=max(2, int(3 * s)))
        d.line([(cx - int(r * 0.85), cy + int(r * 0.45)), (cx + int(r * 0.85), cy + int(r * 0.45))], fill=(167, 139, 250, 170), width=max(2, int(3 * s)))
        bolt = [(cx + int(8 * s), cy - int(42 * s)), (cx - int(20 * s), cy + int(6 * s)), (cx, cy + int(6 * s)), (cx - int(10 * s), cy + int(44 * s)), (cx + int(24 * s), cy - int(6 * s)), (cx + int(4 * s), cy - int(6 * s))]
        d.polygon(bolt, fill=(250, 204, 21, 255))

    elif fid == "folder-destiny-imdb":
        # Classic IMDb gold badge
        bw, bh = int(210 * s), int(104 * s)
        d.rounded_rectangle((cx - bw // 2, cy - bh // 2, cx + bw // 2, cy + bh // 2), radius=int(18 * s), fill=(245, 197, 24, 255))
        f_imdb = _v_load_bold_font(int(68 * s))
        bb = d.textbbox((0, 0), "IMDb", font=f_imdb)
        tw, th = bb[2] - bb[0], bb[3] - bb[1]
        d.text((cx - tw // 2 - bb[0], cy - th // 2 - bb[1]), "IMDb", font=f_imdb, fill=(10, 10, 12, 255))

    elif fid == "folder-destiny-indian":
        # Tricolor glowing cinema reel ring + play icon
        r = int(78 * s)
        lw = max(3, int(9 * s))
        d.arc((cx - r, cy - r, cx + r, cy + r), 200, 340, fill=(255, 153, 51, 255), width=lw)
        d.arc((cx - r, cy - r, cx + r, cy + r), 340, 20, fill=(255, 255, 255, 240), width=lw)
        d.arc((cx - r, cy - r, cx + r, cy + r), 20, 160, fill=(19, 136, 8, 255), width=lw)
        d.arc((cx - r, cy - r, cx + r, cy + r), 160, 200, fill=(255, 255, 255, 240), width=lw)
        # Inner cinema play triangle
        d.polygon([(cx - int(22 * s), cy - int(30 * s)), (cx + int(34 * s), cy), (cx - int(22 * s), cy + int(30 * s))], fill=(255, 255, 255, 255))

    elif fid == "folder-destiny-hollywood":
        # Golden 5-point Walk of Fame star + spotlight beams
        pts = []
        r_out, r_in = 80 * s, 34 * s
        for i in range(10):
            ang = math.radians(-90 + i * 36)
            rr = r_out if i % 2 == 0 else r_in
            pts.append((cx + rr * math.cos(ang), cy + rr * math.sin(ang)))
        d.polygon(pts, fill=(250, 204, 21, 255), outline=(255, 251, 235, 240))

    elif fid == "folder-destiny-asian":
        # Stylized Torii / Drama gate silhouette in sakura-crimson glow
        gw = int(146 * s)
        d.rounded_rectangle((cx - gw // 2, cy - int(66 * s), cx + gw // 2, cy - int(46 * s)), radius=int(8 * s), fill=(244, 63, 94, 255))
        d.rectangle((cx - int(58 * s), cy - int(28 * s), cx + int(58 * s), cy - int(14 * s)), fill=(251, 113, 133, 255))
        d.rectangle((cx - int(46 * s), cy - int(48 * s), cx - int(30 * s), cy + int(66 * s)), fill=(244, 63, 94, 255))
        d.rectangle((cx + int(30 * s), cy - int(48 * s), cx + int(46 * s), cy + int(66 * s)), fill=(244, 63, 94, 255))
        d.rectangle((cx - int(8 * s), cy - int(46 * s), cx + int(8 * s), cy - int(18 * s)), fill=(255, 228, 230, 255))

    elif fid == "folder-destiny-ott":
        # Multi-OTT 4-badge showcase inside one unified tile (Netflix, Prime, Hotstar, Crunchyroll)
        badges = [
            ("N",     (229, 9, 20),   (255, 255, 255), int(54 * s)),
            ("prime", (0, 168, 225),  (255, 255, 255), int(30 * s)),
            ("★",     (15, 118, 255), (255, 255, 255), int(50 * s)),
            ("CR",    (244, 117, 33), (255, 255, 255), int(40 * s)),
        ]
        bw, bh, gap = int(124 * s), int(104 * s), int(22 * s)
        total_w = len(badges) * bw + (len(badges) - 1) * gap
        start_x = cx - total_w // 2
        for idx, (lbl, bg_c, fg_c, fsz) in enumerate(badges):
            bx = start_x + idx * (bw + gap)
            by = cy - bh // 2
            is_hi = (active_ott == idx)
            pad = int(6 * s) if is_hi else 0
            border_c = (255, 255, 255, 255) if is_hi else (*bg_c, 220)
            fill_c = (*bg_c, 255) if is_hi else (18, 22, 34, 245)
            d.rounded_rectangle((bx - pad, by - pad, bx + bw + pad, by + bh + pad), radius=int(18 * s), fill=fill_c, outline=border_c, width=max(2, int((4 if is_hi else 3) * s)))
            f_b = _v_load_bold_font(fsz)
            bb = d.textbbox((0, 0), lbl, font=f_b)
            tw, th = bb[2] - bb[0], bb[3] - bb[1]
            txt_c = fg_c if is_hi else bg_c
            d.text((bx + (bw - tw) // 2 - bb[0], by + (bh - th) // 2 - bb[1]), lbl, font=f_b, fill=(*txt_c, 255))

    img.alpha_composite(layer)


def _v_render_cover_frame(fid: str, W: int = 800, H: int = 450, pulse: float = 0.0, sheen: float = -1.0, active_ott: int = -1) -> Image.Image:
    title, accent, dark_bg, _ = _V_NUVIO_ART_STYLES.get(fid, (fid.upper(), (56, 189, 248), (12, 18, 32), "destiny_movies"))
    s = min(W, H) / 450.0
    img = Image.new("RGBA", (W, H), (8, 10, 16, 255))
    dr = ImageDraw.Draw(img)
    for y in range(H):
        t = y / float(H)
        mix = 1.0 - abs(t - 0.35)
        r = int(8 + dark_bg[0] * max(0.0, mix) * (0.9 + 0.2 * pulse))
        g = int(10 + dark_bg[1] * max(0.0, mix) * (0.9 + 0.2 * pulse))
        b = int(16 + dark_bg[2] * max(0.0, mix) * (0.9 + 0.2 * pulse))
        dr.line([(0, y), (W, y)], fill=(min(255, r), min(255, g), min(255, b), 255))

    _v_draw_folder_emblem(img, fid, accent, pulse=pulse, active_ott=active_ott)

    # Diagonal animated light sheen sweep (used in focus GIF)
    if 0.0 <= sheen <= 1.0:
        sh = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        sd = ImageDraw.Draw(sh)
        x0 = int((sheen * 1.6 - 0.3) * W)
        sw = int(90 * s)
        sd.polygon([(x0, 0), (x0 + sw, 0), (x0 + sw - int(160 * s), H), (x0 - int(160 * s), H)], fill=(255, 255, 255, 36))
        img.alpha_composite(sh)

    # Bold centered studio label at bottom + accent underline
    od = ImageDraw.Draw(img)
    font = _v_load_bold_font(int(42 * s))
    bb = od.textbbox((0, 0), title, font=font)
    tw, th = bb[2] - bb[0], bb[3] - bb[1]
    tx, ty = (W - tw) // 2 - bb[0], int(H * 0.78) - th // 2 - bb[1]
    od.text((tx + 2, ty + 2), title, font=font, fill=(0, 0, 0, 190))
    od.text((tx, ty), title, font=font, fill=(255, 255, 255, 255))
    od.rectangle((0, H - max(4, int(6 * s)), W, H), fill=(*accent, int(210 + 45 * pulse)))
    return img


def _v_render_nuvio_cover_sync(fid: str) -> bytes:
    img = _v_render_cover_frame(fid, W=800, H=450, pulse=0.35, sheen=-1.0, active_ott=-1).convert("RGB")
    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def _v_render_nuvio_logo_sync(fid: str) -> bytes:
    from PIL import ImageFilter
    title, accent, _, _ = _V_NUVIO_ART_STYLES.get(fid, (fid.upper(), (56, 189, 248), (12, 18, 32), "destiny_movies"))
    W, H = 900, 220
    img = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    font = _v_load_bold_font(78)
    d = ImageDraw.Draw(img)
    bb = d.textbbox((0, 0), title, font=font)
    tw, th = bb[2] - bb[0], bb[3] - bb[1]
    if tw > W - 60:
        font = _v_load_bold_font(int(78 * (W - 60) / float(tw)))
        bb = d.textbbox((0, 0), title, font=font)
        tw, th = bb[2] - bb[0], bb[3] - bb[1]
    tx, ty = (W - tw) // 2 - bb[0], (H - th) // 2 - bb[1]

    glow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    ImageDraw.Draw(glow).text((tx, ty), title, font=font, fill=(*accent, 210))
    glow = glow.filter(ImageFilter.GaussianBlur(radius=14))
    img.alpha_composite(glow)
    d.text((tx + 3, ty + 3), title, font=font, fill=(0, 0, 0, 180))
    d.text((tx, ty), title, font=font, fill=(255, 255, 255, 255))
    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def _v_render_nuvio_hero_sync(fid: str, poster_blobs: list) -> bytes:
    """Renders a tilted multi-poster wall backdrop like Streaming Services / Prism Wallpapers."""
    from PIL import ImageOps
    title, accent, dark_bg, _ = _V_NUVIO_ART_STYLES.get(fid, (fid.upper(), (56, 189, 248), (12, 18, 32), "destiny_movies"))
    W, H = 1280, 720
    resamp = getattr(Image, "Resampling", Image).LANCZOS

    posters = []
    for raw in (poster_blobs or []):
        try:
            posters.append(ImageOps.fit(Image.open(io.BytesIO(raw)).convert("RGB"), (220, 330), method=resamp))
        except Exception:
            continue

    if posters:
        # Build oversized grid, rotate -11 deg, center-crop to 1280x720
        cols, rows, pw, ph, gap = 6, 3, 220, 330, 14
        wall = Image.new("RGB", (cols * (pw + gap), rows * (ph + gap)), (10, 12, 18))
        idx = 0
        for r in range(rows):
            for c in range(cols):
                p = posters[idx % len(posters)]
                wall.paste(p, (c * (pw + gap), r * (ph + gap)))
                idx += 1
        rot = wall.rotate(11, resample=getattr(Image, "Resampling", Image).BICUBIC, expand=True, fillcolor=(10, 12, 18))
        cx, cy = rot.width // 2, rot.height // 2
        base_img = rot.crop((cx - W // 2, cy - H // 2, cx + W // 2, cy + H // 2))
    else:
        base_img = _v_render_cover_frame(fid, W=W, H=H, pulse=0.3).convert("RGB")

    # Cinematic dark left + bottom vignette so Nuvio header text & logo stay super legible
    ov = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    od = ImageDraw.Draw(ov)
    for x in range(W):
        tx = 1.0 - min(1.0, x / float(W * 0.78))
        a = int(215 * (tx ** 1.35))
        if a > 4:
            od.line([(x, 0), (x, H)], fill=(8, 10, 16, a))
    for y in range(H):
        ty = y / float(H)
        a = int(225 * (ty ** 2.2))
        if a > 4:
            od.line([(0, y), (W, y)], fill=(8, 10, 16, a))
    od.rectangle((0, H - 6, W, H), fill=(*accent, 230))
    out = Image.alpha_composite(base_img.convert("RGBA"), ov).convert("RGB")
    buf = io.BytesIO()
    out.save(buf, format="JPEG", quality=85, optimize=True)
    return buf.getvalue()


def _v_render_nuvio_gif_sync(fid: str) -> bytes:
    """Generates a smooth 14-frame looping animated focus GIF (480x270, ~180 KB)."""
    import math
    n_frames = 14
    pal_mode = getattr(Image, "Palette", Image).ADAPTIVE
    frames = []
    for i in range(n_frames):
        phase = i / float(n_frames)
        pulse = 0.5 + 0.5 * math.sin(phase * 2.0 * math.pi)
        sheen = phase
        active_ott = (i * 4 // n_frames) if fid == "folder-destiny-ott" else -1
        fr = _v_render_cover_frame(fid, W=480, H=270, pulse=pulse, sheen=sheen, active_ott=active_ott).convert("RGB")
        frames.append(fr.convert("P", palette=pal_mode, colors=96))
    buf = io.BytesIO()
    frames[0].save(
        buf, format="GIF", save_all=True, append_images=frames[1:],
        duration=85, loop=0, optimize=True,
    )
    return buf.getvalue()


async def _v_nuvio_art_handler(request):
    if not _video_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers())
    raw_fid = str(request.match_info.get("fid") or "").strip()
    stem = re.sub(r"\.(?:gif|webp|png|jpe?g)$", "", raw_fid, flags=re.I)
    if not re.fullmatch(r"[A-Za-z0-9_-]{2,80}", stem):
        return web.Response(status=404, text="Not found", headers=_v_cors_headers())

    # 1. Serve user-dropped custom artwork first (e.g. folder-destiny-tg_focus.gif or folder-destiny-tg_cover.png)
    cpath, cext = _v_find_custom_art(stem)
    if cpath:
        data = await asyncio.to_thread(lambda p=cpath: open(p, "rb").read())
        return web.Response(
            body=data,
            content_type=_V_ART_MIME.get(cext, "image/png"),
            headers=_v_cors_headers({"Cache-Control": "public, max-age=86400"}),
        )

    # Parse variant suffix (_cover, _logo, _hero, _focus)
    variant = "cover"
    fid = stem
    for suf in ("_cover", "_logo", "_hero", "_focus"):
        if stem.endswith(suf):
            variant = suf[1:]
            fid = stem[:-len(suf)]
            break

    ext_out = ".gif" if variant == "focus" else (".jpg" if variant == "hero" else ".png")
    mime_out = _V_ART_MIME[ext_out]
    auto_path = os.path.join(_V_NUVIO_ART_DIR, f"_auto_{fid}_{variant}{ext_out}")
    if request.query.get("regen") != "1" and os.path.isfile(auto_path):
        data = await asyncio.to_thread(lambda p=auto_path: open(p, "rb").read())
        return web.Response(
            body=data,
            content_type=mime_out,
            headers=_v_cors_headers({"Cache-Control": "public, max-age=86400"}),
        )

    async with _V_NUVIO_ART_SEM:
        if request.query.get("regen") != "1" and os.path.isfile(auto_path):
            data = await asyncio.to_thread(lambda p=auto_path: open(p, "rb").read())
            return web.Response(body=data, content_type=mime_out, headers=_v_cors_headers({"Cache-Control": "public, max-age=86400"}))

        if variant == "logo":
            out_bytes = await asyncio.to_thread(_v_render_nuvio_logo_sync, fid)
        elif variant == "focus":
            out_bytes = await asyncio.to_thread(_v_render_nuvio_gif_sync, fid)
        elif variant == "hero":
            _, _, _, sample_cat = _V_NUVIO_ART_STYLES.get(fid, (fid.upper(), (56, 189, 248), (12, 18, 32), "destiny_movies"))
            poster_urls = []
            try:
                entries = await asyncio.to_thread(_v_group_catalog_entries, sample_cat)
                poster_urls = [e["poster"] for e in entries if e.get("poster")][:12]
                if len(poster_urls) < 6 and sample_cat != "destiny_movies":
                    extra_e = await asyncio.to_thread(_v_group_catalog_entries, "destiny_movies")
                    poster_urls.extend(e["poster"] for e in extra_e if e.get("poster") and e["poster"] not in poster_urls)
                    poster_urls = poster_urls[:12]
            except Exception:
                poster_urls = []

            blobs = []
            if poster_urls:
                sess = await _video_http()
                async def _dl(u):
                    try:
                        async with sess.get(u, timeout=aiohttp.ClientTimeout(total=5)) as r:
                            return await r.read() if r.status == 200 else None
                    except Exception:
                        return None
                res_b = await asyncio.gather(*(_dl(u) for u in poster_urls))
                blobs = [b for b in res_b if b]
            out_bytes = await asyncio.to_thread(_v_render_nuvio_hero_sync, fid, blobs)
        else:
            out_bytes = await asyncio.to_thread(_v_render_nuvio_cover_sync, fid)

        try:
            os.makedirs(_V_NUVIO_ART_DIR, exist_ok=True)
            await asyncio.to_thread(lambda p=auto_path, b=out_bytes: open(p, "wb").write(b))
        except Exception:
            pass
        gc.collect()

    return web.Response(
        body=out_bytes,
        content_type=mime_out,
        headers=_v_cors_headers({"Cache-Control": "public, max-age=86400"}),
    )


async def _v_nuvio_collection_handler(request):
    if not _video_check_secret(request):
        return web.json_response({"error": "Unauthorized"}, status=401, headers=_v_cors_headers())
    base = _video_base_url(request)
    addon_name = ((VIDEO_STATE.get("config") or {}).get("addon_name") or "Destiny TG").strip()
    catalogs = await asyncio.to_thread(_v_build_catalogs_list)
    addon_id = "com.destiny.tgcinema"

    folder_defs = [
        ("folder-destiny-tg", "Telegram", lambda cid: cid.startswith("destiny_")),
        ("folder-destiny-gd", "Google Drive", lambda cid: cid.startswith("gdrive_")),
        ("folder-destiny-http", "HTTP Index", lambda cid: cid.startswith("httpidx_")),
        ("folder-destiny-imdb", "IMDb & Trending", lambda cid: cid.startswith(("imdb_popular_", "auto_latest_", "auto_top_rated_"))),
        ("folder-destiny-indian", "Indian Cinema", lambda cid: cid.startswith(("auto_telugu_", "auto_tamil_", "auto_malayalam_", "auto_kannada_", "auto_south_indian_", "auto_bollywood_"))),
        ("folder-destiny-hollywood", "Hollywood", lambda cid: cid.startswith("auto_hollywood_")),
        ("folder-destiny-asian", "Asian Dramas", lambda cid: cid.startswith(("auto_kdrama_", "auto_cdrama_", "auto_jdrama_", "auto_thai_drama_"))),
        ("folder-destiny-ott", "OTT Networks", lambda cid: cid.startswith(("auto_netflix_", "auto_prime_", "auto_hotstar_", "auto_crunchyroll_"))),
    ]

    folders = []
    for fid, ftitle, pred in folder_defs:
        matched = [c for c in catalogs if pred(c["id"])]
        if not matched:
            continue
        cat_sources = [
            {"addonId": addon_id, "catalogId": c["id"], "type": c["type"]}
            for c in matched
        ]
        sources = [
            {"provider": "addon", "addonId": addon_id, "catalogId": c["id"], "type": c["type"]}
            for c in matched
        ]
        env_url = (os.environ.get(_V_NUVIO_ENV_KEYS.get(fid, "")) or "").strip()
        _, cov_ext = _v_find_custom_art(f"{fid}_cover")
        _, logo_ext = _v_find_custom_art(f"{fid}_logo")
        _, hero_ext = _v_find_custom_art(f"{fid}_hero")
        _, gif_ext = _v_find_custom_art(f"{fid}_focus")

        cover_url = env_url or f"{base}/art/{fid}_cover{cov_ext or '.png'}"
        logo_url = f"{base}/art/{fid}_logo{logo_ext or '.png'}"
        hero_url = f"{base}/art/{fid}_hero{hero_ext or '.jpg'}"
        focus_gif_url = f"{base}/art/{fid}_focus{gif_ext or '.gif'}"

        folders.append({
            "id": fid,
            "title": ftitle,
            "coverImageUrl": cover_url,
            "titleLogoUrl": logo_url,
            "heroBackdropUrl": hero_url,
            "heroVideoUrl": "",
            "focusGifUrl": focus_gif_url,
            "focusGifEnabled": True,
            "coverEmoji": None,
            "tileShape": "LANDSCAPE",
            "hideTitle": True,
            "sources": sources,
            "catalogSources": cat_sources,
        })

    hero_bg = folders[0]["heroBackdropUrl"] if folders else f"{base}/logo.png"
    payload = [{
        "id": "collection-destiny-tg",
        "title": f"{addon_name} Library",
        "backdropImageUrl": hero_bg,
        "pinToTop": False,
        "focusGlowEnabled": True,
        "viewMode": "ROWS",
        "showAllTab": False,
        "folders": folders,
    }]
    return web.json_response(
        payload,
        headers=_v_cors_headers({
            "Cache-Control": "public, max-age=300",
            "Content-Disposition": 'inline; filename="destiny-nuvio-collections.json"',
        }),
    )


# ------------------------------------------------------------------------------
# Premium Disk-Cached Poster Badges (/stremio/{secret}/poster/{cid}.jpg)
# ------------------------------------------------------------------------------

_V_POSTER_CACHE_DIR = os.path.join(os.environ.get("SQLITE_CACHE_DIR", "/app/data"), "poster_cache")
_V_POSTER_RATING_DIR = os.path.join(_V_POSTER_CACHE_DIR, "_ratings")
_V_POSTER_SEM = asyncio.Semaphore(2 if _V_LOW_RAM else 4)
_V_POSTER_TTL_SEC = 14 * 86400
_V_LB_RATING_RE = re.compile(r'"ratingValue"\s*:\s*([0-9]+(?:\.[0-9]+)?)', re.I)
_V_LB_TW_RE = re.compile(r'name="twitter:data2"\s+content="([0-9]+(?:\.[0-9]+)?)\s+out of 5"', re.I)
_V_IMDB_AGG_RE = re.compile(r'"aggregateRating"\s*:\s*\{[^}]*"ratingValue"\s*:\s*([0-9]+(?:\.[0-9]+)?)', re.I)
_V_IMDB_MC_RE = re.compile(r'"metascore"\s*:\s*\{\s*"score"\s*:\s*(\d{1,3})', re.I)
_V_RT_ROW_RE = re.compile(r"<search-page-media-row\b([^>]*)>(.*?)</search-page-media-row>", re.I | re.S)
_V_RT_SCORE_RE = re.compile(r'tomatometerscore="(\d{1,3})"', re.I)
_V_RT_YEAR_RE = re.compile(r'(?:releaseyear|startyear)="(\d{4})"', re.I)
_V_RT_TITLE_RE = re.compile(r'slot="title"[^>]*>\s*([^<]+?)\s*<', re.I | re.S)
_V_RT_HREF_RE = re.compile(r'href="(https?://www\.rottentomatoes\.com/(?:m|tv)/[^"]+)"', re.I)
_V_RT_AUD_RE = re.compile(r'audiencescore="(\d{1,3})"', re.I)
_V_RT_JSON_CRIT_RE = re.compile(r'"criticsScore"\s*:\s*\{[^}]*"score"\s*:\s*"?(\d{1,3})"?', re.I)
_V_RT_JSON_AUD_RE = re.compile(r'"audienceScore"\s*:\s*\{[^}]*"score"\s*:\s*"?(\d{1,3})"?', re.I)
_V_TMDB_PCT_RE = re.compile(r'data-percent="(\d{1,3})(?:\.\d+)?"', re.I)
_V_BROWSER_HDRS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def _v_poster_safe_key(cid: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9_-]", "_", str(cid or "").strip())[:48]
    h = hashlib.md5(str(cid or "").encode("utf-8")).hexdigest()[:8]
    return f"{clean}_{h}"


async def _v_fetch_public_text(sess, url: str, params: dict = None, timeout_sec: float = 4.5) -> str:
    """Fetches a public web page directly, retrying once via CF WORKER_POOL if the VPS IP gets 202/403/503."""
    full_url = url
    if params:
        qs = "&".join(f"{quote(str(k), safe='')}={quote(str(v), safe='')}" for k, v in params.items())
        full_url = f"{url}{'&' if '?' in url else '?'}{qs}"
    try:
        async with sess.get(
            full_url,
            headers=_V_BROWSER_HDRS,
            allow_redirects=True,
            timeout=aiohttp.ClientTimeout(total=timeout_sec),
        ) as resp:
            if resp.status == 200:
                return await resp.text(errors="ignore")
            if resp.status not in (202, 403, 429, 503):
                return ""
    except Exception:
        pass

    # Fallback via Cloudflare Worker edge IP when datacenter IP is bot-challenged
    wp = (globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)) if _tenant_allows_shared_workers() else None
    if wp is not None:
        try:
            cf_u = None
            for _feat in ("direct_stream", "stremio"):
                cf_u = wp.build_http_stream_url(
                    target_url=full_url,
                    headers=_V_BROWSER_HDRS,
                    filename="page.html",
                    mime="text/html",
                    file_size=0,
                    feature=_feat,
                    ttl=180,
                    count_dispatch=False,
                )
                if cf_u:
                    break
            if cf_u:
                async with sess.get(
                    cf_u,
                    headers={"User-Agent": _V_BROWSER_HDRS["User-Agent"]},
                    allow_redirects=True,
                    timeout=aiohttp.ClientTimeout(total=timeout_sec + 1.0),
                ) as cresp:
                    if cresp.status == 200:
                        return await cresp.text(errors="ignore")
        except Exception:
            pass
    return ""


async def _v_fetch_multi_ratings(
    imdb_id: str, tmdb_id, is_movie: bool, local_items: list, title: str = "", year=None
) -> dict:
    """
    Zero-key public multi-rating fetcher (IMDb, Letterboxd, Rotten Tomatoes, TMDB, Metacritic, MAL)
    with CF Worker 403 bypass + IMDb GraphQL + optional MDBList single-call accelerator.
    """
    cache_id = imdb_id or (f"tmdb_{'m' if is_movie else 's'}_{tmdb_id}" if tmdb_id else "")
    r_path = os.path.join(_V_POSTER_RATING_DIR, f"{_v_poster_safe_key(cache_id)}.json") if cache_id else ""
    if r_path and os.path.isfile(r_path) and (time.time() - os.path.getmtime(r_path)) < _V_POSTER_TTL_SEC:
        def _read_r(p=r_path):
            with open(p, "r", encoding="utf-8") as fh:
                return json.load(fh)
        try:
            return await asyncio.to_thread(_read_r)
        except Exception:
            pass

    scores = {}
    first = local_items[0] if local_items else {}
    title = (title or first.get("title") or first.get("clean_title") or "").strip()
    year = int(year or first.get("year") or 0) or None
    mal_id = next((it.get("mal_id") for it in local_items if it.get("mal_id")), None)
    is_anime = bool(mal_id) or any(
        (it.get("media_type") == "anime")
        or it.get("anilist_id")
        or it.get("kitsu_id")
        or (
            str(it.get("original_language") or "").lower() == "ja"
            and "animation" in {str(g).lower() for g in (it.get("genres") or [])}
        )
        for it in local_items
    )
    
    if first.get("rating"):
        try:
            rv = float(first["rating"])
            if 0 < rv <= 10:
                msrc = str(first.get("meta_source") or "").lower()
                if "mal" in msrc or "anilist" in msrc:
                    scores["mal"] = f"{rv:.1f}"
                elif "tmdb" in msrc and "cinemeta" not in msrc and "imdb" not in msrc:
                    scores["tmdb"] = f"{round(rv * 10)}%"
                else:
                    scores["imdb"] = f"{rv:.1f}"
        except Exception:
            pass

    cfg = VIDEO_STATE.get("config") or {}
    sess = await _video_http()
    mdblist_key = (cfg.get("mdblist_api_key") or os.environ.get("MDBLIST_API_KEY") or "").strip()

    # 1. Optional single-call MDBList API (1,000/day free, returns all 6 platforms with zero WAF blocks)
    if mdblist_key and imdb_id and imdb_id.startswith("tt"):
        kind = "movie" if is_movie else "show"
        try:
            async with sess.get(
                f"https://api.mdblist.com/imdb/{kind}/{imdb_id}",
                params={"apikey": mdblist_key},
                timeout=aiohttp.ClientTimeout(total=4),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    aud_rt = None
                    for r in (data.get("ratings") or []):
                        src = str(r.get("source") or "").lower()
                        val = r.get("value")
                        if val is None or val == 0:
                            continue
                        try:
                            fv = float(val)
                        except Exception:
                            continue
                        if src == "imdb" and fv > 0:
                            scores["imdb"] = f"{fv:.1f}"
                        elif src == "letterboxd" and fv > 0:
                            scores["letterboxd"] = f"{fv:.1f}"
                        elif src == "tomatoes" and fv > 0:
                            scores["rt"] = f"{int(round(fv))}%"
                        elif src == "tomatoesaudience" and fv > 0:
                            aud_rt = f"{int(round(fv))}%"
                        elif src == "tmdb" and fv > 0:
                            scores["tmdb"] = f"{int(round(fv if fv > 10 else fv * 10))}%"
                        elif src == "metacritic" and fv > 0:
                            scores["metacritic"] = f"{int(round(fv))}"
                        elif src == "mal" and fv > 0:
                            scores["mal"] = f"{fv:.1f}"
                    if "rt" not in scores and aud_rt:
                        scores["rt"] = aud_rt
        except Exception:
            pass

    wo_hit = False

    # 2. Zero-key parallel public fetchers
    tasks = {}

    async def _get_cinemeta():
        det = await _cinemeta_detail(imdb_id, is_movie=is_movie)
        out = {}
        if det:
            if det.get("imdbRating"):
                try:
                    out["imdb"] = f"{float(det['imdbRating']):.1f}"
                except Exception:
                    pass
            if not title and det.get("name"):
                out["_title"] = str(det["name"]).strip()
            if not year:
                yr_c = _v_year_from_str(det.get("releaseInfo") or det.get("year") or "")
                if yr_c:
                    out["_year"] = yr_c
        return out

    async def _get_imdb_and_mc():
        out = {}
        # A. Fast JSON endpoint (avoids AWS WAF on HTML title pages)
        try:
            gql = {"query": f'{{ title(id: "{imdb_id}") {{ ratingsSummary {{ aggregateRating }} metacritic {{ metascore {{ score }} }} }} }}'}
            async with sess.post(
                "https://caching.graphql.imdb.com/",
                json=gql,
                headers={"Content-Type": "application/json", "Origin": "https://www.imdb.com", "Referer": "https://www.imdb.com/", "User-Agent": _V_BROWSER_HDRS["User-Agent"]},
                timeout=aiohttp.ClientTimeout(total=4),
            ) as resp:
                if resp.status == 200:
                    t_obj = ((await resp.json()).get("data") or {}).get("title") or {}
                    agg = (t_obj.get("ratingsSummary") or {}).get("aggregateRating")
                    if agg and 0 < float(agg) <= 10:
                        out["imdb"] = f"{float(agg):.1f}"
                    mc = ((t_obj.get("metacritic") or {}).get("metascore") or {}).get("score")
                    if mc and 1 <= int(mc) <= 100:
                        out["metacritic"] = str(int(mc))
                    if out:
                        return out
        except Exception:
            pass
        # B. HTML fallback via direct / CF Worker
        txt = await _v_fetch_public_text(sess, f"https://www.imdb.com/title/{imdb_id}/")
        if txt:
            m_im = _V_IMDB_AGG_RE.search(txt[:65000])
            if m_im and 0 < float(m_im.group(1)) <= 10:
                out["imdb"] = f"{float(m_im.group(1)):.1f}"
            m_mc = _V_IMDB_MC_RE.search(txt)
            if m_mc and 1 <= int(m_mc.group(1)) <= 100:
                out["metacritic"] = str(int(m_mc.group(1)))
        return out

    async def _get_letterboxd():
        txt = await _v_fetch_public_text(sess, f"https://letterboxd.com/imdb/{imdb_id}/")
        if txt:
            head = txt[:35000]
            m = _V_LB_TW_RE.search(head) or _V_LB_RATING_RE.search(head)
            if m:
                val = float(m.group(1))
                if 0.5 <= val <= 5.0:
                    return f"{val:.1f}"
        return None

    async def _get_rotten_tomatoes(q_title: str, q_year):
        if not q_title:
            return None
        want_seg = "/m/" if is_movie else "/tv/"
        # A. Search page (direct or CF Worker fallback) — reads Tomatometer or Popcornmeter Audience score
        txt = await _v_fetch_public_text(sess, "https://www.rottentomatoes.com/search", params={"search": q_title})
        if txt:
            best_sc, best_score, best_aud = 0.0, None, None
            for m in _V_RT_ROW_RE.finditer(txt):
                attrs, body = m.group(1), m.group(2)
                href_m = _V_RT_HREF_RE.search(body)
                if href_m and want_seg not in href_m.group(1):
                    continue
                tm = _V_RT_TITLE_RE.search(body)
                if not tm:
                    continue
                r_title = _html.unescape(tm.group(1)).strip()
                ym = _V_RT_YEAR_RE.search(attrs)
                r_year = int(ym.group(1)) if ym else 0
                if q_year and r_year and abs(int(q_year) - r_year) > (1 if is_movie else 2):
                    continue
                sim = _v_title_similarity(q_title, r_title)
                if sim < 0.78:
                    continue
                bonus = 0.15 if (q_year and r_year == int(q_year)) else 0.0
                sm = _V_RT_SCORE_RE.search(attrs)
                am = _V_RT_AUD_RE.search(attrs)
                if sm and 1 <= int(sm.group(1)) <= 100 and (sim + bonus) > best_sc:
                    best_sc = sim + bonus
                    best_score = f"{int(sm.group(1))}%"
                elif am and 1 <= int(am.group(1)) <= 100 and not best_aud:
                    best_aud = f"{int(am.group(1))}%"
            if best_score or best_aud:
                return best_score or best_aud

        # B. Direct RT slug page fallback (/m/the_man_from_nowhere_2010 or /m/the_man_from_nowhere)
        slug = re.sub(r"[^a-z0-9]+", "_", _v_fold_accents(q_title).lower()).strip("_")
        if not slug:
            return None
        prefix = "m" if is_movie else "tv"
        slugs = [f"{slug}_{q_year}", slug] if (is_movie and q_year) else [slug]
        for sl in slugs:
            ptxt = await _v_fetch_public_text(sess, f"https://www.rottentomatoes.com/{prefix}/{sl}")
            if not ptxt:
                continue
            cm = _V_RT_JSON_CRIT_RE.search(ptxt)
            if cm and 1 <= int(cm.group(1)) <= 100:
                return f"{int(cm.group(1))}%"
            am = _V_RT_JSON_AUD_RE.search(ptxt)
            if am and 1 <= int(am.group(1)) <= 100:
                return f"{int(am.group(1))}%"
        return None

    async def _get_tmdb():
        tid = tmdb_id
        ep = "movie" if is_movie else "tv"
        if cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY"):
            if not tid and imdb_id:
                f = await _tmdb_get(f"/find/{imdb_id}", {"external_source": "imdb_id"}) or {}
                hits = f.get("movie_results" if is_movie else "tv_results") or []
                if hits and hits[0].get("vote_average"):
                    return f"{round(float(hits[0]['vote_average']) * 10)}%"
                return None
            if tid:
                det = await _tmdb_get(f"/{ep}/{tid}") or {}
                if det.get("vote_average"):
                    return f"{round(float(det['vote_average']) * 10)}%"
            return None
        if tid:
            txt = await _v_fetch_public_text(sess, f"https://www.themoviedb.org/{ep}/{tid}")
            m = _V_TMDB_PCT_RE.search(txt[:60000]) if txt else None
            if m and 1 <= int(m.group(1)) <= 100:
                return f"{int(m.group(1))}%"
        return None

    async def _get_mal():
        try:
            if mal_id:
                async with sess.get(f"https://api.jikan.moe/v4/anime/{int(mal_id)}", timeout=aiohttp.ClientTimeout(total=4)) as resp:
                    if resp.status == 200:
                        sc = ((await resp.json()).get("data") or {}).get("score")
                        if sc and float(sc) > 0:
                            return f"{float(sc):.1f}"
            if title:
                jhit = await _jikan_mal_search(title, year=year, is_movie=is_movie)
                if jhit and jhit.get("rating"):
                    return str(jhit["rating"])
        except Exception:
            pass
        return None

    if imdb_id and imdb_id.startswith("tt") and not title:
        cm_seed = await _get_cinemeta()
        title = cm_seed.pop("_title", "") or title
        year = cm_seed.pop("_year", None) or year
        for k, v in cm_seed.items():
            scores.setdefault(k, v)

    if imdb_id and imdb_id.startswith("tt"):
        if "imdb" not in scores:
            tasks["cinemeta"] = _get_cinemeta()
        if not wo_hit and ("imdb" not in scores or "metacritic" not in scores):
            tasks["imdb_mc"] = _get_imdb_and_mc()
        if not wo_hit and is_movie and "letterboxd" not in scores:
            tasks["letterboxd"] = _get_letterboxd()
    if not wo_hit and title and "rt" not in scores:
        tasks["rt"] = _get_rotten_tomatoes(title, year)
    if "tmdb" not in scores:
        tasks["tmdb"] = _get_tmdb()
    if (mal_id or is_anime) and "mal" not in scores:
        tasks["mal"] = _get_mal()

    if tasks:
        keys = list(tasks.keys())
        vals = await asyncio.gather(*(tasks[k] for k in keys), return_exceptions=True)
        for k, v in zip(keys, vals):
            if isinstance(v, Exception) or not v:
                continue
            if isinstance(v, dict):
                for ok, ov in v.items():
                    if not ok.startswith("_"):
                        scores.setdefault(ok, ov)
            else:
                scores.setdefault(k, v)

    if r_path and scores:
        def _write_r(p=r_path, s=scores):
            tmp = f"{p}.tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(s, fh)
            os.replace(tmp, p)
        try:
            os.makedirs(_V_POSTER_RATING_DIR, exist_ok=True)
            await asyncio.to_thread(_write_r)
        except Exception:
            pass
    return scores

def _v_extract_poster_tech_badges(items: list) -> tuple:
    """Returns (top_left_pills, source_pill) from the highest-quality indexed streams for this title."""
    if not items:
        return [], ("HTTP", (167, 139, 250))

    best = max(items, key=lambda it: (_video_quality_rank(it), int(it.get("sizeBytes") or 0)))
    pills = []

    res = str(best.get("resolution") or "").upper()
    if res in ("", "SD"):
        fn_low = str(best.get("fileName") or "").lower()
        if re.search(r"\b360p\b", fn_low):
            res = "360P"
        elif re.search(r"\b(480p|576p)\b", fn_low):
            res = "480P"

    if res == "2160P":
        pills.append(("4K", (245, 197, 24)))
    elif res == "1440P":
        pills.append(("2K", (96, 165, 250)))
    elif res == "1080P":
        pills.append(("1080p", (56, 189, 248)))
    elif res == "720P":
        pills.append(("720p", (148, 163, 184)))
    elif res in ("576P", "480P"):
        pills.append(("480p", (217, 119, 6)))
    elif res == "360P":
        pills.append(("360p", (168, 162, 158)))
    elif res == "SD":
        pills.append(("SD", (113, 113, 122)))

    hdr_s = str(best.get("hdr") or "").upper()
    if "DV" in hdr_s:
        pills.append(("DV", (192, 132, 252)))
    elif "HDR10+" in hdr_s:
        pills.append(("HDR10+", (251, 146, 60)))
    elif "HDR" in hdr_s:
        pills.append(("HDR", (251, 146, 60)))

    audio_s = str(best.get("audio") or "").upper()
    rip_s = str(best.get("rip") or "").upper()
    if "ATMOS" in audio_s:
        pills.append(("ATMOS", (56, 189, 248)))
    elif "REMUX" in rip_s:
        pills.append(("REMUX", (52, 211, 153)))

    has_gd = any(it.get("provider") == "gdrive" for it in items)
    has_tg = any(it.get("provider") != "gdrive" for it in items)
    if has_tg and has_gd:
        src_pill = ("TG+GD", (52, 211, 153))
    elif has_gd:
        src_pill = ("GD", (52, 168, 83))
    else:
        src_pill = ("TG", (42, 171, 238))
    return pills[:3], src_pill


def _v_render_badged_poster_sync(raw_poster: bytes, scores: dict, tech_pills: list, src_pill: tuple) -> bytes:
    """Renders a premium 500x750 RPDB/Posters+ style poster with top tech pills & bottom multi-rating dock."""
    from PIL import ImageOps

    W, H = 500, 750
    resamp = getattr(Image, "Resampling", Image).LANCZOS
    base_img = ImageOps.fit(Image.open(io.BytesIO(raw_poster)).convert("RGB"), (W, H), method=resamp)
    ov = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    d = ImageDraw.Draw(ov)

    # 1. Subtle top shadow for legibility of top pills
    for y in range(68):
        a = int(135 * ((1.0 - y / 68.0) ** 1.6))
        if a > 3:
            d.line([(0, y), (W, y)], fill=(6, 8, 14, a))

    # 2. Top-left Quality / HDR / Atmos glass pills
    f_pill = _v_load_bold_font(15)
    px, py = 12, 12
    for lbl, col in tech_pills:
        bb = d.textbbox((0, 0), lbl, font=f_pill)
        tw, th = bb[2] - bb[0], bb[3] - bb[1]
        pw, ph = tw + 18, 28
        d.rounded_rectangle((px, py, px + pw, py + ph), radius=8, fill=(10, 12, 18, 210), outline=(*col, 230), width=2)
        d.text((px + 9 - bb[0], py + (ph - th) // 2 - bb[1]), lbl, font=f_pill, fill=(255, 255, 255, 255))
        px += pw + 6

    # 3. Top-right Source pill (TG / GD / TG+GD / HTTP)
    if src_pill:
        slbl, scol = src_pill
        bb = d.textbbox((0, 0), slbl, font=f_pill)
        tw, th = bb[2] - bb[0], bb[3] - bb[1]
        pw, ph = tw + 26, 28
        sx = W - 12 - pw
        d.rounded_rectangle((sx, py, sx + pw, py + ph), radius=8, fill=(10, 12, 18, 210), outline=(*scol, 220), width=2)
        d.ellipse((sx + 8, py + 10, sx + 16, py + 18), fill=(*scol, 255))
        d.text((sx + 20 - bb[0], py + (ph - th) // 2 - bb[1]), slbl, font=f_pill, fill=(255, 255, 255, 255))

    # 4. Bottom frosted multi-rating dock (up to 4 scores; MAL leads on Anime, IMDb/LB/RT/TMDB on Movies & TV)
    order = ["mal", "imdb", "tmdb", "rt", "letterboxd", "metacritic"] if scores.get("mal") else ["imdb", "letterboxd", "rt", "tmdb", "metacritic", "mal"]
    active = [(k, scores[k]) for k in order if scores.get(k)][:4]

    if active:
        # Smooth cinematic gradient fade along bottom 160px
        grad_top = H - 165
        for y in range(grad_top, H):
            t = (y - grad_top) / 165.0
            a = int(242 * (t ** 1.45))
            d.line([(0, y), (W, y)], fill=(7, 9, 15, a))

        pad_x, gap = 12, 8
        n = len(active)
        card_w = min(132, (W - 2 * pad_x - (n - 1) * gap) // n)
        total_w = n * card_w + (n - 1) * gap
        start_x = (W - total_w) // 2
        card_h = 64
        cy0 = H - card_h - 12

        f_tag = _v_load_bold_font(12)
        f_val = _v_load_bold_font(22)

        for idx, (rk, rval) in enumerate(active):
            cx0 = start_x + idx * (card_w + gap)
            cx1 = cx0 + card_w
            cy1 = cy0 + card_h
            mid_x = (cx0 + cx1) // 2

            # Accent border color per platform
            if rk == "imdb":
                acc = (245, 197, 24)
            elif rk == "letterboxd":
                acc = (0, 224, 84)
            elif rk == "rt":
                try:
                    rt_n = int(re.sub(r"\D", "", str(rval)) or 0)
                except Exception:
                    rt_n = 75
                acc = (250, 50, 10) if rt_n >= 60 else (101, 163, 13)
            elif rk == "tmdb":
                acc = (1, 180, 228)
            elif rk == "metacritic":
                try:
                    mc_n = int(re.sub(r"\D", "", str(rval)) or 0)
                except Exception:
                    mc_n = 65
                acc = (102, 204, 51) if mc_n >= 61 else ((255, 204, 51) if mc_n >= 40 else (255, 59, 48))
            else:
                acc = (46, 81, 162)

            # Dark frosted rating tile
            d.rounded_rectangle((cx0, cy0, cx1, cy1), radius=12, fill=(16, 20, 30, 232), outline=(*acc, 185), width=2)

            # Top brand header inside tile
            if rk == "letterboxd":
                # Iconic 3-dot Letterboxd emblem (orange, green, blue)
                dr_r = 7
                dot_y = cy0 + 17
                d.ellipse((mid_x - 20 - dr_r, dot_y - dr_r, mid_x - 20 + dr_r, dot_y + dr_r), fill=(255, 128, 0, 255))
                d.ellipse((mid_x - dr_r, dot_y - dr_r, mid_x + dr_r, dot_y + dr_r), fill=(0, 224, 84, 255))
                d.ellipse((mid_x + 20 - dr_r, dot_y - dr_r, mid_x + 20 + dr_r, dot_y + dr_r), fill=(64, 188, 244, 255))
            elif rk == "rt":
                # Red fresh tomato / green splat icon + RT pill
                d.ellipse((mid_x - 22, cy0 + 10, mid_x - 8, cy0 + 24), fill=(*acc, 255))
                d.rectangle((mid_x - 16, cy0 + 7, mid_x - 14, cy0 + 11), fill=(74, 222, 128, 255))
                bb_t = d.textbbox((0, 0), "RT", font=f_tag)
                d.text((mid_x - 3 - bb_t[0], cy0 + 10 - bb_t[1]), "RT", font=f_tag, fill=(255, 255, 255, 240))
            else:
                tag_txt = {"imdb": "IMDb", "tmdb": "TMDB", "metacritic": "META", "mal": "MAL"}.get(rk, rk.upper())
                fg_c = (10, 10, 12, 255) if rk in ("imdb", "tmdb", "metacritic") else (255, 255, 255, 255)
                bb_t = d.textbbox((0, 0), tag_txt, font=f_tag)
                tw_t, th_t = bb_t[2] - bb_t[0], bb_t[3] - bb_t[1]
                bw_t = tw_t + 14
                d.rounded_rectangle((mid_x - bw_t // 2, cy0 + 8, mid_x + bw_t // 2, cy0 + 26), radius=5, fill=(*acc, 255))
                d.text((mid_x - tw_t // 2 - bb_t[0], cy0 + 17 - th_t // 2 - bb_t[1]), tag_txt, font=f_tag, fill=fg_c)

            # Bottom crisp white score value
            val_s = str(rval)
            bb_v = d.textbbox((0, 0), val_s, font=f_val)
            tw_v, th_v = bb_v[2] - bb_v[0], bb_v[3] - bb_v[1]
            d.text((mid_x - tw_v // 2 - bb_v[0], cy0 + 44 - th_v // 2 - bb_v[1]), val_s, font=f_val, fill=(255, 255, 255, 255))

    out = Image.alpha_composite(base_img.convert("RGBA"), ov).convert("RGB")
    buf = io.BytesIO()
    out.save(buf, format="JPEG", quality=88, optimize=True)
    return buf.getvalue()


async def _v_poster_handler(request):
    if not _video_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers())
    raw_cid = unquote(str(request.match_info.get("cid") or "")).strip()
    if not raw_cid:
        return web.Response(status=404, text="Not found", headers=_v_cors_headers())

    lookup_id = _v_normalize_lookup_id(raw_cid)
    req_type = str(request.query.get("t") or "").strip().lower()
    src_fallback = str(request.query.get("src") or "").strip()

    items = await asyncio.to_thread(_video_store().find_videos_by_canonical, lookup_id)
    first = next((i for i in items if i.get("poster")), items[0] if items else {})
    poster_url = first.get("poster") or (src_fallback if src_fallback.startswith(("http://", "https://")) else "")
    imdb_id = str(first.get("imdb_id") or (lookup_id if lookup_id.startswith("tt") else "")).lower()
    tmdb_id = first.get("tmdb_id")
    is_movie = (req_type == "movie") if req_type in ("movie", "series") else (
        (first.get("media_type") == "movie") or bool(first.get("is_anime_movie")) or bool(first.get("is_asian_movie")) if first else True
    )

    if not poster_url and imdb_id.startswith("tt"):
        det = await _cinemeta_detail(imdb_id, is_movie=is_movie)
        if det and det.get("poster"):
            poster_url = det["poster"]
    if not poster_url:
        return web.Response(status=404, text="Poster not found", headers=_v_cors_headers())

    tech_pills, src_pill = _v_extract_poster_tech_badges(items)
    sig_str = f"{lookup_id}|{'m' if is_movie else 's'}|{tech_pills}|{src_pill}"
    c_path = os.path.join(_V_POSTER_CACHE_DIR, f"{_v_poster_safe_key(sig_str)}.jpg")

    if request.query.get("regen") != "1" and os.path.isfile(c_path) and (time.time() - os.path.getmtime(c_path)) < _V_POSTER_TTL_SEC:
        data = await asyncio.to_thread(lambda p=c_path: open(p, "rb").read())
        return web.Response(
            body=data,
            content_type="image/jpeg",
            headers=_v_cors_headers({"Cache-Control": "public, max-age=604800"}),
        )

    async with _V_POSTER_SEM:
        if request.query.get("regen") != "1" and os.path.isfile(c_path) and (time.time() - os.path.getmtime(c_path)) < _V_POSTER_TTL_SEC:
            data = await asyncio.to_thread(lambda p=c_path: open(p, "rb").read())
            return web.Response(body=data, content_type="image/jpeg", headers=_v_cors_headers({"Cache-Control": "public, max-age=604800"}))

        sess = await _video_http()
        raw_poster = None
        try:
            async with sess.get(poster_url, timeout=aiohttp.ClientTimeout(total=6)) as resp:
                if resp.status == 200:
                    raw_poster = await resp.read()
        except Exception:
            raw_poster = None

        if not raw_poster:
            return web.Response(status=302, headers=_v_cors_headers({"Location": poster_url}))

        p_title = str(first.get("title") or first.get("clean_title") or "").strip()
        p_year = first.get("year")
        scores = await _v_fetch_multi_ratings(
            imdb_id, tmdb_id, is_movie=is_movie, local_items=items, title=p_title, year=p_year
        )
        try:
            out_bytes = await asyncio.to_thread(_v_render_badged_poster_sync, raw_poster, scores, tech_pills, src_pill)
        except Exception:
            return web.Response(status=302, headers=_v_cors_headers({"Location": poster_url}))

        try:
            os.makedirs(_V_POSTER_CACHE_DIR, exist_ok=True)
            await asyncio.to_thread(lambda p=c_path, b=out_bytes: open(p, "wb").write(b))
        except Exception:
            pass
        gc.collect()

    return web.Response(
        body=out_bytes,
        content_type="image/jpeg",
        headers=_v_cors_headers({"Cache-Control": "public, max-age=604800"}),
    )


def _v_group_catalog_entries(cat_id: str):
    gd_cfg = (globals().get("GDRIVE_STATE") or {}).get("config") or {}
    gd_en = bool(gd_cfg.get("enabled", True))
    gd_sep = gd_en and bool(gd_cfg.get("show_separate_catalogs", True))
    store = _video_store()
    ck = ("cat", cat_id, store._video_ver, _V_IMDB_LISTS["ver"], gd_en, gd_sep)
    hit = _V_CATALOG_CACHE.get(ck)
    if hit is not None:
        return hit
    groups = OrderedDict()
    for item in _video_store().iter_video_items(batch_size=1000):
        is_gd = item.get("provider") == "gdrive"
        if is_gd and not gd_cfg.get("enabled", True):
            continue
        mtype = (item.get("media_type") or "movie").lower()
        is_ani_mov = bool(item.get("is_anime_movie"))
        is_asian_mov = bool(item.get("is_asian_movie"))
        is_mov = (mtype == "movie") or is_ani_mov or is_asian_mov

        if cat_id.startswith("gdrive_"):
            if not is_gd:
                continue
            if cat_id == "gdrive_movies" and mtype != "movie":
                continue
            elif cat_id == "gdrive_series" and mtype != "series":
                continue
            elif cat_id == "gdrive_anime" and not (mtype == "anime" and not is_ani_mov):
                continue
            elif cat_id == "gdrive_anime_movies" and not (mtype == "anime" and is_ani_mov):
                continue
            elif cat_id == "gdrive_asian_dramas" and not (mtype == "asian_drama" and not is_asian_mov):
                continue
            elif cat_id == "gdrive_asian_movies" and not (mtype == "asian_drama" and is_asian_mov):
                continue
        elif cat_id.startswith("destiny_"):
            if gd_sep and is_gd:
                continue
            if cat_id == "destiny_movies" and mtype != "movie":
                continue
            elif cat_id == "destiny_series" and mtype != "series":
                continue
            elif cat_id == "destiny_anime" and not (mtype == "anime" and not is_ani_mov):
                continue
            elif cat_id == "destiny_anime_movies" and not (mtype == "anime" and is_ani_mov):
                continue
            elif cat_id == "destiny_asian_dramas" and not (mtype == "asian_drama" and not is_asian_mov):
                continue
            elif cat_id == "destiny_asian_movies" and not (mtype == "asian_drama" and is_asian_mov):
                continue
        elif cat_id in ("imdb_popular_m", "imdb_popular_s"):
            want_mov = cat_id == "imdb_popular_m"
            pop_map = _V_IMDB_LISTS["popular_movie"] if want_mov else _V_IMDB_LISTS["popular_series"]
            iid_l = str(item.get("imdb_id") or "").lower()
            if is_mov != want_mov or not iid_l or iid_l not in pop_map:
                continue
        elif cat_id.startswith("auto_"):
            want_mov = cat_id.endswith("_m")
            tag_key = cat_id[:-2] if cat_id.endswith(("_m", "_s")) else cat_id
            if is_mov != want_mov or tag_key not in _v_item_auto_tags(item):
                continue

        cid = item.get("canonical_id") or item["id"]
        if cid not in groups:
            stremio_type = "movie" if is_mov else "series"
            prov_lbl = "Google Drive" if is_gd else "Telegram"
            pop_rank = 0
            if cat_id in ("imdb_popular_m", "imdb_popular_s"):
                pmap = _V_IMDB_LISTS["popular_movie"] if cat_id == "imdb_popular_m" else _V_IMDB_LISTS["popular_series"]
                pop_rank = int(pmap.get(str(item.get("imdb_id") or "").lower(), 9999))
            elif cat_id in ("auto_top_rated_m", "auto_top_rated_s"):
                try:
                    pop_rank = -round(float(item.get("rating") or 0) * 100)
                except Exception:
                    pop_rank = 0
            imdb_l = str(item.get("imdb_id") or "").lower()
            groups[cid] = {
                "id": cid,
                "type": stremio_type,
                "name": item.get("title") or item.get("clean_title") or "Untitled",
                "poster": item.get("poster") or None,
                "posterShape": "poster",
                "logo": f"https://images.metahub.space/logo/medium/{imdb_l}/img" if imdb_l.startswith("tt") else None,
                "background": item.get("background") or None,
                "description": item.get("description") or f"{prov_lbl} {mtype.title()} • {item.get('sourceFolder', '')}",
                "releaseInfo": str(item["year"]) if item.get("year") else None,
                "imdbRating": item.get("rating") or None,
                "genres": item.get("genres") or [],
                "_added": int(item.get("added_at") or item.get("msg_id") or 0),
                "_rank": pop_rank,
                "_search": f"{item.get('title', '')} {item.get('clean_title', '')} {item.get('fileName', '')} {item.get('gdrive_folder_path', '')}".lower(),
            }
        else:
            g = groups[cid]
            if not g.get("poster") and item.get("poster"):
                g["poster"] = item["poster"]
            if not g.get("background") and item.get("background"):
                g["background"] = item["background"]
    res = list(groups.values())
    if len(_V_CATALOG_CACHE) > 48:
        _V_CATALOG_CACHE.clear()
    _V_CATALOG_CACHE[ck] = res
    return res
   
async def _v_catalog_handler(request):
    if not _video_check_secret(request):
        return web.json_response({"metas": []}, status=401, headers=_v_cors_headers())
    cat_id = request.match_info.get("id", "").replace(".json", "")
    extra_raw = unquote(request.match_info.get("extra", "")).replace(".json", "")
    extras = {}
    if extra_raw:
        for pair in extra_raw.split("&"):
            if "=" in pair:
                k, v = pair.split("=", 1)
                extras[k] = unquote(v)

    search_q = (extras.get("search") or "").strip().lower()
    genre_f = (extras.get("genre") or "").strip().lower()
    try:
        skip = max(0, int(extras.get("skip") or 0))
    except ValueError:
        skip = 0

    _v_ensure_imdb_lists_bg()
    if cat_id == "destiny_hub":
        base = _video_base_url(request)
        all_cats = await asyncio.to_thread(_v_build_catalogs_list, False, False)
        hub_metas = []
        for fid, ftitle, pred in _v_hub_folder_defs():
            matched = [c for c in all_cats if pred(c["id"])]
            if not matched:
                continue
            _, cov_ext = _v_find_custom_art(f"{fid}_cover")
            _, logo_ext = _v_find_custom_art(f"{fid}_logo")
            _, hero_ext = _v_find_custom_art(f"{fid}_hero")
            hub_metas.append({
                "id": f"destiny_hub:{fid}",
                "type": "other",
                "name": ftitle,
                "poster": f"{base}/art/{fid}_cover{cov_ext or '.png'}",
                "posterShape": "landscape",
                "logo": f"{base}/art/{fid}_logo{logo_ext or '.png'}",
                "background": f"{base}/art/{fid}_hero{hero_ext or '.jpg'}",
                "description": f"{len(matched)} curated catalog(s): " + ", ".join(c["name"] for c in matched[:5]),
            })
        return web.json_response({"metas": hub_metas}, headers=_v_cors_headers({"Cache-Control": "public, max-age=300"}))

    base = _video_base_url(request)
    raw_posters = (request.query.get("raw_posters") == "1") or bool((VIDEO_STATE.get("config") or {}).get("raw_posters", False))

    if cat_id in ("httpidx_movies", "httpidx_series") and "http_index_catalog_metas_async" in globals():
        req_t = "movie" if cat_id == "httpidx_movies" else "series"
        metas = await http_index_catalog_metas_async(req_t, search_q=search_q, skip=skip, limit=40)
        if not raw_posters:
            wrapped = []
            for m in metas:
                mc = dict(m)
                if mc.get("poster") and mc.get("id"):
                    mc["poster"] = f"{base}/poster/{quote(str(mc['id']), safe='')}.jpg?t={req_t}&src={quote(str(mc['poster']), safe='')}"
                wrapped.append(mc)
            metas = wrapped
        resp = web.json_response({"metas": metas}, headers=_v_cors_headers({"Cache-Control": "public, max-age=120"}))
        resp.enable_compression()
        return resp

    entries = await asyncio.to_thread(_v_group_catalog_entries, cat_id)
    if search_q:
        toks = [t for t in re.split(r"\s+", search_q) if t]
        entries = [e for e in entries if all(t in e["_search"] for t in toks)]
    if genre_f and genre_f != "all":
        entries = [e for e in entries if any(g.lower() == genre_f for g in (e.get("genres") or []))]

    if cat_id in ("imdb_popular_m", "imdb_popular_s", "auto_top_rated_m", "auto_top_rated_s"):
        entries = sorted(entries, key=lambda x: (0 if x.get("poster") else 1, x.get("_rank", 9999), -x["_added"]))
    else:
        entries = sorted(entries, key=lambda x: (0 if x.get("poster") else 1, -x["_added"]))
    page = entries[skip:skip + 60]
    metas = []
    for e in page:
        m = {k: v for k, v in e.items() if not k.startswith("_") and v is not None}
        if not raw_posters and m.get("poster") and m.get("id"):
            m["poster"] = f"{base}/poster/{quote(str(m['id']), safe='')}.jpg?t={m.get('type', 'movie')}"
        metas.append(m)
    resp = web.json_response({"metas": metas}, headers=_v_cors_headers({"Cache-Control": "public, max-age=120"}))
    resp.enable_compression()
    return resp

async def _v_meta_handler(request):
    if not _video_check_secret(request):
        return web.json_response({"meta": None}, status=401, headers=_v_cors_headers())
    req_type = request.match_info.get("type", "movie")
    raw_id = unquote(request.match_info.get("id", "")).replace(".json", "")
    if raw_id.startswith("destiny_hub:"):
        fid = raw_id.split(":", 1)[1]
        base = _video_base_url(request)
        manifest_enc = quote(f"{base}/manifest.json", safe="")
        all_cats = await asyncio.to_thread(_v_build_catalogs_list, False, False)
        fdef = next((d for d in _v_hub_folder_defs() if d[0] == fid), None)
        if not fdef:
            return web.json_response({"meta": {}}, headers=_v_cors_headers())
        _, ftitle, pred = fdef
        matched = [c for c in all_cats if pred(c["id"])]
        _, cov_ext = _v_find_custom_art(f"{fid}_cover")
        _, logo_ext = _v_find_custom_art(f"{fid}_logo")
        _, hero_ext = _v_find_custom_art(f"{fid}_hero")
        hub_links = [
            {
                "name": c["name"],
                "category": "Open Catalog",
                "url": f"stremio:///discover/{manifest_enc}/{c['type']}/{c['id']}",
            }
            for c in matched
        ]
        meta_obj = {
            "id": raw_id,
            "type": "other",
            "name": ftitle,
            "poster": f"{base}/art/{fid}_cover{cov_ext or '.png'}",
            "posterShape": "landscape",
            "logo": f"{base}/art/{fid}_logo{logo_ext or '.png'}",
            "background": f"{base}/art/{fid}_hero{hero_ext or '.jpg'}",
            "description": f"Tap any {ftitle} catalog below to open it directly in Stremio Discover.",
            "links": hub_links,
        }
        return web.json_response({"meta": meta_obj}, headers=_v_cors_headers({"Cache-Control": "public, max-age=300"}))

    if raw_id.startswith("httpidx_") and "http_index_get_meta" in globals():
        m_obj = await http_index_get_meta(req_type, raw_id)
        return web.json_response({"meta": {k: v for k, v in m_obj.items() if v is not None}}, headers=_v_cors_headers({"Cache-Control": "public, max-age=300"}))

    lookup_id = _v_normalize_lookup_id(raw_id)
    items = await asyncio.to_thread(_video_store().find_videos_by_canonical, lookup_id)
    if not items:
        return web.json_response({"meta": {}}, headers=_v_cors_headers())

    base = _video_base_url(request)
    first = next((i for i in items if i.get("poster")), items[0])
    imdb_l = str(first.get("imdb_id") or "").lower()
    use_raw_p = (request.query.get("raw_posters") == "1") or bool((VIDEO_STATE.get("config") or {}).get("raw_posters", False))
    badged_poster = (first.get("poster") if use_raw_p else f"{base}/poster/{quote(str(lookup_id), safe='')}.jpg?t={req_type}") if first.get("poster") else None
    meta_obj = {
        "id": raw_id,
        "type": req_type,
        "name": first.get("title") or first.get("clean_title") or "Untitled",
        "poster": badged_poster,
        "logo": f"https://images.metahub.space/logo/medium/{imdb_l}/img" if imdb_l.startswith("tt") else None,
        "background": first.get("background") or first.get("poster"),
        "description": first.get("description") or f"Streamed from Telegram ({first.get('sourceFolder', 'Cinema')})",
        "releaseInfo": str(first["year"]) if first.get("year") else None,
        "imdbRating": first.get("rating"),
        "genres": first.get("genres") or [],
    }

    if req_type == "series":
        ep_map = {}
        for it in items:
            s = int(it.get("season") or 1)
            e1 = int(it.get("episode") or 1)
            e2 = max(e1, int(it.get("episode_end") or e1))
            for ep_n in range(e1, min(e2, e1 + 200) + 1):
                ep_map.setdefault((s, ep_n), it)
        videos = []
        for (s, e) in sorted(ep_map.keys()):
            it = ep_map[(s, e)]
            videos.append({
                "id": f"{raw_id}:{s}:{e}",
                "title": f"Episode {e}",
                "season": s,
                "episode": e,
                "released": _v_dt.fromtimestamp(int(it.get("added_at") or time.time()), tz=_v_tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            })
        meta_obj["videos"] = videos

    meta_obj = {k: v for k, v in meta_obj.items() if v is not None}
    return web.json_response({"meta": meta_obj}, headers=_v_cors_headers({"Cache-Control": "public, max-age=300"}))


def _v_direct_worker_url(item: dict, count_dispatch: bool = False, ttl: int = 172800):
    if not item or item.get("provider") == "gdrive" or int(item.get("sizeBytes") or 0) <= 0 or not _tenant_allows_shared_workers():
        return None
    if int(item.get("zip_outer_method") or 0) == 8 or item.get("iso_slices"):
        return None
    chat_id = int(item.get("chat_id") or 0)
    parts = item.get("zip_parts")
    raw_mid = int(item.get("msg_id") or 0)
    if raw_mid <= 0 and isinstance(parts, list) and parts:
        p0 = parts[0]
        raw_mid = int(p0.get("msg_id") or p0.get("mid") or 0) if isinstance(p0, dict) else int(p0[0])
    if not chat_id or raw_mid <= 0:
        return None
    wp = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
    if wp is None:
        return None
    try:
        iid = str(item["id"])
        comp_m = int(item.get("zip_method") or 0)
        return wp.build_tg_stream_url(
            chat_id=chat_id,
            message_id=raw_mid,
            file_size=int(item["sizeBytes"]),
            filename=item.get("fileName") or f"{iid}.mkv",
            mime=item.get("mimeType") or "video/x-matroska",
            feature="stremio",
            ttl=ttl,
            count_dispatch=count_dispatch,
            parts=parts,
            inner_offset=int(item.get("zip_data_offset") or 0),
            compression_method=comp_m,
            comp_size=int(item.get("zip_comp_size") or 0) if comp_m == 8 else 0,
        )
    except Exception as exc:
        logger.debug(f"[VideoAddon] CF Worker URL skipped for {item.get('id')}: {exc}")
        return None

async def _v_stream_handler(request):
    if not _video_check_secret(request):
        return web.json_response({"streams": []}, status=401, headers=_v_cors_headers())
    req_type = request.match_info.get("type", "movie")
    raw_id = unquote(request.match_info.get("id", "")).replace(".json", "")
    norm_id = _v_normalize_lookup_id(raw_id)

    season_filter, ep_filter = None, None
    base_id = norm_id
    if ":" in norm_id:
        parts = norm_id.split(":")
        if (norm_id.startswith("anilist:") or norm_id.startswith("kitsu:") or norm_id.startswith("tmdb:")) and len(parts) >= 3 and parts[-1].isdigit():
            base_id = f"{parts[0]}:{parts[1]}"
            if len(parts) >= 4 and parts[-2].isdigit():
                season_filter, ep_filter = int(parts[-2]), int(parts[-1])
            else:
                season_filter, ep_filter = 1, int(parts[-1])
        elif len(parts) >= 3 and parts[-1].isdigit() and parts[-2].isdigit():
            base_id = ":".join(parts[:-2])
            season_filter, ep_filter = int(parts[-2]), int(parts[-1])

    candidates = await asyncio.to_thread(_video_store().find_videos_by_canonical, base_id)
    # Fribb cross-ID bridge: if Stremio requests kitsu:<id>:<ep> or anilist:<id>:<ep>, also resolve to imdb_id + offset
    if not candidates and base_id.startswith(("kitsu:", "anilist:")):
        _k_id = base_id.split(":", 1)[1]
        fr_hit = await _v_fribb_lookup(
            kitsu_id=_k_id if base_id.startswith("kitsu:") else None,
            anilist_id=_k_id if base_id.startswith("anilist:") else None,
        )
        if fr_hit and fr_hit.get("imdb_id"):
            candidates = await asyncio.to_thread(_video_store().find_videos_by_canonical, fr_hit["imdb_id"])
            if req_type == "series" and ep_filter is not None:
                if int(fr_hit.get("season") or -1) >= 0:
                    season_filter = int(fr_hit["season"])
                if int(fr_hit.get("ep_offset") or 0) > 0:
                    ep_filter = int(ep_filter) + int(fr_hit["ep_offset"])

    if req_type == "movie":
        candidates = [c for c in candidates if (c.get("media_type") == "movie") or bool(c.get("is_anime_movie")) or bool(c.get("is_asian_movie"))]
    elif req_type == "series":
        candidates = [c for c in candidates if (c.get("media_type") != "movie") and not bool(c.get("is_anime_movie")) and not bool(c.get("is_asian_movie"))]
    if req_type == "series" and ep_filter is not None:
        def _ep_match(c, strict_season=True):
            if c.get("abs_episode") and int(c["abs_episode"]) == ep_filter and season_filter == 1:
                return True
            if strict_season and int(c.get("season") or 1) != season_filter:
                return False
            e1 = int(c.get("episode") or 0)
            e2 = int(c.get("episode_end") or e1)
            return e1 <= ep_filter <= e2

        exact = [c for c in candidates if _ep_match(c, strict_season=True)]
        if not exact and season_filter == 1:
            exact = [c for c in candidates if _ep_match(c, strict_season=False)]
        candidates = exact

    candidates.sort(key=lambda c: (int(c.get("segment_part") or 0), -_video_quality_rank(c), -int(c.get("sizeBytes") or 0)))
    base = _video_base_url(request)
    cfg = VIDEO_STATE.get("config") or {}
    addon_name = (cfg.get("addon_name") or "Destiny TG").strip()
    preset = (cfg.get("stream_formatter") or "gdrive").lower()

    wp_pool = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
    worker_only_mode = bool(
        wp_pool is not None
        and getattr(wp_pool, "get_stream_mode", lambda: getattr(wp_pool, "_cfg", {}).get("stream_mode", "both"))() == "worker_only"
    )
    streams = []
    for c in candidates:
        res = c.get("resolution") or "HD"
        hdr_tag = f" • {c['hdr']}" if c.get("hdr") else ""
        sz_bytes = int(c.get("sizeBytes") or 0)
        sz_str = _v_pretty_size(sz_bytes)
        fname = c.get("fileName") or f"{c['id']}.mkv"
        safe_fn = quote(fname, safe="-_.~(),'!+;=@")
        stream_url = f"{base}/video/{c['id']}/{safe_fn}"
        langs = c.get("languages") or []
        lang_emojis = " / ".join(dict.fromkeys(_V_LANG_EMOJI_MAP.get(l, "") for l in langs if _V_LANG_EMOJI_MAP.get(l)))
        vis_str = " | ".join(c.get("visual_tags") or ([] if not c.get("hdr") else [c["hdr"]]))
        dur_txt = _v_format_duration(c.get("duration"))
        src_name = c.get("sourceFolder") or "Telegram"

        seg_part = int(c["segment_part"]) if c.get("segment_part") else 0
        part_tag = f" • Part {seg_part}" if seg_part else ""

        badges = []
        if c.get("is_split_video") and c.get("split_parts_count"):
            badges.append(f"🧩 {c['split_parts_count']} Parts" + (" (ZIP)" if c.get("is_zip_entry") else ""))
        elif c.get("is_zip_entry"):
            badges.append("📦 ZIP")
        if seg_part:
            badges.append(f"🧩 Part {seg_part}")
        if c.get("episode_end"):
            badges.append(f"📚 E{int(c.get('episode') or 1):02d}-E{int(c['episode_end']):02d}")
        if c.get("subbed"):
            badges.append("📝 ESub")

        if preset == "prism":
            res_map = {"2160p": "🔥 4K UHD", "1440p": "✨ QHD", "1080p": "🚀 FHD", "720p": "💿 HD", "480p": "📺 SD", "SD": "📺 SD"}
            s_name = f"{res_map.get(res, res)}{hdr_tag}{part_tag}"
            r1 = " | ".join(x for x in [f"🎥 {c['rip']}" if c.get("rip") else "", f"📺 {vis_str}" if vis_str else "", f"🎞️ {c['vcodec']}" if c.get("vcodec") else "", f"⏱️ {dur_txt}" if dur_txt else ""] if x)
            r2 = " | ".join(x for x in [f"🎧 {c['audio']}" if c.get("audio") else "", f"🗣️ {lang_emojis or ', '.join(langs)}" if langs else ""] if x)
            r3 = " | ".join(x for x in [f"📦 {sz_str}", f"📡 {src_name}", *badges] if x)
            desc = "\n".join(x for x in [f"🎬 {c.get('title') or fname}", r1, r2, r3, f"📁 {fname}"] if x)
        elif preset == "torrentio":
            s_name = f"{addon_name} {res}{part_tag}\n{vis_str}" if vis_str else f"{addon_name} {res}{part_tag}"
            meta_line = " ".join(x for x in [f"💾 {sz_str}", f"⏱️ {dur_txt}" if dur_txt else "", f"⚙️ {src_name}", *badges] if x)
            desc = "\n".join(x for x in [fname, meta_line, lang_emojis or (", ".join(langs) if langs else "")] if x)
        elif preset == "minimalistic":
            res_map = {"2160p": "✨ 4K", "1440p": "📀 2K", "1080p": "🧿 1080p", "720p": "💿 720p"}
            s_name = f"{res_map.get(res, res)} ⚡{part_tag}\n{(c.get('rip') or '').upper()}".strip()
            r1 = " • ".join(x for x in [f"🔆 {vis_str}" if vis_str else "", f"🔊 {c['audio']}" if c.get("audio") else ""] if x)
            r2 = " • ".join(x for x in [f"📦 {sz_str}", *badges] if x)
            r3 = f"🌎 {' • '.join(langs)}" if langs else ""
            desc = "\n".join(x for x in [r1, r2, r3] if x)
        elif preset == "torbox":
            s_name = f"{addon_name} ({res}){part_tag}"
            desc = "\n".join(x for x in [
                f"Quality: {' • '.join(x for x in [c.get('rip'), c.get('vcodec'), vis_str] if x) or res}",
                f"Name: {fname}",
                f"Size: {sz_str} | Source: {src_name}" + (f" | Duration: {dur_txt}" if dur_txt else ""),
                f"Languages: {', '.join(langs)}" if langs else "",
                " | ".join(badges) if badges else "",
            ] if x)
        elif preset == "lightgdrive":
            s_name = f"[{addon_name}⚡] {res}{hdr_tag}{part_tag}"
            r1 = " • ".join(x for x in [f"🎥 {c['rip']}" if c.get("rip") else "", f"🎞️ {c['vcodec']}" if c.get("vcodec") else "", f"📡 {c['network']}" if c.get("network") else ""] if x)
            r2 = " • ".join(x for x in [f"📺 {vis_str}" if vis_str else "", f"🎧 {c['audio']}" if c.get("audio") else ""] if x)
            r3 = " • ".join(x for x in [f"📦 {sz_str}", f"⏱️ {dur_txt}" if dur_txt else "", f"🔍 {src_name}", *badges] if x)
            r4 = f"🌐 {lang_emojis or ', '.join(langs)}" if langs else ""
            desc = "\n".join(x for x in [r1, r2, r3, r4] if x)
        else:  # "gdrive" (default — matches Nuvio GDrive 5.2 card)
            s_name = f"[{addon_name}] {res}{hdr_tag}{part_tag}"
            line1 = [x for x in [
                f"🎬 {c['rip']}" if c.get("rip") else "",
                f"🎞️ {c['vcodec']}" if c.get("vcodec") else "",
                f"💾 {sz_str}",
                f"📡 {c['network']}" if c.get("network") else "",
                *badges,
            ] if x]
            line2 = [x for x in [
                f"📺 {vis_str}" if vis_str else "",
                f"🎧 {c['audio']}" if c.get("audio") else "",
                f"🌐 {', '.join(langs)}" if langs else "",
                f"⏱️ {dur_txt}" if dur_txt else "",
                f"📢 {src_name}",
            ] if x]
            rows = [" | ".join(line1)]
            if line2:
                rows.append(" | ".join(line2))
            rows.append(f"📁 {fname}")
            desc = "\n".join(rows)

        is_web_ready = fname.lower().endswith((".mp4", ".webm")) and not any(
            t in str(c.get("audio") or "").lower() for t in ("ac3", "dd+", "dts", "truehd", "atmos")
        )

        if c.get("provider") == "gdrive":
            gd_builder = globals().get("gdrive_build_stream_entries")
            if gd_builder:
                gd_streams = await gd_builder(
                    item=c,
                    s_name=s_name,
                    desc=desc,
                    base_id=base_id,
                    res=res,
                    fname=fname,
                    sz_bytes=sz_bytes,
                    is_web_ready=is_web_ready,
                    fallback_url=stream_url,
                )
                streams.extend(gd_streams)
            continue

        direct_worker_url = _v_direct_worker_url(c, count_dispatch=False)

        if direct_worker_url:
            cf_name = f"⚡ {s_name}"
            cf_desc = f"⚡ Telegram CF Edge • 0 Server BW\n{desc}"
            streams.append({
                "name": cf_name,
                "title": cf_desc,
                "description": cf_desc,
                "url": direct_worker_url,
                "behaviorHints": {
                    "bingeGroup": f"destiny-cf-{base_id}-{res}",
                    "filename": fname,
                    "videoSize": sz_bytes,
                    "notWebReady": not is_web_ready,
                },
            })

        if not (direct_worker_url and worker_only_mode):
            tg_name = f"✈️ {s_name}"
            tg_desc = f"✈️ Telegram Direct • Server\n{desc}"
            streams.append({
                "name": tg_name,
                "title": tg_desc,
                "description": tg_desc,
                "url": f"{stream_url}?no_worker=1" if direct_worker_url else stream_url,
                "behaviorHints": {
                    "bingeGroup": f"destiny-{base_id}-{res}",
                    "filename": fname,
                    "videoSize": sz_bytes,
                    "notWebReady": not is_web_ready,
                },
            })

    hi_lookup = globals().get("http_index_lookup_streams")
    if hi_lookup:
        try:
            hi_streams = await asyncio.wait_for(
                hi_lookup(
                    req_type=req_type,
                    base_id=base_id,
                    season_filter=season_filter,
                    ep_filter=ep_filter,
                    addon_name=addon_name,
                    preset=preset,
                    base_url=base,
                ),
                timeout=float(os.environ.get("HTTP_INDEX_STREAM_TIMEOUT", "3.5") or 3.5),
            )
            if hi_streams:
                streams.extend(hi_streams)
        except Exception as exc:
            logger.warning(f"🌐 [HttpIndex] Stream lookup skipped for {raw_id}: {type(exc).__name__}: {exc}")

    logger.info(f"🎬 [StremioStream] {req_type}/{raw_id} -> {len(streams)} stream(s) (UA={request.headers.get('User-Agent', '-')[:40]})")
    return web.json_response({"streams": streams}, headers=_v_cors_headers({"Cache-Control": "no-cache"}))

async def _v_subtitles_handler(request):
    if not _video_check_secret(request):
        return web.json_response({"subtitles": []}, status=401, headers=_v_cors_headers())
    req_type = request.match_info.get("type", "movie")
    raw_id = unquote(request.match_info.get("id", "")).replace(".json", "")
    norm_id = _v_normalize_lookup_id(raw_id)
    season_f, ep_f, base_id = None, None, norm_id
    if ":" in norm_id:
        parts = norm_id.split(":")
        if (norm_id.startswith("anilist:") or norm_id.startswith("kitsu:") or norm_id.startswith("tmdb:")) and len(parts) >= 3 and parts[-1].isdigit():
            base_id = f"{parts[0]}:{parts[1]}"
            season_f, ep_f = (int(parts[-2]), int(parts[-1])) if (len(parts) >= 4 and parts[-2].isdigit()) else (1, int(parts[-1]))
        elif len(parts) >= 3 and parts[-1].isdigit() and parts[-2].isdigit():
            base_id = ":".join(parts[:-2])
            season_f, ep_f = int(parts[-2]), int(parts[-1])

    subs = await asyncio.to_thread(_video_store().find_subtitles_by_canonical, base_id)
    if req_type == "series" and ep_f is not None:
        subs = [s for s in subs if int(s.get("season") or 1) == season_f and int(s.get("episode") or 0) == ep_f]

    base = _video_base_url(request)
    counts, seen, out = {}, {}, []
    for s in subs:
        lbl = s.get("lang_label") or "Unknown"
        counts[lbl] = counts.get(lbl, 0) + 1
    for s in subs:
        lbl = s.get("lang_label") or "Unknown"
        if counts[lbl] > 1:
            seen[lbl] = seen.get(lbl, 0) + 1
            lang_disp = f"{lbl} ({seen[lbl]})"
        else:
            lang_disp = lbl
        out.append({"id": s["id"], "url": f"{base}/sub/{s['id']}/subtitle{s.get('ext') or '.srt'}", "lang": lang_disp})
    return web.json_response({"subtitles": out}, headers=_v_cors_headers({"Cache-Control": "public, max-age=120"}))


async def _v_fetch_subtitle_bytes(sid: str):
    sub = await asyncio.to_thread(_video_store().get_video_subtitle, str(sid))
    if not sub:
        return None, None, 404
    raw_bytes = VIDEO_SUB_BYTES_CACHE.get(sid)
    if raw_bytes is None:
        if sub.get("provider") == "gdrive":
            gd_fetch = globals().get("gdrive_fetch_file_bytes")
            if not gd_fetch:
                return sub, None, 503
            try:
                raw_bytes = await gd_fetch(sub["gdrive_account_id"], sub["gdrive_file_id"])
                if raw_bytes:
                    VIDEO_SUB_BYTES_CACHE.set(sid, raw_bytes)
            except Exception:
                return sub, None, 502
        else:
            owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
            pool, _ = await _get_working_tg_pool(owner_id, int(sub["chat_id"]), int(sub["msg_id"]))
            client = pool[0] if pool else (await _v_get_history_client() or app)
            try:
                msg = await get_client_msg(client, int(sub["chat_id"]), int(sub["msg_id"]))
                bio = await client.download_media(msg, in_memory=True)
                raw_bytes = bio.getvalue() if hasattr(bio, "getvalue") else bytes(bio)
                if raw_bytes:
                    VIDEO_SUB_BYTES_CACHE.set(sid, raw_bytes)
            except Exception:
                return sub, None, 502
    return sub, (raw_bytes or b""), 200


async def _v_sub_file_handler(request):
    if not _video_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers())
    sid = str(request.match_info.get("sub_id", ""))
    sub, raw_bytes, status = await _v_fetch_subtitle_bytes(sid)
    if status != 200:
        return web.Response(status=status, text="Subtitle unavailable", headers=_v_cors_headers())
    ext = (sub.get("ext") or ".srt").lower()
    ctype = "text/vtt; charset=utf-8" if ext == ".vtt" else "text/plain; charset=utf-8"
    return web.Response(body=raw_bytes, headers=_v_cors_headers({"Content-Type": ctype, "Cache-Control": "public, max-age=86400"}))

# ------------------------------------------------------------------------------
# High-Speed HTTP 206 Video Streamer (Parallel Worker Pool + Head/Tail RAM Cache)
# ------------------------------------------------------------------------------

async def _v_stream_video(item_id: str, request):
    iid = str(item_id)
    item = await asyncio.to_thread(_video_store().get_video_item, iid)
    if not item:
        return web.Response(status=404, text="Video not found", headers=_v_cors_headers())

    if item.get("provider") == "gdrive":
        gd_redirect = globals().get("gdrive_handle_video_redirect")
        if gd_redirect:
            return await gd_redirect(item, request)
        return web.Response(status=503, text="GDrive engine unavailable", headers=_v_cors_headers())

    chat_id, msg_id = int(item["chat_id"]), int(item["msg_id"])
    owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
    pool, primary = None, None

    async def _ensure_pool():
        nonlocal pool, primary
        if primary is None:
            pool, _ = await _get_working_tg_pool(owner_id, chat_id, msg_id)
            primary = pool[0] if pool else (await _v_get_history_client() or app)

    zip_offset = int(item.get("zip_data_offset") or 0)
    zip_method = int(item.get("zip_method") or 0)
    zip_comp_size = int(item.get("zip_comp_size") or 0)
    zip_outer_method = int(item.get("zip_outer_method") or 0)
    zip_outer_offset = int(item.get("zip_outer_offset") or 0)
    zip_outer_comp_size = int(item.get("zip_outer_comp_size") or 0)
    zip_inner_skip = int(item.get("zip_inner_skip") or 0)
    is_deflate = (zip_method == 8) or (zip_outer_method == 8)

    total_size = int(item.get("sizeBytes") or 0)
    if total_size <= 0 and not item.get("is_zip_entry"):
        try:
            await _ensure_pool()
            msg = await get_client_msg(primary, chat_id, msg_id)
            media = msg.video or msg.document
            total_size = int(getattr(media, "file_size", 0) or 0)
            if total_size > 0:
                item["sizeBytes"] = total_size
                create_tenant_task(owner_id, db.upsert_video_item(_v_strip_internal(item)))
        except Exception:
            return web.Response(status=500, text="Unable to determine video size", headers=_v_cors_headers())
    if total_size <= 0:
        return web.Response(status=500, text="Empty video file", headers=_v_cors_headers())

    is_large_deflate = is_deflate and total_size > 8 * 1024 * 1024
    range_header = request.headers.get("Range", "")
    start, end, is_range = 0, total_size - 1, False
    if range_header:
        m = re.match(r"bytes=(\d*)-(\d*)", range_header)
        if m:
            first, last = m.group(1), m.group(2)
            if first == "" and last != "":
                start, end, is_range = max(0, total_size - int(last)), total_size - 1, True
            elif first != "":
                start = int(first)
                end = int(last) if last != "" else total_size - 1
                is_range = True

    if is_range and (start >= total_size or start > end):
        return web.Response(status=416, headers=_v_cors_headers({"Content-Range": f"bytes */{total_size}"}))
    if is_large_deflate and is_range and start > 16 * 1024 * 1024:
        return web.Response(
            status=416,
            headers=_v_cors_headers({"Accept-Ranges": "none", "Content-Range": f"bytes */{total_size}"}),
        )

    start = max(0, min(start, total_size - 1))
    end = max(start, min(end, total_size - 1))
    bytes_needed = end - start + 1
    etag = f'"{iid}-{total_size}"'

    if not is_range and request.headers.get("If-None-Match") == etag:
        return web.Response(status=304, headers=_v_cors_headers({"ETag": etag}))

    resp_headers = _v_cors_headers({
        "Content-Type": item.get("mimeType") or "video/x-matroska",
        "Accept-Ranges": "none" if is_large_deflate else "bytes",
        "Content-Length": str(bytes_needed),
        "ETag": etag,
        "Cache-Control": "public, max-age=86400",
    })
    if is_range:
        resp_headers["Content-Range"] = f"bytes {start}-{end}/{total_size}"

    if request.method == "HEAD":
        return web.Response(status=206 if is_range else 200, headers=resp_headers)

    # 1. Offload Telegram video (single, .001 splits, STORED & DEFLATE .zip/.zip.001) to Cloudflare MTProto DO first (0 VPS BW)
    if request.query.get("no_worker") != "1":
        is_bulk_start = (not is_range) or (start == 0 and bytes_needed > VIDEO_HEAD_SLICE_BYTES)
        worker_url = _v_direct_worker_url(item, count_dispatch=is_bulk_start)
        if worker_url:
            return web.Response(
                status=302,
                headers=_v_cors_headers({"Location": worker_url, "Cache-Control": "no-store"}),
            )

    # 2. Instant RAM hits for VPS fallback (header probes, MP4 moov / MKV Cues tail probes, Fast-Start)
    head_buf = VIDEO_HEAD_CACHE.get(iid)
    if head_buf and start + bytes_needed <= len(head_buf):
        return web.Response(status=206 if is_range else 200, body=head_buf[start:start + bytes_needed], headers=resp_headers)

    tail_cached = VIDEO_TAIL_CACHE.get(iid)
    if tail_cached:
        t_start, t_bytes = tail_cached
        if start >= t_start and (start + bytes_needed) <= (t_start + len(t_bytes)):
            rel = start - t_start
            return web.Response(status=206 if is_range else 200, body=t_bytes[rel:rel + bytes_needed], headers=resp_headers)

    preamble = VIDEO_FAST_START_CACHE.get(iid)
    if preamble and start < len(preamble) and (start + bytes_needed) <= len(preamble):
        return web.Response(status=206 if is_range else 200, body=preamble[start:start + bytes_needed], headers=resp_headers)

    if request.transport is None or request.transport.is_closing():
        return web.Response(status=499)

    await _ensure_pool()

    if request.transport is None or request.transport.is_closing():
        return web.Response(status=499)

    response = web.StreamResponse(status=206 if is_range else 200, headers=resp_headers)
    try:
        await response.prepare(request)
    except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, asyncio.CancelledError):
        return web.Response(status=499)
    except Exception as prep_err:
        err_l = str(prep_err).lower()
        if "closing transport" in err_l or "connection reset" in err_l:
            return web.Response(status=499)
        raise

    bytes_sent = 0
    if preamble and start < len(preamble):
        if start == 0 and not VIDEO_HEAD_CACHE.has(iid):
            VIDEO_HEAD_CACHE.set(iid, preamble[:VIDEO_HEAD_SLICE_BYTES])
        slice_end = min(len(preamble), start + bytes_needed)
        part = preamble[start:slice_end]
        try:
            await response.write(part)
            bytes_sent += len(part)
        except Exception:
            return response

    rem_start = start + bytes_sent
    rem_len = bytes_needed - bytes_sent
    if rem_len <= 0:
        try:
            await response.write_eof()
        except Exception:
            pass
        return response
    iso_slices = item.get("iso_slices")
    phys_end = (
        max((int(s[0]) + int(s[1]) for s in iso_slices), default=total_size) if iso_slices
        else (zip_outer_offset + zip_outer_comp_size) if (zip_outer_method == 8 and zip_outer_comp_size > 0)
        else (zip_offset + zip_comp_size) if (zip_method == 8 and zip_comp_size > 0)
        else (zip_offset + total_size)
    )
    parts_map = item.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": phys_end, "size": phys_end}]

    if iso_slices:
        async def _v_iso_slices_gen():
            cur_v = 0
            need_start = int(rem_start)
            need_end = need_start + int(rem_len)
            for s_off, s_len in iso_slices:
                s_off, s_len = int(s_off), int(s_len)
                v_end = cur_v + s_len
                if v_end > need_start and cur_v < need_end:
                    sub_off = max(need_start, cur_v) - cur_v
                    sub_len = min(need_end, v_end) - max(need_start, cur_v)
                    sub_gen = parallel_stream_generator(primary, chat_id, parts_map, s_off + sub_off, sub_len, valid_pool=pool)
                    try:
                        async for ch in sub_gen:
                            yield ch
                    finally:
                        if hasattr(sub_gen, "aclose"):
                            try:
                                await asyncio.wait_for(sub_gen.aclose(), timeout=1.0)
                            except Exception:
                                pass
                cur_v = v_end
                if cur_v >= need_end:
                    break
        gen = _v_iso_slices_gen()
    elif is_deflate:
        import zlib

        async def _v_deflate_gen():
            to_skip = max(0, int(rem_start))
            rem = int(rem_len)
            if zip_outer_method == 8 and zip_outer_comp_size > 0:
                outer_dec = zlib.decompressobj(-zlib.MAX_WBITS)
                inner_dec = zlib.decompressobj(-zlib.MAX_WBITS) if zip_method == 8 else None
                hdr_skip = max(0, int(zip_inner_skip))
                raw_gen = parallel_stream_generator(
                    primary, chat_id, parts_map, zip_outer_offset, zip_outer_comp_size, valid_pool=pool
                )

                async def _emit(data: bytes):
                    nonlocal to_skip, rem
                    if not data or rem <= 0:
                        return
                    if to_skip > 0:
                        if len(data) <= to_skip:
                            to_skip -= len(data)
                            return
                        data = data[to_skip:]
                        to_skip = 0
                    if data:
                        out_b = data[:rem]
                        rem -= len(out_b)
                        yield out_b

                try:
                    async for c_chunk in raw_gen:
                        if rem <= 0:
                            break
                        stage1 = await asyncio.to_thread(outer_dec.decompress, c_chunk, 512 * 1024)
                        while stage1 and rem > 0:
                            if hdr_skip > 0:
                                if len(stage1) <= hdr_skip:
                                    hdr_skip -= len(stage1)
                                    stage1 = b""
                                else:
                                    stage1 = stage1[hdr_skip:]
                                    hdr_skip = 0
                            if stage1:
                                if inner_dec is None:
                                    async for out_b in _emit(stage1):
                                        yield out_b
                                else:
                                    stage2 = await asyncio.to_thread(inner_dec.decompress, stage1, 512 * 1024)
                                    while stage2 and rem > 0:
                                        async for out_b in _emit(stage2):
                                            yield out_b
                                        if inner_dec.unconsumed_tail and rem > 0:
                                            stage2 = await asyncio.to_thread(inner_dec.decompress, inner_dec.unconsumed_tail, 512 * 1024)
                                        else:
                                            break
                            if outer_dec.unconsumed_tail and rem > 0:
                                stage1 = await asyncio.to_thread(outer_dec.decompress, outer_dec.unconsumed_tail, 512 * 1024)
                            else:
                                break
                        if outer_dec.eof and not outer_dec.unconsumed_tail:
                            break
                    if rem > 0:
                        tail1 = await asyncio.to_thread(outer_dec.flush)
                        if tail1 and hdr_skip > 0:
                            tail1 = tail1[hdr_skip:]
                        if inner_dec is None:
                            async for out_b in _emit(tail1):
                                yield out_b
                        else:
                            if tail1:
                                tail2 = await asyncio.to_thread(inner_dec.decompress, tail1)
                                async for out_b in _emit(tail2):
                                    yield out_b
                            if rem > 0:
                                async for out_b in _emit(await asyncio.to_thread(inner_dec.flush)):
                                    yield out_b
                finally:
                    if hasattr(raw_gen, "aclose"):
                        try:
                            await asyncio.wait_for(raw_gen.aclose(), timeout=1.0)
                        except Exception:
                            pass
            else:
                decomp = zlib.decompressobj(-zlib.MAX_WBITS)
                raw_gen = parallel_stream_generator(
                    primary, chat_id, parts_map, zip_offset, zip_comp_size, valid_pool=pool
                )
                try:
                    async for c_chunk in raw_gen:
                        if rem <= 0:
                            break
                        out = await asyncio.to_thread(decomp.decompress, c_chunk, 512 * 1024)
                        while out:
                            if to_skip > 0:
                                if len(out) <= to_skip:
                                    to_skip -= len(out)
                                    out = b""
                                else:
                                    out = out[to_skip:]
                                    to_skip = 0
                            if out:
                                if len(out) > rem:
                                    out = out[:rem]
                                yield out
                                rem -= len(out)
                                if rem <= 0:
                                    break
                            if decomp.unconsumed_tail and rem > 0:
                                out = await asyncio.to_thread(decomp.decompress, decomp.unconsumed_tail, 512 * 1024)
                            else:
                                break
                        if decomp.eof and not decomp.unconsumed_tail:
                            break
                    if rem > 0:
                        tail = await asyncio.to_thread(decomp.flush)
                        if tail:
                            if to_skip > 0:
                                tail = tail[to_skip:]
                            if tail:
                                yield tail[:rem]
                finally:
                    if hasattr(raw_gen, "aclose"):
                        try:
                            await asyncio.wait_for(raw_gen.aclose(), timeout=1.0)
                        except Exception:
                            pass

        gen = _v_deflate_gen()
    else:
        gen = parallel_stream_generator(primary, chat_id, parts_map, zip_offset + rem_start, rem_len, valid_pool=pool)

    cache_acc = bytearray(preamble) if (start == 0 and preamble) else bytearray()
    should_cache_front = (start == 0 and len(cache_acc) < VIDEO_FAST_START_BYTES)
    first_chunk_at_zero = (start == 0 and bytes_sent == 0)
    is_tail_probe = (not is_deflate and bytes_sent == 0 and start >= max(0, total_size - VIDEO_TAIL_SLICE_BYTES) and bytes_needed <= VIDEO_TAIL_SLICE_BYTES)
    tail_acc = bytearray() if is_tail_probe else None
    sid = _track_stream(request, item.get("fileName") or item.get("title") or iid, owner_id) if "_track_stream" in globals() else None

    try:
        async for chunk in gen:
            if request.transport is None or request.transport.is_closing():
                break
            if should_cache_front and len(cache_acc) < VIDEO_FAST_START_BYTES:
                need = VIDEO_FAST_START_BYTES - len(cache_acc)
                cache_acc.extend(chunk[:need])
                if len(cache_acc) >= VIDEO_FAST_START_BYTES or len(cache_acc) >= total_size:
                    raw_c = bytes(cache_acc)
                    VIDEO_FAST_START_CACHE.set(iid, raw_c)
                    VIDEO_HEAD_CACHE.set(iid, raw_c[:VIDEO_HEAD_SLICE_BYTES])
                    should_cache_front = False
            elif first_chunk_at_zero and not VIDEO_HEAD_CACHE.has(iid):
                VIDEO_HEAD_CACHE.set(iid, chunk[:VIDEO_HEAD_SLICE_BYTES])
            first_chunk_at_zero = False
            if tail_acc is not None:
                tail_acc.extend(chunk)
            await response.write(chunk)
        if tail_acc is not None and len(tail_acc) == bytes_needed:
            VIDEO_TAIL_CACHE.set(iid, (start, bytes(tail_acc)))
        await response.write_eof()
    except (ConnectionResetError, asyncio.CancelledError, BrokenPipeError, ConnectionAbortedError):
        pass
    except Exception as exc:
        if "closing transport" not in str(exc).lower():
            logger.debug(f"[VideoAddon] Stream ended for {iid}: {exc}")
    finally:
        if sid and "_untrack_stream" in globals():
            _untrack_stream(sid)
        if hasattr(gen, "aclose"):
            try:
                await asyncio.wait_for(gen.aclose(), timeout=1.0)
            except Exception:
                pass
    return response


async def _v_video_route_handler(request):
    if not _video_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers())
    return await _v_stream_video(request.match_info.get("id", ""), request)


async def _v_m3u_handler(request):
    if not _video_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers())
    base = _video_base_url(request)
    store = _video_store()
    resp = web.StreamResponse(
        status=200,
        headers=_v_cors_headers({
            "Content-Type": "audio/x-mpegurl; charset=utf-8",
            "Content-Disposition": 'inline; filename="destiny_cinema.m3u"',
        }),
    )
    import threading
    await resp.prepare(request)
    await resp.write(b"#EXTM3U\n")

    loop = asyncio.get_running_loop()
    q: asyncio.Queue = asyncio.Queue(maxsize=4)
    stop_ev = threading.Event()

    def _put_safe(item):
        fut = asyncio.run_coroutine_threadsafe(q.put(item), loop)
        while not stop_ev.is_set():
            try:
                fut.result(timeout=0.5)
                return
            except Exception:
                if fut.done():
                    return

    def _producer():
        it = store.iter_video_items_m3u(batch_size=1000)
        try:
            lines = []
            for v in it:
                if stop_ev.is_set():
                    break
                grp = f"{v.get('sourceFolder') or 'Cinema'} / {(v.get('media_type') or 'movie').title()}"
                logo = f' tvg-logo="{v["poster"]}"' if v.get("poster") else ""
                ep_tag = f" S{int(v['season']):02d}E{int(v['episode']):02d}" if (v.get("season") and v.get("episode")) else ""
                part_tag = f" - Part {int(v['segment_part'])}" if v.get("segment_part") else ""
                label = f"{v.get('title') or v.get('clean_title')}{ep_tag}{part_tag} [{v.get('resolution') or 'HD'}]"
                safe_fn = quote(v.get("_dav_filename") or v.get("fileName") or f"{v['id']}.mkv", safe="-_.~(),'!+;=@")
                lines.append(f'#EXTINF:-1{logo} group-title="{grp}",{label}\n{base}/video/{v["id"]}/{safe_fn}\n')
                if len(lines) >= 300:
                    _put_safe("".join(lines).encode("utf-8"))
                    lines.clear()
            if lines and not stop_ev.is_set():
                _put_safe("".join(lines).encode("utf-8"))
        finally:
            it.close()
            try:
                asyncio.run_coroutine_threadsafe(q.put(None), loop)
            except Exception:
                pass

    prod_task = asyncio.create_task(asyncio.to_thread(_producer))
    try:
        while True:
            payload = await q.get()
            if payload is None:
                break
            await resp.write(payload)
        await resp.write_eof()
    finally:
        stop_ev.set()
        while not q.empty():
            try:
                q.get_nowait()
            except Exception:
                break
        await asyncio.gather(prod_task, return_exceptions=True)
    return resp

# ------------------------------------------------------------------------------
# WebDAV Server (/stremio/{secret}/dav/ and /stremio/dav/)
# ------------------------------------------------------------------------------

def _v_dav_href(base_prefix, *segs, is_dir=False):
    clean = "/".join(quote(s, safe="-_.~(),'!+;=@") for s in segs if s)
    href = f"{base_prefix}/{clean}" if clean else f"{base_prefix}/"
    if is_dir and not href.endswith("/"):
        href += "/"
    return href

def _v_dav_col_xml(href, name):
    return (
        f"  <D:response><D:href>{href}</D:href><D:propstat><D:prop>"
        f"<D:resourcetype><D:collection/></D:resourcetype>"
        f"<D:displayname>{_html.escape(name)}</D:displayname>"
        f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
    )

def _v_dav_file_xml(href, fname, item, mtime_ts: int = 0):
    sz = int(item.get("sizeBytes") or item.get("size_bytes") or 0)
    mime = item.get("mimeType") or item.get("mime") or "video/x-matroska"
    etag_id = item.get("id") or hashlib.md5(fname.encode("utf-8")).hexdigest()[:12]
    lm_xml = f"<D:getlastmodified>{_v_http_date(int(mtime_ts), usegmt=True)}</D:getlastmodified>" if mtime_ts else ""
    return (
        f"  <D:response><D:href>{href}</D:href><D:propstat><D:prop>"
        f"<D:resourcetype/><D:displayname>{_html.escape(fname)}</D:displayname>"
        f"<D:getcontentlength>{sz}</D:getcontentlength>"
        f"<D:getcontenttype>{mime}</D:getcontenttype>"
        f"<D:getetag>&quot;{etag_id}-{sz}&quot;</D:getetag>"
        f"{lm_xml}"
        f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
    )


def _v_dav_clean_label(name: str) -> str:
    s = _v_decode_percent(name or "")
    s = re.sub(r"\s*:\s*", " - ", s)
    return re.sub(r"\s+", " ", re.sub(r'[/\\?%*|"<>]', "_", s)).strip() or "Untitled"


_V_DAV_REGION_LABELS = {
    "auto_telugu": "Telugu", "auto_tamil": "Tamil", "auto_malayalam": "Malayalam",
    "auto_kannada": "Kannada", "auto_south_indian": "South Indian",
    "auto_bollywood": "Bollywood", "auto_hollywood": "Hollywood",
    "auto_kdrama": "K-Drama", "auto_cdrama": "C-Drama",
    "auto_jdrama": "J-Drama", "auto_thai_drama": "Thai Drama",
}


def _v_build_dav_catalog_index():
    """
    Builds a compact, version-cached flat-movie + 2-level-series WebDAV index (~2 MB RAM for 5.6k videos).
    Automatically invalidates whenever SQLite _video_ver, GDrive enabled, HTTP Index ver, or IMDb Popular ver changes.
    """
    store = _video_store()
    gd_cfg = (globals().get("GDRIVE_STATE") or {}).get("config") or {}
    gd_en = bool(gd_cfg.get("enabled", True))
    hi_cfg = (globals().get("HTTP_INDEX_STATE") or {}).get("config") or {}
    hi_en = bool(hi_cfg.get("enabled", False) and (hi_cfg.get("sources") or []))
    hi_ver = (globals().get("_HI_CACHE_VER") or [0])[0]
    ck = (store._video_ver, gd_en, hi_en, hi_ver, _V_IMDB_LISTS["ver"])
    hit = _V_DAV_INDEX_CACHE.get("idx")
    if hit and hit["ck"] == ck:
        return hit

    pop_m = _V_IMDB_LISTS.get("popular_movie") or {}
    pop_s = _V_IMDB_LISTS.get("popular_series") or {}
    top_m = _V_IMDB_LISTS.get("top_movie") or {}
    top_s = _V_IMDB_LISTS.get("top_series") or {}
    cur_year = _v_dt.now(_v_tz.utc).year

    # Group sidecar subtitles by (canonical_id, season, episode)
    subs_by_key = {}
    for raw_sj in store.iter_raw_json("video_subtitles", batch_size=1000):
        try:
            sd = json.loads(raw_sj)
        except Exception:
            continue
        cid_k = str(sd.get("canonical_id") or "").lower()
        if not cid_k:
            continue
        sk = (cid_k, int(sd.get("season") or 0), int(sd.get("episode") or 0))
        subs_by_key.setdefault(sk, []).append(sd)

    tree = {}         # tuple(lower_segs) -> {"name": str, "dirs": OrderedDict[low, disp], "files": list[dict], "nfo": item_or_None}
    fname_to_id = {}  # flat_fname_lower -> item_id
    sub_to_id = {}    # sub_fname_lower -> sub_id
    used_fnames = set()

    def _ensure_dir(path_tuple: tuple):
        low_t = tuple(s.lower() for s in path_tuple)
        node = tree.get(low_t)
        if node is None:
            node = {"name": path_tuple[-1] if path_tuple else "DestinyCinema", "dirs": {}, "files": [], "file_seen": set(), "nfo": None}
            tree[low_t] = node
            if path_tuple:
                parent = _ensure_dir(path_tuple[:-1])
                parent["dirs"][low_t[-1]] = path_tuple[-1]
        return node

    def _add_file(dir_tuple: tuple, f_entry: dict, mtime_override: int = 0):
        node = _ensure_dir(dir_tuple)
        fl = f_entry["fname"].lower()
        if fl not in node["file_seen"]:
            node["file_seen"].add(fl)
            slim = {
                "id": f_entry["id"],
                "fname": f_entry["fname"],
                "sizeBytes": f_entry["sizeBytes"],
                "mimeType": f_entry["mimeType"],
            }
            node["files"].append((slim, mtime_override or f_entry["added_at"]))

    def _add_series_show(root_tuple: tuple, rec: dict, mtime_override: int = 0):
        show_tuple = root_tuple + (rec["title_dir"],)
        s_node = _ensure_dir(show_tuple)
        if s_node["nfo"] is None and rec["matched"]:
            s_node["nfo"] = rec["item"]
        _add_file(show_tuple + (rec["season_dir"],), rec, mtime_override=mtime_override)
        for sub_e in rec["subs"]:
            _add_file(show_tuple + (rec["season_dir"],), sub_e, mtime_override=mtime_override)

    def _add_movie_flat(dir_tuple: tuple, rec: dict, mtime_override: int = 0):
        _add_file(dir_tuple, rec, mtime_override=mtime_override)
        for sub_e in rec["subs"]:
            _add_file(dir_tuple, sub_e, mtime_override=mtime_override)

    _ensure_dir(())
    all_recs = []

    for item in store.iter_video_items(batch_size=1000):
        prov = str(item.get("provider") or "telegram").lower()
        is_gd = (prov == "gdrive")
        if is_gd and not gd_en:
            continue
        iid = str(item["id"])
        mtype = str(item.get("media_type") or "movie").lower()
        is_ani_mov = bool(item.get("is_anime_movie"))
        is_asian_mov = bool(item.get("is_asian_movie"))
        is_mov = (mtype == "movie") or is_ani_mov or is_asian_mov

        title = _v_dav_clean_label(item.get("title") or item.get("clean_title") or "Untitled")
        yr = int(item.get("year") or 0)
        title_dir = f"{title} ({yr})" if yr else title
        raw_fn = str(item.get("fileName") or f"{iid}.mkv")
        ext = raw_fn.rsplit(".", 1)[-1].lower() if "." in raw_fn else "mkv"
        if ext not in VIDEO_FILE_EXTS:
            ext = "mkv"

        res = str(item.get("resolution") or "").strip()
        hdr = str(item.get("hdr") or "").strip()
        rip = str(item.get("rip") or "").strip()
        tech = " ".join(x for x in [res if res and res != "SD" else "", hdr, rip] if x)
        prov_tag = "GDrive" if is_gd else "TG"

        s_num = int(item.get("season") or 1) if not is_mov else 0
        e1 = int(item.get("episode") or 1) if not is_mov else 0
        e2 = int(item.get("episode_end") or 0) if not is_mov else 0

        if is_mov:
            seg = int(item.get("segment_part") or 0)
            part_s = f" - Part {seg}" if seg else ""
            stem = f"{title_dir}{part_s} - {tech} [{prov_tag}]" if tech else f"{title_dir}{part_s} [{prov_tag}]"
        else:
            se_s = f"S{s_num:02d}E{e1:02d}-E{e2:02d}" if (e2 and e2 > e1) else f"S{s_num:02d}E{e1:02d}"
            stem = f"{title_dir} - {se_s} - {tech} [{prov_tag}]" if tech else f"{title_dir} - {se_s} [{prov_tag}]"

        flat_name = f"{stem}.{ext}"
        if flat_name.lower() in used_fnames:
            sz_tag = _v_pretty_size(int(item.get("sizeBytes") or 0)).replace(" ", "")
            cand = f"{stem} ({sz_tag}).{ext}"
            flat_name = cand if cand.lower() not in used_fnames else f"{stem} ({iid[-4:]}).{ext}"
        used_fnames.add(flat_name.lower())
        fname_to_id[flat_name.lower()] = iid

        # Attach matching sidecar subtitles using the exact video stem so Infuse auto-loads them
        cid_l = str(item.get("canonical_id") or "").lower()
        base_stem = flat_name.rsplit(".", 1)[0]
        sub_entries = []
        for idx_s, sd in enumerate(subs_by_key.get((cid_l, s_num, e1)) or []):
            lcode = str(sd.get("lang_code") or "und").lower()
            sext = str(sd.get("ext") or ".srt").lower()
            sname = f"{base_stem}.{lcode}{sext}" if idx_s == 0 else f"{base_stem}.{lcode}.{idx_s + 1}{sext}"
            if sname.lower() not in sub_to_id:
                sub_to_id[sname.lower()] = str(sd["id"])
                sub_entries.append({
                    "is_sub": True, "id": str(sd["id"]), "fname": sname,
                    "sizeBytes": 16384, "mimeType": "text/vtt" if sext == ".vtt" else "text/plain",
                    "added_at": int(sd.get("added_at") or item.get("added_at") or 0),
                })

        try:
            rating_f = float(item.get("rating") or 0.0)
        except Exception:
            rating_f = 0.0

        rec = {
            "is_sub": False, "id": iid, "fname": flat_name,
            "sizeBytes": int(item.get("sizeBytes") or 0),
            "mimeType": item.get("mimeType") or VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska"),
            "added_at": int(item.get("added_at") or item.get("msg_id") or 0),
            "mtype": mtype, "is_mov": is_mov, "is_ani_mov": is_ani_mov, "is_gd": is_gd,
            "title_dir": title_dir, "season_dir": f"Season {s_num:02d}" if not is_mov else "",
            "src_dir": _v_dav_clean_label(item.get("sourceFolder") or ("GDrive" if is_gd else "Telegram")),
            "imdb_id": str(item.get("imdb_id") or "").lower(),
            "year": yr, "rating": rating_f, "res": res, "hdr": hdr,
            "genres": [g for g in (item.get("genres") or []) if g],
            "network": str(item.get("network") or "").strip(),
            "tags": _v_item_auto_tags(item),
            "matched": bool(item.get("matched")),
            "item": item, "subs": sub_entries,
        }
        all_recs.append(rec)

        # 1. Global + Provider-Specific Primary Views
        prov_root = ("03 - GDrive",) if is_gd else ("02 - Telegram",)
        by_src_dir = prov_root + ("06 - By Account" if is_gd else "06 - By Channel", rec["src_dir"])

        if is_mov:
            cat_sub = "04 - Anime Movies" if is_ani_mov else ("05 - Asian Movies" if is_asian_mov else "01 - Movies")
            _add_movie_flat(("01 - Global", cat_sub), rec)
            _add_movie_flat(prov_root + (cat_sub,), rec)
            _add_movie_flat(by_src_dir, rec)
            if res == "2160p" or bool(hdr):
                _add_movie_flat(("01 - Global", "10 - 4K UHD & HDR"), rec)
        else:
            cat_sub = "03 - Anime" if mtype == "anime" else ("05 - Asian Dramas" if mtype == "asian_drama" else "02 - Series")
            _add_series_show(("01 - Global", cat_sub), rec)
            _add_series_show(prov_root + (cat_sub,), rec)
            _add_series_show(by_src_dir, rec)

        # 2. Smart IMDb Popular (uses synthetic descending mtime so Infuse 'Sort by Date' = exact IMDb rank)
        now_ts = int(time.time())
        if is_mov and rec["imdb_id"] in pop_m:
            rank_ts = now_ts - int(pop_m[rec["imdb_id"]]) * 60
            _add_movie_flat(("01 - Global", "06 - Popular on IMDb", "01 - Movies"), rec, mtime_override=rank_ts)
        elif not is_mov and rec["imdb_id"] in pop_s:
            rank_ts = now_ts - int(pop_s[rec["imdb_id"]]) * 60
            _add_series_show(("01 - Global", "06 - Popular on IMDb", "02 - Series"), rec, mtime_override=rank_ts)

        # 3. Top Rated IMDb (7.5+ or in Cinemeta imdbRating)
        if is_mov and (rating_f >= 7.5 or rec["imdb_id"] in top_m):
            rate_ts = now_ts - max(0, int((10.0 - rating_f) * 3600))
            _add_movie_flat(("01 - Global", "07 - Top Rated IMDb", "01 - Movies"), rec, mtime_override=rate_ts)
        elif not is_mov and (rating_f >= 7.5 or rec["imdb_id"] in top_s):
            rate_ts = now_ts - max(0, int((10.0 - rating_f) * 3600))
            _add_series_show(("01 - Global", "07 - Top Rated IMDb", "02 - Series"), rec, mtime_override=rate_ts)

        # 4. Latest Releases (current & previous year)
        if yr >= cur_year - 1:
            if is_mov:
                _add_movie_flat(("01 - Global", "08 - Latest Releases", "01 - Movies"), rec)
            else:
                _add_series_show(("01 - Global", "08 - Latest Releases", "02 - Series"), rec)

        # 5. Languages & Regions, Genres, OTT Networks (movies flat + series folders directly inside)
        for tkey, rlabel in _V_DAV_REGION_LABELS.items():
            if tkey in rec["tags"]:
                if is_mov:
                    _add_movie_flat(("01 - Global", "11 - Languages & Regions", rlabel), rec)
                else:
                    _add_series_show(("01 - Global", "11 - Languages & Regions", rlabel), rec)

        for g in rec["genres"][:3]:
            g_clean = _v_dav_clean_label(g)
            if is_mov:
                _add_movie_flat(("01 - Global", "12 - Genres", g_clean), rec)
            else:
                _add_series_show(("01 - Global", "12 - Genres", g_clean), rec)

        if rec["network"]:
            n_clean = _v_dav_clean_label(rec["network"])
            if is_mov:
                _add_movie_flat(("01 - Global", "13 - OTT Networks", n_clean), rec)
            else:
                _add_series_show(("01 - Global", "13 - OTT Networks", n_clean), rec)

    # 6. Recently Added (flat latest 150 items across TG + GDrive)
    for rec in sorted(all_recs, key=lambda r: r["added_at"], reverse=True)[:150]:
        _add_file(("01 - Global", "09 - Recently Added"), rec, mtime_override=rec["added_at"])

    # 7. Merge loose HTTP Index movies flat into 01 - Global/01 - Movies & advertise 04 - HTTP Index
    if hi_en and "http_index_dav_loose_movies" in globals():
        _ensure_dir(("04 - HTTP Index",))
        for hrec in http_index_dav_loose_movies():
            hf = {
                "is_sub": False, "is_http": True, "id": f"hi_{hashlib.md5(hrec['url'].encode()).hexdigest()[:10]}",
                "fname": hrec["display_name"], "sizeBytes": hrec["size_bytes"],
                "mimeType": hrec["mime"], "added_at": int(time.time()),
            }
            _add_file(("01 - Global", "01 - Movies"), hf)
            if hrec.get("resolution") == "2160p" or hrec.get("hdr"):
                _add_file(("01 - Global", "10 - 4K UHD & HDR"), hf)

    # Strip temporary file_seen sets to keep RAM minimal
    for node in tree.values():
        node.pop("file_seen", None)

    built = {"ck": ck, "tree": tree, "fname_to_id": fname_to_id, "sub_to_id": sub_to_id}
    _V_DAV_INDEX_CACHE["idx"] = built
    return built


async def _v_webdav_handler(request):
    method = request.method.upper()
    if method == "OPTIONS":
        return web.Response(status=200, headers=_v_cors_headers({"DAV": "1, 2", "MS-Author-Via": "DAV", "Allow": "OPTIONS, GET, HEAD, PROPFIND"}))
    if _video_is_rate_limited(request):
        return web.Response(status=429, text="Too Many Requests", headers=_v_cors_headers({"Retry-After": "60"}))
    if not _video_check_webdav_auth(request):
        _video_note_auth_result(request, False)
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers({"WWW-Authenticate": 'Basic realm="DestinyStremio WebDAV"'}))
    _video_note_auth_result(request, True)

    _v_ensure_imdb_lists_bg()
    secret = request.match_info.get("secret", "")
    base_prefix = f"/stremio/{secret}/dav" if secret else "/stremio/dav"
    subpath = unquote(request.match_info.get("subpath", "")).strip("/")
    segs_lower = [s.strip().lower() for s in subpath.split("/") if s] if subpath else []
    depth = request.headers.get("Depth", "1")

    # 1. Delegate /stremio/dav/04 - HTTP Index/... to the lazy HTTP Index WebDAV adapter (0% VPS BW)
    if segs_lower and segs_lower[0] == "04 - http index" and "http_index_dav_list_dir" in globals():
        rel_hi = segs_lower[1:]
        if method == "PROPFIND":
            ctuple, cdirs, cfiles = await http_index_dav_list_dir(rel_hi)
            if ctuple is None:
                # Could be a PROPFIND on a single HTTP file
                if rel_hi and "http_index_dav_handle_file" in globals():
                    f_rec = _HI_DAV_FILE_CACHE.get(rel_hi[-1]) if "_HI_DAV_FILE_CACHE" in globals() else None
                    if f_rec:
                        xml_s = (
                            '<?xml version="1.0" encoding="utf-8" ?>\n<D:multistatus xmlns:D="DAV:">\n'
                            + _v_dav_file_xml(_v_dav_href(base_prefix, *subpath.split("/")), f_rec["display_name"], f_rec)
                            + "</D:multistatus>"
                        )
                        resp = web.Response(status=207, text=xml_s, content_type="application/xml", charset="utf-8", headers=_v_cors_headers({"DAV": "1, 2"}))
                        resp.enable_compression()
                        return resp
                return web.Response(status=404, text="Not found", headers=_v_cors_headers())
            full_t = ("04 - HTTP Index",) + ctuple
            parts = [
                '<?xml version="1.0" encoding="utf-8" ?>\n<D:multistatus xmlns:D="DAV:">\n',
                _v_dav_col_xml(_v_dav_href(base_prefix, *full_t, is_dir=True), full_t[-1]),
            ]
            if depth != "0":
                for dname in sorted(cdirs or [], key=str.lower):
                    parts.append(_v_dav_col_xml(_v_dav_href(base_prefix, *full_t, dname, is_dir=True), dname))
                for frec in sorted(cfiles or [], key=lambda x: x["display_name"].lower()):
                    parts.append(_v_dav_file_xml(_v_dav_href(base_prefix, *full_t, frec["display_name"]), frec["display_name"], frec))
            parts.append("</D:multistatus>")
            resp = web.Response(status=207, text="".join(parts), content_type="application/xml", charset="utf-8", headers=_v_cors_headers({"DAV": "1, 2"}))
            resp.enable_compression()
            return resp
        if method in ("GET", "HEAD"):
            if not rel_hi:
                return web.Response(status=200, text="" if method == "HEAD" else "HTTP Index WebDAV active.", headers=_v_cors_headers())
            res_hi = await http_index_dav_handle_file(rel_hi, request)
            if res_hi is not None:
                return res_hi
            return web.Response(status=404, text="File not found", headers=_v_cors_headers())

    # 2. Unified Global + Telegram + GDrive Flat-Movie Catalog Tree
    dav_idx = await asyncio.to_thread(_v_build_dav_catalog_index)
    tree = dav_idx["tree"]

    if method == "PROPFIND":
        def _build_xml():
            is_inf = (depth.lower() == "infinity" and len(segs_lower) >= 2)
            parts = ['<?xml version="1.0" encoding="utf-8" ?>\n<D:multistatus xmlns:D="DAV:">\n']
            low_key = tuple(segs_lower)

            def _resolve_canonical_tuple(lk: tuple):
                cur = ()
                out_t = []
                for s in lk:
                    nd = tree.get(cur)
                    if not nd or s not in nd["dirs"]:
                        return None
                    out_t.append(nd["dirs"][s])
                    cur = cur + (s,)
                return tuple(out_t)

            def _emit_node(lk: tuple, canon_t: tuple, recursive: bool):
                nd = tree.get(lk)
                if not nd:
                    return
                if nd["nfo"] is not None:
                    nfo_b = _v_build_nfo_bytes(nd["nfo"])
                    parts.append(
                        f"  <D:response><D:href>{_v_dav_href(base_prefix, *canon_t, 'tvshow.nfo')}</D:href><D:propstat><D:prop>"
                        f"<D:resourcetype/><D:displayname>tvshow.nfo</D:displayname>"
                        f"<D:getcontentlength>{len(nfo_b)}</D:getcontentlength>"
                        f"<D:getcontenttype>text/xml; charset=utf-8</D:getcontenttype>"
                        f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
                    )
                for dl, ddisp in sorted(nd["dirs"].items(), key=lambda kv: kv[0]):
                    nxt_t = canon_t + (ddisp,)
                    parts.append(_v_dav_col_xml(_v_dav_href(base_prefix, *nxt_t, is_dir=True), ddisp))
                    if recursive and dl != "04 - http index":
                        _emit_node(lk + (dl,), nxt_t, True)
                is_ordered_view = (len(lk) >= 2 and lk[1] in ("06 - popular on imdb", "07 - top rated imdb", "09 - recently added"))
                files_sorted = (
                    sorted(nd["files"], key=lambda x: -int(x[1] or 0))
                    if is_ordered_view
                    else sorted(nd["files"], key=lambda x: x[0]["fname"].lower())
                )
                for f_entry, mtime_ts in files_sorted:
                    parts.append(_v_dav_file_xml(_v_dav_href(base_prefix, *canon_t, f_entry["fname"]), f_entry["fname"], f_entry, mtime_ts=mtime_ts))

            if low_key in tree:
                canon_t = _resolve_canonical_tuple(low_key) if low_key else ()
                parts.append(_v_dav_col_xml(_v_dav_href(base_prefix, *canon_t, is_dir=True), canon_t[-1] if canon_t else "DestinyCinema Library"))
                if depth != "0":
                    _emit_node(low_key, canon_t, is_inf)
                parts.append("</D:multistatus>")
                return 207, "".join(parts)

            # Single-file PROPFIND lookup
            if low_key:
                parent_k, fn_l = low_key[:-1], low_key[-1]
                p_node = tree.get(parent_k)
                if p_node:
                    canon_p = _resolve_canonical_tuple(parent_k) if parent_k else ()
                    if fn_l == "tvshow.nfo" and p_node["nfo"] is not None:
                        nfo_b = _v_build_nfo_bytes(p_node["nfo"])
                        parts.append(
                            f"  <D:response><D:href>{_v_dav_href(base_prefix, *canon_p, 'tvshow.nfo')}</D:href><D:propstat><D:prop>"
                            f"<D:resourcetype/><D:displayname>tvshow.nfo</D:displayname>"
                            f"<D:getcontentlength>{len(nfo_b)}</D:getcontentlength>"
                            f"<D:getcontenttype>text/xml; charset=utf-8</D:getcontenttype>"
                            f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
                        )
                        parts.append("</D:multistatus>")
                        return 207, "".join(parts)
                    for f_entry, mtime_ts in p_node["files"]:
                        if f_entry["fname"].lower() == fn_l:
                            parts.append(_v_dav_file_xml(_v_dav_href(base_prefix, *canon_p, f_entry["fname"]), f_entry["fname"], f_entry, mtime_ts=mtime_ts))
                            parts.append("</D:multistatus>")
                            return 207, "".join(parts)
            return 404, "Not found"

        status_code, xml_body = await asyncio.to_thread(_build_xml)
        if status_code == 404:
            return web.Response(status=404, text=xml_body, headers=_v_cors_headers())
        resp = web.Response(status=207, text=xml_body, content_type="application/xml", charset="utf-8", headers=_v_cors_headers({"DAV": "1, 2"}))
        resp.enable_compression()
        return resp

    if method in ("GET", "HEAD"):
        if not segs_lower:
            tot = (await asyncio.to_thread(_video_store().count_video))[0]
            return web.Response(status=200, text="" if method == "HEAD" else f"DestinyCinema WebDAV active ({tot} videos).", headers=_v_cors_headers())

        fn_l = segs_lower[-1]
        # 1. tvshow.nfo inside a series folder
        if fn_l == "tvshow.nfo":
            p_node = tree.get(tuple(segs_lower[:-1]))
            if p_node and p_node["nfo"] is not None:
                nfo_b = _v_build_nfo_bytes(p_node["nfo"])
                return web.Response(
                    body=b"" if method == "HEAD" else nfo_b,
                    headers=_v_cors_headers({"Content-Type": "text/xml; charset=utf-8", "Content-Length": str(len(nfo_b))}),
                )

        # 2. Sidecar subtitle (.srt / .vtt / .ass)
        sid = dav_idx["sub_to_id"].get(fn_l)
        if sid:
            sub, raw_b, st = await _v_fetch_subtitle_bytes(sid)
            if st != 200:
                return web.Response(status=st, text="Subtitle unavailable", headers=_v_cors_headers())
            ext = (sub.get("ext") or ".srt").lower()
            ctype = "text/vtt; charset=utf-8" if ext == ".vtt" else "text/plain; charset=utf-8"
            return web.Response(
                body=b"" if method == "HEAD" else raw_b,
                headers=_v_cors_headers({"Content-Type": ctype, "Content-Length": str(len(raw_b)), "Cache-Control": "public, max-age=86400"}),
            )

        # 3. Video item (TG / GDrive) — O(1) lookup, fallback to legacy SQLite path
        iid = dav_idx["fname_to_id"].get(fn_l)
        if not iid:
            iid = await asyncio.to_thread(_video_store().video_dav_resolve_item_id, segs_lower)
        if iid:
            return await _v_stream_video(iid, request)

        # 4. Loose HTTP Index movie inside 01 - Global
        if "http_index_dav_handle_file" in globals():
            res_hi = await http_index_dav_handle_file([fn_l], request)
            if res_hi is not None:
                return res_hi

        return web.Response(status=404, text="File not found", headers=_v_cors_headers())

    return web.Response(status=405, text="Method Not Allowed", headers=_v_cors_headers({"Allow": "OPTIONS, GET, HEAD, PROPFIND"}))

def _v_build_nfo_bytes(item: dict) -> bytes:
    is_mov = (item.get("media_type") == "movie") or bool(item.get("is_anime_movie")) or bool(item.get("is_asian_movie"))
    tag = "movie" if is_mov else "tvshow"
    lines = ['<?xml version="1.0" encoding="UTF-8" standalone="yes"?>', f"<{tag}>"]
    lines.append(f"  <title>{_html.escape(str(item.get('title') or item.get('clean_title') or 'Untitled'))}</title>")
    if item.get("year"):
        lines.append(f"  <year>{int(item['year'])}</year>")
    if item.get("description"):
        lines.append(f"  <plot>{_html.escape(str(item['description']))}</plot>")
    if item.get("rating"):
        lines.append(f"  <rating>{_html.escape(str(item['rating']))}</rating>")
    if item.get("imdb_id"):
        lines.append(f"  <uniqueid type=\"imdb\" default=\"true\">{_html.escape(str(item['imdb_id']))}</uniqueid>")
    if item.get("tmdb_id"):
        lines.append(f"  <uniqueid type=\"tmdb\">{int(item['tmdb_id'])}</uniqueid>")
    for g in (item.get("genres") or []):
        lines.append(f"  <genre>{_html.escape(str(g))}</genre>")
    lines.append(f"</{tag}>")
    return "\n".join(lines).encode("utf-8")


# ------------------------------------------------------------------------------
# Dashboard Authenticated Admin APIs (/api/video/*)
# ------------------------------------------------------------------------------

async def _v_read_json(request):
    cached = request.get("json_payload")
    if isinstance(cached, dict) and cached:
        return cached
    try:
        raw_body = await request.read()
        if raw_body:
            parsed = json.loads(raw_body.decode("utf-8"))
            if isinstance(parsed, dict):
                return parsed
    except Exception:
        pass
    return {}


async def _api_video_get_config(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    cfg = VIDEO_STATE.get("config") or {}
    if not cfg.get("url_secret"):
        cfg["url_secret"] = secrets.token_hex(6)
        VIDEO_STATE["config"] = cfg
    cfg.setdefault("sources", [])
    store = _video_store(uid)

    def _read_video_stats():
        vs = store.video_dashboard_stats()
        sc = store.count_video_subtitles()
        src_counts = {s["key"]: store.count_video(s["key"]) for s in cfg["sources"]} if vs["total"] > 0 else {}
        _, log_counts = store.list_scan_logs("video", limit=1)
        return vs, sc, src_counts, log_counts

    vstats, sub_cnt, src_counts, scan_log_counts = await asyncio.to_thread(_read_video_stats)
    for s in cfg["sources"]:
        if s["key"] in src_counts:
            s["indexed_count"], s["matched_count"], s["unmatched_count"] = src_counts[s["key"]]
    base = _video_base_url(request)
    root = _video_root_url(request)
    has_auth = _video_has_custom_login(cfg)
    owner_id = int(cfg.get("owner_user_id") or uid)
    manifest_url = f"{base}/manifest.json"
    stremio_install_url = re.sub(r"^https?://", "stremio://", manifest_url)

    return web.json_response({
        "status": "success",
        "enabled": bool(cfg.get("enabled", False)),
        "url_secret": cfg.get("url_secret", ""),
        "public_url": cfg.get("public_url", ""),
        "auth_username": cfg.get("auth_username", ""),
        "auth_password_set": bool((cfg.get("auth_password") or "").strip()),
        "auth_enabled": has_auth,
        "addon_name": cfg.get("addon_name") or "Destiny TG",
        "tmdb_api_key_set": bool((cfg.get("tmdb_api_key") or os.environ.get("TMDB_API_KEY") or "").strip()),
        "omdb_api_key_set": bool((cfg.get("omdb_api_key") or os.environ.get("OMDB_API_KEY") or "").strip()),
        "mal_client_id_set": bool((cfg.get("mal_client_id") or "").strip()),
        "cinemeta_enabled": bool(cfg.get("cinemeta_enabled", True)),
        "anilist_enabled": bool(cfg.get("anilist_enabled", True)),
        "kitsu_enabled": bool(cfg.get("kitsu_enabled", True)),
        "jikan_enabled": bool(cfg.get("jikan_enabled", True)),
        "mdl_enabled": bool(cfg.get("mdl_enabled", True)),
        "auto_scan_new": bool(cfg.get("auto_scan_new", False)),
        "stream_formatter": cfg.get("stream_formatter") or "gdrive",
        "auto_catalogs_enabled": bool(cfg.get("auto_catalogs_enabled", True)),
        "subtitles_count": sub_cnt,
        "nuvio_collection_url": f"{base}/nuvio-collection.json",
        "sources": cfg.get("sources", []),
        "ready": VIDEO_STATE["ready"],
        "scanning": VIDEO_STATE["scanning"],
        "active_source_key": VIDEO_STATE["active_source_key"],
        "active_source_title": VIDEO_STATE["active_source_title"],
        "current_item": VIDEO_STATE.get("current_item", ""),
        "flood_wait_sec": max(0, int(VIDEO_STATE.get("flood_wait_until", 0.0) - time.time())),
        "total_videos": vstats["total"],
        "gdrive_count": vstats["gdrive"],
        "movies_count": vstats["movies"],
        "series_count": vstats["series"],
        "anime_count": vstats["anime"],
        "asian_dramas_count": vstats["asian_dramas"],
        "matched_count": vstats["matched"],
        "unmatched_count": vstats["unmatched"],
        "stream_bots_count": len(USER_STREAM_BOTS.get(owner_id, [])),
        "manifest_url": manifest_url,
        "stremio_install_url": stremio_install_url,
        "webdav_url": f"{root}/dav/" if has_auth else f"{base}/dav/",
        "m3u_url": f"{base}/playlist.m3u",
        "scan_log_counts": scan_log_counts,
    })

async def _api_video_save_settings(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    data = await _v_read_json(request)
    cfg = VIDEO_STATE.get("config") or await db.get_video_addon_config()
    VIDEO_STATE["config"] = cfg
    cfg.setdefault("sources", [])

    raw_secret = str(data.get("url_secret", "")).strip()
    if raw_secret and not re.fullmatch(r"[A-Za-z0-9._-]{3,64}", raw_secret):
        return web.json_response({"status": "error", "message": "Secret must be 3-64 URL-safe characters."}, status=400)

    if data.get("clear_auth"):
        cfg.pop("auth_username", None)
        cfg.pop("auth_password", None)
    else:
        raw_user = str(data.get("auth_username", cfg.get("auth_username", ""))).strip()
        raw_pass = str(data.get("auth_password", "")).strip()
        if raw_user and not re.fullmatch(r"[A-Za-z0-9._@-]{2,64}", raw_user):
            return web.json_response(
                {"status": "error", "message": "Username must be 2-64 characters (letters, numbers, ., _, -, @)."},
                status=400,
            )
        if raw_pass and len(raw_pass) < 4:
            return web.json_response(
                {"status": "error", "message": "Media password must be at least 4 characters."},
                status=400,
            )
        if raw_user and not (raw_pass or (cfg.get("auth_password") or "").strip()):
            return web.json_response(
                {"status": "error", "message": "Enter a password to activate WebDAV Username/Password login."},
                status=400,
            )
        if raw_pass and not raw_user:
            return web.json_response(
                {"status": "error", "message": "Enter a username along with your password."},
                status=400,
            )
        if raw_user:
            cfg["auth_username"] = raw_user
        else:
            cfg.pop("auth_username", None)
            cfg.pop("auth_password", None)
        if raw_pass:
            cfg["auth_password"] = raw_pass

    cfg["enabled"] = bool(data.get("enabled", cfg.get("enabled", True)))
    cfg["addon_name"] = str(data.get("addon_name") or cfg.get("addon_name") or "Destiny TG").strip()[:32] or "Destiny TG"
    cfg["url_secret"] = raw_secret or cfg.get("url_secret") or secrets.token_hex(6)
    cfg["public_url"] = str(data.get("public_url", "")).strip().rstrip("/")
    cfg["auto_scan_new"] = bool(data.get("auto_scan_new", False))
    if not cfg["auto_scan_new"]:
        _v_cancel_live_queue()
    cfg["cinemeta_enabled"] = bool(data.get("cinemeta_enabled", True))
    cfg["anilist_enabled"] = bool(data.get("anilist_enabled", True))
    cfg["kitsu_enabled"] = bool(data.get("kitsu_enabled", True))
    cfg["jikan_enabled"] = bool(data.get("jikan_enabled", True))
    cfg["mdl_enabled"] = bool(data.get("mdl_enabled", True))
    preset = str(data.get("stream_formatter") or cfg.get("stream_formatter") or "gdrive").strip().lower()
    if preset not in ("gdrive", "lightgdrive", "minimalistic", "prism", "torrentio", "torbox"):
        preset = "gdrive"
    cfg["stream_formatter"] = preset
    cfg["auto_catalogs_enabled"] = bool(data.get("auto_catalogs_enabled", True))

    for field, clear_flag in (
        ("tmdb_api_key", "clear_tmdb_key"),
        ("omdb_api_key", "clear_omdb_key"),
        ("mal_client_id", "clear_mal_client_id"),
    ):
        if data.get(clear_flag):
            cfg.pop(field, None)
        elif field in data and str(data.get(field) or "").strip():
            cfg[field] = str(data[field]).strip()
    cfg["owner_user_id"] = int(uid)

    other_sec = await db.resolve_user_by_addon_token("stremio", cfg["url_secret"])
    if other_sec and other_sec != uid:
        return web.json_response({"status": "error", "message": "That URL secret is already in use by another user."}, status=409)
    if cfg.get("auth_username"):
        other_u = await db.resolve_user_by_addon_auth_user("stremio", cfg["auth_username"])
        if other_u and other_u != uid:
            return web.json_response({"status": "error", "message": "That WebDAV username is already taken."}, status=409)

    await _video_save_config_safe(cfg)
    register_tenant_route_keys("stremio", uid, cfg.get("url_secret", ""), cfg.get("auth_username", ""))
    VIDEO_STATE["owner_user_id"] = int(uid)
    VIDEO_STATE["ready"] = bool(cfg["enabled"])

    if cfg["enabled"]:
        await _video_ensure_sqlite_hydrated(int(uid), cfg)
        _v_refresh_source_chat_set()
        await _v_bind_listeners()
    else:
        _v_cancel_live_queue()
        if VIDEO_STATE["scanning"]:
            await stop_video_scan()
        _v_refresh_source_chat_set()
        VIDEO_FAST_START_CACHE.clear()
        VIDEO_HEAD_CACHE.clear()
        VIDEO_TAIL_CACHE.clear()
        VIDEO_SUB_BYTES_CACHE.clear()

    return web.json_response({"status": "success", "message": "Cinema / Stremio settings saved!"})


async def _v_resolve_source(raw_input: str):
    parse_fn = globals().get("_music_parse_source_input")
    if callable(parse_fn):
        chat_ref, topic_id = parse_fn(raw_input)
    else:
        t = str(raw_input or "").strip()
        chat_ref, topic_id = (int(t) if t.lstrip("-").isdigit() else t), None
    if chat_ref is None:
        return None, "Invalid channel/group/topic format."

    uclient = await _v_get_history_client()
    client = uclient or app
    cid, peer_kind = await resolve_and_cache_peer(client, chat_ref)
    title, chat_type = None, "chat"

    async def _try_get_chat(c_obj, target_id):
        ch = await c_obj.get_chat(target_id)
        return ch.id, (ch.title or getattr(ch, "first_name", None) or str(ch.id)), str(getattr(ch, "type", "chat")).replace("ChatType.", "").lower()

    try:
        cid, title, chat_type = await _try_get_chat(client, cid)
    except Exception:
        candidates = [cid]
        if isinstance(cid, int) and cid > 0 and peer_kind not in ("user", "bot"):
            candidates.append(int(f"-100{cid}"))
        warm_fn = globals().get("_music_warm_peer_from_dialogs")
        if uclient and callable(warm_fn):
            for cand in candidates:
                if isinstance(cand, int):
                    ft, fct = await warm_fn(uclient, cand)
                    if ft:
                        cid, title, chat_type = cand, ft, fct
                        try:
                            cid, title, chat_type = await _try_get_chat(uclient, cand)
                        except Exception:
                            pass
                        break
        if not title:
            owner_id = int(VIDEO_STATE.get("owner_user_id") or 0)
            for bot_c in [app] + list(USER_STREAM_BOTS.get(owner_id, [])):
                for cand in candidates:
                    try:
                        cid, title, chat_type = await _try_get_chat(bot_c, cand)
                        break
                    except Exception:
                        continue
                if title:
                    break

    if not title or not isinstance(cid, int):
        return None, f"Could not resolve '{raw_input}'. Make sure your Telegram session is connected and a member of that channel/group."

    if topic_id is not None:
        try:
            topic_suffix = await get_topic_title(client, cid, topic_id)
            if topic_suffix:
                title += topic_suffix
        except Exception:
            title += f" (Topic {topic_id})"

    return {
        "key": _v_make_source_key(cid, topic_id),
        "chat_id": int(cid),
        "topic_id": int(topic_id) if topic_id is not None else None,
        "title": title,
        "chat_type": chat_type,
        "raw_input": str(raw_input).strip(),
        "enabled": True,
        "resume_offset_id": 0,
        "highest_msg_id": 0,
        "completed": False,
        "scanned_count": 0,
        "indexed_count": 0,
        "matched_count": 0,
        "unmatched_count": 0,
        "skipped_non_video": 0,
        "skipped_existing": 0,
        "error_count": 0,
        "status": "idle",
        "last_error": "",
    }, None


async def _api_video_add_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    data = await _v_read_json(request)
    raw_input = str(data.get("source", "")).strip()
    category = str(data.get("category", "auto")).strip().lower()
    if category not in ("auto", "movie", "series", "anime", "asian_drama"):
        category = "auto"
    if not raw_input:
        return web.json_response({"status": "error", "message": "Enter a channel, group, topic (-100.../42), or link."}, status=400)

    VIDEO_STATE["owner_user_id"] = int(uid)
    cfg = VIDEO_STATE.get("config") or await db.get_video_addon_config()
    VIDEO_STATE["config"] = cfg
    cfg.setdefault("sources", [])

    raw_items = [x.strip() for x in re.split(r"[\n,]+", raw_input) if x.strip()]
    added, errors = [], []
    existing_keys = {s["key"] for s in cfg["sources"]}

    for item in raw_items:
        src, err = await _v_resolve_source(item)
        if err:
            errors.append(err)
            continue
        if src["key"] in existing_keys:
            errors.append(f"Already added: {src['title']}")
            continue
        src["category"] = category
        src["matched_count"] = 0
        src["unmatched_count"] = 0
        src["skipped_non_video"] = 0
        cfg["sources"].append(src)
        existing_keys.add(src["key"])
        added.append(src["title"])

    if added:
        cfg["owner_user_id"] = int(uid)
        await _video_save_config_safe(cfg)
        _v_refresh_source_chat_set()
        if cfg.get("enabled"):
            await _v_bind_listeners()

    if not added and errors:
        return web.json_response({"status": "error", "message": "; ".join(errors)}, status=400)
    msg = f"Added {len(added)} source(s) [{category.upper()}]: {', '.join(added)}"
    if errors:
        msg += f" | Skipped: {'; '.join(errors)}"
    return web.json_response({"status": "success", "message": msg, "sources": cfg["sources"]})


async def _api_video_remove_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    data = await _v_read_json(request)
    key = str(data.get("key", "")).strip()
    delete_items = bool(data.get("delete_items", True))

    _v_cancel_live_queue(source_key=key or None)
    if VIDEO_STATE.get("scanning") and (not key or VIDEO_STATE.get("active_source_key") == key):
        await stop_video_scan(target_source_key=key or None)

    cfg = VIDEO_STATE.get("config") or await db.get_video_addon_config()
    VIDEO_STATE["config"] = cfg
    cfg["sources"] = [s for s in cfg.get("sources", []) if s.get("key") != key]
    await _video_save_config_safe(cfg)
    _v_refresh_source_chat_set()

    if delete_items and key:
        VIDEO_FAST_START_CACHE.clear()
        VIDEO_HEAD_CACHE.clear()
        VIDEO_TAIL_CACHE.clear()
        VIDEO_SUB_BYTES_CACHE.clear()
        await db.delete_video_items_by_source(key)
        await db.delete_video_subtitles_by_source(key)
        await asyncio.to_thread(_video_store(uid).clear_scan_logs, "video", key)

    return web.json_response({"status": "success", "message": f"Source removed ({key})."})


async def _api_video_scan_control(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    data = await _v_read_json(request)
    action = str(data.get("action") or "resume").strip().lower()
    source_key = data.get("source_key") or None
    VIDEO_STATE["owner_user_id"] = int(uid)

    if action == "stop":
        return web.json_response(await stop_video_scan(target_source_key=source_key))
    if action == "remeta":
        res = await _video_re_enrich_unmatched()
        return web.json_response(res, status=200 if res.get("status") != "error" else 400)
    if action in ("resume", "full", "wipe"):
        if VIDEO_STATE.get("scanning") and (action in ("full", "wipe") or (source_key and VIDEO_STATE.get("active_source_key") != source_key)):
            await stop_video_scan()
        res = await run_video_scan_queue(mode=action, target_source_key=source_key)
        return web.json_response(res, status=200 if res.get("status") != "error" else 400)
    return web.json_response({"status": "error", "message": f"Unknown action: {action}"}, status=400)


async def _api_video_scan_logs(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    source_key = (request.query.get("source_key") or "").strip()
    category = (request.query.get("category") or "all").strip().lower()
    try:
        limit = int(request.query.get("limit") or 400)
    except ValueError:
        limit = 400
    items, counts = await asyncio.to_thread(_video_store(uid).list_scan_logs, "video", source_key, category, limit)
    return web.json_response({"status": "success", "items": items, "counts": counts})


async def _api_video_scan_logs_download(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.Response(status=403, text="Forbidden")
    await ensure_video_tenant_loaded(uid)
    source_key = (request.query.get("source_key") or "").strip()
    category = (request.query.get("category") or "all").strip().lower()
    txt = await asyncio.to_thread(_video_store(uid).export_scan_logs_text, "video", source_key, category)
    if request.query.get("inline") == "1":
        return web.Response(text=txt, content_type="text/plain", charset="utf-8")
    stamp = _v_dt.now().strftime("%Y%m%d_%H%M")
    return web.Response(
        text=txt,
        content_type="text/plain",
        charset="utf-8",
        headers={"Content-Disposition": f'attachment; filename="stremio_scan_log_{stamp}.txt"'},
    )


async def _api_video_scan_logs_clear(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    data = await _v_read_json(request)
    source_key = (data.get("source_key") or "").strip() or None
    removed = await asyncio.to_thread(_video_store(uid).clear_scan_logs, "video", source_key)
    return web.json_response({"status": "success", "removed": removed, "message": f"Cleared {removed} scan log entry(s)."})

async def _api_video_backup_download(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.Response(status=403, text="Stremio / Cinema server is restricted on your account.")
    await ensure_video_tenant_loaded(uid)
    cfg = VIDEO_STATE.get("config") or await db.get_video_addon_config()
    meta_cache_docs = await db.get_all_video_meta_cache()
    store = _video_store(uid)

    def _build_gz():
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=3) as gz:
            gz.write(f'{{"schema_version":3,"exported_at":{int(time.time())},"config":'.encode("utf-8"))
            gz.write(json.dumps(cfg, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            gz.write(b',"items":[')
            first = True
            for raw_j in store.iter_raw_json("video_items", batch_size=1000):
                if not first:
                    gz.write(b",")
                first = False
                gz.write(raw_j.encode("utf-8"))
            gz.write(b'],"subtitles":[')
            first = True
            for raw_j in store.iter_raw_json("video_subtitles", batch_size=1000):
                if not first:
                    gz.write(b",")
                first = False
                gz.write(raw_j.encode("utf-8"))
            gz.write(b'],"meta_cache":')
            gz.write(json.dumps(meta_cache_docs, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            gz.write(b"}")
        return buf.getvalue()

    gz_bytes = await asyncio.to_thread(_build_gz)
    stamp = _v_dt.now().strftime("%Y%m%d_%H%M")
    return web.Response(
        body=gz_bytes,
        content_type="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="destiny_cinema_backup_{stamp}.json.gz"'},
    )

async def _api_video_backup_restore(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_stremio"):
        return web.json_response({"status": "error", "message": "Stremio / Cinema server is restricted on your account."}, status=403)
    await ensure_video_tenant_loaded(uid)
    _v_cancel_live_queue()
    if VIDEO_STATE.get("scanning"):
        await stop_video_scan()
    data = await request.post()
    file_field = data.get("file")
    if not file_field:
        return web.json_response({"status": "error", "message": "No backup file uploaded."}, status=400)

    raw_bytes = await asyncio.to_thread(file_field.file.read)
    try:
        def _decode_bk(buf: bytes):
            if buf[:2] == b"\x1f\x8b":
                buf = gzip.decompress(buf)
            return json.loads(buf.decode("utf-8"))
        parsed = await asyncio.to_thread(_decode_bk, raw_bytes)
    except Exception as exc:
        return web.json_response({"status": "error", "message": f"Invalid backup: {exc}"}, status=400)

    items = parsed.get("items") if isinstance(parsed, dict) else None
    if not isinstance(items, list):
        return web.json_response({"status": "error", "message": "Backup contains no video items."}, status=400)

    if isinstance(parsed.get("config"), dict):
        rcfg = parsed["config"]
        rcfg["owner_user_id"] = int(uid)
        await db.set_video_addon_config(rcfg)
        register_tenant_route_keys("stremio", uid, rcfg.get("url_secret", ""), rcfg.get("auth_username", ""))
        VIDEO_STATE["config"] = rcfg
        _v_refresh_source_chat_set()

    clean = [
        _v_strip_internal(i)
        for i in items
        if isinstance(i, dict)
        and i.get("id")
        and ((i.get("chat_id") and i.get("msg_id")) or (i.get("provider") == "gdrive" and i.get("gdrive_file_id")))
    ]
    store = _video_store(uid)
    if clean:
        await db.clear_video_items()
        src_maps = _video_source_maps(VIDEO_STATE.get("config") or {})
        seen_full = {}
        for i in range(0, len(clean), 500):
            chunk = clean[i:i + 500]
            await db.bulk_upsert_video_items(chunk, sync_sqlite=False)
            await asyncio.to_thread(store.upsert_video_items, chunk, src_maps, seen_full, True)
        store.set_meta("video_synced", "1")
        for s in (VIDEO_STATE.get("config") or {}).get("sources", []):
            _v_recalc_source_counts(s)
        await _video_save_config_safe()

    meta_cache_docs = parsed.get("meta_cache")
    if isinstance(meta_cache_docs, list) and meta_cache_docs:
        await db.clear_video_meta_cache()
        for i in range(0, len(meta_cache_docs), 500):
            await db.bulk_upsert_video_meta_cache(meta_cache_docs[i:i + 500])
        VIDEO_META_CACHE.clear()
        for d in meta_cache_docs:
            if isinstance(d, dict) and d.get("key") and isinstance(d.get("meta"), dict):
                VIDEO_META_CACHE.set(str(d["key"]), d["meta"])
    
    restored_subs = parsed.get("subtitles")
    if isinstance(restored_subs, list) and restored_subs:
        clean_subs = [
            _v_strip_internal(s)
            for s in restored_subs
            if isinstance(s, dict)
            and s.get("id")
            and ((s.get("chat_id") and s.get("msg_id")) or (s.get("provider") == "gdrive" and s.get("gdrive_file_id")))
        ]
        if clean_subs:
            await db.clear_video_subtitles()
            for i in range(0, len(clean_subs), 500):
                chunk_s = clean_subs[i:i + 500]
                await db.bulk_upsert_video_subtitles(chunk_s, sync_sqlite=False)
                await asyncio.to_thread(store.upsert_video_subtitles, chunk_s)
    _v_trim_ram()

    return web.json_response({"status": "success", "message": f"Restored {len(clean)} video item(s) & {_video_store(uid).count_video_subtitles()} subtitle(s) into MongoDB!"})

async def _resolve_video_request_uid(request):
    if request.path.startswith(("/api/video/", "/api/gdrive/", "/api/http-index/")):
        return request.get("authenticated_user_id")
    if not request.path.startswith("/stremio/"):
        return None
    parts = [p for p in request.path.split("/") if p]  # ["stremio", seg, ...]
    if len(parts) >= 2 and parts[1] != "dav":
        sec = parts[1]
        uid = STREMIO_SECRET_TO_UID.get(sec)
        if uid is None:
            uid = await db.resolve_user_by_addon_token("stremio", sec)
            if uid is not None:
                STREMIO_SECRET_TO_UID[sec] = uid
        return uid
    # Static /stremio/dav/... -> resolve by Basic Auth username
    b_user, _ = _video_parse_basic_auth(request)
    uname = (b_user or "").strip().lower()
    if uname:
        uid = STREMIO_AUTHUSER_TO_UID.get(uname)
        if uid is None:
            uid = await db.resolve_user_by_addon_auth_user("stremio", uname)
            if uid is not None:
                STREMIO_AUTHUSER_TO_UID[uname] = uid
        return uid
    return None


@web.middleware
async def _video_enabled_middleware(request, handler):
    is_stremio_pub = request.path.startswith("/stremio/")
    is_stremio_api = request.path.startswith(("/api/video/", "/api/gdrive/", "/api/http-index/"))
    if not (is_stremio_pub or is_stremio_api):
        return await handler(request)
    if request.method == "OPTIONS":
        return await handler(request)

    uid = await _resolve_video_request_uid(request)
    if is_stremio_pub:
        if uid is None:
            if request.path.startswith("/stremio/dav"):
                return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers({"WWW-Authenticate": 'Basic realm="DestinyStremio WebDAV"'}))
            return web.json_response({"error": "Unauthorized"}, status=401, headers=_v_cors_headers())
        if not await db.is_user_approved(uid) or not await db.has_permission(uid, "allow_stremio"):
            return web.json_response({"error": "Stremio access disabled for this account."}, status=403, headers=_v_cors_headers())

    tok = set_tenant_uid(uid)
    try:
        if uid is not None:
            await ensure_video_tenant_loaded(uid)
            if is_stremio_pub and not (VIDEO_STATE.get("config") or {}).get("enabled", False):
                return web.json_response({"error": "Cinema / Stremio server is currently disabled."}, status=503, headers=_v_cors_headers())
        return await handler(request)
    except (NoUserDatabaseError, AllShardsFullError) as db_err:
        return web.json_response({"status": "error", "message": str(db_err)}, status=400)
    finally:
        reset_tenant_uid(tok)

def register_video_addon_routes(app_web):
    app_web.middlewares.append(_video_enabled_middleware)
    app_web.router.add_route("OPTIONS", "/stremio/{tail:.*}", _v_cors_preflight)

    # Stremio Addon Protocol
    app_web.router.add_get("/stremio/{secret}/manifest.json", _v_manifest_handler)
    app_web.router.add_get("/stremio/{secret}/logo.png", _v_logo_handler)
    app_web.router.add_get("/stremio/{secret}/catalog/{type}/{id}.json", _v_catalog_handler)
    app_web.router.add_get("/stremio/{secret}/catalog/{type}/{id}/{extra:.+}.json", _v_catalog_handler)
    app_web.router.add_get("/stremio/{secret}/meta/{type}/{id:.+}.json", _v_meta_handler)
    app_web.router.add_get("/stremio/{secret}/stream/{type}/{id:.+}.json", _v_stream_handler)
    app_web.router.add_get("/stremio/{secret}/subtitles/{type}/{id:.+}.json", _v_subtitles_handler)
    app_web.router.add_get("/stremio/{secret}/sub/{sub_id}/{fname:.*}", _v_sub_file_handler)
    app_web.router.add_get("/stremio/{secret}/art/{fid}", _v_nuvio_art_handler)
    app_web.router.add_get("/stremio/{secret}/poster/{cid:.+}.jpg", _v_poster_handler)
    app_web.router.add_get("/stremio/{secret}/nuvio-collection.json", _v_nuvio_collection_handler)

    # Direct Video Streaming & M3U
    app_web.router.add_route("*", "/stremio/{secret}/video/{id}", _v_video_route_handler)
    app_web.router.add_route("*", "/stremio/{secret}/video/{id}/{fname:.*}", _v_video_route_handler)
    app_web.router.add_get("/stremio/{secret}/playlist.m3u", _v_m3u_handler)

    # WebDAV
    app_web.router.add_route("*", "/stremio/dav", _v_webdav_handler)
    app_web.router.add_route("*", "/stremio/dav/{subpath:.*}", _v_webdav_handler)
    app_web.router.add_route("*", "/stremio/{secret}/dav", _v_webdav_handler)
    app_web.router.add_route("*", "/stremio/{secret}/dav/{subpath:.*}", _v_webdav_handler)

    # Dashboard Admin APIs
    app_web.router.add_get("/api/video/config", _api_video_get_config)
    app_web.router.add_post("/api/video/settings", _api_video_save_settings)
    app_web.router.add_post("/api/video/sources/add", _api_video_add_source)
    app_web.router.add_post("/api/video/sources/remove", _api_video_remove_source)
    app_web.router.add_post("/api/video/scan", _api_video_scan_control)
    app_web.router.add_get("/api/video/scan_logs", _api_video_scan_logs)
    app_web.router.add_get("/api/video/scan_logs/download", _api_video_scan_logs_download)
    app_web.router.add_post("/api/video/scan_logs/clear", _api_video_scan_logs_clear)
    app_web.router.add_get("/api/video/backup", _api_video_backup_download)
    app_web.router.add_post("/api/video/restore", _api_video_backup_restore)
    gd_reg = globals().get("register_gdrive_addon_routes")
    if gd_reg:
        gd_reg(app_web)
    hi_reg = globals().get("register_http_index_routes")
    if hi_reg:
        hi_reg(app_web)

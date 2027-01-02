# ==============================================================================
# --- MULTI-SOURCE BITCHORD, WEBDAV, OPENSUBSONIC & M3U MUSIC ENGINE ---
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
import zlib
from collections import OrderedDict
from contextlib import aclosing
from datetime import datetime
from urllib.parse import quote, unquote

from aiohttp import web
from mutagen import File as MutagenFile
from PIL import Image, ImageDraw
from pyrogram import filters, raw
from pyrogram.errors import FloodWait
from pyrogram.handlers import MessageHandler

MUSIC_ADDON_VERSION = "1.0.0"
_MUSIC_RAM_TIER = globals().get("DESTINY_RAM_TIER", "low" if ("_total_ram_gb" in globals() and _total_ram_gb <= 1.0) else "medium")
MUSIC_FAST_START_BYTES = (
    1 * 1024 * 1024 if _MUSIC_RAM_TIER == "low"
    else (2 * 1024 * 1024 if _MUSIC_RAM_TIER == "medium" else 4 * 1024 * 1024)
)
MUSIC_TAG_SLICE_BYTES = 128 * 1024        # 128 KB tag/header slice cache
MUSIC_TAIL_SLICE_BYTES = 512 * 1024       # 512 KB tail cache (MP4 moov / DSF / WAV / APEv2 tags)

MUSIC_AUDIO_EXTS = {
    "flac", "alac", "wav", "aiff", "aif", "aifc", "dsf", "dff", "wv", "ape",
    "tta", "tak", "ofr", "ofs", "shn", "mka", "caf", "au", "snd",
    "mp3", "m4a", "m4b", "m4p", "aac", "ogg", "oga", "opus", "spx",
    "wma", "asf", "mpc", "mp+", "mpp", "mp2", "mp1",
    "ec3", "eac3", "ac3", "ac4", "dts", "dtshd", "thd", "mlp",
    "mha1", "mhm1", "amr", "awb", "ra", "rm", "mid", "midi",
}
MUSIC_VIDEO_EXTS = {
    "mp4", "mkv", "avi", "mov", "webm", "flv", "m4v", "ts", "m2ts",
    "wmv", "3gp", "3g2", "mpg", "mpeg", "ogv", "vob", "divx",
}
MUSIC_LOSSLESS_FORMATS = {
    "flac", "alac", "wav", "aiff", "dsf", "dff", "wv", "ape", "tta", "tak", "thd", "mlp", "shn",
}
MUSIC_EXT_TO_FORMAT = {
    "flac": "flac", "alac": "alac", "wav": "wav", "aiff": "aiff", "aif": "aiff", "aifc": "aiff",
    "dsf": "dsf", "dff": "dff", "wv": "wv", "ape": "ape", "tta": "tta", "tak": "tak",
    "mka": "mka", "caf": "caf", "au": "au", "snd": "au", "shn": "shn",
    "mp3": "mp3", "m4a": "m4a", "m4b": "m4a", "m4p": "m4a", "aac": "aac",
    "ogg": "ogg", "oga": "ogg", "opus": "opus", "spx": "spx",
    "wma": "wma", "asf": "wma", "mpc": "mpc", "mp+": "mpc", "mpp": "mpc",
    "mp2": "mp2", "mp1": "mp1", "ec3": "eac3", "eac3": "eac3",
    "ac3": "ac3", "ac4": "ac4", "dts": "dts", "dtshd": "dts", "thd": "thd", "mlp": "mlp",
    "mha1": "360ra", "mhm1": "360ra",
    "amr": "amr", "awb": "awb", "ra": "ra", "rm": "ra", "mid": "mid", "midi": "mid",
}
MUSIC_EXT_TO_MIME = {
    "flac": "audio/flac", "alac": "audio/mp4", "m4a": "audio/mp4", "m4b": "audio/mp4",
    "mp3": "audio/mpeg", "mp2": "audio/mpeg", "aac": "audio/aac", "wav": "audio/wav",
    "aiff": "audio/aiff", "aif": "audio/aiff", "aifc": "audio/aiff",
    "ogg": "audio/ogg", "oga": "audio/ogg", "opus": "audio/opus",
    "dsf": "audio/dsf", "dff": "audio/dff", "wv": "audio/x-wavpack", "ape": "audio/x-ape",
    "mka": "audio/x-matroska", "wma": "audio/x-ms-wma", "asf": "audio/x-ms-wma",
    "ac3": "audio/ac3", "ac4": "audio/ac4", "ec3": "audio/eac3", "eac3": "audio/eac3",
    "dts": "audio/vnd.dts", "dtshd": "audio/vnd.dts.hd", "thd": "audio/truehd",
    "mha1": "audio/mp4", "mhm1": "audio/mp4",
    "caf": "audio/x-caf", "mpc": "audio/x-musepack", "tta": "audio/x-tta", "amr": "audio/amr",
}
MUSIC_ZIP_COVER_EXTS = (".jpg", ".jpeg", ".png", ".webp")

MUSIC_ATMOS_RE = re.compile(
    r"\b(atmos|dolby\s*atmos|eac3[-\s]?joc|ec3[-\s]?joc|ddp[-\s]?atmos|dd\+[-\s]?atmos|truehd[-\s]?atmos)\b|\[atmos\]|\(atmos\)",
    re.IGNORECASE,
)
MUSIC_360RA_RE = re.compile(
    r"\b(360\s*reality\s*audio|360ra|sony\s*360|mha1|mhm1|mpeg[-\s]?h\s*3d)\b|\[360ra\]|\(360ra\)",
    re.IGNORECASE,
)
MUSIC_SPATIAL_360_RE = re.compile(
    r"\b(360\s*degree|360°|360\s*audio|spatial\s*audio|binaural|ambisonic|ambisonics|8d\s*audio)\b|\[360[^\]]*\]|\(360[^)]*\)",
    re.IGNORECASE,
)

MUSIC_COMPOSER_DUOS = [
    (re.compile(r"vishal[-\s\u2013\u2014]+shekhar", re.I), "Vishal & Shekhar"),
    (re.compile(r"sachin[-\s\u2013\u2014]+jigar", re.I), "Sachin & Jigar"),
    (re.compile(r"salim[-\s\u2013\u2014]+sulaiman", re.I), "Salim & Sulaiman"),
    (re.compile(r"shankar[-\s\u2013\u2014]+ehsaan[-\s\u2013\u2014]+loy", re.I), "Shankar & Ehsaan & Loy"),
    (re.compile(r"ajay[-\s\u2013\u2014]+atul", re.I), "Ajay & Atul"),
    (re.compile(r"sajid[-\s\u2013\u2014]+wajid", re.I), "Sajid & Wajid"),
    (re.compile(r"nadeem[-\s\u2013\u2014]+shravan", re.I), "Nadeem & Shravan"),
    (re.compile(r"jatin[-\s\u2013\u2014]+lalit", re.I), "Jatin & Lalit"),
    (re.compile(r"anand[-\s\u2013\u2014]+milind", re.I), "Anand & Milind"),
    (re.compile(r"laxmikant[-\s\u2013\u2014]+pyarelal", re.I), "Laxmikant & Pyarelal"),
    (re.compile(r"kalyanji[-\s\u2013\u2014]+anandji", re.I), "Kalyanji & Anandji"),
    (re.compile(r"shiv[-\s\u2013\u2014]+hari", re.I), "Shiv & Hari"),
    (re.compile(r"raam[-\s\u2013\u2014]+laxman", re.I), "Raam & Laxman"),
]

_ARTIST_SEP_RE = re.compile(
    r"\s*(?:[,&/;·|]|\band\b|\bx\b|\bvs\.?\b|\bfeat\.?\b|\bft\.?\b|\bfeaturing\b|\bwith\b)\s*",
    re.I,
)
_BRACKETED_RE = re.compile(r"[(\[][^()\[\]]*[)\]]")
_NOISE_WORDS_RE = re.compile(
    r"\b(?:official|video|audio|lyrics|lyric|lyrical|song|songs|full|hd|hq|4k|mp3|flac|ost|soundtrack|remaster|remastered|atmos|dolby)\b",
    re.I,
)
_VERSION_SUFFIX_RE = re.compile(
    r"\s+[-\u2013\u2014]+\s+(?:new version|version|lofi|remix|acoustic|live|slowed|reverb|edit|revisited|unplugged|original mix|extended mix|deluxe).*$",
    re.I,
)
_NORM_STRIP_PAREN_RE = re.compile(
    r"\((?:from|official|audio|video|lyrics|full song|remastered|hd|hq|club mix|feat\.?|ft\.?|radio edit|clean|explicit|atmos|dolby\s*atmos).*?\)",
    re.I,
)
_NORM_STRIP_BRACK_RE = re.compile(
    r"\[(?:from|official|audio|video|lyrics|full song|remastered|hd|hq|club mix|feat\.?|ft\.?|radio edit|clean|explicit|atmos|dolby\s*atmos).*?\]",
    re.I,
)
_NORM_STRIP_DASH_RE = re.compile(
    r"\s*[-\u2013\u2014]\s*(?:radio edit|original mix|single|clean|explicit|atmos|dolby\s*atmos|new version|version|lofi|remix|acoustic|live|slowed|reverb|edit|revisited|unplugged|from\s+.*?)$",
    re.I,
)
_VERSION_TAG_RE = re.compile(
    r"[\(\[\{](?:version|remix|acoustic|instrumental|lofi|jhankar|slowed|reverb|live|female|male|unplugged|radio edit|original mix|extended mix|club mix|revisited|soundtrack|ost).*?[\)\]\}]"
    r"|[-\u2013\u2014]\s*(?:version|remix|acoustic|instrumental|lofi|jhankar|slowed|reverb|live|female|male|unplugged|radio edit|original mix|extended mix|club mix|revisited|soundtrack|ost)$",
    re.I,
)


class _MusicLRU:
    def __init__(self, max_size=6):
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

    def keys(self):
        return list(self._data.keys())

    def __len__(self):
        return len(self._data)


_MUSIC_LOW_RAM = (_MUSIC_RAM_TIER == "low")

_MUSIC_HANDLERS_BOUND = set()     # Global set of bound Pyrogram client IDs
_MUSIC_CHAT_TENANTS = {}          # Global dict[chat_id, set[uid]] for realtime routing


def _music_new_state() -> dict:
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
        "handlers_bound": _MUSIC_HANDLERS_BOUND,
    }


MUSIC_STATE = TenantDictProxy(_music_new_state, group="music")
MUSIC_SOURCE_CHAT_IDS = set()     # Global union of all tenants' monitored chat_ids


def _music_store(uid=None):
    eff = int(uid) if uid is not None else (get_current_tenant_uid() or int(MUSIC_STATE.get("owner_user_id") or 0) or (db.primary_owner_id() if "db" in globals() else 0))
    return sqlite_cache.get(eff)


def _music_source_maps(cfg=None):
    sources = (cfg if cfg is not None else (MUSIC_STATE.get("config") or {})).get("sources", [])
    by_key = {str(s.get("key") or ""): _music_sanitize_webdav(s.get("title") or s.get("key") or "Music Library") for s in sources}
    by_cid = {str(s.get("chat_id") or ""): _music_sanitize_webdav(s.get("title") or str(s.get("chat_id"))) for s in sources}
    return by_key, by_cid


class _SQLiteMusicTrackMap:
    """Zero-RAM dict-compatible adapter backed directly by per-user SQLite."""
    def get(self, tid, default=None):
        tr = _music_store().get_music_track(str(tid))
        return tr if tr is not None else default
    def __contains__(self, tid):
        return _music_store().has_music_track(str(tid))
    def __getitem__(self, tid):
        tr = _music_store().get_music_track(str(tid))
        if tr is None:
            raise KeyError(tid)
        return tr
    def __setitem__(self, tid, val):
        pass
    def pop(self, tid, default=None):
        return default
    def clear(self):
        pass
    def __len__(self):
        return _music_store().count_music()[0]


MUSIC_TRACK_BY_ID = _SQLiteMusicTrackMap()

_M_SPLIT_EXTS_RX = r"flac|alac|wav|aiff|aif|aifc|dsf|dff|wv|ape|m4a|m4b|mp3|ogg|opus|aac|wma|mka|ac3|eac3|ec3|ac4|dts|dtshd|thd|mlp|zip"
_M_TRAILING_SPLIT_RE = re.compile(rf"(?i)\.({_M_SPLIT_EXTS_RX})\.(\d{{2,3}})(?=$|\D)")
_M_PART_BEFORE_EXT_RE = re.compile(rf"(?i)[._\-\s]part(\d{{2,3}})\.({_M_SPLIT_EXTS_RX})$")
_M_NORM_SPLIT_RE = re.compile(r"[\.\-_ ]+")
_M_SPLIT_SCAN_WINDOW = 20

_M_FS_CAP = 3 if _MUSIC_RAM_TIER == "low" else (5 if _MUSIC_RAM_TIER == "medium" else 10)
_M_TAG_CAP = 8 if _MUSIC_RAM_TIER == "low" else (32 if _MUSIC_RAM_TIER == "medium" else 128)
_M_TAIL_CAP = 4 if _MUSIC_RAM_TIER == "low" else (16 if _MUSIC_RAM_TIER == "medium" else 64)
_M_ART_CAP = 0  # 0 MB RAM for covers — served zero-copy straight from disk via FileResponse
_M_ART_CACHE_DIR = os.path.join(os.environ.get("SQLITE_CACHE_DIR", "/app/data"), "music_art")
_M_ART_DISK_LIMIT_BYTES = int(os.environ.get("MUSIC_ART_DISK_MB", "300")) * 1024 * 1024
_M_ART_MAX_SINGLE_BYTES = 15 * 1024 * 1024
_M_ART_INFLIGHT = {}
_M_ART_RR_IDX = 0
_M_ART_WRITE_COUNT = 0
_M_ART_SEM = asyncio.Semaphore(3 if _MUSIC_LOW_RAM else 6)
_M_ART_DISK_INDEX = {"ts": 0.0, "sizes": {}, "missing": {}}  # art_key -> size / mtime (eliminates PROPFIND stat() storms)
_M_EMBED_ART_FORMATS = frozenset({
    "flac", "alac", "m4a", "m4b", "mp3", "eac3-joc", "360ra", "opus", "ogg",
    "dsf", "aiff", "wav", "wv", "ape", "mpc", "wma", "tta",
})

MUSIC_FAST_START_CACHE = TenantLRUProxy(lambda: _MusicLRU(_M_FS_CAP), group="music")
MUSIC_TAG_SLICE_CACHE = TenantLRUProxy(lambda: _MusicLRU(_M_TAG_CAP), group="music")
MUSIC_TAIL_SLICE_CACHE = TenantLRUProxy(lambda: _MusicLRU(_M_TAIL_CAP), group="music")
MUSIC_ARTWORK_CACHE = TenantLRUProxy(lambda: _MusicLRU(_M_ART_CAP), group="music")


def _music_can_have_embedded_art(track: dict) -> bool:
    if not track:
        return False
    fmt = str(track.get("format") or "").lower()
    if fmt in _M_EMBED_ART_FORMATS or track.get("isAtmos") or track.get("is360"):
        return True
    fn = str(track.get("fileName") or track.get("fname") or "").lower()
    ext = fn.rsplit(".", 1)[-1] if "." in fn else ""
    return ext in _M_EMBED_ART_FORMATS


def _music_art_key(track: dict) -> str:
    if not track:
        return ""
    if track.get("zip_cover_offset") is not None and int(track.get("zip_cover_size") or 0) > 0:
        return f"z_{str(track['chat_id']).replace('-', 'n')}_{int(track['msg_id'])}_{int(track['zip_cover_offset'])}"
    return f"t_{re.sub(r'[^A-Za-z0-9_-]', '_', str(track.get('id') or ''))[:64]}"


def _music_art_detect_ext_mime(raw_b: bytes):
    if raw_b[:8] == b"\x89PNG\r\n\x1a\n":
        return ".png", "image/png"
    if raw_b[:4] == b"RIFF" and raw_b[8:12] == b"WEBP":
        return ".webp", "image/webp"
    return ".jpg", "image/jpeg"


def _music_art_find_disk(art_key: str):
    """Returns (path, mime, size) for a cached original cover, or (None, None, 0)."""
    if not art_key:
        return None, None, 0
    for ext, mime in ((".jpg", "image/jpeg"), (".png", "image/png"), (".webp", "image/webp")):
        p = os.path.join(_M_ART_CACHE_DIR, f"{art_key}{ext}")
        if os.path.isfile(p):
            try:
                sz = os.path.getsize(p)
                if sz > 0:
                    return p, mime, sz
            except OSError:
                pass
    return None, None, 0


def _music_art_is_missing_key(art_key: str) -> bool:
    if not art_key:
        return False
    p = os.path.join(_M_ART_CACHE_DIR, f"{art_key}.none")
    if os.path.isfile(p):
        try:
            if (time.time() - os.path.getmtime(p)) < 86400:
                return True
            os.remove(p)
        except OSError:
            pass
    return False


def _music_art_refresh_disk_index():
    now = time.time()
    if (now - _M_ART_DISK_INDEX["ts"]) < 60.0:
        return
    sizes, missing = {}, {}
    if os.path.isdir(_M_ART_CACHE_DIR):
        try:
            for ent in os.scandir(_M_ART_CACHE_DIR):
                if not ent.is_file():
                    continue
                nm = ent.name
                try:
                    st = ent.stat()
                except OSError:
                    continue
                if nm.endswith(".none"):
                    if (now - st.st_mtime) < 86400:
                        missing[nm[:-5]] = st.st_mtime
                elif nm.endswith((".jpg", ".png", ".webp")):
                    stem = nm.rsplit(".", 1)[0]
                    if st.st_size > 0:
                        sizes[stem] = st.st_size
        except OSError:
            pass
    _M_ART_DISK_INDEX["sizes"] = sizes
    _M_ART_DISK_INDEX["missing"] = missing
    _M_ART_DISK_INDEX["ts"] = now


def _music_art_dav_info(tid: str, track_hint: dict = None) -> tuple:
    """Zero-stat() helper for WebDAV PROPFIND. Returns (is_missing, estimated_size)."""
    _music_art_refresh_disk_index()
    if track_hint is not None and track_hint.get("zip_cover_offset") is not None and int(track_hint.get("zip_cover_size") or 0) > 0:
        akey = _music_art_key(track_hint)
        if akey in _M_ART_DISK_INDEX["missing"]:
            return True, 0
        return False, int(_M_ART_DISK_INDEX["sizes"].get(akey) or track_hint["zip_cover_size"])
    akey = f"t_{re.sub(r'[^A-Za-z0-9_-]', '_', str(tid or ''))[:64]}"
    if akey in _M_ART_DISK_INDEX["missing"]:
        return True, 0
    if akey in _M_ART_DISK_INDEX["sizes"]:
        return False, int(_M_ART_DISK_INDEX["sizes"][akey])
    return False, 65536


def _music_art_is_missing(tid: str) -> bool:
    is_miss, _ = _music_art_dav_info(tid)
    return is_miss


def _music_art_cached_size(tid: str) -> int:
    _, sz = _music_art_dav_info(tid)
    return sz

def _music_art_prune_disk_sync():
    try:
        if not os.path.isdir(_M_ART_CACHE_DIR):
            return
        files = []
        total = 0
        for ent in os.scandir(_M_ART_CACHE_DIR):
            if not ent.is_file():
                continue
            st = ent.stat()
            total += st.st_size
            files.append((st.st_mtime, st.st_size, ent.path))
        if total <= _M_ART_DISK_LIMIT_BYTES:
            return
        target = int(_M_ART_DISK_LIMIT_BYTES * 0.80)
        files.sort(key=lambda x: x[0])
        for _, sz, fp in files:
            if total <= target:
                break
            try:
                os.remove(fp)
                total -= sz
            except OSError:
                pass
    except Exception:
        pass


def _music_art_save_disk_sync(art_key: str, raw_b: bytes):
    global _M_ART_WRITE_COUNT
    os.makedirs(_M_ART_CACHE_DIR, exist_ok=True)
    ext, mime = _music_art_detect_ext_mime(raw_b)
    dst = os.path.join(_M_ART_CACHE_DIR, f"{art_key}{ext}")
    tmp = f"{dst}.tmp"
    with open(tmp, "wb") as fh:
        fh.write(raw_b)
    os.replace(tmp, dst)
    _M_ART_DISK_INDEX["sizes"][art_key] = len(raw_b)
    _M_ART_DISK_INDEX["missing"].pop(art_key, None)
    _M_ART_WRITE_COUNT += 1
    if _M_ART_WRITE_COUNT % 40 == 0:
        _music_art_prune_disk_sync()
    return dst, mime


def _music_art_mark_missing_sync(art_key: str):
    try:
        os.makedirs(_M_ART_CACHE_DIR, exist_ok=True)
        open(os.path.join(_M_ART_CACHE_DIR, f"{art_key}.none"), "wb").close()
        _M_ART_DISK_INDEX["missing"][art_key] = time.time()
    except OSError:
        pass

def _music_parse_flac_pic_loc(buf: bytes):
    """Locates embedded FLAC PICTURE block without re-encoding. Returns {'offset','size','data'} or None."""
    if not buf or len(buf) < 8 or buf[:4] != b"fLaC":
        return None
    pos, n = 4, len(buf)
    fallback = None
    while pos + 4 <= n:
        hdr = buf[pos]
        is_last = bool(hdr & 0x80)
        btype = hdr & 0x7F
        blen = int.from_bytes(buf[pos + 1:pos + 4], "big")
        p0 = pos + 4
        if btype == 6 and p0 + 32 <= n:
            pic_type = int.from_bytes(buf[p0:p0 + 4], "big")
            mlen = int.from_bytes(buf[p0 + 4:p0 + 8], "big")
            m_end = p0 + 8 + mlen
            if m_end + 4 <= n:
                dlen = int.from_bytes(buf[m_end:m_end + 4], "big")
                len_pos = m_end + 4 + dlen + 16
                if len_pos + 4 <= n:
                    img_len = int.from_bytes(buf[len_pos:len_pos + 4], "big")
                    img_off = len_pos + 4
                    if 0 < img_len <= _M_ART_MAX_SINGLE_BYTES:
                        hit = {
                            "offset": img_off,
                            "size": img_len,
                            "data": buf[img_off:img_off + img_len] if (img_off + img_len <= n) else None,
                        }
                        if pic_type == 3:
                            return hit
                        if fallback is None:
                            fallback = hit
        pos = p0 + blen
        if is_last:
            break
        if pos >= n:
            if fallback is not None:
                return fallback
            if pos < _M_ART_MAX_SINGLE_BYTES:
                return {"seek_to": pos}
            break
    return fallback


def _music_parse_mp4_covr_loc(buf: bytes, base_offset: int = 0):
    """Locates untouched embedded MP4/ALAC/M4A covr atom image bytes."""
    if not buf:
        return None
    n = len(buf)
    search_at = 0
    while True:
        idx = buf.find(b"covr", search_at)
        if idx < 4:
            return None
        search_at = idx + 4
        covr_sz = int.from_bytes(buf[idx - 4:idx], "big")
        if covr_sz < 24:
            continue
        box_end = min(n, idx - 4 + covr_sz)
        d_idx = buf.find(b"data", idx + 4, box_end)
        if d_idx >= idx + 8 and d_idx + 12 <= n:
            d_sz = int.from_bytes(buf[d_idx - 4:d_idx], "big")
            img_len = d_sz - 16
            img_rel = d_idx + 12
            if 0 < img_len <= _M_ART_MAX_SINGLE_BYTES:
                return {
                    "offset": base_offset + img_rel,
                    "size": img_len,
                    "data": buf[img_rel:img_rel + img_len] if (img_rel + img_len <= n) else None,
                }


def _music_parse_id3_pic_sync(buf: bytes):
    """Extracts untouched original APIC/PIC cover bytes from an ID3v2 tag (head or tail)."""
    if not buf:
        return None
    pos = buf.find(b"ID3")
    if pos < 0 or pos + 10 > len(buf):
        return None
    tag_sz = 10 + (
        ((buf[pos + 6] & 0x7F) << 21)
        | ((buf[pos + 7] & 0x7F) << 14)
        | ((buf[pos + 8] & 0x7F) << 7)
        | (buf[pos + 9] & 0x7F)
    )
    if tag_sz <= 10 or tag_sz > _M_ART_MAX_SINGLE_BYTES:
        return None
    if pos + tag_sz > len(buf):
        return {"need_total": pos + tag_sz}
    try:
        from mutagen.id3 import ID3
        tags = ID3(io.BytesIO(buf[pos:pos + tag_sz]))
        pics = list(tags.getall("APIC")) + list(tags.getall("PIC"))
        if not pics:
            return None
        pics.sort(key=lambda f: 0 if getattr(f, "type", 0) == 3 else 1)
        raw_d = getattr(pics[0], "data", None)
        if raw_d and 0 < len(raw_d) <= _M_ART_MAX_SINGLE_BYTES:
            return {"data": bytes(raw_d)}
    except Exception:
        pass
    return None


def _music_parse_ogg_ape_pic_sync(buf: bytes, file_name: str):
    """Extracts untouched cover bytes from Ogg/Opus METADATA_BLOCK_PICTURE or APEv2 Cover Art."""
    if not buf:
        return None
    try:
        if b"APETAGEX" in buf:
            from mutagen.apev2 import APEv2
            tags = APEv2(io.BytesIO(buf))
            for k in ("Cover Art (Front)", "cover art (front)", "Cover Art"):
                if k in tags:
                    raw = bytes(tags[k].value)
                    nul = raw.find(b"\x00")
                    img_b = raw[nul + 1:] if nul >= 0 else raw
                    if 0 < len(img_b) <= _M_ART_MAX_SINGLE_BYTES:
                        return img_b
        bio = io.BytesIO(buf)
        bio.name = file_name or "track.ogg"
        mf = MutagenFile(bio)
        tags = getattr(mf, "tags", None) if mf is not None else None
        if tags:
            b64_list = tags.get("metadata_block_picture") or tags.get("METADATA_BLOCK_PICTURE")
            if b64_list:
                raw_blk = base64.b64decode(b64_list[0])
                if len(raw_blk) >= 32:
                    mlen = int.from_bytes(raw_blk[4:8], "big")
                    d_off = 8 + mlen
                    dlen = int.from_bytes(raw_blk[d_off:d_off + 4], "big")
                    l_off = d_off + 4 + dlen + 16
                    img_len = int.from_bytes(raw_blk[l_off:l_off + 4], "big")
                    img_b = raw_blk[l_off + 4:l_off + 4 + img_len]
                    if 0 < len(img_b) <= _M_ART_MAX_SINGLE_BYTES:
                        return img_b
    except Exception:
        pass
    return None
    
MUSIC_PREWARM_TASKS = TenantDictProxy(dict, group="music")
MUSIC_RECENT_REQUESTS = TenantListProxy(list, group="music")
_MUSIC_DEFAULT_ICON_BYTES = None

_MUSIC_CFG_LOCK = TenantLockProxy(group="music")
_MUSIC_SYNC_LOCK = TenantLockProxy(group="music")
_MUSIC_LIVE_INFLIGHT = TenantSetProxy(set, group="music")


async def _music_rebuild_webdav_async():
    pass  # SQLite WebDAV columns are updated write-through on every upsert/delete


async def _music_sync_memory_async():
    pass  # SQLite indexes are updated write-through on every upsert/delete


_MUSIC_LIVE_SEM = asyncio.Semaphore(1 if _MUSIC_RAM_TIER == "low" else 2)
_MUSIC_CLIENT_COOLDOWNS = {}      # id(client) -> unlock timestamp
_MUSIC_SNIFF_RR_IDX = 0
_MUSIC_LAST_SNIFF_AT = 0.0


async def _music_save_config_safe(cfg=None):
    async with _MUSIC_CFG_LOCK:
        target = cfg if cfg is not None else MUSIC_STATE.get("config") or {}
        await db.set_music_addon_config(target)


async def _music_interruptible_sleep(seconds: float):
    end_at = time.monotonic() + max(0.0, float(seconds))
    while time.monotonic() < end_at:
        if MUSIC_STATE["stop_requested"]:
            return
        await asyncio.sleep(min(0.5, end_at - time.monotonic()))


_TG_FLOOD_RX = re.compile(r"(?:FLOOD(?:_PREMIUM)?|SLOWMODE)_WAIT[_ ](\d+)", re.I)
try:
    _LIBC_TRIM = ctypes.CDLL("libc.so.6")
except Exception:
    _LIBC_TRIM = None


def _tg_get_rate_guard():
    import builtins
    g = getattr(builtins, "_TG_RATE_GUARD", None)
    if g is None:
        g = {"cooldowns": {}, "pace": {}, "clean_streak": {}, "last_rpc": {}, "locks": {}}
        builtins._TG_RATE_GUARD = g
    return g


def _tg_extract_flood_seconds(exc) -> int:
    """Detects FloodWait, FloodPremiumWait, SlowmodeWait, and string-wrapped 420 errors."""
    if exc is None:
        return 0
    cls_name = type(exc).__name__.lower()
    if any(k in cls_name for k in ("flood", "slowmode")):
        for attr in ("value", "x", "seconds"):
            v = getattr(exc, attr, None)
            if isinstance(v, (int, float)) and v > 0:
                return int(v)
    m = _TG_FLOOD_RX.search(str(exc))
    if m:
        return int(m.group(1))
    return 0


def _tg_mark_client_flood(client, wait_sec: int) -> float:
    """Locks this exact client for wait_sec + jitter and increases its pacing gap automatically."""
    g = _tg_get_rate_guard()
    cid = id(client)
    jitter = random.uniform(2.5, 6.0)
    unlock_ts = time.time() + max(1, int(wait_sec)) + jitter
    g["cooldowns"][cid] = max(g["cooldowns"].get(cid, 0.0), unlock_ts)
    cur_pace = g["pace"].get(cid, 0.65)
    g["pace"][cid] = min(4.0, max(1.0, cur_pace * 1.5))
    g["clean_streak"][cid] = 0
    return unlock_ts


def _tg_mark_client_ok(client, base_gap: float = 0.45):
    g = _tg_get_rate_guard()
    cid = id(client)
    streak = g["clean_streak"].get(cid, 0) + 1
    if streak >= 40:
        g["clean_streak"][cid] = 0
        cur_pace = g["pace"].get(cid, base_gap)
        if cur_pace > base_gap:
            g["pace"][cid] = max(base_gap, cur_pace * 0.85)
    else:
        g["clean_streak"][cid] = streak


async def _tg_pace_client(client, base_gap: float = 0.65, stop_check=None):
    """Serializes bursts per client, respects active cooldowns, and adds ±18% jitter."""
    g = _tg_get_rate_guard()
    cid = id(client)
    lock = g["locks"].setdefault(cid, asyncio.Lock())
    async with lock:
        rem_cd = g["cooldowns"].get(cid, 0.0) - time.time()
        if rem_cd > 0:
            end_at = time.monotonic() + rem_cd
            while time.monotonic() < end_at:
                if stop_check and stop_check():
                    return
                await asyncio.sleep(min(0.5, end_at - time.monotonic()))
        gap = max(base_gap, g["pace"].get(cid, base_gap)) * random.uniform(0.85, 1.18)
        elapsed = time.monotonic() - g["last_rpc"].get(cid, 0.0)
        if elapsed < gap:
            await asyncio.sleep(gap - elapsed)
        g["last_rpc"][cid] = time.monotonic()


def _music_trim_ram(aggressive: bool = False):
    """Releases freed Python + glibc heap pages back to Linux and evicts idle caches under pressure."""
    try:
        high_mem = aggressive
        if not high_mem and "psutil" in globals():
            high_mem = psutil.virtual_memory().percent >= 76.0
        if high_mem:
            MUSIC_FAST_START_CACHE.clear()
            MUSIC_TAG_SLICE_CACHE.clear()
            MUSIC_TAIL_SLICE_CACHE.clear()
            MUSIC_ARTWORK_CACHE.clear()
        gc.collect()
        if _LIBC_TRIM is not None:
            _LIBC_TRIM.malloc_trim(0)
    except Exception:
        pass


async def _music_sleep_floodwait(wait_sec: int, owner_id: int = 0, client=None):
    wait_sec = max(1, int(wait_sec))
    pad = random.randint(2, 5)
    total_wait = wait_sec + pad
    unlock_ts = time.time() + total_wait
    if client is not None:
        _tg_mark_client_flood(client, wait_sec)
    MUSIC_STATE["flood_wait_until"] = max(MUSIC_STATE.get("flood_wait_until", 0.0), unlock_ts)
    if owner_id and "USER_FLOOD_LOCKS" in globals():
        USER_FLOOD_LOCKS[owner_id].set_lock(total_wait)
    if total_wait >= 60:
        _music_trim_ram(aggressive=True)
    logger.warning(f"⏳ [MusicAddon] FloodWait cooldown for {total_wait}s (base {wait_sec}s + {pad}s jitter)...")
    await _music_interruptible_sleep(total_wait)
    if time.time() >= MUSIC_STATE.get("flood_wait_until", 0.0):
        MUSIC_STATE["flood_wait_until"] = 0.0

async def _music_wait_user_flood_lock(owner_id: int):
    if owner_id and "USER_FLOOD_LOCKS" in globals():
        rem = USER_FLOOD_LOCKS[owner_id].locked_until - time.time()
        if rem > 0:
            MUSIC_STATE["flood_wait_until"] = max(MUSIC_STATE.get("flood_wait_until", 0.0), USER_FLOOD_LOCKS[owner_id].locked_until)
            await _music_interruptible_sleep(rem)
            if time.time() >= MUSIC_STATE.get("flood_wait_until", 0.0):
                MUSIC_STATE["flood_wait_until"] = 0.0

def _make_track_id(chat_id: int, msg_id: int, zip_idx=None) -> str:
    base = f"{str(int(chat_id)).replace('-', 'n')}_{int(msg_id)}"
    return f"{base}_z{int(zip_idx)}" if zip_idx is not None else base


def _m_parse_split_info(filename: str, caption: str = ""):
    """
    Returns (norm_group_key, part_num, stripped_name, is_zip) for:
      - trailing splits: .zip.001, .zip.01, .flac.001, .dsf.001 (filename OR caption)
      - bot-renamed splits: _part001.zip, .part001.zip, _part001.flac, .part01.dsf
    """
    def _match_line(text: str):
        s = re.sub(r"^[^\w\[(\"]+", "", _music_decode_percent(text or "").strip())
        if not s:
            return None
        m = _M_TRAILING_SPLIT_RE.search(s)
        if m:
            ext, pnum = m.group(1).lower(), int(m.group(2))
            if pnum > 0:
                stripped = s[:m.start()] + "." + ext
                norm_key = _M_NORM_SPLIT_RE.sub(".", stripped).strip(".").lower()
                return norm_key, pnum, stripped, (ext == "zip")
        m2 = _M_PART_BEFORE_EXT_RE.search(s)
        if m2:
            pnum, ext = int(m2.group(1)), m2.group(2).lower()
            if pnum > 0:
                stripped = s[:m2.start()] + "." + ext
                norm_key = _M_NORM_SPLIT_RE.sub(".", stripped).strip(".").lower()
                return norm_key, pnum, stripped, (ext == "zip")
        return None

    if caption:
        for line in str(caption).splitlines():
            hit = _match_line(line)
            if hit:
                return hit
    if filename:
        return _match_line(filename)
    return None


def _music_is_zip_filename(fname: str, caption: str = "") -> bool:
    sp = _m_parse_split_info(fname, caption)
    if sp:
        return bool(sp[3])
    low = str(fname or "").lower().strip()
    return low.endswith(".zip")


def _m_is_split_audio_any(fname: str, caption: str = "") -> bool:
    sp = _m_parse_split_info(fname, caption)
    return bool(sp and not sp[3])


def _music_guess_mime(ext: str, is_atmos: bool = False, fallback_mime: str = None) -> str:
    if is_atmos:
        return "audio/mp4"
    e = str(ext or "").lower().lstrip(".")
    if e in MUSIC_EXT_TO_MIME:
        return MUSIC_EXT_TO_MIME[e]
    if fallback_mime and str(fallback_mime).lower().startswith("audio/"):
        return fallback_mime
    return "application/octet-stream"


def _make_source_key(chat_id: int, topic_id=None) -> str:
    return f"{int(chat_id)}/{int(topic_id)}" if topic_id is not None else str(int(chat_id))


def _music_record_request(entry):
    MUSIC_RECENT_REQUESTS.insert(0, entry)
    if len(MUSIC_RECENT_REQUESTS) > 50:
        MUSIC_RECENT_REQUESTS.pop()


def _music_cors_headers(extra=None):
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, POST, OPTIONS, PROPFIND",
        "Access-Control-Allow-Headers": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges, Content-Type, ETag",
    }
    if extra:
        headers.update(extra)
    return headers


def _music_format_artist(artist_str):
    if not artist_str or str(artist_str).strip().lower() == "unknown artist":
        return "Unknown Artist"
    formatted = str(artist_str)
    for pat, repl in MUSIC_COMPOSER_DUOS:
        formatted = pat.sub(repl, formatted)
    formatted = re.sub(r"\s+[-\u2013\u2014]+\s+", ", ", formatted)
    return formatted.strip() or "Unknown Artist"


def _music_extract_core_title(title):
    if not title:
        return ""
    clean = str(title).lower()
    clean = _BRACKETED_RE.sub(" ", clean)
    clean = _NOISE_WORDS_RE.sub(" ", clean)
    clean = _VERSION_SUFFIX_RE.sub(" ", clean)
    clean = re.sub(r"[^\w\s]", " ", clean, flags=re.UNICODE)
    return re.sub(r"\s+", " ", clean).strip()


def _music_normalize_title(t):
    if not t:
        return ""
    s = str(t).lower()
    s = _NORM_STRIP_PAREN_RE.sub("", s)
    s = _NORM_STRIP_BRACK_RE.sub("", s)
    s = _NORM_STRIP_DASH_RE.sub("", s)
    s = re.sub(r"[^\w\s]", "", s)
    return re.sub(r"\s+", " ", s).strip()


def _music_get_core_title_dedupe(s):
    if not s:
        return ""
    if any(sep in s for sep in (" - ", " \u2013 ", " \u2014 ")):
        parts = re.split(r"\s+[-\u2013\u2014]+\s+", s)
        return _music_normalize_title(parts[-1])
    return _music_normalize_title(s)


def _music_normalize_artist(a):
    if not a or str(a).lower() == "unknown artist":
        return ""
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", str(a).lower())).strip()


def _music_extract_version_tag(title):
    if not title:
        return ""
    m = _VERSION_TAG_RE.search(str(title))
    return re.sub(r"[^\w]", "", m.group(0).lower()) if m else ""


def _music_index_keywords(track):
    for k in ("format", "mimeType", "source_key", "sourceFolder", "qualityFolder", "quality", "artist", "album", "tag_source"):
        v = track.get(k)
        if isinstance(v, str) and v:
            track[k] = sys.intern(v)
    track.pop("_search_words", None)
    track.pop("_search_words_list", None)
    parts = [
        str(track.get("title") or "").lower(),
        str(track.get("artist") or "").lower(),
        str(track.get("album") or "").lower(),
    ]
    if track.get("isrc"):
        parts.append(str(track["isrc"]).lower().strip())
    track["_search_full_text"] = " ".join(p for p in parts if p)
    return track

def _music_strip_internal_fields(track):
    return {k: v for k, v in track.items() if not k.startswith("_") and v is not None}


_MUSIC_PCT_RE = re.compile(r"%[0-9A-Fa-f]{2}")


def _music_decode_percent(text):
    if not text:
        return text
    s = str(text)
    for _ in range(2):
        if not _MUSIC_PCT_RE.search(s):
            break
        decoded = unquote(s)
        if decoded == s:
            break
        s = decoded
    return s


def _music_sanitize_webdav(name):
    cleaned = _music_decode_percent(name or "")
    return re.sub(r"\s+", " ", re.sub(r'[/\\?%*:|"<>]', "_", cleaned)).strip()


def _music_webdav_album(track):
    if track.get("_webdav_album"):
        return track["_webdav_album"]
    album = _music_sanitize_webdav(track.get("album") or "") or "Singles"
    track["_webdav_album"] = album
    return album


def _music_webdav_ext(track):
    fname = str(track.get("fileName") or "")
    if "." in fname:
        orig_ext = fname.rsplit(".", 1)[-1].lower()
        if orig_ext in MUSIC_AUDIO_EXTS:
            return orig_ext
    fmt = (track.get("format") or "flac").lower()
    if fmt in ("alac", "eac3-joc", "360ra") or track.get("isAtmos") or track.get("is360"):
        return "m4a"
    return fmt or "flac"


def _music_get_source_folder_name(source_key=None, chat_id=None, fallback_saved=None):
    sources = (MUSIC_STATE.get("config") or {}).get("sources", [])
    skey = str(source_key or "")
    cid_str = str(chat_id or "")
    for src in sources:
        if skey and str(src.get("key") or "") == skey:
            return _music_sanitize_webdav(src.get("title") or skey) or "Music Library"
    for src in sources:
        if cid_str and str(src.get("chat_id") or "") == cid_str:
            return _music_sanitize_webdav(src.get("title") or cid_str) or "Music Library"
    if fallback_saved:
        return _music_sanitize_webdav(fallback_saved) or "Music Library"
    return _music_sanitize_webdav(f"Chat {cid_str}" if cid_str else "Music Library")


def _music_classify_quality_folder(track) -> str:
    fmt = (track.get("format") or "").lower()
    fname = str(track.get("fileName") or "")
    ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else ""
    q_txt = str(track.get("quality") or "").lower()
    title = str(track.get("title") or "")
    bd = int(track.get("bitDepth") or 0)
    sr = int(track.get("sampleRate") or 0)
    is_hires = (bd > 16) or (sr > 48000)

    # 1. DSD
    if fmt in ("dsf", "dff") or ext in ("dsf", "dff") or "dsd" in q_txt:
        return "01 - DSD (DSF & DFF)"

    # 2. 360 & Spatial variants
    if (
        track.get("is360")
        or fmt in ("360ra", "mha1", "mhm1")
        or ext in ("mha1", "mhm1")
        or MUSIC_360RA_RE.search(fname)
        or MUSIC_360RA_RE.search(title)
    ):
        return "02 - Sony 360 Reality Audio"
    if (
        track.get("isSpatial360")
        or (not track.get("isAtmos") and (MUSIC_SPATIAL_360_RE.search(fname) or MUSIC_SPATIAL_360_RE.search(title)))
    ):
        return "03 - Spatial & 360 Audio"

    # 3. Dolby & Surround variants
    if fmt == "truehd-atmos" or (track.get("isAtmos") and (fmt in ("thd", "mlp") or ext in ("thd", "mlp") or "truehd" in q_txt)):
        return "04 - Dolby Atmos (TrueHD)"
    if fmt == "ac4" or ext == "ac4":
        return "06 - Dolby AC-4"
    if track.get("isAtmos") or fmt == "eac3-joc" or "dolby atmos" in q_txt:
        return "05 - Dolby Atmos (E-AC-3 JOC)"
    if fmt in ("eac3", "ec3") or ext in ("eac3", "ec3"):
        return "07 - Dolby Digital Plus (E-AC-3)"
    if fmt == "ac3" or ext == "ac3":
        return "08 - Dolby Digital (AC-3)"
    if fmt in ("dts", "dtshd", "thd", "mlp") or ext in ("dts", "dtshd", "thd", "mlp"):
        return "09 - DTS & TrueHD"

    # 4. Separate Lossless & Hi-Res buckets by codec
    if fmt == "flac" or ext == "flac":
        return "10 - FLAC Hi-Res" if is_hires else "11 - FLAC Lossless"
    if fmt == "alac" or ext == "alac":
        return "12 - ALAC Hi-Res" if is_hires else "13 - ALAC Lossless"
    if fmt in ("wav", "aiff") or ext in ("wav", "aiff", "aif", "aifc"):
        return "14 - WAV & AIFF Hi-Res" if is_hires else "15 - WAV & AIFF Lossless"
    if fmt in MUSIC_LOSSLESS_FORMATS or ext in MUSIC_LOSSLESS_FORMATS or fmt in ("mka", "caf", "au", "snd") or ext in ("mka", "caf", "au", "snd"):
        return "16 - Other Lossless Hi-Res" if is_hires else "17 - Other Lossless"

    # 5. Lossy formats
    if fmt in ("aac", "m4a", "m4b", "m4p") or ext in ("aac", "m4a", "m4b", "m4p"):
        return "18 - AAC & M4A"
    if fmt in ("mp3", "mp2", "mp1") or ext in ("mp3", "mp2", "mp1"):
        return "19 - MP3"
    if fmt in ("opus", "ogg", "oga", "spx") or ext in ("opus", "ogg", "oga", "spx"):
        return "20 - Opus & Ogg"
    return "21 - Other Audio"

def _music_dir_id(prefix: str, *parts: str) -> str:
    raw_k = "::".join(parts)
    return f"{prefix}_{hashlib.md5(raw_k.encode('utf-8')).hexdigest()[:12]}"

def _music_refresh_source_chat_set():
    uid = get_current_tenant_uid() or int(MUSIC_STATE.get("owner_user_id") or 0)
    for cid in list(_MUSIC_CHAT_TENANTS.keys()):
        _MUSIC_CHAT_TENANTS[cid].discard(uid)
        if not _MUSIC_CHAT_TENANTS[cid]:
            _MUSIC_CHAT_TENANTS.pop(cid, None)
    cfg = MUSIC_STATE.get("config") or {}
    if cfg.get("enabled") and cfg.get("auto_scan_new", True):
        for src in cfg.get("sources", []):
            if src.get("enabled", True) and src.get("chat_id"):
                _MUSIC_CHAT_TENANTS.setdefault(int(src["chat_id"]), set()).add(uid)
    MUSIC_SOURCE_CHAT_IDS.clear()
    MUSIC_SOURCE_CHAT_IDS.update(_MUSIC_CHAT_TENANTS.keys())

# ------------------------------------------------------------------------------
# Audio Metadata & Atmos Binary Inspection
# ------------------------------------------------------------------------------

def _has_eac3_sync_words(buf: bytes) -> bool:
    n = len(buf)
    if n < 200:
        return False
    for i in range(n - 200):
        if buf[i] == 0x0B and buf[i + 1] == 0x77:
            strmtyp = (buf[i + 2] >> 6) & 0x03
            if strmtyp <= 2:
                frmsiz = ((buf[i + 2] & 0x07) << 8) | buf[i + 3]
                frame_bytes = (frmsiz + 1) * 2
                if 96 <= frame_bytes <= 4096 and (i + frame_bytes + 1) < n:
                    if buf[i + frame_bytes] == 0x0B and buf[i + frame_bytes + 1] == 0x77:
                        return True
    return False


def _parse_mp4_duration(buf: bytes):
    if not buf or len(buf) < 32:
        return None
    idx = buf.find(b"mvhd")
    if idx == -1 or idx + 24 > len(buf):
        return None
    try:
        version = buf[idx + 4]
        if version == 0 and idx + 24 <= len(buf):
            timescale = int.from_bytes(buf[idx + 16:idx + 20], "big")
            dur_val = int.from_bytes(buf[idx + 20:idx + 24], "big")
        elif version == 1 and idx + 36 <= len(buf):
            timescale = int.from_bytes(buf[idx + 24:idx + 28], "big")
            dur_val = int.from_bytes(buf[idx + 28:idx + 36], "big")
        else:
            return None
        if timescale and dur_val:
            sec = round(dur_val / timescale)
            if 0 < sec < 86400:
                return sec
    except Exception:
        pass
    return None


def _parse_alac_config_sync(buf: bytes):
    """Reads exact ALAC bitDepth (16/24/32) and sampleRate from MP4 ALACSpecificConfig in head or tail chunks."""
    out = {}
    if not buf:
        return out
    idx = buf.find(b"\x00\x00\x00\x24alac\x00\x00\x00\x00")
    if idx != -1 and idx + 36 <= len(buf):
        cfg = buf[idx + 12:idx + 36]
        bd = cfg[5]
        sr = int.from_bytes(cfg[20:24], "big")
        if bd in (16, 20, 24, 32):
            out["bitDepth"] = bd
        if 8000 <= sr <= 384000:
            out["sampleRate"] = sr
    return out


def _parse_flac_blocks_sync(buf: bytes, has_magic: bool = True):
    """Parses FLAC STREAMINFO & VORBIS_COMMENT directly even when a large PICTURE block is truncated."""
    out = {}
    if not buf or len(buf) < 8:
        return out
    if has_magic:
        if buf[:4] != b"fLaC":
            return out
        pos = 4
    else:
        pos = 0
    n = len(buf)
    while pos + 4 <= n:
        hdr = buf[pos]
        is_last = bool(hdr & 0x80)
        btype = hdr & 0x7F
        blen = int.from_bytes(buf[pos + 1:pos + 4], "big")
        pos += 4
        if pos + blen > n:
            if btype == 6 and "title" not in out:
                out["_flac_next_offset"] = pos + blen
            break
        block = buf[pos:pos + blen]
        if btype == 0 and len(block) >= 18:
            val64 = int.from_bytes(block[10:18], "big")
            sr = (val64 >> 44) & 0xFFFFF
            bd = ((val64 >> 36) & 0x1F) + 1
            total_samples = val64 & 0xFFFFFFFFF
            if sr > 0:
                out["sampleRate"] = sr
                if total_samples > 0:
                    out["duration"] = round(total_samples / sr)
            if 4 <= bd <= 32:
                out["bitDepth"] = bd
        elif btype == 4 and len(block) >= 8:
            try:
                vlen = int.from_bytes(block[0:4], "little")
                off = 4 + vlen
                if off + 4 <= len(block):
                    count = int.from_bytes(block[off:off + 4], "little")
                    off += 4
                    artists = []
                    album_artist = None
                    for _ in range(min(count, 256)):
                        if off + 4 > len(block):
                            break
                        clen = int.from_bytes(block[off:off + 4], "little")
                        off += 4
                        if off + clen > len(block):
                            break
                        item = block[off:off + clen].decode("utf-8", errors="ignore")
                        off += clen
                        if "=" in item:
                            k, v = item.split("=", 1)
                            kl, v = k.strip().lower(), v.strip()
                            if not v:
                                continue
                            if kl == "title" and "title" not in out:
                                out["title"] = v
                            elif kl == "artist":
                                if v not in artists:
                                    artists.append(v)
                            elif kl in ("albumartist", "album artist") and not album_artist:
                                album_artist = v
                            elif kl == "album" and "album" not in out:
                                out["album"] = v
                            elif kl == "isrc" and "isrc" not in out:
                                out["isrc"] = v.upper()
                    if artists:
                        out["artist"] = ", ".join(artists)
                    elif album_artist:
                        out["artist"] = album_artist
            except Exception:
                pass
        pos += blen
        if is_last:
            break
    return out


def _parse_mp4_atoms_sync(buf: bytes):
    """Extracts title/artist/album/isrc from an MP4/M4A ilst atom in either head or tail chunks."""
    out = {}
    if not buf:
        return out
    ilst_idx = buf.find(b"ilst")
    if ilst_idx < 4:
        return out
    ilst_size = int.from_bytes(buf[ilst_idx - 4:ilst_idx], "big")
    ilst_end = min(len(buf), ilst_idx - 4 + ilst_size) if ilst_size >= 8 else len(buf)
    pos = ilst_idx + 4
    tag_map = {b"\xa9nam": "title", b"\xa9ART": "artist", b"aART": "albumartist", b"\xa9alb": "album"}
    album_artist = None
    while pos + 8 <= ilst_end:
        asize = int.from_bytes(buf[pos:pos + 4], "big")
        atype = buf[pos + 4:pos + 8]
        if asize < 8 or pos + asize > ilst_end:
            break
        body = buf[pos + 8:pos + asize]
        if atype in tag_map:
            d_idx = body.find(b"data")
            if d_idx >= 4 and d_idx + 12 <= len(body):
                d_size = int.from_bytes(body[d_idx - 4:d_idx], "big")
                val = body[d_idx + 12:min(len(body), d_idx - 4 + d_size)].decode("utf-8", errors="ignore").strip("\x00 ").strip()
                if val:
                    field = tag_map[atype]
                    if field == "albumartist":
                        album_artist = album_artist or val
                    elif field not in out:
                        out[field] = val
        elif atype == b"----" and b"isrc" in body.lower():
            d_idx = body.find(b"data")
            if d_idx >= 4 and d_idx + 12 <= len(body):
                d_size = int.from_bytes(body[d_idx - 4:d_idx], "big")
                val = body[d_idx + 12:min(len(body), d_idx - 4 + d_size)].decode("utf-8", errors="ignore").strip("\x00 ").strip()
                if val and "isrc" not in out:
                    out["isrc"] = val.upper()
        pos += asize
    if "artist" not in out and album_artist:
        out["artist"] = album_artist
    return out


def _parse_audio_header_sync(header_buf: bytes, file_name: str):
    out = {}
    if not header_buf:
        return out

    # 1. Native FLAC parser first (immune to >128KB embedded cover art truncation)
    if header_buf[:4] == b"fLaC":
        out.update(_parse_flac_blocks_sync(header_buf, has_magic=True))

    # 2. Mutagen parser (fills any remaining fields across MP3/M4A/OGG/Opus/WV/APE/AIFF/WMA/etc.)
    try:
        bio = io.BytesIO(header_buf)
        bio.name = file_name or "track.flac"
        mf = MutagenFile(bio)
    except Exception:
        mf = None

    if mf is not None:

        info = getattr(mf, "info", None)
        if info:
            if getattr(info, "sample_rate", None):
                out["sampleRate"] = int(info.sample_rate)
            if getattr(info, "bits_per_sample", None):
                out["bitDepth"] = int(info.bits_per_sample)
            if getattr(info, "length", None) and info.length > 0:
                out["duration"] = round(float(info.length))
            if getattr(info, "bitrate", None) and info.bitrate > 0:
                out["bitrate"] = round(float(info.bitrate) / 1000.0)
            codec_desc = getattr(info, "codec_description", None) or getattr(info, "codec", None)
            if codec_desc:
                out["codec"] = str(codec_desc)

        tags = getattr(mf, "tags", None)
        if tags:
            def _first_tag(keys):
                for k in keys:
                    if k in tags:
                        val = tags[k]
                        if isinstance(val, list) and val:
                            val = val[0]
                        if hasattr(val, "text"):
                            val = val.text[0] if isinstance(val.text, list) and val.text else val.text
                        if isinstance(val, bytes):
                            val = val.decode("utf-8", errors="ignore")
                        s = str(val).strip()
                        if s:
                            return s
                return None

            for field, keys in (
                ("title", ["title", "TITLE", "TIT2", "\xa9nam"]),
                ("artist", ["artist", "ARTIST", "TPE1", "\xa9ART", "albumartist", "aART"]),
                ("album", ["album", "ALBUM", "TALB", "\xa9alb"]),
                ("isrc", ["isrc", "ISRC", "TSRC", "----:com.apple.iTunes:ISRC", "----:com.apple.iTunes:isrc"]),
            ):
                val = _first_tag(keys)
                if val and field not in out:
                    out[field] = val.upper() if field == "isrc" else val

    # 3. Raw MP4 ilst & ID3v2 fallbacks when Mutagen fails on a truncated stream slice
    if "title" not in out or "artist" not in out:
        if b"ilst" in header_buf:
            for k, v in _parse_mp4_atoms_sync(header_buf).items():
                out.setdefault(k, v)
        elif header_buf[:3] == b"ID3":
            for k, v in _parse_audio_tail_tags_sync(header_buf).items():
                out.setdefault(k, v)
    return out

def _parse_audio_tail_tags_sync(tail_buf: bytes):
    """Extracts ID3v2 (DSF/AIFF/WAV) or APEv2 (WavPack/APE/Musepack) tags stored at the end of a file."""
    out = {}
    if not tail_buf:
        return out
    tags = None
    try:
        id3_pos = tail_buf.find(b"ID3")
        if id3_pos != -1:
            from mutagen.id3 import ID3
            tags = ID3(io.BytesIO(tail_buf[id3_pos:]))
        elif b"APETAGEX" in tail_buf:
            from mutagen.apev2 import APEv2
            tags = APEv2(io.BytesIO(tail_buf))
    except Exception:
        return out

    if not tags:
        return out

    def _first(keys):
        for k in keys:
            if k in tags:
                val = tags[k]
                if isinstance(val, list) and val:
                    val = val[0]
                if hasattr(val, "text"):
                    val = val.text[0] if isinstance(val.text, list) and val.text else val.text
                if isinstance(val, bytes):
                    val = val.decode("utf-8", errors="ignore")
                s = str(val).strip()
                if s:
                    return s
        return None

    for field, keys in (
        ("title", ["title", "TITLE", "Title", "TIT2"]),
        ("artist", ["artist", "ARTIST", "Artist", "TPE1", "Album Artist", "ALBUMARTIST"]),
        ("album", ["album", "ALBUM", "Album", "TALB"]),
        ("isrc", ["isrc", "ISRC", "TSRC"]),
    ):
        val = _first(keys)
        if val:
            out[field] = val.upper() if field == "isrc" else val
    return out


def _music_is_zip_message(msg):
    if not msg or getattr(msg, "empty", False) or getattr(msg, "video", None):
        return False
    doc = getattr(msg, "document", None)
    if not doc:
        return False
    fname = getattr(doc, "file_name", None) or ""
    cap = getattr(msg, "caption", None) or getattr(msg, "text", None) or ""
    return _music_is_zip_filename(fname, cap) and int(getattr(doc, "file_size", 0) or 0) >= 64


def _music_is_audio_message(msg):
    if not msg or getattr(msg, "empty", False) or getattr(msg, "video", None):
        return False
    media = getattr(msg, "audio", None) or getattr(msg, "document", None)
    if not media:
        return False
    mime = (getattr(media, "mime_type", None) or "").lower()
    fname = getattr(media, "file_name", None) or ""
    cap = getattr(msg, "caption", None) or getattr(msg, "text", None) or ""
    if _m_is_split_audio_any(fname, cap):
        return int(getattr(media, "file_size", 0) or 0) > 0
    ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else ""
    if ext in MUSIC_VIDEO_EXTS:
        return False
    if ext in MUSIC_AUDIO_EXTS:
        return True
    if mime.startswith("video/"):
        return False
    if getattr(msg, "audio", None):
        return True
    return mime.startswith("audio/") or mime in ("application/ogg", "application/x-flac")

async def _music_sniff_once(client, chat_id, msg_id, offset, limit):
    """Single-attempt paced chunk pull that surfaces FloodWait immediately for bot rotation."""
    chunk_size = 1048576
    chunk_index = offset // chunk_size
    skip_bytes = offset % chunk_size
    chunk_limit = max(1, (skip_bytes + limit + chunk_size - 1) // chunk_size)

    if not getattr(client, "is_connected", False):
        await client.connect()
    msg = await get_client_msg(client, chat_id, msg_id)
    data = bytearray()
    cur_skip = skip_bytes

    async def _pull():
        nonlocal cur_skip
        async with aclosing(client.stream_media(msg, offset=chunk_index, limit=chunk_limit)) as stream:
            async for chunk in stream:
                if cur_skip > 0:
                    if len(chunk) <= cur_skip:
                        cur_skip -= len(chunk)
                        continue
                    chunk = chunk[cur_skip:]
                    cur_skip = 0
                data.extend(chunk)
                if len(data) >= limit:
                    break

    await asyncio.wait_for(_pull(), timeout=45.0)
    return bytes(data[:limit])

_MUSIC_BOT_CHAT_ACCESS = {}  # (id(client), chat_id) -> bool
_MUSIC_BOT_PROBING = set()   # (id(client), chat_id) currently probing

async def _music_get_bot_pool(owner_id, chat_id, msg_id):
    """Uses dedicated USER_MUSIC_BOTS exclusively (unlimited bots, full speed); falls back only if empty/inaccessible."""
    music_map = globals().get("USER_MUSIC_BOTS") or {}
    candidates = [
        c for c in list(music_map.get(owner_id, []))
        if hasattr(c, "get_messages") and getattr(c, "is_connected", False)
    ]
    if candidates:
        cid_key = int(chat_id) if str(chat_id).lstrip("-").isdigit() else str(chat_id)
        known_valid = [c for c in candidates if _MUSIC_BOT_CHAT_ACCESS.get((id(c), cid_key)) is True]
        unknown = [c for c in candidates if (id(c), cid_key) not in _MUSIC_BOT_CHAT_ACCESS]

        async def _probe_one(c):
            pkey = (id(c), cid_key)
            _MUSIC_BOT_PROBING.add(pkey)
            try:
                await asyncio.wait_for(get_client_msg(c, chat_id, msg_id), timeout=5.0)
                _MUSIC_BOT_CHAT_ACCESS[pkey] = True
                return c
            except Exception as exc:
                err_u = str(exc).upper()
                if any(t in err_u for t in (
                    "CHANNEL_PRIVATE", "CHANNEL_INVALID", "PEER_ID_INVALID",
                    "USER_NOT_PARTICIPANT", "CHAT_ADMIN_REQUIRED",
                )):
                    _MUSIC_BOT_CHAT_ACCESS[pkey] = False
                return None
            finally:
                _MUSIC_BOT_PROBING.discard(pkey)

        if known_valid:
            for c in unknown:
                if (id(c), cid_key) not in _MUSIC_BOT_PROBING:
                    asyncio.create_task(_probe_one(c))
            return known_valid, False

        if unknown:
            tasks = [asyncio.create_task(_probe_one(c)) for c in unknown]
            pending = set(tasks)
            ready_bots = []
            while pending and not ready_bots:
                done, pending = await asyncio.wait(pending, timeout=5.5, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    break
                for dt in done:
                    try:
                        res_c = dt.result()
                        if res_c is not None:
                            ready_bots.append(res_c)
                    except Exception:
                        pass
            if ready_bots:
                # Let remaining probes complete in background to warm the rest of the pool
                return ready_bots, False

        valid = [c for c in candidates if _MUSIC_BOT_CHAT_ACCESS.get((id(c), cid_key)) is True]
        if valid:
            return valid, False
    return await _get_working_tg_pool(owner_id, chat_id, msg_id)


async def _music_sniff_chunk_with_pool(owner_id, chat_id, msg_id, offset, limit, fallback_client):
    """Bot-first header sniffer with CF-bot isolation, FloodWait rotation & safe pacing."""
    global _MUSIC_SNIFF_RR_IDX
    g = _tg_get_rate_guard()

    bots = []
    try:
        working, _ = await _music_get_bot_pool(owner_id, chat_id, msg_id)
        if working:
            bots = [c for c in working if c is not fallback_client]
    except Exception:
        pass

    # Protect Cloudflare streaming bots from background scan FloodWaits
    wp = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
    if bots and wp is not None and getattr(wp, "_cfg", {}).get("enabled"):
        cf_dedicated = {
            str(t).strip()
            for w in (wp._cfg.get("workers") or [])
            if w.get("enabled")
            for t in (w.get("bot_tokens") or [])
        }
        if cf_dedicated:
            isolated = [c for c in bots if str(getattr(c, "bot_token", "") or "").strip() not in cf_dedicated]
            if isolated:
                bots = isolated
        elif len(bots) >= 3:
            # Shared pool: keep first 3 bots clean for live CF streaming, scan only with the tail bots
            bots = bots[3:]

    # Round-robin scan bots first so User Session quota stays clean for GetHistory/GetReplies
    if bots:
        start_idx = _MUSIC_SNIFF_RR_IDX % len(bots)
        _MUSIC_SNIFF_RR_IDX += 1
        ordered = bots[start_idx:] + bots[:start_idx]
        if fallback_client and fallback_client not in ordered:
            ordered.append(fallback_client)
    elif fallback_client:
        ordered = [fallback_client]
    else:
        return b""

    for _round in range(3):
        now = time.time()
        healthy = [c for c in ordered if g["cooldowns"].get(id(c), 0.0) <= now]
        if not healthy:
            soonest = min(g["cooldowns"].get(id(c), now) for c in ordered)
            wait_s = max(2, int(soonest - now) + 1)
            await _music_sleep_floodwait(wait_s, owner_id=0)
            if MUSIC_STATE["stop_requested"]:
                return b""
            healthy = ordered

        for client in healthy:
            if MUSIC_STATE["stop_requested"]:
                return b""
            base_gap = 1.25 if (client is not fallback_client) else 1.60
            await _tg_pace_client(client, base_gap=base_gap, stop_check=lambda: MUSIC_STATE["stop_requested"])
            if MUSIC_STATE["stop_requested"]:
                return b""
            try:
                data = await _music_sniff_once(client, chat_id, msg_id, offset, limit)
                _tg_mark_client_ok(client, base_gap=base_gap)
                return data
            except Exception as exc:
                fw_s = _tg_extract_flood_seconds(exc)
                if fw_s > 0:
                    _tg_mark_client_flood(client, fw_s)
                    logger.warning(f"⏳ [MusicAddon] {getattr(client, 'name', 'client')} rate-limited ({fw_s}s) — rotating...")
                    continue
                err_u = str(exc).upper()
                if any(k in err_u for k in ("CHANNEL_PRIVATE", "CHANNEL_INVALID", "PEER_ID_INVALID", "USER_NOT_PARTICIPANT")):
                    if "_invalidate_tg_access" in globals():
                        try:
                            await _invalidate_tg_access(owner_id, chat_id, msg_id, client)
                        except Exception:
                            pass
                else:
                    logger.warning(f"[MusicAddon] Sniff failed on {getattr(client, 'name', 'client')} for {chat_id}/{msg_id}: {type(exc).__name__}: {exc}")
                continue

    return b""

async def _m_gather_split_parts_window(client, chat_id: int, seed_msg, seed_fname: str, seed_caption: str = "", meta_out: dict = None):
    """
    Jumble- & interleave-aware split gatherer supporting .zip.001/.flac.001 and _part001.* (up to 100 parts).
    Isolates back-to-back & interleaved same-name albums via media_group_id / caption / FIFO open-run tracking.
    """
    sp = _m_parse_split_info(seed_fname, seed_caption)
    if not sp or client is None:
        return None, 0, seed_fname, False
    norm_key, seed_pnum, stripped_name, is_zip = sp
    owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
    seed_id = int(seed_msg.id)
    found_by_mid = {}

    seed_med = getattr(seed_msg, "document", None) or getattr(seed_msg, "audio", None)
    seed_sz = int(getattr(seed_med, "file_size", 0) or 0) if seed_med else 0
    if seed_sz > 0:
        found_by_mid[seed_id] = {
            "part": seed_pnum,
            "size": seed_sz,
            "caption": seed_caption or "",
            "fname": seed_fname or "",
            "mgid": getattr(seed_msg, "media_group_id", None),
        }

    async def _scan_ids(id_list):
        if not id_list:
            return
        for _attempt in range(3):
            if MUSIC_STATE["stop_requested"]:
                return
            try:
                await _tg_pace_client(client, base_gap=0.75, stop_check=lambda: MUSIC_STATE["stop_requested"])
                if MUSIC_STATE["stop_requested"]:
                    return
                msgs = await client.get_messages(chat_id, id_list)
                _tg_mark_client_ok(client, base_gap=0.75)
                if not isinstance(msgs, list):
                    msgs = [msgs]
                for m in msgs:
                    if not m or getattr(m, "empty", False):
                        continue
                    med = getattr(m, "document", None) or getattr(m, "audio", None)
                    if not med:
                        continue
                    fn = getattr(med, "file_name", None) or ""
                    cap = getattr(m, "caption", None) or getattr(m, "text", None) or ""
                    inf = _m_parse_split_info(fn, cap)
                    if inf and inf[0] == norm_key:
                        sz = int(getattr(med, "file_size", 0) or 0)
                        if sz > 0:
                            found_by_mid[int(m.id)] = {
                                "part": inf[1],
                                "size": sz,
                                "caption": cap,
                                "fname": fn,
                                "mgid": getattr(m, "media_group_id", None),
                            }
                return
            except Exception as exc:
                fw_s = _tg_extract_flood_seconds(exc)
                if fw_s > 0:
                    await _music_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                    continue
                logger.warning(f"[MusicAddon] Split gather failed for {chat_id} near #{seed_msg.id}: {exc}")
                return

    def _cap_tag(cap_txt: str, fn_txt: str) -> str:
        if not cap_txt:
            return ""
        s = re.sub(r"\s+", " ", str(cap_txt).strip()).lower()
        fl = re.sub(r"\s+", " ", str(fn_txt or "").strip()).lower()
        if not s or s == fl or _m_parse_split_info(s, ""):
            return ""
        return s[:80]

    def _is_run_closed(r: dict) -> bool:
        if 1 not in r or len(r) < 2:
            return False
        max_p = max(r.keys())
        return r[max_p]["size"] < int(r[1]["size"] * 0.95)

    def _segment_runs():
        part_counts = {}
        for rec in found_by_mid.values():
            part_counts[rec["part"]] = part_counts.get(rec["part"], 0) + 1

        runs = []
        for mid in sorted(found_by_mid.keys()):
            rec = found_by_mid[mid]
            pnum, sz, mgid = rec["part"], rec["size"], rec.get("mgid")
            ctag = _cap_tag(rec.get("caption") or "", rec.get("fname") or "")
            entry = {"msg_id": mid, "size": sz, "caption": rec.get("caption") or "", "mgid": mgid, "ctag": ctag}

            target = None
            if mgid is not None:
                for r in runs:
                    if pnum not in r and any(v.get("mgid") == mgid for v in r.values()):
                        target = r
                        break

            if target is None and ctag:
                for r in reversed(runs):
                    if pnum not in r and any(v.get("ctag") == ctag for v in r.values()):
                        target = r
                        break

            if target is None:
                if pnum == 1:
                    elig = [
                        r for r in runs
                        if 1 not in r and (mid - max(v["msg_id"] for v in r.values())) <= 40
                    ]
                    if elig:
                        target = elig[-1]
                else:
                    elig = [
                        r for r in runs
                        if pnum not in r
                        and not _is_run_closed(r)
                        and (mid - max(v["msg_id"] for v in r.values())) <= 60
                        and (not ctag or not any(v.get("ctag") and v.get("ctag") != ctag for v in r.values()))
                    ]
                    if elig:
                        target = elig[0] if (len(elig) > 1 and part_counts.get(pnum, 0) > 1) else elig[-1]

            if target is None:
                target = {}
                runs.append(target)
            target[pnum] = entry

        for r_idx, r in enumerate(runs):
            if any(v["msg_id"] == seed_id for v in r.values()):
                return runs, r_idx, r
        return runs, -1, {}

    win_start = max(1, seed_id - _M_SPLIT_SCAN_WINDOW)
    win_end = seed_id + _M_SPLIT_SCAN_WINDOW
    await _scan_ids(list(range(win_start, win_end + 1)))

    back_misses = 0
    for _ in range(6):
        if MUSIC_STATE["stop_requested"] or win_start <= 1:
            break
        runs, r_idx, cur_run = _segment_runs()
        if not cur_run or 1 in cur_run or (r_idx > 0 and _is_run_closed(runs[r_idx - 1])):
            break
        prev_end = win_start - 1
        win_start = max(1, prev_end - _M_SPLIT_SCAN_WINDOW + 1)
        before_n = len(found_by_mid)
        await _scan_ids(list(range(win_start, prev_end + 1)))
        if len(found_by_mid) == before_n:
            back_misses += 1
            if back_misses >= 2:
                break
        else:
            back_misses = 0

    fwd_misses = 0
    for _ in range(8):
        if MUSIC_STATE["stop_requested"]:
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
        win_end = nxt_start + _M_SPLIT_SCAN_WINDOW - 1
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
        return None, 0, stripped_name, is_zip
    if nums != list(range(1, len(nums) + 1)):
        if isinstance(meta_out, dict):
            meta_out["fail_reason"] = f"Incomplete split sequence — found parts {nums} (missing gap/part 1)"
        logger.warning(f"[MusicAddon] Incomplete split '{stripped_name}' in {chat_id}: found parts {nums}")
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

async def _m_purge_stale_split_docs(chat_id: int, anchor_msg_id: int, parts_map: list):
    if not parts_map or len(parts_map) < 2:
        return
    stale_ids = [
        _make_track_id(chat_id, int(p["msg_id"]))
        for p in parts_map
        if int(p["msg_id"]) != int(anchor_msg_id)
    ]
    store = _music_store()
    found = [sid for sid in stale_ids if store.has_music_track(sid)]
    if found:
        await db.delete_music_tracks(found)

async def parse_music_track_message(msg, fallback_client, chat_id, topic_id=None, source_key="", skip_info: dict = None):
    if not _music_is_audio_message(msg):
        if isinstance(skip_info, dict):
            skip_info["reason"] = "Message did not pass audio file check"
        return None
    audio_obj = getattr(msg, "audio", None)
    doc_obj = getattr(msg, "document", None)
    media = audio_obj or doc_obj

    raw_fname = _music_decode_percent(getattr(media, "file_name", None) or f"file_{msg.id}")
    caption = msg.caption or msg.text or ""
    size_bytes = int(getattr(media, "file_size", 0) or 0)
    parts_map = None
    is_split_audio = False
    anchor_msg_id = int(msg.id)

    sp = _m_parse_split_info(raw_fname, caption)
    if sp and not sp[3]:
        if fallback_client is None:
            if isinstance(skip_info, dict):
                skip_info["reason"] = "Split audio requires active history client to gather parts"
            return None
        split_meta = {}
        stitched, stitched_sz, stripped_fn, _ = await _m_gather_split_parts_window(
            fallback_client, chat_id, msg, raw_fname, caption, meta_out=split_meta
        )
        if not stitched:
            if isinstance(skip_info, dict):
                skip_info["reason"] = split_meta.get("fail_reason") or "Incomplete split audio parts"
            return None
        parts_map = stitched
        size_bytes = stitched_sz
        is_split_audio = True
        anchor_msg_id = int(stitched[0]["msg_id"])
        file_name = stripped_fn
        for _p in parts_map:
            _music_store().add_music_msg_ref(int(chat_id), int(_p["msg_id"]), "split")
    else:
        file_name = raw_fname

    tid = _make_track_id(chat_id, anchor_msg_id)
    ext = file_name.rsplit(".", 1)[-1].lower() if "." in file_name else ""
    resolved_ext = ext or "mp3"
    fallback_title, fallback_artist = _music_parse_filename_fallback(file_name)
    has_artwork = bool(getattr(media, "thumbs", None))

    raw_tg_title = (getattr(audio_obj, "title", None) or "").strip()
    raw_tg_artist = (getattr(audio_obj, "performer", None) or "").strip()
    has_title_tag = bool(raw_tg_title)
    has_artist_tag = bool(raw_tg_artist and raw_tg_artist.lower() not in ("unknown", "unknown artist", "<unknown>"))
    tag_source = "telegram" if (has_title_tag or has_artist_tag) else "filename"

    title = raw_tg_title or fallback_title
    artist = raw_tg_artist or fallback_artist or "Unknown Artist"
    duration = int(getattr(audio_obj, "duration", 0) or 0) or None
    album = None
    sample_rate = None
    bit_depth = None
    isrc = None
    bitrate = None
    parsed_codec = None
    has_ec3_atom = False
    has_alac_atom = False
    has_360_atom = False
    has_ac4_atom = False

    is_mp4 = ext in ("m4a", "m4b", "m4p", "alac")
    should_sniff = (
        size_bytes > 0
        and (
            is_mp4
            or ext in ("flac", "wav", "wv", "ape", "aiff", "aif", "ogg", "opus", "wma", "asf", "mpc", "tta", "dsf", "dff", "ec3", "eac3", "ac3", "ac4", "dts", "dtshd", "thd", "mlp", "mha1", "mhm1")
            or not audio_obj
            or not has_title_tag
            or not has_artist_tag
        )
    )

    if should_sniff:
        try:
            owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
            async def _read_track_slice(off, length):
                if parts_map:
                    return await _music_read_parts_range(owner_id, chat_id, parts_map, off, length, fallback_client)
                return await _music_sniff_chunk_with_pool(owner_id, chat_id, anchor_msg_id, off, length, fallback_client)

            # Telegram downloads in 1 MB chunks anyway — keep the full 1 MB for FLAC/M4A/MP3 headers
            sniff_len = min(1048576, size_bytes)
            header_buf = await _read_track_slice(0, sniff_len)
            tail_buf = b""
            if header_buf:
                if is_mp4:
                    if any(atom in header_buf for atom in (b"mha1", b"mhm1", b"mhaC")):
                        has_360_atom = True
                    if any(atom in header_buf for atom in (b"ac-4", b"dac4")):
                        has_ac4_atom = True
                    if any(atom in header_buf for atom in (b"ec-3", b"dec3", b"damf", b"SpatialAudio")):
                        has_ec3_atom = True
                    elif b"alac" in header_buf:
                        has_alac_atom = True
                        alac_cfg = _parse_alac_config_sync(header_buf)
                        bit_depth = bit_depth or alac_cfg.get("bitDepth")
                        sample_rate = sample_rate or alac_cfg.get("sampleRate")
                    if not has_ec3_atom and not has_360_atom and not has_ac4_atom and _has_eac3_sync_words(header_buf):
                        has_ec3_atom = True
                    if not duration:
                        duration = _parse_mp4_duration(header_buf)
                    if size_bytes > sniff_len and b"moov" not in header_buf:
                        tail_len = min(524288, size_bytes)
                        tail_buf = await _read_track_slice(size_bytes - tail_len, tail_len)
                        if tail_buf:
                            if any(atom in tail_buf for atom in (b"mha1", b"mhm1", b"mhaC")):
                                has_360_atom = True
                            if any(atom in tail_buf for atom in (b"ac-4", b"dac4")):
                                has_ac4_atom = True
                            if any(atom in tail_buf for atom in (b"ec-3", b"dec3", b"damf", b"SpatialAudio")):
                                has_ec3_atom = True
                            elif b"alac" in tail_buf:
                                has_alac_atom = True
                                alac_cfg = _parse_alac_config_sync(tail_buf)
                                bit_depth = bit_depth or alac_cfg.get("bitDepth")
                                sample_rate = sample_rate or alac_cfg.get("sampleRate")
                            if not duration:
                                duration = _parse_mp4_duration(tail_buf)

                meta = await asyncio.to_thread(_parse_audio_header_sync, header_buf, file_name)

                # If a huge FLAC PICTURE block (>1MB) sits before VORBIS_COMMENT, jump right past it
                next_flac_off = meta.get("_flac_next_offset")
                if next_flac_off and (not meta.get("title") or not meta.get("artist")) and next_flac_off < size_bytes:
                    extra_len = min(131072, size_bytes - next_flac_off)
                    extra_buf = await _read_track_slice(next_flac_off, extra_len)
                    if extra_buf:
                        extra_meta = await asyncio.to_thread(_parse_flac_blocks_sync, extra_buf, False)
                        for k, v in extra_meta.items():
                            if not k.startswith("_") and k not in meta:
                                meta[k] = v

                # If M4A had moov at the tail, also extract ilst tags from tail_buf
                if is_mp4 and tail_buf and (not meta.get("title") or not meta.get("artist")):
                    for k, v in (await asyncio.to_thread(_parse_mp4_atoms_sync, tail_buf)).items():
                        meta.setdefault(k, v)

                if meta.get("title"):
                    title = meta["title"]
                    has_title_tag = True
                    tag_source = "header"
                if meta.get("artist") and meta["artist"].strip().lower() not in ("unknown", "unknown artist", "<unknown>"):
                    artist = meta["artist"]
                    has_artist_tag = True
                    tag_source = "header"
                if meta.get("album"):
                    album = meta["album"]
                if meta.get("isrc"):
                    isrc = meta["isrc"]
                if meta.get("sampleRate"):
                    sample_rate = meta["sampleRate"]
                if meta.get("bitDepth"):
                    bit_depth = meta["bitDepth"]
                if not duration and meta.get("duration"):
                    duration = meta["duration"]
                if meta.get("bitrate"):
                    bitrate = meta["bitrate"]
                if meta.get("codec"):
                    parsed_codec = meta["codec"]

                if (not has_title_tag or not has_artist_tag) and size_bytes > 131072 and ext in ("dsf", "dff", "aiff", "aif", "wav", "wv", "ape", "mpc"):
                    t_len = min(131072, size_bytes)
                    t_buf = await _read_track_slice(size_bytes - t_len, t_len)
                    if t_buf:
                        t_meta = await asyncio.to_thread(_parse_audio_tail_tags_sync, t_buf)
                        if t_meta.get("title") and not has_title_tag:
                            title = t_meta["title"]
                            has_title_tag = True
                            tag_source = "tail"
                        if t_meta.get("artist") and not has_artist_tag and t_meta["artist"].strip().lower() not in ("unknown", "unknown artist", "<unknown>"):
                            artist = t_meta["artist"]
                            has_artist_tag = True
                            tag_source = "tail"
                        if t_meta.get("album") and not album:
                            album = t_meta["album"]
                        if t_meta.get("isrc") and not isrc:
                            isrc = t_meta["isrc"]
        except Exception:
            pass

    if not duration:
        duration = await asyncio.to_thread(_music_store().find_music_duration_match, isrc, title)

    msg_text = msg.caption or msg.text or ""
    raw_kbps = round((size_bytes * 8) / (duration * 1000)) if (size_bytes and duration) else 0

    is_360 = bool(
        has_360_atom
        or ext in ("mha1", "mhm1")
        or MUSIC_360RA_RE.search(file_name)
        or MUSIC_360RA_RE.search(msg_text)
        or MUSIC_360RA_RE.search(title)
        or (parsed_codec and MUSIC_360RA_RE.search(parsed_codec))
    )
    is_ac4 = (not is_360) and bool(has_ac4_atom or ext == "ac4")
    is_atmos = (not is_360) and (not is_ac4) and bool(
        has_ec3_atom
        or MUSIC_ATMOS_RE.search(file_name)
        or MUSIC_ATMOS_RE.search(msg_text)
        or MUSIC_ATMOS_RE.search(title)
        or (parsed_codec and MUSIC_ATMOS_RE.search(parsed_codec))
        or (is_mp4 and 650 <= raw_kbps <= 950 and not has_alac_atom)
    )
    is_truehd_atmos = is_atmos and (ext in ("thd", "mlp") or "truehd" in (file_name + " " + msg_text + " " + (parsed_codec or "")).lower())
    is_spatial_360 = (not is_360) and (not is_atmos) and bool(
        MUSIC_SPATIAL_360_RE.search(file_name)
        or MUSIC_SPATIAL_360_RE.search(msg_text)
        or MUSIC_SPATIAL_360_RE.search(title)
    )

    fmt_name = MUSIC_EXT_TO_FORMAT.get(resolved_ext, resolved_ext)
    if is_360:
        fmt_name = "360ra" if fmt_name in ("m4a", "mha1", "mhm1") else fmt_name
        sample_rate = sample_rate or 48000
    elif is_ac4:
        fmt_name = "ac4"
        sample_rate = sample_rate or 48000
    elif is_truehd_atmos:
        fmt_name = "truehd-atmos"
        sample_rate = sample_rate or 48000
        bit_depth = bit_depth or 24
    elif is_atmos:
        fmt_name = "eac3-joc"
        sample_rate = sample_rate or 48000
        bit_depth = bit_depth or 16
    elif fmt_name == "m4a" and (
        has_alac_atom
        or (parsed_codec and "alac" in parsed_codec.lower())
        or raw_kbps > 500
        or bit_depth in (16, 20, 24, 32)
    ):
        fmt_name = "alac"
        bit_depth = bit_depth or (24 if raw_kbps > 2000 else 16)
        sample_rate = sample_rate or 48000

    if is_360:
        quality_text = "Sony 360 Reality Audio"
    elif is_spatial_360:
        quality_text = "Spatial & 360 Audio"
    elif is_ac4:
        quality_text = "Dolby AC-4"
    elif is_truehd_atmos:
        quality_text = "Dolby TrueHD Atmos"
    elif is_atmos:
        quality_text = "Dolby Atmos"
    elif fmt_name in ("dsf", "dff"):
        quality_text = f"DSD ({fmt_name.upper()}) Hi-Res"
    elif bit_depth and sample_rate:
        quality_text = f"{bit_depth}-bit / {sample_rate / 1000:.1f}kHz {fmt_name.upper()}"
    elif fmt_name in MUSIC_LOSSLESS_FORMATS:
        quality_text = f"16-bit / 44.1kHz {fmt_name.upper()} Lossless"
    else:
        quality_text = f"{fmt_name.upper()} ({raw_kbps or 320}kbps)"

    lower_txt = msg_text.lower()
    keep = any(flag in lower_txt for flag in ("/keep", "/ig", "#keep"))
    skey_final = source_key or _make_source_key(chat_id, topic_id)

    track = {
        "id": tid,
        "chat_id": int(chat_id),
        "msg_id": anchor_msg_id,
        "topic_id": int(topic_id) if topic_id is not None else None,
        "source_key": skey_final,
        "sourceFolder": _music_get_source_folder_name(skey_final, chat_id),
        "is_split_audio": True if is_split_audio else None,
        "split_parts_count": len(parts_map) if parts_map else None,
        "zip_parts": parts_map,
        "title": title or fallback_title,
        "artist": _music_format_artist(artist or "Unknown Artist"),
        "album": album,
        "duration": duration,
        "format": fmt_name,
        "sampleRate": sample_rate,
        "bitDepth": bit_depth,
        "bitrate": bitrate,
        "quality": quality_text,
        "isrc": isrc,
        "hasArtwork": has_artwork,
        "sizeBytes": size_bytes,
        "fileName": file_name,
        "mimeType": _music_guess_mime(resolved_ext, is_atmos=(is_atmos and not is_truehd_atmos), fallback_mime=getattr(media, "mime_type", None)),
        "isAtmos": True if is_atmos else None,
        "is360": True if is_360 else None,
        "isSpatial360": True if is_spatial_360 else None,
        "audioModes": ["SONY_360RA"] if is_360 else (["DOLBY_ATMOS"] if is_atmos else None),
        "audioMode": "SONY_360RA" if is_360 else ("DOLBY_ATMOS" if is_atmos else None),
        "tagged": bool(has_title_tag and has_artist_tag),
        "tag_source": tag_source,
        "keep": True if keep else None,
    }
    track["qualityFolder"] = _music_classify_quality_folder(track)
    return _music_index_keywords({k: v for k, v in track.items() if v is not None})

async def _music_read_parts_range(owner_id, chat_id, parts_map, off, length, fallback_client):
    """Reads an arbitrary byte slice across a single or split ZIP using the stream bot pool."""
    if length <= 0 or off < 0 or not parts_map:
        return b""
    total_sz = int(parts_map[-1]["end"])
    if off >= total_sz:
        return b""
    end = min(total_sz, off + length)
    buf = bytearray()
    for p in parts_map:
        if p["end"] <= off or p["start"] >= end:
            continue
        seg_start = max(off, p["start"])
        seg_len = min(end, p["end"]) - seg_start
        chunk = await _music_sniff_chunk_with_pool(
            owner_id, chat_id, int(p["msg_id"]), seg_start - p["start"], seg_len, fallback_client
        )
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf[:length])


def _music_parse_filename_fallback(display_name: str):
    stem = re.sub(r"\.[^.]+$", "", display_name or "").strip()
    stem = re.sub(r"^(?:\d{1,2}[-.])?\d{1,3}\s*[-._)]\s*", "", stem).strip()
    if " - " in stem:
        art, tit = stem.split(" - ", 1)
        if art.strip() and tit.strip():
            return tit.strip(), art.strip()
    return (stem or display_name or "Untitled"), "Unknown Artist"

def _m_u16(b, o): return int.from_bytes(b[o:o + 2], "little")
def _m_u32(b, o): return int.from_bytes(b[o:o + 4], "little")
def _m_u64(b, o): return int.from_bytes(b[o:o + 8], "little")


def _m_zip64_extra(extra, uncomp, comp, need_offset=False, offset=0):
    i = 0
    while i + 4 <= len(extra):
        hid, hsz = _m_u16(extra, i), _m_u16(extra, i + 2)
        body = extra[i + 4:i + 4 + hsz]
        if hid == 0x0001:
            vals = [_m_u64(body, j) for j in range(0, (len(body) // 8) * 8, 8)]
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


def _m_parse_local_zip_hdr(buf):
    if len(buf) < 30 or buf[:4] != b"PK\x03\x04":
        return None
    flag, method = _m_u16(buf, 6), _m_u16(buf, 8)
    comp, uncomp = _m_u32(buf, 18), _m_u32(buf, 22)
    nlen, elen = _m_u16(buf, 26), _m_u16(buf, 28)
    name = buf[30:30 + nlen].decode("utf-8", "ignore")
    extra = buf[30 + nlen:30 + nlen + elen]
    if uncomp == 0xFFFFFFFF or comp == 0xFFFFFFFF:
        uncomp, comp, _ = _m_zip64_extra(extra, uncomp, comp)
    return {
        "method": method,
        "name": name,
        "data_offset": 30 + nlen + elen,
        "size": uncomp,
        "comp_size": comp,
        "has_descriptor": bool(flag & 0x08),
    }


async def _m_read_zip64_central_directory(zip_read, zip_size: int):
    """ZIP64-aware Central Directory reader handling >4 GB archives and >256 KB multi-track CDs."""
    entries = []
    tail_len = min(262144, zip_size)
    tail_base = zip_size - tail_len
    tail = await zip_read(tail_base, tail_len)
    if not tail:
        return entries

    eocd = tail.rfind(b"PK\x05\x06")
    if eocd < 0 or eocd + 22 > len(tail):
        return entries

    cd_size = _m_u32(tail, eocd + 12)
    cd_offset = _m_u32(tail, eocd + 16)

    if cd_offset == 0xFFFFFFFF or cd_size == 0xFFFFFFFF:
        z64loc = tail.rfind(b"PK\x06\x07", 0, eocd)
        if z64loc >= 0 and z64loc + 20 <= len(tail):
            z64_off = _m_u64(tail, z64loc + 8)
            rel = z64_off - tail_base
            if 0 <= rel and rel + 56 <= len(tail):
                z64_buf = tail[rel:rel + 56]
            else:
                z64_buf = await zip_read(z64_off, 56)
            if len(z64_buf) >= 56 and z64_buf[:4] == b"PK\x06\x06":
                cd_size = _m_u64(z64_buf, 40)
                cd_offset = _m_u64(z64_buf, 48)

    if cd_size <= 0 or cd_offset < 0 or cd_offset >= zip_size:
        return entries

    rel_cd = cd_offset - tail_base
    if 0 <= rel_cd and rel_cd + cd_size <= len(tail):
        cd_buf = tail[rel_cd:rel_cd + cd_size]
    else:
        cd_buf = await zip_read(cd_offset, min(cd_size, 4 * 1024 * 1024))

    pos = 0
    while pos + 46 <= len(cd_buf) and cd_buf[pos:pos + 4] == b"PK\x01\x02":
        method = _m_u16(cd_buf, pos + 10)
        comp = _m_u32(cd_buf, pos + 20)
        uncomp = _m_u32(cd_buf, pos + 24)
        nlen = _m_u16(cd_buf, pos + 28)
        elen = _m_u16(cd_buf, pos + 30)
        clen = _m_u16(cd_buf, pos + 32)
        loc_off = _m_u32(cd_buf, pos + 42)
        name = cd_buf[pos + 46:pos + 46 + nlen].decode("utf-8", "ignore")
        extra = cd_buf[pos + 46 + nlen:pos + 46 + nlen + elen]
        if uncomp == 0xFFFFFFFF or comp == 0xFFFFFFFF or loc_off == 0xFFFFFFFF:
            uncomp, comp, loc_off = _m_zip64_extra(extra, uncomp, comp, need_offset=True, offset=loc_off)
        pos += 46 + nlen + elen + clen
        entries.append({
            "name": name,
            "method": method,
            "size": uncomp,
            "comp_size": comp,
            "loc_off": loc_off,
        })
    return entries


def _m_inspect_zip_tail_sig(tail: bytes):
    """Reads exact expected_total byte size & Entry #0 inner filename from a single tail part."""
    if not tail:
        return None
    eocd = tail.rfind(b"PK\x05\x06")
    if eocd < 0 or eocd + 22 > len(tail):
        return None
    cd_size = _m_u32(tail, eocd + 12)
    cd_offset = _m_u32(tail, eocd + 16)
    z64loc = tail.rfind(b"PK\x06\x07", 0, eocd)
    if cd_offset == 0xFFFFFFFF or cd_size == 0xFFFFFFFF:
        if z64loc < 0 or z64loc + 20 > len(tail):
            return None
        z64_off = _m_u64(tail, z64loc + 8)
        z64_rec = tail.rfind(b"PK\x06\x06", 0, z64loc)
        if z64_rec < 0 or z64_rec + 56 > len(tail):
            return None
        cd_size = _m_u64(tail, z64_rec + 40)
        cd_offset = _m_u64(tail, z64_rec + 48)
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
            nlen, elen, clen = _m_u16(cd_buf, pos + 28), _m_u16(cd_buf, pos + 30), _m_u16(cd_buf, pos + 32)
            loc_off = _m_u32(cd_buf, pos + 42)
            name = cd_buf[pos + 46:pos + 46 + nlen].decode("utf-8", "ignore")
            extra = cd_buf[pos + 46 + nlen:pos + 46 + nlen + elen]
            if loc_off == 0xFFFFFFFF:
                _, _, loc_off = _m_zip64_extra(extra, 0, 0, need_offset=True, offset=loc_off)
            if not first_name:
                first_name = name
            if loc_off == 0:
                first_name = name
                break
            pos += 46 + nlen + elen + clen
    return {"expected_total": int(expected_total), "first_name": first_name}


async def parse_music_zip_message(msg, fallback_client, chat_id, topic_id=None, source_key="", skip_info: dict = None):
    """
    ZIP64-aware multi-track audio archive inspector for single & split ZIPs (.zip, .zip.001, _part001.zip).
    Combines local-header + audio-tag sniff into ONE read per track (2x faster on multi-track albums).
    """
    if not _music_is_zip_message(msg):
        return []

    doc = msg.document
    zip_name = _music_decode_percent(getattr(doc, "file_name", None) or f"archive_{msg.id}.zip")
    zip_cap = msg.caption or msg.text or ""
    owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
    first_size = int(getattr(doc, "file_size", 0) or 0)

    split_meta = {}
    sp = _m_parse_split_info(zip_name, zip_cap)
    if sp and sp[3]:
        parts_map, total_zip_size, zip_name, _ = await _m_gather_split_parts_window(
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

    async def zip_read(off, length):
        return await _music_read_parts_range(owner_id, chat_id, parts_map, off, length, fallback_client)

    # 1. Fast PK magic check (skips MKV/MP4 videos renamed to .zip.001)
    magic = await zip_read(0, 4)
    if not magic.startswith(b"PK"):
        if isinstance(skip_info, dict):
            skip_info["reason"] = f"Invalid ZIP header (magic={magic!r}, {len(parts_map)} part(s))"
        return []

    # 2. Read full ZIP64-aware Central Directory (+ self-heal jumbled split ZIPs on miss)
    entries = await _m_read_zip64_central_directory(zip_read, total_zip_size)
    if not entries and len(parts_map) > 1:
        all_found = split_meta.get("all_found") or {}
        p1_mid = int(parts_map[0]["msg_id"])
        p1_sz = int(parts_map[0]["size"])
        lh0 = _m_parse_local_zip_hdr(await zip_read(0, 512))
        p1_inner_name = lh0["name"] if lh0 else ""
        cur_tail_mid = int(parts_map[-1]["msg_id"])

        cand_tails = [
            (m_id, rec) for m_id, rec in all_found.items()
            if m_id not in (p1_mid, cur_tail_mid) and rec["part"] >= 2
        ]
        cand_tails.sort(key=lambda kv: (0 if kv[1]["size"] < int(p1_sz * 0.98) else 1, abs(kv[0] - p1_mid)))

        for t_mid, t_rec in cand_tails[:8]:
            t_sz = int(t_rec["size"])
            t_len = min(262144, t_sz)
            t_buf = await _music_read_parts_range(
                owner_id, chat_id,
                [{"msg_id": t_mid, "start": 0, "end": t_sz, "size": t_sz}],
                t_sz - t_len, t_len, fallback_client,
            )
            sig = _m_inspect_zip_tail_sig(t_buf)
            if not sig:
                continue
            exp_tot = sig["expected_total"]
            rem_bytes = exp_tot - t_sz
            if rem_bytes <= 0 or p1_sz <= 0 or (rem_bytes % p1_sz) != 0:
                continue
            need_n = (rem_bytes // p1_sz) + 1
            if int(t_rec["part"]) != need_n:
                continue
            if p1_inner_name and sig.get("first_name") and sig["first_name"] != p1_inner_name:
                continue

            healed_mids = {1: (p1_mid, p1_sz), need_n: (t_mid, t_sz)}
            cur_by_p = {i + 1: (int(p["msg_id"]), int(p["size"])) for i, p in enumerate(parts_map)}
            ok_mid = True
            for pn in range(2, need_n):
                if pn in cur_by_p and cur_by_p[pn][1] == p1_sz and cur_by_p[pn][0] != t_mid:
                    healed_mids[pn] = cur_by_p[pn]
                else:
                    cands_p = [
                        (m_id, r["size"]) for m_id, r in all_found.items()
                        if r["part"] == pn and r["size"] == p1_sz and m_id not in (p1_mid, t_mid)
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
            entries = await _m_read_zip64_central_directory(zip_read, total_zip_size)
            if entries:
                logger.info(
                    f"🩹 [MusicAddon] Self-healed jumbled split ZIP ({zip_name}): "
                    f"matched tail #{t_mid} ({len(parts_map)} parts, {total_zip_size / (1024 * 1024):.1f} MB)"
                )
                break

    if not entries:
        if isinstance(skip_info, dict):
            skip_info["reason"] = f"Unreadable/truncated ZIP Central Directory ({len(parts_map)} part(s))"
        return []
       
    # Mark split parts as seen ONLY after ZIP structure is verified valid
    if len(parts_map) > 1:
        for _p in parts_map:
            _music_store().add_music_msg_ref(int(chat_id), int(_p["msg_id"]), "split")

    # 3. Collect all streamable STORED (0) & DEFLATE (8) audio tracks + per-folder original covers
    audio_entries = []
    covers_by_dir = {}
    unsupported_audio_count = 0

    for idx, e in enumerate(entries):
        raw_name = e.get("name") or ""
        if raw_name.endswith("/") or "__MACOSX/" in raw_name:
            continue
        base_file = raw_name.split("/")[-1].split("\\")[-1]
        if not base_file or base_file.startswith("._"):
            continue
        low_file = base_file.lower()
        ext = low_file.rsplit(".", 1)[-1] if "." in low_file else ""
        if ext in MUSIC_VIDEO_EXTS:
            continue

        method = int(e.get("method") or 0)
        uncomp = int(e.get("size") or 0)
        comp = int(e.get("comp_size") or uncomp)

        if ext in MUSIC_AUDIO_EXTS:
            if method in (0, 8) and uncomp > 0 and (method == 0 or comp > 0):
                audio_entries.append((idx, e, raw_name, base_file, ext))
            else:
                unsupported_audio_count += 1
        elif low_file.endswith(MUSIC_ZIP_COVER_EXTS) and method in (0, 8) and 0 < uncomp <= _M_ART_MAX_SINGLE_BYTES:
            priority = 0 if any(k in low_file for k in ("cover", "folder", "front", "album", "artwork")) else 1
            norm_p = raw_name.replace("\\", "/")
            c_dir = norm_p.rsplit("/", 1)[0].strip("/").lower() if "/" in norm_p else ""
            covers_by_dir.setdefault(c_dir, []).append((priority, e, low_file))

    if not audio_entries:
        if unsupported_audio_count > 0:
            note = f"Unsupported ZIP compression method on {unsupported_audio_count} audio file(s) (only STORED/DEFLATE supported)"
            if isinstance(skip_info, dict):
                skip_info["reason"] = note
        elif isinstance(skip_info, dict):
            samples = [
                (e.get("name") or "").split("/")[-1][:30]
                for e in entries[:4]
                if not (e.get("name") or "").endswith("/")
            ]
            skip_info["reason"] = f"ZIP contains 0 audio files ({len(entries)} entries; e.g. {', '.join(samples)})"
        if unsupported_audio_count > 0:
            logger.warning(f"📦 [MusicAddon] Skipped #{anchor_msg_id} '{zip_name}': {note}")
            MUSIC_STATE["recent_errors"].insert(0, {
                "source": source_key or str(chat_id),
                "source_key": source_key or str(chat_id),
                "msg_id": anchor_msg_id,
                "file": zip_name[:80],
                "error": note,
                "at": int(time.time()),
            })
            if len(MUSIC_STATE["recent_errors"]) > 50:
                del MUSIC_STATE["recent_errors"][50:]
        return []

    # 4. Resolve per-folder cover offsets (supports multi-album & multi-disc ZIPs, 0% compression)
    resolved_covers = {}
    for c_dir, c_list in list(covers_by_dir.items())[:50]:
        c_list.sort(key=lambda x: x[0])
        _, cov_entry, cov_low = c_list[0]
        cov_loc = int(cov_entry["loc_off"])
        cov_lh = _m_parse_local_zip_hdr(await zip_read(cov_loc, min(4096, total_zip_size - cov_loc)))
        if cov_lh:
            cov_off = cov_loc + cov_lh["data_offset"]
            cov_method = int(cov_entry.get("method") or 0)
            cov_uncomp = int(cov_entry["size"])
            cov_comp = int(cov_entry.get("comp_size") or cov_uncomp)
            if cov_off + (cov_comp if cov_method == 8 else cov_uncomp) <= total_zip_size:
                cov_mime = "image/png" if cov_low.endswith(".png") else ("image/webp" if cov_low.endswith(".webp") else "image/jpeg")
                resolved_covers[c_dir] = {
                    "offset": cov_off,
                    "size": cov_uncomp,
                    "method": cov_method,
                    "comp_size": cov_comp,
                    "mime": cov_mime,
                }

    global_zip_cover = resolved_covers.get("") or (next(iter(resolved_covers.values())) if len(resolved_covers) == 1 else None)

    def _pick_track_zip_cover(raw_entry_name: str):
        if not resolved_covers:
            return None
        norm_p = raw_entry_name.replace("\\", "/")
        probe = norm_p.rsplit("/", 1)[0].strip("/").lower() if "/" in norm_p else ""
        while True:
            if probe in resolved_covers:
                return resolved_covers[probe]
            if "/" not in probe:
                break
            probe = probe.rsplit("/", 1)[0]
        return global_zip_cover

    zip_album_fallback = re.sub(r"\.zip(\.\d{2,3})?$", "", _music_decode_percent(zip_name), flags=re.I).strip()
    keep = any(flag in zip_cap.lower() for flag in ("/keep", "/ig", "#keep"))
    is_split = len(parts_map) > 1
    results = []

    for idx, entry, raw_name, base_file, ext in audio_entries:
        if MUSIC_STATE["stop_requested"]:
            break
        tid = _make_track_id(chat_id, anchor_msg_id, zip_idx=idx)
        prev = MUSIC_TRACK_BY_ID.get(tid)
        if prev and int(prev.get("split_parts_count") or 1) >= len(parts_map):
            continue

        loc_off = int(entry["loc_off"])
        track_size = int(entry["size"])
        method = int(entry.get("method") or 0)
        comp_size = int(entry.get("comp_size") or track_size)
        if method == 8 and comp_size <= 0:
            continue

        # Single-shot read: fetches local ZIP header + up to 1 MB (STORED) or 192 KB (DEFLATE) in ONE RPC
        sniff_budget = min(196608, comp_size) if method == 8 else min(1048576, track_size)
        raw_slice = await zip_read(loc_off, min(4096 + sniff_budget, total_zip_size - loc_off))
        lh = _m_parse_local_zip_hdr(raw_slice)
        if not lh:
            continue
        hdr_len = int(lh["data_offset"])
        data_offset = loc_off + hdr_len
        phys_span = comp_size if method == 8 else track_size
        if data_offset + phys_span > total_zip_size:
            continue

        MUSIC_STATE["current_item"] = f"#{anchor_msg_id} [ZIP {len(results) + 1}/{len(audio_entries)}] • {base_file[:45]}"

        zip_cover = _pick_track_zip_cover(raw_name)
        clean_base_file = _music_decode_percent(base_file)
        fallback_title, fallback_artist = _music_parse_filename_fallback(clean_base_file)
        folder_parts = [_music_decode_percent(p) for p in raw_name.replace("\\", "/").split("/")[:-1] if p]
        if len(folder_parts) >= 2 and re.fullmatch(r"(?:cd|disc|disk)[\s._-]*\d+", folder_parts[-1], re.I):
            album = folder_parts[-2]
        else:
            album = folder_parts[-1] if folder_parts else (zip_album_fallback or None)

        title = fallback_title
        artist = fallback_artist
        has_title_tag = False
        has_artist_tag = False
        tag_source = "filename"
        duration = None
        sample_rate = None
        bit_depth = None
        isrc = None
        bitrate = None
        parsed_codec = None
        has_ec3_atom = False
        has_alac_atom = False
        has_360_atom = False
        has_ac4_atom = False
        is_mp4 = ext in ("m4a", "m4b", "m4p", "alac")

        try:
            if method == 8:
                comp_buf = raw_slice[hdr_len:hdr_len + min(196608, comp_size)]
                if not comp_buf:
                    header_buf = b""
                else:
                    try:
                        header_buf = await asyncio.to_thread(
                            lambda b=comp_buf: zlib.decompressobj(-zlib.MAX_WBITS).decompress(b, 131072)
                        )
                    except zlib.error:
                        continue
            else:
                header_buf = raw_slice[hdr_len:hdr_len + min(1048576, track_size)]

            t_buf_mp4 = b""
            if header_buf:
                if is_mp4:
                    if any(atom in header_buf for atom in (b"mha1", b"mhm1", b"mhaC")):
                        has_360_atom = True
                    if any(atom in header_buf for atom in (b"ac-4", b"dac4")):
                        has_ac4_atom = True
                    if any(atom in header_buf for atom in (b"ec-3", b"dec3", b"damf", b"SpatialAudio")):
                        has_ec3_atom = True
                    elif b"alac" in header_buf:
                        has_alac_atom = True
                        alac_cfg = _parse_alac_config_sync(header_buf)
                        bit_depth = bit_depth or alac_cfg.get("bitDepth")
                        sample_rate = sample_rate or alac_cfg.get("sampleRate")
                    if not has_ec3_atom and not has_360_atom and not has_ac4_atom and _has_eac3_sync_words(header_buf):
                        has_ec3_atom = True
                    duration = _parse_mp4_duration(header_buf)
                    if method == 0 and track_size > len(header_buf) and b"moov" not in header_buf:
                        t_len = min(524288, track_size)
                        t_buf_mp4 = await zip_read(data_offset + track_size - t_len, t_len)
                        if t_buf_mp4:
                            if any(atom in t_buf_mp4 for atom in (b"mha1", b"mhm1", b"mhaC")):
                                has_360_atom = True
                            if any(atom in t_buf_mp4 for atom in (b"ac-4", b"dac4")):
                                has_ac4_atom = True
                            if any(atom in t_buf_mp4 for atom in (b"ec-3", b"dec3", b"damf", b"SpatialAudio")):
                                has_ec3_atom = True
                            elif b"alac" in t_buf_mp4:
                                has_alac_atom = True
                                alac_cfg = _parse_alac_config_sync(t_buf_mp4)
                                bit_depth = bit_depth or alac_cfg.get("bitDepth")
                                sample_rate = sample_rate or alac_cfg.get("sampleRate")
                            if not duration:
                                duration = _parse_mp4_duration(t_buf_mp4)

                meta = await asyncio.to_thread(_parse_audio_header_sync, header_buf, base_file)

                # Jump past >1 MB embedded FLAC cover art inside STORED ZIPs
                next_flac_off = meta.get("_flac_next_offset")
                if method == 0 and next_flac_off and (not meta.get("title") or not meta.get("artist")) and next_flac_off < track_size:
                    extra_len = min(131072, track_size - next_flac_off)
                    extra_buf = await zip_read(data_offset + next_flac_off, extra_len)
                    if extra_buf:
                        extra_meta = await asyncio.to_thread(_parse_flac_blocks_sync, extra_buf, False)
                        for k, v in extra_meta.items():
                            if not k.startswith("_") and k not in meta:
                                meta[k] = v

                if is_mp4 and t_buf_mp4 and (not meta.get("title") or not meta.get("artist")):
                    for k, v in (await asyncio.to_thread(_parse_mp4_atoms_sync, t_buf_mp4)).items():
                        meta.setdefault(k, v)
                if meta.get("title"):
                    title = meta["title"]
                    has_title_tag = True
                    tag_source = "header"
                if meta.get("artist") and meta["artist"].strip().lower() not in ("unknown", "unknown artist", "<unknown>"):
                    artist = meta["artist"]
                    has_artist_tag = True
                    tag_source = "header"
                if meta.get("album"):
                    album = meta["album"]
                if meta.get("isrc"):
                    isrc = meta["isrc"]
                if meta.get("sampleRate"):
                    sample_rate = meta["sampleRate"]
                if meta.get("bitDepth"):
                    bit_depth = meta["bitDepth"]
                if not duration and meta.get("duration"):
                    duration = meta["duration"]
                if meta.get("bitrate"):
                    bitrate = meta["bitrate"]
                if meta.get("codec"):
                    parsed_codec = meta["codec"]

                if method == 0 and (not has_title_tag or not has_artist_tag) and track_size > 131072 and ext in ("dsf", "dff", "aiff", "aif", "wav", "wv", "ape", "mpc"):
                    t_len = min(131072, track_size)
                    t_buf = await zip_read(data_offset + track_size - t_len, t_len)
                    if t_buf:
                        t_meta = await asyncio.to_thread(_parse_audio_tail_tags_sync, t_buf)
                        if t_meta.get("title") and not has_title_tag:
                            title = t_meta["title"]
                            has_title_tag = True
                            tag_source = "tail"
                        if t_meta.get("artist") and not has_artist_tag and t_meta["artist"].strip().lower() not in ("unknown", "unknown artist", "<unknown>"):
                            artist = t_meta["artist"]
                            has_artist_tag = True
                            tag_source = "tail"
                        if t_meta.get("album") and not album:
                            album = t_meta["album"]
                        if t_meta.get("isrc") and not isrc:
                            isrc = t_meta["isrc"]
        except Exception:
            pass

        raw_kbps = round((track_size * 8) / (duration * 1000)) if (track_size and duration) else 0
        is_360 = bool(
            has_360_atom
            or ext in ("mha1", "mhm1")
            or MUSIC_360RA_RE.search(base_file)
            or MUSIC_360RA_RE.search(title)
            or MUSIC_360RA_RE.search(zip_name)
            or (parsed_codec and MUSIC_360RA_RE.search(parsed_codec))
        )
        is_ac4 = (not is_360) and bool(has_ac4_atom or ext == "ac4")
        is_atmos = (not is_360) and (not is_ac4) and bool(
            has_ec3_atom
            or MUSIC_ATMOS_RE.search(base_file)
            or MUSIC_ATMOS_RE.search(title)
            or MUSIC_ATMOS_RE.search(zip_name)
            or (parsed_codec and MUSIC_ATMOS_RE.search(parsed_codec))
            or (is_mp4 and 650 <= raw_kbps <= 950 and not has_alac_atom)
        )
        is_truehd_atmos = is_atmos and (ext in ("thd", "mlp") or "truehd" in (base_file + " " + zip_name + " " + (parsed_codec or "")).lower())
        is_spatial_360 = (not is_360) and (not is_atmos) and bool(
            MUSIC_SPATIAL_360_RE.search(base_file)
            or MUSIC_SPATIAL_360_RE.search(title)
            or MUSIC_SPATIAL_360_RE.search(zip_name)
        )

        fmt_name = MUSIC_EXT_TO_FORMAT.get(ext, ext)
        if is_360:
            fmt_name = "360ra" if fmt_name in ("m4a", "mha1", "mhm1") else fmt_name
            sample_rate = sample_rate or 48000
        elif is_ac4:
            fmt_name = "ac4"
            sample_rate = sample_rate or 48000
        elif is_truehd_atmos:
            fmt_name = "truehd-atmos"
            sample_rate = sample_rate or 48000
            bit_depth = bit_depth or 24
        elif is_atmos:
            fmt_name = "eac3-joc"
            sample_rate = sample_rate or 48000
            bit_depth = bit_depth or 16
        elif fmt_name == "m4a" and (
            has_alac_atom
            or (parsed_codec and "alac" in parsed_codec.lower())
            or raw_kbps > 500
            or bit_depth in (16, 20, 24, 32)
        ):
            fmt_name = "alac"
            bit_depth = bit_depth or (24 if raw_kbps > 2000 else 16)
            sample_rate = sample_rate or 48000

        if is_360:
            quality_text = "Sony 360 Reality Audio"
        elif is_spatial_360:
            quality_text = "Spatial & 360 Audio"
        elif is_ac4:
            quality_text = "Dolby AC-4"
        elif is_truehd_atmos:
            quality_text = "Dolby TrueHD Atmos"
        elif is_atmos:
            quality_text = "Dolby Atmos"
        elif fmt_name in ("dsf", "dff"):
            quality_text = f"DSD ({fmt_name.upper()}) Hi-Res"
        elif bit_depth and sample_rate:
            quality_text = f"{bit_depth}-bit / {sample_rate / 1000:.1f}kHz {fmt_name.upper()}"
        elif fmt_name in MUSIC_LOSSLESS_FORMATS:
            quality_text = f"16-bit / 44.1kHz {fmt_name.upper()} Lossless"
        else:
            quality_text = f"{fmt_name.upper()} ({raw_kbps or 320}kbps)"

        skey_final = source_key or _make_source_key(chat_id, topic_id)
        track = {
            "id": tid,
            "chat_id": int(chat_id),
            "msg_id": anchor_msg_id,
            "topic_id": int(topic_id) if topic_id is not None else None,
            "source_key": skey_final,
            "sourceFolder": _music_get_source_folder_name(skey_final, chat_id),
            "is_zip_entry": True,
            "is_split_audio": True if is_split else None,
            "split_parts_count": len(parts_map) if is_split else None,
            "zip_idx": int(idx),
            "zip_data_offset": data_offset,
            "zip_method": method if method != 0 else None,
            "zip_comp_size": comp_size if method != 0 else None,
            "zip_parts": parts_map if is_split else None,
            "zip_cover_offset": zip_cover["offset"] if zip_cover else None,
            "zip_cover_size": zip_cover["size"] if zip_cover else None,
            "zip_cover_method": zip_cover["method"] if (zip_cover and zip_cover.get("method")) else None,
            "zip_cover_comp_size": zip_cover["comp_size"] if (zip_cover and zip_cover.get("method")) else None,
            "zip_cover_mime": zip_cover["mime"] if zip_cover else None,
            "title": title or fallback_title,
            "artist": _music_format_artist(artist or "Unknown Artist"),
            "album": album,
            "duration": duration,
            "format": fmt_name,
            "sampleRate": sample_rate,
            "bitDepth": bit_depth,
            "bitrate": bitrate,
            "quality": quality_text,
            "isrc": isrc,
            "hasArtwork": bool(zip_cover or getattr(doc, "thumbs", None)),
            "sizeBytes": track_size,
            "fileName": clean_base_file,
            "mimeType": _music_guess_mime(ext, is_atmos=(is_atmos and not is_truehd_atmos)),
            "isAtmos": True if is_atmos else None,
            "is360": True if is_360 else None,
            "isSpatial360": True if is_spatial_360 else None,
            "audioModes": ["SONY_360RA"] if is_360 else (["DOLBY_ATMOS"] if is_atmos else None),
            "audioMode": "SONY_360RA" if is_360 else ("DOLBY_ATMOS" if is_atmos else None),
            "tagged": bool(has_title_tag and has_artist_tag),
            "tag_source": tag_source,
            "keep": True if keep else None,
        }
        track["qualityFolder"] = _music_classify_quality_folder(track)
        results.append(_music_index_keywords({k: v for k, v in track.items() if v is not None}))

    return results

# ------------------------------------------------------------------------------
# Quality Scoring, Deduplication & Search Engine
# ------------------------------------------------------------------------------

def _music_quality_score(track):
    if track.get("isAtmos") or track.get("format") == "eac3-joc" or track.get("quality") == "Dolby Atmos":
        return 9_000_000 + int(track.get("sizeBytes") or 0)
    fmt = (track.get("format") or "").lower()
    if fmt in ("dsf", "dff"):
        return 8_000_000 + int(track.get("sizeBytes") or 0)
    if fmt in MUSIC_LOSSLESS_FORMATS:
        return 1_000_000 + (int(track.get("bitDepth") or 16) * int(track.get("sampleRate") or 44100))
    raw_kbps = int(track.get("bitrate") or 0)
    if not raw_kbps:
        if track.get("sizeBytes") and track.get("duration"):
            raw_kbps = round((track["sizeBytes"] * 8) / (track["duration"] * 1000))
            if fmt == "mp3" and raw_kbps > 320:
                raw_kbps = 320
            if fmt in ("aac", "m4a", "opus") and raw_kbps > 500:
                raw_kbps = 500
        else:
            raw_kbps = 320
    mult = 1.5 if fmt == "opus" else (1.25 if fmt in ("aac", "m4a") else 1.0)
    return round(raw_kbps * mult)


def _music_is_duplicate(a, b):
    if str(a.get("id")) == str(b.get("id")):
        return False
    atmos_a = bool(a.get("isAtmos") or a.get("format") in ("eac3-joc", "truehd-atmos") or a.get("quality") in ("Dolby Atmos", "Dolby TrueHD Atmos"))
    atmos_b = bool(b.get("isAtmos") or b.get("format") in ("eac3-joc", "truehd-atmos") or b.get("quality") in ("Dolby Atmos", "Dolby TrueHD Atmos"))
    if atmos_a != atmos_b:
        return False
    if bool(a.get("is360")) != bool(b.get("is360")) or bool(a.get("isSpatial360")) != bool(b.get("isSpatial360")):
        return False
    if a.get("isrc") and b.get("isrc") and str(a["isrc"]).strip().upper() == str(b["isrc"]).strip().upper():
        return True
    if _music_extract_version_tag(a.get("title")) != _music_extract_version_tag(b.get("title")):
        return False
    if a.get("duration") and b.get("duration") and abs(a["duration"] - b["duration"]) > 15:
        return False

    title_a, title_b = _music_normalize_title(a.get("title")), _music_normalize_title(b.get("title"))
    core_a, core_b = _music_get_core_title_dedupe(a.get("title")), _music_get_core_title_dedupe(b.get("title"))
    if not title_a or not title_b:
        return False

    if title_a == title_b or core_a == core_b or title_a == core_b or core_a == title_b:
        art_a, art_b = _music_normalize_artist(a.get("artist")), _music_normalize_artist(b.get("artist"))
        if art_a and art_b:
            wa = [w for w in art_a.split() if len(w) >= 2]
            wb = [w for w in art_b.split() if len(w) >= 2]
            if any(w in art_b for w in wa) or any(w in art_a for w in wb):
                return True
            if a.get("duration") and b.get("duration") and abs(a["duration"] - b["duration"]) <= 6:
                return True
            return False
        return True
    return False


def _music_parse_artist_tokens(artist_str):
    if not artist_str:
        return []
    out = []
    for part in _ARTIST_SEP_RE.split(str(artist_str).lower()):
        words = [w for w in re.sub(r"[^\w\s]", " ", part, flags=re.UNICODE).split() if w]
        if words:
            out.append(words)
    return out


def _music_run_of(outer, inner):
    if not inner or len(inner) > len(outer):
        return False
    return any(outer[i:i + len(inner)] == inner for i in range(len(outer) - len(inner) + 1))


def _music_shares_artist(q_artist, t_artist):
    qa = _music_parse_artist_tokens(q_artist)
    ta = _music_parse_artist_tokens(t_artist)
    if not qa or not ta:
        return False
    return any(_music_run_of(q, t) or _music_run_of(t, q) for q in qa for t in ta)


def _music_score_track(track, q_clean, query_core, query_tokens, word_regex, target_duration=None):
    if not q_clean:
        return 100
    if track.get("isrc") and str(track["isrc"]).strip().lower() == q_clean:
        return 500

    track_title = (track.get("title") or "").lower()
    track_title_core = _music_extract_core_title(track.get("title"))
    title_tokens = [w for w in track_title_core.split() if w]
    track_artist = (track.get("artist") or "").lower()
    track_album = (track.get("album") or "").lower()

    q_compact = query_core.replace(" ", "")
    t_compact = track_title_core.replace(" ", "")
    clean_raw_title = re.sub(r"[^\w]", "", track_title, flags=re.UNICODE)
    clean_raw_query = re.sub(r"[^\w]", "", q_clean, flags=re.UNICODE)

    base = 0
    if clean_raw_title and clean_raw_title == clean_raw_query:
        base = 350
    elif query_core and track_title_core:
        is_prefix = query_core.startswith(track_title_core + " ") or (
            t_compact and query_core.startswith(t_compact + " ")
        )
        if is_prefix:
            extra = (
                query_core[len(track_title_core):].strip()
                if query_core.startswith(track_title_core + " ")
                else query_core[len(t_compact):].strip()
            )
            if not extra:
                base = 250
            elif extra in track_artist or _music_shares_artist(extra, track.get("artist")):
                base = 400
            elif track_album and extra in track_album:
                base = 320
            elif extra in track_title:
                base = 310
            else:
                extra_toks = [w for w in re.sub(r"[^\w\s]", " ", extra, flags=re.UNICODE).split() if w]
                if any(w in track_artist or _music_shares_artist(w, track.get("artist")) for w in extra_toks):
                    base = 380
                elif any(w in track_album for w in extra_toks):
                    base = 300
                else:
                    base = 120

    if base == 0 and query_core and (query_core == track_title_core or (q_compact and q_compact == t_compact)):
        raw_t = track.get("title") or ""
        base = 295 if ("(" in raw_t or "[" in raw_t) else 300

    if base == 0 and word_regex and (word_regex.search(track_title_core) or word_regex.search(track_title)):
        base = 200

    if base == 0 and title_tokens and all(tw in query_tokens for tw in title_tokens):
        extra_toks = [qw for qw in query_tokens if qw not in title_tokens]
        if not extra_toks:
            base = 250
        elif any(qw in track_artist or _music_shares_artist(qw, track.get("artist")) for qw in extra_toks):
            base = 380
        elif any(qw in track_album for qw in extra_toks):
            base = 300
        elif len(title_tokens) >= 2 or len(track_title_core) >= 8:
            base = 170

    if base == 0:
        track_words = [
            w for w in (
                re.split(r"[^\w]+", track_title_core, flags=re.UNICODE)
                + re.split(r"[^\w]+", track_artist, flags=re.UNICODE)
                + re.split(r"[^\w]+", track_album, flags=re.UNICODE)
            ) if w
        ]
        word_set = set(track_words)
        matches = sum(
            1 for tok in query_tokens
            if tok in word_set or (len(tok) >= 4 and any(tw.startswith(tok) or tok.startswith(tw) for tw in track_words))
        )
        ratio = (matches / len(query_tokens)) if query_tokens else 0
        if ratio >= 0.6:
            base = round(ratio * 120)
        elif len(q_clean) >= 5 and q_clean in f"{track_title} {track_artist} {track_album}":
            base = 60

    if base > 0 and target_duration and track.get("duration"):
        diff = abs(track["duration"] - target_duration)
        if diff <= 2:
            base += 50
        elif diff <= 5:
            base += 25
        elif diff > 15:
            base = max(10, base - 80)
    return base


def _music_search_tracks(q, prefers_atmos=False, target_dur=None):
    store = _music_store()
    q_str = (q or "").lower().strip()
    if not q_str:
        return store.search_music_candidates("", prefers_atmos=prefers_atmos, limit=120), []

    candidates = store.search_music_candidates(q_str, prefers_atmos=prefers_atmos, limit=250)
    if not candidates:
        return [], []

    q_core = _music_extract_core_title(q_str)
    q_tokens = [w for w in re.sub(r"[^\w\s]", " ", q_str, flags=re.UNICODE).split() if w]
    escaped = re.sub(r"[^\w]", "", q_str, flags=re.UNICODE)
    word_re = re.compile(rf"\b{re.escape(escaped)}\b", re.I) if escaped else None

    scored = []
    for t in candidates:
        sc = _music_score_track(t, q_str, q_core, q_tokens, word_re, target_dur)
        if sc > 0:
            if prefers_atmos and t.get("isAtmos"):
                sc += 20
            scored.append((sc, t))
    scored.sort(key=lambda x: x[0], reverse=True)
    return [t for _, t in scored], scored

def _music_direct_worker_url(track, count_dispatch: bool = False, ttl: int = 172800):
    if not track or int(track.get("sizeBytes") or 0) <= 0 or not _tenant_allows_shared_workers():
        return None
    wp = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
    if wp is None:
        return None
    sz_b = int(track.get("sizeBytes") or 0)
    try:
        # Only gate >8MB lossless tracks if NO unclamped mtproto-do worker is eligible
        eligible = [
            w for w in (wp._cfg.get("workers") or [])
            if wp._is_worker_eligible(w) and wp._get_rt(w["id"]).get("has_mtproto") is not False
        ] if hasattr(wp, "_is_worker_eligible") else []
        if eligible:
            has_do = any(
                wp._get_rt(w["id"]).get("mode") == "mtproto-do"
                or wp._get_rt(w["id"]).get("max_window_mb") == 0
                for w in eligible
            )
            if not has_do:
                max_cap = max(int(wp._get_rt(w["id"]).get("max_window_mb") or 8) for w in eligible)
                if sz_b > (max_cap * 1024 * 1024):
                    return None
    except Exception:
        pass
    try:
        tid = str(track["id"])
        is_atmos = bool(track.get("isAtmos")) or track.get("format") == "eac3-joc"
        content_type = (
            "audio/mp4"
            if is_atmos
            else (track.get("mimeType") or ("audio/flac" if track.get("format") == "flac" else "application/octet-stream"))
        )
        return wp.build_tg_stream_url(
            chat_id=int(track["chat_id"]),
            message_id=int(track["msg_id"]),
            file_size=int(track["sizeBytes"]),
            filename=track.get("fileName") or f"{tid}.flac",
            mime=content_type,
            feature="music",
            ttl=ttl,
            count_dispatch=count_dispatch,
            parts=track.get("zip_parts"),
            inner_offset=int(track.get("zip_data_offset") or 0),
            compression_method=int(track.get("zip_method") or 0),
            comp_size=int(track.get("zip_comp_size") or 0),
        )
    except Exception as exc:
        logger.debug(f"[MusicAddon] CF Worker URL skipped for {track.get('id')}: {exc}")
        return None

def _music_format_track_for_client(t, base_url):
    is_atmos = bool(t.get("isAtmos"))
    fmt = (t.get("format") or "").lower()
    is_lossless = fmt in MUSIC_LOSSLESS_FORMATS
    is_hires = is_lossless and (
        fmt in ("dsf", "dff")
        or (t.get("bitDepth") and t["bitDepth"] > 16)
        or (t.get("sampleRate") and t["sampleRate"] > 44100)
    )
    tier = "DOLBY_ATMOS" if is_atmos else ("HI_RES" if is_hires else ("LOSSLESS" if is_lossless else "HIGH"))
    tid = str(t["id"])
    direct_audio = _music_direct_worker_url(t, count_dispatch=False) or f"{base_url}/audio/{tid}"
    payload = {
        "id": tid,
        "title": t.get("title") or "Untitled",
        "artist": _music_format_artist(t.get("artist")),
        "album": t.get("album") or "",
        "format": "eac3-joc" if is_atmos else (t.get("format") or "flac"),
        "audioQuality": tier,
        "quality": tier,
        "tier": tier,
        "bitDepth": t.get("bitDepth") or (24 if is_hires else 16),
        "sampleRate": t.get("sampleRate") or (96000 if is_hires else 44100),
        "audioModes": ["DOLBY_ATMOS"] if is_atmos else ["STEREO"],
        "stream": f"{base_url}/stream/{tid}",
        "streamURL": direct_audio,
        "streamUrl": direct_audio,
        "audio": direct_audio,
        "audioUrl": direct_audio,
    }
    if t.get("duration"):
        payload["duration"] = round(t["duration"])
    if is_atmos:
        payload["atmos"] = True
    if t.get("hasArtwork") or _music_can_have_embedded_art(t):
        payload["artworkURL"] = f"{base_url}/artwork/{tid}"
        payload["albumArtworkURL"] = f"{base_url}/artwork/{tid}"
    if t.get("isrc"):
        payload["isrc"] = t["isrc"]
    return payload


# ------------------------------------------------------------------------------
# Multi-Source Resolution, Pause/Resume Scanner & Live Listener
# ------------------------------------------------------------------------------

async def _music_get_history_client():
    """History scanning strictly uses the active tenant's own Telegram User Session."""
    owner_id = get_current_tenant_uid() or int(MUSIC_STATE.get("owner_user_id") or 0)
    if owner_id:
        uclient = await ensure_user_client(owner_id)
        if uclient and getattr(uclient, "is_connected", False):
            return uclient
        return None
    for uid in (ADMINS or []):
        uclient = await ensure_user_client(int(uid))
        if uclient and getattr(uclient, "is_connected", False):
            MUSIC_STATE["owner_user_id"] = int(uid)
            return uclient
    return None

def _music_parse_source_input(raw_input: str):
    """Parses -100123, -100123/42, @chan, @group/42, or t.me/c/123/42(/999)."""
    text = str(raw_input or "").strip()
    if not text:
        return None, None
    if "t.me/" in text or "telegram.me/" in text:
        clean = text.split("?")[0].strip("/")
        has_c = "/c/" in clean.lower()
        body = re.sub(r"^https?://(?:www\.)?(?:telegram\.me|t\.me)/(?:s/|b/)?(?:c/)?", "", clean, flags=re.I)
        parts = [p for p in body.split("/") if p]
        if not parts:
            return None, None
        raw_chat = parts[0]
        if raw_chat.lstrip("-").isdigit():
            chat_ref = int(f"-100{raw_chat}") if (has_c and not raw_chat.startswith("-")) else int(raw_chat)
        else:
            chat_ref = raw_chat
        # Both t.me/c/123/42 and t.me/c/123/42/999 treat parts[1] as topic_id when added as a source
        topic_id = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
        return chat_ref, topic_id

    if "/" in text:
        chat_part, topic_part = text.split("/", 1)
        chat_part = chat_part.strip()
        topic_part = topic_part.strip()
        chat_ref = int(chat_part) if chat_part.lstrip("-").isdigit() else chat_part
        topic_id = int(topic_part) if topic_part.isdigit() else None
        return chat_ref, topic_id

    chat_ref = int(text) if text.lstrip("-").isdigit() else text
    return chat_ref, None


async def _music_warm_peer_from_dialogs(client, target_chat_id: int):
    """Finds a numeric -100.../group ID in standard + archived dialogs and caches its access_hash."""
    if not client or not getattr(client, "is_connected", False):
        return None, None
    target_chat_id = int(target_chat_id)
    for folder_id in (0, 1):
        offset_date, offset_id = 0, 0
        offset_peer = raw.types.InputPeerEmpty()
        for _ in range(25):
            try:
                res = await client.invoke(
                    raw.functions.messages.GetDialogs(
                        offset_date=offset_date,
                        offset_id=offset_id,
                        offset_peer=offset_peer,
                        limit=100,
                        hash=0,
                        folder_id=folder_id,
                    ),
                    sleep_threshold=30,
                )
            except FloodWait as fw:
                await asyncio.sleep(fw.value + 1)
                continue
            except Exception:
                break

            dialogs = getattr(res, "dialogs", None) or []
            if not dialogs:
                break

            chats_by_id = {c.id: c for c in (getattr(res, "chats", None) or [])}
            users_by_id = {u.id: u for u in (getattr(res, "users", None) or [])}

            for c in chats_by_id.values():
                is_ch = getattr(c, "broadcast", False) or getattr(c, "megagroup", False) or hasattr(c, "access_hash")
                full_id = int(f"-100{c.id}") if is_ch else int(f"-{c.id}")
                if full_id == target_chat_id:
                    ptype = "channel" if getattr(c, "broadcast", False) else ("supergroup" if is_ch else "group")
                    await _safe_store_peer(
                        client,
                        full_id,
                        getattr(c, "access_hash", 0),
                        ptype,
                        getattr(c, "username", None),
                        None,
                    )
                    return (getattr(c, "title", None) or str(full_id)), ptype

            if len(dialogs) < 100:
                break

            last_d = dialogs[-1]
            offset_id = getattr(last_d, "top_message", 0)
            res_msgs = getattr(res, "messages", None) or []
            offset_date = 0
            for m in res_msgs:
                if getattr(m, "id", 0) == offset_id:
                    offset_date = getattr(m, "date", 0)
                    break
            if offset_date == 0 and res_msgs:
                offset_date = getattr(res_msgs[-1], "date", 0)

            lp = last_d.peer
            if hasattr(lp, "channel_id"):
                c = chats_by_id.get(lp.channel_id)
                offset_peer = raw.types.InputPeerChannel(channel_id=lp.channel_id, access_hash=getattr(c, "access_hash", 0)) if c else raw.types.InputPeerEmpty()
            elif hasattr(lp, "chat_id"):
                offset_peer = raw.types.InputPeerChat(chat_id=lp.chat_id)
            elif hasattr(lp, "user_id"):
                u = users_by_id.get(lp.user_id)
                offset_peer = raw.types.InputPeerUser(user_id=lp.user_id, access_hash=getattr(u, "access_hash", 0)) if u else raw.types.InputPeerEmpty()
            else:
                break
    return None, None

async def _music_resolve_source(raw_input: str):
    chat_ref, topic_id = _music_parse_source_input(raw_input)
    if chat_ref is None:
        return None, "Invalid channel/group/topic format."

    uclient = await _music_get_history_client()
    client = uclient or app
    cid, peer_kind = await resolve_and_cache_peer(client, chat_ref)
    title = None
    chat_type = "chat"

    async def _try_get_chat(c_obj, target_id):
        ch = await c_obj.get_chat(target_id)
        t = ch.title or getattr(ch, "first_name", None) or str(ch.id)
        ct = str(getattr(ch, "type", "chat")).replace("ChatType.", "").lower()
        return ch.id, t, ct

    # 1. Direct lookup (instant if cached or @username)
    try:
        cid, title, chat_type = await _try_get_chat(client, cid)
    except Exception:
        # 2. If bare positive channel ID was pasted without -100, try adding -100
        candidates = [cid]
        if isinstance(cid, int) and cid > 0 and peer_kind not in ("user", "bot"):
            candidates.append(int(f"-100{cid}"))

        # 3. Warm access_hash from user dialogs (standard + archived) for numeric IDs
        if uclient:
            for cand in candidates:
                if isinstance(cand, int):
                    found_title, found_type = await _music_warm_peer_from_dialogs(uclient, cand)
                    if found_title:
                        cid, title, chat_type = cand, found_title, found_type
                        try:
                            cid, title, chat_type = await _try_get_chat(uclient, cand)
                        except Exception:
                            pass
                        break

        # 4. Fallback: check Music Bots / Main Bot / Stream Bots in case only a bot is inside
        if not title:
            owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
            music_bots = list((globals().get("USER_MUSIC_BOTS") or {}).get(owner_id, []))
            for bot_c in music_bots + [app] + list(USER_STREAM_BOTS.get(owner_id, [])):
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

    src = {
        "key": _make_source_key(cid, topic_id),
        "chat_id": int(cid),
        "topic_id": int(topic_id) if topic_id is not None else None,
        "title": title,
        "chat_type": chat_type,
        "raw_input": str(raw_input).strip(),
        "enabled": True,
        "resume_offset_id": 0,   # Checkpoint for pause/resume backward history scan
        "highest_msg_id": 0,     # Newest message ID seen (for future catch-up)
        "completed": False,
        "scanned_count": 0,
        "indexed_count": 0,
        "tagged_count": 0,
        "untagged_count": 0,
        "skipped_non_audio": 0,
        "skipped_existing": 0,
        "error_count": 0,
        "recent_errors": [],
        "status": "idle",
        "last_error": "",
    }
    return src, None


def _msg_matches_topic(msg, topic_id):
    if topic_id is None:
        return True
    actual = getattr(msg, "message_thread_id", None)
    if actual is not None:
        return int(actual) == int(topic_id)
    if int(topic_id) == 1:
        return True
    return (
        getattr(msg, "reply_to_top_message_id", None) == int(topic_id)
        or getattr(msg, "reply_to_message_id", None) == int(topic_id)
        or msg.id == int(topic_id)
    )


def _raw_msg_matches_topic(rm, topic_id):
    if topic_id is None:
        return True
    rto = getattr(rm, "reply_to", None)
    top_id = getattr(rto, "reply_to_top_id", None) if rto else None
    rep_id = getattr(rto, "reply_to_msg_id", None) if rto else None
    is_forum_topic = getattr(rto, "forum_topic", False) if rto else False
    if int(topic_id) == 1:
        return not is_forum_topic or top_id == 1 or (top_id is None and rep_id in (None, 1))
    return top_id == int(topic_id) or (is_forum_topic and rep_id == int(topic_id)) or getattr(rm, "id", 0) == int(topic_id)


def _raw_msg_is_audio_candidate(rm):
    media = getattr(rm, "media", None)
    doc = getattr(media, "document", None)
    if not doc:
        return False
    mime = (getattr(doc, "mime_type", None) or "").lower()
    cap = getattr(rm, "message", None) or ""
    attrs = getattr(doc, "attributes", None) or []
    fname = ""
    has_audio_attr = False
    has_video_attr = False
    for a in attrs:
        if isinstance(a, raw.types.DocumentAttributeFilename):
            fname = getattr(a, "file_name", "") or ""
        elif isinstance(a, raw.types.DocumentAttributeAudio):
            if not getattr(a, "voice", False):
                has_audio_attr = True
        elif isinstance(a, raw.types.DocumentAttributeVideo):
            has_video_attr = True
    ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else ""
    if ext in MUSIC_VIDEO_EXTS:
        return False
    if ext in MUSIC_AUDIO_EXTS or _music_is_zip_filename(fname, cap) or _m_is_split_audio_any(fname, cap):
        return True
    if has_video_attr or mime.startswith("video/"):
        return False
    return (
        has_audio_attr
        or mime.startswith("audio/")
        or mime in ("application/ogg", "application/x-flac")
    )


def _m_build_tg_msg_link(chat_id: int, msg_id: int, topic_id=None, username: str = "") -> str:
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


def _m_describe_raw_skip(rm):
    """Returns skip diagnostic metadata for skipped files/documents, or None for plain text/stickers/voice/small images."""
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
    has_video_attr = False
    for a in attrs:
        if isinstance(a, raw.types.DocumentAttributeFilename):
            fname = _music_decode_percent(getattr(a, "file_name", "") or "").strip()
        elif isinstance(a, raw.types.DocumentAttributeSticker):
            is_sticker = True
        elif isinstance(a, raw.types.DocumentAttributeAnimated):
            is_animated = True
        elif isinstance(a, raw.types.DocumentAttributeAudio) and getattr(a, "voice", False):
            is_voice = True
        elif isinstance(a, raw.types.DocumentAttributeVideo):
            if getattr(a, "round_message", False):
                is_round = True
            else:
                has_video_attr = True
    if is_sticker or is_animated or is_voice or is_round:
        return None

    mime = (getattr(doc, "mime_type", None) or "").lower()
    size_bytes = int(getattr(doc, "size", 0) or getattr(doc, "file_size", 0) or 0)
    ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else ""
    cap = (getattr(rm, "message", None) or "").strip()

    if size_bytes <= 0:
        reason = "Empty file (0 bytes)"
    elif ext in MUSIC_VIDEO_EXTS or has_video_attr or mime.startswith("video/"):
        reason = f"Video file (.{ext or 'video'}) — skipped by Music audio scanner"
    elif ext in ("rar", "7z", "tar", "gz", "bz2", "xz"):
        reason = f"Unsupported archive format (.{ext}) — only .zip / .zip.001 is streamable"
    elif ext in ("jpg", "jpeg", "png", "webp", "gif", "bmp", "svg") and size_bytes < 5 * 1024 * 1024:
        return None
    else:
        reason = f"Non-audio document (ext=.{ext or 'none'}, mime={mime or 'none'})"

    return {
        "file_name": fname or (cap.splitlines()[0][:120] if cap else f"document_{getattr(rm, 'id', 0)}"),
        "mime_type": mime,
        "size_bytes": size_bytes,
        "reason": reason,
    }

async def _iter_source_messages(client, chat_id, topic_id=None, start_after_id=0, owner_id=0, rescan_untagged=False):
    """
    Oldest -> newest scanner (msg.id > start_after_id) using add_offset=-99, limit=100.
    Pre-filters non-audio and already-indexed tracks at raw MTProto level to cut RPCs by 50-95%.
    Yields: ("non_audio", msg_id) | ("existing", msg_id) | ("message", pyrogram.Message)
    """
    peer = await client.resolve_peer(chat_id)
    last_id = int(start_after_id or 0)
    use_topic_replies = topic_id is not None and int(topic_id) != 1
    if topic_id is not None and int(topic_id) > 1:
        last_id = max(last_id, int(topic_id) - 1)

    async def _ensure_connected():
        if not getattr(client, "is_connected", False):
            await client.connect()

    async def _fetch_batch_messages(msg_ids):
        for attempt in range(5):
            if MUSIC_STATE["stop_requested"]:
                return []
            await _music_wait_user_flood_lock(owner_id)
            try:
                await _ensure_connected()
                await _tg_pace_client(client, base_gap=0.75, stop_check=lambda: MUSIC_STATE["stop_requested"])
                if MUSIC_STATE["stop_requested"]:
                    return []
                fetched = await client.get_messages(chat_id, msg_ids)
                _tg_mark_client_ok(client, base_gap=0.75)
                if not isinstance(fetched, list):
                    fetched = [fetched]
                return sorted(
                    [m for m in fetched if m and not getattr(m, "empty", False)],
                    key=lambda x: x.id,
                )
            except (AuthKeyUnregistered, UserDeactivated):
                raise
            except Exception as exc:
                fw_s = _tg_extract_flood_seconds(exc)
                if fw_s > 0:
                    await _music_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                    continue
                if attempt == 4:
                    raise
                await _music_interruptible_sleep(min(30, 2 ** (attempt + 1)))
        return []

    async def _yield_music_batch(ordered_raw):
        for chunk_start in range(0, len(ordered_raw), 100):
            if MUSIC_STATE["stop_requested"]:
                return
            chunk = ordered_raw[chunk_start:chunk_start + 100]
            plan = []
            fetch_ids = []
            for rm in chunk:
                if MUSIC_STATE["stop_requested"]:
                    return
                if not use_topic_replies and not _raw_msg_matches_topic(rm, topic_id):
                    continue
                rm_id = int(rm.id)
                if not _raw_msg_is_audio_candidate(rm):
                    plan.append(("non_audio", (rm_id, _m_describe_raw_skip(rm))))
                    continue
                tid = _make_track_id(chat_id, rm_id)
                _st = _music_store()
                exists, is_tagged = _st.get_music_track_status(tid)
                if (
                    (exists and (not rescan_untagged or is_tagged))
                    or _st.has_music_msg_ref(int(chat_id), rm_id)
                ):
                    plan.append(("existing", rm_id))
                    continue
                plan.append(("fetch", rm_id))
                fetch_ids.append(rm_id)

            fetched_by_id = {}
            if fetch_ids:
                for m in await _fetch_batch_messages(fetch_ids):
                    fetched_by_id[int(m.id)] = m

            for kind, rm_payload in plan:
                if MUSIC_STATE["stop_requested"]:
                    return
                if kind in ("non_audio", "existing"):
                    yield (kind, rm_payload)
                else:
                    rm_id = int(rm_payload)
                    m = fetched_by_id.get(rm_id)
                    if not m:
                        yield ("non_audio", (rm_id, {"file_name": f"msg_{rm_id}", "mime_type": "", "size_bytes": 0, "reason": "Message deleted or inaccessible during batch fetch"}))
                    elif use_topic_replies or _msg_matches_topic(m, topic_id):
                        yield ("message", m)
                    else:
                        yield ("non_audio", (rm_id, None))

    async def _invoke_topic_page(offset_id: int, limit: int = 100):
        nonlocal use_topic_replies, peer
        for attempt in range(5):
            if MUSIC_STATE["stop_requested"]:
                return []
            await _music_wait_user_flood_lock(owner_id)
            try:
                await _ensure_connected()
                await _tg_pace_client(client, base_gap=0.75, stop_check=lambda: MUSIC_STATE["stop_requested"])
                if MUSIC_STATE["stop_requested"]:
                    return []
                res = await client.invoke(
                    raw.functions.messages.GetReplies(
                        peer=peer,
                        msg_id=int(topic_id),
                        offset_id=int(offset_id),
                        offset_date=0,
                        add_offset=0,
                        limit=int(limit),
                        max_id=0,
                        min_id=0,
                        hash=0,
                    )
                )
                _tg_mark_client_ok(client, base_gap=0.75)
                return list(getattr(res, "messages", None) or [])
            except (AuthKeyUnregistered, UserDeactivated):
                raise
            except Exception as exc:
                fw_s = _tg_extract_flood_seconds(exc)
                if fw_s > 0:
                    await _music_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                    continue
                err_u = str(exc).upper()
                if any(k in err_u for k in ("MSG_ID_INVALID", "TOPIC", "PEER_ID_INVALID")):
                    logger.warning(f"[MusicAddon] GetReplies fallback to GetHistory for {chat_id}/{topic_id}: {exc}")
                    use_topic_replies = False
                    return None
                if attempt == 4:
                    raise
                logger.warning(f"[MusicAddon] Topic RPC retry {attempt + 1}/5 for {chat_id}/{topic_id}: {exc}")
                await _music_interruptible_sleep(min(30, 2 ** (attempt + 1)))
                try:
                    peer = await client.resolve_peer(chat_id)
                except Exception:
                    pass
        return []

    # Fast top-down GetReplies scan for specific forum topics (avoids negative add_offset quirks)
    if use_topic_replies:
        top_msgs = await _invoke_topic_page(offset_id=0, limit=1)
        if top_msgs is not None:
            top_id = max((int(getattr(m, "id", 0) or 0) for m in top_msgs), default=0)
            logger.info(f"🔎 [MusicAddon] Probe {chat_id} (topic={topic_id}): checkpoint=#{last_id}, latest=#{top_id}")
            if top_id <= last_id:
                return
            pending_blocks = []
            win_raw = {}
            back_offset = 0
            while True:
                if MUSIC_STATE["stop_requested"]:
                    return
                raw_msgs = await _invoke_topic_page(offset_id=back_offset, limit=100)
                if raw_msgs is None:
                    break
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
                    if mid <= last_id:
                        reached_floor = True
                    else:
                        win_raw[mid] = rm
                if reached_floor or oldest is None or oldest <= 1 or oldest == back_offset:
                    break
                back_offset = oldest
                if len(win_raw) >= 1000:
                    pending_blocks.append((min(win_raw.keys()), max(win_raw.keys())))
                    win_raw.clear()
                await _music_interruptible_sleep(0.2)

            if use_topic_replies:
                if win_raw:
                    ordered = [win_raw[k] for k in sorted(win_raw.keys())]
                    async for item in _yield_music_batch(ordered):
                        yield item
                    win_raw.clear()
                for b_min, b_max in reversed(pending_blocks):
                    if MUSIC_STATE["stop_requested"]:
                        return
                    rep_raw = {}
                    rep_off = b_max + 1
                    while True:
                        if MUSIC_STATE["stop_requested"]:
                            return
                        raw_msgs = await _invoke_topic_page(offset_id=rep_off, limit=100)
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
                        await _music_interruptible_sleep(0.2)
                    if rep_raw:
                        ordered = [rep_raw[k] for k in sorted(rep_raw.keys())]
                        async for item in _yield_music_batch(ordered):
                            yield item
                return

    transient_errors = 0
    while True:
        if MUSIC_STATE["stop_requested"]:
            return
        await _music_wait_user_flood_lock(owner_id)

        cur_offset = 1 if last_id <= 0 else last_id
        try:
            await _ensure_connected()
            await _tg_pace_client(client, base_gap=0.75, stop_check=lambda: MUSIC_STATE["stop_requested"])
            if MUSIC_STATE["stop_requested"]:
                return
            res = await client.invoke(
                raw.functions.messages.GetHistory(
                    peer=peer,
                    offset_id=cur_offset,
                    offset_date=0,
                    add_offset=-99,
                    limit=100,
                    max_id=0,
                    min_id=0,
                    hash=0,
                )
            )
            _tg_mark_client_ok(client, base_gap=0.75)
            transient_errors = 0
        except (AuthKeyUnregistered, UserDeactivated):
            raise
        except Exception as exc:
            fw_s = _tg_extract_flood_seconds(exc)
            if fw_s > 0:
                await _music_sleep_floodwait(fw_s, owner_id=owner_id, client=client)
                continue
            transient_errors += 1
            if transient_errors >= 5:
                raise
            logger.warning(f"[MusicAddon] History RPC retry {transient_errors}/5 for {chat_id}: {exc}")
            await _music_interruptible_sleep(min(30, 2 ** transient_errors))
            try:
                peer = await client.resolve_peer(chat_id)
            except Exception:
                pass
            continue

        raw_msgs = getattr(res, "messages", None) or []
        new_raw = sorted(
            [m for m in raw_msgs if getattr(m, "id", 0) > last_id],
            key=lambda x: x.id,
        )
        if not new_raw:
            return

        async for item in _yield_music_batch(new_raw):
            yield item

        last_id = int(new_raw[-1].id)
        await _music_interruptible_sleep(0.45)

def _music_is_track_tagged(t) -> bool:
    if not t:
        return False
    if t.get("tagged") is True:
        return True
    if t.get("tagged") is False:
        return False
    return (t.get("artist") or "").strip().lower() not in ("", "unknown", "unknown artist", "<unknown>")


def _music_recalc_source_counts(src):
    tot, tag, untag = _music_store().count_music(src["key"])
    src["indexed_count"] = tot
    src["tagged_count"] = tag
    src["untagged_count"] = untag

def _music_record_scan_error(src, msg_id, file_name, exc):
    entry = {
        "source": src.get("title") or src.get("key"),
        "source_key": src.get("key"),
        "msg_id": int(msg_id or 0),
        "file": str(file_name or "-")[:80],
        "error": f"{type(exc).__name__}: {exc}"[:200],
        "at": int(time.time()),
    }
    src["error_count"] = int(src.get("error_count") or 0) + 1
    src["last_error"] = entry["error"]
    errs = src.setdefault("recent_errors", [])
    errs.insert(0, entry)
    if len(errs) > 25:
        del errs[25:]
    MUSIC_STATE["recent_errors"].insert(0, entry)
    if len(MUSIC_STATE["recent_errors"]) > 50:
        del MUSIC_STATE["recent_errors"][50:]

async def _scan_single_source(client, src, mode="resume"):
    """
    mode='resume': scans strictly oldest -> newest from src['resume_offset_id'] + 1 (also catches up new posts).
    mode='full': resets checkpoint to 0 and scans from msg #1 upward (existing tracks skip instantly).
    mode='wipe': deletes all tracks & logs for this source_key, resets checkpoint to 0, and fresh-scans from msg #1.
    """
    chat_id = int(src["chat_id"])
    topic_id = src.get("topic_id")
    source_key = src["key"]
    owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
    store = _music_store()

    if mode == "wipe":
        MUSIC_FAST_START_CACHE.clear()
        MUSIC_TAG_SLICE_CACHE.clear()
        MUSIC_TAIL_SLICE_CACHE.clear()
        MUSIC_ARTWORK_CACHE.clear()
        await db.delete_music_tracks_by_source(source_key)
        await asyncio.to_thread(store.clear_scan_logs, "music", source_key)
        store.clear_music_msg_refs_for_chat(chat_id)
        src["resume_offset_id"] = 0
        src["highest_msg_id"] = 0
        src["completed"] = False
        src["scanned_count"] = 0
        src["indexed_count"] = 0
        src["tagged_count"] = 0
        src["untagged_count"] = 0
        src["skipped_non_audio"] = 0
        src["skipped_existing"] = 0
        src["error_count"] = 0
        src["recent_errors"] = []
        logger.info(f"🧹 [MusicAddon] Wiped source {source_key} ({src.get('title', source_key)}) for fresh scan.")
    elif mode == "full":
        src["resume_offset_id"] = 0
        src["completed"] = False
        src["scanned_count"] = 0
        src["skipped_non_audio"] = 0
        src["skipped_existing"] = 0
        src["error_count"] = 0
        src["recent_errors"] = []
        await asyncio.to_thread(store.clear_scan_logs, "music", source_key)
        if topic_id is None:
            store.clear_music_msg_refs_for_chat(chat_id)

    src["status"] = "scanning"
    src["last_error"] = ""
    MUSIC_STATE["active_source_key"] = source_key
    MUSIC_STATE["active_source_title"] = src.get("title", source_key)
    await _music_save_config_safe()

    chat_username = str(src.get("username") or "").strip().lstrip("@")
    try:
        ch_obj = await client.get_chat(chat_id)
        if getattr(ch_obj, "username", None):
            chat_username = str(ch_obj.username).strip().lstrip("@")
            src["username"] = chat_username
    except Exception:
        await _music_warm_peer_from_dialogs(client, chat_id)

    start_after_id = int(src.get("resume_offset_id") or 0)
    last_seen = start_after_id
    batch_upsert = []
    log_batch = []
    processed_since_save = 0
    new_since_dav_rebuild = 0
    src_title = src.get("title") or source_key

    def _queue_log(mid: int, fname: str, reason: str, category: str = "skipped", mime: str = "", sz: int = 0):
        log_batch.append({
            "service": "music",
            "source_key": source_key,
            "source_title": src_title,
            "chat_id": chat_id,
            "topic_id": int(topic_id or 0),
            "msg_id": int(mid),
            "msg_link": _m_build_tg_msg_link(chat_id, mid, topic_id=topic_id, username=chat_username),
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
        async for kind, item in _iter_source_messages(
            client, chat_id, topic_id=topic_id, start_after_id=start_after_id, owner_id=owner_id,
            rescan_untagged=(mode in ("full", "wipe")),
        ):
            if MUSIC_STATE["stop_requested"]:
                break

            skip_meta = None
            if kind == "non_audio":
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

            if kind == "non_audio":
                src["skipped_non_audio"] = int(src.get("skipped_non_audio") or 0) + 1
                if isinstance(skip_meta, dict):
                    _queue_log(
                        msg_id, skip_meta.get("file_name", ""), skip_meta.get("reason", "Skipped non-audio"),
                        category="skipped", mime=skip_meta.get("mime_type", ""), sz=skip_meta.get("size_bytes", 0),
                    )
            elif kind == "existing":
                src["skipped_existing"] = int(src.get("skipped_existing") or 0) + 1
            else:
                msg = item
                if store.has_music_msg_ref(int(chat_id), int(msg.id)):
                    src["skipped_existing"] = int(src.get("skipped_existing") or 0) + 1
                    continue
                tid = _make_track_id(chat_id, msg.id)
                exists_t, is_tagged_t = store.get_music_track_status(tid)
                if _music_is_zip_message(msg):
                    zdoc = msg.document
                    zname = _music_decode_percent(getattr(zdoc, "file_name", None) or f"zip_{msg.id}.zip")
                    zsz = int(getattr(zdoc, "file_size", 0) or 0)
                    zmime = getattr(zdoc, "mime_type", None) or "application/zip"
                    MUSIC_STATE["current_item"] = f"#{msg.id} [ZIP] • {zname[:50]}"
                    z_skip = {}
                    try:
                        zip_tracks = await parse_music_zip_message(
                            msg, client, chat_id, topic_id=topic_id, source_key=source_key, skip_info=z_skip
                        )
                        if not zip_tracks:
                            src["skipped_non_audio"] = int(src.get("skipped_non_audio") or 0) + 1
                            _queue_log(msg.id, zname, z_skip.get("reason") or "ZIP contained no streamable audio files", category="skipped", mime=zmime, sz=zsz)
                        else:
                            store.add_music_msg_ref(int(chat_id), int(zip_tracks[0]["msg_id"]), "zip", zip_tracks[0]["id"])
                            for zt in zip_tracks:
                                if not zt.get("tagged"):
                                    _queue_log(
                                        int(zt.get("msg_id") or msg.id),
                                        zt.get("fileName") or zname,
                                        f"Untagged audio (fallback title='{zt.get('title')}', artist='{zt.get('artist')}')",
                                        category="unmatched",
                                        mime=zt.get("mimeType") or zmime,
                                        sz=int(zt.get("sizeBytes") or zsz),
                                    )
                                if zt.get("zip_parts"):
                                    await _m_purge_stale_split_docs(chat_id, zt["msg_id"], zt["zip_parts"])
                                batch_upsert.append(_music_strip_internal_fields(zt))
                    except Exception as parse_err:
                        _music_record_scan_error(src, msg.id, zname, parse_err)
                        _queue_log(msg.id, zname, f"ZIP parse error: {type(parse_err).__name__}: {str(parse_err)[:180]}", category="error", mime=zmime, sz=zsz)
                elif not _music_is_audio_message(msg):
                    src["skipped_non_audio"] = int(src.get("skipped_non_audio") or 0) + 1
                    med = getattr(msg, "document", None) or getattr(msg, "audio", None)
                    if med:
                        _queue_log(
                            msg.id,
                            _music_decode_percent(getattr(med, "file_name", None) or f"file_{msg.id}"),
                            "Message did not match audio or ZIP criteria",
                            category="skipped",
                            mime=getattr(med, "mime_type", None) or "",
                            sz=int(getattr(med, "file_size", 0) or 0),
                        )
                elif exists_t and not (mode in ("full", "wipe") and not is_tagged_t):
                    src["skipped_existing"] = int(src.get("skipped_existing") or 0) + 1
                else:
                    media = getattr(msg, "audio", None) or getattr(msg, "document", None)
                    fname = _music_decode_percent(getattr(media, "file_name", None) or f"msg_{msg.id}")
                    fsz = int(getattr(media, "file_size", 0) or 0)
                    fmime = getattr(media, "mime_type", None) or ""
                    MUSIC_STATE["current_item"] = f"#{msg.id} • {fname[:55]}"
                    a_skip = {}
                    try:
                        parsed = await parse_music_track_message(
                            msg, client, chat_id, topic_id=topic_id, source_key=source_key, skip_info=a_skip
                        )
                        if parsed:
                            if not parsed.get("tagged"):
                                _queue_log(
                                    int(parsed.get("msg_id") or msg.id),
                                    parsed.get("fileName") or fname,
                                    f"Untagged audio (fallback title='{parsed.get('title')}', artist='{parsed.get('artist')}')",
                                    category="unmatched",
                                    mime=parsed.get("mimeType") or fmime,
                                    sz=int(parsed.get("sizeBytes") or fsz),
                                )
                            if parsed.get("zip_parts"):
                                await _m_purge_stale_split_docs(chat_id, parsed["msg_id"], parsed["zip_parts"])
                            batch_upsert.append(_music_strip_internal_fields(parsed))
                        else:
                            src["skipped_non_audio"] = int(src.get("skipped_non_audio") or 0) + 1
                            _queue_log(msg.id, fname, a_skip.get("reason") or "Audio skipped by parser", category="skipped", mime=fmime, sz=fsz)
                    except Exception as parse_err:
                        _music_record_scan_error(src, msg.id, fname, parse_err)
                        _queue_log(msg.id, fname, f"Audio parse error: {type(parse_err).__name__}: {str(parse_err)[:180]}", category="error", mime=fmime, sz=fsz)

            processed_since_save += 1
            if processed_since_save >= 25 or len(batch_upsert) >= 20:
                if batch_upsert:
                    new_since_dav_rebuild += len(batch_upsert)
                    await db.bulk_upsert_music_tracks(batch_upsert)
                    batch_upsert.clear()
                await _flush_logs()
                src["resume_offset_id"] = last_seen
                _music_recalc_source_counts(src)
                await _music_save_config_safe()
                if new_since_dav_rebuild >= 250:
                    await _music_rebuild_webdav_async()
                    new_since_dav_rebuild = 0
                    _music_trim_ram()
                processed_since_save = 0
                await asyncio.sleep(0.05)

        if batch_upsert:
            await db.bulk_upsert_music_tracks(batch_upsert)
            batch_upsert.clear()
        await _flush_logs()

        src["resume_offset_id"] = last_seen
        _music_recalc_source_counts(src)
        MUSIC_STATE["current_item"] = ""
        if MUSIC_STATE["stop_requested"]:
            src["completed"] = False
            src["status"] = "paused"
        else:
            src["completed"] = True
            src["status"] = "completed"
        await _music_save_config_safe()
        await _music_sync_memory_async()
    except asyncio.CancelledError:
        if batch_upsert:
            await db.bulk_upsert_music_tracks(batch_upsert)
        await _flush_logs()
        src["resume_offset_id"] = last_seen
        _music_recalc_source_counts(src)
        MUSIC_STATE["current_item"] = ""
        src["completed"] = False
        src["status"] = "paused"
        await _music_save_config_safe()
        await _music_sync_memory_async()
        raise
    except Exception as exc:
        if batch_upsert:
            await db.bulk_upsert_music_tracks(batch_upsert)
        await _flush_logs()
        src["resume_offset_id"] = last_seen
        _music_recalc_source_counts(src)
        MUSIC_STATE["current_item"] = ""
        src["status"] = "error"
        src["last_error"] = str(exc)[:200]
        await _music_save_config_safe()
        logger.error(f"[MusicAddon] Scan error on {source_key}: {exc}", exc_info=True)

async def run_music_scan_queue(mode="resume", target_source_key=None):
    if MUSIC_STATE["scanning"]:
        return {"status": "already_scanning", "message": "A scan is already running. Click Stop / Pause first."}

    uclient = await _music_get_history_client()
    if not uclient:
        return {"status": "error", "message": "User Telegram session must be connected in Settings to scan channel/group history."}

    cfg = MUSIC_STATE.get("config") or {}
    sources = cfg.get("sources", [])
    queue = [
        s for s in sources
        if s.get("enabled", True) and (not target_source_key or s.get("key") == target_source_key)
    ]
    if not queue:
        return {"status": "error", "message": "No enabled music sources to scan."}

    await _music_ensure_sqlite_hydrated(int(MUSIC_STATE.get("owner_user_id") or get_current_tenant_uid() or 0), cfg)

    cfg["scan_wanted"] = True
    if target_source_key:
        cfg["scan_target_key"] = target_source_key
    else:
        cfg.pop("scan_target_key", None)
    await _music_save_config_safe(cfg)

    MUSIC_STATE["scanning"] = True
    MUSIC_STATE["stop_requested"] = False

    async def _runner():
        import gc
        nonlocal uclient
        my_task = asyncio.current_task()
        try:
            for src in queue:
                if MUSIC_STATE["stop_requested"]:
                    break
                cur_mode = mode
                for attempt in range(3):
                    if MUSIC_STATE["stop_requested"]:
                        break
                    if not uclient or not getattr(uclient, "is_connected", False):
                        uclient = await _music_get_history_client()
                        if not uclient:
                            await _music_interruptible_sleep(15)
                            continue
                    await _scan_single_source(uclient, src, mode=cur_mode)
                    if src.get("status") != "error" or MUSIC_STATE["stop_requested"]:
                        break
                    cur_mode = "resume"
                    backoff = 15 * (attempt + 1)
                    logger.warning(f"🔁 [MusicAddon] Retrying {src['key']} in {backoff}s (attempt {attempt + 2}/3)...")
                    await _music_interruptible_sleep(backoff)
                gc.collect()

            if not MUSIC_STATE["stop_requested"]:
                if MUSIC_STATE["config"].get("auto_dedupe"):
                    await deduplicate_music_library(delete_from_telegram=True)
                cfg_now = MUSIC_STATE.get("config") or {}
                cfg_now["scan_wanted"] = False
                cfg_now.pop("scan_target_key", None)
                await _music_save_config_safe(cfg_now)
        except asyncio.CancelledError:
            pass
        finally:
            if MUSIC_STATE.get("scan_task") is my_task:
                MUSIC_STATE["scanning"] = False
                MUSIC_STATE["active_source_key"] = ""
                MUSIC_STATE["active_source_title"] = ""
                MUSIC_STATE["current_item"] = ""
                MUSIC_STATE["scan_task"] = None

    MUSIC_STATE["scan_task"] = asyncio.create_task(_runner())
    return {"status": "success", "message": f"Scan started ({mode}) for {len(queue)} source(s)."}


async def stop_music_scan(preserve_resume=False, target_source_key=None):
    cfg = MUSIC_STATE.get("config") or {}
    if target_source_key and MUSIC_STATE.get("active_source_key") != target_source_key:
        for src in cfg.get("sources", []):
            if src.get("key") == target_source_key:
                src["status"] = "paused"
                src["completed"] = False
        await _music_save_config_safe(cfg)
        return {"status": "success", "message": f"Source paused ({target_source_key})."}

    MUSIC_STATE["stop_requested"] = True
    task = MUSIC_STATE.get("scan_task")
    if task and not task.done():
        task.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
            pass

    changed = False
    if not preserve_resume:
        if cfg.get("scan_wanted") or "scan_target_key" in cfg:
            cfg["scan_wanted"] = False
            cfg.pop("scan_target_key", None)
            changed = True
    for src in cfg.get("sources", []):
        if src.get("status") == "scanning" or (target_source_key and src.get("key") == target_source_key):
            src["status"] = "paused"
            src["completed"] = False
            changed = True
    if changed:
        await _music_save_config_safe(cfg)

    MUSIC_STATE["scanning"] = False
    MUSIC_STATE["active_source_key"] = ""
    MUSIC_STATE["active_source_title"] = ""
    MUSIC_STATE["current_item"] = ""
    MUSIC_STATE["flood_wait_until"] = 0.0
    MUSIC_STATE["scan_task"] = None
    return {"status": "success", "message": "Scan paused and checkpoint saved to MongoDB."}

async def _music_is_monitored_chat(_, __, message):
    return bool(message.chat and int(message.chat.id) in MUSIC_SOURCE_CHAT_IDS)


_is_music_source_filter = filters.create(_music_is_monitored_chat)


async def _music_realtime_handler(client, message):
    if not message.chat:
        return
    chat_id = int(message.chat.id)
    for t_uid in list(_MUSIC_CHAT_TENANTS.get(chat_id, ())):
        if client is not app and client is not USER_CLIENTS.get(t_uid):
            continue
        create_tenant_task(t_uid, _music_realtime_handler_tenant(t_uid, client, message))


async def _music_realtime_handler_tenant(t_uid: int, client, message):
    if not await db.has_permission(t_uid, "allow_music"):
        return
    tid = None
    try:
        cfg = MUSIC_STATE.get("config") or {}
        if not cfg.get("enabled") or not cfg.get("auto_scan_new", True):
            return
        is_zip_msg = _music_is_zip_message(message)
        if not message.chat or (not is_zip_msg and not _music_is_audio_message(message)):
            return

        chat_id = int(message.chat.id)
        matched_src = None
        for src in cfg.get("sources", []):
            if not src.get("enabled", True) or int(src.get("chat_id", 0)) != chat_id:
                continue
            if _msg_matches_topic(message, src.get("topic_id")):
                matched_src = src
                break
        if not matched_src:
            return

        tid = _make_track_id(chat_id, message.id)
        if tid in MUSIC_TRACK_BY_ID or tid in _MUSIC_LIVE_INFLIGHT:
            tid = None
            return
        _MUSIC_LIVE_INFLIGHT.add(tid)

        async with _MUSIC_LIVE_SEM:
            _st = _music_store()
            if _st.has_music_msg_ref(chat_id, int(message.id)):
                return
            if is_zip_msg:
                zip_tracks = await parse_music_zip_message(
                    message, client, chat_id, topic_id=matched_src.get("topic_id"), source_key=matched_src["key"]
                )
                if not zip_tracks:
                    return
                _st.add_music_msg_ref(chat_id, int(zip_tracks[0]["msg_id"]), "zip", zip_tracks[0]["id"])
                for zt in zip_tracks:
                    if zt.get("zip_parts"):
                        await _m_purge_stale_split_docs(chat_id, zt["msg_id"], zt["zip_parts"])
                await db.bulk_upsert_music_tracks([_music_strip_internal_fields(zt) for zt in zip_tracks])
                if message.id > int(matched_src.get("highest_msg_id") or 0):
                    matched_src["highest_msg_id"] = int(message.id)
                _music_recalc_source_counts(matched_src)
                await _music_save_config_safe(cfg)
                logger.info(f"📦 [MusicAddon] Live-indexed {len(zip_tracks)} track(s) from ZIP in {matched_src['title']}")
                return

            if _st.has_music_track(tid):
                return
            track = await parse_music_track_message(
                message, client, chat_id, topic_id=matched_src.get("topic_id"), source_key=matched_src["key"]
            )
            if not track:
                return
            if track.get("zip_parts"):
                await _m_purge_stale_split_docs(chat_id, track["msg_id"], track["zip_parts"])

            if cfg.get("auto_dedupe") and not track.get("keep"):
                def _find_dedupe_cands():
                    out = []
                    if track.get("isrc"):
                        out.extend(_st.find_music_by_isrc(track["isrc"]))
                    if track.get("title"):
                        out.extend(_st.search_music_candidates(track["title"], limit=60))
                    return out
                cands = await asyncio.to_thread(_find_dedupe_cands)
                existing_dup = next(
                    (t for t in cands if not t.get("keep") and not t.get("is_zip_entry") and _music_is_duplicate(t, track)),
                    None,
                )
                if existing_dup:
                    if _music_quality_score(track) > _music_quality_score(existing_dup):
                        try:
                            await client.delete_messages(int(existing_dup["chat_id"]), int(existing_dup["msg_id"]))
                        except Exception:
                            pass
                        await db.delete_music_tracks([existing_dup["id"]])
                    else:
                        try:
                            await client.delete_messages(chat_id, int(message.id))
                        except Exception:
                            pass
                        return

            await db.upsert_music_track(_music_strip_internal_fields(track))
            if message.id > int(matched_src.get("highest_msg_id") or 0):
                matched_src["highest_msg_id"] = int(message.id)
            _music_recalc_source_counts(matched_src)
            await _music_save_config_safe(cfg)
            logger.info(f"🎵 [MusicAddon] Live-indexed from {matched_src['title']}: {track.get('title')}")
    except Exception as e:
        logger.warning(f"[MusicAddon] Live handler error: {e}")
    finally:
        if tid:
            _MUSIC_LIVE_INFLIGHT.discard(tid)

async def _music_bind_listeners():
    clients = [app]
    owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
    if owner_id and owner_id in USER_CLIENTS:
        clients.append(USER_CLIENTS[owner_id])
    for c in clients:
        key = id(c)
        if key not in MUSIC_STATE["handlers_bound"]:
            c.add_handler(MessageHandler(_music_realtime_handler, _is_music_source_filter), group=2)
            MUSIC_STATE["handlers_bound"].add(key)


async def deduplicate_music_library(delete_from_telegram=True):
    store = _music_store()
    uclient = await _music_get_history_client() if delete_from_telegram else None

    def _find_dupes_sync():
        all_rows = list(store.iter_music_tracks_ordered(batch_size=2000))
        all_rows.sort(key=lambda t: (-_music_quality_score(t), -int(t.get("sizeBytes") or 0), int(t.get("msg_id") or 0)))

        by_isrc = {}
        by_title = {}
        removed_local = []
        for track in all_rows:
            if track.get("keep") or track.get("is_zip_entry"):
                continue
            cands = []
            isrc_k = (track.get("isrc") or "").strip().upper()
            if isrc_k and isrc_k in by_isrc:
                cands.extend(by_isrc[isrc_k])
            t_k = _music_get_core_title_dedupe(track.get("title")) or _music_normalize_title(track.get("title"))
            if t_k and t_k in by_title:
                cands.extend(by_title[t_k])
            dup = next((k for k in cands if _music_is_duplicate(k, track)), None)
            if dup:
                removed_local.append({"deleted": track, "kept": dup})
            else:
                if isrc_k:
                    by_isrc.setdefault(isrc_k, []).append(track)
                if t_k:
                    by_title.setdefault(t_k, []).append(track)
        return len(all_rows), removed_local

    checked_total, removed = await asyncio.to_thread(_find_dupes_sync)

    if removed and delete_from_telegram and uclient:
        by_chat = {}
        for r in removed:
            by_chat.setdefault(int(r["deleted"]["chat_id"]), []).append(int(r["deleted"]["msg_id"]))
        for cid, mids in by_chat.items():
            for i in range(0, len(mids), 100):
                for _try in range(3):
                    try:
                        await _tg_pace_client(uclient, base_gap=1.0)
                        await uclient.delete_messages(cid, mids[i:i + 100])
                        _tg_mark_client_ok(uclient, base_gap=1.0)
                        break
                    except Exception as e:
                        fw_s = _tg_extract_flood_seconds(e)
                        if fw_s > 0:
                            await _music_sleep_floodwait(fw_s, client=uclient)
                            continue
                        logger.warning(f"[MusicAddon] Dedupe delete failed in {cid}: {e}")
                        break

    if removed and delete_from_telegram:
        for r in removed:
            tid = str(r["deleted"]["id"])
            MUSIC_FAST_START_CACHE.delete(tid)
            MUSIC_TAG_SLICE_CACHE.delete(tid)
            MUSIC_ARTWORK_CACHE.delete(tid)
        await db.delete_music_tracks([str(r["deleted"]["id"]) for r in removed])

    return {
        "checked": checked_total,
        "duplicatesRemoved": len(removed),
        "details": [
            {
                "track": r["kept"].get("title"),
                "artist": r["kept"].get("artist"),
                "kept": r["kept"].get("quality"),
                "deleted": r["deleted"].get("quality"),
            }
            for r in removed[:200]
        ],
    }

async def _music_deflate_stream_generator(primary, chat_id, parts_map, zip_offset, comp_size, uncomp_start, uncomp_len, valid_pool=None):
    """Streams a DEFLATE-compressed (method=8) ZIP entry on-the-fly with bounded RAM (~1 MB)."""
    if uncomp_len <= 0 or comp_size <= 0:
        return
    decomp = zlib.decompressobj(-zlib.MAX_WBITS)
    to_skip = max(0, int(uncomp_start))
    remaining = int(uncomp_len)
    max_slice = 512 * 1024

    gen = parallel_stream_generator(primary, chat_id, parts_map, zip_offset, comp_size, valid_pool=valid_pool)
    try:
        async for comp_chunk in gen:
            if remaining <= 0:
                break
            out = await asyncio.to_thread(decomp.decompress, comp_chunk, max_slice)
            while out:
                if to_skip > 0:
                    if len(out) <= to_skip:
                        to_skip -= len(out)
                        out = b""
                    else:
                        out = out[to_skip:]
                        to_skip = 0
                if out:
                    if len(out) > remaining:
                        out = out[:remaining]
                    yield out
                    remaining -= len(out)
                    if remaining <= 0:
                        break
                if decomp.unconsumed_tail and remaining > 0:
                    out = await asyncio.to_thread(decomp.decompress, decomp.unconsumed_tail, max_slice)
                else:
                    break
            if decomp.eof and not decomp.unconsumed_tail:
                break

        if remaining > 0:
            tail = await asyncio.to_thread(decomp.flush)
            if tail:
                if to_skip > 0:
                    tail = tail[to_skip:]
                if tail:
                    yield tail[:remaining]
    finally:
        if hasattr(gen, "aclose"):
            try:
                await asyncio.wait_for(gen.aclose(), timeout=1.0)
            except Exception:
                pass


async def _music_prewarm_preamble(track_id):
    tid = str(track_id)
    tr_check = await asyncio.to_thread(_music_store().get_music_track, tid)
    if tr_check and _music_direct_worker_url(tr_check, count_dispatch=False):
        return
    existing = MUSIC_FAST_START_CACHE.get(tid)
    if existing and len(existing) >= MUSIC_FAST_START_BYTES:
        return
    if tid in MUSIC_PREWARM_TASKS and not MUSIC_PREWARM_TASKS[tid].done():
        return

    async def _worker():
        try:
            track = tr_check or await asyncio.to_thread(_music_store().get_music_track, tid)
            if not track:
                return
            chat_id, msg_id = int(track["chat_id"]), int(track["msg_id"])
            total_size = int(track.get("sizeBytes") or 0)
            target_len = min(MUSIC_FAST_START_BYTES, total_size) if total_size > 0 else MUSIC_FAST_START_BYTES
            owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
            pool, _ = await _music_get_bot_pool(owner_id, chat_id, msg_id)
            primary = pool[0] if pool else (await _music_get_history_client() or app)
            zip_offset = int(track.get("zip_data_offset") or 0)
            zip_method = int(track.get("zip_method") or 0)
            zip_comp_size = int(track.get("zip_comp_size") or 0)
            if zip_method == 8 and zip_comp_size > 0:
                end_need = zip_offset + zip_comp_size
                parts = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": end_need, "size": end_need}]
                stream_gen = _music_deflate_stream_generator(primary, chat_id, parts, zip_offset, zip_comp_size, 0, target_len, valid_pool=pool)
            else:
                end_need = zip_offset + max(total_size, target_len)
                parts = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": end_need, "size": end_need}]
                stream_gen = parallel_stream_generator(primary, chat_id, parts, zip_offset, target_len, valid_pool=pool)
            buf = bytearray()
            try:
                async for chunk in stream_gen:
                    buf.extend(chunk)
                    if len(buf) >= target_len:
                        break
            finally:
                if hasattr(stream_gen, "aclose"):
                    try:
                        await asyncio.wait_for(stream_gen.aclose(), timeout=1.0)
                    except Exception:
                        pass
            if buf:
                data = bytes(buf[:target_len])
                MUSIC_FAST_START_CACHE.set(tid, data)
                MUSIC_TAG_SLICE_CACHE.set(tid, data[:MUSIC_TAG_SLICE_BYTES])
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        finally:
            MUSIC_PREWARM_TASKS.pop(tid, None)

    MUSIC_PREWARM_TASKS[tid] = asyncio.create_task(_worker())


async def _auto_resume_music_scan(target_source_key=None):
    for attempt in range(6):
        await asyncio.sleep(6 if attempt == 0 else 10)
        cfg = MUSIC_STATE.get("config") or {}
        if not cfg.get("enabled") or not cfg.get("scan_wanted") or MUSIC_STATE.get("scanning"):
            return
        uclient = await _music_get_history_client()
        if uclient:
            logger.info("🔄 [MusicAddon] Auto-resuming interrupted background scan...")
            await run_music_scan_queue(mode="resume", target_source_key=target_source_key)
            return
    logger.warning("⚠️ [MusicAddon] Auto-resume skipped: Telegram User Session not ready.")


async def _boot_single_music_tenant(uid: int):
    uid = int(uid)
    perms = await db.get_user_permissions(uid)
    set_tenant_shared_workers_flag(uid, bool(perms.get("allow_shared_workers", False)))
    if not await db.has_permission(uid, "allow_music"):
        MUSIC_STATE["ready"] = False
        MUSIC_STATE["loaded"] = True
        return

    cfg = await db.get_music_addon_config()
    if not cfg and not perms.get("allow_core_db_fallback", False):
        MUSIC_STATE["config"] = {"enabled": False, "sources": []}
        MUSIC_STATE["owner_user_id"] = uid
        MUSIC_STATE["ready"] = False
        MUSIC_STATE["loaded"] = True
        return

    changed = False
    was_interrupted = False
    if not cfg.get("url_secret"):
        cfg["url_secret"] = (os.environ.get("MUSIC_URL_SECRET", "").strip() if db.is_owner(uid) else "") or secrets.token_hex(6)
        changed = True
    if "sources" not in cfg or not isinstance(cfg["sources"], list):
        cfg["sources"] = []
        changed = True
    if "auto_scan_new" not in cfg:
        cfg["auto_scan_new"] = True
        changed = True
    for src in cfg.get("sources", []):
        if src.get("status") == "scanning":
            src["status"] = "paused"
            was_interrupted = True
            changed = True
    if was_interrupted and not cfg.get("scan_wanted"):
        cfg["scan_wanted"] = True
        changed = True
    cfg["owner_user_id"] = uid
    if changed:
        try:
            await _music_save_config_safe(cfg)
        except Exception:
            pass

    MUSIC_STATE["config"] = cfg
    MUSIC_STATE["owner_user_id"] = uid
    MUSIC_STATE["loaded"] = True
    register_tenant_route_keys("music", uid, cfg.get("url_secret", ""), cfg.get("auth_username", ""))

    if not cfg.get("enabled"):
        MUSIC_STATE["ready"] = False
        _music_refresh_source_chat_set()
        return

    try:
        tot_tracks = await _music_ensure_sqlite_hydrated(uid, cfg)
    except Exception:
        MUSIC_STATE["ready"] = False
        return

    for src in cfg.get("sources", []):
        _music_recalc_source_counts(src)
    logger.info(f"🎵 [MusicAddon] User {uid} ready on SQLite disk index ({tot_tracks} track(s), tier={_MUSIC_RAM_TIER}).")

    _music_refresh_source_chat_set()
    MUSIC_STATE["ready"] = True
    await _music_bind_listeners()
    if cfg.get("scan_wanted"):
        create_tenant_task(uid, _auto_resume_music_scan(cfg.get("scan_target_key")))


async def _music_ensure_sqlite_hydrated(uid: int, cfg: dict, force: bool = False) -> int:
    async with _MUSIC_SYNC_LOCK:
        store = sqlite_cache.get(uid)
        if not force and store.get_meta("music_synced") == "1":
            tot = store.count_music()[0]
            if tot > 0 or await db.count_music_tracks(user_id=uid) == 0:
                return tot

        src_maps = _music_source_maps(cfg)
        await asyncio.to_thread(store.clear_music)
        total_loaded = 0
        seen_full = {}
        for attempt in range(1, 4):
            try:
                async for batch in db.iter_music_tracks_batches(user_id=uid, page_size=2000):
                    await asyncio.to_thread(store.upsert_music_tracks, batch, src_maps, seen_full, True)
                    total_loaded += len(batch)
                store.set_meta("music_synced", "1")
                _music_trim_ram()
                return total_loaded
            except Exception as exc:
                logger.warning(f"⚠️ [MusicAddon] User {uid} SQLite sync failed ({attempt}/3): {exc}")
                if attempt < 3:
                    await asyncio.sleep(3 * attempt)
                    await asyncio.to_thread(store.clear_music)
                    seen_full.clear()
                    total_loaded = 0
                else:
                    raise
        return total_loaded

async def ensure_music_tenant_loaded(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        if not MUSIC_STATE.get("loaded"):
            await _boot_single_music_tenant(uid)
    finally:
        reset_tenant_uid(tok)


async def reload_user_music_state(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        MUSIC_STATE["loaded"] = False
        sqlite_cache.get(uid).set_meta("music_synced", "0")
        await _boot_single_music_tenant(uid)
    finally:
        reset_tenant_uid(tok)


async def unload_user_music_state(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        if MUSIC_STATE.get("scanning"):
            await stop_music_scan()
        unregister_tenant_route_keys("music", uid)
        for cid in list(_MUSIC_CHAT_TENANTS.keys()):
            _MUSIC_CHAT_TENANTS[cid].discard(uid)
            if not _MUSIC_CHAT_TENANTS[cid]:
                _MUSIC_CHAT_TENANTS.pop(cid, None)
        MUSIC_SOURCE_CHAT_IDS.clear()
        MUSIC_SOURCE_CHAT_IDS.update(_MUSIC_CHAT_TENANTS.keys())
        clear_tenant_proxies(uid, group="music")
        sqlite_cache.close_user(uid)
    finally:
        reset_tenant_uid(tok)

async def init_music_addon_service(user_id=None):
    target_uids = [int(user_id)] if user_id is not None else await db.get_all_tenant_boot_uids()
    for uid in target_uids:
        if not await db.has_permission(uid, "allow_music"):
            continue
        tok = set_tenant_uid(uid)
        try:
            await db.ensure_music_indexes()
            await _boot_single_music_tenant(uid)
        except Exception as exc:
            logger.debug(f"[MusicAddon] Boot skipped for user {uid}: {exc}")
        finally:
            reset_tenant_uid(tok)
# ------------------------------------------------------------------------------
# Secret Verification, Username/Password Auth & Base URL Helpers
# ------------------------------------------------------------------------------

_MUSIC_AUTH_FAILS = {}
_MUSIC_AUTH_MAX_FAILS = 15
_MUSIC_AUTH_WINDOW_SEC = 60


def _music_client_ip(request) -> str:
    fwd = (request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
    return fwd or (request.remote or "unknown")


def _music_is_rate_limited(request) -> bool:
    ip = _music_client_ip(request)
    now = time.monotonic()
    hits = [ts for ts in _MUSIC_AUTH_FAILS.get(ip, []) if now - ts < _MUSIC_AUTH_WINDOW_SEC]
    if hits:
        _MUSIC_AUTH_FAILS[ip] = hits
    else:
        _MUSIC_AUTH_FAILS.pop(ip, None)
    return len(hits) >= _MUSIC_AUTH_MAX_FAILS


def _music_note_auth_result(request, ok: bool):
    ip = _music_client_ip(request)
    if ok:
        _MUSIC_AUTH_FAILS.pop(ip, None)
        return
    now = time.monotonic()
    hits = [ts for ts in _MUSIC_AUTH_FAILS.get(ip, []) if now - ts < _MUSIC_AUTH_WINDOW_SEC]
    hits.append(now)
    _MUSIC_AUTH_FAILS[ip] = hits
    if len(_MUSIC_AUTH_FAILS) > 500:
        _MUSIC_AUTH_FAILS.clear()


def _music_parse_basic_auth(request):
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


def _music_has_custom_login(cfg=None) -> bool:
    c = cfg if cfg is not None else (MUSIC_STATE.get("config") or {})
    return bool((c.get("auth_username") or "").strip() and (c.get("auth_password") or "").strip())


def _music_check_secret(request):
    cfg = MUSIC_STATE.get("config") or {}
    expected = (cfg.get("url_secret") or "").strip()
    if not expected:
        return True

    provided = (
        request.match_info.get("secret")
        or request.query.get("secret")
        or request.query.get("apiKey")
        or request.headers.get("X-Secret-Token", "")
    )
    if provided and hmac.compare_digest(str(provided), expected):
        return True

    auth = request.headers.get("Authorization", "")
    if auth == f"Bearer {expected}":
        return True
    user, pwd = _music_parse_basic_auth(request)
    if user is not None:
        if _music_has_custom_login(cfg):
            if hmac.compare_digest(user, cfg["auth_username"].strip()) and hmac.compare_digest(pwd, cfg["auth_password"].strip()):
                return True
        elif hmac.compare_digest(user, expected) or hmac.compare_digest(pwd, expected):
            return True

    return False


def _music_check_webdav_auth(request) -> bool:
    cfg = MUSIC_STATE.get("config") or {}
    if _music_has_custom_login(cfg):
        user, pwd = _music_parse_basic_auth(request)
        if user is None:
            return False
        return (
            hmac.compare_digest(user, cfg["auth_username"].strip())
            and hmac.compare_digest(pwd, cfg["auth_password"].strip())
        )
    return _music_check_secret(request)


def _music_check_subsonic_auth(request, params=None) -> bool:
    cfg = MUSIC_STATE.get("config") or {}
    q = params if params is not None else request.query

    if _music_has_custom_login(cfg):
        exp_u = cfg["auth_username"].strip()
        exp_p = cfg["auth_password"].strip()

        b_user, b_pwd = _music_parse_basic_auth(request)
        if b_user is not None and hmac.compare_digest(b_user, exp_u) and hmac.compare_digest(b_pwd, exp_p):
            return True

        sub_u = str(q.get("u") or "").strip()
        if not sub_u or not hmac.compare_digest(sub_u, exp_u):
            return False

        sub_p = str(q.get("p") or "")
        if sub_p:
            if hmac.compare_digest(sub_p, exp_p):
                return True
            if sub_p.startswith("enc:"):
                try:
                    if hmac.compare_digest(bytes.fromhex(sub_p[4:]).decode("utf-8"), exp_p):
                        return True
                except Exception:
                    pass

        sub_t = str(q.get("t") or "")
        sub_s = str(q.get("s") or "")
        if sub_t and sub_s:
            digest = hashlib.md5(f"{exp_p}{sub_s}".encode("utf-8")).hexdigest().lower()
            if hmac.compare_digest(digest, sub_t.lower()):
                return True
        return False

    # Legacy secret fallback when custom username/password is not configured
    if _music_check_secret(request):
        return True
    expected = (cfg.get("url_secret") or "").strip()
    if not expected:
        return True
    sub_p = str(q.get("p") or "")
    if sub_p:
        if hmac.compare_digest(sub_p, expected):
            return True
        if sub_p.startswith("enc:"):
            try:
                if hmac.compare_digest(bytes.fromhex(sub_p[4:]).decode("utf-8"), expected):
                    return True
            except Exception:
                pass
    sub_t = str(q.get("t") or "")
    sub_s = str(q.get("s") or "")
    if sub_t and sub_s:
        digest = hashlib.md5(f"{expected}{sub_s}".encode("utf-8")).hexdigest().lower()
        if hmac.compare_digest(digest, sub_t.lower()):
            return True
    return False


def _music_root_url(request):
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
            return f"https://{fwd_host}/music"
    cfg = MUSIC_STATE.get("config") or {}
    pub = (cfg.get("public_url") or os.environ.get("MUSIC_PUBLIC_URL") or "").strip().rstrip("/")
    if not pub:
        proto = request.headers.get("X-Forwarded-Proto", request.scheme or "http").split(",")[0].strip()
        host = fwd_host or request.host
        pub = f"{proto}://{host}"
    return f"{pub}/music"

def _music_base_url(request):
    cfg = MUSIC_STATE.get("config") or {}
    secret = (cfg.get("url_secret") or "").strip()
    root = _music_root_url(request)
    return f"{root}/{secret}" if secret else root

# ------------------------------------------------------------------------------
# BitChord, Artwork, Audio Stream & M3U Endpoints
# ------------------------------------------------------------------------------

async def _music_cors_preflight_handler(request):
    extra = {"DAV": "1, 2", "MS-Author-Via": "DAV", "Allow": "OPTIONS, GET, HEAD, PROPFIND"} if "/dav" in request.path else {}
    return web.Response(status=200, headers=_music_cors_headers(extra))


async def _music_icon_handler(request):
    global _MUSIC_DEFAULT_ICON_BYTES
    icon_file = BASE_DIR / "icon.png"
    if icon_file.exists():
        return web.FileResponse(icon_file, headers=_music_cors_headers({"Cache-Control": "public, max-age=86400"}))
    if _MUSIC_DEFAULT_ICON_BYTES is None:
        img = Image.new("RGBA", (256, 256), (15, 23, 42, 255))
        draw = ImageDraw.Draw(img)
        draw.ellipse((24, 24, 232, 232), fill=(56, 189, 248, 255))
        draw.ellipse((64, 64, 192, 192), fill=(15, 23, 42, 255))
        draw.polygon([(112, 92), (168, 128), (112, 164)], fill=(255, 255, 255, 255))
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        _MUSIC_DEFAULT_ICON_BYTES = buf.getvalue()
    return web.Response(
        body=_MUSIC_DEFAULT_ICON_BYTES,
        content_type="image/png",
        headers=_music_cors_headers({"Cache-Control": "public, max-age=86400"}),
    )


async def _music_manifest_handler(request):
    if not _music_check_secret(request):
        return web.json_response({"error": "Unauthorized"}, status=401, headers=_music_cors_headers())
    base = _music_base_url(request)
    tot_songs = (await asyncio.to_thread(_music_store().count_music))[0]
    manifest = {
        "id": "com.personal.telegrammusic",
        "name": "Destiny Telegram Music",
        "version": f"{MUSIC_ADDON_VERSION} • {tot_songs} songs",
        "description": "Multi-channel hi-res, lossless, and Dolby Atmos music library streamed from Telegram",
        "icon": f"{base}/icon.png",
        "canServeLossless": True,
        "canServeDolbyAtmos": True,
        "resources": ["search", "stream", "isrc"],
        "types": ["track"],
        "contentType": "music",
        "settings": [
            {
                "key": "quality",
                "type": "select",
                "default": "lossless",
                "options": [
                    {"label": "Lossless (FLAC/ALAC)", "value": "lossless"},
                    {"label": "High (320kbps MP3)", "value": "high"},
                    {"label": "Low (Data Saver)", "value": "low"},
                ],
            },
            {
                "key": "atmos",
                "type": "select",
                "default": "auto",
                "options": [
                    {"label": "Dolby Atmos (Spatial Audio)", "value": "auto"},
                    {"label": "Stereo Only", "value": "off"},
                ],
            },
        ],
        "endpoints": {
            "search": f"{base}/search?q={{query}}",
            "isrc": f"{base}/isrc/{{isrc}}",
            "stream": f"{base}/stream/{{id}}",
            "audio": f"{base}/audio/{{id}}",
        },
    }
    return web.json_response(manifest, headers=_music_cors_headers({"Cache-Control": "public, max-age=600"}))


async def _music_search_handler(request):
    if not _music_check_secret(request):
        return web.json_response({"error": "Unauthorized"}, status=401, headers=_music_cors_headers())
    started = time.monotonic()
    q = (request.query.get("q") or "").strip()
    base = _music_base_url(request)
    prefers_atmos = request.query.get("atmos") in ("auto", "true")
    try:
        target_dur = int(request.query.get("duration") or request.query.get("d") or 0) or None
    except ValueError:
        target_dur = None

    matches, scored = await asyncio.to_thread(_music_search_tracks, q, prefers_atmos, target_dur)
    if scored and scored[0][0] >= 200:
        asyncio.create_task(_music_prewarm_preamble(scored[0][1]["id"]))

    _music_record_request({
        "timestamp": int(time.time()),
        "type": "search",
        "query": q,
        "resultsCount": len(matches),
        "elapsedMs": round((time.monotonic() - started) * 1000, 1),
    })
    return web.json_response(
        {"tracks": [_music_format_track_for_client(t, base) for t in matches[:60]]},
        headers=_music_cors_headers({"Cache-Control": "no-cache, no-store, must-revalidate"}),
    )


async def _music_isrc_handler(request):
    if not _music_check_secret(request):
        return web.json_response({"error": "Unauthorized"}, status=401, headers=_music_cors_headers())
    raw_code = request.match_info.get("code") or request.query.get("code") or request.query.get("isrc") or ""
    clean = re.sub(r"\.json$", "", str(raw_code), flags=re.I).strip().upper()
    if not clean:
        if "resolve-isrc" in request.path:
            return web.json_response({"error": "ISRC required", "trackId": None}, status=400, headers=_music_cors_headers())
        return web.json_response({"error": "ISRC required", "tracks": []}, status=400, headers=_music_cors_headers())

    base = _music_base_url(request)
    matches = await asyncio.to_thread(_music_store().find_music_by_isrc, clean)
    if "resolve-isrc" in request.path:
        if matches:
            return web.json_response({"trackId": matches[0]["id"], "id": matches[0]["id"]}, headers=_music_cors_headers())
        return web.json_response({"error": "Track not found", "trackId": None}, status=404, headers=_music_cors_headers())

    return web.json_response({"tracks": [_music_format_track_for_client(t, base) for t in matches]}, headers=_music_cors_headers())


async def _music_stream_meta_handler(request):
    if not _music_check_secret(request):
        return web.json_response({"error": "Unauthorized"}, status=401, headers=_music_cors_headers())
    tid = str(request.match_info.get("id", ""))
    track = await asyncio.to_thread(_music_store().get_music_track, tid)
    if not track:
        return web.json_response({"error": "Track not found"}, status=404, headers=_music_cors_headers())

    direct_worker_url = _music_direct_worker_url(track, count_dispatch=True)
    if not direct_worker_url:
        asyncio.create_task(_music_prewarm_preamble(tid))
    base = _music_base_url(request)
    is_atmos = bool(track.get("isAtmos"))
    fmt = (track.get("format") or "flac").lower()
    is_lossless = fmt in MUSIC_LOSSLESS_FORMATS
    is_hires = is_lossless and (
        fmt in ("dsf", "dff")
        or (track.get("bitDepth") and track["bitDepth"] > 16)
        or (track.get("sampleRate") and track["sampleRate"] > 44100)
    )
    tier = "DOLBY_ATMOS" if is_atmos else ("HI_RES" if is_hires else ("LOSSLESS" if is_lossless else "HIGH"))
    return web.json_response(
        {
            "url": direct_worker_url or f"{base}/audio/{tid}",
            "format": "eac3-joc" if is_atmos else fmt,
            "codec": "eac3-joc" if is_atmos else fmt,
            "container": "mp4" if is_atmos else fmt,
            "manifest": "none",
            "encrypted": False,
            "audioMode": "DOLBY_ATMOS" if is_atmos else "STEREO",
            "sampleRate": track.get("sampleRate") or 44100,
            "bitDepth": track.get("bitDepth") or 16,
            "quality": tier,
            "audioQuality": tier,
            "tier": tier,
            "streamQuality": "Dolby Atmos" if is_atmos else (track.get("quality") or tier),
            "description": track.get("quality") or tier,
        },
        headers=_music_cors_headers({"Cache-Control": "no-store"}),
    )


async def _music_ensure_artwork_file(tid: str):
    """
    Resolves & caches the 100% untouched original cover (ZIP folder cover -> embedded track cover -> TG thumb)
    strictly on disk for zero-RAM FileResponse serving. Returns (disk_path, mime) or (None, None).
    """
    tid_s = str(tid)
    track = await asyncio.to_thread(_music_store().get_music_track, tid_s)
    if not track:
        return None, None

    art_key = _music_art_key(track)
    dpath, dmime, _ = _music_art_find_disk(art_key)
    if dpath:
        return dpath, dmime
    if _music_art_is_missing_key(art_key):
        return None, None

    inflight_key = art_key or tid_s
    if inflight_key in _M_ART_INFLIGHT:
        return await _M_ART_INFLIGHT[inflight_key]

    async def _load():
        global _M_ART_RR_IDX
        async with _M_ART_SEM:
            p2, m2, _ = _music_art_find_disk(art_key)
            if p2:
                return p2, m2

            chat_id, msg_id = int(track["chat_id"]), int(track["msg_id"])
            owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
            pool, _ = await _music_get_bot_pool(owner_id, chat_id, msg_id)
            if pool:
                rr = _M_ART_RR_IDX % len(pool)
                _M_ART_RR_IDX += 1
                client = pool[rr]
                ordered_pool = pool[rr:] + pool[:rr]
            else:
                client = await _music_get_history_client() or app
                ordered_pool = [client]

            raw_img = b""
            embed_loc = None
            zip_offset = int(track.get("zip_data_offset") or 0)
            zip_method = int(track.get("zip_method") or 0)
            zip_comp_size = int(track.get("zip_comp_size") or 0)
            total_size = int(track.get("sizeBytes") or 0)

            async def _read_raw_range(parts_m, off: int, length: int) -> bytes:
                if length <= 0 or off < 0:
                    return b""
                buf = bytearray()
                async with aclosing(
                    parallel_stream_generator(client, chat_id, parts_m, off, length, valid_pool=ordered_pool)
                ) as strm:
                    async for ch in strm:
                        buf.extend(ch)
                        if len(buf) >= length:
                            break
                return bytes(buf[:length])

            # 1. Loose per-folder cover inside ZIP (exact untouched bytes)
            if track.get("zip_cover_offset") is not None and int(track.get("zip_cover_size") or 0) > 0:
                cov_off = int(track["zip_cover_offset"])
                cov_method = int(track.get("zip_cover_method") or 0)
                cov_read_sz = int(track.get("zip_cover_comp_size") or track["zip_cover_size"]) if cov_method == 8 else int(track["zip_cover_size"])
                if 0 < cov_read_sz <= _M_ART_MAX_SINGLE_BYTES:
                    c_parts = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": cov_off + cov_read_sz, "size": cov_off + cov_read_sz}]
                    raw_img = await _read_raw_range(c_parts, cov_off, cov_read_sz)
                    if raw_img and cov_method == 8:
                        try:
                            raw_img = await asyncio.to_thread(zlib.decompress, raw_img, -zlib.MAX_WBITS)
                        except Exception:
                            raw_img = b""

            # 2. Extract untouched embedded cover directly from the audio track itself
            if not raw_img and total_size > 0 and _music_can_have_embedded_art(track):
                fname = str(track.get("fileName") or f"{tid_s}.flac")
                ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else str(track.get("format") or "").lower()
                is_mp4 = ext in ("m4a", "m4b", "m4p", "alac") or bool(track.get("isAtmos")) or bool(track.get("is360"))

                async def _read_track_slice(off: int, length: int) -> bytes:
                    if length <= 0 or off < 0 or off >= total_size:
                        return b""
                    want = min(length, total_size - off)
                    # Reuse fast-start / tag RAM buffer if already warm (0 Telegram RPCs!)
                    if off == 0:
                        fs_b = MUSIC_FAST_START_CACHE.get(tid_s)
                        if fs_b and len(fs_b) >= want:
                            return fs_b[:want]
                    if zip_method == 8 and zip_comp_size > 0:
                        if off + want > 4 * 1024 * 1024:
                            return b""
                        d_parts = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": zip_offset + zip_comp_size, "size": zip_offset + zip_comp_size}]
                        buf_d = bytearray()
                        async with aclosing(
                            _music_deflate_stream_generator(client, chat_id, d_parts, zip_offset, zip_comp_size, off, want, valid_pool=ordered_pool)
                        ) as dstrm:
                            async for ch in dstrm:
                                buf_d.extend(ch)
                                if len(buf_d) >= want:
                                    break
                        return bytes(buf_d[:want])
                    t_parts = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": zip_offset + total_size, "size": zip_offset + total_size}]
                    return await _read_raw_range(t_parts, zip_offset + off, want)

                try:
                    head_len = min(1048576, total_size)
                    head = await _read_track_slice(0, head_len)

                    # 2a. FLAC native PICTURE block (handles multi-MB 3000x3000 PNGs cleanly)
                    if head[:4] == b"fLaC":
                        floc = _music_parse_flac_pic_loc(head)
                        if floc and floc.get("seek_to"):
                            seek_pos = int(floc["seek_to"])
                            jump_buf = await _read_track_slice(seek_pos, min(262144, total_size - seek_pos))
                            floc = _music_parse_flac_pic_loc(b"fLaC" + jump_buf)
                            if floc and "offset" in floc:
                                floc["offset"] = int(floc["offset"]) - 4 + seek_pos
                        if floc and "offset" in floc and "size" in floc:
                            if floc.get("data") is not None:
                                raw_img = floc["data"]
                                embed_loc = (int(floc["offset"]), int(floc["size"]))
                            else:
                                off_i, sz_i = int(floc["offset"]), int(floc["size"])
                                if off_i < len(head):
                                    rem_b = await _read_track_slice(len(head), (off_i + sz_i) - len(head))
                                    cand = head[off_i:] + rem_b
                                else:
                                    cand = await _read_track_slice(off_i, sz_i)
                                if len(cand) == sz_i:
                                    raw_img = cand
                                    embed_loc = (off_i, sz_i)

                    # 2b. MP4 / ALAC / M4A / Atmos covr atom (head or trailing moov)
                    elif is_mp4 or (len(head) >= 12 and head[4:8] == b"ftyp"):
                        cloc = _music_parse_mp4_covr_loc(head, base_offset=0)
                        if cloc:
                            if cloc.get("data") is not None:
                                raw_img = cloc["data"]
                                embed_loc = (int(cloc["offset"]), int(cloc["size"]))
                            else:
                                off_i, sz_i = int(cloc["offset"]), int(cloc["size"])
                                rem_b = await _read_track_slice(len(head), (off_i + sz_i) - len(head))
                                cand = head[off_i:] + rem_b
                                if len(cand) == sz_i:
                                    raw_img = cand
                                    embed_loc = (off_i, sz_i)
                        elif total_size > head_len and b"moov" not in head:
                            tail_len = min(1572864, total_size)
                            tail_off = total_size - tail_len
                            tail_b = await _read_track_slice(tail_off, tail_len)
                            cloc2 = _music_parse_mp4_covr_loc(tail_b, base_offset=tail_off)
                            if cloc2 and cloc2.get("data") is not None:
                                raw_img = cloc2["data"]
                                embed_loc = (int(cloc2["offset"]), int(cloc2["size"]))

                    # 2c. ID3v2 APIC at start (MP3 / FLAC-ID3)
                    elif head[:3] == b"ID3":
                        ires = await asyncio.to_thread(_music_parse_id3_pic_sync, head)
                        if ires and ires.get("need_total") and ires["need_total"] <= _M_ART_MAX_SINGLE_BYTES:
                            extra = await _read_track_slice(len(head), ires["need_total"] - len(head))
                            ires = await asyncio.to_thread(_music_parse_id3_pic_sync, head + extra)
                        if ires and ires.get("data"):
                            raw_img = ires["data"]

                    # 2d. DSF exact 64-bit metadata_offset tail ID3v2
                    elif head[:4] == b"DSD " and len(head) >= 28:
                        meta_off = int.from_bytes(head[20:28], "little")
                        if 0 < meta_off < total_size and (total_size - meta_off) <= _M_ART_MAX_SINGLE_BYTES:
                            dsf_tag = await _read_track_slice(meta_off, total_size - meta_off)
                            ires = await asyncio.to_thread(_music_parse_id3_pic_sync, dsf_tag)
                            if ires and ires.get("data"):
                                raw_img = ires["data"]

                    # 2e. Ogg / Opus METADATA_BLOCK_PICTURE or tail ID3v2/APEv2 (WAV, AIFF, WV, APE)
                    else:
                        raw_img = (await asyncio.to_thread(_music_parse_ogg_ape_pic_sync, head, fname)) or b""
                        if not raw_img and total_size > head_len and ext in ("wav", "aiff", "aif", "wv", "ape", "mpc"):
                            t_len = min(1048576, total_size)
                            t_buf = await _read_track_slice(total_size - t_len, t_len)
                            ires = await asyncio.to_thread(_music_parse_id3_pic_sync, t_buf)
                            if ires and ires.get("data"):
                                raw_img = ires["data"]
                            else:
                                raw_img = (await asyncio.to_thread(_music_parse_ogg_ape_pic_sync, t_buf, fname)) or b""
                except Exception:
                    raw_img = b""

            # 3. Last-resort fallback: Telegram message thumbnail (only if file has no cover of its own)
            if not raw_img and not track.get("is_zip_entry"):
                try:
                    msg = await get_client_msg(client, chat_id, msg_id)
                    media = msg.audio or msg.document
                    thumbs = getattr(media, "thumbs", None) or []
                    if thumbs:
                        thumb_bio = await client.download_media(thumbs[-1].file_id, in_memory=True)
                        raw_img = thumb_bio.getvalue() if hasattr(thumb_bio, "getvalue") else bytes(thumb_bio)
                except Exception:
                    raw_img = b""

            if not raw_img:
                await asyncio.to_thread(_music_art_mark_missing_sync, art_key)
                return None, None

            if embed_loc is not None and zip_method == 0 and track.get("embed_cover_offset") is None:
                _, e_mime = _music_art_detect_ext_mime(raw_img)
                track["embed_cover_offset"] = int(embed_loc[0])
                track["embed_cover_size"] = int(embed_loc[1])
                track["embed_cover_mime"] = e_mime
                create_tenant_task(owner_id, db.upsert_music_track(_music_strip_internal_fields(track)))

            return await asyncio.to_thread(_music_art_save_disk_sync, art_key, raw_img)

    task = asyncio.create_task(_load())
    _M_ART_INFLIGHT[inflight_key] = task
    try:
        return await task
    finally:
        _M_ART_INFLIGHT.pop(inflight_key, None)


def _music_art_file_response(request, art_path: str, art_mime: str, etag: str):
    hdrs = _music_cors_headers({
        "Content-Type": art_mime,
        "Cache-Control": "public, max-age=604800, immutable",
        "ETag": etag,
    })
    if request.method.upper() == "HEAD":
        hdrs["Content-Length"] = str(os.path.getsize(art_path))
        return web.Response(status=200, headers=hdrs)
    return web.FileResponse(art_path, headers=hdrs)


def _music_direct_cover_worker_url(track: dict):
    """Builds a 0%-VPS-bandwidth Cloudflare /tg URL for ZIP or stored embedded covers."""
    if not track or not _tenant_allows_shared_workers():
        return None
    wp = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
    if wp is None:
        return None
    chat_id, msg_id = int(track.get("chat_id") or 0), int(track.get("msg_id") or 0)
    if not chat_id or not msg_id:
        return None
    try:
        if track.get("zip_cover_offset") is not None and int(track.get("zip_cover_size") or 0) > 0:
            c_meth = int(track.get("zip_cover_method") or 0)
            c_sz = int(track["zip_cover_size"])
            c_csz = int(track.get("zip_cover_comp_size") or c_sz) if c_meth == 8 else 0
            c_mime = track.get("zip_cover_mime") or "image/jpeg"
            c_ext = "png" if "png" in c_mime else ("webp" if "webp" in c_mime else "jpg")
            return wp.build_tg_stream_url(
                chat_id=chat_id, message_id=msg_id, file_size=c_sz,
                filename=f"cover_{track['id']}.{c_ext}", mime=c_mime,
                feature="music", ttl=172800, count_dispatch=False,
                parts=track.get("zip_parts"), inner_offset=int(track["zip_cover_offset"]),
                compression_method=c_meth, comp_size=c_csz,
            )
        if track.get("embed_cover_offset") is not None and int(track.get("embed_cover_size") or 0) > 0 and int(track.get("zip_method") or 0) == 0:
            e_sz = int(track["embed_cover_size"])
            e_mime = track.get("embed_cover_mime") or "image/jpeg"
            e_ext = "png" if "png" in e_mime else ("webp" if "webp" in e_mime else "jpg")
            return wp.build_tg_stream_url(
                chat_id=chat_id, message_id=msg_id, file_size=e_sz,
                filename=f"cover_{track['id']}.{e_ext}", mime=e_mime,
                feature="music", ttl=172800, count_dispatch=False,
                parts=track.get("zip_parts"),
                inner_offset=int(track.get("zip_data_offset") or 0) + int(track["embed_cover_offset"]),
                compression_method=0, comp_size=0,
            )
    except Exception:
        return None
    return None


async def _music_artwork_handler(request):
    if not _music_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_music_cors_headers())
    tid = str(request.match_info.get("id", ""))
    etag = f'"{tid}-art-raw"'
    if request.headers.get("If-None-Match") == etag:
        return web.Response(status=304, headers=_music_cors_headers({"Cache-Control": "public, max-age=604800, immutable", "ETag": etag}))
    if request.query.get("no_worker") != "1":
        tr_c = await asyncio.to_thread(_music_store().get_music_track, tid)
        cf_cov = _music_direct_cover_worker_url(tr_c)
        if cf_cov:
            return web.Response(status=302, headers=_music_cors_headers({"Location": cf_cov, "Cache-Control": "public, max-age=3600"}))
    try:
        art_path, art_mime = await _music_ensure_artwork_file(tid)
        if not art_path:
            return web.Response(status=404, text="No artwork", headers=_music_cors_headers())
        return _music_art_file_response(request, art_path, art_mime, etag)
    except Exception:
        return web.Response(status=404, text="Artwork unavailable", headers=_music_cors_headers())

async def _music_stream_audio(track_id, request):
    tid = str(track_id)
    track = await asyncio.to_thread(_music_store().get_music_track, tid)
    if not track:
        return web.Response(status=404, text="Track not found", headers=_music_cors_headers())

    chat_id, msg_id = int(track["chat_id"]), int(track["msg_id"])
    owner_id = int(MUSIC_STATE.get("owner_user_id") or 0)
    pool, primary = None, None

    async def _ensure_pool():
        nonlocal pool, primary
        if primary is None:
            pool, _ = await _music_get_bot_pool(owner_id, chat_id, msg_id)
            primary = pool[0] if pool else (await _music_get_history_client() or app)

    zip_offset = int(track.get("zip_data_offset") or 0)
    total_size = int(track.get("sizeBytes") or 0)
    if total_size <= 0 and not track.get("is_zip_entry"):
        try:
            await _ensure_pool()
            msg = await get_client_msg(primary, chat_id, msg_id)
            media = msg.audio or msg.document
            total_size = int(getattr(media, "file_size", 0) or 0)
            if total_size > 0:
                track["sizeBytes"] = total_size
                create_tenant_task(owner_id, db.upsert_music_track(_music_strip_internal_fields(track)))
        except Exception:
            return web.Response(status=500, text="Unable to determine audio size", headers=_music_cors_headers())
    if total_size <= 0:
        return web.Response(status=500, text="Empty audio file", headers=_music_cors_headers())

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
        return web.Response(status=416, headers=_music_cors_headers({"Content-Range": f"bytes */{total_size}"}))

    start = max(0, min(start, total_size - 1))
    end = max(start, min(end, total_size - 1))
    bytes_needed = end - start + 1

    etag = f'"{tid}-{total_size}"'
    if not is_range and request.headers.get("If-None-Match") == etag:
        return web.Response(status=304, headers=_music_cors_headers({"ETag": etag}))

    content_type = (
        "audio/mp4"
        if track.get("format") == "eac3-joc"
        else (track.get("mimeType") or ("audio/flac" if track.get("format") == "flac" else "application/octet-stream"))
    )
    zip_method = int(track.get("zip_method") or 0)
    zip_comp_size = int(track.get("zip_comp_size") or 0)
    # Signal Accept-Ranges: none on large DEFLATE ZIP entries (>8 MB) so players skip 30-60s tail probes
    is_large_deflate = (zip_method == 8 and total_size > 8 * 1024 * 1024)
    if is_large_deflate and is_range and start > 16 * 1024 * 1024:
        return web.Response(
            status=416,
            headers=_music_cors_headers({"Accept-Ranges": "none", "Content-Range": f"bytes */{total_size}"}),
        )
    resp_headers = _music_cors_headers({
        "Content-Type": content_type,
        "Accept-Ranges": "none" if is_large_deflate else "bytes",
        "Content-Length": str(bytes_needed),
        "ETag": etag,
        "Cache-Control": "public, max-age=86400, immutable",
    })
    if is_range:
        resp_headers["Content-Range"] = f"bytes {start}-{end}/{total_size}"

    if request.method == "HEAD":
        return web.Response(status=206 if is_range else 200, headers=resp_headers)

    # 1. Offload Telegram audio (single, .001 splits, STORED & DEFLATE .zip/.zip.001) to Cloudflare MTProto (0% VPS BW)
    if request.query.get("no_worker") != "1":
        worker_url = _music_direct_worker_url(track, count_dispatch=(not is_range or start == 0))
        if worker_url:
            return web.Response(
                status=302,
                headers=_music_cors_headers({"Location": worker_url, "Cache-Control": "no-store"}),
            )

    # 2. VPS-mode instant RAM cache hits (tag/tail probes + shared in-flight fast-start prewarm)
    tag_buf = MUSIC_TAG_SLICE_CACHE.get(tid)
    if tag_buf and start + bytes_needed <= len(tag_buf):
        return web.Response(status=206 if is_range else 200, body=tag_buf[start:start + bytes_needed], headers=resp_headers)

    tail_cached = MUSIC_TAIL_SLICE_CACHE.get(tid)
    if tail_cached:
        t_start, t_bytes = tail_cached
        if start >= t_start and (start + bytes_needed) <= (t_start + len(t_bytes)):
            rel = start - t_start
            return web.Response(status=206 if is_range else 200, body=t_bytes[rel:rel + bytes_needed], headers=resp_headers)

    preamble = MUSIC_FAST_START_CACHE.get(tid)
    if not preamble and start < MUSIC_FAST_START_BYTES:
        bg_in = MUSIC_PREWARM_TASKS.get(tid)
        if bg_in and not bg_in.done():
            try:
                await asyncio.wait_for(asyncio.shield(bg_in), timeout=1.8)
            except Exception:
                pass
            preamble = MUSIC_FAST_START_CACHE.get(tid)

    if preamble and start < len(preamble) and (start + bytes_needed) <= len(preamble):
        return web.Response(status=206 if is_range else 200, body=preamble[start:start + bytes_needed], headers=resp_headers)

    if start == 0 and bytes_needed > MUSIC_TAG_SLICE_BYTES:
        async def _warm_next_track(_uid=owner_id, _tid=tid):
            try:
                nxt_id = await asyncio.to_thread(_music_store(_uid).get_next_album_track_id, _tid)
                if nxt_id:
                    await _music_prewarm_preamble(nxt_id)
            except Exception:
                pass
        create_tenant_task(owner_id, _warm_next_track())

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
        if start == 0 and not MUSIC_TAG_SLICE_CACHE.has(tid):
            MUSIC_TAG_SLICE_CACHE.set(tid, preamble[:MUSIC_TAG_SLICE_BYTES])
        slice_end = min(len(preamble), start + bytes_needed)
        part_data = preamble[start:slice_end]
        try:
            await response.write(part_data)
            bytes_sent += len(part_data)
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

    if zip_method == 8 and zip_comp_size > 0:
        parts_map = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": zip_offset + zip_comp_size, "size": zip_offset + zip_comp_size}]
        gen = _music_deflate_stream_generator(primary, chat_id, parts_map, zip_offset, zip_comp_size, rem_start, rem_len, valid_pool=pool)
    else:
        parts_map = track.get("zip_parts") or [{"msg_id": msg_id, "start": 0, "end": zip_offset + total_size, "size": zip_offset + total_size}]
        gen = parallel_stream_generator(primary, chat_id, parts_map, zip_offset + rem_start, rem_len, valid_pool=pool)

    cache_acc = bytearray(preamble) if (start == 0 and preamble) else bytearray()
    should_cache = (start == 0 and len(cache_acc) < MUSIC_FAST_START_BYTES)
    first_chunk_at_zero = (start == 0 and bytes_sent == 0)
    is_tail_probe = (bytes_sent == 0 and start >= max(0, total_size - MUSIC_TAIL_SLICE_BYTES) and bytes_needed <= MUSIC_TAIL_SLICE_BYTES)
    tail_acc = bytearray() if is_tail_probe else None
    sid = _track_stream(request, track.get("title") or f"Track {tid}", owner_id) if "_track_stream" in globals() else None
    try:
        async for chunk in gen:
            if request.transport is None or request.transport.is_closing():
                break
            if should_cache and len(cache_acc) < MUSIC_FAST_START_BYTES:
                need = MUSIC_FAST_START_BYTES - len(cache_acc)
                cache_acc.extend(chunk[:need])
                if len(cache_acc) >= MUSIC_FAST_START_BYTES or len(cache_acc) >= total_size:
                    raw_c = bytes(cache_acc)
                    MUSIC_FAST_START_CACHE.set(tid, raw_c)
                    MUSIC_TAG_SLICE_CACHE.set(tid, raw_c[:MUSIC_TAG_SLICE_BYTES])
                    should_cache = False
            elif first_chunk_at_zero and not MUSIC_TAG_SLICE_CACHE.has(tid):
                MUSIC_TAG_SLICE_CACHE.set(tid, chunk[:MUSIC_TAG_SLICE_BYTES])
            first_chunk_at_zero = False
            if tail_acc is not None:
                tail_acc.extend(chunk)
            await response.write(chunk)
        if tail_acc is not None and len(tail_acc) == bytes_needed:
            MUSIC_TAIL_SLICE_CACHE.set(tid, (start, bytes(tail_acc)))
        await response.write_eof()
    except (ConnectionResetError, asyncio.CancelledError, BrokenPipeError, ConnectionAbortedError):
        pass
    except Exception as exc:
        if "closing transport" not in str(exc).lower():
            logger.debug(f"[MusicAddon] Stream ended for {tid}: {exc}")
    finally:
        if sid and "_untrack_stream" in globals():
            _untrack_stream(sid)
        if hasattr(gen, "aclose"):
            try:
                await asyncio.wait_for(gen.aclose(), timeout=1.0)
            except Exception:
                pass
    return response


async def _music_audio_handler(request):
    if not _music_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_music_cors_headers())
    return await _music_stream_audio(request.match_info.get("id", ""), request)


async def _music_m3u_handler(request):
    if not _music_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_music_cors_headers())
    base = _music_base_url(request)
    store = _music_store()
    resp = web.StreamResponse(
        status=200,
        headers=_music_cors_headers({
            "Content-Type": "audio/x-mpegurl; charset=utf-8",
            "Content-Disposition": 'inline; filename="destiny_music.m3u"',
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
        it = store.iter_music_tracks_ordered(batch_size=1000)
        try:
            lines = []
            for t in it:
                if stop_ev.is_set():
                    break
                dur = int(t.get("duration") or -1)
                grp = f"{t.get('_webdav_source') or 'Library'} / {t.get('_webdav_quality') or 'Audio'}"
                lines.append(f'#EXTINF:{dur} group-title="{grp}",{t.get("artist", "Unknown Artist")} - {t.get("title", "Untitled")}\n{base}/audio/{t["id"]}\n')
                if len(lines) >= 500:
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
# WebDAV Server (/music/{secret}/dav/ and /music/dav/ with Basic Auth)
# ------------------------------------------------------------------------------

def _music_dav_href(base_prefix, *segs, is_dir=False):
    clean = "/".join(quote(s, safe="-_.~(),'!+;=@") for s in segs if s)
    href = f"{base_prefix}/{clean}" if clean else f"{base_prefix}/"
    if is_dir and not href.endswith("/"):
        href += "/"
    return href
    

def _music_dav_track_id_from_path(subpath):
    if not subpath:
        return None
    decoded = unquote(subpath).strip("/")
    segs = [s.strip().lower() for s in decoded.split("/") if s]
    return _music_store().dav_resolve_track_id(segs)

def _music_dav_collection_xml(href, display_name):
    return (
        f"  <D:response><D:href>{href}</D:href><D:propstat><D:prop>"
        f"<D:resourcetype><D:collection/></D:resourcetype>"
        f"<D:displayname>{_html.escape(display_name)}</D:displayname>"
        f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
    )


def _music_dav_file_xml(href, filename, track):
    size_bytes = int(track.get("sizeBytes") or 0)
    mime = "audio/mp4" if track.get("isAtmos") else (track.get("mimeType") or "audio/flac")
    return (
        f"  <D:response><D:href>{href}</D:href><D:propstat><D:prop>"
        f"<D:resourcetype/><D:displayname>{_html.escape(filename)}</D:displayname>"
        f"<D:getcontentlength>{size_bytes}</D:getcontentlength>"
        f"<D:getcontenttype>{mime}</D:getcontenttype>"
        f"<D:getetag>&quot;{track['id']}-{size_bytes}&quot;</D:getetag>"
        f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
    )


async def _music_webdav_handler(request):
    method = request.method.upper()
    if method == "OPTIONS":
        return web.Response(
            status=200,
            headers=_music_cors_headers({"DAV": "1, 2", "MS-Author-Via": "DAV", "Allow": "OPTIONS, GET, HEAD, PROPFIND"}),
        )
    if _music_is_rate_limited(request):
        return web.Response(status=429, text="Too Many Requests", headers=_music_cors_headers({"Retry-After": "60"}))
    if not _music_check_webdav_auth(request):
        _music_note_auth_result(request, False)
        return web.Response(
            status=401,
            text="Unauthorized",
            headers=_music_cors_headers({"WWW-Authenticate": 'Basic realm="DestinyMusic WebDAV"'}),
        )
    _music_note_auth_result(request, True)

    secret = request.match_info.get("secret", "")
    base_prefix = f"/music/{secret}/dav" if secret else "/music/dav"
    subpath = unquote(request.match_info.get("subpath", "")).strip("/")
    segs_raw = [s.strip() for s in subpath.split("/") if s] if subpath else []
    segs_lower = [s.lower() for s in segs_raw]
    depth = request.headers.get("Depth", "1")

    store = _music_store()
    if method == "PROPFIND":
        def _build_dav_xml():
            # Prevent 500k-entry XML dumps when a client sends Depth: infinity at root or top-level bucket
            is_inf = (depth.lower() == "infinity" and len(segs_lower) >= 2)
            parts = ['<?xml version="1.0" encoding="utf-8" ?>\n<D:multistatus xmlns:D="DAV:">\n']

            def _emit_cover_xml(dir_t: tuple, cov_tid: str, cov_sz: int):
                parts.append(
                    f"  <D:response><D:href>{_music_dav_href(base_prefix, *dir_t, 'cover.jpg')}</D:href><D:propstat><D:prop>"
                    f"<D:resourcetype/><D:displayname>cover.jpg</D:displayname>"
                    f"<D:getcontentlength>{cov_sz}</D:getcontentlength>"
                    f"<D:getcontenttype>image/jpeg</D:getcontenttype>"
                    f"<D:getetag>&quot;{cov_tid}-art-raw&quot;</D:getetag>"
                    f"</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>\n"
                )

            def _emit_dir_children(sl: list, dir_t: tuple, recursive: bool, rec_depth: int = 0):
                _, cdirs, cfiles, cov_tid = store.dav_catalog_list_dir(sl)
                hint_tr = cfiles[0] if (cfiles and (not cov_tid or str(cfiles[0]["id"]) == str(cov_tid))) else None
                eff_cov = cov_tid or (str(cfiles[0]["id"]) if (cfiles and _music_can_have_embedded_art(cfiles[0])) else None)
                if eff_cov:
                    is_miss, cov_sz = _music_art_dav_info(eff_cov, track_hint=hint_tr)
                    if not is_miss:
                        _emit_cover_xml(dir_t, eff_cov, cov_sz)
                if cdirs:
                    for dname in cdirs:
                        nxt_t = dir_t + (dname,)
                        parts.append(_music_dav_collection_xml(_music_dav_href(base_prefix, *nxt_t, is_dir=True), dname))
                        if recursive and rec_depth < 2:
                            _emit_dir_children(sl + [dname.lower()], nxt_t, True, rec_depth + 1)
                if cfiles:
                    for f in cfiles:
                        parts.append(_music_dav_file_xml(_music_dav_href(base_prefix, *dir_t, f["fname"]), f["fname"], f))

            dir_tuple, _, _, _ = store.dav_catalog_list_dir(segs_lower)
            if dir_tuple is not None:
                parts.append(_music_dav_collection_xml(
                    _music_dav_href(base_prefix, *dir_tuple, is_dir=True),
                    dir_tuple[-1] if dir_tuple else "DestinyMusic Library",
                ))
                if depth != "0":
                    _emit_dir_children(segs_lower, dir_tuple, is_inf)
                parts.append("</D:multistatus>")
                return 207, "".join(parts)

            # Single-file PROPFIND (cover.jpg or audio track)
            if segs_lower and segs_lower[-1] == "cover.jpg":
                p_tuple, _, p_files, cov_tid = store.dav_catalog_list_dir(segs_lower[:-1])
                eff_cov = cov_tid or (str(p_files[0]["id"]) if (p_files and _music_can_have_embedded_art(p_files[0])) else None)
                if p_tuple is not None and eff_cov:
                    is_miss, cov_sz = _music_art_dav_info(eff_cov, track_hint=p_files[0] if p_files else None)
                    if not is_miss:
                        _emit_cover_xml(p_tuple, eff_cov, cov_sz)
                        parts.append("</D:multistatus>")
                        return 207, "".join(parts)
                return 404, "Not found"

            tid = store.dav_resolve_track_id(segs_lower)
            track = store.get_music_track(tid) if tid else None
            if not track:
                return 404, "Not found"
            fname = segs_raw[-1] if segs_raw else (track.get("_webdav_filename") or f"{track['id']}.{_music_webdav_ext(track)}")
            parts.append(_music_dav_file_xml(_music_dav_href(base_prefix, *segs_raw), fname, track))
            parts.append("</D:multistatus>")
            return 207, "".join(parts)

        status_code, xml_body = await asyncio.to_thread(_build_dav_xml)
        if status_code == 404:
            return web.Response(status=404, text=xml_body, headers=_music_cors_headers())
        resp = web.Response(status=207, text=xml_body, content_type="application/xml", charset="utf-8", headers=_music_cors_headers({"DAV": "1, 2"}))
        resp.enable_compression()
        return resp

    if method in ("GET", "HEAD"):
        if not segs_lower:
            tot = (await asyncio.to_thread(store.count_music))[0]
            return web.Response(
                status=200,
                text="" if method == "HEAD" else f"DestinyMusic WebDAV active ({tot} tracks).",
                headers=_music_cors_headers(),
            )
        if segs_lower[-1] == "cover.jpg":
            _, _, p_files, cov_tid = await asyncio.to_thread(store.dav_catalog_list_dir, segs_lower[:-1])
            eff_cov = cov_tid or (str(p_files[0]["id"]) if (p_files and _music_can_have_embedded_art(p_files[0])) else None)
            if not eff_cov:
                return web.Response(status=404, text="No artwork", headers=_music_cors_headers())
            art_etag = f'"{eff_cov}-art-raw"'
            if request.headers.get("If-None-Match") == art_etag:
                return web.Response(status=304, headers=_music_cors_headers({"Cache-Control": "public, max-age=604800, immutable", "ETag": art_etag}))
            if request.query.get("no_worker") != "1":
                tr_cov = await asyncio.to_thread(store.get_music_track, eff_cov)
                cf_cov = _music_direct_cover_worker_url(tr_cov)
                if cf_cov:
                    return web.Response(status=302, headers=_music_cors_headers({"Location": cf_cov, "Cache-Control": "public, max-age=3600"}))
            art_path, art_mime = await _music_ensure_artwork_file(eff_cov)
            if not art_path:
                return web.Response(status=404, text="No artwork", headers=_music_cors_headers())
            return _music_art_file_response(request, art_path, art_mime, art_etag)
        tid = await asyncio.to_thread(store.dav_resolve_track_id, segs_lower)
        if not tid or not await asyncio.to_thread(store.has_music_track, tid):
            return web.Response(status=404, text="File not found", headers=_music_cors_headers())
        return await _music_stream_audio(tid, request)

    return web.Response(status=405, text="Method Not Allowed", headers=_music_cors_headers({"Allow": "OPTIONS, GET, HEAD, PROPFIND"}))

# ------------------------------------------------------------------------------
# OpenSubsonic / Subsonic REST Adapter (Symfonium, Feishin, Tempo, Amperfy, DSub)
# ------------------------------------------------------------------------------

def _subsonic_envelope(request, body_dict=None, status="ok", error=None, fmt_override=None):
    payload = {
        "status": status,
        "version": "1.16.1",
        "type": "DestinyMusic",
        "serverVersion": MUSIC_ADDON_VERSION,
        "openSubsonic": True,
    }
    if error:
        payload["error"] = error
    if body_dict:
        payload.update(body_dict)

    fmt = str(fmt_override or request.query.get("f") or "xml").lower()
    if fmt == "json":
        resp = web.json_response({"subsonic-response": payload}, headers=_music_cors_headers())
        resp.enable_compression()
        return resp

    def _xml_val(v) -> str:
        if isinstance(v, bool):
            return "true" if v else "false"
        return _html.escape(str(v), quote=True)

    def _dict_to_xml(tag: str, val) -> str:
        if val is None:
            return ""
        if isinstance(val, list):
            return "".join(_dict_to_xml(tag, item) for item in val)
        if not isinstance(val, dict):
            return f"<{tag}>{_html.escape(str(val))}</{tag}>"
        attrs, children = [], []
        text_val = None
        for k, v in val.items():
            if v is None:
                continue
            if k == "value" and not isinstance(v, (dict, list)):
                text_val = _html.escape(str(v))
            elif isinstance(v, (dict, list)):
                children.append(_dict_to_xml(k, v))
            else:
                attrs.append(f'{k}="{_xml_val(v)}"')
        attr_s = (" " + " ".join(attrs)) if attrs else ""
        if not children and text_val is None:
            return f"<{tag}{attr_s}/>"
        return f"<{tag}{attr_s}>{text_val or ''}{''.join(children)}</{tag}>"

    root_attrs = (
        f'xmlns="http://subsonic.org/restapi" status="{_xml_val(status)}" version="1.16.1" '
        f'type="DestinyMusic" serverVersion="{MUSIC_ADDON_VERSION}" openSubsonic="true"'
    )
    inner_parts = []
    if error:
        inner_parts.append(_dict_to_xml("error", error))
    if body_dict:
        for k, v in body_dict.items():
            inner_parts.append(_dict_to_xml(k, v))
    inner_xml = "".join(inner_parts)
    xml = (
        f'<?xml version="1.0" encoding="UTF-8"?>'
        f'<subsonic-response {root_attrs}>{inner_xml}</subsonic-response>'
        if inner_xml
        else f'<?xml version="1.0" encoding="UTF-8"?><subsonic-response {root_attrs}/>'
    )
    resp = web.Response(text=xml, content_type="application/xml", charset="utf-8", headers=_music_cors_headers())
    resp.enable_compression()
    return resp

def _subsonic_song_obj(t):
    alb = _music_webdav_album(t)
    art = t.get("artist") or "Unknown Artist"
    alb_id = f"alb_{hashlib.md5(alb.encode()).hexdigest()[:10]}"
    art_id = f"art_{hashlib.md5(art.encode()).hexdigest()[:10]}"
    return {
        "id": str(t["id"]),
        "parent": alb_id,
        "isDir": False,
        "isVideo": False,
        "title": t.get("title") or "Untitled",
        "album": alb,
        "artist": art,
        "albumId": alb_id,
        "artistId": art_id,
        "size": int(t.get("sizeBytes") or 0),
        "contentType": "audio/mp4" if t.get("isAtmos") else (t.get("mimeType") or "audio/flac"),
        "suffix": _music_webdav_ext(t),
        "duration": int(t.get("duration") or 0),
        "bitRate": int(t.get("bitrate") or 1000),
        "samplingRate": int(t.get("sampleRate") or 44100),
        "bitDepth": int(t.get("bitDepth") or 16),
        "channelCount": 6 if t.get("isAtmos") else 2,
        "coverArt": str(t["id"]) if (t.get("hasArtwork") or _music_can_have_embedded_art(t)) else None,
        "genre": re.sub(r"^\d+\s*-\s*", "", t.get("_webdav_quality") or _music_classify_quality_folder(t)),
        "path": f"{t.get('_webdav_source') or 'Library'}/{t.get('_webdav_quality') or 'Audio'}/{alb}/{t.get('_webdav_filename') or t['id']}",
        "type": "music",
        "mediaType": "song",
    }


async def _music_subsonic_handler(request):
    endpoint = re.sub(r"\.view$", "", request.match_info.get("endpoint", ""), flags=re.I)
    params = dict(request.query)
    if request.method == "POST":
        try:
            post_data = await request.post()
            for k, v in post_data.items():
                if k not in params and isinstance(v, str):
                    params[k] = v
        except Exception:
            pass
    fmt = params.get("f")

    def _ok(body=None):
        return _subsonic_envelope(request, body, fmt_override=fmt)

    def _err(code: int, message: str):
        return _subsonic_envelope(request, status="failed", error={"code": code, "message": message}, fmt_override=fmt)

    def _int_p(key: str, default: int, lo: int = 0, hi: int = 500) -> int:
        try:
            val = int(params.get(key, default))
        except (TypeError, ValueError):
            val = default
        return max(lo, min(hi, val))

    if _music_is_rate_limited(request):
        return _err(40, "Too many failed attempts. Wait 60s.")
    if not _music_check_subsonic_auth(request, params):
        _music_note_auth_result(request, False)
        return _err(40, "Wrong username or password")
    _music_note_auth_result(request, True)

    if endpoint in ("ping", "getLicense"):
        return _ok({"license": {"valid": True}} if endpoint == "getLicense" else {})

    if endpoint == "getOpenSubsonicExtensions":
        return _ok({"openSubsonicExtensions": [
            {"name": "apiKeyAuthentication", "versions": [1]},
            {"name": "formPost", "versions": [1]},
        ]})

    if endpoint == "getUser":
        uname = str(params.get("username") or params.get("u") or (MUSIC_STATE.get("config") or {}).get("auth_username") or "admin")
        return _ok({"user": {
            "username": uname, "scrobblingEnabled": False, "adminRole": True,
            "settingsRole": True, "downloadRole": True, "uploadRole": False,
            "playlistRole": False, "coverArtRole": False, "commentRole": False,
            "podcastRole": False, "streamRole": True, "jukeboxRole": False,
            "shareRole": False, "folder": [1],
        }})

    if endpoint in ("scrobble", "getBookmarks", "getNowPlaying"):
        return _ok({})

    if endpoint == "getPlaylists":
        return _ok({"playlists": {"playlist": []}})

    if endpoint == "getStarred":
        return _ok({"starred": {"artist": [], "album": [], "song": []}})

    if endpoint == "getStarred2":
        return _ok({"starred2": {"artist": [], "album": [], "song": []}})

    store = _music_store()

    if endpoint == "getMusicFolders":
        src_names = await asyncio.to_thread(store.dav_list_sources)
        folders = [{"id": i, "name": name} for i, name in enumerate(src_names, start=1)] or [{"id": 1, "name": "Telegram Music"}]
        return _ok({"musicFolders": {"musicFolder": folders}})

    if endpoint == "getIndexes":
        src_names = await asyncio.to_thread(store.dav_list_sources)
        folder_id = params.get("musicFolderId")
        if folder_id and str(folder_id).isdigit() and 1 <= int(folder_id) <= len(src_names):
            chosen_src = src_names[int(folder_id) - 1]
            quals = await asyncio.to_thread(store.dav_list_qualities, chosen_src)
            items = [{"id": _music_dir_id("dir_q", chosen_src, q), "name": q} for q in quals]
        else:
            items = [{"id": _music_dir_id("dir_src", s), "name": s} for s in src_names]
        return _ok({"indexes": {"lastModified": int(time.time() * 1000), "index": [{"name": "#", "artist": items}]}})

    if endpoint == "getMusicDirectory":
        dir_id = str(params.get("id", ""))

        def _load_dir():
            di = store.subsonic_resolve_dir(dir_id)
            if not di:
                return None, []
            ch = []
            p = di["path"]
            if di["level"] == 1:
                for q in store.dav_list_qualities(p[0]):
                    ch.append({"id": _music_dir_id("dir_q", p[0], q), "parent": dir_id, "title": q, "isDir": True})
            elif di["level"] == 2:
                for alb in store.dav_list_albums(p[0], p[1]):
                    ch.append({"id": _music_dir_id("dir_a", p[0], p[1], alb), "parent": dir_id, "title": alb, "isDir": True})
            elif di["level"] == 3:
                for t in store.dav_list_files(p[0], p[1], p[2]):
                    ch.append(_subsonic_song_obj(t))
            return di, ch

        dinfo, children = await asyncio.to_thread(_load_dir)
        if not dinfo:
            return _err(70, "Directory not found")
        return _ok({"directory": {"id": dir_id, "parent": dinfo.get("parent"), "name": dinfo["name"], "child": children}})

    if endpoint in ("stream", "download"):
        return await _music_stream_audio(str(params.get("id", "")), request)

    if endpoint == "getCoverArt":
        raw_cid = str(params.get("id", ""))
        tid = await asyncio.to_thread(store.subsonic_resolve_cover_tid, raw_cid)
        if tid:
            art_etag = f'"{tid}-art-raw"'
            if request.headers.get("If-None-Match") == art_etag:
                return web.Response(status=304, headers=_music_cors_headers({"Cache-Control": "public, max-age=604800, immutable", "ETag": art_etag}))
            if request.query.get("no_worker") != "1":
                tr_cov = await asyncio.to_thread(store.get_music_track, tid)
                cf_cov = _music_direct_cover_worker_url(tr_cov)
                if cf_cov:
                    return web.Response(status=302, headers=_music_cors_headers({"Location": cf_cov, "Cache-Control": "public, max-age=3600"}))
            try:
                art_path, art_mime = await _music_ensure_artwork_file(tid)
                if art_path:
                    return _music_art_file_response(request, art_path, art_mime, art_etag)
            except Exception:
                pass
        return await _music_icon_handler(request)

    if endpoint == "getSong":
        t = await asyncio.to_thread(store.get_music_track, str(params.get("id", "")))
        if not t:
            return _err(70, "Song not found")
        return _ok({"song": _subsonic_song_obj(t)})

    if endpoint == "getGenres":
        genres = await asyncio.to_thread(store.subsonic_get_genres)
        return _ok({"genres": {"genre": genres}})

    if endpoint == "getSongsByGenre":
        genre = str(params.get("genre") or "").strip()
        count = _int_p("count", 50, 1, 500)
        offset = _int_p("offset", 0, 0, 500000)
        tracks = await asyncio.to_thread(store.subsonic_get_songs_by_genre, genre, offset, count)
        return _ok({"songsByGenre": {"song": [_subsonic_song_obj(t) for t in tracks]}})

    if endpoint == "getTopSongs":
        artist_q = str(params.get("artist") or "").strip()
        count = _int_p("count", 50, 1, 200)
        tracks = await asyncio.to_thread(store.subsonic_get_top_songs, artist_q, count)
        return _ok({"topSongs": {"song": [_subsonic_song_obj(t) for t in tracks]}})

    if endpoint in ("getSimilarSongs", "getSimilarSongs2"):
        iid = str(params.get("id") or "").strip()
        count = _int_p("count", 50, 1, 200)
        tracks = await asyncio.to_thread(store.subsonic_get_similar_songs, iid, count)
        key = "similarSongs2" if endpoint == "getSimilarSongs2" else "similarSongs"
        return _ok({key: {"song": [_subsonic_song_obj(t) for t in tracks]}})

    if endpoint in ("search3", "search2"):
        q = str(params.get("query") or "").strip().strip('"').strip()
        artist_count = _int_p("artistCount", 20, 0, 500)
        artist_offset = _int_p("artistOffset", 0, 0, 500000)
        album_count = _int_p("albumCount", 20, 0, 500)
        album_offset = _int_p("albumOffset", 0, 0, 500000)
        song_count = _int_p("songCount", 50, 0, 500)
        song_offset = _int_p("songOffset", 0, 0, 500000)

        art_hits, alb_hits = await asyncio.to_thread(
            store.subsonic_search_artists_albums, q, artist_offset, artist_count, album_offset, album_count
        )
        if song_count == 0:
            songs = []
        elif not q or q == "*":
            # Supports Symfonium / Tempo full-library paginated sync (query="")
            tracks = await asyncio.to_thread(store.subsonic_list_songs_paged, song_offset, song_count)
            songs = [_subsonic_song_obj(t) for t in tracks]
        else:
            matches, _ = await asyncio.to_thread(_music_search_tracks, q)
            songs = [_subsonic_song_obj(t) for t in matches[song_offset:song_offset + song_count]]
        key = "searchResult3" if endpoint == "search3" else "searchResult2"
        return _ok({key: {"artist": art_hits, "album": alb_hits, "song": songs}})

    if endpoint == "getRandomSongs":
        size = _int_p("size", 25, 1, 200)
        genre = str(params.get("genre") or "").strip()
        if genre:
            sample = await asyncio.to_thread(store.subsonic_get_songs_by_genre, genre, 0, size)
        else:
            sample = await asyncio.to_thread(store.get_random_music_tracks, size)
        return _ok({"randomSongs": {"song": [_subsonic_song_obj(t) for t in sample]}})

    if endpoint == "getArtists":
        artists = await asyncio.to_thread(store.subsonic_get_artists)
        grouped = {}
        for a in artists:
            ch = a["name"][0].upper() if a["name"] and a["name"][0].isalpha() else "#"
            grouped.setdefault(ch, []).append(a)
        indexes = [{"name": k, "artist": v} for k, v in sorted(grouped.items())]
        return _ok({"artists": {"ignoredArticles": "The El La Los Las Le Les", "index": indexes}})

    if endpoint == "getArtist":
        art = await asyncio.to_thread(store.subsonic_get_artist, str(params.get("id", "")))
        if not art:
            return _err(70, "Artist not found")
        return _ok({"artist": art})

    if endpoint in ("getAlbumList2", "getAlbumList"):
        size = _int_p("size", 40, 1, 500)
        offset = _int_p("offset", 0, 0, 500000)
        list_type = str(params.get("type") or "alphabeticalByName")
        genre = str(params.get("genre") or "").strip()
        albs = await asyncio.to_thread(store.subsonic_get_albums, offset, size, list_type, genre)
        key = "albumList2" if endpoint == "getAlbumList2" else "albumList"
        return _ok({key: {"album": albs}})

    if endpoint == "getAlbum":
        alb = await asyncio.to_thread(store.subsonic_get_album, str(params.get("id", "")))
        if not alb:
            return _err(70, "Album not found")
        songs = [_subsonic_song_obj(t) for t in alb.pop("tracks", [])]
        alb["song"] = songs
        return _ok({"album": alb})

    if endpoint == "getScanStatus":
        cnt = (await asyncio.to_thread(store.count_music))[0]
        return _ok({"scanStatus": {"scanning": MUSIC_STATE["scanning"], "count": cnt}})

    if endpoint == "startScan":
        await run_music_scan_queue(mode="resume")
        cnt = (await asyncio.to_thread(store.count_music))[0]
        return _ok({"scanStatus": {"scanning": MUSIC_STATE["scanning"], "count": cnt}})

    return _ok({})

# ------------------------------------------------------------------------------
# Dashboard Authenticated Admin APIs (/api/music/*) + Backup & Restore
# ------------------------------------------------------------------------------

async def _music_get_mongo_size_bytes():
    sz = await db.get_music_storage_stats()
    return sz if sz > 0 else _music_store().count_music()[0] * 480


async def _api_music_get_config(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    cfg = MUSIC_STATE.get("config") or {}
    if not cfg.get("url_secret"):
        cfg["url_secret"] = secrets.token_hex(6)
        MUSIC_STATE["config"] = cfg
    cfg.setdefault("sources", [])
    mstore = _music_store(uid)

    def _read_music_counts():
        sc = {src["key"]: mstore.count_music(src["key"]) for src in cfg["sources"]}
        _, log_counts = mstore.list_scan_logs("music", limit=1)
        return mstore.count_music(), sc, log_counts

    (tot_cnt, tag_cnt, untag_cnt), src_counts, scan_log_counts = await asyncio.to_thread(_read_music_counts)
    for src in cfg["sources"]:
        if src["key"] in src_counts:
            src["indexed_count"], src["tagged_count"], src["untagged_count"] = src_counts[src["key"]]
    base = _music_base_url(request)
    root = _music_root_url(request)
    has_auth = _music_has_custom_login(cfg)
    owner_id = int(cfg.get("owner_user_id") or uid)
    return web.json_response({
        "status": "success",
        "enabled": bool(cfg.get("enabled", False)),
        "url_secret": cfg.get("url_secret", ""),
        "public_url": cfg.get("public_url", ""),
        "auth_username": cfg.get("auth_username", ""),
        "auth_password_set": bool((cfg.get("auth_password") or "").strip()),
        "auth_enabled": has_auth,
        "auto_scan_new": bool(cfg.get("auto_scan_new", True)),
        "auto_dedupe": bool(cfg.get("auto_dedupe", False)),
        "sources": cfg.get("sources", []),
        "ready": MUSIC_STATE["ready"],
        "scanning": MUSIC_STATE["scanning"],
        "active_source_key": MUSIC_STATE["active_source_key"],
        "active_source_title": MUSIC_STATE["active_source_title"],
        "current_item": MUSIC_STATE.get("current_item", ""),
        "flood_wait_sec": max(0, int(MUSIC_STATE.get("flood_wait_until", 0.0) - time.time())),
        "tracks_count": tot_cnt,
        "tagged_count": tag_cnt,
        "untagged_count": untag_cnt,
        "total_errors": sum(int(s.get("error_count") or 0) for s in cfg.get("sources", [])),
        "recent_errors": MUSIC_STATE.get("recent_errors", [])[:30],
        "mongo_size_bytes": await _music_get_mongo_size_bytes(),
        "faststart_cached": len(MUSIC_FAST_START_CACHE),
        "music_bots_count": len((globals().get("USER_MUSIC_BOTS") or {}).get(owner_id, [])),
        "stream_bots_count": len(USER_STREAM_BOTS.get(owner_id, [])),
        "manifest_url": f"{base}/manifest.json",
        "webdav_url": f"{root}/dav/" if has_auth else f"{base}/dav/",
        "subsonic_url": root if has_auth else base,
        "m3u_url": f"{base}/playlist.m3u",
        "scan_log_counts": scan_log_counts,
    })

async def _api_music_save_settings(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    data = await _music_read_json(request)
    cfg = MUSIC_STATE.get("config") or await db.get_music_addon_config()
    MUSIC_STATE["config"] = cfg
    cfg.setdefault("sources", [])

    raw_secret = str(data.get("url_secret", "")).strip()
    if raw_secret and not re.fullmatch(r"[A-Za-z0-9._-]{3,64}", raw_secret):
        return web.json_response(
            {"status": "error", "message": "Secret must be 3-64 URL-safe characters (letters, numbers, -, _, .)."},
            status=400,
        )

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
                {"status": "error", "message": "Enter a password to activate Username/Password login."},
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
    cfg["url_secret"] = raw_secret or cfg.get("url_secret") or secrets.token_hex(6)
    cfg["public_url"] = str(data.get("public_url", "")).strip().rstrip("/")
    cfg["auto_scan_new"] = bool(data.get("auto_scan_new", True))
    cfg["auto_dedupe"] = bool(data.get("auto_dedupe", False))
    cfg["owner_user_id"] = int(uid)

    other_sec = await db.resolve_user_by_addon_token("music", cfg["url_secret"])
    if other_sec and other_sec != uid:
        return web.json_response({"status": "error", "message": "That URL secret is already in use by another user."}, status=409)
    if cfg.get("auth_username"):
        other_u = await db.resolve_user_by_addon_auth_user("music", cfg["auth_username"])
        if other_u and other_u != uid:
            return web.json_response({"status": "error", "message": "That media username is already taken."}, status=409)

    await _music_save_config_safe(cfg)
    register_tenant_route_keys("music", uid, cfg.get("url_secret", ""), cfg.get("auth_username", ""))
    MUSIC_STATE["owner_user_id"] = int(uid)
    MUSIC_STATE["ready"] = bool(cfg["enabled"])

    if cfg["enabled"]:
        await _music_ensure_sqlite_hydrated(int(uid), cfg)
        _music_refresh_source_chat_set()
        await _music_bind_listeners()
    else:
        if MUSIC_STATE["scanning"]:
            await stop_music_scan()
        _music_refresh_source_chat_set()
        MUSIC_FAST_START_CACHE.clear()
        MUSIC_TAG_SLICE_CACHE.clear()
        MUSIC_ARTWORK_CACHE.clear()

    base = _music_base_url(request)
    root = _music_root_url(request)
    has_auth = _music_has_custom_login(cfg)
    return web.json_response({
        "status": "success",
        "message": "Music server settings saved & active immediately!",
        "manifest_url": f"{base}/manifest.json",
        "webdav_url": f"{root}/dav/" if has_auth else f"{base}/dav/",
        "subsonic_url": root if has_auth else base,
        "m3u_url": f"{base}/playlist.m3u",
    })

async def _api_music_add_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    data = await _music_read_json(request)
    raw_input = str(data.get("source", "")).strip()
    if not raw_input:
        return web.json_response({"status": "error", "message": "Enter a channel ID, group ID, topic ID (-100.../topic), @username, or link."}, status=400)

    MUSIC_STATE["owner_user_id"] = int(uid)
    cfg = MUSIC_STATE.get("config") or await db.get_music_addon_config()
    MUSIC_STATE["config"] = cfg
    cfg.setdefault("sources", [])

    # Support comma or newline separated bulk additions (e.g. channel1, channel2, -100.../42)
    raw_items = [x.strip() for x in re.split(r"[\n,]+", raw_input) if x.strip()]
    added, errors = [], []
    existing_keys = {s["key"] for s in cfg["sources"]}

    for item in raw_items:
        src, err = await _music_resolve_source(item)
        if err:
            errors.append(err)
            continue
        if src["key"] in existing_keys:
            errors.append(f"Already added: {src['title']}")
            continue
        cfg["sources"].append(src)
        existing_keys.add(src["key"])
        added.append(src["title"])

    if added:
        cfg["owner_user_id"] = int(uid)
        await _music_save_config_safe(cfg)
        _music_refresh_source_chat_set()
        if cfg.get("enabled"):
            await _music_bind_listeners()

    if not added and errors:
        return web.json_response({"status": "error", "message": "; ".join(errors)}, status=400)

    msg = f"Added {len(added)} source(s): {', '.join(added)}"
    if errors:
        msg += f" | Skipped: {'; '.join(errors)}"
    return web.json_response({"status": "success", "message": msg, "sources": cfg["sources"]})


async def _music_read_json(request):
    """Reads JSON safely even after _web_auth_middleware has already consumed the request stream."""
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


async def _api_music_remove_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    data = await _music_read_json(request)
    key = str(data.get("key", "")).strip()
    delete_tracks = bool(data.get("delete_tracks", True))

    if MUSIC_STATE.get("scanning") and (not key or MUSIC_STATE.get("active_source_key") == key):
        await stop_music_scan()

    cfg = MUSIC_STATE.get("config") or await db.get_music_addon_config()
    MUSIC_STATE["config"] = cfg
    cfg["sources"] = [s for s in cfg.get("sources", []) if s.get("key") != key]
    await _music_save_config_safe(cfg)
    _music_refresh_source_chat_set()

    if delete_tracks and key:
        MUSIC_FAST_START_CACHE.clear()
        MUSIC_TAG_SLICE_CACHE.clear()
        MUSIC_ARTWORK_CACHE.clear()
        await db.delete_music_tracks_by_source(key)
        await asyncio.to_thread(_music_store(uid).clear_scan_logs, "music", key)

    return web.json_response({"status": "success", "message": f"Source removed ({key})."})


async def _api_music_scan_control(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    data = await _music_read_json(request)
    action = str(data.get("action") or request.query.get("action") or "resume").strip().lower()
    source_key = data.get("source_key") or request.query.get("source_key") or None
    MUSIC_STATE["owner_user_id"] = int(uid)

    if action == "stop":
        res = await stop_music_scan(target_source_key=source_key)
        return web.json_response(res)
    if action in ("resume", "catchup", "full", "wipe"):
        if MUSIC_STATE.get("scanning") and (
            action in ("full", "wipe")
            or (source_key and MUSIC_STATE.get("active_source_key") != source_key)
        ):
            await stop_music_scan()
        res = await run_music_scan_queue(mode=action, target_source_key=source_key)
        status_code = 200 if res.get("status") != "error" else 400
        return web.json_response(res, status=status_code)
    return web.json_response({"status": "error", "message": f"Unknown scan action: {action}"}, status=400)


async def _api_music_scan_logs(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    source_key = (request.query.get("source_key") or "").strip()
    category = (request.query.get("category") or "all").strip().lower()
    try:
        limit = int(request.query.get("limit") or 400)
    except ValueError:
        limit = 400
    items, counts = await asyncio.to_thread(_music_store(uid).list_scan_logs, "music", source_key, category, limit)
    return web.json_response({"status": "success", "items": items, "counts": counts})


async def _api_music_scan_logs_download(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.Response(status=403, text="Forbidden")
    await ensure_music_tenant_loaded(uid)
    source_key = (request.query.get("source_key") or "").strip()
    category = (request.query.get("category") or "all").strip().lower()
    txt = await asyncio.to_thread(_music_store(uid).export_scan_logs_text, "music", source_key, category)
    if request.query.get("inline") == "1":
        return web.Response(text=txt, content_type="text/plain", charset="utf-8")
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    return web.Response(
        text=txt,
        content_type="text/plain",
        charset="utf-8",
        headers={"Content-Disposition": f'attachment; filename="music_scan_log_{stamp}.txt"'},
    )


async def _api_music_scan_logs_clear(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    data = await _music_read_json(request)
    source_key = (data.get("source_key") or "").strip() or None
    removed = await asyncio.to_thread(_music_store(uid).clear_scan_logs, "music", source_key)
    return web.json_response({"status": "success", "removed": removed, "message": f"Cleared {removed} scan log entry(s)."})

async def _api_music_deduplicate(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    data = await _music_read_json(request)
    confirm = bool(data.get("confirm", False))
    if confirm and MUSIC_STATE.get("scanning"):
        return web.json_response(
            {"status": "error", "message": "Pause the active scan before deleting duplicates."},
            status=400,
        )
    res = await deduplicate_music_library(delete_from_telegram=confirm)
    return web.json_response({"status": "success", "dry_run": not confirm, **res})


async def _api_music_backup_download(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.Response(status=403, text="Music server is restricted on your account.")
    await ensure_music_tenant_loaded(uid)
    cfg = MUSIC_STATE.get("config") or await db.get_music_addon_config()
    store = _music_store(uid)

    def _build_gz():
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=3) as gz:
            gz.write(f'{{"schema_version":2,"exported_at":{int(time.time())},"config":'.encode("utf-8"))
            gz.write(json.dumps(cfg, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            gz.write(b',"tracks":[')
            first = True
            for raw_j in store.iter_raw_json("music_tracks", batch_size=1000):
                if not first:
                    gz.write(b",")
                first = False
                gz.write(raw_j.encode("utf-8"))
            gz.write(b"]}")
        return buf.getvalue()

    gz_bytes = await asyncio.to_thread(_build_gz)
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    return web.Response(
        body=gz_bytes,
        content_type="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="destiny_music_backup_{stamp}.json.gz"'},
    )

async def _api_music_backup_restore(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_music"):
        return web.json_response({"status": "error", "message": "Music server is restricted on your account."}, status=403)
    await ensure_music_tenant_loaded(uid)
    if MUSIC_STATE.get("scanning"):
        await stop_music_scan()
    data = await request.post()
    file_field = data.get("file")
    if not file_field:
        return web.json_response({"status": "error", "message": "No backup file uploaded."}, status=400)

    raw_bytes = await asyncio.to_thread(file_field.file.read)
    try:
        def _decode_mbk(buf: bytes):
            if buf[:2] == b"\x1f\x8b":
                buf = gzip.decompress(buf)
            return json.loads(buf.decode("utf-8"))
        parsed = await asyncio.to_thread(_decode_mbk, raw_bytes)
    except Exception as exc:
        return web.json_response({"status": "error", "message": f"Invalid backup file: {exc}"}, status=400)

    tracks = parsed.get("tracks") if isinstance(parsed, dict) else (parsed if isinstance(parsed, list) else None)
    if not isinstance(tracks, list):
        return web.json_response({"status": "error", "message": "Backup file contains no track array."}, status=400)

    if isinstance(parsed, dict) and isinstance(parsed.get("config"), dict):
        restored_cfg = parsed["config"]
        restored_cfg["owner_user_id"] = int(uid)
        if not restored_cfg.get("url_secret"):
            restored_cfg["url_secret"] = (MUSIC_STATE.get("config") or {}).get("url_secret") or secrets.token_hex(6)
        await db.set_music_addon_config(restored_cfg)
        register_tenant_route_keys("music", uid, restored_cfg.get("url_secret", ""), restored_cfg.get("auth_username", ""))
        MUSIC_STATE["config"] = restored_cfg
        _music_refresh_source_chat_set()

    clean_tracks = []
    for t in tracks:
        if isinstance(t, dict) and t.get("id") and t.get("chat_id") and t.get("msg_id"):
            clean_tracks.append(_music_strip_internal_fields(t))

    if clean_tracks:
        await db.clear_music_tracks()
        store = _music_store(uid)
        src_maps = _music_source_maps(MUSIC_STATE.get("config") or {})
        seen_full = {}
        for i in range(0, len(clean_tracks), 500):
            chunk = clean_tracks[i:i + 500]
            await db.bulk_upsert_music_tracks(chunk, sync_sqlite=False)
            await asyncio.to_thread(store.upsert_music_tracks, chunk, src_maps, seen_full, True)
        store.set_meta("music_synced", "1")
        for src in (MUSIC_STATE.get("config") or {}).get("sources", []):
            _music_recalc_source_counts(src)
        await _music_save_config_safe()
        _music_trim_ram()

    return web.json_response({
        "status": "success",
        "message": f"Restored {len(clean_tracks)} tracks and {len(MUSIC_STATE['config'].get('sources', []))} source(s) into MongoDB!",
    })


async def _resolve_music_request_uid(request):
    if request.path.startswith("/api/music/"):
        return request.get("authenticated_user_id")
    if not request.path.startswith("/music/"):
        return None
    parts = [p for p in request.path.split("/") if p]  # ["music", seg, ...]
    if len(parts) >= 2 and parts[1] not in ("dav", "rest"):
        sec = parts[1]
        uid = MUSIC_SECRET_TO_UID.get(sec)
        if uid is None:
            uid = await db.resolve_user_by_addon_token("music", sec)
            if uid is not None:
                MUSIC_SECRET_TO_UID[sec] = uid
        return uid
    # Static /music/dav/... or /music/rest/... -> resolve by Basic Auth, ?u=, or POST form body
    b_user, _ = _music_parse_basic_auth(request)
    uname = (b_user or request.query.get("u") or "").strip().lower()
    if not uname and request.method == "POST" and "/rest/" in request.path:
        try:
            post_data = await request.post()
            uname = str(post_data.get("u") or "").strip().lower()
        except Exception:
            pass
    if uname:
        uid = MUSIC_AUTHUSER_TO_UID.get(uname)
        if uid is None:
            uid = await db.resolve_user_by_addon_auth_user("music", uname)
            if uid is not None:
                MUSIC_AUTHUSER_TO_UID[uname] = uid
        return uid
    return None


@web.middleware
async def _music_enabled_middleware(request, handler):
    if not (request.path.startswith("/music/") or request.path.startswith("/api/music/")):
        return await handler(request)
    if request.method == "OPTIONS":
        return await handler(request)

    uid = await _resolve_music_request_uid(request)
    if request.path.startswith("/music/"):
        if uid is None:
            if request.path.startswith("/music/dav"):
                return web.Response(status=401, text="Unauthorized", headers=_music_cors_headers({"WWW-Authenticate": 'Basic realm="DestinyMusic WebDAV"'}))
            return web.json_response({"error": "Unauthorized"}, status=401, headers=_music_cors_headers())
        if not await db.is_user_approved(uid) or not await db.has_permission(uid, "allow_music"):
            return web.json_response({"error": "Music access disabled for this account."}, status=403, headers=_music_cors_headers())

    tok = set_tenant_uid(uid)
    try:
        if uid is not None:
            await ensure_music_tenant_loaded(uid)
            if request.path.startswith("/music/") and not (MUSIC_STATE.get("config") or {}).get("enabled", False):
                return web.json_response(
                    {"error": "Music server is currently disabled."},
                    status=503,
                    headers=_music_cors_headers({"Cache-Control": "no-store"}),
                )
        return await handler(request)
    except (NoUserDatabaseError, AllShardsFullError) as db_err:
        return web.json_response({"status": "error", "message": str(db_err)}, status=400)
    finally:
        reset_tenant_uid(tok)

def register_music_addon_routes(app_web):
    app_web.middlewares.append(_music_enabled_middleware)
    app_web.router.add_route("OPTIONS", "/music/{tail:.*}", _music_cors_preflight_handler)

    # BitChord Addon & M3U
    app_web.router.add_get("/music/{secret}/manifest.json", _music_manifest_handler)
    app_web.router.add_get("/music/{secret}/icon.png", _music_icon_handler)
    app_web.router.add_get("/music/{secret}/search", _music_search_handler)
    app_web.router.add_get("/music/{secret}/isrc/{code}", _music_isrc_handler)
    app_web.router.add_get("/music/{secret}/isrc", _music_isrc_handler)
    app_web.router.add_get("/music/{secret}/resolve-isrc", _music_isrc_handler)
    app_web.router.add_get("/music/{secret}/stream/{id}", _music_stream_meta_handler)
    app_web.router.add_get("/music/{secret}/audio/{id}", _music_audio_handler)
    app_web.router.add_get("/music/{secret}/artwork/{id}", _music_artwork_handler)
    app_web.router.add_get("/music/{secret}/playlist.m3u", _music_m3u_handler)

    # WebDAV (static Basic Auth paths first, then URL-secret paths)
    app_web.router.add_route("*", "/music/dav", _music_webdav_handler)
    app_web.router.add_route("*", "/music/dav/{subpath:.*}", _music_webdav_handler)
    app_web.router.add_route("*", "/music/{secret}/dav", _music_webdav_handler)
    app_web.router.add_route("*", "/music/{secret}/dav/{subpath:.*}", _music_webdav_handler)

    # OpenSubsonic / Subsonic REST API (supports both GET & POST)
    app_web.router.add_route("*", "/music/rest/{endpoint}", _music_subsonic_handler)
    app_web.router.add_route("*", "/music/{secret}/rest/{endpoint}", _music_subsonic_handler)

    # Dashboard Admin APIs
    app_web.router.add_get("/api/music/config", _api_music_get_config)
    app_web.router.add_post("/api/music/settings", _api_music_save_settings)
    app_web.router.add_post("/api/music/sources/add", _api_music_add_source)
    app_web.router.add_post("/api/music/sources/remove", _api_music_remove_source)
    app_web.router.add_post("/api/music/scan", _api_music_scan_control)
    app_web.router.add_get("/api/music/scan_logs", _api_music_scan_logs)
    app_web.router.add_get("/api/music/scan_logs/download", _api_music_scan_logs_download)
    app_web.router.add_post("/api/music/scan_logs/clear", _api_music_scan_logs_clear)
    app_web.router.add_post("/api/music/deduplicate", _api_music_deduplicate)
    app_web.router.add_get("/api/music/backup", _api_music_backup_download)
    app_web.router.add_post("/api/music/restore", _api_music_backup_restore)

import mimetypes
import math
import re
import asyncio
import time

async def get_client_msg(client, chat_id, msg_id, force_refresh: bool = False):
    """Cache Telegram messages and coalesce simultaneous metadata requests."""
    if not hasattr(client, "get_messages"):
        raise ConnectionError(f"Invalid Telegram client object: {type(client).__name__}")
    key = (id(client), chat_id, int(msg_id))
    if force_refresh:
        CLIENT_MSG_CACHE.pop(key, None)
    else:
        cached = CLIENT_MSG_CACHE.get(key)
        if cached is not None:
            return cached
    lock = CLIENT_MSG_LOCKS[key]
    async with lock:
        if not force_refresh:
            cached = CLIENT_MSG_CACHE.get(key)
            if cached is not None:
                return cached
        msg = await client.get_messages(chat_id, msg_id)
        if getattr(msg, "empty", True) or not (msg.document or msg.video or msg.audio):
            raise ValueError(f"Empty Message for client {getattr(client, 'name', 'Unknown')}")
        CLIENT_MSG_CACHE[key] = msg
        if len(CLIENT_MSG_CACHE) > CLIENT_MSG_CACHE_MAX:
            try:
                CLIENT_MSG_CACHE.pop(next(iter(CLIENT_MSG_CACHE)))
            except Exception:
                pass
        if len(CLIENT_MSG_LOCKS) > CLIENT_MSG_CACHE_MAX * 2:
            for lk_key in list(CLIENT_MSG_LOCKS.keys())[:256]:
                if lk_key != key and lk_key not in CLIENT_MSG_CACHE:
                    lk_obj = CLIENT_MSG_LOCKS.get(lk_key)
                    if lk_obj is not None and not lk_obj.locked():
                        CLIENT_MSG_LOCKS.pop(lk_key, None)
        return msg

from collections import deque as _tg_deque
from contextlib import aclosing as _tg_aclosing
from pyrogram import raw as _tg_raw
from pyrogram.file_id import FileId as _TgFileId, FileType as _TgFileType
from pyrogram.session import Auth as _TgAuth, Session as _TgSession
from pyrogram.errors import (
    AuthBytesInvalid as _TgAuthBytesInvalid,
    FloodWait as _TgFloodWait,
    FileReferenceExpired as _TgFileRefExpired,
    FileReferenceEmpty as _TgFileRefEmpty,
    FileReferenceInvalid as _TgFileRefInvalid,
    InternalServerError as _TgInternalServerError,
    ServiceUnavailable as _TgServiceUnavailable,
)
try:
    from pyrogram.errors import FloodPremiumWait as _TgFloodPremiumWait
except ImportError:
    _TgFloodPremiumWait = _TgFloodWait
try:
    from pyrogram.crypto.aes import ctr256_decrypt as _tg_ctr256_decrypt
except Exception:
    _tg_ctr256_decrypt = None

try:
    from pyrogram.errors import IncompleteDownload as _TgIncompleteDownload
except ImportError:
    _TgIncompleteDownload = None

_TG_FILE_REF_ERRORS = (_TgFileRefExpired, _TgFileRefEmpty, _TgFileRefInvalid)
_TG_TRANSIENT_ERRORS = (
    asyncio.TimeoutError, TimeoutError, ConnectionError, OSError,
    _TgInternalServerError, _TgServiceUnavailable,
    *((_TgIncompleteDownload,) if _TgIncompleteDownload else ()),
)
_TG_WZ_CHUNK = 1024 * 1024  # Exact 1 MiB chunk size yielded by wzgram client.stream_media()
_TG_WZ_ACTIVE = {}          # id(client) -> active wzgram stream_media() transfers
_TG_WZ_WAKE = None


def _get_wz_wake():
    global _TG_WZ_WAKE
    if _TG_WZ_WAKE is None:
        _TG_WZ_WAKE = asyncio.Event()
    return _TG_WZ_WAKE


def _release_wz_slot(cid):
    if cid is None:
        return
    rem = _TG_WZ_ACTIVE.get(cid, 1) - 1
    if rem <= 0:
        _TG_WZ_ACTIVE.pop(cid, None)
    else:
        _TG_WZ_ACTIVE[cid] = rem
    if _TG_WZ_WAKE is not None:
        _TG_WZ_WAKE.set()

_TG_MEDIA_SESSION_LOCKS = {}
_TG_CDN_SESSIONS = {}
_TG_BOT_INFLIGHT = {}      # id(client) -> active GetFile count (naturally isolated per bot pool)
_TG_BOT_COOLDOWN = {}      # id(client) -> monotonic timestamp until healthy
_TG_POOL_ACTIVE = {}       # tuple(sorted(id(c))) -> active bulk stream count per bot pool
_TG_CLIENT_DC_MAP = {}     # id(client) -> home Telegram DC ID
_TG_BOT_RR = [0]
_TG_FILE_LOC_CACHE = {}
_TG_FILE_LOC_CACHE_MAX = 4096
import os

_TG_MEDIA_SESSION_POOLS = {}   # (id(client), dc_id) -> list[_TgSession]
_TG_SESS_INFLIGHT = {}         # id(sess) -> active + queued GetFile count
_TG_SESS_TIMEOUT_STREAK = {}   # id(sess) -> consecutive timeout count


def _tg_sockets_per_dc() -> int:
    return max(1, int(os.environ.get("TG_SOCKETS_PER_DC", "4") or 4))

def _tg_per_socket() -> int:
    return max(1, int(os.environ.get("TG_PER_SOCKET", "3") or 3))


def _tg_sess_sem(sess) -> asyncio.Semaphore:
    sem = getattr(sess, "_tg_sem", None)
    if sem is None:
        sem = asyncio.Semaphore(_tg_per_socket())
        sess._tg_sem = sem
    return sem


def _tg_cleanup_sess(sid: int):
    _TG_SESS_INFLIGHT.pop(sid, None)
    _TG_SESS_TIMEOUT_STREAK.pop(sid, None)

def _tg_session_alive(sess) -> bool:
    if sess is None:
        return False
    started = getattr(sess, "is_started", None)
    if started is not None:
        if callable(getattr(started, "is_set", None)):
            if not started.is_set():
                return False
        elif not started:
            return False
    if getattr(sess, "is_connected", True) is False:
        return False
    return True


async def _tg_safe_stop_session(sess):
    try:
        await asyncio.wait_for(sess.stop(), timeout=3.0)
    except Exception:
        pass


async def _tg_open_one_media_session(client, dc_id: int):
    """Creates and authorizes a single media TCP session for dc_id."""
    current_dc = int(await client.storage.dc_id())
    _TG_CLIENT_DC_MAP[id(client)] = current_dc
    test_mode = await client.storage.test_mode()

    need_export = (dc_id != current_dc)
    if not need_export:
        auth_key = await client.storage.auth_key()
    else:
        auth_key = await asyncio.wait_for(_TgAuth(client, dc_id, test_mode).create(), timeout=15.0)

    sess = _TgSession(client, dc_id, auth_key, test_mode, is_media=True)
    sess.no_updates = True
    sess.timeout = 30
    sess.sleep_threshold = 60
    try:
        await asyncio.wait_for(sess.start(), timeout=15.0)
        if need_export:
            send_fn = getattr(sess, "send", None) or sess.invoke
            for _ in range(6):
                try:
                    exported = await asyncio.wait_for(
                        client.invoke(_tg_raw.functions.auth.ExportAuthorization(dc_id=dc_id)),
                        timeout=12.0,
                    )
                    await asyncio.wait_for(
                        send_fn(
                            _tg_raw.functions.auth.ImportAuthorization(id=exported.id, bytes=exported.bytes)
                        ),
                        timeout=12.0,
                    )
                    break
                except (_TgFloodWait, _TgFloodPremiumWait) as fw:
                    if fw.value > 15:
                        raise
                    await asyncio.sleep(fw.value + 0.5)
                except _TgAuthBytesInvalid:
                    await asyncio.sleep(0.5)
                except OSError:
                    await asyncio.sleep(1.0)
            else:
                raise RuntimeError(f"Failed to import auth for DC {dc_id}")
        return sess
    except Exception:
        await _tg_safe_stop_session(sess)
        raise


async def _tg_topup_media_pool(client, dc_id: int, target_n: int):
    """Opens extra sibling DC sockets in the background without blocking active chunks."""
    pkey = (id(client), dc_id)
    lock = _TG_MEDIA_SESSION_LOCKS.setdefault(pkey, asyncio.Lock())
    if lock.locked():
        return
    async with lock:
        pool = _TG_MEDIA_SESSION_POOLS.setdefault(pkey, [])
        pool[:] = [s for s in pool if _tg_session_alive(s)]
        while len(pool) < target_n and getattr(client, "is_connected", False):
            try:
                sess = await _tg_open_one_media_session(client, dc_id)
                pool.append(sess)
            except Exception:
                break
        # Keep probe pool isolated from wzgram's internal client.media_sessions pool


async def _tg_get_media_session(client, dc_id: int):
    """Pooled DC probe sessions isolated from wzgram's native stream_media() pool."""
    if not getattr(client, "is_connected", False):
        await asyncio.wait_for(client.connect(), timeout=15.0)

    pkey = (id(client), dc_id)
    target_n = _tg_sockets_per_dc()
    pool = _TG_MEDIA_SESSION_POOLS.setdefault(pkey, [])

    alive = [s for s in pool if _tg_session_alive(s)]
    if alive:
        if len(alive) < target_n:
            asyncio.create_task(_tg_topup_media_pool(client, dc_id, target_n))
        return min(alive, key=lambda s: _TG_SESS_INFLIGHT.get(id(s), 0))

    lock = _TG_MEDIA_SESSION_LOCKS.setdefault(pkey, asyncio.Lock())
    async with lock:
        alive = []
        for s in pool:
            if _tg_session_alive(s):
                alive.append(s)
            else:
                _tg_cleanup_sess(id(s))
                asyncio.create_task(_tg_safe_stop_session(s))
        pool[:] = alive

        if not pool:
            sess = await _tg_open_one_media_session(client, dc_id)
            pool.append(sess)

    if len(pool) < target_n:
        asyncio.create_task(_tg_topup_media_pool(client, dc_id, target_n))
    return min(pool, key=lambda s: _TG_SESS_INFLIGHT.get(id(s), 0))


async def tg_keepalive_client_media(client, warm_home: bool = False):
    """Pings idle raw probe sockets without interfering with wzgram's internal media pool."""
    if not getattr(client, "is_connected", False):
        return
    if _TG_BOT_INFLIGHT.get(id(client), 0) > 0 or _TG_WZ_ACTIVE.get(id(client), 0) > 0:
        return
    if warm_home:
        try:
            home_dc = int(await client.storage.dc_id())
            _TG_CLIENT_DC_MAP[id(client)] = home_dc
        except Exception:
            pass
        return
    ping_cls = getattr(_tg_raw.functions, "Ping", None)
    if ping_cls is None:
        return
    ping_id = int(time.monotonic() * 1000) & 0x7FFFFFFF
    cid = id(client)
    for (owner_cid, _dc_id), pool in list(_TG_MEDIA_SESSION_POOLS.items()):
        if owner_cid != cid:
            continue
        for sess in list(pool):
            if not _tg_session_alive(sess):
                _tg_cleanup_sess(id(sess))
                if sess in pool:
                    pool.remove(sess)
                asyncio.create_task(_tg_safe_stop_session(sess))
                continue
            send_fn = getattr(sess, "send", None) or getattr(sess, "invoke", None)
            if not send_fn:
                continue
            try:
                await asyncio.wait_for(send_fn(ping_cls(ping_id=ping_id)), timeout=8.0)
            except Exception:
                _tg_cleanup_sess(id(sess))
                if sess in pool:
                    pool.remove(sess)
                asyncio.create_task(_tg_safe_stop_session(sess))

async def _tg_get_file_location(client, chat_id, msg_id, force_refresh: bool = False):
    """Cached (dc_id, InputFileLocation) per (client, chat_id, msg_id)."""
    key = (id(client), chat_id, int(msg_id))
    if not force_refresh:
        cached = _TG_FILE_LOC_CACHE.get(key)
        if cached is not None:
            return cached
    else:
        _TG_FILE_LOC_CACHE.pop(key, None)
        CLIENT_MSG_CACHE.pop(key, None)

    msg = await get_client_msg(client, chat_id, msg_id)
    media = (
        msg.document
        or msg.video
        or msg.audio
        or getattr(msg, "voice", None)
        or getattr(msg, "animation", None)
        or getattr(msg, "photo", None)
    )
    if not media:
        raise ValueError(f"Empty Message for client {getattr(client, 'name', 'Unknown')}")

    fid = _TgFileId.decode(media.file_id)
    if not fid:
        raise ValueError("Unable to decode FileId")

    if fid.file_type in (_TgFileType.PHOTO, _TgFileType.THUMBNAIL):
        loc = _tg_raw.types.InputPhotoFileLocation(
            id=fid.media_id,
            access_hash=fid.access_hash,
            file_reference=fid.file_reference,
            thumb_size=fid.thumbnail_size or "",
        )
    else:
        loc = _tg_raw.types.InputDocumentFileLocation(
            id=fid.media_id,
            access_hash=fid.access_hash,
            file_reference=fid.file_reference,
            thumb_size=fid.thumbnail_size or "",
        )

    res = (int(fid.dc_id), loc)
    _TG_FILE_LOC_CACHE[key] = res
    if len(_TG_FILE_LOC_CACHE) > _TG_FILE_LOC_CACHE_MAX:
        try:
            _TG_FILE_LOC_CACHE.pop(next(iter(_TG_FILE_LOC_CACHE)))
        except Exception:
            pass
    return res

async def _tg_get_cdn_session(client, cdn_dc: int):
    key = (id(client), int(cdn_dc))
    s = _TG_CDN_SESSIONS.get(key)
    if _tg_session_alive(s):
        return s
    lock = _TG_MEDIA_SESSION_LOCKS.setdefault(("cdn", id(client), int(cdn_dc)), asyncio.Lock())
    async with lock:
        s = _TG_CDN_SESSIONS.get(key)
        if _tg_session_alive(s):
            return s
        if s is not None:
            _TG_CDN_SESSIONS.pop(key, None)
            asyncio.create_task(_tg_safe_stop_session(s))
        tm = await client.storage.test_mode()
        ak = await asyncio.wait_for(_TgAuth(client, cdn_dc, tm).create(), timeout=15.0)
        s = _TgSession(client, cdn_dc, ak, tm, is_media=True, is_cdn=True)
        s.no_updates = True
        await asyncio.wait_for(s.start(), timeout=15.0)
        _TG_CDN_SESSIONS[key] = s
        return s


async def _tg_pull_cdn(client, cdn_resp, aligned_offset: int, chunk_limit: int, timeout_sec: float = 15.0):
    if _tg_ctr256_decrypt is None:
        return None
    cdn_dc = int(cdn_resp.dc_id)
    file_token = cdn_resp.file_token
    enc_key = cdn_resp.encryption_key
    enc_iv = cdn_resp.encryption_iv
    for attempt in range(2):
        sess = await _tg_get_cdn_session(client, cdn_dc)
        send_fn = getattr(sess, "send", None) or sess.invoke
        try:
            r = await asyncio.wait_for(
                send_fn(_tg_raw.functions.upload.GetCdnFile(
                    file_token=file_token, offset=aligned_offset, limit=chunk_limit,
                )),
                timeout=timeout_sec,
            )
            if isinstance(r, _tg_raw.types.upload.CdnFile):
                iv_mod = bytearray(enc_iv[:-4] + (aligned_offset // 16).to_bytes(4, "big"))
                return _tg_ctr256_decrypt(r.bytes, enc_key, iv_mod)
            if isinstance(r, _tg_raw.types.upload.CdnFileReuploadNeeded):
                try:
                    await client.invoke(_tg_raw.functions.upload.ReuploadCdnFile(
                        file_token=file_token, request_token=r.request_token,
                    ))
                except Exception:
                    pass
                await asyncio.sleep(0.5)
                continue
            return None
        except Exception:
            if attempt == 0:
                old = _TG_CDN_SESSIONS.pop((id(client), cdn_dc), None)
                if old:
                    asyncio.create_task(_tg_safe_stop_session(old))
                continue
            return None
    return None


async def _tg_raw_get_file(
    client,
    chat_id,
    msg_id,
    aligned_offset: int,
    chunk_limit: int,
    timeout_sec: float = 18.0,
    retry_on_timeout: bool = False,
    allow_cdn: bool = True,
) -> bytes:
    """Direct raw upload.GetFile RPC with per-bot socket protection, CDN decrypt & safe session eviction."""
    refreshed = False
    override_dc = None
    use_cdn = bool(allow_cdn and _tg_ctr256_decrypt is not None)

    def _evict_dc_session(target_dc, target_sess):
        _tg_cleanup_sess(id(target_sess))
        pkey = (id(client), target_dc)
        pool = _TG_MEDIA_SESSION_POOLS.get(pkey)
        if pool and target_sess in pool:
            pool.remove(target_sess)
        asyncio.create_task(_tg_safe_stop_session(target_sess))

    for attempt in range(3):
        dc_id, loc = await _tg_get_file_location(client, chat_id, msg_id, force_refresh=refreshed)
        if override_dc is not None:
            dc_id = override_dc
        sess = await _tg_get_media_session(client, dc_id)
        sid = id(sess)
        send_fn = getattr(sess, "send", None) or sess.invoke
        _TG_SESS_INFLIGHT[sid] = _TG_SESS_INFLIGHT.get(sid, 0) + 1
        try:
            # Acquire per-socket slot BEFORE starting timeout so queued reads don't false-timeout
            async with _tg_sess_sem(sess):
                r = await asyncio.wait_for(
                    send_fn(
                        _tg_raw.functions.upload.GetFile(
                            precise=True,
                            cdn_supported=use_cdn,
                            location=loc,
                            offset=aligned_offset,
                            limit=chunk_limit,
                        )
                    ),
                    timeout=timeout_sec,
                )
            _TG_SESS_TIMEOUT_STREAK.pop(sid, None)
            if isinstance(r, _tg_raw.types.upload.FileCdnRedirect):
                cdn_bytes = await _tg_pull_cdn(client, r, aligned_offset, chunk_limit, timeout_sec=timeout_sec)
                if cdn_bytes is not None:
                    return cdn_bytes
                use_cdn = False
                continue
            return getattr(r, "bytes", b"") or b""
        except (_TgFloodWait, _TgFloodPremiumWait) as e:
            if e.value <= 4 and attempt == 0:
                await asyncio.sleep(e.value + 0.5)
                continue
            raise
        except (asyncio.TimeoutError, TimeoutError):
            streak = _TG_SESS_TIMEOUT_STREAK.get(sid, 0) + 1
            _TG_SESS_TIMEOUT_STREAK[sid] = streak
            # Only tear down THIS socket after 2 consecutive timeouts; sibling sockets keep running
            if streak >= 2:
                _evict_dc_session(dc_id, sess)
            if retry_on_timeout and attempt == 0:
                continue
            raise
        except Exception as e:
            err_u = str(e).upper()
            if "FILE_REFERENCE" in err_u and not refreshed:
                refreshed = True
                continue
            if "FILE_MIGRATE" in err_u:
                new_dc = getattr(e, "value", None)
                if not isinstance(new_dc, int):
                    m = re.search(r"FILE_MIGRATE_(\d+)", err_u)
                    new_dc = int(m.group(1)) if m else None
                if new_dc and attempt < 2:
                    override_dc = int(new_dc)
                    continue
            is_dead_media = isinstance(e, (ConnectionError, OSError)) or any(
                x in err_u for x in (
                    "AUTH_KEY", "CONNECTION", "BROKEN PIPE", "RESET",
                    "CLOSED", "EOF", "STOPPED", "DESYNCHRON", "TIMED OUT",
                )
            )
            if is_dead_media:
                _evict_dc_session(dc_id, sess)
                if attempt == 0:
                    continue
            raise
        finally:
            rem_s = _TG_SESS_INFLIGHT.get(sid, 1) - 1
            if rem_s <= 0:
                _TG_SESS_INFLIGHT.pop(sid, None)
            else:
                _TG_SESS_INFLIGHT[sid] = rem_s
    return b""

async def fetch_single_chunk(client, chat_id, msg_id, offset, limit):
    """Fetches [offset, offset + limit) via aligned raw upload.GetFile calls."""
    if limit <= 0:
        return b""
    part_start = int(offset)
    part_end = part_start + int(limit)

    if limit <= 65536 and (part_start // 65536) == ((part_end - 1) // 65536):
        chunk_sz = 65536
    elif limit <= 262144 and (part_start // 262144) == ((part_end - 1) // 262144):
        chunk_sz = 262144
    else:
        chunk_sz = 1048576

    aligned_off = (part_start // chunk_sz) * chunk_sz
    out = bytearray()

    while aligned_off < part_end:
        raw_bytes = await _tg_raw_get_file(
            client, chat_id, msg_id, aligned_off, chunk_sz, timeout_sec=15.0, retry_on_timeout=True
        )
        if not raw_bytes:
            break
        s_start = max(0, part_start - aligned_off)
        s_end = min(len(raw_bytes), part_end - aligned_off)
        if s_end > s_start:
            out.extend(raw_bytes[s_start:s_end])
        if len(raw_bytes) < chunk_sz:
            break
        aligned_off += chunk_sz

    if not out:
        raise ValueError("EOF Reached or Empty Chunk")
    return bytes(out[:limit])

async def _wzgram_stream_generator(
    working_pool,
    chat_id,
    msg_parts,
    start_byte,
    total_length,
    user_id=0,
):
    """
    Native wzgram 3.x client.stream_media() streamer (Thunder architecture):
    - Uses wzgram's shared per-DC media pool (5 sockets x 3 workers = 15 x 1 MiB chunks/bot)
      and adaptive GetFile token bucket (16 -> 150 req/s) + WarpCrypto Rust AES-IGE.
    - Supports exact byte-range slicing across multi-part splits, STORED/DEFLATE ZIPs, and ISO VOB slices.
    - Handles mid-stream FileReference refresh and seamless bot failover at the exact byte offset.
    """
    range_start = int(start_byte)
    range_end = range_start + int(total_length)
    part_slices = []
    for part in msg_parts:
        p_start = int(part["start"])
        p_end = int(part["end"])
        if p_end <= range_start or p_start >= range_end:
            continue
        ps = max(range_start, p_start) - p_start
        pe = min(range_end, p_end) - p_start
        if pe > ps:
            part_slices.append((int(part["msg_id"]), ps, pe - ps))
    if not part_slices:
        return

    n_bots = len(working_pool)
    env_wz_cap = max(1, int(os.environ.get("TG_MAX_WZ_PER_BOT", "3") or 3))
    per_bot_cap = max(4, env_wz_cap) if n_bots == 1 else env_wz_cap
    access_err_tokens = ("CHANNEL_PRIVATE", "CHANNEL_INVALID", "PEER_ID_INVALID", "USER_NOT_PARTICIPANT")
    idle_timeout = max(20.0, float(os.environ.get("STREAM_IDLE_TIMEOUT", "60") or 60))

    def _cache_msg_dc(client_id: int, target_mid: int, msg_obj) -> int | None:
        key = (client_id, chat_id, int(target_mid))
        hit = _TG_FILE_LOC_CACHE.get(key)
        if hit is not None:
            return hit[0]
        media_obj = (
            getattr(msg_obj, "document", None)
            or getattr(msg_obj, "video", None)
            or getattr(msg_obj, "audio", None)
            or getattr(msg_obj, "voice", None)
            or getattr(msg_obj, "animation", None)
        )
        fid_str = getattr(media_obj, "file_id", None) if media_obj else None
        if not fid_str:
            return None
        try:
            decoded = _TgFileId.decode(fid_str)
            if not decoded:
                return None
            loc = _tg_raw.types.InputDocumentFileLocation(
                id=decoded.media_id,
                access_hash=decoded.access_hash,
                file_reference=decoded.file_reference,
                thumb_size=decoded.thumbnail_size or "",
            )
            dc_val = int(decoded.dc_id)
            _TG_FILE_LOC_CACHE[key] = (dc_val, loc)
            if len(_TG_FILE_LOC_CACHE) > _TG_FILE_LOC_CACHE_MAX:
                _TG_FILE_LOC_CACHE.pop(next(iter(_TG_FILE_LOC_CACHE)), None)
            return dc_val
        except Exception:
            return None

    def _pick_wz_bot(tried_set, target_msg_id):
        now = time.monotonic()
        _TG_BOT_RR[0] = (_TG_BOT_RR[0] + 1) & 0xFFFF
        rr = _TG_BOT_RR[0]
        target_dc = None
        for c in working_pool:
            cached_loc = _TG_FILE_LOC_CACHE.get((id(c), chat_id, int(target_msg_id)))
            if cached_loc is not None:
                target_dc = cached_loc[0]
                break
            cached_m = CLIENT_MSG_CACHE.get((id(c), chat_id, int(target_msg_id)))
            if cached_m is not None:
                target_dc = _cache_msg_dc(id(c), target_msg_id, cached_m)
                if target_dc is not None:
                    break
        candidates = [i for i in range(n_bots) if i not in tried_set] or list(range(n_bots))

        ul_loads = globals().get("_HYPER_WORK_LOADS") or {}

        def _score(i):
            cid = id(working_pool[i])
            cooling = 1 if _TG_BOT_COOLDOWN.get(cid, 0.0) > now else 0
            active = _TG_WZ_ACTIVE.get(cid, 0)
            ul_active = ul_loads.get(cid, 0)
            over_cap = 1 if active >= per_bot_cap else 0
            bot_dc = _TG_CLIENT_DC_MAP.get(cid)
            dc_mismatch = 0 if (target_dc is None or bot_dc == target_dc) else 1
            return (cooling, over_cap, active + ul_active, active, dc_mismatch, (i + rr) % n_bots)

        return min(candidates, key=_score)

    active_cid = None

    def _acquire_bot(bot_idx):
        nonlocal active_cid
        _release_wz_slot(active_cid)
        cid = id(working_pool[bot_idx])
        _TG_WZ_ACTIVE[cid] = _TG_WZ_ACTIVE.get(cid, 0) + 1
        active_cid = cid
        return working_pool[bot_idx], cid

    wake = _get_wz_wake()
    while not any(_TG_WZ_ACTIVE.get(id(c), 0) < per_bot_cap for c in working_pool):
        wake.clear()
        if any(_TG_WZ_ACTIVE.get(id(c), 0) < per_bot_cap for c in working_pool):
            break
        await wake.wait()
    try:
        cur_bot_idx = _pick_wz_bot(set(), part_slices[0][0])
        client, cid = _acquire_bot(cur_bot_idx)
        logger.info(
            f"⚡ [TG WZGRAM] chat={chat_id} bot={getattr(client, 'name', cur_bot_idx)} "
            f"bots={n_bots} active={_TG_WZ_ACTIVE.get(cid, 1)} bytes={total_length}"
        )
        for part_msg_id, orig_off, orig_need in part_slices:
            cur_off = orig_off
            cur_rem = orig_need
            tried_bots = set()
            ref_retries = 0
            transient_retries = 0
            eof_retries = 0
            force_ref = False

            while cur_rem > 0:
                sent_this_try = 0
                try:
                    msg = await asyncio.wait_for(
                        get_client_msg(client, chat_id, part_msg_id, force_refresh=force_ref),
                        timeout=20.0,
                    )
                    _cache_msg_dc(cid, part_msg_id, msg)
                    force_ref = False
                    chunk_offset = cur_off // _TG_WZ_CHUNK
                    skip_head = cur_off % _TG_WZ_CHUNK
                    chunk_limit = (skip_head + cur_rem + _TG_WZ_CHUNK - 1) // _TG_WZ_CHUNK

                    async with _tg_aclosing(
                        client.stream_media(msg, offset=chunk_offset, limit=chunk_limit)
                    ) as stream:
                        while cur_rem > 0:
                            try:
                                chunk = await asyncio.wait_for(anext(stream), timeout=idle_timeout)
                            except StopAsyncIteration:
                                break
                            if not chunk:
                                break
                            if skip_head:
                                if len(chunk) <= skip_head:
                                    skip_head -= len(chunk)
                                    continue
                                chunk = chunk[skip_head:]
                                skip_head = 0
                            if len(chunk) > cur_rem:
                                chunk = chunk[:cur_rem]
                            if chunk:
                                yield chunk
                                clen = len(chunk)
                                sent_this_try += clen
                                cur_off += clen
                                cur_rem -= clen
                    if cur_rem > 0:
                        if sent_this_try >= _TG_WZ_CHUNK:
                            eof_retries = 0
                        if eof_retries < 1 and (sent_this_try > 0 or len(tried_bots) + 1 < n_bots):
                            eof_retries += 1
                            raise IOError(f"Short wzgram stream on chat={chat_id}#{part_msg_id}: {cur_rem} byte(s) short")
                        logger.warning(
                            f"⚠️ [TG WZGRAM] Early EOF on bot={getattr(client, 'name', cur_bot_idx)} "
                            f"chat={chat_id}#{part_msg_id}: {cur_rem} byte(s) short"
                        )
                    break
                except asyncio.CancelledError:
                    raise
                except _TG_FILE_REF_ERRORS as fe:
                    if sent_this_try >= _TG_WZ_CHUNK:
                        ref_retries = 0
                    _TG_FILE_LOC_CACHE.pop((cid, chat_id, part_msg_id), None)
                    CLIENT_MSG_CACHE.pop((cid, chat_id, part_msg_id), None)
                    if ref_retries < 2:
                        ref_retries += 1
                        force_ref = True
                        logger.debug(f"[TG WZGRAM] Refreshing expired file_reference for {chat_id}#{part_msg_id}")
                        continue
                    raise fe
                except (_TgFloodWait, _TgFloodPremiumWait) as fw:
                    if sent_this_try >= _TG_WZ_CHUNK:
                        tried_bots.clear()
                        transient_retries = 0
                    wait_s = float(getattr(fw, "value", 5) or 5)
                    logger.warning(f"⚠️ [TG WZGRAM] FloodWait {wait_s:.0f}s on bot={getattr(client, 'name', cur_bot_idx)} chat={chat_id}")
                    _TG_BOT_COOLDOWN[cid] = time.monotonic() + min(wait_s + 1.0, 60.0)
                    tried_bots.add(cur_bot_idx)
                    if len(tried_bots) < n_bots:
                        cur_bot_idx = _pick_wz_bot(tried_bots, part_msg_id)
                        client, cid = _acquire_bot(cur_bot_idx)
                        force_ref = False
                        continue
                    if wait_s <= 15.0 and transient_retries < 2:
                        transient_retries += 1
                        await asyncio.sleep(wait_s + 0.5)
                        continue
                    raise
                except Exception as exc:
                    if sent_this_try >= _TG_WZ_CHUNK:
                        tried_bots.clear()
                        transient_retries = 0
                    err_u = str(exc).upper()
                    if "FILE_REFERENCE" in err_u and ref_retries < 2:
                        ref_retries += 1
                        force_ref = True
                        _TG_FILE_LOC_CACHE.pop((cid, chat_id, part_msg_id), None)
                        CLIENT_MSG_CACHE.pop((cid, chat_id, part_msg_id), None)
                        continue
                    logger.warning(
                        f"⚠️ [TG WZGRAM] Stream err on bot={getattr(client, 'name', cur_bot_idx)} "
                        f"chat={chat_id}: {type(exc).__name__}: {exc}"
                    )
                    if n_bots > 1 and user_id and "_invalidate_tg_access" in globals() and any(t in err_u for t in access_err_tokens):
                        await _invalidate_tg_access(user_id, chat_id, part_msg_id, client)
                    is_503 = ("-503" in err_u) or ("503" in err_u and "TIMEOUT" in err_u)
                    is_transient = isinstance(exc, _TG_TRANSIENT_ERRORS) or is_503
                    _TG_BOT_COOLDOWN[cid] = time.monotonic() + (4.0 if is_503 else (6.0 if is_transient else 2.0))
                    tried_bots.add(cur_bot_idx)
                    if len(tried_bots) < n_bots:
                        cur_bot_idx = _pick_wz_bot(tried_bots, part_msg_id)
                        client, cid = _acquire_bot(cur_bot_idx)
                        force_ref = False
                        continue
                    if is_transient and transient_retries < 2:
                        transient_retries += 1
                        await asyncio.sleep(0.5 * transient_retries)
                        continue
                    raise
    finally:
        _release_wz_slot(active_cid)

async def parallel_stream_generator(
    fallback_client,
    chat_id,
    msg_parts,
    start_byte,
    total_length,
    chunk_size=1 * 1024 * 1024,
    concurrency=None,
    valid_pool=None,
):
    """Hybrid streamer: wzgram native stream_media() for bulk playback (>512KB), aligned raw RPCs for tiny probes."""
    if total_length <= 0:
        return

    working_pool = []
    user_id = 0
    matched_pool = None
    for uid, candidate in USER_CLIENTS.items():
        if candidate is fallback_client:
            user_id = uid
            break
    if not user_id and fallback_client is not None:
        for pool_dict in (USER_STREAM_BOTS, globals().get("USER_MUSIC_BOTS") or {}, globals().get("USER_TASK_BOTS") or {}):
            for uid, bots in pool_dict.items():
                if fallback_client in bots:
                    user_id = uid
                    matched_pool = pool_dict
                    break
            if user_id:
                break

    if valid_pool:
        for c in valid_pool:
            try:
                if hasattr(c, "get_messages") and getattr(c, "is_connected", False) and c not in working_pool:
                    working_pool.append(c)
            except Exception:
                pass
    else:
        source_pool = matched_pool if matched_pool is not None else USER_STREAM_BOTS
        for c in list(source_pool.get(user_id, [])):
            try:
                if hasattr(c, "get_messages") and getattr(c, "is_connected", False) and c not in working_pool:
                    working_pool.append(c)
            except Exception:
                pass
        if fallback_client:
            try:
                if hasattr(fallback_client, "get_messages") and getattr(fallback_client, "is_connected", False) and fallback_client not in working_pool:
                    working_pool.append(fallback_client)
            except Exception:
                pass

    if not working_pool:
        working_pool = [fallback_client] if (fallback_client and hasattr(fallback_client, "get_messages")) else [app]

    engine_mode = os.environ.get("TG_STREAM_ENGINE", "wzgram").strip().lower()
    if (
        engine_mode != "raw"
        and int(total_length) > 512 * 1024
        and hasattr(working_pool[0], "stream_media")
    ):
        async for chunk in _wzgram_stream_generator(
            working_pool, chat_id, msg_parts, start_byte, total_length, user_id=user_id
        ):
            yield chunk
        return

    n_pool = max(1, len(working_pool))
    bulk_chunk_sz = max(65536, min(1048576, int(os.environ.get("STREAM_CHUNK", "0") or 1048576)))

    if total_length < 512 * 1024:
        logger.debug(f"⚡ [TG RAW] probe chat={chat_id} bots={n_pool} bytes={total_length}")

    range_start = int(start_byte)
    range_end = range_start + int(total_length)
    units = []

    for part in msg_parts:
        p_start = int(part["start"])
        p_end = int(part["end"])
        if p_end <= range_start or p_start >= range_end:
            continue

        part_start = max(range_start, p_start) - p_start
        part_end = min(range_end, p_end) - p_start
        part_need = part_end - part_start
        if part_need <= 0:
            continue

        # Small aligned blocks for header/tail probes; full 1MB immediately for bulk streams
        if part_need <= 65536 and (part_start // 65536) == ((part_end - 1) // 65536):
            unit_sz = 65536
        elif part_need <= 262144 and (part_start // 262144) == ((part_end - 1) // 262144):
            unit_sz = 262144
        else:
            unit_sz = bulk_chunk_sz

        aligned_off = (part_start // unit_sz) * unit_sz
        while aligned_off < part_end:
            s_start = max(0, part_start - aligned_off)
            s_end = min(unit_sz, part_end - aligned_off)
            units.append((part, aligned_off, unit_sz, s_start, s_end))
            aligned_off += unit_sz

    if not units:
        return

    n_bots = len(working_pool)
    access_err_tokens = ("CHANNEL_PRIVATE", "CHANNEL_INVALID", "PEER_ID_INVALID", "USER_NOT_PARTICIPANT")

    def _pick_bot(tried_set, tie_break, target_msg_id):
        now = time.monotonic()
        _TG_BOT_RR[0] = (_TG_BOT_RR[0] + 1) & 0xFFFF
        rr = _TG_BOT_RR[0] + tie_break
        target_dc = None
        for c in working_pool:
            cached_loc = _TG_FILE_LOC_CACHE.get((id(c), chat_id, int(target_msg_id)))
            if cached_loc is not None:
                target_dc = cached_loc[0]
                break
        candidates = [i for i in range(n_bots) if i not in tried_set] or list(range(n_bots))

        def _score(i):
            cid = id(working_pool[i])
            cooling = 1 if _TG_BOT_COOLDOWN.get(cid, 0.0) > now else 0
            inflight = _TG_BOT_INFLIGHT.get(cid, 0)
            bot_dc = _TG_CLIENT_DC_MAP.get(cid)
            dc_mismatch = 0 if (target_dc is None or bot_dc == target_dc) else 1
            return (cooling, inflight, dc_mismatch, (i + rr) % n_bots)

        return min(candidates, key=_score)

    async def _fetch_unit(unit_idx, unit):
        part, aligned_off, unit_sz, s_start, s_end = unit
        tried = set()
        last_exc = None

        for attempt in range(max(3, n_bots * 2)):
            bot_idx = _pick_bot(tried, unit_idx + attempt, part["msg_id"])
            tried.add(bot_idx)
            client = working_pool[bot_idx]
            cid = id(client)
            _TG_BOT_INFLIGHT[cid] = _TG_BOT_INFLIGHT.get(cid, 0) + 1
            req_timeout = 18.0 if (n_bots > 1 and attempt < n_bots) else 25.0
            try:
                raw_bytes = await _tg_raw_get_file(
                    client, chat_id, part["msg_id"], aligned_off, unit_sz, timeout_sec=req_timeout
                )
                if not raw_bytes:
                    return unit_idx, b""
                return unit_idx, raw_bytes[s_start:min(len(raw_bytes), s_end)]
            except (_TgFloodWait, _TgFloodPremiumWait) as fw:
                last_exc = fw
                logger.warning(f"⚠️ [TG RAW] FloodWait {fw.value}s on bot#{bot_idx} chat={chat_id}")
                _TG_BOT_COOLDOWN[cid] = time.monotonic() + min(fw.value + 1.0, 60.0)
                if n_bots == 1 or attempt >= n_bots:
                    await asyncio.sleep(min(fw.value + 0.5, 15.0))
            except Exception as exc:
                last_exc = exc
                logger.warning(f"⚠️ [TG RAW] Chunk err on bot#{bot_idx} chat={chat_id}: {type(exc).__name__}: {exc}")
                err_u = str(exc).upper()
                is_503 = ("-503" in err_u) or ("503" in err_u and "TIMEOUT" in err_u)
                is_conn_err = isinstance(exc, (asyncio.TimeoutError, TimeoutError, ConnectionError, OSError))
                _TG_BOT_COOLDOWN[cid] = time.monotonic() + (4.0 if is_503 else (6.0 if is_conn_err else 2.0))
                if n_bots > 1 and user_id and "_invalidate_tg_access" in globals() and any(t in err_u for t in access_err_tokens):
                    await _invalidate_tg_access(user_id, chat_id, part["msg_id"], client)
                if is_503:
                    await asyncio.sleep(0.35 + (unit_idx % 5) * 0.2 + attempt * 0.4)
                elif attempt >= n_bots:
                    await asyncio.sleep(min(0.5 * (attempt - n_bots + 1), 3.0))
            finally:
                rem_inf = _TG_BOT_INFLIGHT.get(cid, 1) - 1
                if rem_inf <= 0:
                    _TG_BOT_INFLIGHT.pop(cid, None)
                else:
                    _TG_BOT_INFLIGHT[cid] = rem_inf

        raise last_exc or RuntimeError("Telegram chunk fetch failed across all bots")

    # Fast path for single-chunk probes
    if len(units) == 1:
        _, data = await _fetch_unit(0, units[0])
        if data:
            yield data
        return

    # Load-aware dynamic parallelism: only large bulk streams contend for pool budget
    pool_key = tuple(sorted(id(c) for c in working_pool))
    is_bulk_stream = total_length >= 16 * 1024 * 1024
    pool_budget = n_pool * _tg_sockets_per_dc() * _tg_per_socket()
    min_parallel = max(4, n_pool * 2)

    if is_bulk_stream:
        active_streams = _TG_POOL_ACTIVE.get(pool_key, 0) + 1
        _TG_POOL_ACTIVE[pool_key] = active_streams
        max_parallel = max(min_parallel, pool_budget // active_streams)
    else:
        active_streams = max(1, _TG_POOL_ACTIVE.get(pool_key, 0))
        max_parallel = max(min_parallel, pool_budget // max(1, active_streams))

    if total_length >= 512 * 1024:
        logger.info(
            f"⚡ [TG RAW] chat={chat_id} bots={n_pool} active={active_streams} "
            f"parallel={max_parallel} bytes={total_length}"
        )

    # Bounded-queue producer (no RAM budget deadlock, clean immediate cancellation)
    q_size = max(4, max_parallel)
    buf_extra = max(6, max_parallel)
    total_units = len(units)
    max_in_memory = max_parallel + buf_extra
    q = asyncio.Queue(maxsize=q_size)
    scheduled = {}
    results_buffer = {}
    next_to_schedule = 0
    next_to_put = 0

    def _schedule_more():
        nonlocal next_to_schedule
        while (
            next_to_schedule < total_units
            and len(scheduled) < max_parallel
            and (len(scheduled) + len(results_buffer)) < max_in_memory
        ):
            seq = next_to_schedule
            next_to_schedule += 1
            scheduled[seq] = asyncio.create_task(_fetch_unit(seq, units[seq]))

    async def _producer():
        nonlocal next_to_put
        try:
            _schedule_more()
            while next_to_put < total_units:
                if not scheduled:
                    _schedule_more()
                    if not scheduled:
                        break
                done, _ = await asyncio.wait(scheduled.values(), return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    seq_idx, chunk_bytes = t.result()
                    scheduled.pop(seq_idx, None)
                    results_buffer[seq_idx] = chunk_bytes
                while next_to_put in results_buffer:
                    chunk_bytes = results_buffer.pop(next_to_put)
                    next_to_put += 1
                    if not chunk_bytes:
                        next_to_put = total_units
                        break
                    await q.put((chunk_bytes, None))
                _schedule_more()
            await q.put((None, None))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            while q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    break
            await q.put((None, exc))
        finally:
            for t in scheduled.values():
                if not t.done():
                    t.cancel()
                else:
                    try:
                        t.exception()
                    except Exception:
                        pass
            scheduled.clear()
            results_buffer.clear()

    producer_task = asyncio.create_task(_producer())
    try:
        while True:
            try:
                chunk_bytes, err = await asyncio.wait_for(q.get(), timeout=60.0)
            except asyncio.TimeoutError:
                raise TimeoutError(f"Telegram stream producer stalled (60s) on chat={chat_id}")
            if err is not None:
                raise err
            if chunk_bytes is None:
                break
            yield chunk_bytes
    finally:
        if is_bulk_stream:
            rem_active = _TG_POOL_ACTIVE.get(pool_key, 1) - 1
            if rem_active > 0:
                _TG_POOL_ACTIVE[pool_key] = rem_active
            else:
                _TG_POOL_ACTIVE.pop(pool_key, None)
        if not producer_task.done():
            producer_task.cancel()
            try:
                await producer_task
            except (asyncio.CancelledError, Exception):
                pass

async def _api_tg_stream_handler(request):
    """High-speed Telegram Range proxy with multi-bot routing, user fallback, split files and ZIP extraction."""
    try:
        user_id = int(request.query.get("user_id", 0))
    except Exception:
        user_id = 0

    link = request.query.get("link")
    logger.info(f"🌐 [TG STREAM] Native Byte-Range Request | User: {user_id} | Link: {str(link)[:60]}...")
    msg_range = None
    if link:
        parsed = _parse_source_link(link)
        chat_id = parsed.get("chat_id")
        msg_id = parsed.get("msg_id")
        msg_range = parsed.get("msg_range")
    else:
        chat_id = request.query.get("chat_id")
        msg_id = request.query.get("msg_id")
        range_spec = request.query.get("range", "")
        if range_spec:
            rm = re.match(r"^(\d+)-(\d+)$", range_spec)
            if rm: msg_range = (int(rm.group(1)), int(rm.group(2)))

    if chat_id is None or msg_id is None:
        return web.Response(status=400, text="Missing chat_id/msg_id or link")

    msg_id = int(msg_id)
    chat_id = int(chat_id) if str(chat_id).lstrip('-').isdigit() else chat_id

    response = None
    temp_client = None
    try:
        working_pool, using_user_session = await _get_working_tg_pool(user_id, chat_id, msg_id)
        if not working_pool:
            return web.Response(status=403, text="Telegram file is not accessible")
        primary_client = working_pool[0]

        msg = await get_client_msg(primary_client, chat_id, msg_id)
        media = msg.document or msg.video or msg.audio
        if not media:
            return web.Response(status=404)

        filename = str(getattr(media, "file_name", "") or "").lower()
        mime_type = getattr(media, "mime_type", "application/octet-stream") or "application/octet-stream"

        parts_map = []
        global_offset = 0

        # 🟢 FIX: Fetch all msg_range parts concurrently instead of sequentially!
        if msg_range:
            start_id, end_id = msg_range[0], msg_range[1]
            mids = list(range(start_id, end_id + 1))
            fetched = await asyncio.gather(
                *(get_client_msg(primary_client, chat_id, mid) for mid in mids),
                return_exceptions=True,
            )
            for m in fetched:
                if isinstance(m, Exception) or m is None:
                    continue
                doc = m.document or m.video or m.audio
                if doc:
                    psz = int(doc.file_size or 0)
                    if psz > 0:
                        parts_map.append({"msg_id": m.id, "start": global_offset, "end": global_offset + psz, "size": psz})
                        global_offset += psz
        else:
            match = re.search(r'\.(\d{2,3})$', filename)
            if match and int(match.group(1)) == 1:
                base_stem = filename[:match.start()]
                first_sz = int(getattr(media, "file_size", 0) or 0)
                if first_sz > 0:
                    parts_map.append({"msg_id": msg_id, "start": 0, "end": first_sz, "size": first_sz})
                    global_offset = first_sz
                expected_part = 2
                cursor_id = msg_id + 1
                while len(parts_map) < 100:
                    batch_ids = list(range(cursor_id, cursor_id + 16))
                    try:
                        fetched = await asyncio.wait_for(
                            primary_client.get_messages(chat_id, batch_ids),
                            timeout=15.0,
                        )
                    except Exception:
                        break
                    if not isinstance(fetched, list):
                        fetched = [fetched]
                    by_id = {
                        int(fm.id): fm
                        for fm in fetched
                        if fm is not None and not getattr(fm, "empty", True) and getattr(fm, "id", None)
                    }
                    stopped = False
                    for mid_c in batch_ids:
                        nm_msg = by_id.get(mid_c)
                        ndoc = (nm_msg.document or nm_msg.video or nm_msg.audio) if nm_msg else None
                        if not ndoc:
                            stopped = True
                            break
                        next_fn = str(getattr(ndoc, "file_name", "") or "").lower()
                        nm = re.search(r'\.(\d{2,3})$', next_fn)
                        psz = int(getattr(ndoc, "file_size", 0) or 0)
                        if not nm or next_fn[:nm.start()] != base_stem or int(nm.group(1)) != expected_part or psz <= 0:
                            stopped = True
                            break
                        CLIENT_MSG_CACHE[(id(primary_client), chat_id, mid_c)] = nm_msg
                        parts_map.append({"msg_id": mid_c, "start": global_offset, "end": global_offset + psz, "size": psz})
                        global_offset += psz
                        expected_part += 1
                    if stopped:
                        break
                    cursor_id += 16
            else:
                part_size = int(getattr(media, "file_size", 0) or 0)
                if part_size <= 0:
                    return web.Response(status=502, text="Telegram media has no usable file size")
                # 🟢 FIX: Restored the missing "msg_id" string literal!
                parts_map.append({"msg_id": msg_id, "start": 0, "end": part_size, "size": part_size})
                global_offset = part_size
        if not parts_map:
            return web.Response(status=404, text="No readable media parts")

        virtual_size = global_offset
        virtual_data_offset = 0
        zip_method = 0
        zip_comp_size = 0
        zip_uncomp_size = 0
        zip_idx = request.query.get("zip_idx", "")
        
        # 🟢 FIX: Trigger your virtual concatenator perfectly for .zip AND .zip.001
        is_zip = bool(re.search(r'\.zip(\.\d{3})?$', filename.lower()))
        if is_zip:
            async def zip_read(off, length):
                buf = bytearray()
                async with _tg_aclosing(
                    parallel_stream_generator(primary_client, chat_id, parts_map, off, length, valid_pool=working_pool)
                ) as _zgen:
                    async for chunk in _zgen:
                        buf.extend(chunk)
                        if len(buf) >= length:
                            break
                return bytes(buf[:length])

            try:
                # 🟢 FAST MAGIC NUMBER CHECK: Prevent 30-second timeouts on fake ZIPs!
                # If an uploader renamed an MKV to .zip.001 to bypass copyright, this detects it instantly.
                magic_bytes = await zip_read(0, 4)
                
                # 'PK' is the universal standard header for actual ZIP files
                if magic_bytes.startswith(b'PK'):
                    playlist = await get_zip_playlist(zip_read, virtual_size)
                    if playlist:
                        target_entry = playlist[0]
                        if zip_idx.isdigit():
                            for track in playlist:
                                if track["original_index"] == int(zip_idx):
                                    target_entry = track
                                    break
                        zip_method = int(target_entry.get("method", 0) or 0)
                        entry = await resolve_specific_zip_entry(zip_read, target_entry)
                        if entry:
                            # 🟢 CRITICAL SPEED FIX: Narrow scope to specific track bytes
                            zip_comp_size = int(entry.get("comp_size") or 0)
                            zip_uncomp_size = int(entry.get("size") or zip_comp_size)
                            virtual_size = zip_uncomp_size if zip_uncomp_size > 0 else zip_comp_size
                            virtual_data_offset = entry["data_offset"]
                            mime_type = mimetypes.guess_type(entry["name"])[0] or "application/octet-stream"
                            
                            # FORCE WEB-COMPATIBLE MIME TYPES
                            if entry["name"].lower().endswith('.mp3'): mime_type = "audio/mpeg"
                            elif entry["name"].lower().endswith(('.m4a', '.aac')): mime_type = "audio/mp4"
                            elif entry["name"].lower().endswith('.flac'): mime_type = "audio/flac"
                            elif entry["name"].lower().endswith('.ogg'): mime_type = "audio/ogg"
                            
                            filename = entry["name"]
                else:
                    logger.info("🎬 Fake ZIP detected (MKV/MP4 renamed to .zip.001). Bypassing ZIP Engine...")
                    mime_type = "video/x-matroska" # 🟢 FIX: Force MKV so FFprobe reads it!
                    
            except Exception as e:
                # 🟢 CATCH TIMEOUTS & BAD ZIPS: If Telegram rejects the ZIP probe, fallback gracefully!
                logger.warning(f"ZIP probe failed (Fallback to raw stream): {e}")

        # 🟢 FIX: Force MKV mime type ONLY for split ZIPs or split Videos. Protects Audio splits!
        if bool(re.search(r'\.(zip|mkv|mp4|avi|ts|m4v|mov|wmv|webm|flv|m2ts|mpg|mpeg)\.\d{2,3}$', filename.lower())):
            mime_type = "video/x-matroska"

        if virtual_size <= 0:
            return web.Response(status=502, text="Invalid virtual media size")

        range_header = request.headers.get("Range", "")
        start_byte = 0
        end_byte = virtual_size - 1
        if range_header:
            match = re.match(r"bytes=(\d*)-(\d*)", range_header)
            if match:
                first, last = match.group(1), match.group(2)
                if first:
                    start_byte = int(first)
                    if last:
                        end_byte = min(int(last), virtual_size - 1)
                elif last:
                    suffix_len = int(last)
                    if suffix_len > 0:
                        start_byte = max(0, virtual_size - suffix_len)
                        end_byte = virtual_size - 1

        if start_byte < 0 or start_byte >= virtual_size or end_byte < start_byte:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{virtual_size}"})

        chunk_len = end_byte - start_byte + 1
        
        if "GLOBAL_STREAM_TASKS" not in globals():
            global GLOBAL_STREAM_TASKS
            GLOBAL_STREAM_TASKS = {}
            
        # 🟢 FIX: Make the lock key unique with a UUID so simultaneous parallel requests 
        # from VLC or FFmpeg don't aggressively cancel each other out, 
        # while still allowing the Web UI "Stop" button to kill them cleanly!
        import uuid
        client_ip = request.remote or "unknown_ip"
        lock_key = f"{user_id}_{chat_id}_{msg_id}_{client_ip}_{uuid.uuid4().hex}"

        is_large_deflate = (zip_method == 8 and virtual_size > 8 * 1024 * 1024)
        headers = {
            "Accept-Ranges": "none" if is_large_deflate else "bytes",
            "Content-Length": str(chunk_len),
            "Content-Type": mime_type,
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges, Content-Type",
            "Cache-Control": "no-store",
        }
        if range_header:
            headers["Content-Range"] = f"bytes {start_byte}-{end_byte}/{virtual_size}"

        if request.method == "HEAD":
            return web.Response(status=206 if range_header else 200, headers=headers)

        # Offload external player / browser TG streams (single, .001 splits, fake-ZIP splits, STORED & DEFLATE ZIPs)
        has_proxy_hdr = bool(
            request.headers.get("CF-Connecting-IP")
            or request.headers.get("X-Forwarded-For")
            or request.headers.get("X-Forwarded-Host")
        )
        is_loopback = (
            request.headers.get("X-Internal-Loopback") == "true"
            or (request.remote in {"127.0.0.1", "::1"} and not has_proxy_hdr)
        )
        allow_worker_fn = globals().get("_tenant_allows_shared_workers")
        tenant_ok = allow_worker_fn(user_id) if (callable(allow_worker_fn) and user_id) else True
        if not is_loopback and tenant_ok and request.query.get("no_worker") != "1":
            wp = globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)
            if wp is not None:
                try:
                    anchor_mid = int(parts_map[0]["msg_id"]) if parts_map else int(msg_id)
                    _audio_exts = globals().get("MUSIC_AUDIO_EXTS") or {
                        "flac", "alac", "wav", "aiff", "aif", "dsf", "dff", "wv", "ape",
                        "m4a", "m4b", "mp3", "aac", "ogg", "oga", "opus", "wma", "mka",
                        "ac3", "eac3", "ec3", "ac4", "dts", "dtshd", "thd", "mlp",
                    }
                    _fn_low = str(filename or "").lower()
                    _fn_clean = re.sub(r"\.\d{2,3}$", "", _fn_low)
                    _fn_ext = _fn_clean.rsplit(".", 1)[-1] if "." in _fn_clean else ""
                    is_audio_stream = str(mime_type or "").startswith("audio/") or (_fn_ext in _audio_exts)
                    feat_order = ("music", "stremio") if is_audio_stream else ("stremio", "direct_stream")
                    file_dc = None
                    try:
                        if getattr(media, "file_id", None):
                            _dec = _TgFileId.decode(media.file_id)
                            if _dec and 1 <= int(_dec.dc_id) <= 5:
                                file_dc = int(_dec.dc_id)
                    except Exception:
                        file_dc = None
                    worker_url = None
                    for feat in feat_order:
                        worker_url = wp.build_tg_stream_url(
                            chat_id=chat_id,
                            message_id=anchor_mid,
                            file_size=virtual_size,
                            filename=filename or f"tg_{anchor_mid}",
                            mime=mime_type,
                            feature=feat,
                            count_dispatch=(not range_header or start_byte == 0),
                            parts=parts_map if len(parts_map) > 1 else None,
                            inner_offset=virtual_data_offset,
                            compression_method=zip_method,
                            comp_size=zip_comp_size,
                            dc_id=file_dc,
                        )
                        if worker_url:
                            break
                    if worker_url:
                        return web.Response(
                            status=302,
                            headers={
                                "Location": worker_url,
                                "Access-Control-Allow-Origin": "*",
                                "Cache-Control": "no-store",
                            },
                        )
                except Exception as exc:
                    logger.debug(f"[TG STREAM] Worker offload fallback: {exc}")

        import aiohttp
        import zlib
        response = web.StreamResponse(status=206 if range_header else 200, headers=headers)

        if zip_method == 8 and zip_comp_size > 0:
            async def _deflate_gen():
                decomp = zlib.decompressobj(-zlib.MAX_WBITS)
                to_skip = max(0, int(start_byte))
                rem = int(chunk_len)
                raw_gen = parallel_stream_generator(primary_client, chat_id, parts_map, virtual_data_offset, zip_comp_size, valid_pool=working_pool)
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
            gen = _deflate_gen()
        else:
            adjusted_start = start_byte + virtual_data_offset
            gen = parallel_stream_generator(primary_client, chat_id, parts_map, adjusted_start, chunk_len, valid_pool=working_pool)

        GLOBAL_STREAM_TASKS[lock_key] = asyncio.current_task()
        sid = _track_stream(request, filename, user_id)
        try:
            await response.prepare(request)
            async for chunk in gen:
                if request.transport is None or request.transport.is_closing():
                    break
                await response.write(chunk)
            await response.write_eof()
        except (ConnectionResetError, asyncio.CancelledError, aiohttp.client_exceptions.ClientConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            pass # Normal browser disconnects ignored
        except Exception as exc:
            if "Connection closed" not in str(exc) and "BrokenPipeError" not in str(exc):
                logger.debug(f"Telegram stream disconnect/error: {exc}")
        finally:
            GLOBAL_STREAM_TASKS.pop(lock_key, None)
            _untrack_stream(sid)
            if hasattr(gen, 'aclose'):
                try:
                    await asyncio.wait_for(gen.aclose(), timeout=1.0)
                except Exception:
                    pass
            
        if not response.prepared:
            return web.Response(status=499, text="Client Closed Request")
        return response

    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.exception(f"Telegram stream failed: {exc}")
        if response is None or not getattr(response, 'prepared', False):
            return web.Response(status=502, text="Telegram stream failed")
        return response
    finally:
        if temp_client is not None:
            try:
                await temp_client.disconnect()
            except Exception:
                pass

SUBTITLE_CACHE = {}
SUBTITLE_CACHE_TTL = 3600
SUBTITLE_LOCKS = defaultdict(asyncio.Lock)

async def _api_subtitles_handler(request):
    """Extract embedded subtitle once, cache the WebVTT, and serve it fast thereafter."""
    try:
        user_id = int(request.query.get("user_id", 0))
    except Exception:
        user_id = 0
    link = request.query.get("link", "").strip()
    
    # 🟢 CRITICAL FIX: Accept both 'sub_idx' and 'index' to ensure compatibility with all Javascript fetchers
    sub_idx = request.query.get("sub_idx", request.query.get("index", "0")).strip()
    
    zip_idx = request.query.get("zip_idx", "").strip()
    if not link or not sub_idx:
        return web.Response(status=400, text="Invalid Link or Subtitle Index")

    is_tg = _is_tg_link(link)
    logger.info(f"📝 [SUBTITLES] Extract Request | User: {user_id} | Is TG: {is_tg} | Sub_Idx: {sub_idx} | Link: {link[:60]}...")

    # 🟢 FIX: Include zip_idx in the cache key so different tracks in an album don't overwrite each other!
    cache_key = f"{user_id}:{link}:{sub_idx}:{zip_idx}"
    now = time.time()
    cached = SUBTITLE_CACHE.get(cache_key)
    if cached and cached[1] > now:
        body = cached[0]
        return web.Response(body=body, status=200, headers={
            "Content-Type": "text/vtt; charset=utf-8",
            "Content-Length": str(len(body)),
            "Access-Control-Allow-Origin": "*",
            "Cache-Control": "public, max-age=3600",
        })

    actual_url = link
    if is_tg:
        parsed = _parse_source_link(link)
        chat_id = parsed.get("chat_id")
        msg_id = parsed.get("msg_id")
        msg_range = parsed.get("msg_range") # 🟢 Extract range
        if chat_id is None or msg_id is None:
            return web.Response(status=400, text="Invalid Telegram link")
        actual_url = f"http://127.0.0.1:{PORT}/api/tg_stream?user_id={user_id}&chat_id={chat_id}&msg_id={msg_id}"
        if msg_range:
            actual_url += f"&range={msg_range[0]}-{msg_range[1]}" 
        if zip_idx:
            actual_url += f"&zip_idx={zip_idx}" 
    else:
        # 🟢 CRITICAL FIX: Route FFmpeg through internal proxy so subtitle extraction doesn't stall on CDNs
        from urllib.parse import quote
        if zip_idx:
            actual_url = f"http://127.0.0.1:{PORT}/api/direct_stream?user_id={user_id}&url={quote(link, safe='')}&zip_idx={zip_idx}"
        else:
            actual_url = f"http://127.0.0.1:{PORT}/api/direct_stream?user_id={user_id}&url={quote(link, safe='')}"

    # 🟢 FIX: Extract Embedded Metadata Lyrics directly using Bulletproof JSON!
    if sub_idx == "metadata_lyrics":
        cmd = [
            "ffprobe", "-v", "error",
            "-show_entries", "format_tags:stream_tags",
            "-of", "json",
            actual_url
        ]
        async with SUBTITLE_LOCKS[cache_key]:
            cached = SUBTITLE_CACHE.get(cache_key)
            if cached and cached[1] > time.time():
                body = cached[0]
                return web.Response(body=body, status=200, headers={
                    "Content-Type": "text/vtt; charset=utf-8",
                    "Content-Length": str(len(body)),
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "public, max-age=3600",
                })
            try:
                proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
                stdout, _ = await proc.communicate()
                import json

                try:
                    data = json.loads(stdout.decode('utf-8', errors='ignore') or '{}')
                except Exception:
                    data = {}

                raw_text = ""

                # Combine format tags (Container) and stream tags (Audio Track)
                tags = data.get("format", {}).get("tags", {})
                for stream in data.get("streams", []):
                    tags.update(stream.get("tags", {}))

                # Scan all keys to find standard and non-standard Lyrics identifiers
                for key, val in tags.items():
                    k_upper = key.upper()
                    if "LYRIC" in k_upper or k_upper in ["SYLT", "USLT", "UNSYNCEDLYRICS"]:
                        raw_text += str(val) + "\n"

                # Decode literal string newlines correctly
                raw_text = raw_text.replace('\\r\\n', '\n').replace('\\n', '\n')
                body = raw_text.encode('utf-8')

                if not body.strip():
                    return web.Response(status=404, text="No lyrics found")

                SUBTITLE_CACHE[cache_key] = (bytes(body), time.time() + SUBTITLE_CACHE_TTL)
                sub_cap = 32 if globals().get("DESTINY_RAM_TIER") == "low" else 128
                while len(SUBTITLE_CACHE) > sub_cap:
                    oldest = min(SUBTITLE_CACHE.items(), key=lambda kv: kv[1][1])[0]
                    SUBTITLE_CACHE.pop(oldest, None)
                return web.Response(body=body, status=200, headers={
                    "Content-Type": "text/vtt; charset=utf-8",
                    "Content-Length": str(len(body)),
                    "Access-Control-Allow-Origin": "*",
                    "Cache-Control": "public, max-age=3600",
                })
            except Exception as exc:
                return web.Response(status=502, text=str(exc))

    import sys

    # 🟢 FIX 1: Set 15MB probesize so files with 40+ tracks (like your 44-stream MKV) are completely indexed
    start_time = request.query.get("start", None)

    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-user_agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36", 
        "-rw_timeout", "60000000", 
        "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
        "-seekable", "1", "-multiple_requests", "1",
        "-probesize", "2000000", "-analyzeduration", "2000000",
    ]

    # 🟢 CRITICAL SPEED FIX: Jump directly to the requested timestamp to prevent downloading gigabytes of MKV data!

    if start_time:
        try:
            start_f = max(0.0, float(start_time))
            if start_f > 0:
                cmd += ["-ss", f"{start_f:.3f}"]
        except Exception:
            pass

    cmd += [
        "-i", actual_url,
        "-map", f"0:{sub_idx}",
        "-vn", "-an", "-threads", "1",
        "-c:s", "webvtt",
        "-f", "webvtt",
        "pipe:1"
    ]

    proc = None

    async def _reap_proc():
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except Exception:
                pass

    should_cache = not bool(start_time)
    lock_acquired = False
    if should_cache:
        await SUBTITLE_LOCKS[cache_key].acquire()
        lock_acquired = True
        cached = SUBTITLE_CACHE.get(cache_key)
        if cached and cached[1] > time.time():
            SUBTITLE_LOCKS[cache_key].release()
            lock_acquired = False
            body = cached[0]
            return web.Response(body=body, status=200, headers={
                "Content-Type": "text/vtt; charset=utf-8",
                "Content-Length": str(len(body)),
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "public, max-age=3600",
            })

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL
        )
        
        response = web.StreamResponse(
            status=200,
            headers={
                "Content-Type": "text/vtt; charset=utf-8",
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "no-store",
                "Transfer-Encoding": "chunked"
            }
        )
        await response.prepare(request)

        buffer = bytearray()
        
        try:
            # Feed the Javascript frontend chunks instantly as FFmpeg parses them
            while True:
                chunk = await proc.stdout.read(8192)
                if not chunk:
                    break
                await response.write(chunk)
                if should_cache:
                    buffer.extend(chunk)
                
            await response.write_eof()
            await proc.wait()
            
        except (ConnectionResetError, ConnectionAbortedError, asyncio.CancelledError):
            logger.info(f"🛑 [SUBTITLES] Stream aborted by client (Track #{sub_idx})")
            await _reap_proc()
            return response
        except Exception as e:
            if "closing transport" in str(e).lower() or "broken pipe" in str(e).lower():
                logger.info(f"🛑 [SUBTITLES] Client disconnected early (Track #{sub_idx})")
                await _reap_proc()
                return response
            raise e

        # Catch if the track was empty or failed
        if proc.returncode != 0 and not buffer:
            logger.error(f"❌ [SUBTITLES STATUS] Track #{sub_idx} | Loaded: NO | Error: Empty stream")
            return response

        logger.info(f"✅ [SUBTITLES STATUS] Track #{sub_idx} | Loaded: YES | Bytes: {len(buffer)} | Status: STREAMED LIVE")

        # Save only complete (non-seeked) WebVTT tracks to RAM
        if should_cache and buffer:
            SUBTITLE_CACHE[cache_key] = (bytes(buffer), time.time() + SUBTITLE_CACHE_TTL)
            sub_cap = 32 if globals().get("DESTINY_RAM_TIER") == "low" else 128
            while len(SUBTITLE_CACHE) > sub_cap:
                oldest = min(SUBTITLE_CACHE.items(), key=lambda kv: kv[1][1])[0]
                SUBTITLE_CACHE.pop(oldest, None)
                
        return response
        
    except Exception as exc:
        await _reap_proc()
        logger.error(f"❌ [SUBTITLES STATUS] Track #{sub_idx} | Loaded: NO | Exception: {exc}")
        return web.Response(status=502, text=str(exc))

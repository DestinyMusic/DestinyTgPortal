# ==============================================================================
# --- WZML-X STYLE HYPER-DL (PIPELINED MTPROTO) & HYPER-UL POOL ENGINE ---
# ==============================================================================
import asyncio
import inspect
import os
import time
from contextlib import aclosing
from itertools import cycle
from pathlib import Path

from pyrogram import StopTransmission, enums, raw
from pyrogram.errors import (
    FileMigrate,
    FileReferenceExpired,
    FileReferenceInvalid,
    FloodWait,
)
try:
    from pyrogram.errors import FloodPremiumWait
except ImportError:
    FloodPremiumWait = FloodWait
try:
    from pyrogram.errors import IncompleteDownload
except ImportError:
    IncompleteDownload = None
from pyrogram.file_id import FileId, FileType, ThumbnailSource

_HYPER_KB = 1024
_HYPER_MB = 1024 * 1024
_HYPER_WORK_LOADS = {}            # id(client) -> active transfer count
_HYPER_LOAD_LOCK = None
_HYPER_CHAT_ACCESS_CACHE = {}     # (id(client), int(chat_id)) -> (bool, expires_at)
_HYPER_READ_DENY_CACHE = {}       # (id(client), int(chat_id)) -> expires_at
_HYPER_ACCESS_TTL = 600.0
_HYPER_DENY_TOKENS = (
    "CHANNEL_PRIVATE", "CHANNEL_INVALID", "PEER_ID_INVALID",
    "USER_NOT_PARTICIPANT", "CHAT_ADMIN_REQUIRED", "CHAT_WRITE_FORBIDDEN",
    "USER_BANNED_IN_CHANNEL",
)
_HYPER_MEDIA_ATTRS = (
    "document", "video", "audio", "photo", "animation",
    "voice", "video_note", "sticker",
)


def _hyper_load_lock():
    global _HYPER_LOAD_LOCK
    if _HYPER_LOAD_LOCK is None:
        _HYPER_LOAD_LOCK = asyncio.Lock()
    return _HYPER_LOAD_LOCK


def _hyper_enabled() -> bool:
    return str(os.environ.get("USE_HYPER", "true")).strip().lower() not in ("0", "false", "no", "off")


def _hyper_media_of(message):
    for attr in _HYPER_MEDIA_ATTRS:
        m = getattr(message, attr, None)
        if m is not None:
            return m
    return None


def _hyper_file_location(fid: FileId):
    ft = fid.file_type
    if ft == FileType.PHOTO:
        return raw.types.InputPhotoFileLocation(
            id=fid.media_id,
            access_hash=fid.access_hash,
            file_reference=fid.file_reference,
            thumb_size=fid.thumbnail_size or "",
        )
    if ft == FileType.CHAT_PHOTO:
        if fid.chat_id > 0:
            peer = raw.types.InputPeerUser(user_id=fid.chat_id, access_hash=fid.chat_access_hash)
        elif fid.chat_access_hash == 0:
            peer = raw.types.InputPeerChat(chat_id=-fid.chat_id)
        else:
            from pyrogram import utils as _py_utils
            peer = raw.types.InputPeerChannel(
                channel_id=_py_utils.get_channel_id(fid.chat_id),
                access_hash=fid.chat_access_hash,
            )
        return raw.types.InputPeerPhotoFileLocation(
            peer=peer,
            volume_id=fid.volume_id,
            local_id=fid.local_id,
            big=(fid.thumbnail_source == ThumbnailSource.CHAT_PHOTO_BIG),
        )
    return raw.types.InputDocumentFileLocation(
        id=fid.media_id,
        access_hash=fid.access_hash,
        file_reference=fid.file_reference,
        thumb_size=fid.thumbnail_size or "",
    )


async def _hyper_pwrite(fd: int, data: bytes, offset: int):
    view = memoryview(data)
    total = len(view)
    written = 0
    while written < total:
        n = await asyncio.to_thread(os.pwrite, fd, view[written:], offset + written)
        if n == 0:
            raise OSError(f"pwrite returned 0 at offset {offset + written}")
        written += n


async def _hyper_bot_can_write(bot, chat_id) -> bool:
    if not bot:
        return False
    try:
        cid_int = int(chat_id)
    except Exception:
        return False
    ck = (id(bot), cid_int)
    now = time.monotonic()
    hit = _HYPER_CHAT_ACCESS_CACHE.get(ck)
    if hit and now < hit[1]:
        return hit[0]
    ok = False
    ttl = _HYPER_ACCESS_TTL
    try:
        if not getattr(bot, "is_connected", False):
            await asyncio.wait_for(bot.connect(), timeout=15.0)
        if cid_int > 0 and not str(cid_int).startswith("-100"):
            ok = True
        else:
            mb = await asyncio.wait_for(bot.get_chat_member(cid_int, "me"), timeout=15.0)
            ok = mb.status in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER)
    except Exception as exc:
        ok = False
        err_u = str(exc).upper()
        if not any(tok in err_u for tok in _HYPER_DENY_TOKENS):
            ttl = 15.0  # Don't ban a healthy bot for 10 min on a brief timeout/FloodWait
    if len(_HYPER_CHAT_ACCESS_CACHE) > 512:
        for k in [k for k, v in list(_HYPER_CHAT_ACCESS_CACHE.items()) if now >= v[1]]:
            _HYPER_CHAT_ACCESS_CACHE.pop(k, None)
    _HYPER_CHAT_ACCESS_CACHE[ck] = (ok, now + ttl)
    return ok


async def _safe_download_media(client, message, file_name: str, progress=None, progress_args=()):
    """Wraps client.download_media() with retries for wzgram 3.1.8 IncompleteDownload & conn drops."""
    kw = {"progress": progress, "progress_args": progress_args} if progress else {}
    target = str(file_name)
    is_explicit_file = not target.endswith(("/", "\\")) and not os.path.isdir(target)
    for attempt in range(3):
        try:
            return await client.download_media(message, file_name=target, **kw)
        except (asyncio.CancelledError, StopTransmission):
            raise
        except Exception as exc:
            if "CANCELLED_BY_USER" in str(exc):
                raise
            is_incomplete = bool(IncompleteDownload and isinstance(exc, IncompleteDownload))
            is_conn_fn = globals().get("_is_tg_conn_error")
            is_transient = is_incomplete or (bool(is_conn_fn(exc)) if callable(is_conn_fn) else isinstance(exc, (ConnectionError, TimeoutError, OSError)))
            if not is_transient or attempt >= 2:
                raise
            if is_explicit_file and os.path.exists(target):
                try:
                    os.remove(target)
                except Exception:
                    pass
            logger.warning(f"🔁 [HyperDL] download_media retry {attempt + 1}/2 ({type(exc).__name__}: {exc})")
            reset_fn = globals().get("_reset_tg_client_session")
            if not is_incomplete and callable(reset_fn):
                await reset_fn(client)
            await asyncio.sleep(2.0 * (attempt + 1))

async def pick_hyper_upload_client(user_id: int, dest_chat_id, file_size: int = 0, fallback_client=None, allow_bots: bool = True):
    """WZML-X HyperUL least-loaded bot picker (auto-routes >2GB to User Session)."""
    uclient = USER_CLIENTS.get(user_id)
    if file_size > 2097152000:
        if uclient and getattr(uclient, "is_connected", False):
            return uclient, False
        return (fallback_client or uclient or app), False

    if allow_bots and _hyper_enabled():
        bots = list(USER_TASK_BOTS.get(user_id, []))
        if bots:
            checks = await asyncio.gather(*(_hyper_bot_can_write(b, dest_chat_id) for b in bots))
            candidates = [b for b, ok in zip(bots, checks) if ok]
            if candidates:
                wz_map = globals().get("_TG_WZ_ACTIVE") or {}
                best = min(
                    candidates,
                    key=lambda c: (_HYPER_WORK_LOADS.get(id(c), 0) + wz_map.get(id(c), 0), _HYPER_WORK_LOADS.get(id(c), 0)),
                )
                return best, True

    if fallback_client is not None:
        is_bot = fallback_client is app or any(fallback_client is b for b in USER_TASK_BOTS.get(user_id, []))
        return fallback_client, is_bot
    if uclient and getattr(uclient, "is_connected", False):
        return uclient, False
    return app, True


class _HyperUploadLease:
    def __init__(self, client):
        self._cid = id(client) if client is not None else 0

    async def __aenter__(self):
        if self._cid:
            async with _hyper_load_lock():
                _HYPER_WORK_LOADS[self._cid] = _HYPER_WORK_LOADS.get(self._cid, 0) + 1
        return self

    async def __aexit__(self, *_):
        if self._cid:
            async with _hyper_load_lock():
                cur = _HYPER_WORK_LOADS.get(self._cid, 1) - 1
                if cur <= 0:
                    _HYPER_WORK_LOADS.pop(self._cid, None)
                else:
                    _HYPER_WORK_LOADS[self._cid] = cur


def hyper_upload_lease(client):
    return _HyperUploadLease(client)


class DestinyHyperDL:
    """
    WZML-X HypertgDownload adapted for DestinyTgPortal:
      - Multi-bot + User Session parallel byte-range splitting when bots have direct or dump-chat access.
      - Automatic high-speed pipelined User-Session HyperDL on restricted/protected chats.
      - Pre-allocated os.ftruncate + os.pwrite (zero merge step), AIMD congestion window,
        dynamic RAM Budget, CDN decrypt, and offset-level self-healing retries.
    """
    _MIN_CHUNK = 64 * _HYPER_KB
    _DEFAULT_PIPELINE = 32
    _MIN_PIPELINE = 4
    _MAX_PIPELINE_MULT = 4
    _MAX_RETRIES = 4

    def __init__(self, clients_map: dict, chat_id: int, msg_id: int, file_size: int,
                 progress=None, progress_args=(), cancel_check=None):
        self.clients = dict(clients_map)   # int idx -> Client (positive=bots, negative=users)
        self.chat_id = int(chat_id)
        self.msg_id = int(msg_id)
        self.file_size = int(file_size)
        self._progress_cb = progress
        self._progress_args = tuple(progress_args or ())
        self._cancel_check = cancel_check
        self._cancel = asyncio.Event()
        self._processed = 0
        self._last_prog_ts = 0.0
        self._ref_cache = {}
        self._cdn_info = {}

        env_chunk = int(os.environ.get("HYPER_CHUNK", "0") or 0)
        self.chunk_size = max(self._MIN_CHUNK, min(_HYPER_MB, env_chunk or _HYPER_MB))
        high_workers = max(8, (os.cpu_count() or 2) * 2)
        env_threads = int(os.environ.get("HYPER_THREADS", "0") or 0)
        self.num_parts = env_threads or max(1, min(high_workers, len(self.clients)))
        base_pipe = max(int(os.environ.get("HYPER_PIPELINE", "0") or self._DEFAULT_PIPELINE), self._MIN_PIPELINE)
        self.pipeline_depth = max(base_pipe // max(self.num_parts, 1), self._MIN_PIPELINE)

    def _is_cancelled(self) -> bool:
        if self._cancel.is_set():
            return True
        if self._cancel_check and self._cancel_check():
            self._cancel.set()
            return True
        return False

    async def _emit_progress(self, force: bool = False):
        if not self._progress_cb:
            return
        now = time.monotonic()
        if not force and (now - self._last_prog_ts) < 0.35:
            return
        self._last_prog_ts = now
        cur = min(self._processed, self.file_size)
        if inspect.iscoroutinefunction(self._progress_cb):
            await self._progress_cb(cur, self.file_size, *self._progress_args)
        else:
            self._progress_cb(cur, self.file_size, *self._progress_args)

    async def _fetch_ref(self, idx: int, force: bool = False) -> FileId:
        if not force and idx in self._ref_cache:
            return self._ref_cache[idx]
        client = self.clients[idx]
        msg = await client.get_messages(self.chat_id, self.msg_id)
        if not msg or getattr(msg, "empty", False):
            raise ValueError(f"msg {self.msg_id} not accessible by client idx={idx}")
        media = _hyper_media_of(msg)
        fid_str = getattr(media, "file_id", None)
        if not fid_str:
            raise ValueError(f"no file_id in msg {self.msg_id}")
        fid = FileId.decode(fid_str)
        self._ref_cache[idx] = fid
        return fid

    async def _do_req(self, client, dc_id: int, loc, off: int, csz: int, attempt: int = 0):
        sess = await _tg_get_media_session(client, dc_id)
        sid = id(sess)
        send_fn = getattr(sess, "send", None) or sess.invoke
        inflight_map = globals().get("_TG_SESS_INFLIGHT")
        streak_map = globals().get("_TG_SESS_TIMEOUT_STREAK")
        pools_map = globals().get("_TG_MEDIA_SESSION_POOLS")

        def _evict_sess():
            if "_tg_cleanup_sess" in globals():
                _tg_cleanup_sess(sid)
            if isinstance(pools_map, dict):
                pool = pools_map.get((id(client), dc_id))
                if pool and sess in pool:
                    pool.remove(sess)
            asyncio.create_task(_tg_safe_stop_session(sess))

        if isinstance(inflight_map, dict):
            inflight_map[sid] = inflight_map.get(sid, 0) + 1
        try:
            sem = _tg_sess_sem(sess) if "_tg_sess_sem" in globals() else None
            coro = send_fn(
                raw.functions.upload.GetFile(
                    precise=True,
                    cdn_supported=(_tg_ctr256_decrypt is not None),
                    location=loc,
                    offset=off,
                    limit=csz,
                )
            )
            if sem is not None:
                async with sem:
                    r = await asyncio.wait_for(coro, timeout=20.0)
            else:
                r = await asyncio.wait_for(coro, timeout=20.0)
            if isinstance(streak_map, dict):
                streak_map.pop(sid, None)
            if isinstance(r, raw.types.upload.File):
                return r.bytes
            if isinstance(r, raw.types.upload.FileCdnRedirect):
                return None, r
            raise ValueError(f"Unexpected GetFile response: {type(r)}")
        except FileMigrate as e:
            new_dc = getattr(e, "value", None) or int(str(e).split()[-1])
            if attempt < 3:
                return None, int(new_dc)
            raise
        except (FileReferenceExpired, FileReferenceInvalid):
            if attempt < 3:
                return None, -1
            raise
        except (TimeoutError, asyncio.TimeoutError):
            if isinstance(streak_map, dict):
                streak = streak_map.get(sid, 0) + 1
                streak_map[sid] = streak
                if streak >= 2:
                    _evict_sess()
            else:
                _evict_sess()
            if attempt < 3:
                return None, -2
            raise
        except (ConnectionError, OSError):
            _evict_sess()
            if attempt < 3:
                return None, -2
            raise
        finally:
            if isinstance(inflight_map, dict):
                rem = inflight_map.get(sid, 1) - 1
                if rem <= 0:
                    inflight_map.pop(sid, None)
                else:
                    inflight_map[sid] = rem

    async def _pipeline_fetch(self, idx: int, start: int, end: int, fid: FileId, csz: int, fd: int):
        client = self.clients[idx]
        cname = getattr(getattr(client, "me", None), "username", None) or getattr(client, "name", f"c{idx}")
        cur_dc = int(fid.dc_id)
        loc = _hyper_file_location(fid)
        first_off = start - (start % csz)
        first_trim = start - first_off
        last_byte = end - 1

        window = self.pipeline_depth
        min_win = self._MIN_PIPELINE
        raw_cap = 16 if globals().get("DESTINY_RAM_TIER") == "low" else 32
        max_win = min(window * self._MAX_PIPELINE_MULT, raw_cap)
        inflight = set()
        inflight_offs = {}
        cur = first_off
        ok_count = 0
        flood_count = 0
        pipe_timeouts = 0
        bot_down = False

        async def _write(roff: int, chunk: bytes):
            if roff == first_off and roff + csz >= end:
                piece = chunk[first_trim : last_byte - roff + 1]
                await _hyper_pwrite(fd, piece, start)
            elif roff == first_off:
                piece = chunk[first_trim:]
                await _hyper_pwrite(fd, piece, start)
            elif roff + csz > end:
                piece = chunk[: end - roff]
                await _hyper_pwrite(fd, piece, roff)
            else:
                piece = chunk
                await _hyper_pwrite(fd, piece, roff)
            self._processed += len(piece)
            await self._emit_progress()

        async def _req(off: int):
            nonlocal window, ok_count, flood_count, pipe_timeouts, bot_down, cur_dc, loc
            if bot_down or self._is_cancelled():
                return off, b""
            for attempt in range(2):
                try:
                    cdn = self._cdn_info.get(idx)
                    if cdn is not None:
                        cbytes = await _tg_pull_cdn(client, cdn, off, csz, timeout_sec=20.0)
                        if cbytes is not None:
                            return off, cbytes
                        self._cdn_info.pop(idx, None)

                    res = await self._do_req(client, cur_dc, loc, off, csz, attempt=attempt)
                    if isinstance(res, tuple):
                        _, sig = res
                        if isinstance(sig, raw.types.upload.FileCdnRedirect):
                            self._cdn_info[idx] = sig
                            cbytes = await _tg_pull_cdn(client, sig, off, csz, timeout_sec=20.0)
                            if cbytes is not None:
                                return off, cbytes
                            self._cdn_info.pop(idx, None)
                            continue
                        if sig == -1:
                            new_fid = await self._fetch_ref(idx, force=True)
                            cur_dc = int(new_fid.dc_id)
                            loc = _hyper_file_location(new_fid)
                            continue
                        if sig == -2:
                            pipe_timeouts += 1
                            window = max(min_win, window - 1)
                            if pipe_timeouts >= 3:
                                bot_down = True
                                return off, b""
                            await asyncio.sleep(min(3, pipe_timeouts))
                            continue
                        cur_dc = int(sig)
                        continue
                    return off, res
                except (FloodWait, FloodPremiumWait) as fw:
                    flood_count += 1
                    val = int(getattr(fw, "value", 5) or 5)
                    if val > 10 or flood_count >= 3:
                        window = max(min_win, window - max(1, window // 4))
                        ok_count = 0
                        flood_count = 0
                        logger.warning(f"⏳ [HyperDL] FloodWait {val}s client={cname} win={window}")
                    await asyncio.sleep(val + 1)
                except asyncio.CancelledError:
                    raise
                except (ConnectionError, OSError, TimeoutError, asyncio.TimeoutError):
                    pipe_timeouts += 1
                    window = max(min_win, window - 1)
                    if pipe_timeouts >= 3:
                        bot_down = True
                        return off, b""
                    await asyncio.sleep(min(3, pipe_timeouts))
            return off, b""

        write_tasks = set()
        failed_offsets = set()
        max_writes = min(max(max_win, min_win), 8)

        def _reap_writes():
            for t in [t for t in write_tasks if t.done()]:
                write_tasks.discard(t)
                if not t.cancelled():
                    exc = t.exception()
                    if exc is not None:
                        raise exc

        async def _queue_write(roff: int, chunk: bytes):
            write_tasks.add(asyncio.create_task(_write(roff, chunk)))
            _reap_writes()
            while len(write_tasks) >= max_writes:
                await asyncio.wait(write_tasks, return_when=asyncio.FIRST_COMPLETED)
                _reap_writes()

        try:
            while cur <= last_byte or inflight:
                if self._is_cancelled():
                    raise StopTransmission()
                if bot_down:
                    while inflight:
                        done_set, inflight = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                        for f in done_set:
                            known = inflight_offs.pop(f, None)
                            try:
                                roff, chunk = f.result()
                                if not chunk:
                                    failed_offsets.add(roff)
                                    continue
                                await _queue_write(roff, chunk)
                            except (asyncio.CancelledError, StopTransmission):
                                raise
                            except Exception:
                                if known is not None:
                                    failed_offsets.add(known)
                    c = cur
                    while c <= last_byte:
                        failed_offsets.add(c)
                        c += csz
                    break

                while len(inflight) < window and cur <= last_byte:
                    if self._is_cancelled():
                        raise StopTransmission()
                    f = asyncio.ensure_future(_req(cur))
                    inflight_offs[f] = cur
                    inflight.add(f)
                    cur += csz

                if not inflight:
                    break
                done_set, inflight = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                for f in done_set:
                    inflight_offs.pop(f, None)
                    roff, chunk = f.result()
                    if not chunk:
                        failed_offsets.add(roff)
                        continue
                    ok_count += 1
                    if ok_count >= window:
                        window = min(window + 2, max_win)
                        ok_count = 0
                    await _queue_write(roff, chunk)
            if write_tasks:
                await asyncio.gather(*write_tasks)
                write_tasks.clear()
        finally:
            if inflight:
                for f in inflight:
                    if not f.done():
                        f.cancel()
                await asyncio.gather(*inflight, return_exceptions=True)
                inflight.clear()
                inflight_offs.clear()
            if write_tasks:
                await asyncio.gather(*write_tasks, return_exceptions=True)
                write_tasks.clear()

        return failed_offsets

    async def _part(self, start: int, end: int, final_path: str, ci: int, fid: FileId):
        fd = await asyncio.to_thread(os.open, final_path, os.O_WRONLY)
        try:
            return await self._pipeline_fetch(ci, start, end, fid, self.chunk_size, fd)
        except Exception as e:
            first_off = start - (start % self.chunk_size)
            e.failed_offsets = set(range(first_off, end, self.chunk_size))
            raise
        finally:
            await asyncio.to_thread(os.close, fd)

    async def run(self, final_path: str) -> str:
        final_path = os.path.abspath(final_path)
        os.makedirs(os.path.dirname(final_path) or ".", exist_ok=True)

        async with _hyper_load_lock():
            keys = sorted(
                self.clients.keys(),
                key=lambda k: (_HYPER_WORK_LOADS.get(id(self.clients[k]), 0), 0 if k > 0 else 1, k),
            )
            picked = keys[: max(1, min(self.num_parts, len(keys)))]
            for k in picked:
                cid = id(self.clients[k])
                _HYPER_WORK_LOADS[cid] = _HYPER_WORK_LOADS.get(cid, 0) + 1

        try:
            n_use = len(picked)
            n_parts = min(n_use, max(1, self.file_size // _HYPER_MB)) if self.file_size >= _HYPER_MB else 1
            psz = self.file_size // n_parts
            ranges = [
                (i * psz, self.file_size if i == n_parts - 1 else (i + 1) * psz)
                for i in range(n_parts)
            ]
            assigns = [picked[i % n_use] for i in range(n_parts)]
            unique_ci = list(dict.fromkeys(assigns))

            fids = await asyncio.gather(*(self._fetch_ref(ci) for ci in unique_ci))
            fid_map = dict(zip(unique_ci, fids))

            # Warm DC media sessions concurrently before launching pipelines
            first_dc = int(fid_map[unique_ci[0]].dc_id)
            await asyncio.gather(
                *(_tg_get_media_session(self.clients[ci], first_dc) for ci in unique_ci),
                return_exceptions=True,
            )

            # Pre-allocate full file size once (zero merge overhead)
            fd = await asyncio.to_thread(os.open, final_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                await asyncio.to_thread(os.ftruncate, fd, self.file_size)
            finally:
                await asyncio.to_thread(os.close, fd)

            tasks = [
                asyncio.create_task(self._part(s, e, final_path, assigns[i], fid_map[assigns[i]]))
                for i, (s, e) in enumerate(ranges)
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            all_failed = set()
            bad_bots = set()
            for i, r in enumerate(results):
                if isinstance(r, (asyncio.CancelledError, StopTransmission)):
                    raise r
                if isinstance(r, BaseException):
                    if "CANCELLED_BY_USER" in str(r):
                        raise r
                    bad_bots.add(assigns[i])
                    if hasattr(r, "failed_offsets") and r.failed_offsets:
                        all_failed.update(r.failed_offsets)
                    else:
                        s, e = ranges[i]
                        all_failed.update(range(s - (s % self.chunk_size), e, self.chunk_size))
                elif isinstance(r, set) and r:
                    all_failed.update(r)
                    bad_bots.add(assigns[i])

            # Offset-level self-healing retries across healthy clients
            retry_round = 0
            while all_failed and retry_round < self._MAX_RETRIES:
                if self._is_cancelled():
                    raise StopTransmission()
                retry_round += 1
                await asyncio.sleep(1.0)
                good = [k for k in picked if k not in bad_bots] or [picked[0]]
                good_cyc = cycle(good)
                buckets = {}
                for off in all_failed:
                    for i, (s, e) in enumerate(ranges):
                        if s <= off < e:
                            buckets.setdefault(i, []).append(off)
                            break
                    else:
                        buckets.setdefault(0, []).append(off)

                logger.warning(f"🔁 [HyperDL] Retry round {retry_round}: {len(all_failed)} offsets (bad={bad_bots})")
                rtasks = []
                for i, offs in sorted(buckets.items()):
                    b_idx = assigns[i] if assigns[i] not in bad_bots else next(good_cyc)
                    if b_idx not in fid_map:
                        fid_map[b_idx] = await self._fetch_ref(b_idx)
                    r_start = min(offs)
                    r_end = min(max(offs) + self.chunk_size, self.file_size)
                    rtasks.append((b_idx, offs, asyncio.create_task(self._part(r_start, r_end, final_path, b_idx, fid_map[b_idx]))))

                rres = await asyncio.gather(*(t for _, _, t in rtasks), return_exceptions=True)
                still_failed = set()
                for (b_idx, offs, _), res in zip(rtasks, rres):
                    if isinstance(res, (asyncio.CancelledError, StopTransmission)):
                        raise res
                    if isinstance(res, BaseException):
                        if "CANCELLED_BY_USER" in str(res):
                            raise res
                        bad_bots.add(b_idx)
                        still_failed |= getattr(res, "failed_offsets", set(offs))
                    elif isinstance(res, set) and res:
                        bad_bots.add(b_idx)
                        still_failed |= res
                all_failed = still_failed

            if all_failed:
                raise RuntimeError(f"HyperDL incomplete: {len(all_failed)} offsets failed after retries")

            await self._emit_progress(force=True)
            return final_path
        finally:
            async with _hyper_load_lock():
                for k in picked:
                    cid = id(self.clients[k])
                    cur = _HYPER_WORK_LOADS.get(cid, 1) - 1
                    if cur <= 0:
                        _HYPER_WORK_LOADS.pop(cid, None)
                    else:
                        _HYPER_WORK_LOADS[cid] = cur


class WzgramHyperDL:
    """
    Native wzgram 3.x parallel downloader:
      - Splits large files into 1 MiB-aligned byte ranges across all available Task Bots
        (or runs full native wzgram stream_media() on a single User/Bot client).
      - Each client runs wzgram's internal 5-socket x 3-worker pool + adaptive pacer + WarpCrypto.
      - Pre-allocates with os.ftruncate and writes via os.pwrite (zero merge step), with
        exact-byte mid-transfer bot failover and FileReference auto-refresh.
    """
    def __init__(self, clients_map: dict, chat_id: int, msg_id: int, file_size: int,
                 progress=None, progress_args=(), cancel_check=None, prefetched_msgs=None):
        self.clients = dict(clients_map)
        self.chat_id = int(chat_id)
        self.msg_id = int(msg_id)
        self.file_size = int(file_size)
        self._progress_cb = progress
        self._progress_args = tuple(progress_args or ())
        self._cancel_check = cancel_check
        self._cancel = asyncio.Event()
        self._processed = 0
        self._last_prog_ts = 0.0
        self._msg_cache = dict(prefetched_msgs or {})
        self._bad_clients = set()

    def _is_cancelled(self) -> bool:
        if self._cancel.is_set():
            return True
        if self._cancel_check and self._cancel_check():
            self._cancel.set()
            return True
        return False

    async def _emit_progress(self, force: bool = False):
        if not self._progress_cb:
            return
        now = time.monotonic()
        if not force and (now - self._last_prog_ts) < 0.35:
            return
        self._last_prog_ts = now
        cur = min(self._processed, self.file_size)
        if inspect.iscoroutinefunction(self._progress_cb):
            await self._progress_cb(cur, self.file_size, *self._progress_args)
        else:
            self._progress_cb(cur, self.file_size, *self._progress_args)

    async def _get_msg(self, idx: int, force: bool = False):
        if not force and idx in self._msg_cache:
            return self._msg_cache[idx]
        client = self.clients[idx]
        msg = await asyncio.wait_for(client.get_messages(self.chat_id, self.msg_id), timeout=20.0)
        if not msg or getattr(msg, "empty", False) or not _hyper_media_of(msg):
            raise ValueError(f"msg {self.msg_id} not accessible by client idx={idx}")
        self._msg_cache[idx] = msg
        return msg

    async def _download_part(self, start_chunk: int, end_chunk: int, final_path: str, initial_idx: int, pool_keys: list):
        part_start_byte = start_chunk * _HYPER_MB
        part_end_byte = min(self.file_size, end_chunk * _HYPER_MB)
        part_expected = max(0, part_end_byte - part_start_byte)
        if part_expected <= 0:
            return

        idle_timeout = max(30.0, float(os.environ.get("HYPER_IDLE_TIMEOUT", "120") or 120))
        fd = await asyncio.to_thread(os.open, final_path, os.O_WRONLY)
        try:
            written = 0
            cur_idx = initial_idx
            tried = set()
            ref_retries = 0
            transient_retries = 0
            force_ref = False

            while written < part_expected:
                if self._is_cancelled():
                    raise StopTransmission()
                sent_this_try = 0
                cur_byte = part_start_byte + written
                rem_bytes = part_expected - written
                c_offset = cur_byte // _HYPER_MB
                skip_head = cur_byte % _HYPER_MB
                c_limit = (skip_head + rem_bytes + _HYPER_MB - 1) // _HYPER_MB

                client = self.clients[cur_idx]
                cname = getattr(client, "name", f"c{cur_idx}")
                wz_map = globals().get("_TG_WZ_ACTIVE")
                wz_cid = id(client) if isinstance(wz_map, dict) else None
                if wz_cid is not None:
                    wz_map[wz_cid] = wz_map.get(wz_cid, 0) + 1
                try:
                    msg = await self._get_msg(cur_idx, force=force_ref)
                    force_ref = False
                    async with aclosing(client.stream_media(msg, offset=c_offset, limit=c_limit)) as stream:
                        while written < part_expected:
                            if self._is_cancelled():
                                raise StopTransmission()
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
                            need_now = part_expected - written
                            if len(chunk) > need_now:
                                chunk = chunk[:need_now]
                            if chunk:
                                await _hyper_pwrite(fd, chunk, part_start_byte + written)
                                clen = len(chunk)
                                written += clen
                                sent_this_try += clen
                                self._processed += clen
                                await self._emit_progress()
                    if written < part_expected:
                        raise IOError(f"Short wzgram stream on {cname}: {written}/{part_expected} bytes")
                except (asyncio.CancelledError, StopTransmission):
                    raise
                except (FileReferenceExpired, FileReferenceInvalid) as fe:
                    if sent_this_try >= _HYPER_MB:
                        ref_retries = 0
                    self._msg_cache.pop(cur_idx, None)
                    if ref_retries < 2:
                        ref_retries += 1
                        force_ref = True
                        continue
                    raise fe
                except (FloodWait, FloodPremiumWait) as fw:
                    if sent_this_try >= _HYPER_MB:
                        tried.clear()
                        transient_retries = 0
                    val = float(getattr(fw, "value", 5) or 5)
                    logger.warning(f"⏳ [HyperDL/WZGRAM] FloodWait {val:.0f}s client={cname}")
                    tried.add(cur_idx)
                    alts = [k for k in pool_keys if k not in tried and k not in self._bad_clients]
                    if alts:
                        cur_idx = alts[0]
                        force_ref = False
                        continue
                    if val <= 60.0 and transient_retries < 3:
                        transient_retries += 1
                        end_wait = time.monotonic() + val + 1.0
                        while time.monotonic() < end_wait:
                            if self._is_cancelled():
                                raise StopTransmission()
                            await asyncio.sleep(min(0.5, end_wait - time.monotonic()))
                        continue
                    raise
                except Exception as exc:
                    if "CANCELLED_BY_USER" in str(exc):
                        raise
                    if sent_this_try >= _HYPER_MB:
                        tried.clear()
                        transient_retries = 0
                    err_u = str(exc).upper()
                    if "FILE_REFERENCE" in err_u and ref_retries < 2:
                        ref_retries += 1
                        force_ref = True
                        self._msg_cache.pop(cur_idx, None)
                        continue
                    is_incomplete = bool(IncompleteDownload and isinstance(exc, IncompleteDownload))
                    is_conn_fn = globals().get("_is_tg_conn_error")
                    is_conn_err = bool(is_conn_fn(exc)) if callable(is_conn_fn) else isinstance(exc, (ConnectionError, TimeoutError, OSError))
                    is_transient = is_incomplete or is_conn_err or isinstance(exc, IOError)
                    logger.warning(f"⚠️ [HyperDL/WZGRAM] Part err on {cname}: {type(exc).__name__}: {exc}")
                    tried.add(cur_idx)
                    if not is_transient:
                        self._bad_clients.add(cur_idx)
                    alts = [k for k in pool_keys if k not in tried and k not in self._bad_clients] or [k for k in pool_keys if k not in tried]
                    if alts:
                        cur_idx = alts[0]
                        force_ref = False
                        continue
                    if is_transient and transient_retries < 3:
                        transient_retries += 1
                        reset_fn = globals().get("_reset_tg_client_session")
                        if is_conn_err and callable(reset_fn):
                            await reset_fn(client)
                        await asyncio.sleep(1.5 * transient_retries)
                        continue
                    raise
                finally:
                    if wz_cid is not None:
                        rel_fn = globals().get("_release_wz_slot")
                        if callable(rel_fn):
                            rel_fn(wz_cid)
                        else:
                            rem_w = wz_map.get(wz_cid, 1) - 1
                            if rem_w <= 0:
                                wz_map.pop(wz_cid, None)
                            else:
                                wz_map[wz_cid] = rem_w
        finally:
            await asyncio.to_thread(os.close, fd)

    async def run(self, final_path: str) -> str:
        final_path = os.path.abspath(final_path)
        os.makedirs(os.path.dirname(final_path) or ".", exist_ok=True)

        async with _hyper_load_lock():
            wz_map = globals().get("_TG_WZ_ACTIVE") or {}
            keys = sorted(
                self.clients.keys(),
                key=lambda k: (
                    _HYPER_WORK_LOADS.get(id(self.clients[k]), 0) + wz_map.get(id(self.clients[k]), 0),
                    _HYPER_WORK_LOADS.get(id(self.clients[k]), 0),
                    0 if k > 0 else 1,
                    k,
                ),
            )
            max_bots = max(1, int(os.environ.get("HYPER_THREADS", "0") or 4))
            picked = keys[: min(max_bots, len(keys))]
            for k in picked:
                cid = id(self.clients[k])
                _HYPER_WORK_LOADS[cid] = _HYPER_WORK_LOADS.get(cid, 0) + 1

        try:
            total_chunks = max(1, (self.file_size + _HYPER_MB - 1) // _HYPER_MB)
            n_parts = 1 if (len(picked) <= 1 or total_chunks < 4) else min(len(picked), total_chunks // 2)
            base_c, extra_c = divmod(total_chunks, n_parts)
            chunk_ranges = []
            cur_c = 0
            for i in range(n_parts):
                cnt = base_c + (1 if i < extra_c else 0)
                chunk_ranges.append((cur_c, cur_c + cnt))
                cur_c += cnt

            fd = await asyncio.to_thread(os.open, final_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                await asyncio.to_thread(os.ftruncate, fd, self.file_size)
            finally:
                await asyncio.to_thread(os.close, fd)

            tasks = [
                asyncio.create_task(self._download_part(sc, ec, final_path, picked[i % len(picked)], picked))
                for i, (sc, ec) in enumerate(chunk_ranges)
            ]
            try:
                await asyncio.gather(*tasks)
            except BaseException:
                for t in tasks:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise

            await self._emit_progress(force=True)
            return final_path
        finally:
            async with _hyper_load_lock():
                for k in picked:
                    cid = id(self.clients[k])
                    cur = _HYPER_WORK_LOADS.get(cid, 1) - 1
                    if cur <= 0:
                        _HYPER_WORK_LOADS.pop(cid, None)
                    else:
                        _HYPER_WORK_LOADS[cid] = cur


def _hyper_is_live_monitored(chat_id: int) -> bool:
    """Avoid temp-copying into chats with active Watchers or live Stremio/Music auto-scanners."""
    cid = int(chat_id)
    if cid in (globals().get("GLOBAL_WATCHER_SOURCES") or ()):
        return True
    v_cfg = (globals().get("VIDEO_STATE") or {}).get("config") or {}
    if v_cfg.get("enabled") and v_cfg.get("auto_scan_new") and cid in (globals().get("VIDEO_SOURCE_CHAT_IDS") or ()):
        return True
    m_cfg = (globals().get("MUSIC_STATE") or {}).get("config") or {}
    if m_cfg.get("enabled") and m_cfg.get("auto_scan_new") and cid in (globals().get("MUSIC_SOURCE_CHAT_IDS") or ()):
        return True
    return False


async def hyper_download_media(
    client,
    message,
    file_name: str,
    user_id: int = 0,
    dump_chat=None,
    dump_thread_id=None,
    progress=None,
    progress_args=(),
    cancel_check=None,
):
    """
    Drop-in replacement for client.download_media():
      1. Uses multi-bot HyperDL (USER_TASK_BOTS + fetcher) if bots can access the chat OR copy to dump_chat.
      2. On restricted/protected chats (copy blocked), runs pipelined HyperDL on `client` (User Session).
      3. Falls back safely to standard client.download_media() for tiny files (<1MB) or non-standard errors.
    """
    media = _hyper_media_of(message) if message is not None and not isinstance(message, str) else None
    file_size = int(getattr(media, "file_size", 0) or 0) if media is not None else 0

    if not _hyper_enabled() or media is None or file_size < _HYPER_MB or not getattr(message, "chat", None):
        return await _safe_download_media(
            client, message, file_name=str(file_name), progress=progress, progress_args=progress_args,
        )

    # Resolve target file path (handles both directory ending with '/' and explicit file path)
    target_path = str(file_name)
    if target_path.endswith(("/", "\\")) or os.path.isdir(target_path):
        fname = getattr(media, "file_name", None) or f"tg_{message.id}.bin"
        target_path = os.path.join(target_path, os.path.basename(fname))

    src_chat_id = int(message.chat.id)
    src_msg_id = int(message.id)
    dl_chat_id = src_chat_id
    dl_msg_id = src_msg_id
    temp_dump_msg = None
    temp_dump_chat = None

    # Build client pool: check if USER_TASK_BOTS can directly read source, else try 0-byte copy to dump_chat
    active_clients = {}
    task_bots = [b for b in USER_TASK_BOTS.get(user_id, []) if b is not None and getattr(b, "is_connected", False)] if user_id else []
    is_protected = bool(getattr(message, "has_protected_content", False) or getattr(message.chat, "has_protected_content", False))

    temp_dump_cleaner = None
    prefetched_msgs = {}
    if task_bots:
        direct_hits = []
        # Skip direct bot probe on DMs; check all non-denied bots concurrently
        if src_chat_id < 0:
            now_m = time.monotonic()

            async def _probe_src_bot(idx, b):
                if _HYPER_READ_DENY_CACHE.get((id(b), src_chat_id), 0.0) > now_m:
                    return None
                try:
                    m = await asyncio.wait_for(b.get_messages(src_chat_id, src_msg_id), timeout=15.0)
                    if m and not getattr(m, "empty", False) and _hyper_media_of(m):
                        return idx, b, m
                except Exception as exc:
                    if any(tok in str(exc).upper() for tok in _HYPER_DENY_TOKENS):
                        if len(_HYPER_READ_DENY_CACHE) > 512:
                            for dk in [dk for dk, exp in list(_HYPER_READ_DENY_CACHE.items()) if now_m >= exp]:
                                _HYPER_READ_DENY_CACHE.pop(dk, None)
                        _HYPER_READ_DENY_CACHE[(id(b), src_chat_id)] = now_m + _HYPER_ACCESS_TTL
                return None

            probe_res = await asyncio.gather(*(_probe_src_bot(i, b) for i, b in enumerate(task_bots, start=1)))
            direct_hits = [r for r in probe_res if r is not None]

        if direct_hits:
            for idx, b, m in direct_hits:
                active_clients[idx] = b
                prefetched_msgs[idx] = m
        elif not is_protected:
            # Prefer explicit HYPER_DUMP_CHAT if set, otherwise reuse the task's destination chat
            env_dump = (os.environ.get("HYPER_DUMP_CHAT") or "").strip()
            dchat_raw = env_dump or dump_chat
            dthread = None if env_dump else dump_thread_id
            if dchat_raw is not None and str(dchat_raw).strip():
                try:
                    raw_s = str(dchat_raw).strip()
                    if "/" in raw_s:
                        c_part, t_part = raw_s.split("/", 1)
                        dchat_id = int(c_part.strip())
                        dthread = int(t_part.strip()) if t_part.strip().isdigit() else dthread
                    else:
                        dchat_id = int(raw_s)

                    # Only temp-copy into a group/channel (dchat_id < 0) that isn't live-monitored
                    if dchat_id < 0 and dchat_id != src_chat_id and not _hyper_is_live_monitored(dchat_id):
                        w_checks = await asyncio.gather(*(_hyper_bot_can_write(b, dchat_id) for b in task_bots))
                        ready_bots = [b for b, ok in zip(task_bots, w_checks) if ok]
                        if ready_bots:
                            if "resolve_and_cache_peer" in globals():
                                try:
                                    await asyncio.wait_for(resolve_and_cache_peer(client, dchat_id), timeout=15.0)
                                except Exception:
                                    pass
                            copy_kw = {
                                "chat_id": dchat_id,
                                "from_chat_id": src_chat_id,
                                "message_id": src_msg_id,
                                "disable_notification": True,
                            }
                            if dthread:
                                copy_kw["message_thread_id"] = int(dthread)
                            copied = await asyncio.wait_for(client.copy_message(**copy_kw), timeout=20.0)
                            if copied and getattr(copied, "id", None):
                                temp_dump_msg = copied
                                temp_dump_chat = dchat_id
                                temp_dump_cleaner = ready_bots[0]

                                async def _probe_copy_bot(idx, b):
                                    try:
                                        m2 = await asyncio.wait_for(b.get_messages(dchat_id, copied.id), timeout=15.0)
                                        if m2 and not getattr(m2, "empty", False) and _hyper_media_of(m2):
                                            return idx, b, m2
                                    except Exception:
                                        pass
                                    return None

                                copy_res = await asyncio.gather(*(_probe_copy_bot(i, b) for i, b in enumerate(ready_bots, start=1)))
                                for item in copy_res:
                                    if item is not None:
                                        idx, b, m2 = item
                                        active_clients[idx] = b
                                        prefetched_msgs[idx] = m2
                                if active_clients:
                                    dl_chat_id = dchat_id
                                    dl_msg_id = int(copied.id)
                except Exception:
                    pass

    # Include primary fetcher (key -1) if no bots joined, or if it's a bot client (keeps User Session out when bots work)
    user_sess_ids = {id(c) for c in (globals().get("USER_CLIENTS") or {}).values() if c is not None}
    is_user_sess = (id(client) in user_sess_ids) or (getattr(getattr(client, "me", None), "is_bot", None) is False)
    if not active_clients or (dl_chat_id == src_chat_id and not is_user_sess):
        if all(c is not client for c in active_clients.values()):
            active_clients[-1] = client
            if dl_chat_id == src_chat_id:
                prefetched_msgs[-1] = message

    use_wz = (
        os.environ.get("HYPER_ENGINE", "wzgram").strip().lower() != "raw"
        and all(hasattr(c, "stream_media") for c in active_clients.values())
    )
    eng_tag = "HyperDL/WZGRAM" if use_wz else "HyperDL"
    mode_lbl = f"MULTI-BOT ({len(active_clients)} clients)" if len(active_clients) > 1 else "PIPELINED-SINGLE"
    logger.info(f"⚡ [{eng_tag}] {mode_lbl} | chat={dl_chat_id} msg=#{dl_msg_id} size={file_size / _HYPER_MB:.1f}MB")

    try:
        dl_cls = WzgramHyperDL if use_wz else DestinyHyperDL
        dl_kwargs = {
            "progress": progress,
            "progress_args": progress_args,
            "cancel_check": cancel_check,
        }
        if use_wz:
            dl_kwargs["prefetched_msgs"] = prefetched_msgs
        dl = dl_cls(active_clients, dl_chat_id, dl_msg_id, file_size, **dl_kwargs)
        return await dl.run(target_path)
    except (asyncio.CancelledError, StopTransmission):
        try:
            if os.path.exists(target_path):
                os.remove(target_path)
        except Exception:
            pass
        raise
    except Exception as exc:
        if "CANCELLED_BY_USER" in str(exc):
            try:
                if os.path.exists(target_path):
                    os.remove(target_path)
            except Exception:
                pass
            raise
        logger.warning(f"⚠️ [HyperDL] Failed ({exc}), falling back to Pyrogram download_media...")
        try:
            if os.path.exists(target_path):
                os.remove(target_path)
        except Exception:
            pass
        return await _safe_download_media(
            client, message, file_name=str(file_name), progress=progress, progress_args=progress_args,
        )
    finally:
        if temp_dump_msg and temp_dump_chat:
            try:
                await client.delete_messages(temp_dump_chat, temp_dump_msg.id)
            except Exception:
                if temp_dump_cleaner:
                    try:
                        await temp_dump_cleaner.delete_messages(temp_dump_chat, temp_dump_msg.id)
                    except Exception:
                        pass

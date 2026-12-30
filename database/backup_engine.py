# -*- coding: utf-8 -*-
"""
Per-user Automated Telegram Saved Messages Backup & Restore Engine.
Loaded via main.py _load_split_file() into the shared runtime namespace.
"""

import asyncio
import base64
import datetime
import gzip
import io
import json
import os
import tempfile
import time

_BACKUP_USER_LOCKS = {}
_BACKUP_LIVE_STATE = {}
_BACKUP_TAG = "#DestinyBackup"
_BACKUP_VALID_SCOPES = ("stremio", "music", "gdrive", "http_index", "watchers")


def get_user_backup_live_state(user_id: int) -> dict:
    st = _BACKUP_LIVE_STATE.get(int(user_id)) or {}
    return {
        "running": bool(st.get("running", False)),
        "phase": str(st.get("phase") or ""),
        "started_at": float(st.get("started_at") or 0.0),
        "error": str(st.get("error") or ""),
    }

def _backup_lock(user_id: int) -> asyncio.Lock:
    uid = int(user_id)
    lock = _BACKUP_USER_LOCKS.get(uid)
    if lock is None:
        lock = asyncio.Lock()
        _BACKUP_USER_LOCKS[uid] = lock
    return lock


def _backup_json_default(obj):
    if isinstance(obj, (bytes, bytearray)):
        return {"__b64__": base64.b64encode(bytes(obj)).decode("ascii")}
    if isinstance(obj, datetime.datetime):
        return {"__dt__": obj.isoformat()}
    return str(obj)


def _backup_json_hook(d: dict):
    if len(d) == 1:
        if "__b64__" in d:
            try:
                return base64.b64decode(d["__b64__"].encode("ascii"))
            except Exception:
                return b""
        if "__dt__" in d:
            try:
                return datetime.datetime.fromisoformat(d["__dt__"])
            except Exception:
                return d["__dt__"]
    return d


async def build_user_backup_file(user_id: int, scopes=None) -> tuple:
    """
    Streams selected per-user collections directly into a temp .json.gz file on disk
    (using local SQLite when synced, avoiding Atlas re-pulls and RAM spikes).
    Returns (tmp_path, summary_dict). Caller must remove tmp_path.
    """
    uid = int(user_id)
    req_scopes = [s for s in (scopes or _BACKUP_VALID_SCOPES) if s in _BACKUP_VALID_SCOPES]
    if not req_scopes:
        req_scopes = list(_BACKUP_VALID_SCOPES)

    now_dt = datetime.datetime.now()
    counts = {
        "video_items": 0,
        "video_subtitles": 0,
        "video_meta_cache": 0,
        "music_tracks": 0,
        "gdrive_accounts": 0,
        "http_index_sources": 0,
        "watchers": 0,
    }
    store = sqlite_cache.get(uid) if "sqlite_cache" in globals() else None

    v_cfg = await db.get_video_addon_config(user_id=uid) if "stremio" in req_scopes else None
    v_meta = await db.get_all_video_meta_cache(user_id=uid) if "stremio" in req_scopes else []
    m_cfg = await db.get_music_addon_config(user_id=uid) if "music" in req_scopes else None
    gd_cfg = await db.get_gdrive_addon_config(user_id=uid) if "gdrive" in req_scopes else None
    gd_accs = await db.get_all_gdrive_accounts(include_pickle=True, user_id=uid) if "gdrive" in req_scopes else []
    hi_cfg = await db.get_http_index_config(user_id=uid) if "http_index" in req_scopes else None

    watchers_list = []
    if "watchers" in req_scopes:
        cursor = await db.get_user_watchers(uid)
        async for w in cursor:
            watchers_list.append({k: v for k, v in w.items() if k != "_id"})

    use_sql_v = bool(store and store.get_meta("video_synced") == "1")
    use_sql_m = bool(store and store.get_meta("music_synced") == "1")

    fallback_v_items, fallback_v_subs, fallback_m_tracks = None, None, None
    _tok = set_tenant_uid(uid) if "set_tenant_uid" in globals() else None
    try:
        if "stremio" in req_scopes and not use_sql_v:
            fallback_v_items = await db.get_all_video_items(user_id=uid)
            fallback_v_subs = await db.get_all_video_subtitles(user_id=uid)
        if "music" in req_scopes and not use_sql_m:
            fallback_m_tracks = await db.get_all_music_tracks(user_id=uid)
    finally:
        if _tok is not None and "reset_tenant_uid" in globals():
            reset_tenant_uid(_tok)

    fd, tmp_path = tempfile.mkstemp(prefix=f"destiny_bk_{uid}_", suffix=".json.gz")
    os.close(fd)

    def _stream_gz_to_disk():
        def _dumps(o) -> bytes:
            return json.dumps(o, ensure_ascii=False, separators=(",", ":"), default=_backup_json_default).encode("utf-8")

        def _write_sql_array(gz, table: str) -> int:
            gz.write(b"[")
            n = 0
            for raw_j in store.iter_raw_json(table, batch_size=1000):
                if n:
                    gz.write(b",")
                gz.write(raw_j.encode("utf-8"))
                n += 1
            gz.write(b"]")
            return n

        def _write_doc_array(gz, docs: list) -> int:
            gz.write(b"[")
            n = 0
            for d in (docs or []):
                if n:
                    gz.write(b",")
                clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
                gz.write(_dumps(clean))
                n += 1
            gz.write(b"]")
            return n

        with gzip.open(tmp_path, "wb", compresslevel=3) as gz:
            head = (
                f'{{"schema_version":1,"user_id":{uid},'
                f'"created_at":{json.dumps(now_dt.isoformat())},'
                f'"created_ts":{time.time()},"scopes":{json.dumps(req_scopes)},"data":{{'
            ).encode("utf-8")
            gz.write(head)
            first_scope = True

            if "stremio" in req_scopes:
                if not first_scope:
                    gz.write(b",")
                first_scope = False
                gz.write(b'"stremio":{"config":')
                gz.write(_dumps(v_cfg or {}))
                gz.write(b',"video_items":')
                counts["video_items"] = _write_sql_array(gz, "video_items") if use_sql_v else _write_doc_array(gz, fallback_v_items)
                gz.write(b',"video_subtitles":')
                counts["video_subtitles"] = _write_sql_array(gz, "video_subtitles") if use_sql_v else _write_doc_array(gz, fallback_v_subs)
                gz.write(b',"video_meta_cache":')
                counts["video_meta_cache"] = _write_doc_array(gz, v_meta)
                gz.write(b"}")

            if "music" in req_scopes:
                if not first_scope:
                    gz.write(b",")
                first_scope = False
                gz.write(b'"music":{"config":')
                gz.write(_dumps(m_cfg or {}))
                gz.write(b',"music_tracks":')
                counts["music_tracks"] = _write_sql_array(gz, "music_tracks") if use_sql_m else _write_doc_array(gz, fallback_m_tracks)
                gz.write(b"}")

            if "gdrive" in req_scopes:
                if not first_scope:
                    gz.write(b",")
                first_scope = False
                gz.write(b'"gdrive":{"config":')
                gz.write(_dumps(gd_cfg or {}))
                gz.write(b',"accounts":')
                gz.write(_dumps(gd_accs))
                counts["gdrive_accounts"] = len(gd_accs)
                gz.write(b"}")

            if "http_index" in req_scopes:
                if not first_scope:
                    gz.write(b",")
                first_scope = False
                gz.write(b'"http_index":')
                gz.write(_dumps(hi_cfg or {}))
                counts["http_index_sources"] = len((hi_cfg or {}).get("sources") or [])

            if "watchers" in req_scopes:
                if not first_scope:
                    gz.write(b",")
                first_scope = False
                gz.write(b'"watchers":')
                gz.write(_dumps(watchers_list))
                counts["watchers"] = len(watchers_list)

            gz.write(b"}}")

    try:
        await asyncio.to_thread(_stream_gz_to_disk)
    except Exception:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise

    summary = {
        "counts": counts,
        "size_bytes": os.path.getsize(tmp_path),
        "created_at": now_dt.strftime("%Y-%m-%d %H:%M"),
        "filename": f"destiny-backup-{uid}-{now_dt.strftime('%Y%m%d-%H%M')}.json.gz",
    }
    return tmp_path, summary


async def build_user_backup_snapshot(user_id: int, scopes=None) -> tuple:
    tmp_path, summary = await build_user_backup_file(user_id, scopes=scopes)
    try:
        with open(tmp_path, "rb") as fh:
            return fh.read(), summary
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass

async def _pick_backup_transport(user_id: int, cfg: dict):
    """Returns (client, target_chat_id, target_label) preferring user Saved Messages."""
    uid = int(user_id)
    dest = str(cfg.get("destination") or "saved_messages").strip().lower()
    custom_chat = cfg.get("custom_chat_id")

    uclient = None
    if "ensure_user_client" in globals():
        try:
            uclient = await ensure_user_client(uid)
        except Exception:
            uclient = USER_CLIENTS.get(uid)
    else:
        uclient = USER_CLIENTS.get(uid)
    u_ready = bool(uclient and getattr(uclient, "is_connected", False))

    if dest == "saved_messages":
        if u_ready:
            return uclient, "me", "Saved Messages"
        return app, uid, "Bot DM (fallback)"
    if dest == "custom" and custom_chat:
        try:
            cid = int(custom_chat)
        except (TypeError, ValueError):
            cid = custom_chat
        if u_ready:
            return uclient, cid, str(cid)
        return app, cid, str(cid)
    return app, uid, "Bot DM"


async def run_user_backup_now(user_id: int, scopes=None, trigger: str = "manual") -> dict:
    """Streams a gzipped snapshot to disk and uploads it to the user's Saved Messages / destination."""
    uid = int(user_id)
    if not await db.has_permission(uid, "allow_auto_backup"):
        raise PermissionError("Auto-Backup is disabled for this account by Administrator.")

    async with _backup_lock(uid):
        _BACKUP_LIVE_STATE[uid] = {
            "running": True,
            "phase": "Streaming snapshot to disk...",
            "started_at": time.time(),
            "error": "",
        }
        tmp_path = None
        try:
            cfg = await db.get_user_backup_config(uid)
            use_scopes = scopes if scopes is not None else cfg.get("scopes")
            tmp_path, summary = await build_user_backup_file(uid, scopes=use_scopes)
            c = summary["counts"]
            origin = cfg.get("origin_label") or "DestinyPortal"
            _BACKUP_LIVE_STATE[uid]["phase"] = f"Uploading {summary['size_bytes'] / (1024 * 1024):.2f} MB to Telegram..."

            caption = (
                f"{_BACKUP_TAG}\n"
                f"📦 Destiny True Sync Snapshot ({trigger})\n"
                f"Movies/Videos: {c['video_items']} | Subs: {c['video_subtitles']} | Music: {c['music_tracks']}\n"
                f"GDrive: {c['gdrive_accounts']} | Mirrors: {c['http_index_sources']} | Watchers: {c['watchers']}\n"
                f"Origin: {origin}\n"
                f"Date: {summary['created_at']}\n"
                f"Restore: Portal → Storage & Backup → Restore from Telegram"
            )

            client, target_chat, target_label = await _pick_backup_transport(uid, cfg)
            sent = await client.send_document(
                chat_id=target_chat,
                document=tmp_path,
                file_name=summary["filename"],
                caption=caption,
            )

            msg_id = int(getattr(sent, "id", 0) or 0)
            msg_ids = list(cfg.get("backup_msg_ids") or [])
            if msg_id > 0:
                msg_ids.append({"msg_id": msg_id, "chat": str(target_chat), "ts": time.time()})

            keep_last = int(cfg.get("keep_last", 5) or 0)
            if keep_last > 0 and len(msg_ids) > keep_last:
                to_delete = msg_ids[:-keep_last]
                msg_ids = msg_ids[-keep_last:]
                for old in to_delete:
                    try:
                        old_chat = "me" if old.get("chat") == "me" else int(old.get("chat"))
                        await client.delete_messages(old_chat, int(old["msg_id"]))
                    except Exception:
                        pass

            await db.set_user_backup_config(uid, {
                "last_backup_at": time.time(),
                "last_backup_status": f"OK ({target_label}, {round(summary['size_bytes'] / 1024, 1)} KB)",
                "last_backup_size_bytes": summary["size_bytes"],
                "last_backup_msg_id": msg_id,
                "backup_msg_ids": msg_ids,
            })
            logger.info(
                f"💾 [Backup] User {uid} snapshot sent to {target_label} "
                f"({summary['filename']}, {summary['size_bytes'] / (1024 * 1024):.2f} MB)"
            )
            return {
                "status": "success",
                "filename": summary["filename"],
                "size_bytes": summary["size_bytes"],
                "destination": target_label,
                "msg_id": msg_id,
                "counts": c,
                "created_at": summary["created_at"],
            }
        except Exception as exc:
            _BACKUP_LIVE_STATE[uid] = {
                "running": False,
                "phase": "",
                "started_at": 0.0,
                "error": str(exc)[:200],
            }
            await db.set_user_backup_config(uid, {
                "last_backup_at": time.time(),
                "last_backup_status": f"Error: {str(exc)[:180]}",
            })
            raise
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
            if _BACKUP_LIVE_STATE.get(uid, {}).get("running"):
                _BACKUP_LIVE_STATE[uid] = {"running": False, "phase": "Done", "started_at": 0.0, "error": ""}


def start_user_backup_background(user_id: int, scopes=None, trigger: str = "manual") -> bool:
    """Starts a non-blocking backup task for the Web UI; returns False if one is already running."""
    uid = int(user_id)
    if _BACKUP_LIVE_STATE.get(uid, {}).get("running") or _backup_lock(uid).locked():
        return False
    _BACKUP_LIVE_STATE[uid] = {"running": True, "phase": "Starting backup...", "started_at": time.time(), "error": ""}

    async def _runner():
        try:
            await run_user_backup_now(uid, scopes=scopes, trigger=trigger)
        except Exception as exc:
            logger.warning(f"💾 [Backup] Manual background backup failed for user {uid}: {exc}")

    asyncio.create_task(_runner())
    return True

async def list_user_telegram_backups(user_id: int, limit: int = 15) -> list:
    """Scans the user's Saved Messages for #DestinyBackup .json.gz snapshots."""
    uid = int(user_id)
    uclient = await ensure_user_client(uid) if "ensure_user_client" in globals() else USER_CLIENTS.get(uid)
    if not uclient or not getattr(uclient, "is_connected", False):
        raise RuntimeError("Telegram User Session is required to scan Saved Messages for backups.")

    found = []
    async for m in uclient.search_messages("me", query=_BACKUP_TAG, limit=max(1, min(50, int(limit)))):
        doc = getattr(m, "document", None)
        if not doc:
            continue
        fname = str(getattr(doc, "file_name", "") or "")
        if not fname.endswith(".json.gz"):
            continue
        found.append({
            "msg_id": int(m.id),
            "filename": fname,
            "size_bytes": int(getattr(doc, "file_size", 0) or 0),
            "date": m.date.strftime("%Y-%m-%d %H:%M") if getattr(m, "date", None) else "",
            "caption": str(getattr(m, "caption", "") or ""),
        })
    return found


async def restore_user_backup_bytes(user_id: int, gz_bytes: bytes, scopes=None, clear_existing: bool = False) -> dict:
    """
    Restores a .json.gz snapshot directly into the user's active Multi-MongoDB pools
    (automatically overflowing into next shards if shard 1 hits buffer_mb).
    """
    uid = int(user_id)

    def _decompress_sync(raw_gz: bytes) -> dict:
        raw = gzip.decompress(raw_gz)
        return json.loads(raw.decode("utf-8"), object_hook=_backup_json_hook)

    snap = await asyncio.to_thread(_decompress_sync, gz_bytes)
    if not isinstance(snap, dict) or "data" not in snap:
        raise ValueError("Invalid Destiny backup snapshot file.")

    data = snap.get("data") or {}
    req_scopes = [s for s in (scopes or snap.get("scopes") or _BACKUP_VALID_SCOPES) if s in _BACKUP_VALID_SCOPES]
    restored = {}

    if "stremio" in req_scopes and isinstance(data.get("stremio"), dict):
        st = data["stremio"]
        if clear_existing:
            await db.clear_video_items(user_id=uid)
            await db.clear_video_subtitles(user_id=uid)
            await db.clear_video_meta_cache(user_id=uid)
        await db.ensure_video_indexes(user_id=uid)
        if isinstance(st.get("config"), dict) and st["config"]:
            await db.set_video_addon_config(st["config"], user_id=uid)
        v_items = st.get("video_items") or []
        v_subs = st.get("video_subtitles") or []
        v_meta = st.get("video_meta_cache") or []
        if v_items:
            await db.bulk_upsert_video_items(v_items, user_id=uid, sync_sqlite=False)
        if v_subs:
            await db.bulk_upsert_video_subtitles(v_subs, user_id=uid, sync_sqlite=False)
        if v_meta:
            await db.bulk_upsert_video_meta_cache(v_meta, user_id=uid)
        restored["stremio"] = {"videos": len(v_items), "subtitles": len(v_subs), "meta_cache": len(v_meta)}

    if "music" in req_scopes and isinstance(data.get("music"), dict):
        mu = data["music"]
        if clear_existing:
            await db.clear_music_tracks(user_id=uid)
        await db.ensure_music_indexes(user_id=uid)
        if isinstance(mu.get("config"), dict) and mu["config"]:
            await db.set_music_addon_config(mu["config"], user_id=uid)
        m_tracks = mu.get("music_tracks") or []
        if m_tracks:
            await db.bulk_upsert_music_tracks(m_tracks, user_id=uid, sync_sqlite=False)
        restored["music"] = {"tracks": len(m_tracks)}

    if "gdrive" in req_scopes and isinstance(data.get("gdrive"), dict):
        gd = data["gdrive"]
        await db.ensure_gdrive_indexes(user_id=uid)
        if isinstance(gd.get("config"), dict) and gd["config"]:
            await db.set_gdrive_addon_config(gd["config"], user_id=uid)
        accs = gd.get("accounts") or []
        for acc in accs:
            if isinstance(acc, dict):
                await db.add_gdrive_account(acc, user_id=uid)
        restored["gdrive"] = {"accounts": len(accs)}

    if "http_index" in req_scopes and isinstance(data.get("http_index"), dict):
        await db.set_http_index_config(data["http_index"], user_id=uid)
        restored["http_index"] = {"sources": len(data["http_index"].get("sources") or [])}

    if "watchers" in req_scopes and isinstance(data.get("watchers"), list):
        if clear_existing:
            await db.db.watchers.delete_many({"user_id": uid})
        w_count = 0
        for w in data["watchers"]:
            if not isinstance(w, dict) or not w.get("source_id") or not w.get("dest_id"):
                continue
            await db.add_watcher(
                user_id=uid,
                source_id=w["source_id"],
                dest_id=w["dest_id"],
                source_thread=w.get("source_thread"),
                dest_thread=w.get("dest_thread"),
                delay=w.get("delay", 3),
                is_restricted=w.get("is_restricted", False),
                source_title=w.get("source_title"),
                dest_title=w.get("dest_title"),
                allowed_types=w.get("allowed_types"),
                include_keywords=w.get("include_keywords"),
                exclude_keywords=w.get("exclude_keywords"),
                cleanup_keywords=w.get("cleanup_keywords"),
                thumb_file_id=w.get("thumb_file_id"),
                thumb_b64=w.get("thumb_b64"),
                last_msg_id=int(w.get("last_msg_id", 0) or 0),
            )
            GLOBAL_WATCHER_SOURCES.add(int(w["source_id"]))
            w_count += 1
        restored["watchers"] = {"count": w_count}

    snap_date = snap.get("created_at", "")
    del snap, data
    import gc as _bk_gc
    _bk_gc.collect()

    # Reload ONLY the scopes that were actually restored
    if "stremio" in req_scopes and callable(globals().get("reload_user_video_state")):
        try:
            await reload_user_video_state(uid)
        except Exception as exc:
            logger.warning(f"[Backup] Post-restore hook reload_user_video_state failed for {uid}: {exc}")
    elif "gdrive" in req_scopes and callable(globals().get("ensure_gdrive_tenant_loaded")):
        try:
            tok = set_tenant_uid(uid)
            try:
                GDRIVE_STATE["initialized"] = False
            finally:
                reset_tenant_uid(tok)
            await ensure_gdrive_tenant_loaded(uid)
        except Exception as exc:
            logger.warning(f"[Backup] Post-restore GDrive refresh failed for {uid}: {exc}")

    if "music" in req_scopes and callable(globals().get("reload_user_music_state")):
        try:
            await reload_user_music_state(uid)
        except Exception as exc:
            logger.warning(f"[Backup] Post-restore hook reload_user_music_state failed for {uid}: {exc}")

    if "http_index" in req_scopes and callable(globals().get("reload_user_http_index_state")):
        try:
            await reload_user_http_index_state(uid)
        except Exception as exc:
            logger.warning(f"[Backup] Post-restore hook reload_user_http_index_state failed for {uid}: {exc}")

    return {"status": "success", "restored": restored, "snapshot_date": snap_date}

async def restore_user_backup_from_telegram(user_id: int, msg_id: int = None, scopes=None, clear_existing: bool = False) -> dict:
    """Downloads a #DestinyBackup snapshot from the user's Saved Messages and restores it."""
    uid = int(user_id)
    uclient = await ensure_user_client(uid) if "ensure_user_client" in globals() else USER_CLIENTS.get(uid)
    if not uclient or not getattr(uclient, "is_connected", False):
        raise RuntimeError("Telegram User Session is required to restore from Saved Messages.")

    if not msg_id:
        items = await list_user_telegram_backups(uid, limit=1)
        if not items:
            raise FileNotFoundError("No #DestinyBackup snapshot found in your Saved Messages.")
        msg_id = items[0]["msg_id"]

    msg = await uclient.get_messages("me", int(msg_id))
    if not msg or not getattr(msg, "document", None):
        raise FileNotFoundError(f"Backup message {msg_id} not found in Saved Messages.")

    buf = await uclient.download_media(msg, in_memory=True)
    if isinstance(buf, io.BytesIO):
        gz_bytes = buf.getvalue()
    elif isinstance(buf, (bytes, bytearray)):
        gz_bytes = bytes(buf)
    else:
        with open(str(buf), "rb") as fh:
            gz_bytes = fh.read()
        try:
            os.remove(str(buf))
        except Exception:
            pass

    res = await restore_user_backup_bytes(uid, gz_bytes, scopes=scopes, clear_existing=clear_existing)
    res["msg_id"] = int(msg_id)
    return res


async def run_user_backup_scheduler():
    """Background loop checking every 60s for due per-user Saved Messages backups."""
    logger.info("💾 [Backup] Per-user Saved Messages Auto-Backup Scheduler started.")
    await asyncio.sleep(30)
    while True:
        try:
            configs = await db.get_all_enabled_backup_configs()
            now = time.time()
            for cfg in configs:
                uid = int(cfg["user_id"])
                interval_sec = max(1800.0, float(cfg.get("interval_hours", 4.0)) * 3600.0)
                last_at = float(cfg.get("last_backup_at", 0.0) or 0.0)
                if (now - last_at) < interval_sec:
                    continue
                if not await db.is_user_approved(uid) or not await db.has_permission(uid, "allow_auto_backup"):
                    continue
                try:
                    await run_user_backup_now(uid, trigger="auto")
                except Exception as exc:
                    logger.warning(f"💾 [Backup] Auto-backup failed for user {uid}: {exc}")
                    await db.set_user_backup_config(uid, {
                        "last_backup_at": time.time(),
                        "last_backup_status": f"Error: {str(exc)[:180]}",
                    })
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(f"💾 [Backup] Scheduler loop error: {exc}")
        await asyncio.sleep(60)


async def run_storage_keepalive_loop():
    """Pings all user MongoDB shards every 6 hours so read-only Atlas M0 shards never auto-pause."""
    await asyncio.sleep(120)
    while True:
        try:
            if "user_storage" in globals() and user_storage is not None:
                await user_storage.keepalive_all()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug(f"[MultiMongo] Keepalive warning: {exc}")
        await asyncio.sleep(21600)

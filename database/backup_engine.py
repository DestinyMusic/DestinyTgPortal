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
import time

_BACKUP_USER_LOCKS = {}
_BACKUP_TAG = "#DestinyBackup"
_BACKUP_VALID_SCOPES = ("stremio", "music", "gdrive", "http_index", "watchers")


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


async def build_user_backup_snapshot(user_id: int, scopes=None) -> tuple:
    """
    Exports selected per-user collections from the user's Multi-MongoDB pools & Core DB
    into a gzipped JSON payload. Returns (gz_bytes, summary_dict).
    """
    uid = int(user_id)
    req_scopes = [s for s in (scopes or _BACKUP_VALID_SCOPES) if s in _BACKUP_VALID_SCOPES]
    if not req_scopes:
        req_scopes = list(_BACKUP_VALID_SCOPES)

    now_dt = datetime.datetime.now()
    payload = {
        "schema_version": 1,
        "user_id": uid,
        "created_at": now_dt.isoformat(),
        "created_ts": time.time(),
        "scopes": req_scopes,
        "data": {},
    }
    counts = {
        "video_items": 0,
        "video_subtitles": 0,
        "video_meta_cache": 0,
        "music_tracks": 0,
        "gdrive_accounts": 0,
        "http_index_sources": 0,
        "watchers": 0,
    }

    if "stremio" in req_scopes:
        v_cfg = await db.get_video_addon_config(user_id=uid)
        v_items = await db.get_all_video_items(user_id=uid)
        v_subs = await db.get_all_video_subtitles(user_id=uid)
        v_meta = await db.get_all_video_meta_cache(user_id=uid)
        payload["data"]["stremio"] = {
            "config": v_cfg,
            "video_items": v_items,
            "video_subtitles": v_subs,
            "video_meta_cache": v_meta,
        }
        counts["video_items"] = len(v_items)
        counts["video_subtitles"] = len(v_subs)
        counts["video_meta_cache"] = len(v_meta)

    if "music" in req_scopes:
        m_cfg = await db.get_music_addon_config(user_id=uid)
        m_tracks = await db.get_all_music_tracks(user_id=uid)
        payload["data"]["music"] = {
            "config": m_cfg,
            "music_tracks": m_tracks,
        }
        counts["music_tracks"] = len(m_tracks)

    if "gdrive" in req_scopes:
        gd_cfg = await db.get_gdrive_addon_config(user_id=uid)
        gd_accs = await db.get_all_gdrive_accounts(include_pickle=True, user_id=uid)
        payload["data"]["gdrive"] = {
            "config": gd_cfg,
            "accounts": gd_accs,
        }
        counts["gdrive_accounts"] = len(gd_accs)

    if "http_index" in req_scopes:
        hi_cfg = await db.get_http_index_config(user_id=uid)
        payload["data"]["http_index"] = hi_cfg
        counts["http_index_sources"] = len(hi_cfg.get("sources") or [])

    if "watchers" in req_scopes:
        watchers_list = []
        cursor = await db.get_user_watchers(uid)
        async for w in cursor:
            w_clean = {k: v for k, v in w.items() if k != "_id"}
            watchers_list.append(w_clean)
        payload["data"]["watchers"] = watchers_list
        counts["watchers"] = len(watchers_list)

    def _compress_sync(obj: dict) -> bytes:
        raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=_backup_json_default).encode("utf-8")
        return gzip.compress(raw, compresslevel=6)

    gz_bytes = await asyncio.to_thread(_compress_sync, payload)
    summary = {
        "counts": counts,
        "size_bytes": len(gz_bytes),
        "created_at": now_dt.strftime("%Y-%m-%d %H:%M"),
        "filename": f"destiny-backup-{uid}-{now_dt.strftime('%Y%m%d-%H%M')}.json.gz",
    }
    return gz_bytes, summary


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
    """Builds a gzipped snapshot and sends it to the user's Saved Messages / destination."""
    uid = int(user_id)
    if not await db.has_permission(uid, "allow_auto_backup"):
        raise PermissionError("Auto-Backup is disabled for this account by Administrator.")

    async with _backup_lock(uid):
        cfg = await db.get_user_backup_config(uid)
        use_scopes = scopes if scopes is not None else cfg.get("scopes")
        gz_bytes, summary = await build_user_backup_snapshot(uid, scopes=use_scopes)
        c = summary["counts"]
        origin = cfg.get("origin_label") or "DestinyPortal"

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
        bio = io.BytesIO(gz_bytes)
        bio.name = summary["filename"]

        sent = await client.send_document(
            chat_id=target_chat,
            document=bio,
            file_name=summary["filename"],
            caption=caption,
        )

        msg_id = int(getattr(sent, "id", 0) or 0)
        msg_ids = list(cfg.get("backup_msg_ids") or [])
        if msg_id > 0:
            msg_ids.append({"msg_id": msg_id, "chat": str(target_chat), "ts": time.time()})

        # Auto-prune older backup messages if keep_last > 0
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
            await db.bulk_upsert_video_items(v_items, user_id=uid)
        if v_subs:
            await db.bulk_upsert_video_subtitles(v_subs, user_id=uid)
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
            await db.bulk_upsert_music_tracks(m_tracks, user_id=uid)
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

    # Reload user's in-memory addon caches if Stage 3 hooks are mounted
    for hook_name in ("reload_user_video_state", "reload_user_music_state", "reload_user_http_index_state"):
        fn = globals().get(hook_name)
        if callable(fn):
            try:
                await fn(uid)
            except Exception as exc:
                logger.warning(f"[Backup] Post-restore hook {hook_name} failed for {uid}: {exc}")

    return {"status": "success", "restored": restored, "snapshot_date": snap.get("created_at", "")}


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

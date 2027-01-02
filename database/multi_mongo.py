# -*- coding: utf-8 -*-
"""
Per-user Multi-MongoDB auto-overflow pool manager.

- Encrypts user MongoDB URIs at rest (zero extra deps: SHA256-CTR + HMAC-SHA256).
- Routes new writes strictly to the active shard; locks a shard as 'full' (read-only)
  once (dataSize + indexSize) >= buffer_mb, then rolls over to the next shard automatically.
- Catches Atlas M0 hard quota errors (code 8000) and fails over transparently mid-write.
- Fans out reads, catalog loads, and deletes across all shards concurrently.
"""

import asyncio
import base64
import hashlib
import hmac
import logging
import os
import re
import secrets
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import motor.motor_asyncio
from pymongo import ReadPreference, ReplaceOne, UpdateOne
from pymongo.errors import BulkWriteError, OperationFailure

logger = logging.getLogger("MultiMongo")

DEFAULT_LIMIT_MB = 512.0
DEFAULT_BUFFER_MB = 440.0
STATS_CHECK_EVERY_WRITES = 200
STATS_TTL_SECONDS = 300


class AllShardsFullError(RuntimeError):
    """Raised when every configured MongoDB shard in a user's pool is full or offline."""


class NoUserDatabaseError(RuntimeError):
    """Raised when a non-admin user tries to index media without configuring their own MongoDB URI."""


# ------------------------------------------------------------------------------
# Stdlib Authenticated Encryption for Stored MongoDB URIs
# ------------------------------------------------------------------------------
def _derive_keys() -> Tuple[bytes, bytes]:
    master = (
        os.environ.get("DB_ENCRYPTION_KEY")
        or f"{os.environ.get('BOT_TOKEN', '')}|{os.environ.get('DB_URI', '')}|destiny-multi-mongo"
    ).encode("utf-8")
    enc_key = hashlib.sha256(b"enc:" + master).digest()
    mac_key = hashlib.sha256(b"mac:" + master).digest()
    return enc_key, mac_key


def _ctr_xor(key: bytes, nonce: bytes, data: bytes) -> bytes:
    out = bytearray(len(data))
    pos = 0
    counter = 0
    while pos < len(data):
        block = hmac.new(key, nonce + counter.to_bytes(4, "big"), hashlib.sha256).digest()
        n = min(len(block), len(data) - pos)
        for i in range(n):
            out[pos + i] = data[pos + i] ^ block[i]
        pos += n
        counter += 1
    return bytes(out)


def encrypt_mongo_uri(plain_uri: str) -> str:
    plain_uri = (plain_uri or "").strip()
    if not plain_uri or plain_uri.startswith("enc:v1:"):
        return plain_uri
    enc_key, mac_key = _derive_keys()
    nonce = secrets.token_bytes(16)
    ct = _ctr_xor(enc_key, nonce, plain_uri.encode("utf-8"))
    tag = hmac.new(mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
    return "enc:v1:" + base64.urlsafe_b64encode(nonce + tag + ct).decode("ascii")


def decrypt_mongo_uri(stored_uri: str) -> str:
    stored_uri = (stored_uri or "").strip()
    if not stored_uri.startswith("enc:v1:"):
        return stored_uri
    raw = base64.urlsafe_b64decode(stored_uri[7:].encode("ascii"))
    if len(raw) < 48:
        raise ValueError("Corrupted encrypted MongoDB URI.")
    nonce, tag, ct = raw[:16], raw[16:48], raw[48:]
    enc_key, mac_key = _derive_keys()
    expected = hmac.new(mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
    if not hmac.compare_digest(tag, expected):
        raise ValueError("MongoDB URI authentication failed (check DB_ENCRYPTION_KEY).")
    return _ctr_xor(enc_key, nonce, ct).decode("utf-8")


def mask_mongo_uri(uri: str) -> str:
    try:
        plain = decrypt_mongo_uri(uri) if uri.startswith("enc:v1:") else uri
        return re.sub(r"(mongodb(?:\+srv)?://[^:/@\s]+:)([^@\s]+)(@)", r"\1****\3", plain)
    except Exception:
        return "mongodb+srv://****@****"


def extract_db_name(uri: str, fallback: str) -> str:
    try:
        parts = urlsplit(uri)
        path_db = (parts.path or "").lstrip("/").split("/", 1)[0].strip()
        if path_db:
            return path_db
    except Exception:
        pass
    return fallback


def _is_quota_error(exc: Exception) -> bool:
    if isinstance(exc, OperationFailure):
        if exc.code == 8000:
            return True
        msg = str(exc).lower()
        return "space quota" in msg or "storage quota" in msg
    if isinstance(exc, BulkWriteError):
        details = getattr(exc, "details", None) or {}
        for err in details.get("writeErrors", []):
            if err.get("code") == 8000 or "space quota" in str(err.get("errmsg", "")).lower():
                return True
    return False


def _build_motor_client(uri: str, max_pool_size: int = None, timeout_ms: int = 25000):
    if max_pool_size is None:
        tier = os.environ.get("DESTINY_RAM_TIER", "").strip().lower()
        max_pool_size = 6 if tier == "low" else (12 if tier == "medium" else 20)
    kwargs: Dict[str, Any] = {
        "serverSelectionTimeoutMS": timeout_ms,
        "connectTimeoutMS": min(timeout_ms, 20000),
        "socketTimeoutMS": 90000,
        "maxIdleTimeMS": 60000,
        "retryWrites": True,
        "retryReads": True,
        "readPreference": "primaryPreferred",
        "maxPoolSize": max_pool_size,
        "compressors": ["zlib"],
    }
    low = uri.lower()
    if low.startswith("mongodb+srv://") or "tls=true" in low or "ssl=true" in low:
        try:
            import certifi
            kwargs["tlsCAFile"] = certifi.where()
        except ImportError:
            pass
    return motor.motor_asyncio.AsyncIOMotorClient(uri, **kwargs)


async def test_mongo_uri(uri: str, db_name: str = "") -> Dict[str, Any]:
    """Validates a MongoDB URI before saving and returns live Atlas usage stats."""
    uri = (uri or "").strip()
    if not uri.startswith(("mongodb://", "mongodb+srv://")):
        return {"ok": False, "error": "URI must start with mongodb:// or mongodb+srv://"}
    resolved_db = (db_name or "").strip() or extract_db_name(uri, "DestinyUserMedia")
    client = None
    try:
        client = _build_motor_client(uri, max_pool_size=2, timeout_ms=10000)
        db_obj = client[resolved_db]
        await db_obj.command("ping", read_preference=ReadPreference.PRIMARY_PREFERRED)
        stats = await db_obj.command("dbStats")
        data_b = int(stats.get("dataSize", 0))
        index_b = int(stats.get("indexSize", 0))
        used_mb = round((data_b + index_b) / (1024 * 1024), 2)
        return {
            "ok": True,
            "db_name": resolved_db,
            "used_mb": used_mb,
            "data_mb": round(data_b / (1024 * 1024), 2),
            "index_mb": round(index_b / (1024 * 1024), 2),
            "collections": int(stats.get("collections", 0)),
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)[:300]}
    finally:
        if client is not None:
            client.close()


# ------------------------------------------------------------------------------
# Single Shard Wrapper
# ------------------------------------------------------------------------------
class MongoShard:
    def __init__(self, spec: Dict[str, Any], default_db_name: str):
        self.shard_id: str = str(spec["shard_id"])
        self.label: str = str(spec.get("label") or self.shard_id)
        self.uri_enc: str = str(spec["uri_enc"])
        self.uri_plain: str = decrypt_mongo_uri(self.uri_enc)
        self.db_name: str = str(spec.get("db_name") or "").strip() or extract_db_name(self.uri_plain, default_db_name)
        self.limit_mb: float = float(spec.get("limit_mb") or DEFAULT_LIMIT_MB)
        self.buffer_mb: float = float(spec.get("buffer_mb") or DEFAULT_BUFFER_MB)
        self.status: str = str(spec.get("status") or "active")  # active | full | offline
        self.used_mb: float = float(spec.get("used_mb") or 0.0)
        self.last_stats_ts: float = float(spec.get("last_stats_ts") or 0.0)
        self.writes_since_check: int = 0
        self.last_error: str = ""

        self._client = _build_motor_client(self.uri_plain)
        self.db = self._client[self.db_name]

    @property
    def is_writable(self) -> bool:
        return self.status == "active" and self.used_mb < self.buffer_mb

    async def refresh_stats(self) -> float:
        try:
            stats = await self.db.command("dbStats")
            used_bytes = int(stats.get("dataSize", 0)) + int(stats.get("indexSize", 0))
            self.used_mb = round(used_bytes / (1024 * 1024), 2)
            self.last_stats_ts = time.time()
            self.writes_since_check = 0
            self.last_error = ""
            if self.used_mb >= self.buffer_mb:
                self.status = "full"
            elif self.status == "offline":
                self.status = "active"
            return self.used_mb
        except Exception as exc:
            self.last_error = str(exc)[:200]
            self.status = "offline"
            logger.warning(f"[MultiMongo] Shard '{self.label}' stats failed: {exc}")
            return self.used_mb

    async def ping(self) -> bool:
        try:
            await self.db.command("ping", read_preference=ReadPreference.PRIMARY_PREFERRED)
            if self.status == "offline":
                self.status = "full" if self.used_mb >= self.buffer_mb else "active"
            self.last_error = ""
            return True
        except Exception as exc:
            self.last_error = str(exc)[:200]
            self.status = "offline"
            return False

    def to_public_dict(self) -> Dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "label": self.label,
            "uri_masked": mask_mongo_uri(self.uri_enc),
            "db_name": self.db_name,
            "limit_mb": self.limit_mb,
            "buffer_mb": self.buffer_mb,
            "used_mb": self.used_mb,
            "pct": round(min(100.0, (self.used_mb / max(1.0, self.limit_mb)) * 100.0), 1),
            "status": self.status,
            "last_stats_ts": self.last_stats_ts,
            "last_error": self.last_error,
        }

    def close(self):
        try:
            self._client.close()
        except Exception:
            pass


# ------------------------------------------------------------------------------
# Multi-Shard Pool (Auto-Overflow + Parallel Fan-Out)
# ------------------------------------------------------------------------------
class MultiMongoPool:
    def __init__(
        self,
        user_id: int,
        pool_type: str,
        shard_specs: List[Dict[str, Any]],
        status_callback: Optional[Callable] = None,
    ):
        self.user_id = int(user_id)
        self.pool_type = str(pool_type)
        self._status_callback = status_callback
        self._rollover_lock = asyncio.Lock()
        default_db = f"destiny_{self.pool_type}_{self.user_id}"
        self.shards: List[MongoShard] = [MongoShard(s, default_db) for s in shard_specs]
        self._id_map: Dict[Tuple[str, str], str] = {}

    def _shard_by_id(self, shard_id: str) -> Optional[MongoShard]:
        for sh in self.shards:
            if sh.shard_id == shard_id:
                return sh
        return None

    async def _persist_shard_state(self, shard: MongoShard):
        if self._status_callback is not None:
            try:
                await self._status_callback(
                    self.user_id,
                    self.pool_type,
                    shard.shard_id,
                    {"status": shard.status, "used_mb": shard.used_mb, "last_stats_ts": shard.last_stats_ts},
                )
            except Exception as exc:
                logger.warning(f"[MultiMongo] Failed persisting shard state: {exc}")

    async def get_write_shard(self, force_check: bool = False) -> MongoShard:
        """Returns the first active shard under buffer_mb, rolling over automatically if full."""
        async with self._rollover_lock:
            now = time.time()
            for sh in self.shards:
                if sh.status == "full":
                    continue
                needs_check = (
                    force_check
                    or sh.last_stats_ts <= 0
                    or sh.writes_since_check >= STATS_CHECK_EVERY_WRITES
                    or (now - sh.last_stats_ts) >= STATS_TTL_SECONDS
                )
                if needs_check:
                    prev_status = sh.status
                    await sh.refresh_stats()
                    if sh.status != prev_status or sh.status == "full":
                        await self._persist_shard_state(sh)
                if sh.is_writable:
                    return sh
            raise AllShardsFullError(
                f"All {len(self.shards)} MongoDB shard(s) in user {self.user_id}'s '{self.pool_type}' pool are full or offline. "
                "Add another MongoDB URI in the Storage tab to resume indexing."
            )

    async def mark_shard_full(self, shard: MongoShard):
        async with self._rollover_lock:
            shard.status = "full"
            await shard.refresh_stats()
            shard.status = "full"
            await self._persist_shard_state(shard)
            logger.warning(
                f"[MultiMongo] Rolled over user={self.user_id} pool={self.pool_type}: "
                f"shard '{shard.label}' marked FULL ({shard.used_mb:.1f}/{shard.buffer_mb:.0f} MB)."
            )

    async def _find_all_paginated_shard(
        self, shard: MongoShard, col_name: str, id_field: str = "id", page_size: int = 4000, retries: int = 4
    ) -> List[dict]:
        col = shard.db[col_name]
        docs = []
        last_oid = None
        while True:
            query = {"_id": {"$gt": last_oid}} if last_oid is not None else {}
            batch = None
            for attempt in range(1, retries + 1):
                try:
                    cursor = col.find(query).sort("_id", 1).limit(page_size).batch_size(2000)
                    batch = await cursor.to_list(length=page_size)
                    break
                except Exception as exc:
                    if attempt == retries:
                        logger.warning(f"[MultiMongo] Read failed on shard '{shard.label}' ({col_name}): {exc}")
                        return docs
                    await asyncio.sleep(1.5 * attempt)
            if not batch:
                break
            last_oid = batch[-1]["_id"]
            track_map = len(self.shards) > 1
            for doc in batch:
                doc.pop("_id", None)
                if track_map and len(self._id_map) < 25000:
                    doc_id = doc.get(id_field)
                    if doc_id is not None:
                        self._id_map[(col_name, str(doc_id))] = shard.shard_id
                docs.append(doc)
            if len(batch) < page_size:
                break
            await asyncio.sleep(0)
        return docs

    async def find_all(self, col_name: str, id_field: str = "id", projection: Optional[dict] = None) -> List[dict]:
        """Fans out paginated reads across all shards in parallel and merges results."""
        if not self.shards:
            return []
        if projection is not None:
            async def _proj_read(sh: MongoShard):
                out = []
                async for doc in sh.db[col_name].find({}, projection):
                    doc.pop("_id", None)
                    did = doc.get(id_field)
                    if did is not None:
                        self._id_map[(col_name, str(did))] = sh.shard_id
                    out.append(doc)
                return out
            results = await asyncio.gather(*(_proj_read(sh) for sh in self.shards), return_exceptions=True)
        else:
            results = await asyncio.gather(
                *(self._find_all_paginated_shard(sh, col_name, id_field=id_field) for sh in self.shards),
                return_exceptions=True,
            )
        merged_by_id: Dict[str, dict] = {}
        unkeyed: List[dict] = []
        for res in results:
            if isinstance(res, list):
                for doc in res:
                    did = doc.get(id_field)
                    if did is not None:
                        merged_by_id[str(did)] = doc
                    else:
                        unkeyed.append(doc)
        return list(merged_by_id.values()) + unkeyed

    async def iter_all_batches(self, col_name: str, id_field: str = "id", page_size: int = 2000, retries: int = 4):
        """Streams documents shard-by-shard in bounded batches (zero full-catalog RAM spike)."""
        track_map = len(self.shards) > 1
        for sh in self.shards:
            col = sh.db[col_name]
            last_oid = None
            while True:
                query = {"_id": {"$gt": last_oid}} if last_oid is not None else {}
                batch = None
                for attempt in range(1, retries + 1):
                    try:
                        cursor = col.find(query).sort("_id", 1).limit(page_size).batch_size(page_size)
                        batch = await cursor.to_list(length=page_size)
                        break
                    except Exception as exc:
                        if attempt == retries:
                            logger.warning(f"[MultiMongo] Batch read failed on shard '{sh.label}' ({col_name}): {exc}")
                            raise
                        await asyncio.sleep(1.5 * attempt)
                if not batch:
                    break
                last_oid = batch[-1]["_id"]
                cleaned = []
                for doc in batch:
                    doc.pop("_id", None)
                    if track_map and len(self._id_map) < 25000:
                        did = doc.get(id_field)
                        if did is not None:
                            self._id_map[(col_name, str(did))] = sh.shard_id
                    cleaned.append(doc)
                yield cleaned
                if len(batch) < page_size:
                    break
                await asyncio.sleep(0)

    async def count_all(self, col_name: str) -> int:
        if not self.shards:
            return 0
        counts = await asyncio.gather(
            *(sh.db[col_name].count_documents({}) for sh in self.shards),
            return_exceptions=True,
        )
        return sum(int(c) for c in counts if isinstance(c, int))

    async def find_one(self, col_name: str, query: dict, projection: Optional[dict] = None) -> Optional[dict]:
        if not self.shards:
            return None
        results = await asyncio.gather(
            *(sh.db[col_name].find_one(query, projection) for sh in self.shards),
            return_exceptions=True,
        )
        for res in results:
            if isinstance(res, dict):
                return res
        return None

    async def upsert_doc(self, col_name: str, doc: dict, id_field: str = "id", replace: bool = False):
        """Updates existing doc on its home shard or inserts new doc on active shard with auto-rollover."""
        clean = {k: v for k, v in doc.items() if k != "_id"}
        doc_key = str(clean[id_field])

        existing_sid = self._id_map.get((col_name, doc_key))
        if existing_sid:
            home = self._shard_by_id(existing_sid)
            if home and home.status != "offline":
                try:
                    if replace:
                        await home.db[col_name].replace_one({id_field: doc_key}, clean, upsert=True)
                    else:
                        await home.db[col_name].update_one({id_field: doc_key}, {"$set": clean}, upsert=True)
                    home.writes_since_check += 1
                    return
                except Exception as exc:
                    if not _is_quota_error(exc):
                        raise
                    await self.mark_shard_full(home)
                    try:
                        await home.db[col_name].delete_one({id_field: doc_key})
                    except Exception:
                        pass

        for _ in range(max(1, len(self.shards))):
            target = await self.get_write_shard()
            try:
                if replace:
                    await target.db[col_name].replace_one({id_field: doc_key}, clean, upsert=True)
                else:
                    await target.db[col_name].update_one({id_field: doc_key}, {"$set": clean}, upsert=True)
                target.writes_since_check += 1
                if len(self.shards) > 1 and len(self._id_map) < 25000:
                    self._id_map[(col_name, doc_key)] = target.shard_id
                return
            except Exception as exc:
                if _is_quota_error(exc):
                    await self.mark_shard_full(target)
                    continue
                raise
        raise AllShardsFullError(f"All shards full while writing to {col_name}.")

    async def update_existing(self, col_name: str, query: dict, updates: dict) -> bool:
        """Updates matching document across whichever shard owns it."""
        if not self.shards or not updates:
            return False
        results = await asyncio.gather(
            *(sh.db[col_name].update_one(query, {"$set": updates}) for sh in self.shards),
            return_exceptions=True,
        )
        return any(getattr(r, "matched_count", 0) > 0 for r in results)

    async def bulk_upsert(self, col_name: str, docs: List[dict], id_field: str = "id", replace: bool = False):
        """Splits updates vs new inserts so full shards never receive new records."""
        if not docs:
            return
        by_existing_shard: Dict[str, List[dict]] = {}
        new_docs: List[dict] = []
        for raw in docs:
            if not isinstance(raw, dict) or raw.get(id_field) is None:
                continue
            clean = {k: v for k, v in raw.items() if k != "_id"}
            doc_key = str(clean[id_field])
            sid = self._id_map.get((col_name, doc_key))
            if sid:
                home = self._shard_by_id(sid)
                if home and home.is_writable:
                    by_existing_shard.setdefault(sid, []).append(clean)
                    continue
            new_docs.append(clean)

        def _make_ops(batch: List[dict]):
            if replace:
                return [ReplaceOne({id_field: str(d[id_field])}, d, upsert=True) for d in batch]
            return [UpdateOne({id_field: str(d[id_field])}, {"$set": d}, upsert=True) for d in batch]

        for sid, batch in by_existing_shard.items():
            sh = self._shard_by_id(sid)
            if not sh:
                new_docs.extend(batch)
                continue
            try:
                await sh.db[col_name].bulk_write(_make_ops(batch), ordered=False)
                sh.writes_since_check += len(batch)
            except Exception as exc:
                if _is_quota_error(exc):
                    await self.mark_shard_full(sh)
                    new_docs.extend(batch)
                else:
                    raise

        chunk_size = 250
        idx = 0
        while idx < len(new_docs):
            chunk = new_docs[idx:idx + chunk_size]
            written = False
            for _ in range(max(1, len(self.shards))):
                target = await self.get_write_shard()
                try:
                    await target.db[col_name].bulk_write(_make_ops(chunk), ordered=False)
                    target.writes_since_check += len(chunk)
                    if len(self.shards) > 1:
                        for d in chunk:
                            if len(self._id_map) >= 25000:
                                break
                            self._id_map[(col_name, str(d[id_field]))] = target.shard_id
                    written = True
                    break
                except Exception as exc:
                    if _is_quota_error(exc):
                        await self.mark_shard_full(target)
                        continue
                    raise
            if not written:
                raise AllShardsFullError(f"All shards full during bulk_upsert on {col_name}.")
            idx += chunk_size

    async def delete_many(self, col_name: str, query: dict) -> int:
        if not self.shards:
            return 0
        results = await asyncio.gather(
            *(sh.db[col_name].delete_many(query) for sh in self.shards),
            return_exceptions=True,
        )
        total = sum(int(getattr(r, "deleted_count", 0)) for r in results)
        if not query:
            for k in [k for k in self._id_map if k[0] == col_name]:
                self._id_map.pop(k, None)
        elif "id" in query:
            id_q = query["id"]
            if isinstance(id_q, dict) and "$in" in id_q:
                for did in id_q["$in"]:
                    self._id_map.pop((col_name, str(did)), None)
            elif isinstance(id_q, (str, int)):
                self._id_map.pop((col_name, str(id_q)), None)
        return total

    async def ensure_indexes(self, col_name: str, index_specs: List[Tuple[str, bool]]):
        for sh in self.shards:
            if sh.status == "offline":
                continue
            for field, unique in index_specs:
                try:
                    await sh.db[col_name].create_index(field, unique=unique, background=True)
                except Exception as exc:
                    logger.warning(f"[MultiMongo] Index '{field}' warning on '{sh.label}': {exc}")

    async def get_config_doc(self, doc_id: str) -> dict:
        doc = await self.find_one("config", {"_id": doc_id})
        if not doc:
            return {}
        doc.pop("_id", None)
        return doc

    async def set_config_doc(self, doc_id: str, cfg: dict):
        clean = {k: v for k, v in cfg.items() if k != "_id"}
        # Update existing config shard if one already holds it; otherwise write to active shard
        for sh in self.shards:
            if sh.status == "offline":
                continue
            try:
                res = await sh.db.config.replace_one({"_id": doc_id}, {"_id": doc_id, **clean}, upsert=False)
                if res.matched_count > 0:
                    return
            except Exception as exc:
                if _is_quota_error(exc):
                    await self.mark_shard_full(sh)
        target = await self.get_write_shard()
        await target.db.config.replace_one({"_id": doc_id}, {"_id": doc_id, **clean}, upsert=True)

    async def refresh_all_stats(self) -> List[Dict[str, Any]]:
        await asyncio.gather(*(sh.refresh_stats() for sh in self.shards), return_exceptions=True)
        for sh in self.shards:
            await self._persist_shard_state(sh)
        return [sh.to_public_dict() for sh in self.shards]

    async def ping_all(self):
        """Keeps read-only Atlas M0 shards awake so they never auto-pause after 30 days."""
        await asyncio.gather(*(sh.ping() for sh in self.shards), return_exceptions=True)

    def close(self):
        for sh in self.shards:
            sh.close()
        self.shards.clear()
        self._id_map.clear()


# ------------------------------------------------------------------------------
# Global Multi-Tenant Pool Registry
# ------------------------------------------------------------------------------
class UserStorageManager:
    def __init__(self, core_db):
        self.core_db = core_db
        self._pools: Dict[Tuple[int, str], MultiMongoPool] = {}
        self._cfg_cache: Dict[int, Tuple[float, Dict[str, Any]]] = {}
        self._lock = asyncio.Lock()

    async def _on_shard_state_change(self, user_id: int, pool_type: str, shard_id: str, updates: dict):
        await self.core_db.update_user_mongo_shard_state(user_id, pool_type, shard_id, updates)

    async def get_pool(self, user_id: int, pool_type: str) -> Optional[MultiMongoPool]:
        user_id = int(user_id)
        now = time.monotonic()
        cached = self._cfg_cache.get(user_id)
        if cached is not None and (now - cached[0]) < 120.0:
            cfg = cached[1]
        else:
            cfg = await self.core_db.get_user_storage_config(user_id)
            self._cfg_cache[user_id] = (now, cfg)
        eff_type = "shared" if cfg.get("shared_mode") and (cfg.get("pools") or {}).get("shared") else pool_type
        key = (user_id, eff_type)

        existing = self._pools.get(key)
        if existing is not None:
            return existing

        async with self._lock:
            existing = self._pools.get(key)
            if existing is not None:
                return existing
            specs = (cfg.get("pools") or {}).get(eff_type) or []
            if not specs:
                return None
            pool = MultiMongoPool(
                user_id=user_id,
                pool_type=eff_type,
                shard_specs=specs,
                status_callback=self._on_shard_state_change,
            )
            self._pools[key] = pool
            return pool

    async def invalidate_user(self, user_id: int, pool_type: Optional[str] = None):
        user_id = int(user_id)
        async with self._lock:
            self._cfg_cache.pop(user_id, None)
            for k in list(self._pools.keys()):
                if k[0] == user_id and (pool_type is None or k[1] == pool_type):
                    pool = self._pools.pop(k)
                    pool.close()

    async def keepalive_all(self):
        async with self._lock:
            pools = list(self._pools.values())
        await asyncio.gather(*(p.ping_all() for p in pools), return_exceptions=True)

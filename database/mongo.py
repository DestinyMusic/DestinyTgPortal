# ==============================================================================
# --- DATABASE ---
# ==============================================================================

from pymongo import ReadPreference
from database.multi_mongo import (
    AllShardsFullError,
    NoUserDatabaseError,
    UserStorageManager,
    encrypt_mongo_uri,
    decrypt_mongo_uri,
    mask_mongo_uri,
    test_mongo_uri,
)

_EMPTY_POOL = object()

class Database:
    def __init__(self, uri, database_name):
        uri = (uri or "").strip()
        database_name = (database_name or "DestinyTgPortal").strip() or "DestinyTgPortal"
        client_kwargs = {
            "serverSelectionTimeoutMS": 30000,
            "connectTimeoutMS": 25000,
            "socketTimeoutMS": 90000,
            "maxIdleTimeMS": 45000,
            "retryWrites": True,
            "retryReads": True,
            "readPreference": "primaryPreferred",
            "maxPoolSize": 8 if globals().get("DESTINY_RAM_TIER") == "low" else 15,
            "compressors": ["zlib"],
        }
        if uri.startswith("mongodb+srv://") or "tls=true" in uri.lower() or "ssl=true" in uri.lower():
            try:
                import certifi
                client_kwargs["tlsCAFile"] = certifi.where()
            except ImportError:
                pass

        self._client = motor.motor_asyncio.AsyncIOMotorClient(uri, **client_kwargs)
        self.db = self._client[database_name]
        self.col = self.db.users
        self._access_cache = None
        self._access_cache_time = 0
        self._perm_cache = {}
        self._storage = None

    def attach_storage_manager(self, manager: UserStorageManager):
        self._storage = manager

    async def _resolve_pool(self, user_id, pool_type: str, for_write: bool = False):
        """Returns MultiMongoPool for user, None for legacy Core DB fallback, or _EMPTY_POOL."""
        if user_id is None and "get_current_tenant_uid" in globals():
            user_id = get_current_tenant_uid()
        if user_id is None:
            return None
        uid = int(user_id)
        if self._storage is not None:
            pool = await self._storage.get_pool(uid, pool_type)
            if pool is not None and pool.shards:
                return pool
        perms = await self.get_user_permissions(uid)
        if perms.get("allow_core_db_fallback", False):
            return None
        if for_write:
            raise NoUserDatabaseError(
                f"No MongoDB database configured for '{pool_type}'. Add a MongoDB URI in Storage settings first."
            )
        return _EMPTY_POOL

    async def ensure_connected(self, retries=5, delay=3):
        """Waits for replica-set discovery/failover before startup queries run."""
        for attempt in range(1, retries + 1):
            try:
                await self.db.command("ping", read_preference=ReadPreference.PRIMARY_PREFERRED)
                return True
            except Exception as e:
                logger.warning(f"MongoDB not ready (attempt {attempt}/{retries}): {e}")
                if attempt < retries:
                    await asyncio.sleep(delay * attempt)
        return False

    def new_user(self, id, name):
        return dict(
            id = id,
            name = name,
            session = None,
            api_id = None,
            api_hash = None,
        )

    async def add_user(self, id, name):
        user = self.new_user(id, name)
        await self.col.update_one(
            {'id': int(id)},
            {'$setOnInsert': user},
            upsert=True
        )

    async def is_user_exist(self, id):
        user = await self.col.find_one({'id':int(id)})
        return bool(user)

    async def total_users_count(self):
        count = await self.col.count_documents({})
        return count

    async def get_all_users(self):
        cursor = self.col.find({})
        return cursor

    async def delete_user(self, user_id):
        await self.col.delete_many({'id': int(user_id)})

    async def set_session(self, id, session):
        await self.col.update_one({'id': int(id)}, {'$set': {'session': session}})

    async def get_session(self, id):
        user = await self.col.find_one({'id': int(id)})
        return user.get('session') if user else None

    async def set_api_id(self, id, api_id):
        await self.col.update_one({'id': int(id)}, {'$set': {'api_id': api_id}})

    async def get_api_id(self, id):
        user = await self.col.find_one({'id': int(id)})
        return user.get('api_id') if user else None

    async def set_api_hash(self, id, api_hash):
        await self.col.update_one({'id': int(id)}, {'$set': {'api_hash': api_hash}})

    async def get_api_hash(self, id):
        user = await self.col.find_one({'id': int(id)})
        return user.get('api_hash') if user else None

    async def total_session_users_count(self):
        count = await self.col.count_documents({"session": {"$ne": None}})
        return count

    async def get_monthly_bandwidth(self):
        """Tracks, persists, and auto-resets monthly bandwidth usage in MongoDB across server reboots."""
        current_month = datetime.datetime.now().strftime("%Y-%m")
        month_display = datetime.datetime.now().strftime("%B %Y")
        
        net = psutil.net_io_counters()
        cur_raw_rx = net.bytes_recv
        cur_raw_tx = net.bytes_sent
        
        doc = await self.db.config.find_one({"_id": "monthly_bandwidth"})
        
        if not doc or doc.get("month") != current_month:
            new_data = {
                "month": current_month,
                "rx_bytes": 0,
                "tx_bytes": 0,
                "last_raw_rx": cur_raw_rx,
                "last_raw_tx": cur_raw_tx
            }
            await self.db.config.update_one({"_id": "monthly_bandwidth"}, {"$set": new_data}, upsert=True)
            return 0, 0, 0, month_display
            
        last_raw_rx = doc.get("last_raw_rx", cur_raw_rx)
        last_raw_tx = doc.get("last_raw_tx", cur_raw_tx)
        
        delta_rx = cur_raw_rx if cur_raw_rx < last_raw_rx else (cur_raw_rx - last_raw_rx)
        delta_tx = cur_raw_tx if cur_raw_tx < last_raw_tx else (cur_raw_tx - last_raw_tx)
        
        rx_total = doc.get("rx_bytes", 0) + max(0, delta_rx)
        tx_total = doc.get("tx_bytes", 0) + max(0, delta_tx)
        
        await self.db.config.update_one(
            {"_id": "monthly_bandwidth"},
            {"$set": {
                "rx_bytes": rx_total,
                "tx_bytes": tx_total,
                "last_raw_rx": cur_raw_rx,
                "last_raw_tx": cur_raw_tx
            }}
        )
        return rx_total, tx_total, (rx_total + tx_total), month_display
        
    # --- WATCHER METHODS ---
    async def add_watcher(
        self,
        user_id,
        source_id,
        dest_id,
        source_thread=None,
        dest_thread=None,
        delay=3,
        is_restricted=False,
        source_title=None,
        dest_title=None,
        allowed_types=None,
        include_keywords=None,
        exclude_keywords=None,
        cleanup_keywords=None, # 🟢 NEW
        thumb_file_id=None,
        thumb_b64=None,
        dashboard_chat=None,
        dashboard_msg=None,
        last_msg_id=0
    ):
        if allowed_types is None:
            allowed_types = ["Video", "Document"]
        if include_keywords is None:
            include_keywords = []
        if exclude_keywords is None:
            exclude_keywords = []
        if cleanup_keywords is None:
            cleanup_keywords = [] # 🟢 NEW

        query = {
            "user_id": int(user_id),
            "source_id": int(source_id),
            "source_thread": int(source_thread) if source_thread is not None else None,
            "dest_id": int(dest_id),                                             # <-- ADDED
            "dest_thread": int(dest_thread) if dest_thread is not None else None # <-- ADDED
        }
        
        update_data = {
            "user_id": int(user_id),
            "source_id": int(source_id),
            "dest_id": int(dest_id),
            "source_thread": int(source_thread) if source_thread is not None else None,
            "dest_thread": int(dest_thread) if dest_thread is not None else None,
            "delay": int(delay),
            "is_restricted": bool(is_restricted),
            "source_title": source_title,
            "dest_title": dest_title,
            "allowed_types": allowed_types,
            "include_keywords": include_keywords,
            "exclude_keywords": exclude_keywords,
            "cleanup_keywords": cleanup_keywords, # 🟢 NEW
            "thumb_file_id": thumb_file_id,
            "thumb_b64": thumb_b64,
            "dashboard_chat": dashboard_chat,
            "dashboard_msg": dashboard_msg,
            "created_at": datetime.datetime.now()
        }

        # $setOnInsert ensures stats are created only on the first run and not reset on updates
        await self.db.watchers.update_one(
            query, 
            {
                "$set": update_data,
                "$setOnInsert": {
                    "stats": {"detected": 0, "success": 0, "skipped": 0, "failed": 0},
                    "last_msg_id": last_msg_id   # 🟢 SAVE THE STARTING ID
                }
            }, 
            upsert=True
        )

    async def get_user_watchers(self, user_id):
        return self.db.watchers.find({"user_id": int(user_id)})

    async def get_watchers_for_source(self, source_id, source_thread=None):
        query = {"source_id": int(source_id)}
        if source_thread is None:
            query["source_thread"] = None
        else:
            query["source_thread"] = int(source_thread)
        return self.db.watchers.find(query)

    async def get_all_watchers(self):
        return self.db.watchers.find({})

    async def remove_watcher(self, user_id, source_id, source_thread=None):
        query = {
            "user_id": int(user_id),
            "source_id": int(source_id)
        }

        if source_thread is None:
            result = await self.db.watchers.delete_many({
                "$or": [
                    {**query, "source_thread": None},
                    {**query, "source_thread": {"$exists": False}}
                ]
            })
        else:
            query["source_thread"] = int(source_thread)
            result = await self.db.watchers.delete_many(query)

        return result.deleted_count > 0

    # ==========================================
    # --- BATCH TASKS (AUTO-RESUME) METHODS ---
    # ==========================================
    async def add_active_task(self, task_uuid, user_id, link, dest_chat_id, dest_thread_id, dest_title, delay, is_restricted, allowed_types, source_title, current_msg_id, to_id, include_keywords=None, exclude_keywords=None, cleanup_keywords=None, thumb_file_id=None, thumb_b64=None):
        task_data = {
            "task_uuid": task_uuid, "user_id": user_id, "link": link,
            "dest_chat_id": dest_chat_id, "dest_thread_id": dest_thread_id,
            "dest_title": dest_title, "delay": delay, "is_restricted": is_restricted,
            "allowed_types": allowed_types, "source_title": source_title,
            "current_msg_id": current_msg_id, "to_id": to_id,
            "include_keywords": include_keywords or [],
            "exclude_keywords": exclude_keywords or [],
            "cleanup_keywords": cleanup_keywords or [], # 🟢 NEW
            "thumb_file_id": thumb_file_id,
            "thumb_b64": thumb_b64,
        }
        await self.db.active_tasks.update_one({"task_uuid": task_uuid}, {"$set": task_data}, upsert=True)

    async def update_task_progress(self, task_uuid, current_msg_id):
        await self.db.active_tasks.update_one({"task_uuid": task_uuid}, {"$set": {"current_msg_id": current_msg_id}})

    async def remove_active_task(self, task_uuid):
        await self.db.active_tasks.delete_one({"task_uuid": task_uuid})

    async def get_all_active_tasks(self):
        return self.db.active_tasks.find({})

    DEFAULT_USER_PERMISSIONS = {
        "suspended": False,
        "allow_dl": True,
        "allow_watch": True,
        "allow_stremio": True,
        "allow_music": True,
        "allow_gdrive": True,
        "allow_http_index": True,
        "allow_cloud_hosters": True,
        "allow_auto_backup": True,
        "allow_shared_workers": False,
        "allow_core_db_fallback": False,
        "max_concurrent_dl": 3,
        "max_watchers": 10,
        "max_db_shards": 10,
    }

    DEFAULT_BACKUP_CONFIG = {
        "enabled": False,
        "interval_hours": 4.0,
        "destination": "saved_messages",  # saved_messages | bot_dm | custom chat_id
        "custom_chat_id": None,
        "scopes": ["stremio", "music", "gdrive", "http_index", "watchers"],
        "keep_last": 5,
        "origin_label": "DestinyPortal",
        "last_backup_at": 0.0,
        "last_backup_status": "",
        "last_backup_size_bytes": 0,
        "last_backup_msg_id": 0,
        "backup_msg_ids": [],
    }

    def invalidate_access_cache(self):
        self._access_cache = None
        self._access_cache_time = 0
        self._perm_cache = {}

    async def get_access_control(self):
        now = time.time()
        if self._access_cache and (now - self._access_cache_time) < 60:
            return self._access_cache

        try:
            doc = await self.db.config.find_one({"_id": "access_control"}) or {}
        except Exception as e:
            logger.warning(f"⚠️ MongoDB access_control refresh failed ({e}); using fallback cache.")
            if self._access_cache:
                self._access_cache_time = now - 45
                return self._access_cache
            return (list(ADMINS), list(SUDOS), [], [])

        owner_id = self.primary_owner_id()
        revoked = [int(x) for x in doc.get("revoked_users", []) if int(x) != owner_id]
        revoked_set = set(revoked)
        approved = [int(x) for x in doc.get("approved_users", []) if int(x) not in revoked_set]
        dyn_admins = [int(x) for x in doc.get("dynamic_admins", []) if int(x) not in revoked_set]
        dyn_sudos = [int(x) for x in doc.get("dynamic_sudos", []) if int(x) not in revoked_set]

        # Only ADMINS[0] is the immutable Primary Owner.
        # ADMINS[1:] act as Secondary Admins and can be demoted or removed by the Owner.
        demoted_or_revoked = revoked_set | set(approved) | set(dyn_sudos)
        env_secondary_admins = [int(x) for x in ADMINS[1:] if int(x) not in demoted_or_revoked]

        effective_admins = list(dict.fromkeys(([owner_id] if owner_id else []) + env_secondary_admins + dyn_admins))
        eff_admin_set = set(effective_admins)
        env_sudos = [int(x) for x in SUDOS if int(x) not in (revoked_set | set(approved) | eff_admin_set)]
        effective_sudos = list(dict.fromkeys([x for x in (env_sudos + dyn_sudos) if x not in eff_admin_set]))

        self._access_cache = (effective_admins, effective_sudos, approved, revoked)
        self._access_cache_time = now
        return self._access_cache

    def primary_owner_id(self) -> int:
        return int(ADMINS[0]) if ADMINS else 0

    def is_owner(self, user_id) -> bool:
        """Only the first ID in ADMINS (ADMINS[0]) is the immutable Primary Owner."""
        owner_id = self.primary_owner_id()
        return bool(owner_id) and int(user_id) == owner_id

    async def is_user_admin(self, user_id) -> bool:
        """STRICT Admin check: Primary Owner + active Secondary Admins ONLY (excludes Sudo)."""
        user_id = int(user_id)
        if self.is_owner(user_id):
            return True
        effective_admins, _, _, _ = await self.get_access_control()
        return user_id in effective_admins

    async def is_user_sudo(self, user_id) -> bool:
        """Returns True for Sudo or Admin (used for non-destructive ops/status only)."""
        user_id = int(user_id)
        if self.is_owner(user_id):
            return True
        effective_admins, effective_sudos, _, _ = await self.get_access_control()
        return user_id in effective_admins or user_id in effective_sudos

    async def get_user_role(self, user_id) -> str:
        user_id = int(user_id)
        if self.is_owner(user_id):
            return "Owner"
        effective_admins, effective_sudos, approved, _ = await self.get_access_control()
        if user_id in effective_admins:
            return "Admin"
        if user_id in effective_sudos:
            return "Sudo"
        if user_id in approved:
            return "User"
        return "Guest"

    async def is_user_approved(self, user_id) -> bool:
        user_id = int(user_id)
        if self.is_owner(user_id):
            return True
        effective_admins, effective_sudos, approved, _ = await self.get_access_control()
        if user_id in effective_admins or user_id in effective_sudos or user_id in approved:
            perms = await self.get_user_permissions(user_id)
            return not bool(perms.get("suspended", False))
        return False

    async def add_approved_user(self, user_id, role="User"):
        user_id = int(user_id)
        if self.is_owner(user_id) and role != "Admin":
            raise PermissionError("Cannot demote the Primary Owner.")
        await self.db.config.update_one(
            {"_id": "access_control"},
            {"$pull": {
                "revoked_users": user_id,
                "approved_users": user_id,
                "dynamic_admins": user_id,
                "dynamic_sudos": user_id,
            }},
            upsert=True,
        )
        target_array = "approved_users"
        if role == "Admin":
            target_array = "dynamic_admins"
        elif role == "Sudo":
            target_array = "dynamic_sudos"
        await self.db.config.update_one(
            {"_id": "access_control"},
            {"$addToSet": {target_array: user_id}},
            upsert=True,
        )
        self.invalidate_access_cache()

    async def remove_user_access(self, user_id):
        user_id = int(user_id)
        if self.is_owner(user_id):
            raise PermissionError("Cannot revoke the Primary Owner.")
        await self.db.config.update_one(
            {"_id": "access_control"},
            {
                "$addToSet": {"revoked_users": user_id},
                "$pull": {
                    "approved_users": user_id,
                    "dynamic_admins": user_id,
                    "dynamic_sudos": user_id,
                },
            },
            upsert=True,
        )
        await self.col.update_one(
            {"id": user_id},
            {"$set": {"web_tokens": [], "web_token": "", "web_token_expiries": {}}},
        )
        if self._storage is not None:
            await self._storage.invalidate_user(user_id)
        self.invalidate_access_cache()

    # ==========================================
    # --- PER-USER RESTRICTIONS & QUOTAS ---
    # ==========================================
    async def get_user_permissions(self, user_id) -> dict:
        user_id = int(user_id)
        if self.is_owner(user_id):
            return {
                **self.DEFAULT_USER_PERMISSIONS,
                "suspended": False,
                "allow_shared_workers": True,
                "allow_core_db_fallback": True,
                "max_concurrent_dl": 999,
                "max_watchers": 999,
                "max_db_shards": 999,
            }
        hit = self._perm_cache.get(user_id)
        if hit and (time.time() - hit["ts"]) < 60:
            return dict(hit["perms"])

        doc = await self.db.user_permissions.find_one({"_id": user_id}) or {}
        if await self.is_user_admin(user_id):
            perms = {
                **self.DEFAULT_USER_PERMISSIONS,
                "suspended": False,
                "allow_shared_workers": True,
                "allow_core_db_fallback": False,
                "max_concurrent_dl": 999,
                "max_watchers": 999,
                "max_db_shards": 999,
            }
        else:
            perms = dict(self.DEFAULT_USER_PERMISSIONS)
        for k in perms:
            if k in doc:
                perms[k] = doc[k]
        self._perm_cache[user_id] = {"ts": time.time(), "perms": perms}
        return dict(perms)

    async def set_user_permissions(self, user_id, updates: dict) -> dict:
        user_id = int(user_id)
        if self.is_owner(user_id):
            raise PermissionError("Cannot restrict the Primary Owner.")
        allowed = {k: v for k, v in (updates or {}).items() if k in self.DEFAULT_USER_PERMISSIONS}
        if allowed:
            await self.db.user_permissions.update_one(
                {"_id": user_id},
                {"$set": allowed},
                upsert=True,
            )
            if allowed.get("suspended"):
                await self.col.update_one(
                    {"id": user_id},
                    {"$set": {"web_tokens": [], "web_token": "", "web_token_expiries": {}}},
                )
        self.invalidate_access_cache()
        return await self.get_user_permissions(user_id)

    async def has_permission(self, user_id, perm_key: str) -> bool:
        user_id = int(user_id)
        if self.is_owner(user_id):
            return True
        if not await self.is_user_approved(user_id):
            return False
        perms = await self.get_user_permissions(user_id)
        if perms.get("suspended"):
            return False
        return bool(perms.get(perm_key, False))

    # ==========================================
    # --- PER-USER ADDON SECRET TOKENS ---
    # ==========================================
    async def set_user_addon_token(self, user_id, kind: str, token: str):
        user_id = int(user_id)
        field = "stremio_token" if kind == "stremio" else "music_token"
        await self.db.user_addon_tokens.update_one(
            {"_id": user_id},
            {"$set": {field: str(token).strip(), "updated_at": time.time()}},
            upsert=True,
        )

    async def get_user_addon_tokens(self, user_id) -> dict:
        doc = await self.db.user_addon_tokens.find_one({"_id": int(user_id)}) or {}
        return {
            "stremio_token": str(doc.get("stremio_token") or ""),
            "music_token": str(doc.get("music_token") or ""),
        }

    async def resolve_user_by_addon_token(self, kind: str, token: str):
        field = "stremio_token" if kind == "stremio" else "music_token"
        doc = await self.db.user_addon_tokens.find_one({field: str(token).strip()})
        return int(doc["_id"]) if doc else None

    async def set_user_addon_auth_user(self, user_id, kind: str, username: str):
        user_id = int(user_id)
        field = "stremio_auth_user" if kind == "stremio" else "music_auth_user"
        clean = str(username or "").strip().lower()
        if clean:
            await self.db.user_addon_tokens.update_one(
                {"_id": user_id}, {"$set": {field: clean, "updated_at": time.time()}}, upsert=True
            )
        else:
            await self.db.user_addon_tokens.update_one({"_id": user_id}, {"$unset": {field: ""}})

    async def resolve_user_by_addon_auth_user(self, kind: str, username: str):
        field = "stremio_auth_user" if kind == "stremio" else "music_auth_user"
        clean = str(username or "").strip().lower()
        if not clean:
            return None
        doc = await self.db.user_addon_tokens.find_one({field: clean})
        return int(doc["_id"]) if doc else None

    async def get_all_tenant_boot_uids(self) -> list:
        primary = self.primary_owner_id()
        uids = {primary} if primary else set()
        async for doc in self.db.user_storage_pools.find({}, {"_id": 1}):
            uids.add(int(doc["_id"]))
        async for doc in self.db.user_addon_tokens.find({}, {"_id": 1}):
            uids.add(int(doc["_id"]))
        return sorted(uids)

    # ==========================================
    # --- PER-USER MULTI-MONGODB STORAGE POOLS ---
    # ==========================================
    async def get_user_storage_config(self, user_id) -> dict:
        user_id = int(user_id)
        doc = await self.db.user_storage_pools.find_one({"_id": user_id}) or {}
        pools = doc.get("pools") or {}
        return {
            "user_id": user_id,
            "shared_mode": bool(doc.get("shared_mode", False)),
            "pools": {
                "stremio": list(pools.get("stremio") or []),
                "music": list(pools.get("music") or []),
                "tasks": list(pools.get("tasks") or []),
                "shared": list(pools.get("shared") or []),
            },
        }

    async def get_all_user_storage_configs(self) -> list:
        out = []
        async for doc in self.db.user_storage_pools.find({}):
            out.append(doc)
        return out

    async def set_user_storage_shared_mode(self, user_id, shared_mode: bool):
        user_id = int(user_id)
        await self.db.user_storage_pools.update_one(
            {"_id": user_id},
            {"$set": {"shared_mode": bool(shared_mode)}},
            upsert=True,
        )
        if self._storage is not None:
            await self._storage.invalidate_user(user_id)
        if "sqlite_cache" in globals():
            st = sqlite_cache.get(user_id)
            st.set_meta("music_synced", "0")
            st.set_meta("video_synced", "0")

    async def add_user_mongo_shard(
        self,
        user_id,
        pool_type: str,
        uri_enc: str,
        db_name: str,
        label: str = "",
        limit_mb: float = 512.0,
        buffer_mb: float = 440.0,
        used_mb: float = 0.0,
    ) -> dict:
        import secrets as _sec
        user_id = int(user_id)
        if pool_type not in ("stremio", "music", "tasks", "shared"):
            raise ValueError("Invalid pool_type (must be stremio, music, tasks, or shared).")
        shard_id = _sec.token_hex(6)
        lim = max(64.0, float(limit_mb or 512.0))
        buf = max(32.0, min(float(buffer_mb or 440.0), lim - 10.0))
        shard = {
            "shard_id": shard_id,
            "label": (label or f"{pool_type.title()} DB {shard_id[:4]}").strip()[:60],
            "uri_enc": uri_enc,
            "db_name": (db_name or f"destiny_{pool_type}_{user_id}").strip(),
            "limit_mb": lim,
            "buffer_mb": buf,
            "used_mb": float(used_mb or 0.0),
            "status": "full" if float(used_mb or 0.0) >= buf else "active",
            "last_stats_ts": time.time(),
            "added_at": time.time(),
        }
        await self.db.user_storage_pools.update_one(
            {"_id": user_id},
            {"$push": {f"pools.{pool_type}": shard}},
            upsert=True,
        )
        if self._storage is not None:
            await self._storage.invalidate_user(user_id, pool_type)
        if "sqlite_cache" in globals():
            st = sqlite_cache.get(user_id)
            if pool_type in ("music", "shared"):
                st.set_meta("music_synced", "0")
            if pool_type in ("stremio", "shared"):
                st.set_meta("video_synced", "0")
        return shard

    async def remove_user_mongo_shard(self, user_id, pool_type: str, shard_id: str) -> bool:
        user_id = int(user_id)
        res = await self.db.user_storage_pools.update_one(
            {"_id": user_id},
            {"$pull": {f"pools.{pool_type}": {"shard_id": str(shard_id)}}},
        )
        if self._storage is not None:
            await self._storage.invalidate_user(user_id, pool_type)
        if "sqlite_cache" in globals():
            st = sqlite_cache.get(user_id)
            if pool_type in ("music", "shared"):
                st.set_meta("music_synced", "0")
            if pool_type in ("stremio", "shared"):
                st.set_meta("video_synced", "0")
        return res.modified_count > 0

    async def update_user_mongo_shard_state(self, user_id, pool_type: str, shard_id: str, updates: dict):
        user_id = int(user_id)
        set_fields = {f"pools.{pool_type}.$.{k}": v for k, v in (updates or {}).items()}
        if not set_fields:
            return
        await self.db.user_storage_pools.update_one(
            {"_id": user_id, f"pools.{pool_type}.shard_id": str(shard_id)},
            {"$set": set_fields},
        )

    # ==========================================
    # --- PER-USER SAVED MESSAGES AUTO-BACKUP ---
    # ==========================================
    async def get_user_backup_config(self, user_id) -> dict:
        user_id = int(user_id)
        doc = await self.db.user_backup_configs.find_one({"_id": user_id}) or {}
        cfg = dict(self.DEFAULT_BACKUP_CONFIG)
        for k in cfg:
            if k in doc:
                cfg[k] = doc[k]
        cfg["user_id"] = user_id
        return cfg

    async def set_user_backup_config(self, user_id, updates: dict) -> dict:
        user_id = int(user_id)
        clean = {}
        for k, v in (updates or {}).items():
            if k not in self.DEFAULT_BACKUP_CONFIG:
                continue
            if k == "interval_hours":
                clean[k] = max(0.5, min(720.0, float(v)))
            elif k == "keep_last":
                clean[k] = max(0, min(50, int(v)))
            elif k == "enabled":
                clean[k] = bool(v)
            elif k == "origin_label":
                clean[k] = str(v or "DestinyPortal").strip()[:48]
            else:
                clean[k] = v
        if clean:
            await self.db.user_backup_configs.update_one(
                {"_id": user_id},
                {"$set": clean},
                upsert=True,
            )
        return await self.get_user_backup_config(user_id)

    async def get_all_enabled_backup_configs(self) -> list:
        out = []
        async for doc in self.db.user_backup_configs.find({"enabled": True}):
            uid = int(doc["_id"])
            cfg = dict(self.DEFAULT_BACKUP_CONFIG)
            for k in cfg:
                if k in doc:
                    cfg[k] = doc[k]
            cfg["user_id"] = uid
            out.append(cfg)
        return out

    async def save_cookie_file(self, site_name: str, cookie_text: str):
        """Persists uploaded Netscape cookie content across server reboots."""
        await self.db.config.update_one(
            {"_id": "cookies_manager"},
            {"$set": {site_name: cookie_text}},
            upsert=True
        )

    async def get_all_cookies(self):
        """Fetches all stored cookie files from MongoDB."""
        doc = await self.db.config.find_one({"_id": "cookies_manager"})
        return doc if doc else {}

    async def delete_cookie_file(self, site_name: str):
        """Removes a cookie entry from MongoDB."""
        await self.db.config.update_one(
            {"_id": "cookies_manager"},
            {"$unset": {site_name: ""}}
        )

    async def get_app_branding(self):
        """Fetches saved custom app name and logo settings from MongoDB."""
        doc = await self.db.config.find_one({"_id": "app_branding"}) or {}
        return {
            "app_name": (doc.get("app_name") or "").strip(),
            "logo_style": (doc.get("logo_style") or "portal").strip().lower(),
            "logo_url": (doc.get("logo_url") or "").strip(),
        }

    async def set_app_branding(self, app_name="", logo_style="portal", logo_url=""):
        """Saves custom app name and logo settings to MongoDB."""
        await self.db.config.update_one(
            {"_id": "app_branding"},
            {
                "$set": {
                    "app_name": (app_name or "").strip()[:40],
                    "logo_style": (logo_style or "portal").strip().lower(),
                    "logo_url": (logo_url or "").strip(),
                }
            },
            upsert=True,
        )

    # --- MUSIC ADDON & CHECKPOINT PERSISTENCE (MULTI-TENANT + AUTO-OVERFLOW) ---
    async def get_music_addon_config(self, user_id=None):
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return {}
        if pool is not None:
            return await pool.get_config_doc("music_addon_config")
        doc = await self.db.config.find_one({"_id": "music_addon_config"}) or {}
        doc.pop("_id", None)
        return doc

    async def set_music_addon_config(self, cfg: dict, user_id=None):
        clean = {k: v for k, v in cfg.items() if k != "_id"}
        eff_uid = user_id if user_id is not None else (get_current_tenant_uid() if "get_current_tenant_uid" in globals() else None)
        pool = await self._resolve_pool(eff_uid, "music", for_write=True)
        if pool is not None:
            await pool.set_config_doc("music_addon_config", clean)
        else:
            await self.db.config.replace_one({"_id": "music_addon_config"}, {"_id": "music_addon_config", **clean}, upsert=True)
        if eff_uid is not None:
            tok = clean.get("url_secret") or clean.get("secret_token")
            if tok:
                await self.set_user_addon_token(eff_uid, "music", tok)
            await self.set_user_addon_auth_user(eff_uid, "music", clean.get("auth_username", ""))

    async def get_music_storage_stats(self, user_id=None) -> int:
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return 0
        if pool is not None:
            total = 0
            for sh in pool.shards:
                try:
                    st = await sh.db.command("collStats", "music_tracks")
                    total += int(st.get("size", 0)) + int(st.get("totalIndexSize", 0))
                except Exception:
                    pass
            return total
        try:
            st = await self.db.command("collStats", "music_tracks")
            return int(st.get("size", 0)) + int(st.get("totalIndexSize", 0))
        except Exception:
            return 0

    async def _find_all_paginated(self, collection, page_size=4000, retries=4):
        docs = []
        last_oid = None
        while True:
            query = {"_id": {"$gt": last_oid}} if last_oid is not None else {}
            batch = None
            for attempt in range(1, retries + 1):
                try:
                    cursor = (
                        collection.find(query)
                        .sort("_id", 1)
                        .limit(page_size)
                        .batch_size(2000)
                    )
                    batch = await cursor.to_list(length=page_size)
                    break
                except Exception as exc:
                    if attempt == retries:
                        raise
                    logger.warning(f"MongoDB read retry {attempt}/{retries} on {collection.name}: {exc}")
                    await asyncio.sleep(2 * attempt)
            if not batch:
                break
            last_oid = batch[-1]["_id"]
            for doc in batch:
                doc.pop("_id", None)
                docs.append(doc)
            if len(batch) < page_size:
                break
            await asyncio.sleep(0)
        return docs

    def _effective_uid(self, user_id=None):
        if user_id is not None:
            return int(user_id)
        if "get_current_tenant_uid" in globals():
            uid = get_current_tenant_uid()
            if uid is not None:
                return int(uid)
        return self.primary_owner_id() or None

    async def _iter_paginated_batches(self, collection, page_size=2000, retries=4):
        last_oid = None
        while True:
            query = {"_id": {"$gt": last_oid}} if last_oid is not None else {}
            batch = None
            for attempt in range(1, retries + 1):
                try:
                    cursor = collection.find(query).sort("_id", 1).limit(page_size).batch_size(page_size)
                    batch = await cursor.to_list(length=page_size)
                    break
                except Exception as exc:
                    if attempt == retries:
                        raise
                    logger.warning(f"MongoDB read retry {attempt}/{retries} on {collection.name}: {exc}")
                    await asyncio.sleep(2 * attempt)
            if not batch:
                break
            last_oid = batch[-1]["_id"]
            for doc in batch:
                doc.pop("_id", None)
            yield batch
            if len(batch) < page_size:
                break
            await asyncio.sleep(0)

    async def iter_music_tracks_batches(self, user_id=None, page_size=2000):
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            async for batch in pool.iter_all_batches("music_tracks", id_field="id", page_size=page_size):
                yield batch
            return
        async for batch in self._iter_paginated_batches(self.db.music_tracks, page_size=page_size):
            yield batch

    async def count_music_tracks(self, user_id=None) -> int:
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return 0
        if pool is not None:
            return await pool.count_all("music_tracks")
        return int(await self.db.music_tracks.count_documents({}))

    async def get_all_music_tracks(self, user_id=None):
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return []
        if pool is not None:
            return await pool.find_all("music_tracks", id_field="id")
        return await self._find_all_paginated(self.db.music_tracks)

    async def upsert_music_track(self, track: dict, user_id=None, sync_sqlite: bool = True):
        clean = {k: v for k, v in track.items() if k != "_id"}
        pool = await self._resolve_pool(user_id, "music", for_write=True)
        if pool is not None:
            await pool.upsert_doc("music_tracks", clean, id_field="id", replace=False)
        else:
            await self.db.music_tracks.update_one({"id": str(clean["id"])}, {"$set": clean}, upsert=True)
        eff_uid = self._effective_uid(user_id)
        if sync_sqlite and eff_uid and "sqlite_cache" in globals():
            sm_fn = globals().get("_music_source_maps")
            smaps = sm_fn() if callable(sm_fn) else None
            await asyncio.to_thread(sqlite_cache.get(eff_uid).upsert_music_tracks, [track], smaps)

    async def bulk_upsert_music_tracks(self, tracks: list, user_id=None, sync_sqlite: bool = True):
        if not tracks:
            return
        pool = await self._resolve_pool(user_id, "music", for_write=True)
        if pool is not None:
            await pool.bulk_upsert("music_tracks", tracks, id_field="id", replace=False)
        else:
            from pymongo import UpdateOne
            for i in range(0, len(tracks), 500):
                ops = [
                    UpdateOne({"id": str(t["id"])}, {"$set": {k: v for k, v in t.items() if k != "_id"}}, upsert=True)
                    for t in tracks[i:i + 500]
                ]
                if ops:
                    await self.db.music_tracks.bulk_write(ops, ordered=False)
                if len(tracks) > 500:
                    await asyncio.sleep(0)
        eff_uid = self._effective_uid(user_id)
        if sync_sqlite and eff_uid and "sqlite_cache" in globals():
            sm_fn = globals().get("_music_source_maps")
            smaps = sm_fn() if callable(sm_fn) else None
            await asyncio.to_thread(sqlite_cache.get(eff_uid).upsert_music_tracks, tracks, smaps)

    async def ensure_music_indexes(self, user_id=None):
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.ensure_indexes("music_tracks", [("id", True), ("source_key", False), ("tagged", False)])
            return
        try:
            await self.db.music_tracks.create_index("id", unique=True, background=True)
            await self.db.music_tracks.create_index("source_key", background=True)
            await self.db.music_tracks.create_index("tagged", background=True)
        except Exception as exc:
            logger.warning(f"[MusicAddon] Index creation warning: {exc}")

    async def delete_music_tracks(self, ids: list, user_id=None):
        if not ids:
            return
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return
        q = {"id": {"$in": [str(x) for x in ids]}}
        if pool is not None:
            await pool.delete_many("music_tracks", q)
        else:
            await self.db.music_tracks.delete_many(q)
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).delete_music_ids, ids)

    async def delete_music_tracks_by_source(self, source_key: str, user_id=None):
        if not source_key:
            return
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("music_tracks", {"source_key": str(source_key)})
        else:
            await self.db.music_tracks.delete_many({"source_key": str(source_key)})
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).delete_music_by_source, source_key)

    async def clear_music_tracks(self, user_id=None):
        pool = await self._resolve_pool(user_id, "music", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("music_tracks", {})
        else:
            await self.db.music_tracks.delete_many({})
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).clear_music)

    # --- VIDEO / STREMIO ADDON PERSISTENCE (MULTI-TENANT + AUTO-OVERFLOW) ---
    async def get_video_addon_config(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return {}
        if pool is not None:
            return await pool.get_config_doc("video_addon_config")
        doc = await self.db.config.find_one({"_id": "video_addon_config"}) or {}
        doc.pop("_id", None)
        return doc

    async def set_video_addon_config(self, cfg: dict, user_id=None):
        clean = {k: v for k, v in cfg.items() if k != "_id"}
        eff_uid = user_id if user_id is not None else (get_current_tenant_uid() if "get_current_tenant_uid" in globals() else None)
        pool = await self._resolve_pool(eff_uid, "stremio", for_write=True)
        if pool is not None:
            await pool.set_config_doc("video_addon_config", clean)
        else:
            await self.db.config.replace_one({"_id": "video_addon_config"}, {"_id": "video_addon_config", **clean}, upsert=True)
        if eff_uid is not None:
            tok = clean.get("url_secret") or clean.get("secret_token")
            if tok:
                await self.set_user_addon_token(eff_uid, "stremio", tok)
            await self.set_user_addon_auth_user(eff_uid, "stremio", clean.get("auth_username", ""))

    async def iter_video_items_batches(self, user_id=None, page_size=2000):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            async for batch in pool.iter_all_batches("video_items", id_field="id", page_size=page_size):
                yield batch
            return
        async for batch in self._iter_paginated_batches(self.db.video_items, page_size=page_size):
            yield batch

    async def iter_video_subtitles_batches(self, user_id=None, page_size=2000):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            async for batch in pool.iter_all_batches("video_subtitles", id_field="id", page_size=page_size):
                yield batch
            return
        async for batch in self._iter_paginated_batches(self.db.video_subtitles, page_size=page_size):
            yield batch

    async def count_video_items(self, user_id=None) -> int:
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return 0
        if pool is not None:
            return await pool.count_all("video_items")
        return int(await self.db.video_items.count_documents({}))

    async def get_all_video_items(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return []
        if pool is not None:
            return await pool.find_all("video_items", id_field="id")
        return await self._find_all_paginated(self.db.video_items)

    async def upsert_video_item(self, item: dict, user_id=None, sync_sqlite: bool = True):
        clean = {k: v for k, v in item.items() if k != "_id"}
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.upsert_doc("video_items", clean, id_field="id", replace=True)
        else:
            await self.db.video_items.replace_one({"id": str(clean["id"])}, clean, upsert=True)
        eff_uid = self._effective_uid(user_id)
        if sync_sqlite and eff_uid and "sqlite_cache" in globals():
            sm_fn = globals().get("_video_source_maps")
            smaps = sm_fn() if callable(sm_fn) else None
            await asyncio.to_thread(sqlite_cache.get(eff_uid).upsert_video_items, [clean], smaps)

    async def bulk_upsert_video_items(self, items: list, user_id=None, sync_sqlite: bool = True):
        if not items:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.bulk_upsert("video_items", items, id_field="id", replace=True)
        else:
            from pymongo import ReplaceOne
            for i in range(0, len(items), 500):
                ops = [
                    ReplaceOne({"id": str(it["id"])}, {k: v for k, v in it.items() if k != "_id"}, upsert=True)
                    for it in items[i:i + 500]
                ]
                if ops:
                    await self.db.video_items.bulk_write(ops, ordered=False)
                if len(items) > 500:
                    await asyncio.sleep(0)
        eff_uid = self._effective_uid(user_id)
        if sync_sqlite and eff_uid and "sqlite_cache" in globals():
            sm_fn = globals().get("_video_source_maps")
            smaps = sm_fn() if callable(sm_fn) else None
            await asyncio.to_thread(sqlite_cache.get(eff_uid).upsert_video_items, items, smaps)

    async def ensure_video_indexes(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.ensure_indexes("video_items", [("id", True), ("source_key", False), ("canonical_id", False)])
            await pool.ensure_indexes("video_meta_cache", [("key", True)])
            await pool.ensure_indexes("video_subtitles", [("id", True), ("canonical_id", False), ("source_key", False)])
            return
        try:
            await self.db.video_items.create_index("id", unique=True, background=True)
            await self.db.video_items.create_index("source_key", background=True)
            await self.db.video_items.create_index("canonical_id", background=True)
            await self.db.video_meta_cache.create_index("key", unique=True, background=True)
            await self.db.video_subtitles.create_index("id", unique=True, background=True)
            await self.db.video_subtitles.create_index("canonical_id", background=True)
            await self.db.video_subtitles.create_index("source_key", background=True)
        except Exception as exc:
            logger.warning(f"[VideoAddon] Index creation warning: {exc}")

    async def delete_video_items(self, ids: list, user_id=None):
        if not ids:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        q = {"id": {"$in": [str(x) for x in ids]}}
        if pool is not None:
            await pool.delete_many("video_items", q)
        else:
            await self.db.video_items.delete_many(q)
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).delete_video_ids, ids)

    async def delete_video_items_by_source(self, source_key: str, user_id=None):
        if not source_key:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("video_items", {"source_key": str(source_key)})
        else:
            await self.db.video_items.delete_many({"source_key": str(source_key)})
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).delete_video_items_by_source, source_key)

    async def clear_video_items(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("video_items", {})
        else:
            await self.db.video_items.delete_many({})
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).clear_video)

    async def get_video_meta_cache(self, key: str, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return None
        if pool is not None:
            doc = await pool.find_one("video_meta_cache", {"key": str(key)})
            return doc.get("meta") if doc else None
        doc = await self.db.video_meta_cache.find_one({"key": str(key)})
        return doc.get("meta") if doc else None

    async def set_video_meta_cache(self, key: str, meta: dict, user_id=None):
        doc = {"key": str(key), "meta": meta, "updated_at": int(time.time())}
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.upsert_doc("video_meta_cache", doc, id_field="key", replace=False)
            return
        await self.db.video_meta_cache.update_one({"key": str(key)}, {"$set": doc}, upsert=True)

    async def clear_video_meta_cache(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("video_meta_cache", {})
            return
        await self.db.video_meta_cache.delete_many({})

    async def get_all_video_meta_cache(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return []
        if pool is not None:
            return await pool.find_all("video_meta_cache", id_field="key")
        docs = []
        async for doc in self.db.video_meta_cache.find({}):
            doc.pop("_id", None)
            docs.append(doc)
        return docs

    async def bulk_upsert_video_meta_cache(self, docs: list, user_id=None):
        if not docs:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.bulk_upsert("video_meta_cache", docs, id_field="key", replace=False)
            return
        from pymongo import UpdateOne
        for i in range(0, len(docs), 500):
            ops = [
                UpdateOne({"key": str(d["key"])}, {"$set": {k: v for k, v in d.items() if k != "_id"}}, upsert=True)
                for d in docs[i:i + 500] if isinstance(d, dict) and d.get("key")
            ]
            if ops:
                await self.db.video_meta_cache.bulk_write(ops, ordered=False)
            if len(docs) > 500:
                await asyncio.sleep(0)

    async def get_all_video_subtitles(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return []
        if pool is not None:
            return await pool.find_all("video_subtitles", id_field="id")
        subs = []
        async for doc in self.db.video_subtitles.find({}):
            doc.pop("_id", None)
            subs.append(doc)
        return subs

    async def upsert_video_subtitle(self, sub: dict, user_id=None):
        clean = {k: v for k, v in sub.items() if k != "_id"}
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.upsert_doc("video_subtitles", clean, id_field="id", replace=False)
        else:
            await self.db.video_subtitles.update_one({"id": str(clean["id"])}, {"$set": clean}, upsert=True)
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).upsert_video_subtitles, [clean])

    async def bulk_upsert_video_subtitles(self, subs: list, user_id=None, sync_sqlite: bool = True):
        if not subs:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.bulk_upsert("video_subtitles", subs, id_field="id", replace=False)
        else:
            from pymongo import UpdateOne
            for i in range(0, len(subs), 500):
                ops = [
                    UpdateOne({"id": str(s["id"])}, {"$set": {k: v for k, v in s.items() if k != "_id"}}, upsert=True)
                    for s in subs[i:i + 500] if isinstance(s, dict) and s.get("id")
                ]
                if ops:
                    await self.db.video_subtitles.bulk_write(ops, ordered=False)
                if len(subs) > 500:
                    await asyncio.sleep(0)
        eff_uid = self._effective_uid(user_id)
        if sync_sqlite and eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).upsert_video_subtitles, subs)

    async def delete_video_subtitles(self, ids: list, user_id=None):
        if not ids:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        q = {"id": {"$in": [str(x) for x in ids]}}
        if pool is not None:
            await pool.delete_many("video_subtitles", q)
        else:
            await self.db.video_subtitles.delete_many(q)
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).delete_video_subtitles, ids)

    async def delete_video_subtitles_by_source(self, source_key: str, user_id=None):
        if not source_key:
            return
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("video_subtitles", {"source_key": str(source_key)})
        else:
            await self.db.video_subtitles.delete_many({"source_key": str(source_key)})
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).delete_video_subtitles_by_source, source_key)

    async def clear_video_subtitles(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.delete_many("video_subtitles", {})
        else:
            await self.db.video_subtitles.delete_many({})
        eff_uid = self._effective_uid(user_id)
        if eff_uid and "sqlite_cache" in globals():
            await asyncio.to_thread(sqlite_cache.get(eff_uid).clear_video_subtitles)

    # --- GOOGLE DRIVE MULTI-ACCOUNT & CATALOG PERSISTENCE ---
    async def ensure_gdrive_indexes(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return
        if pool is not None:
            await pool.ensure_indexes("gdrive_accounts", [("id", True)])
            return
        try:
            await self.db.gdrive_accounts.create_index("id", unique=True, background=True)
        except Exception as exc:
            logger.warning(f"[GDrive] Index creation warning: {exc}")

    async def get_gdrive_addon_config(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            doc = {}
        elif pool is not None:
            doc = await pool.get_config_doc("gdrive_addon_config")
        else:
            doc = await self.db.config.find_one({"_id": "gdrive_addon_config"}) or {}
            doc.pop("_id", None)
        return {
            "enabled": bool(doc.get("enabled", True)),
            "show_separate_catalogs": bool(doc.get("show_separate_catalogs", True)),
            "merge_into_streams": bool(doc.get("merge_into_streams", True)),
            "proxied_playback": bool(doc.get("proxied_playback", False)),
            "auto_sync_interval_min": int(doc.get("auto_sync_interval_min", 60)),
            "catalog_prefix": (doc.get("catalog_prefix") or "GDrive").strip(),
        }

    async def set_gdrive_addon_config(self, cfg: dict, user_id=None):
        clean = {k: v for k, v in cfg.items() if k != "_id"}
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            cur = await pool.get_config_doc("gdrive_addon_config")
            await pool.set_config_doc("gdrive_addon_config", {**cur, **clean})
            return
        await self.db.config.update_one(
            {"_id": "gdrive_addon_config"},
            {"$set": clean},
            upsert=True,
        )

    async def add_gdrive_account(self, account: dict, user_id=None) -> dict:
        import uuid
        from bson.binary import Binary

        acc_id = str(account.get("id") or f"gd_{uuid.uuid4().hex[:12]}")
        raw_pickle = account.get("pickle_data")
        if isinstance(raw_pickle, (bytes, bytearray)):
            raw_pickle = Binary(bytes(raw_pickle))

        doc = {
            "id": acc_id,
            "label": (account.get("label") or account.get("original_filename") or acc_id).strip()[:80],
            "original_filename": (account.get("original_filename") or "token.pickle").strip()[:120],
            "email": (account.get("email") or "").strip(),
            "client_id": (account.get("client_id") or "").strip(),
            "client_secret": (account.get("client_secret") or "").strip(),
            "refresh_token": (account.get("refresh_token") or "").strip(),
            "token_uri": (account.get("token_uri") or "https://oauth2.googleapis.com/token").strip(),
            "scopes": list(account.get("scopes") or ["https://www.googleapis.com/auth/drive.readonly"]),
            "pickle_data": raw_pickle,
            "enabled": bool(account.get("enabled", True)),
            "include_my_drive": bool(account.get("include_my_drive", True)),
            "include_shared_drives": bool(account.get("include_shared_drives", True)),
            "include_starred": bool(account.get("include_starred", False)),
            "folder_ids": list(account.get("folder_ids") or []),
            "shared_drive_ids": list(account.get("shared_drive_ids") or []),
            "proxied_playback": account.get("proxied_playback", None),
            "item_count": int(account.get("item_count", 0)),
            "last_sync_at": int(account.get("last_sync_at", 0)),
            "last_error": str(account.get("last_error") or ""),
            "created_at": int(account.get("created_at") or time.time()),
        }
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.upsert_doc("gdrive_accounts", doc, id_field="id", replace=True)
        else:
            await self.db.gdrive_accounts.replace_one({"id": acc_id}, doc, upsert=True)
        out = dict(doc)
        out.pop("pickle_data", None)
        out["has_pickle"] = raw_pickle is not None
        return out

    async def update_gdrive_account(self, account_id: str, updates: dict, user_id=None) -> bool:
        from bson.binary import Binary

        clean = {k: v for k, v in updates.items() if k not in ("_id", "id")}
        if "pickle_data" in clean and isinstance(clean["pickle_data"], (bytes, bytearray)):
            clean["pickle_data"] = Binary(bytes(clean["pickle_data"]))
        if not clean:
            return False
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            return await pool.update_existing("gdrive_accounts", {"id": str(account_id)}, clean)
        res = await self.db.gdrive_accounts.update_one({"id": str(account_id)}, {"$set": clean})
        return res.matched_count > 0

    async def get_gdrive_account(self, account_id: str, include_pickle: bool = False, user_id=None):
        proj = None if include_pickle else {"pickle_data": 0}
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return None
        if pool is not None:
            doc = await pool.find_one("gdrive_accounts", {"id": str(account_id)}, projection=proj)
        else:
            doc = await self.db.gdrive_accounts.find_one({"id": str(account_id)}, proj)
        if not doc:
            return None
        doc.pop("_id", None)
        if include_pickle and doc.get("pickle_data") is not None:
            doc["pickle_data"] = bytes(doc["pickle_data"])
        return doc

    async def get_all_gdrive_accounts(self, include_pickle: bool = False, user_id=None):
        proj = None if include_pickle else {"pickle_data": 0}
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return []
        if pool is not None:
            accounts = await pool.find_all("gdrive_accounts", id_field="id", projection=proj)
            accounts.sort(key=lambda d: int(d.get("created_at") or 0))
            if include_pickle:
                for doc in accounts:
                    if doc.get("pickle_data") is not None:
                        doc["pickle_data"] = bytes(doc["pickle_data"])
            return accounts
        accounts = []
        cursor = self.db.gdrive_accounts.find({}, proj).sort("created_at", 1)
        async for doc in cursor:
            doc.pop("_id", None)
            if include_pickle and doc.get("pickle_data") is not None:
                doc["pickle_data"] = bytes(doc["pickle_data"])
            accounts.append(doc)
        return accounts

    async def get_gdrive_account_pickle(self, account_id: str, user_id=None):
        proj = {"original_filename": 1, "label": 1, "pickle_data": 1}
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return None, None
        if pool is not None:
            doc = await pool.find_one("gdrive_accounts", {"id": str(account_id)}, projection=proj)
        else:
            doc = await self.db.gdrive_accounts.find_one({"id": str(account_id)}, proj)
        if not doc or not doc.get("pickle_data"):
            return None, None
        fname = (doc.get("original_filename") or f"{doc.get('label') or account_id}.pickle").strip()
        if not fname.endswith(".pickle"):
            fname += ".pickle"
        return fname, bytes(doc["pickle_data"])

    async def delete_gdrive_account(self, account_id: str, user_id=None) -> bool:
        acc_id = str(account_id)
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            return False
        if pool is not None:
            deleted = await pool.delete_many("gdrive_accounts", {"id": acc_id})
        else:
            res = await self.db.gdrive_accounts.delete_one({"id": acc_id})
            deleted = res.deleted_count
        source_key = f"gdrive:{acc_id}"
        await self.delete_video_items_by_source(source_key, user_id=user_id)
        await self.delete_video_subtitles_by_source(source_key, user_id=user_id)
        return deleted > 0

    # --- HTTP OPEN-DIRECTORY INDEX ENGINE PERSISTENCE ---
    async def get_http_index_config(self, user_id=None):
        pool = await self._resolve_pool(user_id, "stremio", for_write=False)
        if pool is _EMPTY_POOL:
            doc = {}
        elif pool is not None:
            doc = await pool.get_config_doc("http_index_config")
        else:
            doc = await self.db.config.find_one({"_id": "http_index_config"}) or {}
            doc.pop("_id", None)
        sources = doc.get("sources")
        if not isinstance(sources, list):
            sources = []
        return {
            "enabled": bool(doc.get("enabled", False)),
            "proxied_playback": bool(doc.get("proxied_playback", False)),
            "index_ttl_min": max(30, min(1440, int(doc.get("index_ttl_min", 360)))),
            "max_streams_per_query": max(1, min(40, int(doc.get("max_streams_per_query", 15)))),
            "sources": sources,
        }

    async def set_http_index_config(self, cfg: dict, user_id=None):
        clean = {k: v for k, v in cfg.items() if k != "_id"}
        pool = await self._resolve_pool(user_id, "stremio", for_write=True)
        if pool is not None:
            await pool.set_config_doc("http_index_config", clean)
            return
        await self.db.config.replace_one(
            {"_id": "http_index_config"},
            {"_id": "http_index_config", **clean},
            upsert=True,
        )


db = Database(DB_URI, DB_NAME)
user_storage = UserStorageManager(db)
db.attach_storage_manager(user_storage)

# -*- coding: utf-8 -*-
"""
Per-user multi-tenant runtime isolation layer for Stremio, Music, GDrive & HTTP Index.
Uses Python contextvars so every HTTP request, background scan, thread offload, and
live listener sees only the active tenant's state, caches, locks, and Multi-MongoDB pool.
"""

import asyncio
import collections.abc
import contextvars
from typing import Any, Callable, Dict, Optional

_TENANT_UID: contextvars.ContextVar[Optional[int]] = contextvars.ContextVar("destiny_tenant_uid", default=None)

# Global secret & username routing tables for unauthenticated/Basic-Auth media clients
STREMIO_SECRET_TO_UID: Dict[str, int] = {}
MUSIC_SECRET_TO_UID: Dict[str, int] = {}
STREMIO_AUTHUSER_TO_UID: Dict[str, int] = {}
MUSIC_AUTHUSER_TO_UID: Dict[str, int] = {}

# Per-user cached permission flag for Cloudflare Worker offloading
_TENANT_SHARED_WORKERS: Dict[int, bool] = {}

# Global registry of all tenant proxies for instant Admin unload/cleanup
_ALL_TENANT_PROXIES = []


def get_current_tenant_uid(default: Optional[int] = None) -> Optional[int]:
    uid = _TENANT_UID.get()
    return int(uid) if uid is not None else default


def set_tenant_uid(uid: Optional[int]):
    return _TENANT_UID.set(int(uid) if uid is not None else None)


def reset_tenant_uid(token):
    _TENANT_UID.reset(token)


def create_tenant_task(uid: int, coro):
    """Spawns an asyncio.Task pinned to a specific tenant's isolated context."""
    ctx = contextvars.copy_context()
    ctx.run(_TENANT_UID.set, int(uid))
    return asyncio.create_task(coro, context=ctx)


def _admin_uid_set() -> set:
    import builtins
    raw = globals().get("ADMINS") or getattr(builtins, "ADMINS", None) or []
    out = set()
    for a in raw:
        try:
            out.add(int(a))
        except (TypeError, ValueError):
            pass
    return out


def _active_uid() -> int:
    uid = _TENANT_UID.get()
    if uid is not None:
        return int(uid)
    admins = _admin_uid_set()
    return min(admins) if admins else 0


def set_tenant_shared_workers_flag(uid: int, allowed: bool):
    _TENANT_SHARED_WORKERS[int(uid)] = bool(allowed)


def _tenant_allows_shared_workers(uid: Optional[int] = None) -> bool:
    eff = int(uid) if uid is not None else _active_uid()
    if eff in _admin_uid_set():
        return True
    return bool(_TENANT_SHARED_WORKERS.get(eff, False))


def register_tenant_route_keys(kind: str, uid: int, url_secret: str = "", auth_username: str = ""):
    uid = int(uid)
    sec_map = STREMIO_SECRET_TO_UID if kind == "stremio" else MUSIC_SECRET_TO_UID
    usr_map = STREMIO_AUTHUSER_TO_UID if kind == "stremio" else MUSIC_AUTHUSER_TO_UID

    for k in [k for k, v in sec_map.items() if v == uid]:
        sec_map.pop(k, None)
    for k in [k for k, v in usr_map.items() if v == uid]:
        usr_map.pop(k, None)

    sec = str(url_secret or "").strip()
    if sec:
        owner = sec_map.get(sec)
        if owner is None or owner == uid:
            sec_map[sec] = uid
    uname = str(auth_username or "").strip().lower()
    if uname:
        owner = usr_map.get(uname)
        if owner is None or owner == uid:
            usr_map[uname] = uid

def unregister_tenant_route_keys(kind: str, uid: int):
    register_tenant_route_keys(kind, uid, "", "")


def clear_tenant_proxies(uid: int, group: Optional[str] = None):
    uid = int(uid)
    for p in _ALL_TENANT_PROXIES:
        if group is None or getattr(p, "_group", None) == group:
            p._drop_tenant(uid)


class TenantDictProxy(collections.abc.MutableMapping):
    def __init__(self, factory: Callable[[], dict] = dict, group: str = ""):
        self._factory = factory
        self._group = group
        self._stores: Dict[int, dict] = {}
        _ALL_TENANT_PROXIES.append(self)

    def _cur(self) -> dict:
        uid = _active_uid()
        st = self._stores.get(uid)
        if st is None:
            st = self._factory()
            self._stores[uid] = st
        return st

    def _drop_tenant(self, uid: int):
        self._stores.pop(int(uid), None)

    def __getitem__(self, key): return self._cur()[key]
    def __setitem__(self, key, val): self._cur()[key] = val
    def __delitem__(self, key): del self._cur()[key]
    def __iter__(self): return iter(self._cur())
    def __len__(self): return len(self._cur())
    def __contains__(self, key): return key in self._cur()
    def __bool__(self): return bool(self._cur())
    def get(self, key, default=None): return self._cur().get(key, default)
    def setdefault(self, key, default=None): return self._cur().setdefault(key, default)
    def pop(self, key, *args): return self._cur().pop(key, *args)
    def clear(self): self._cur().clear()
    def copy(self): return self._cur().copy()
    def keys(self): return self._cur().keys()
    def values(self): return self._cur().values()
    def items(self): return self._cur().items()
    def update(self, *args, **kwargs): self._cur().update(*args, **kwargs)


class TenantListProxy(collections.abc.MutableSequence):
    def __init__(self, factory: Callable[[], list] = list, group: str = ""):
        self._factory = factory
        self._group = group
        self._stores: Dict[int, list] = {}
        _ALL_TENANT_PROXIES.append(self)

    def _cur(self) -> list:
        uid = _active_uid()
        st = self._stores.get(uid)
        if st is None:
            st = self._factory()
            self._stores[uid] = st
        return st

    def _drop_tenant(self, uid: int):
        self._stores.pop(int(uid), None)

    def __getitem__(self, idx): return self._cur()[idx]
    def __setitem__(self, idx, val): self._cur()[idx] = val
    def __delitem__(self, idx): del self._cur()[idx]
    def __len__(self): return len(self._cur())
    def __iter__(self): return iter(self._cur())
    def __contains__(self, item): return item in self._cur()
    def __bool__(self): return bool(self._cur())
    def insert(self, idx, val): self._cur().insert(idx, val)
    def append(self, val): self._cur().append(val)
    def extend(self, vals): self._cur().extend(vals)
    def clear(self): self._cur().clear()
    def copy(self): return self._cur().copy()
    def sort(self, *args, **kwargs): self._cur().sort(*args, **kwargs)
    def __add__(self, other): return self._cur() + list(other)
    def __radd__(self, other): return list(other) + self._cur()


class TenantSetProxy(collections.abc.MutableSet):
    def __init__(self, factory: Callable[[], set] = set, group: str = ""):
        self._factory = factory
        self._group = group
        self._stores: Dict[int, set] = {}
        _ALL_TENANT_PROXIES.append(self)

    def _cur(self) -> set:
        uid = _active_uid()
        st = self._stores.get(uid)
        if st is None:
            st = self._factory()
            self._stores[uid] = st
        return st

    def _drop_tenant(self, uid: int):
        self._stores.pop(int(uid), None)

    def __contains__(self, item): return item in self._cur()
    def __iter__(self): return iter(self._cur())
    def __len__(self): return len(self._cur())
    def __bool__(self): return bool(self._cur())
    def add(self, val): self._cur().add(val)
    def discard(self, val): self._cur().discard(val)
    def clear(self): self._cur().clear()
    def update(self, *others): self._cur().update(*others)
    def difference_update(self, *others): self._cur().difference_update(*others)
    def copy(self): return self._cur().copy()


class TenantLRUProxy:
    def __init__(self, factory: Callable[[], Any], group: str = ""):
        self._factory = factory
        self._group = group
        self._stores: Dict[int, Any] = {}
        _ALL_TENANT_PROXIES.append(self)

    def _cur(self):
        uid = _active_uid()
        st = self._stores.get(uid)
        if st is None:
            st = self._factory()
            self._stores[uid] = st
        return st

    def _drop_tenant(self, uid: int):
        st = self._stores.pop(int(uid), None)
        if st is not None:
            st.clear()

    def get(self, key): return self._cur().get(key)
    def set(self, key, val): self._cur().set(key, val)
    def has(self, key): return self._cur().has(key)
    def delete(self, key): self._cur().delete(key)
    def clear(self): self._cur().clear()
    def keys(self): return self._cur().keys()
    def __len__(self): return len(self._cur())


class TenantLockProxy:
    def __init__(self, group: str = ""):
        self._group = group
        self._stores: Dict[int, asyncio.Lock] = {}
        _ALL_TENANT_PROXIES.append(self)

    def _cur(self) -> asyncio.Lock:
        uid = _active_uid()
        lk = self._stores.get(uid)
        if lk is None:
            lk = asyncio.Lock()
            self._stores[uid] = lk
        return lk

    def _drop_tenant(self, uid: int):
        lk = self._stores.get(int(uid))
        if lk is not None and not lk.locked():
            self._stores.pop(int(uid), None)

    async def __aenter__(self): return await self._cur().__aenter__()
    async def __aexit__(self, *args): return await self._cur().__aexit__(*args)
    def locked(self): return self._cur().locked()

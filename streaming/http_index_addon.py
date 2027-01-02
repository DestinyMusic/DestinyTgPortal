# ==============================================================================
# --- ON-DEMAND HTTP OPEN-DIRECTORY STREAMING ENGINE (0% VPS BANDWIDTH) ---
# ==============================================================================
import asyncio
import base64
from contextlib import aclosing
import gc
import hashlib
import html as _hi_html
import json
import re
import time
import unicodedata
import uuid
from urllib.parse import quote, unquote, urljoin, urlparse, urlsplit, urlunsplit


def _hi_normalize_url(url: str) -> str:
    parts = urlsplit(str(url or "").strip())
    safe_path = quote(unquote(parts.path), safe="/-_.~!*'():@&=+$,;")
    return urlunsplit((parts.scheme, parts.netloc, safe_path, parts.query, ""))

import aiohttp
from aiohttp import web

def _hi_new_state() -> dict:
    return {
        "config": {
            "enabled": False,
            "proxied_playback": False,
            "index_ttl_min": 360,
            "max_streams_per_query": 15,
            "sources": [],
        },
        "initialized": False,
        "refreshing": False,
        "last_refresh_at": 0,
        "last_error": "",
    }


HTTP_INDEX_STATE = TenantDictProxy(_hi_new_state, group="stremio")

# Per-user isolated RAM caches (IMDb/TMDB ID->Title cache remains shared globally)
_HI_ROOT_CACHE = TenantDictProxy(dict, group="stremio")
_HI_ROOT_LOCKS = TenantDictProxy(dict, group="stremio")
_HI_SUBDIR_CACHE = TenantLRUProxy(lambda: _VideoLRU(80 if _V_LOW_RAM else 200), group="stremio")
_HI_ID_CACHE = _VideoLRU(250 if _V_LOW_RAM else 600)
_HI_UNWRAP_CACHE = TenantLRUProxy(lambda: _VideoLRU(60 if _V_LOW_RAM else 150), group="stremio")
_HI_PROXY_REGISTRY = TenantLRUProxy(lambda: _VideoLRU(200 if _V_LOW_RAM else 400), group="stremio")
_HI_META_CACHE = TenantLRUProxy(lambda: _VideoLRU(60 if _V_LOW_RAM else 150), group="stremio")
_HI_ID2PATH_CACHE = TenantLRUProxy(lambda: _VideoLRU(200 if _V_LOW_RAM else 500), group="stremio")
_HI_GDI_SOURCES = TenantDictProxy(dict, group="stremio")
_HI_GDI_JSON_SOURCES = TenantSetProxy(set, group="stremio")
_HI_STREAM_CACHE = TenantLRUProxy(lambda: _VideoLRU(80 if _V_LOW_RAM else 200), group="stremio")
_HI_CAT_META_CACHE = TenantLRUProxy(lambda: _VideoLRU(250 if _V_LOW_RAM else 800), group="stremio")
_HI_DAV_FILE_CACHE = TenantLRUProxy(lambda: _VideoLRU(400 if _V_LOW_RAM else 1200), group="stremio")
_HI_PROBE_CACHE = TenantLRUProxy(lambda: _VideoLRU(8 if _V_LOW_RAM else 24), group="stremio")
_HI_SRC_COOLDOWN = TenantDictProxy(dict, group="stremio")  # source_id -> unlock_ts
_HI_CACHE_VER = [0]

_HI_SUBDIR_TTL_SEC = 1800
_HI_ID_TTL_SEC = 86400

_HI_TR_ENTRY_RE = re.compile(
    r'<tr[^>]*\bdata-entry="true"[^>]*\bdata-name="([^"]*)"[^>]*\bdata-url="([^"]*)"[^>]*>.*?'
    r'<td[^>]*\bclass="size"[^>]*\bdata-sort="(-?\d+)"',
    re.I | re.S,
)
_HI_HREF_FALLBACK_RE = re.compile(r'<a\s+[^>]*href="([^"]+)"[^>]*>([^<]+)</a>', re.I)
_HI_YEAR_TAIL_RE = re.compile(r"[\s._-]*[\(\[](19\d\d|20\d\d)[\)\]]\s*$")
_HI_SEASON_DIR_RE = re.compile(r"(?:^|[\s._-])(?:season|s|series|cour)[\s._-]*0*(\d{1,2})(?:\b|$)", re.I)
_HI_DRIVE_MOUNT_RE = re.compile(r"^/(\d+:)/?$")
_HI_SERIES_HINT_RE = re.compile(
    r"\b(?:tv|tv[\s._-]?shows?|series|web[\s._-]?series|shows?|dramas?|k[\s._-]?dramas?|c[\s._-]?dramas?|j[\s._-]?dramas?|thai[\s._-]?dramas?|asian[\s._-]?dramas?|seasons?)\b",
    re.I,
)
_HI_MOVIE_HINT_RE = re.compile(r"\b(?:movies?|films?|cinema|bollywood|hollywood|tollywood|kollywood)\b", re.I)
_HI_DIR_SERIES_RE = re.compile(
    r"\b(?:s0*\d{1,2}(?:[\s._-]*e0*\d{1,3})?|season[\s._-]*0*\d{1,2}|e0*\d{1,3}[\s._-]*[-–~][\s._-]*e?0*\d{1,3}|complete[\s._-]*series|tv[\s._-]*series|miniseries)\b",
    re.I,
)
_HI_COLLECTION_HINT_RE = re.compile(r"(?:collection|anthology|trilogy|quadrilogy|octalogy|pentalogy|vol|volume|pack|set)\b", re.I)

def _hi_is_global_root(paths: list) -> bool:
    cleaned = [str(p or "").strip().lower() for p in (paths or []) if str(p or "").strip()]
    return not cleaned or all(p == "/" or bool(re.match(r"^/?\d+:/?$", p)) for p in cleaned)

def _hi_norm_title(text: str) -> str:
    s = _hi_html.unescape(str(text or "")).strip()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.lower().replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _hi_expand_titles(raw_titles: list) -> tuple:
    """Splits 'Title: Subtitle' into (exact_norm_titles, year_locked_stem_titles)."""
    exacts, stems = [], []
    for raw in raw_titles:
        s = str(raw or "").strip()
        if not s:
            continue
        nt = _hi_norm_title(s)
        if nt and nt not in exacts:
            exacts.append(nt)
        parts = re.split(r"\s*(?::|—|–|\s-\s|\|)\s*", s, maxsplit=1)
        if len(parts) > 1:
            st = _hi_norm_title(parts[0])
            if st and len(st) >= 4 and st not in exacts and st not in stems:
                stems.append(st)
    return exacts, stems

def _hi_split_name_year(raw_name: str):
    clean = _hi_html.unescape(str(raw_name or "")).strip().rstrip("/")
    yr = None
    m = _HI_YEAR_TAIL_RE.search(clean)
    if m:
        yr = int(m.group(1))
        clean = clean[: m.start()].strip()
    return _hi_norm_title(clean), yr


def _hi_is_video_name(name: str) -> bool:
    low = str(name or "").strip().lower()
    if not low or low.endswith("/") or "." not in low:
        return False
    if any(bad in low for bad in ("sample.", ".sample", "trailer.", "-trailer", "featurette")):
        return False
    if _v_parse_split_info(low, "") or low.endswith(".zip"):
        return True
    ext = low.rsplit(".", 1)[-1]
    return ext in VIDEO_FILE_EXTS

def _hi_clean_paths(raw) -> list:
    if isinstance(raw, str):
        items = re.split(r"[\n,]+", raw)
    elif isinstance(raw, list):
        items = raw
    else:
        return []
    out = []
    for p in items:
        s = str(p or "").strip()
        if not s:
            continue
        if not s.startswith("/"):
            s = "/" + s
        if not s.endswith("/"):
            s += "/"
        if s not in out:
            out.append(s)
    return out


def _hi_clean_urls(raw) -> list:
    if isinstance(raw, str):
        items = re.split(r"[\n,\s]+", raw)
    elif isinstance(raw, list):
        items = raw
    else:
        return []
    out = []
    for u in items:
        s = str(u or "").strip().rstrip("/")
        if s.startswith(("http://", "https://")) and s not in out:
            out.append(s)
    return out


async def _hi_fetch_html(url: str, timeout_sec: int = 25, extra_headers: dict = None) -> tuple:
    """Fetches standard/authorized directory HTML; fails fast on challenges, retries CF Worker on plain 403s."""
    sess = await _video_http()
    headers = {
        "User-Agent": "DestinyTG-HttpIndex/1.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    has_auth = False
    if isinstance(extra_headers, dict):
        for k, v in extra_headers.items():
            if k and v:
                ks = str(k).strip()
                headers[ks] = str(v)
                if ks.lower() == "authorization":
                    has_auth = True

    async def _read_capped_text(r, max_bytes: int = 16 * 1024 * 1024) -> str:
        buf = bytearray()
        async for ch in r.content.iter_chunked(65536):
            need = max_bytes - len(buf)
            if need <= 0:
                break
            buf.extend(ch[:need])
            if len(buf) >= max_bytes:
                break
        return buf.decode("utf-8", errors="ignore")

    async with sess.get(
        url,
        headers=headers,
        allow_redirects=True,
        timeout=aiohttp.ClientTimeout(total=timeout_sec, connect=10),
    ) as resp:
        body = await _read_capped_text(resp)
        if resp.status == 200:
            return body, str(resp.url)
        cf_mitigated = str(resp.headers.get("cf-mitigated") or "").lower()
        low_head = body[:900].lower()
        if cf_mitigated == "challenge" or "just a moment..." in low_head or "performing security verification" in low_head:
            raise RuntimeError(f"Host requires interactive browser verification (HTTP {resp.status}) for {url}")
        last_status = resp.status

    raise RuntimeError(f"HTTP {last_status} for {url}")

def _hi_decode_gdi(raw_text: str):
    """Decodes Worker Drive Index plain JSON or obfuscated reversed-Base64 payloads."""
    s = str(raw_text or "").strip()
    if not s:
        return None
    try:
        return json.loads(s)
    except Exception:
        pass
    body = s[20:] if s.startswith("Y29kZWlzcHJvdGVjdGVk") else s
    for cand in (body[::-1], body[:-20][::-1], s[::-1]):
        idx = cand.find("eyJ")
        for sub in ([cand] if idx <= 0 else [cand, cand[idx:]]):
            pad = sub + "=" * ((4 - len(sub) % 4) % 4)
            try:
                return json.loads(base64.b64decode(pad).decode("utf-8"))
            except Exception:
                pass
    return None


def _hi_gdi_encode_path(raw_path: str) -> str:
    p = unquote(str(raw_path or "").strip())
    if not p.startswith("/"):
        p = "/" + p
    return quote(p, safe="/-_.~()+,&=:@")


def _hi_parse_drive_path(rel_path: str) -> tuple:
    """Splits '/0:/4K Movies/' -> ('0', '/4K Movies/') or '/' -> ('0', '/')."""
    s = str(rel_path or "/").strip()
    if not s.startswith("/"):
        s = "/" + s
    m = re.match(r"^/(\d+):(?:/(.*))?$", s)
    if m:
        inner = "/" + (m.group(2) or "").lstrip("/")
        if inner != "/" and not inner.endswith("/"):
            inner += "/"
        return m.group(1), inner
    inner = "/" if s in ("", "/") else ("/" + s.strip("/") + "/")
    return "0", inner


async def _hi_gdi_post(source: dict, url: str, form_data: dict, timeout_sec: int = 15) -> str:
    """Sends FormData first, auto-falling back to JSON for GoIndex/GDIndex forks and caching JSON-only hosts."""
    sess = await _video_http()
    hdrs = _hi_http_headers(url, source=source)
    t_out = aiohttp.ClientTimeout(total=timeout_sec, connect=8)
    sid = str((source or {}).get("id") or "")
    json_body = {
        k: (None if (k == "page_token" and v == "") else (int(v) if k == "page_index" and str(v).isdigit() else v))
        for k, v in form_data.items()
    }
    if sid and sid in _HI_GDI_JSON_SOURCES:
        async with sess.post(url, json=json_body, headers=hdrs, allow_redirects=True, timeout=t_out) as resp_j:
            if resp_j.status == 200:
                return await resp_j.text(errors="ignore")
    async with sess.post(url, data=form_data, headers=hdrs, allow_redirects=True, timeout=t_out) as resp:
        if resp.status == 200:
            return await resp.text(errors="ignore")
        if resp.status not in (400, 415, 500):
            return ""
    async with sess.post(url, json=json_body, headers=hdrs, allow_redirects=True, timeout=t_out) as resp2:
        if resp2.status == 200:
            if sid:
                _HI_GDI_JSON_SOURCES.add(sid)
            return await resp2.text(errors="ignore")
    return ""

async def _hi_gdi_post_list(source: dict, base_url: str, drive_idx: str, inner_path: str, max_pages: int = 2) -> list:
    enc_inner = _hi_gdi_encode_path(inner_path)
    if not enc_inner.endswith("/"):
        enc_inner += "/"
    url = f"{base_url.rstrip('/')}/{drive_idx}:{enc_inner}"
    all_files = []
    page_token = ""
    for page_i in range(max_pages):
        raw = await _hi_gdi_post(
            source, url, {"password": "", "page_token": page_token, "page_index": str(page_i)}, timeout_sec=20
        )
        dec = _hi_decode_gdi(raw)
        if not isinstance(dec, dict):
            break
        files = (dec.get("data") or {}).get("files") or dec.get("files") or []
        if not isinstance(files, list):
            break
        all_files.extend(f for f in files if isinstance(f, dict))
        page_token = str(dec.get("nextPageToken") or "").strip()
        if not page_token:
            break
    return all_files


async def _hi_gdi_search(source: dict, base_url: str, drive_idx: str, query: str) -> list:
    q = str(query or "").strip()
    if not q:
        return []
    url = f"{base_url.rstrip('/')}/{drive_idx}:search"
    try:
        raw = await _hi_gdi_post(
            source, url, {"q": q, "page_token": "", "page_index": "0"}, timeout_sec=4
        )
        dec = _hi_decode_gdi(raw)
        if not isinstance(dec, dict):
            return []
        files = (dec.get("data") or {}).get("files") or dec.get("files") or []
        return [f for f in files if isinstance(f, dict)] if isinstance(files, list) else []
    except Exception:
        return []


async def _hi_gdi_id2path(source: dict, base_url: str, drive_idx: str, file_id: str) -> str:
    fid = str(file_id or "").strip()
    if not fid:
        return ""
    ck = f"{source.get('id')}::{drive_idx}::{fid}"
    hit = _HI_ID2PATH_CACHE.get(ck)
    if hit:
        return hit
    url = f"{base_url.rstrip('/')}/{drive_idx}:id2path"
    try:
        raw = (await _hi_gdi_post(source, url, {"id": fid}, timeout_sec=4)).strip()
        if raw.startswith(("Y29kZWlzcHJvdGVjdGVk", "{")):
            dec = _hi_decode_gdi(raw)
            if isinstance(dec, dict):
                raw = str(dec.get("path") or dec.get("data") or "").strip()
            elif isinstance(dec, str):
                raw = dec.strip()
        raw = re.sub(r"^/?\d+:(?=/|$)", "", raw)
        if raw and not raw.startswith("/"):
            raw = "/" + raw
        if raw.startswith("/"):
            _HI_ID2PATH_CACHE.set(ck, raw)
            return raw
    except Exception:
        pass
    return ""


def _hi_gdi_files_to_rows(base_url: str, drive_idx: str, inner_path: str, files: list) -> list:
    prefix = inner_path if inner_path.endswith("/") else (inner_path + "/")
    if not prefix.startswith("/"):
        prefix = "/" + prefix
    rows = []
    for f in files:
        name = str(f.get("name") or "").strip()
        if not name:
            continue
        mime = str(f.get("mimeType") or "").lower()
        is_dir = ("folder" in mime) or (mime == "application/vnd.google-apps.folder")
        try:
            sz = int(f.get("size") or 0)
        except Exception:
            sz = 0
        raw_full_path = f"{prefix}{name}/" if is_dir else f"{prefix}{name}"
        full_url = f"{base_url.rstrip('/')}/{drive_idx}:{_hi_gdi_encode_path(raw_full_path)}"
        rows.append((name, full_url, is_dir, max(0, sz)))
    return rows

def _hi_parse_directory_rows(raw_html: str, page_url: str) -> list:
    """
    Parses a.111477.xyz custom <tr data-entry="true"> tables (with exact byte sizes)
    and falls back to generic Apache/Nginx/Caddy <a href> directory listings.
    Returns list of tuples: (name, full_url, is_dir, size_bytes)
    """
    rows = []
    for m in _HI_TR_ENTRY_RE.finditer(raw_html):
        name = _hi_html.unescape(m.group(1)).strip()
        rel_url = _hi_html.unescape(m.group(2)).strip()
        size_val = int(m.group(3))
        if not name or not rel_url or name in ("..", "../"):
            continue
        is_dir = (size_val < 0) or rel_url.endswith("/")
        full_url = _hi_normalize_url(urljoin(page_url, rel_url))
        rows.append((name, full_url, is_dir, max(0, size_val)))

    if rows:
        return rows

    # Generic fallback for standard open directories
    for m in _HI_HREF_FALLBACK_RE.finditer(raw_html):
        href = _hi_html.unescape(m.group(1)).strip()
        label = _hi_html.unescape(m.group(2)).strip()
        if not href or href.startswith(("?", "#", "javascript:", "mailto:")) or href in ("../", "/"):
            continue
        is_dir = href.endswith("/")
        name = unquote(href.rstrip("/").rsplit("/", 1)[-1]) or label.rstrip("/")
        if not name or name in ("..", "Parent Directory"):
            continue
        rows.append((name, _hi_normalize_url(urljoin(page_url, href)), is_dir, 0))
    return rows


async def _hi_get_root_index(source: dict, rel_path: str, force: bool = False) -> dict:
    sid = str(source["id"])
    base_url = str(source["base_url"]).rstrip("/")
    key = (sid, rel_path)
    ttl_sec = max(1800, int((HTTP_INDEX_STATE.get("config") or {}).get("index_ttl_min", 360)) * 60)

    cached = _HI_ROOT_CACHE.get(key)
    if not force and cached:
        age = time.time() - cached["fetched_at"]
        if age < ttl_sec:
            return cached
        # Serve stale immediately and refresh in background so Stremio never times out
        lock_chk = _HI_ROOT_LOCKS.get(key)
        if lock_chk is None or not lock_chk.locked():
            async def _bg_refresh():
                try:
                    await _hi_get_root_index(source, rel_path, force=True)
                except Exception:
                    pass
            asyncio.create_task(_bg_refresh())
        return cached

    lock = _HI_ROOT_LOCKS.setdefault(key, asyncio.Lock())
    async with lock:
        cached = _HI_ROOT_CACHE.get(key)
        if not force and cached and (time.time() - cached["fetched_at"]) < ttl_sec:
            return cached

        candidates = _hi_clean_urls([base_url, *(source.get("mirror_urls") or [])])
        drive_idx, inner_path = _hi_parse_drive_path(rel_path)
        parsed_rows = []
        raw_html, effective_url, last_err = "", "", None

        # Fast path if already identified as a Worker / Drive Index API
        if sid in _HI_GDI_SOURCES:
            for cand_base in candidates:
                try:
                    g_files = await _hi_gdi_post_list(source, cand_base, drive_idx, inner_path, max_pages=2)
                    if g_files:
                        parsed_rows = _hi_gdi_files_to_rows(cand_base, drive_idx, inner_path, g_files)
                        effective_url = f"{cand_base}/{drive_idx}:{_hi_gdi_encode_path(inner_path)}"
                        break
                except Exception as exc:
                    last_err = exc

        if not parsed_rows:
            used_base = candidates[0] if candidates else base_url
            for cand_base in candidates:
                target_url = urljoin(cand_base + "/", rel_path.lstrip("/"))
                try:
                    raw_html, effective_url = await _hi_fetch_html(
                        target_url, timeout_sec=35, extra_headers=_hi_source_headers(source)
                    )
                    used_base = cand_base
                    break
                except Exception as exc:
                    last_err = exc
                    continue
            if not raw_html:
                raise RuntimeError(f"All mirrors failed for {rel_path}: {last_err}")

            parsed_rows = _hi_parse_directory_rows(raw_html, effective_url)
            del raw_html  # Release large HTML buffer immediately

            # Auto-probe Drive-Index POST API whenever HTML returns an SPA shell (works on workers.dev & custom domains)
            if len(parsed_rows) <= 2:
                try:
                    g_files = await _hi_gdi_post_list(source, used_base, drive_idx, inner_path, max_pages=2)
                    if g_files:
                        _HI_GDI_SOURCES[sid] = {"base_url": used_base, "drive": drive_idx}
                        parsed_rows = _hi_gdi_files_to_rows(used_base, drive_idx, inner_path, g_files)
                        effective_url = f"{used_base}/{drive_idx}:{_hi_gdi_encode_path(inner_path)}"
                except Exception:
                    pass

        # If a root/drive page only lists drive mounts (e.g. /0:/) or 1 wrapper folder, follow it once
        norm_rel = "/" + rel_path.strip("/") + ("/" if rel_path.strip("/") else "")
        if norm_rel == "//":
            norm_rel = "/"
        dir_rows = [r for r in parsed_rows if r[2]]
        file_rows = [r for r in parsed_rows if not r[2] and _hi_is_video_name(r[0])]
        if not file_rows and len(dir_rows) <= 2:
            for d_name, d_url, _is_d, _sz in dir_rows:
                d_path = urlparse(d_url).path
                if _HI_DRIVE_MOUNT_RE.match(d_path) or (norm_rel == "/" and len(dir_rows) == 1):
                    try:
                        sub_html, sub_eff = await _hi_fetch_html(
                            d_url, timeout_sec=35, extra_headers=_hi_source_headers(source)
                        )
                        sub_parsed = _hi_parse_directory_rows(sub_html, sub_eff)
                        del sub_html
                        if len(sub_parsed) > len(parsed_rows):
                            parsed_rows = sub_parsed
                            effective_url = sub_eff
                            break
                    except Exception:
                        continue

        by_title = {}
        root_files = []
        sub_dirs_index = []
        for name, full_url, is_dir, size_b in parsed_rows:
            if is_dir:
                sub_dirs_index.append((name, full_url))
                nt, yr = _hi_split_name_year(name)
                if nt:
                    by_title.setdefault(nt, []).append((yr or 0, name, full_url))
                p_dir = _video_parse_release_info(name)
                nt2 = _hi_norm_title(p_dir.get("clean_title") or "")
                yr2 = int(p_dir.get("year") or yr or 0)
                if nt2 and nt2 != nt:
                    by_title.setdefault(nt2, []).append((yr2, name, full_url))
            elif _hi_is_video_name(name):
                p = _video_parse_release_info(name)
                nt = _hi_norm_title(p.get("clean_title") or name)
                if nt:
                    root_files.append((nt, int(p.get("year") or 0), name, full_url, size_b))

        entry = {
            "fetched_at": time.time(),
            "entries": len(parsed_rows),
            "by_title": by_title,
            "files": root_files,
            "subdirs": sub_dirs_index[:80],
        }
        _HI_ROOT_CACHE[key] = entry
        logger.info(f"🌐 [HttpIndex] Cached {source.get('name', sid)} {rel_path}: {len(parsed_rows)} entries")
        return entry

async def _hi_get_subdir_rows(dir_url: str, force: bool = False, source: dict = None) -> list:
    cached = _HI_SUBDIR_CACHE.get(dir_url)
    if not force and cached and (time.time() - cached["fetched_at"]) < _HI_SUBDIR_TTL_SEC:
        return cached["rows"]
    sid = str((source or {}).get("id") or "")
    if sid and sid in _HI_GDI_SOURCES:
        parsed_u = urlparse(dir_url)
        b_url = f"{parsed_u.scheme}://{parsed_u.netloc}"
        d_idx, inn = _hi_parse_drive_path(unquote(parsed_u.path))
        g_files = await _hi_gdi_post_list(source, b_url, d_idx, inn, max_pages=2)
        rows = _hi_gdi_files_to_rows(b_url, d_idx, inn, g_files)
        _HI_SUBDIR_CACHE.set(dir_url, {"fetched_at": time.time(), "rows": rows})
        return rows
    raw_html, effective_url = await _hi_fetch_html(
        dir_url, timeout_sec=12, extra_headers=_hi_source_headers(source)
    )
    rows = _hi_parse_directory_rows(raw_html, effective_url)
    _HI_SUBDIR_CACHE.set(dir_url, {"fetched_at": time.time(), "rows": rows})
    return rows

# ------------------------------------------------------------------------------
# IMDb / TMDB / Kitsu / AniList ID -> Title & Year Resolution
# ------------------------------------------------------------------------------

async def _hi_resolve_id_meta(req_type: str, base_id: str) -> dict:
    key = f"{req_type}::{base_id}"
    cached = _HI_ID_CACHE.get(key)
    if cached and (time.time() - cached["fetched_at"]) < _HI_ID_TTL_SEC:
        return cached

    # 1. Instant 0ms hit if already in local Telegram/GDrive index
    local = VIDEO_BY_CANONICAL.get(base_id) or []
    if local:
        first = local[0]
        title = first.get("title") or first.get("clean_title") or ""
        if title:
            out = {
                "fetched_at": time.time(),
                "title": title,
                "year": int(first["year"]) if first.get("year") else None,
                "alts": [first["clean_title"]] if first.get("clean_title") and first.get("clean_title") != title else [],
            }
            _HI_ID_CACHE.set(key, out)
            return out

    sess = await _video_http()
    title, year, alts = "", None, []

    # 2. Public Cinemeta lookup for IMDb tt... IDs (zero API key required)
    if base_id.startswith("tt"):
        ctype = "movie" if req_type == "movie" else "series"
        try:
            async with sess.get(
                f"https://v3-cinemeta.strem.io/meta/{ctype}/{base_id}.json",
                timeout=aiohttp.ClientTimeout(total=6),
            ) as resp:
                if resp.status == 200:
                    m = (await resp.json()).get("meta") or {}
                    title = str(m.get("name") or "").strip()
                    ym = re.search(r"(19\d\d|20\d\d)", str(m.get("releaseInfo") or m.get("year") or ""))
                    if ym:
                        year = int(ym.group(1))
                    for a in (m.get("aliases") or []):
                        if a and str(a).strip():
                            alts.append(str(a).strip())
        except Exception:
            pass

        # Fallback to TMDB /find if Cinemeta missed & TMDB key exists
        if not title:
            res = await _tmdb_get(f"/find/{base_id}", {"external_source": "imdb_id"})
            if res:
                bucket = (res.get("movie_results") or []) if req_type == "movie" else (res.get("tv_results") or [])
                if not bucket:
                    bucket = (res.get("movie_results") or []) + (res.get("tv_results") or [])
                if bucket:
                    top = bucket[0]
                    title = str(top.get("title") or top.get("name") or "").strip()
                    orig = str(top.get("original_title") or top.get("original_name") or "").strip()
                    if orig and orig != title:
                        alts.append(orig)
                    rd = str(top.get("release_date") or top.get("first_air_date") or "")
                    if len(rd) >= 4 and rd[:4].isdigit():
                        year = int(rd[:4])

    # 3. TMDB ID
    elif base_id.startswith("tmdb:"):
        tid = base_id.split(":", 1)[1]
        ep = "movie" if req_type == "movie" else "tv"
        top = await _tmdb_get(f"/{ep}/{tid}")
        if top:
            title = str(top.get("title") or top.get("name") or "").strip()
            orig = str(top.get("original_title") or top.get("original_name") or "").strip()
            if orig and orig != title:
                alts.append(orig)
            rd = str(top.get("release_date") or top.get("first_air_date") or "")
            if len(rd) >= 4 and rd[:4].isdigit():
                year = int(rd[:4])

    # 4. Kitsu ID
    elif base_id.startswith("kitsu:"):
        kid = base_id.split(":", 1)[1]
        try:
            async with sess.get(
                f"https://kitsu.io/api/edge/anime/{kid}",
                headers={"Accept": "application/vnd.api+json"},
                timeout=aiohttp.ClientTimeout(total=6),
            ) as resp:
                if resp.status == 200:
                    attr = ((await resp.json()).get("data") or {}).get("attributes") or {}
                    tmap = attr.get("titles") or {}
                    title = str(tmap.get("en") or tmap.get("en_jp") or attr.get("canonicalTitle") or "").strip()
                    for cand in (tmap.get("en_jp"), attr.get("canonicalTitle"), tmap.get("en")):
                        if cand and str(cand).strip() and str(cand).strip() != title:
                            alts.append(str(cand).strip())
                    sd = str(attr.get("startDate") or "")
                    if len(sd) >= 4 and sd[:4].isdigit():
                        year = int(sd[:4])
        except Exception:
            pass

    out = {"fetched_at": time.time(), "title": title, "year": year, "alts": alts[:4]}
    if title:
        _HI_ID_CACHE.set(key, out)
    return out


# ------------------------------------------------------------------------------
# On-Demand Directory Matcher & Stremio Card Formatter
# ------------------------------------------------------------------------------

def _hi_match_root_dirs(idx: dict, norm_titles: list, year=None, is_series: bool = False) -> list:
    by_title = idx.get("by_title") or {}
    matched = []
    seen_urls = set()

    for nt in norm_titles:
        if not nt:
            continue
        candidates = by_title.get(nt) or []
        for yr, name, url in candidates:
            if url in seen_urls:
                continue
            if not is_series and year and yr and abs(int(yr) - int(year)) > 1:
                continue
            seen_urls.add(url)
            matched.append((yr, name, url))

        # Handle titles with "The " prefix/drop difference
        alt_nt = nt[4:] if nt.startswith("the ") else f"the {nt}"
        for yr, name, url in (by_title.get(alt_nt) or []):
            if url in seen_urls:
                continue
            if not is_series and year and yr and abs(int(yr) - int(year)) > 1:
                continue
            seen_urls.add(url)
            matched.append((yr, name, url))

    # Prefer exact year match first
    if year:
        matched.sort(key=lambda x: (0 if x[0] == year else (1 if x[0] and abs(x[0] - year) <= 1 else 2), x[1]))
    return matched[:4]


def _hi_episode_matches(fname: str, season_filter: int, ep_filter: int, inner_path: str = "", is_pack: bool = False) -> bool:
    s_in, e1_in, e2_in = _v_extract_inner_se(fname, inner_path=inner_path, is_multi_pack=is_pack)
    if e1_in is not None:
        s = s_in if s_in is not None else 1
        e2 = e2_in or e1_in
        if s == season_filter and e1_in <= ep_filter <= e2:
            return True
        if season_filter == 1 and s_in is None and e1_in <= ep_filter <= e2:
            return True
    p = _video_parse_release_info(fname, caption=inner_path, source_category="series")
    s = int(p.get("season") or 1)
    e1 = int(p.get("episode") or 0)
    e2 = int(p.get("episode_end") or e1)
    if e1 > 0 and s == season_filter and e1 <= ep_filter <= e2:
        return True
    if season_filter == 1 and e1 > 0 and e1 <= ep_filter <= e2 and not re.search(r"\bS0?[2-9]\d?\b", f"{inner_path} {fname}", re.I):
        return True
    return False

def _hi_get_source_by_id(source_id: str):
    if not source_id:
        return None
    sources = (HTTP_INDEX_STATE.get("config") or {}).get("sources") or []
    return next((s for s in sources if str(s.get("id")) == str(source_id)), None)


def _hi_source_headers(source: dict = None, extra: dict = None) -> dict:
    h = {}
    mode = str((source or {}).get("auth_mode") or "none").strip().lower()
    secret = str((source or {}).get("auth_secret") or "").strip()
    if secret:
        if mode == "bearer":
            h["Authorization"] = f"Bearer {secret}"
        elif mode == "basic":
            tok = base64.b64encode(secret.encode("utf-8")).decode("ascii")
            h["Authorization"] = f"Basic {tok}"
    if extra:
        h.update(extra)
    return h


def _hi_http_headers(url: str, extra: dict = None, source: dict = None) -> dict:
    o = urlparse(url)
    h = {
        "User-Agent": "DestinyTG-HttpIndex/1.0",
        "Referer": f"{o.scheme}://{o.netloc}/",
    }
    if source:
        h.update(_hi_source_headers(source))
    if extra:
        h.update(extra)
    return h

async def _hi_read_parts_range(parts_map: list, off: int, length: int, source: dict = None) -> bytes:
    if length <= 0 or off < 0 or not parts_map:
        return b""
    total_sz = int(parts_map[-1]["end"])
    if off >= total_sz:
        return b""
    need_end = min(total_sz, off + length)
    sess = await _video_http()
    out = bytearray()
    for p in parts_map:
        ps, pe = int(p["start"]), int(p["end"])
        if pe <= off or ps >= need_end:
            continue
        sub_s = max(off, ps) - ps
        sub_e = min(need_end, pe) - ps - 1
        want_part = sub_e - sub_s + 1
        try:
            async with sess.get(
                p["url"],
                headers=_hi_http_headers(p["url"], {"Range": f"bytes={sub_s}-{sub_e}"}, source=source),
                timeout=aiohttp.ClientTimeout(total=12, connect=6),
            ) as resp:
                if resp.status == 206 or (resp.status == 200 and sub_s == 0):
                    got = 0
                    async for ch in resp.content.iter_chunked(65536):
                        take = min(len(ch), want_part - got)
                        if take > 0:
                            out.extend(ch[:take])
                            got += take
                        if got >= want_part:
                            break
                else:
                    break
        except Exception:
            break
    return bytes(out[:length])


async def _hi_read_zip_cd_fast(_h_read, raw_size: int):
    """Reads ZIP/ZIP64 Central Directory in 1 tail fetch. Returns (rows_or_None, is_pk)."""
    _u16 = lambda b, o: int.from_bytes(b[o:o + 2], "little")
    _u32 = lambda b, o: int.from_bytes(b[o:o + 4], "little")
    _u64 = lambda b, o: int.from_bytes(b[o:o + 8], "little")

    tail_len = min(262144, raw_size)
    tail_base = raw_size - tail_len
    tail = await _h_read(tail_base, tail_len)
    epos = tail.rfind(b"PK\x05\x06")
    if epos < 0 or epos + 22 > len(tail):
        return None, False

    cd_sz, cd_off = _u32(tail, epos + 12), _u32(tail, epos + 16)
    if cd_off == 0xFFFFFFFF or cd_sz == 0xFFFFFFFF:
        lp = tail.rfind(b"PK\x06\x07", 0, epos)
        if lp < 0 or lp + 20 > len(tail):
            return None, True
        z64_off = _u64(tail, lp + 8)
        if tail_base <= z64_off and z64_off + 56 <= raw_size:
            z64 = tail[z64_off - tail_base:z64_off - tail_base + 56]
        else:
            z64 = await _h_read(z64_off, 56)
        if len(z64) < 56 or z64[:4] != b"PK\x06\x06":
            return None, True
        cd_sz, cd_off = _u64(z64, 40), _u64(z64, 48)

    if cd_sz <= 0 or cd_off >= raw_size:
        return None, True
    if cd_off >= tail_base and cd_off + cd_sz <= raw_size:
        cd_buf = tail[cd_off - tail_base:cd_off - tail_base + cd_sz]
    else:
        cd_buf = await _h_read(cd_off, min(cd_sz, 512 * 1024))

    rows = []
    p = 0
    while p + 46 <= len(cd_buf) and cd_buf[p:p + 4] == b"PK\x01\x02":
        m = _u16(cd_buf, p + 10)
        cs = _u32(cd_buf, p + 20)
        us = _u32(cd_buf, p + 24)
        nl = _u16(cd_buf, p + 28)
        el = _u16(cd_buf, p + 30)
        cl = _u16(cd_buf, p + 32)
        lhoff = _u32(cd_buf, p + 42)
        fn = cd_buf[p + 46:p + 46 + nl].decode("utf-8", "ignore")
        ex = cd_buf[p + 46 + nl:p + 46 + nl + el]
        p += 46 + nl + el + cl
        ep = 0
        while ep + 4 <= len(ex):
            eid, esz = _u16(ex, ep), _u16(ex, ep + 2)
            if eid == 1:
                o = ep + 4
                eend = min(len(ex), o + esz)
                if us == 0xFFFFFFFF and o + 8 <= eend:
                    us = _u64(ex, o); o += 8
                if cs == 0xFFFFFFFF and o + 8 <= eend:
                    cs = _u64(ex, o); o += 8
                if lhoff == 0xFFFFFFFF and o + 8 <= eend:
                    lhoff = _u64(ex, o); o += 8
                break
            ep += 4 + esz
        if fn.endswith(("/", "\\")) or "__MACOSX/" in fn:
            continue
        base_f = fn.split("/")[-1].split("\\")[-1]
        if not base_f or base_f.startswith("._"):
            continue
        ext = _v_safe_ext(base_f) if "_v_safe_ext" in globals() else (base_f.rsplit(".", 1)[-1].lower() if "." in base_f else "")
        if ext == "zip":
            return None, True  # Nested archive -> fall back to _v_resolve_zip64_entries
        if m not in (0, 8) or us <= 0:
            continue
        if ext not in VIDEO_FILE_EXTS and ext != "iso":
            non_vid_exts = globals().get("_V_NON_VIDEO_EXTS") or set()
            if us >= 50 * 1024 * 1024 and ext not in VIDEO_AUDIO_ONLY_EXTS and ext not in non_vid_exts:
                ext = "mkv"
                base_f = f"{base_f}.mkv"
            else:
                continue
        rows.append({
            "name": fn,
            "base": base_f,
            "ext": ext,
            "method": m,
            "size": us,
            "comp_size": cs if m == 8 else us,
            "lhoff": lhoff,
        })
    return rows, True


async def _hi_unwrap_entry(entry: dict, req_type: str = "movie", season_filter=None, ep_filter=None) -> list:
    """Unwraps .iso, .zip, .iso.zip, .zip.zip, and split parts on demand; passes normal videos straight through."""
    fname = entry["filename"]
    low = fname.lower()
    parts_map = entry.get("parts")
    is_split = bool(parts_map and len(parts_map) > 1)
    is_iso = low.endswith(".iso")
    is_zip = low.endswith(".zip")
    if not (is_split or is_iso or is_zip):
        return [entry]

    base_cache_key = entry["url"] + (f"::{len(parts_map)}" if is_split else "")
    ep_tag = f"::s{season_filter or 0}e{ep_filter or 0}" if (is_zip and req_type != "movie" and ep_filter is not None) else ""
    cache_key = base_cache_key + ep_tag
    cached = _HI_UNWRAP_CACHE.get(cache_key)
    if cached and (time.time() - cached["ts"]) < 21600:
        return cached["items"]

    src = _hi_get_source_by_id(entry.get("source_id"))
    raw_size = int(entry.get("size_bytes") or 0)
    if raw_size <= 0 and not is_split:
        try:
            sess = await _video_http()
            async with sess.head(
                entry["url"], headers=_hi_http_headers(entry["url"], source=src), timeout=aiohttp.ClientTimeout(total=6)
            ) as hr:
                raw_size = int(hr.headers.get("Content-Length") or 0)
        except Exception:
            raw_size = 0
    if raw_size <= 0:
        return [entry] if not is_zip else []

    read_parts = parts_map or [{"url": entry["url"], "start": 0, "end": raw_size, "size": raw_size}]

    async def _h_read(off, length):
        return await _hi_read_parts_range(read_parts, off, length, source=src)

    out = []
    if is_zip:
        cd_ck = base_cache_key + "::cd"
        cd_cached = _HI_UNWRAP_CACHE.get(cd_ck)
        if cd_cached and (time.time() - cd_cached["ts"]) < 21600:
            cd_rows, is_pk = cd_cached["rows"], True
        else:
            cd_rows, is_pk = await _hi_read_zip_cd_fast(_h_read, raw_size)
            if cd_rows is not None:
                _HI_UNWRAP_CACHE.set(cd_ck, {"ts": time.time(), "rows": cd_rows})

        if cd_rows is not None:
            targets = cd_rows
            if req_type != "movie" and ep_filter is not None:
                targets = [
                    r for r in cd_rows
                    if _hi_episode_matches(
                        r["base"], season_filter or 1, ep_filter,
                        inner_path=r.get("name", ""), is_pack=(len(cd_rows) >= 2),
                    )
                ]
            sem = asyncio.Semaphore(6)

            async def _resolve_lfh(r):
                async with sem:
                    lfh = await _h_read(r["lhoff"], min(1024, max(0, raw_size - r["lhoff"])))
                    if len(lfh) < 30 or lfh[:4] != b"PK\x03\x04":
                        return None
                    l_nl = int.from_bytes(lfh[26:28], "little")
                    l_el = int.from_bytes(lfh[28:30], "little")
                    d_off = r["lhoff"] + 30 + l_nl + l_el
                    if d_off + (r["comp_size"] if r["method"] == 8 else r["size"]) > raw_size:
                        return None
                    return {
                        "base": r["base"],
                        "ext": r["ext"],
                        "data_offset": d_off,
                        "size": r["size"],
                        "method": r["method"],
                        "comp_size": r["comp_size"],
                    }

            z_entries = [
                ze for ze in await asyncio.gather(*(_resolve_lfh(r) for r in targets[:15]))
                if ze is not None
            ]
        elif not is_pk:
            magic = await _h_read(0, 4)
            if magic.startswith(b"PK"):
                z_entries = await _v_resolve_zip64_entries(_h_read, raw_size)
            else:
                iso_sig = await _h_read(0x8000, 6) if raw_size > 0x8006 else b""
                if iso_sig[1:6] in (b"CD001", b"BEA01") or low.endswith(".iso.zip"):
                    raw_iso = fname[:-4] if low.endswith(".zip") else f"{fname}.iso"
                    z_entries = [{"base": raw_iso, "ext": "iso", "data_offset": 0, "size": raw_size, "method": 0}]
                else:
                    z_entries = []
        else:
            z_entries = await _v_resolve_zip64_entries(_h_read, raw_size)

        for idx, e in enumerate(z_entries):
            if int(e.get("method") or 0) not in (0, 8) or int(e.get("outer_method") or 0) not in (0, 8):
                continue
            ebase, eext = _v_decode_percent(e["base"]), e["ext"]
            eoff, esz, eslices = int(e["data_offset"]), int(e["size"]), e.get("iso_slices")
            if e.get("use_archive_name"):
                clean_arc = _V_STRIP_EXT_RE.sub("", fname).strip()
                if clean_arc:
                    ebase = f"{clean_arc}.{eext}"
            if eext == "iso" and int(e.get("method") or 0) == 0 and int(e.get("outer_method") or 0) == 0 and esz > 0x8006:
                async def _z_iso(off, length, _b=eoff, _l=esz):
                    if off < 0 or off >= _l or length <= 0:
                        return b""
                    return await _h_read(_b + off, min(length, _l - off))
                ir = await _v_extract_iso_main_feature(_z_iso, esz)
                if ir:
                    if ir.get("slices"):
                        eslices = [[eoff + int(s[0]), int(s[1])] for s in ir["slices"]]
                    eoff += int(ir["offset"])
                    esz = int(ir["size"])
                    eext = ir["ext"]
                    ebase = re.sub(r"(?i)\.iso$", f".{eext}", ebase)
            tok = hashlib.md5(f"{cache_key}:{idx}".encode()).hexdigest()[:16]
            spec = {
                "source_id": entry.get("source_id"),
                "parts": read_parts,
                "size": esz,
                "mime": VIDEO_EXT_TO_MIME.get(eext, "video/x-matroska"),
                "offset": eoff,
                "slices": eslices,
                "method": int(e.get("method") or 0),
                "comp_size": int(e.get("comp_size") or 0),
                "outer_method": int(e.get("outer_method") or 0),
                "outer_offset": int(e.get("outer_offset") or 0),
                "outer_comp_size": int(e.get("outer_comp_size") or 0),
                "inner_skip": int(e.get("inner_skip") or 0),
            }
            _HI_PROXY_REGISTRY.set(tok, spec)
            out.append({**entry, "filename": ebase, "size_bytes": esz, "unwrap_token": tok, "unwrap_spec": spec})
    else:
        e_name, e_ext, e_sz, e_off, e_slices = fname, low.rsplit(".", 1)[-1], raw_size, 0, None
        if is_iso and raw_size > 0x8006:
            ir = await _v_extract_iso_main_feature(_h_read, raw_size)
            if ir:
                e_off = int(ir["offset"])
                e_slices = ir.get("slices")
                e_sz = int(ir["size"])
                e_ext = ir["ext"]
                e_name = re.sub(r"(?i)\.iso$", f".{e_ext}", e_name)
        if e_off or e_slices or is_split:
            tok = hashlib.md5(f"{cache_key}:raw".encode()).hexdigest()[:16]
            spec = {
                "source_id": entry.get("source_id"),
                "parts": read_parts,
                "size": e_sz,
                "mime": VIDEO_EXT_TO_MIME.get(e_ext, "video/x-matroska"),
                "offset": e_off,
                "slices": e_slices,
                "method": 0,
            }
            _HI_PROXY_REGISTRY.set(tok, spec)
            out.append({**entry, "filename": e_name, "size_bytes": e_sz, "unwrap_token": tok, "unwrap_spec": spec})
        else:
            out.append(entry)

    _HI_UNWRAP_CACHE.set(cache_key, {"ts": time.time(), "items": out})
    return out


async def _hi_collect_gdi_files(
    source: dict,
    req_type: str,
    norm_titles: list,
    raw_paths: list,
    year=None,
    season_filter=None,
    ep_filter=None,
    stem_titles: list = None,
) -> list:
    """Uses Drive-Index POST /:search + /:id2path for instant global or path-scoped lookups."""
    sid = str(source["id"])
    ginfo = _HI_GDI_SOURCES.get(sid) or {}
    base_url = ginfo.get("base_url") or str(source.get("base_url") or "").rstrip("/")
    global_mode = _hi_is_global_root(raw_paths)

    drives = []
    allowed_prefixes = []
    for rp in (raw_paths or ["/"]):
        d_idx, inn = _hi_parse_drive_path(rp)
        if d_idx not in drives:
            drives.append(d_idx)
        if not global_mode and inn != "/":
            allowed_prefixes.append(unquote(inn).rstrip("/").lower() + "/")
    if not drives:
        drives = [ginfo.get("drive") or "0"]

    stems = [t for t in (stem_titles or []) if len(t) >= 4]
    search_terms = list(dict.fromkeys(
        [t for t in ([*(norm_titles[:1]), *(stems[:1]), *(norm_titles[1:2])]) if len(t) >= 2]
    ))[:2]
    if not search_terms:
        return []

    _SEQ_NEXT_RE = re.compile(r"^(?:ii|iii|iv|v|vi|2|3|4|5|part\s*\d|chapter\s*\d|vol\s*\d)\b")
    _SERIES_TAIL_RE = re.compile(r"(?:\s+(?:(?:season|s)\s*0*\d{1,2}|complete|full|batch|pack))+$", re.I)
    _HAS_EP_RE = re.compile(r"(?:\bS\d{1,2}[\s._-]*E\d{1,3}\b|\b(?:ep|episode)[\s._-]*\d{1,3}\b|\b\d{1,2}x\d{1,3}\b)", re.I)
    _EP_RANGE_RE = re.compile(r"\bE\d{1,3}[\s._-]*[-–~][\s._-]*E?\d{1,3}\b", re.I)

    def _title_ok(fname: str, folder_hint: str = "", in_matched_folder: bool = False) -> bool:
        p = _video_parse_release_info(fname, caption=folder_hint, source_category="auto")
        f_nt = _hi_norm_title(p.get("clean_title") or fname)
        f_yr = int(p.get("year") or 0)
        exact_hit = any(f_nt == nt or f_nt == (nt[4:] if nt.startswith("the ") else f"the {nt}") for nt in norm_titles)

        if req_type == "movie":
            if (
                p.get("episode") is not None
                or p.get("season") is not None
                or bool(_HAS_EP_RE.search(fname))
                or bool(_HI_DIR_SERIES_RE.search(fname))
            ):
                return False

        if req_type != "movie":
            f_nt_base = _SERIES_TAIL_RE.sub("", f_nt).strip() or f_nt
            series_cands = [f_nt] if f_nt_base == f_nt else [f_nt, f_nt_base]
            exact_hit = any(
                c == nt or c == (nt[4:] if nt.startswith("the ") else f"the {nt}")
                for c in series_cands for nt in norm_titles
            )
            if not in_matched_folder and not exact_hit:
                if not any(
                    c == st or c == (st[4:] if st.startswith("the ") else f"the {st}")
                    for c in series_cands for st in stems
                ):
                    return False
            if ep_filter is not None:
                if fname.lower().endswith(".zip") and (not _HAS_EP_RE.search(fname) or bool(_EP_RANGE_RE.search(fname))):
                    s_nums = {
                        int(x) for x in re.findall(r"\b(?:s|season)[\s._-]*0*(\d{1,2})(?!\d)", fname, re.I)
                    }
                    if s_nums:
                        return int(season_filter or 1) in s_nums
                    return int(season_filter or 1) == 1 or "complete" in fname.lower()
                if not _hi_episode_matches(fname, season_filter or 1, ep_filter):
                    return False
            return True

        if exact_hit:
            return not (year and f_yr and abs(f_yr - int(year)) > 1)

        # Year-locked match for 'Title: Subtitle' <-> 'Title (Year)' (e.g. Ramayana 2026)
        if year and f_yr and abs(f_yr - int(year)) <= 1:
            if any(f_nt == st or f_nt == (st[4:] if st.startswith("the ") else f"the {st}") for st in stems):
                return True
            for nt in norm_titles:
                if len(nt) >= 5 and f_nt.startswith(nt + " "):
                    tail = f_nt[len(nt) + 1:]
                    if not _SEQ_NEXT_RE.match(tail):
                        return True
        return False

    def _path_allowed(full_rel_path: str) -> bool:
        if global_mode or not allowed_prefixes:
            return True
        low_p = unquote(full_rel_path).lower()
        return any(low_p.startswith(pref) for pref in allowed_prefixes)

    found = []
    seen_urls = set()

    for drive_idx in drives[:2]:
        search_res = await asyncio.gather(
            *(_hi_gdi_search(source, base_url, drive_idx, q) for q in search_terms),
            return_exceptions=True,
        )

        video_hits = []
        folder_hits = []
        seen_ids = set()
        for res in search_res:
            if not isinstance(res, list):
                continue
            for f in res:
                fid = str(f.get("id") or "").strip()
                name = str(f.get("name") or "").strip()
                if not fid or not name or fid in seen_ids:
                    continue
                seen_ids.add(fid)
                mime = str(f.get("mimeType") or "").lower()
                if "folder" in mime:
                    n_dir = _hi_norm_title(name)
                    if any(nt in n_dir for nt in (norm_titles + stems)):
                        folder_hits.append(f)
                elif _hi_is_video_name(name) and _title_ok(name):
                    video_hits.append(f)

        video_hits.sort(key=lambda x: int(x.get("size") or 0), reverse=True)
        top_vids = video_hits[:8]
        v_paths = await asyncio.gather(
            *(_hi_gdi_id2path(source, base_url, drive_idx, f["id"]) for f in top_vids),
            return_exceptions=True,
        )
        for f, rel_p in zip(top_vids, v_paths):
            if not isinstance(rel_p, str) or not rel_p.startswith("/") or not _path_allowed(rel_p):
                continue
            full_url = f"{base_url.rstrip('/')}/{drive_idx}:{_hi_gdi_encode_path(rel_p)}"
            if full_url in seen_urls:
                continue
            seen_urls.add(full_url)
            folder_p = rel_p.rsplit("/", 1)[0].strip("/")
            found.append({
                "source_id": sid,
                "source_name": source.get("name") or "HTTP Index",
                "proxied_override": source.get("proxied_playback"),
                "filename": str(f.get("name") or rel_p.rsplit("/", 1)[-1]),
                "url": full_url,
                "size_bytes": int(f.get("size") or 0),
                "folder_path": f"{drive_idx}:/{folder_p}" if folder_p else f"{drive_idx}:",
            })

        if folder_hits and (len(found) < 2 or req_type != "movie"):
            f_paths = await asyncio.gather(
                *(_hi_gdi_id2path(source, base_url, drive_idx, f["id"]) for f in folder_hits[:3]),
                return_exceptions=True,
            )
            valid_frels = [
                fp for fp in f_paths
                if isinstance(fp, str) and fp.startswith("/") and _path_allowed(fp + "/")
            ]
            sub_lists = await asyncio.gather(
                *(_hi_gdi_post_list(source, base_url, drive_idx, fp + "/", max_pages=1) for fp in valid_frels),
                return_exceptions=True,
            )
            season_subs = []
            for f_rel, sub_files in zip(valid_frels, sub_lists):
                if not isinstance(sub_files, list):
                    continue
                for sf in sub_files:
                    sname = str(sf.get("name") or "").strip()
                    smime = str(sf.get("mimeType") or "").lower()
                    if not sname:
                        continue
                    if "folder" in smime:
                        if req_type != "movie" and season_filter is not None:
                            sm = _HI_SEASON_DIR_RE.search(sname)
                            if sm and int(sm.group(1)) == int(season_filter):
                                season_subs.append(f"{f_rel.rstrip('/')}/{sname}/")
                        continue
                    if not _hi_is_video_name(sname) or not _title_ok(sname, folder_hint=f_rel, in_matched_folder=True):
                        continue
                    file_rel = f"{f_rel.rstrip('/')}/{sname}"
                    full_url = f"{base_url.rstrip('/')}/{drive_idx}:{_hi_gdi_encode_path(file_rel)}"
                    if full_url in seen_urls:
                        continue
                    seen_urls.add(full_url)
                    found.append({
                        "source_id": sid,
                        "source_name": source.get("name") or "HTTP Index",
                        "proxied_override": source.get("proxied_playback"),
                        "filename": sname,
                        "url": full_url,
                        "size_bytes": int(sf.get("size") or 0),
                        "folder_path": f"{drive_idx}:/{f_rel.strip('/')}",
                    })
            if season_subs:
                ep_lists = await asyncio.gather(
                    *(_hi_gdi_post_list(source, base_url, drive_idx, sd, max_pages=1) for sd in season_subs[:2]),
                    return_exceptions=True,
                )
                for s_dir, ep_files in zip(season_subs[:2], ep_lists):
                    if not isinstance(ep_files, list):
                        continue
                    for ef in ep_files:
                        ename = str(ef.get("name") or "").strip()
                        if "folder" in str(ef.get("mimeType") or "").lower() or not _hi_is_video_name(ename):
                            continue
                        if not _title_ok(ename, folder_hint=s_dir, in_matched_folder=True):
                            continue
                        file_rel = f"{s_dir.rstrip('/')}/{ename}"
                        full_url = f"{base_url.rstrip('/')}/{drive_idx}:{_hi_gdi_encode_path(file_rel)}"
                        if full_url in seen_urls:
                            continue
                        seen_urls.add(full_url)
                        found.append({
                            "source_id": sid,
                            "source_name": source.get("name") or "HTTP Index",
                            "proxied_override": source.get("proxied_playback"),
                            "filename": ename,
                            "url": full_url,
                            "size_bytes": int(ef.get("size") or 0),
                            "folder_path": f"{drive_idx}:/{s_dir.strip('/')}",
                        })
    return found


async def _hi_finalize_entries(found: list, req_type: str = "movie", season_filter=None, ep_filter=None) -> list:
    """Groups split parts (.001/.002/...) per folder and unwraps .zip/.iso entries."""
    if not found:
        return []
    singles, split_groups = [], {}
    for it in found:
        sp = _v_parse_split_info(it["filename"], "")
        if not sp:
            singles.append(it)
            continue
        nkey, pnum, stripped, _iz = sp
        split_groups.setdefault((it["folder_path"], nkey), []).append((pnum, stripped, it))

    for (_fp, _nk), grp in split_groups.items():
        by_num = {}
        for pnum, stripped, it in grp:
            by_num.setdefault(pnum, (stripped, it))
        nums = sorted(by_num.keys())
        if len(nums) < 2 or nums != list(range(1, len(nums) + 1)):
            continue
        stripped, first_it = by_num[1]
        parts_map, cum = [], 0
        for n in nums:
            pit = by_num[n][1]
            psz = int(pit.get("size_bytes") or 0)
            if psz <= 0:
                parts_map = []
                break
            parts_map.append({"url": pit["url"], "start": cum, "end": cum + psz, "size": psz})
            cum += psz
        if len(parts_map) >= 2:
            singles.append({**first_it, "filename": stripped, "size_bytes": cum, "parts": parts_map})

    async def _safe_unwrap(it: dict) -> list:
        try:
            return await asyncio.wait_for(
                _hi_unwrap_entry(it, req_type=req_type, season_filter=season_filter, ep_filter=ep_filter),
                timeout=8.5,
            )
        except Exception as exc:
            logger.warning(f"📀 [HttpIndex] Unwrap skipped for '{it.get('filename')}': {type(exc).__name__}")
            return [] if str(it.get("filename") or "").lower().endswith(".zip") else [it]

    unwrapped = await asyncio.gather(*(_safe_unwrap(it) for it in singles), return_exceptions=True)
    final = []
    for res in unwrapped:
        if isinstance(res, list):
            final.extend(res)
    if req_type != "movie" and ep_filter is not None:
        final = [
            it for it in final
            if _hi_episode_matches(it["filename"], season_filter or 1, ep_filter)
        ]
    return final

async def _hi_collect_source_files(
    source: dict,
    req_type: str,
    norm_titles: list,
    year=None,
    season_filter=None,
    ep_filter=None,
    stem_titles: list = None,
) -> list:
    """Returns list of dicts: {source_name, proxied_override, filename, url, size_bytes, folder_path}."""
    raw_paths = source.get("movie_paths") or ["/"] if req_type == "movie" else source.get("series_paths") or ["/"]
    global_mode = _hi_is_global_root(raw_paths)

    # Auto-detect Worker/Drive Index API on cold cache (works on workers.dev & custom domains)
    sid = str(source.get("id") or "")
    probe_path = raw_paths[0] if raw_paths else "/"
    if sid not in _HI_GDI_SOURCES and (sid, probe_path) not in _HI_ROOT_CACHE:
        try:
            await _hi_get_root_index(source, probe_path, force=False)
        except Exception:
            pass
    if sid in _HI_GDI_SOURCES:
        gdi_found = await _hi_collect_gdi_files(
            source, req_type, norm_titles, raw_paths,
            year=year, season_filter=season_filter, ep_filter=ep_filter,
            stem_titles=stem_titles,
        )
        return await _hi_finalize_entries(
            gdi_found, req_type=req_type, season_filter=season_filter, ep_filter=ep_filter
        )
    paths = ["/"] if global_mode else raw_paths
    found = []
    seen_urls = set()
    expanded_roots = set()

    async def _scan_path(rel_path: str, allow_expand: bool = True):
        try:
            idx = await _hi_get_root_index(source, rel_path, force=False)
        except Exception as exc:
            logger.debug(f"[HttpIndex] Failed loading {source.get('name')} {rel_path}: {exc}")
            return

        # In global mode (or when a configured path is a category/drive shell with 0 direct matches),
        # fan out into its indexed subdirectories once (capped for latency).
        if allow_expand and (global_mode or (not idx.get("files") and not _hi_match_root_dirs(idx, norm_titles, year=year, is_series=(req_type != "movie")))):
            subdirs = idx.get("subdirs") or []
            if subdirs and rel_path not in expanded_roots:
                expanded_roots.add(rel_path)
                filtered_subs = []
                for s_name, s_url in subdirs:
                    s_low = unquote(s_name).lower()
                    if req_type == "movie" and _HI_SERIES_HINT_RE.search(s_low) and not _HI_MOVIE_HINT_RE.search(s_low):
                        continue
                    if req_type == "series" and _HI_MOVIE_HINT_RE.search(s_low) and not _HI_SERIES_HINT_RE.search(s_low):
                        continue
                    filtered_subs.append((s_name, s_url))
                cap = 20 if global_mode else 8
                sub_sem = asyncio.Semaphore(4)

                async def _scan_sub(s_u: str):
                    async with sub_sem:
                        await _scan_path(urlparse(s_u).path or "/", allow_expand=False)

                await asyncio.gather(*(_scan_sub(s_url) for _, s_url in filtered_subs[:cap]), return_exceptions=True)

        # 1. Check loose root-level video files (e.g. files placed directly in /movies/)
        for f_nt, f_yr, fname, furl, fsz in idx.get("files") or []:
            if furl in seen_urls:
                continue
            if f_nt in norm_titles and (not year or not f_yr or abs(f_yr - year) <= 1):
                if req_type == "movie" and _HI_DIR_SERIES_RE.search(fname):
                    continue
                if req_type == "series" and ep_filter is not None and not _hi_episode_matches(fname, season_filter or 1, ep_filter):
                    continue
                seen_urls.add(furl)
                found.append({
                    "source_id": source.get("id"),
                    "source_name": source.get("name") or "HTTP Index",
                    "proxied_override": source.get("proxied_playback"),
                    "filename": fname,
                    "url": furl,
                    "size_bytes": fsz,
                    "folder_path": rel_path.strip("/"),
                })

        # 2. Match directories for this title and walk folder-within-folder recursively (BFS)
        dirs = _hi_match_root_dirs(idx, norm_titles, year=year, is_series=(req_type != "movie"))
        for _yr, dir_name, dir_url in dirs:
            queue = [(dir_url, f"{rel_path.strip('/')}/{dir_name}".strip("/"), 0)]
            seen_dirs = {dir_url}
            visited_dirs = 0
            while queue and visited_dirs < 24:
                cur_url, cur_fp, depth = queue.pop(0)
                visited_dirs += 1
                try:
                    rows = await _hi_get_subdir_rows(cur_url, source=source)
                except Exception:
                    continue

                child_dirs = []
                for name, furl, is_dir, fsz in rows:
                    if is_dir:
                        if furl not in seen_dirs:
                            child_dirs.append((name, furl))
                        continue
                    if not _hi_is_video_name(name) or furl in seen_urls:
                        continue
                    if req_type == "movie" and _HI_DIR_SERIES_RE.search(name):
                        continue
                    if req_type != "movie" and ep_filter is not None:
                        if not name.lower().endswith(".zip") and not _hi_episode_matches(name, season_filter or 1, ep_filter, inner_path=cur_fp):
                            continue
                    seen_urls.add(furl)
                    found.append({
                        "source_id": source.get("id"),
                        "source_name": source.get("name") or "HTTP Index",
                        "proxied_override": source.get("proxied_playback"),
                        "filename": name,
                        "url": furl,
                        "size_bytes": fsz,
                        "folder_path": cur_fp,
                    })

                if depth >= 8 or not child_dirs:
                    continue

                # Prune wrong-season folders when looking for a specific season, keep quality/codec subfolders
                next_dirs = []
                if req_type != "movie" and season_filter is not None:
                    season_matched = []
                    non_season = []
                    for cname, curl in child_dirs:
                        sm = _HI_SEASON_DIR_RE.search(cname)
                        if sm:
                            if int(sm.group(1)) == int(season_filter):
                                season_matched.append((cname, curl))
                        else:
                            non_season.append((cname, curl))
                    next_dirs = season_matched if season_matched else non_season
                else:
                    next_dirs = child_dirs

                for cname, curl in next_dirs[:10]:
                    if curl not in seen_dirs:
                        seen_dirs.add(curl)
                        queue.append((curl, f"{cur_fp}/{cname}".strip("/"), depth + 1))

    await asyncio.gather(*(_scan_path(p, allow_expand=True) for p in paths), return_exceptions=True)
    return await _hi_finalize_entries(
        found, req_type=req_type, season_filter=season_filter, ep_filter=ep_filter
    )
    
def _hi_format_stream_card(entry: dict, req_type: str, base_id: str, addon_name: str, preset: str, base_url: str = "") -> dict:
    fname = entry["filename"]
    sz_bytes = int(entry.get("size_bytes") or 0)
    sz_str = _v_pretty_size(sz_bytes)
    src_name = entry.get("source_name") or "HTTP Index"
    folder_path = entry.get("folder_path") or ""

    parsed = _video_parse_release_info(fname, caption=folder_path, source_category=("movie" if req_type == "movie" else "series"))
    res = parsed.get("resolution") or "HD"
    hdr = parsed.get("hdr")
    hdr_tag = f" • {hdr}" if hdr else ""
    langs = parsed.get("languages") or []
    lang_emojis = " / ".join(dict.fromkeys(_V_LANG_EMOJI_MAP.get(l, "") for l in langs if _V_LANG_EMOJI_MAP.get(l)))
    vis_str = " | ".join(parsed.get("visual_tags") or ([] if not hdr else [hdr]))
    badges = ["📝 ESub"] if parsed.get("subbed") else []

    if preset == "prism":
        res_map = {"2160p": "🔥 4K UHD", "1440p": "✨ QHD", "1080p": "🚀 FHD", "720p": "💿 HD", "480p": "📺 SD", "SD": "📺 SD"}
        s_name = f"{res_map.get(res, res)}{hdr_tag}"
        r1 = " | ".join(x for x in [f"🎥 {parsed['rip']}" if parsed.get("rip") else "", f"📺 {vis_str}" if vis_str else "", f"🎞️ {parsed['vcodec']}" if parsed.get("vcodec") else ""] if x)
        r2 = " | ".join(x for x in [f"🎧 {parsed['audio']}" if parsed.get("audio") else "", f"🗣️ {lang_emojis or ', '.join(langs)}" if langs else ""] if x)
        r3 = " | ".join(x for x in [f"📦 {sz_str}", f"📡 {src_name}", *badges] if x)
        desc = "\n".join(x for x in [r1, r2, r3, f"📁 {fname}"] if x)
    elif preset == "torrentio":
        s_name = f"{addon_name} {res}\n{vis_str}" if vis_str else f"{addon_name} {res}"
        meta_line = " ".join(x for x in [f"💾 {sz_str}", f"⚙️ {src_name}", *badges] if x)
        desc = "\n".join(x for x in [fname, meta_line, lang_emojis or (", ".join(langs) if langs else "")] if x)
    elif preset == "minimalistic":
        res_map = {"2160p": "✨ 4K", "1440p": "📀 2K", "1080p": "🧿 1080p", "720p": "💿 720p"}
        s_name = f"{res_map.get(res, res)} ⚡\n{(parsed.get('rip') or '').upper()}".strip()
        r1 = " • ".join(x for x in [f"🔆 {vis_str}" if vis_str else "", f"🔊 {parsed['audio']}" if parsed.get("audio") else ""] if x)
        r2 = " • ".join(x for x in [f"📦 {sz_str}", *badges] if x)
        r3 = f"🌎 {' • '.join(langs)}" if langs else ""
        desc = "\n".join(x for x in [r1, r2, r3] if x)
    elif preset == "torbox":
        s_name = f"{addon_name} ({res})"
        desc = "\n".join(x for x in [
            f"Quality: {' • '.join(x for x in [parsed.get('rip'), parsed.get('vcodec'), vis_str] if x) or res}",
            f"Name: {fname}",
            f"Size: {sz_str} | Source: {src_name}",
            f"Languages: {', '.join(langs)}" if langs else "",
        ] if x)
    elif preset == "lightgdrive":
        s_name = f"[{addon_name}⚡] {res}{hdr_tag}"
        r1 = " • ".join(x for x in [f"🎥 {parsed['rip']}" if parsed.get("rip") else "", f"🎞️ {parsed['vcodec']}" if parsed.get("vcodec") else ""] if x)
        r2 = " • ".join(x for x in [f"📺 {vis_str}" if vis_str else "", f"🎧 {parsed['audio']}" if parsed.get("audio") else ""] if x)
        r3 = " • ".join(x for x in [f"📦 {sz_str}", f"🔍 {src_name}", *badges] if x)
        r4 = f"🌐 {lang_emojis or ', '.join(langs)}" if langs else ""
        desc = "\n".join(x for x in [r1, r2, r3, r4] if x)
    else:
        s_name = f"[{addon_name}] {res}{hdr_tag}"
        line1 = [x for x in [
            f"🎬 {parsed['rip']}" if parsed.get("rip") else "",
            f"🎞️ {parsed['vcodec']}" if parsed.get("vcodec") else "",
            f"💾 {sz_str}",
            f"📡 {parsed['network']}" if parsed.get("network") else "",
            *badges,
        ] if x]
        line2 = [x for x in [
            f"📺 {vis_str}" if vis_str else "",
            f"🎧 {parsed['audio']}" if parsed.get("audio") else "",
            f"🌐 {', '.join(langs)}" if langs else "",
            f"📢 {src_name}",
        ] if x]
        rows = [" | ".join(line1)]
        if line2:
            rows.append(" | ".join(line2))
        rows.append(f"📁 {fname}")
        desc = "\n".join(rows)

    cfg = HTTP_INDEX_STATE.get("config") or {}
    use_proxy = entry.get("proxied_override")
    if use_proxy is None:
        use_proxy = bool(cfg.get("proxied_playback", False))

    unwrap_tok = entry.get("unwrap_token")
    if unwrap_tok:
        spec = entry.get("unwrap_spec") or _HI_PROXY_REGISTRY.get(unwrap_tok)
        if spec:
            _HI_PROXY_REGISTRY.set(unwrap_tok, spec)
        loc_line = f"📂 /{folder_path}\n" if folder_path else ""

        # 1. Offload contiguous .iso, STORED .zip, and .001 splits to CF Worker /vmap (0% VPS BW)
        if (
            spec
            and int(spec.get("method") or 0) == 0
            and int(spec.get("outer_method") or 0) == 0
            and not spec.get("slices")
        ):
            wp = (globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)) if _tenant_allows_shared_workers() else None
            if wp is not None:
                u_src = _hi_get_source_by_id(spec.get("source_id") or entry.get("source_id"))
                vparts = [
                    {
                        "u": p["url"],
                        "l": int(p.get("size") or 0),
                        "h": _hi_http_headers(p["url"], source=u_src),
                    }
                    for p in (spec.get("parts") or [])
                ]
                cf_vmap = None
                for _feat in ("stremio", "direct_stream"):
                    cf_vmap = wp.build_virtual_stream_url(
                        parts=vparts,
                        total_size=int(spec.get("size") or sz_bytes),
                        inner_offset=int(spec.get("offset") or 0),
                        filename=fname,
                        mime=spec.get("mime") or "video/x-matroska",
                        compression_method=0,
                        feature=_feat,
                        ttl=43200,
                        count_dispatch=False,
                    )
                    if cf_vmap:
                        break
                if cf_vmap:
                    card_desc = f"⚡ {src_name} CF Edge Unwrapped • 0 Server BW\n{loc_line}{desc}"
                    return {
                        "_rank": _video_quality_rank(parsed),
                        "_size": sz_bytes,
                        "name": f"⚡📀 {s_name}",
                        "title": card_desc,
                        "description": card_desc,
                        "url": cf_vmap,
                        "behaviorHints": {
                            "bingeGroup": f"httpidx-cf-vmap-{base_id}-{res}",
                            "filename": fname,
                            "videoSize": sz_bytes,
                            "notWebReady": True,
                        },
                    }

        # 2. Fallback to VPS /http-unwrap/ (DEFLATE ZIPs, fragmented ISO slices, or Worker Pool OFF)
        if base_url:
            safe_fn = quote(fname, safe="-_.~(),'!+;=@")
            final_url = f"{base_url.rstrip('/')}/http-unwrap/{unwrap_tok}/{safe_fn}"
            card_desc = f"📀 {src_name} Unwrapped\n{loc_line}{desc}"
            return {
                "_rank": _video_quality_rank(parsed),
                "_size": sz_bytes,
                "name": f"📀 {s_name}",
                "title": card_desc,
                "description": card_desc,
                "url": final_url,
                "behaviorHints": {
                    "bingeGroup": f"httpidx-unwrap-{base_id}-{res}",
                    "filename": fname,
                    "videoSize": sz_bytes,
                    "notWebReady": True,
                },
            }

    src = _hi_get_source_by_id(entry.get("source_id"))
    auth_hdrs = _hi_source_headers(src)
    if auth_hdrs:
        ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else "mkv"
        mime_t = VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska")
        is_web_ready = fname.lower().endswith((".mp4", ".webm")) and not any(
            t in str(parsed.get("audio") or "").lower() for t in ("ac3", "dd+", "dts", "truehd", "atmos")
        )
        loc_line = f"📂 /{folder_path}\n" if folder_path else ""

        # 1. Try Cloudflare Worker /http edge first (0% VPS bandwidth)
        wp = (globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)) if _tenant_allows_shared_workers() else None
        if wp is not None:
            cf_u = None
            for _feat in ("stremio", "direct_stream"):
                cf_u = wp.build_http_stream_url(
                    target_url=entry["url"],
                    headers=_hi_http_headers(entry["url"], source=src),
                    filename=fname,
                    mime=mime_t,
                    file_size=sz_bytes,
                    feature=_feat,
                    ttl=43200,
                    count_dispatch=False,
                )
                if cf_u:
                    break
            if cf_u:
                card_desc = f"⚡ {src_name} CF Edge Auth • 0 Server BW\n{loc_line}{desc}"
                return {
                    "_rank": _video_quality_rank(parsed),
                    "_size": sz_bytes,
                    "name": f"⚡ {s_name}",
                    "title": card_desc,
                    "description": card_desc,
                    "url": cf_u,
                    "behaviorHints": {
                        "bingeGroup": f"httpidx-cf-auth-{base_id}-{res}",
                        "filename": fname,
                        "videoSize": sz_bytes,
                        "notWebReady": not is_web_ready,
                    },
                }

        # 2. Worker Pool OFF -> Route Bearer auth via headerless server proxy (works on iOS Nuvio / mpv); Basic uses embedded creds
        auth_mode_l = str((src or {}).get("auth_mode") or "").strip().lower()
        if auth_mode_l == "bearer" and base_url:
            tok = hashlib.md5(f"auth:{entry['url']}".encode()).hexdigest()[:16]
            _HI_PROXY_REGISTRY.set(tok, {
                "source_id": entry.get("source_id"),
                "parts": [{"url": entry["url"], "start": 0, "end": sz_bytes, "size": sz_bytes}],
                "size": sz_bytes,
                "mime": mime_t,
                "offset": 0,
                "method": 0,
            })
            safe_fn = quote(fname, safe="-_.~(),'!+;=@")
            card_desc = f"🔐 {src_name} Auth Proxy • Universal\n{loc_line}{desc}"
            return {
                "_rank": _video_quality_rank(parsed),
                "_size": sz_bytes,
                "name": f"🌐 {s_name}",
                "title": card_desc,
                "description": card_desc,
                "url": f"{base_url.rstrip('/')}/http-unwrap/{tok}/{safe_fn}",
                "behaviorHints": {
                    "bingeGroup": f"httpidx-auth-{base_id}-{res}",
                    "filename": fname,
                    "videoSize": sz_bytes,
                    "notWebReady": not is_web_ready,
                },
            }

        direct_url = entry["url"]
        if auth_mode_l == "basic":
            sec = str((src or {}).get("auth_secret") or "").strip()
            if ":" in sec:
                u_part, p_part = sec.split(":", 1)
                sp_u = urlsplit(direct_url)
                host_only = sp_u.netloc.rsplit("@", 1)[-1]
                direct_url = urlunsplit((
                    sp_u.scheme,
                    f"{quote(u_part, safe='')}:{quote(p_part, safe='')}@{host_only}",
                    sp_u.path,
                    sp_u.query,
                    "",
                ))
        card_desc = f"🔐 {src_name} Direct Auth • 0 Server BW\n{loc_line}{desc}"
        return {
            "_rank": _video_quality_rank(parsed),
            "_size": sz_bytes,
            "name": f"🌐 {s_name}",
            "title": card_desc,
            "description": card_desc,
            "url": direct_url,
            "behaviorHints": {
                "bingeGroup": f"httpidx-auth-{base_id}-{res}",
                "filename": fname,
                "videoSize": sz_bytes,
                "notWebReady": not is_web_ready,
            },
        }

    final_url = entry["url"]
    is_cf = False
    if use_proxy and not auth_hdrs:
        wp = (globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)) if _tenant_allows_shared_workers() else None
        if wp is not None:
            ext = fname.rsplit(".", 1)[-1].lower() if "." in fname else "mkv"
            cf_u = None
            for _feat in ("stremio", "direct_stream"):
                cf_u = wp.build_http_stream_url(
                    target_url=final_url,
                    filename=fname,
                    mime=VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska"),
                    file_size=sz_bytes,
                    feature=_feat,
                    ttl=43200,
                    count_dispatch=False,
                )
                if cf_u:
                    break
            if cf_u:
                final_url = cf_u
                is_cf = True

    loc_line = f"📂 /{folder_path}\n" if folder_path else ""
    hdr_prefix = f"⚡ {src_name} CF Edge • 0 Server BW\n" if is_cf else f"🌐 {src_name} Direct • 0 Server BW\n"
    card_name = f"⚡ {s_name}" if is_cf else f"🌐 {s_name}"
    card_desc = f"{hdr_prefix}{loc_line}{desc}"

    is_web_ready = fname.lower().endswith((".mp4", ".webm")) and not any(
        t in str(parsed.get("audio") or "").lower() for t in ("ac3", "dd+", "dts", "truehd", "atmos")
    )
    rank = _video_quality_rank(parsed)

    parsed_origin = urlparse(entry["url"])
    origin_referer = f"{parsed_origin.scheme}://{parsed_origin.netloc}/"
    behavior_hints = {
        "bingeGroup": f"httpidx-{base_id}-{res}",
        "filename": fname,
        "videoSize": sz_bytes,
        "notWebReady": True if not is_cf else (not is_web_ready),
    }
    if not is_cf and auth_hdrs:
        behavior_hints["proxyHeaders"] = {"request": {"Referer": origin_referer, **auth_hdrs}}

    return {
        "_rank": rank,
        "_size": sz_bytes,
        "name": card_name,
        "title": card_desc,
        "description": card_desc,
        "url": final_url,
        "behaviorHints": behavior_hints,
    }

async def http_index_lookup_streams(
    req_type: str,
    base_id: str,
    season_filter=None,
    ep_filter=None,
    addon_name: str = "Destiny TG",
    preset: str = "gdrive",
    base_url: str = "",
) -> list:
    cfg = HTTP_INDEX_STATE.get("config") or {}
    if not cfg.get("enabled", False):
        return []
    sources = [s for s in (cfg.get("sources") or []) if s.get("enabled", True) and s.get("base_url")]
    if not sources:
        return []

    t0 = time.monotonic()
    ck = f"{req_type}::{base_id}::{season_filter or 0}::{ep_filter or 0}::{','.join(s['id'] for s in sources)}"
    cached_res = _HI_STREAM_CACHE.get(ck)
    if cached_res and (time.time() - cached_res["ts"]) < float(cached_res.get("ttl", 300)):
        entries = cached_res["entries"]
    else:
        meta = await _hi_resolve_id_meta(req_type, base_id)
        title = (meta.get("title") or "").strip()
        if not title:
            logger.info(f"🌐 [HttpIndex] {req_type} {base_id} -> unresolved title (check TMDB key if tmdb: ID)")
            return []

        year = meta.get("year")
        norm_titles, stem_titles = _hi_expand_titles([title, *(meta.get("alts") or [])])
        if not norm_titles:
            return []

        now_ts = time.time()
        active_sources = [
            s for s in sources
            if float(_HI_SRC_COOLDOWN.get(str(s["id"])) or 0.0) <= now_ts
        ]
        if not active_sources:
            # All sources in cooldown — probe all anyway so recovery isn't blocked
            active_sources = list(sources)

        async def _safe_src(s):
            try:
                return await _hi_collect_source_files(
                    s, req_type, norm_titles, year=year,
                    season_filter=season_filter, ep_filter=ep_filter,
                    stem_titles=stem_titles,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"🌐 [HttpIndex] Source '{s.get('name')}' failed for {base_id}: {type(exc).__name__}: {exc}")
                return []

        # Harvest every fast source within 2.8s (safely under video_addon's 3.5s outer cap) and cool down stragglers
        budget_s = max(1.5, min(3.0, float(os.environ.get("HTTP_INDEX_STREAM_TIMEOUT", "3.5") or 3.5) - 0.7))
        task_to_src = {asyncio.create_task(_safe_src(s)): s for s in active_sources}
        done, pending = await asyncio.wait(task_to_src.keys(), timeout=budget_s)
        for pt in pending:
            s_slow = task_to_src[pt]
            _HI_SRC_COOLDOWN[str(s_slow["id"])] = time.time() + 180.0
            pt.cancel()
            logger.info(f"⏳ [HttpIndex] Slow source '{s_slow.get('name')}' >{budget_s:.1f}s on {base_id} — skipped & cooled down 3m")
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        entries = []
        seen_keys = set()
        for dt in done:
            try:
                res = dt.result()
            except Exception:
                res = []
            if isinstance(res, list):
                for item in res:
                    dk = (item["url"], item.get("unwrap_token") or "")
                    if dk not in seen_keys:
                        seen_keys.add(dk)
                        entries.append(item)
        _HI_STREAM_CACHE.set(ck, {"ts": time.time(), "ttl": 300 if entries else 90, "entries": entries})
        logger.info(
            f"🌐 [HttpIndex] {req_type} {base_id} ('{title}') -> {len(entries)} stream(s) "
            f"({len(done)}/{len(active_sources)} sources in {time.monotonic() - t0:.2f}s)"
        )

    if not entries:
        return []

    cards = [_hi_format_stream_card(e, req_type, base_id, addon_name, preset, base_url=base_url) for e in entries]
    cards.sort(key=lambda c: (-c["_rank"], -c["_size"]))
    max_n = int(cfg.get("max_streams_per_query") or 15)
    return [{k: v for k, v in c.items() if not k.startswith("_")} for c in cards[:max_n]]


async def refresh_http_indexes(source_id: str = None) -> dict:
    if HTTP_INDEX_STATE["refreshing"]:
        return {"status": "already_refreshing", "message": "HTTP Index refresh already running."}
    cfg = HTTP_INDEX_STATE.get("config") or await db.get_http_index_config()
    targets = [
        s for s in (cfg.get("sources") or [])
        if (s["id"] == source_id if source_id else s.get("enabled", True)) and s.get("base_url")
    ]
    if not targets:
        return {"status": "error", "message": "No enabled HTTP index sources found."}

    HTTP_INDEX_STATE["refreshing"] = True
    HTTP_INDEX_STATE["last_error"] = ""
    total_entries = 0
    errors = []
    try:
        for src in targets:
            all_paths = list(dict.fromkeys((src.get("movie_paths") or ["/"]) + (src.get("series_paths") or ["/"])))
            visited = set()
            warmed_n = 0

            async def _warm_path(path_str: str, depth: int = 0):
                nonlocal total_entries, warmed_n
                if path_str in visited or warmed_n >= 24:
                    return
                visited.add(path_str)
                warmed_n += 1
                res = await _hi_get_root_index(src, path_str, force=True)
                total_entries += int(res.get("entries") or 0)
                subdirs = res.get("subdirs") or []
                has_loose = bool(res.get("files"))
                if depth < 2 and not has_loose and 0 < len(subdirs) <= 30:
                    should_descend = _hi_is_global_root([path_str]) or all(
                        _hi_is_category_folder(sn) for sn, _ in subdirs[:6]
                    )
                    if should_descend:
                        for _sname, surl in subdirs[:12]:
                            sp = urlparse(surl).path or "/"
                            if sp not in visited and warmed_n < 24:
                                try:
                                    await _warm_path(sp, depth=depth + 1)
                                except Exception:
                                    pass

            for p in all_paths:
                try:
                    await _warm_path(p, depth=0)
                except Exception as exc:
                    errors.append(f"{src.get('name')} {p}: {exc}")
        _HI_CAT_META_CACHE.clear()
        _HI_CACHE_VER[0] += 1
        HTTP_INDEX_STATE["last_refresh_at"] = int(time.time())
        HTTP_INDEX_STATE["last_error"] = "; ".join(errors[:3])
        if errors and total_entries == 0:
            return {"status": "error", "message": "; ".join(errors[:2])}
        msg = f"Cached {total_entries:,} directory entries in RAM."
        if errors:
            msg += f" ({len(errors)} path warning(s))"
        return {"status": "success", "message": msg, "total_entries": total_entries}
    finally:
        HTTP_INDEX_STATE["refreshing"] = False
        gc.collect()

async def ensure_http_index_tenant_loaded(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        if HTTP_INDEX_STATE.get("initialized"):
            return
        HTTP_INDEX_STATE["initialized"] = True
        cfg = await db.get_http_index_config()
        HTTP_INDEX_STATE["config"] = cfg
        if cfg.get("enabled") and (cfg.get("sources") or []):
            create_tenant_task(uid, refresh_http_indexes())
    finally:
        reset_tenant_uid(tok)


async def reload_user_http_index_state(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        _HI_ROOT_CACHE.clear()
        _HI_STREAM_CACHE.clear()
        _HI_META_CACHE.clear()
        _HI_GDI_SOURCES.clear()
        HTTP_INDEX_STATE["initialized"] = True
        cfg = await db.get_http_index_config()
        HTTP_INDEX_STATE["config"] = cfg
        if cfg.get("enabled") and (cfg.get("sources") or []):
            create_tenant_task(uid, refresh_http_indexes())
    finally:
        reset_tenant_uid(tok)


async def unload_user_http_index_state(uid: int):
    uid = int(uid)
    tok = set_tenant_uid(uid)
    try:
        _HI_ROOT_CACHE.clear()
        _HI_STREAM_CACHE.clear()
        _HI_META_CACHE.clear()
        _HI_PROXY_REGISTRY.clear()
        HTTP_INDEX_STATE["initialized"] = False
    finally:
        reset_tenant_uid(tok)


async def init_http_index_service(user_id=None):
    target_uids = [int(user_id)] if user_id is not None else await db.get_all_tenant_boot_uids()
    for uid in target_uids:
        if not await db.has_permission(uid, "allow_http_index"):
            continue
        tok = set_tenant_uid(uid)
        try:
            if HTTP_INDEX_STATE.get("initialized"):
                continue
            HTTP_INDEX_STATE["initialized"] = True
            cfg = await db.get_http_index_config()
            HTTP_INDEX_STATE["config"] = cfg
            if cfg.get("enabled") and (cfg.get("sources") or []):
                logger.info(f"🌐 [HttpIndex] User {uid} ready ({len(cfg.get('sources') or [])} source(s)).")
                create_tenant_task(uid, refresh_http_indexes())
        except Exception as exc:
            logger.debug(f"[HttpIndex] Boot skipped for user {uid}: {exc}")
        finally:
            reset_tenant_uid(tok)

# ------------------------------------------------------------------------------
# Dashboard Admin APIs (/api/http-index/*)
# ------------------------------------------------------------------------------

async def _api_http_index_status(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    cfg = await db.get_http_index_config()
    HTTP_INDEX_STATE["config"] = cfg

    sources_view = []
    total_cached = 0
    for s in cfg.get("sources") or []:
        sid = s["id"]
        paths = list(dict.fromkeys((s.get("movie_paths") or []) + (s.get("series_paths") or [])))
        src_entries = 0
        last_ts = 0
        for p in paths:
            c = _HI_ROOT_CACHE.get((sid, p))
            if c:
                src_entries += int(c.get("entries") or 0)
                last_ts = max(last_ts, int(c.get("fetched_at") or 0))
        total_cached += src_entries
        safe_s = {k: v for k, v in s.items() if k != "auth_secret"}
        safe_s["auth_mode"] = str(s.get("auth_mode") or "none").lower()
        safe_s["auth_set"] = bool(str(s.get("auth_secret") or "").strip())
        sources_view.append({**safe_s, "cached_entries": src_entries, "cached_at": last_ts})

    return web.json_response({
        "status": "success",
        "config": {
            "enabled": bool(cfg.get("enabled", False)),
            "proxied_playback": bool(cfg.get("proxied_playback", False)),
            "index_ttl_min": int(cfg.get("index_ttl_min", 360)),
            "max_streams_per_query": int(cfg.get("max_streams_per_query", 15)),
        },
        "sources": sources_view,
        "refreshing": HTTP_INDEX_STATE["refreshing"],
        "total_cached_entries": total_cached,
        "last_refresh_at": HTTP_INDEX_STATE["last_refresh_at"],
        "last_error": HTTP_INDEX_STATE["last_error"],
    })


async def _api_http_index_save_config(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    data = await _v_read_json(request)
    cfg = await db.get_http_index_config()
    if "enabled" in data:
        cfg["enabled"] = bool(data["enabled"])
    if "proxied_playback" in data:
        cfg["proxied_playback"] = bool(data["proxied_playback"])
    if "index_ttl_min" in data:
        cfg["index_ttl_min"] = max(30, min(1440, int(data["index_ttl_min"] or 360)))
    if "max_streams_per_query" in data:
        cfg["max_streams_per_query"] = max(1, min(40, int(data["max_streams_per_query"] or 15)))
    await db.set_http_index_config(cfg)
    HTTP_INDEX_STATE["config"] = cfg
    _HI_CACHE_VER[0] += 1
    return web.json_response({"status": "success", "message": "HTTP Index settings saved."})

async def _api_http_index_add_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    data = await _v_read_json(request)
    raw_url = str(data.get("base_url") or "").strip().rstrip("/")
    if not raw_url.startswith(("http://", "https://")):
        return web.json_response({"status": "error", "message": "Base URL must start with http:// or https://"}, status=400)
    parsed = urlparse(raw_url)
    if not parsed.netloc:
        return web.json_response({"status": "error", "message": "Invalid Base URL."}, status=400)

    cfg = await db.get_http_index_config()
    auth_mode = str(data.get("auth_mode") or "none").strip().lower()
    if auth_mode not in ("none", "bearer", "basic"):
        auth_mode = "none"
    auth_secret = str(data.get("auth_secret") or "").strip() if auth_mode != "none" else ""
    src = {
        "id": f"idx_{uuid.uuid4().hex[:8]}",
        "name": str(data.get("name") or parsed.netloc).strip()[:48],
        "base_url": raw_url,
        "mirror_urls": _hi_clean_urls(data.get("mirror_urls") or []),
        "enabled": True,
        "movie_paths": _hi_clean_paths(data.get("movie_paths")) or ["/"],
        "series_paths": _hi_clean_paths(data.get("series_paths")) or ["/"],
        "proxied_playback": None,
        "auth_mode": auth_mode,
        "auth_secret": auth_secret,
    }
    cfg.setdefault("sources", []).append(src)
    await db.set_http_index_config(cfg)
    HTTP_INDEX_STATE["config"] = cfg
    _HI_CACHE_VER[0] += 1
    safe_src = {k: v for k, v in src.items() if k != "auth_secret"}
    safe_src["auth_set"] = bool(auth_secret)
    return web.json_response({"status": "success", "message": f"Added HTTP Index '{src['name']}'.", "source": safe_src})

async def _api_http_index_update_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    sid = str(request.match_info.get("source_id") or "").strip()
    data = await _v_read_json(request)
    cfg = await db.get_http_index_config()
    target = next((s for s in cfg.get("sources") or [] if s["id"] == sid), None)
    if not target:
        return web.json_response({"status": "error", "message": "Source not found."}, status=404)

    if "name" in data and str(data["name"]).strip():
        target["name"] = str(data["name"]).strip()[:48]
    if "base_url" in data and str(data["base_url"]).strip().startswith(("http://", "https://")):
        target["base_url"] = str(data["base_url"]).strip().rstrip("/")
    if "mirror_urls" in data:
        target["mirror_urls"] = _hi_clean_urls(data.get("mirror_urls"))
    if "enabled" in data:
        target["enabled"] = bool(data["enabled"])
    if "movie_paths" in data:
        target["movie_paths"] = _hi_clean_paths(data["movie_paths"]) or ["/"]
    if "series_paths" in data:
        target["series_paths"] = _hi_clean_paths(data["series_paths"]) or ["/"]
    if "proxied_playback" in data:
        v = data["proxied_playback"]
        target["proxied_playback"] = None if (v is None or v == "" or v == "inherit") else bool(v)
    if data.get("clear_auth"):
        target["auth_mode"] = "none"
        target.pop("auth_secret", None)
    else:
        if "auth_mode" in data:
            am = str(data.get("auth_mode") or "none").strip().lower()
            target["auth_mode"] = am if am in ("none", "bearer", "basic") else "none"
            if target["auth_mode"] == "none":
                target.pop("auth_secret", None)
        if "auth_secret" in data and str(data.get("auth_secret") or "").strip():
            target["auth_secret"] = str(data["auth_secret"]).strip()

    for k in [k for k in list(_HI_ROOT_CACHE.keys()) if k[0] == sid]:
        _HI_ROOT_CACHE.pop(k, None)
    _HI_GDI_SOURCES.pop(sid, None)
    _HI_META_CACHE.clear()
    await db.set_http_index_config(cfg)
    HTTP_INDEX_STATE["config"] = cfg
    _HI_CACHE_VER[0] += 1
    return web.json_response({"status": "success", "message": "HTTP Index source updated."})

async def _api_http_index_delete_source(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    sid = str(request.match_info.get("source_id") or "").strip()
    cfg = await db.get_http_index_config()
    before = len(cfg.get("sources") or [])
    cfg["sources"] = [s for s in (cfg.get("sources") or []) if s["id"] != sid]
    if len(cfg["sources"]) == before:
        return web.json_response({"status": "error", "message": "Source not found."}, status=404)
    for k in [k for k in list(_HI_ROOT_CACHE.keys()) if k[0] == sid]:
        _HI_ROOT_CACHE.pop(k, None)
        _HI_ROOT_LOCKS.pop(k, None)
    _HI_GDI_SOURCES.pop(sid, None)
    _HI_META_CACHE.clear()
    await db.set_http_index_config(cfg)
    HTTP_INDEX_STATE["config"] = cfg
    _HI_CACHE_VER[0] += 1
    return web.json_response({"status": "success", "message": "HTTP Index source removed."})

async def _api_http_index_refresh(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    data = await _v_read_json(request)
    sid = str(data.get("source_id") or "").strip() or None
    res = await refresh_http_indexes(source_id=sid)
    return web.json_response(res, status=200 if res.get("status") != "error" else 400)


async def _api_http_index_test(request):
    uid = request["authenticated_user_id"]
    if not await db.has_permission(uid, "allow_http_index"):
        return web.json_response({"status": "error", "message": "HTTP Index addon is restricted on your account."}, status=403)
    await ensure_http_index_tenant_loaded(uid)
    data = await _v_read_json(request)
    raw_q = str(data.get("query") or "").strip()
    req_type = str(data.get("type") or "movie").strip().lower()
    if req_type not in ("movie", "series"):
        req_type = "movie"
    if not raw_q:
        return web.json_response({"status": "error", "message": "Enter an IMDb ID (tt15239678) or Title (Dune 2021)."}, status=400)

    season_f, ep_f = None, None
    vcfg = VIDEO_STATE.get("config") or {}
    addon_name = (vcfg.get("addon_name") or "Destiny TG").strip()
    preset = (vcfg.get("stream_formatter") or "gdrive").lower()

    # Support IMDb/TMDB/Kitsu IDs directly OR plain title search
    if raw_q.startswith(("tt", "tmdb:", "kitsu:")):
        parts = raw_q.split(":")
        base_id = raw_q
        if len(parts) >= 3 and parts[-1].isdigit() and parts[-2].isdigit():
            base_id = ":".join(parts[:-2])
            season_f, ep_f = int(parts[-2]), int(parts[-1])
            req_type = "series"
        # Temporarily bypass master enabled check during manual test
        orig_en = HTTP_INDEX_STATE["config"].get("enabled", False)
        HTTP_INDEX_STATE["config"]["enabled"] = True
        base_url = _video_base_url(request)
        try:
            streams = await http_index_lookup_streams(req_type, base_id, season_f, ep_f, addon_name, preset, base_url=base_url)
        finally:
            HTTP_INDEX_STATE["config"]["enabled"] = orig_en
        return web.json_response({"status": "success", "count": len(streams), "streams": streams})

    # Plain title test (e.g. "Zootopia 2016" or "Breaking Bad S01E01")
    se_m = re.search(r"\bS(\d{1,2})E(\d{1,3})\b", raw_q, re.I)
    if se_m:
        req_type = "series"
        season_f, ep_f = int(se_m.group(1)), int(se_m.group(2))
        raw_q = raw_q[: se_m.start()].strip()
    yr_m = re.search(r"\b(19\d\d|20\d\d)\b", raw_q)
    yr = int(yr_m.group(1)) if yr_m else None
    clean_t = re.sub(r"\b(19\d\d|20\d\d)\b", "", raw_q).strip()
    norm_titles, stem_titles = _hi_expand_titles([clean_t])
    nt = norm_titles[0] if norm_titles else _hi_norm_title(clean_t)

    sources = [s for s in (HTTP_INDEX_STATE["config"].get("sources") or []) if s.get("enabled", True) and s.get("base_url")]
    raw_lists = await asyncio.gather(
        *(_hi_collect_source_files(s, req_type, norm_titles or [nt], year=yr, season_filter=season_f, ep_filter=ep_f, stem_titles=stem_titles) for s in sources),
        return_exceptions=True,
    )
    entries = [it for sub in raw_lists if isinstance(sub, list) for it in sub]
    cards = [_hi_format_stream_card(e, req_type, nt, addon_name, preset, base_url=_video_base_url(request)) for e in entries]
    cards.sort(key=lambda c: (-c["_rank"], -c["_size"]))
    out = [{k: v for k, v in c.items() if not k.startswith("_")} for c in cards[:15]]
    return web.json_response({"status": "success", "count": len(out), "streams": out})


async def _hi_unwrap_stream_handler(request):
    if not _video_check_secret(request):
        return web.Response(status=401, text="Unauthorized", headers=_v_cors_headers())
    tok = str(request.match_info.get("token") or "")
    spec = _HI_PROXY_REGISTRY.get(tok)
    if not spec:
        return web.Response(status=404, text="Unwrapped stream expired; reopen movie in Stremio", headers=_v_cors_headers())
    return await _hi_serve_unwrap_spec(request, spec)


async def _hi_serve_unwrap_spec(request, spec: dict):

    src = _hi_get_source_by_id(spec.get("source_id"))
    sz = int(spec.get("size") or 0)
    if sz <= 0 and spec.get("parts"):
        try:
            sess = await _video_http()
            p0 = spec["parts"][0]
            async with sess.head(
                p0["url"],
                headers=_hi_http_headers(p0["url"], source=src),
                allow_redirects=True,
                timeout=aiohttp.ClientTimeout(total=8),
            ) as hr:
                sz = int(hr.headers.get("Content-Length") or 0)
                if sz > 0:
                    spec["size"] = sz
                    p0["end"] = sz
                    p0["size"] = sz
        except Exception:
            sz = 0
    if sz <= 0:
        return web.Response(status=502, text="Upstream file size unavailable", headers=_v_cors_headers())
    mime = spec.get("mime") or "video/x-matroska"
    z_off = int(spec.get("offset") or 0)
    z_m = int(spec.get("method") or 0)
    z_cs = int(spec.get("comp_size") or 0)
    zo_m = int(spec.get("outer_method") or 0)
    zo_off = int(spec.get("outer_offset") or 0)
    zo_cs = int(spec.get("outer_comp_size") or 0)
    z_skip = int(spec.get("inner_skip") or 0)
    slices = spec.get("slices")
    parts_map = spec["parts"]
    is_deflate = (z_m == 8) or (zo_m == 8)
    is_large_deflate = is_deflate and sz > 8 * 1024 * 1024

    range_hdr = request.headers.get("Range", "")
    start, end, is_range = 0, sz - 1, False
    if range_hdr:
        m = re.match(r"bytes=(\d*)-(\d*)", range_hdr)
        if m:
            first, last = m.group(1), m.group(2)
            if first == "" and last != "":
                start, end, is_range = max(0, sz - int(last)), sz - 1, True
            elif first != "":
                start = int(first)
                end = int(last) if last != "" else sz - 1
                is_range = True
    if is_range and (start >= sz or start > end):
        return web.Response(status=416, headers=_v_cors_headers({"Content-Range": f"bytes */{sz}"}))
    if is_large_deflate and is_range and start > 16 * 1024 * 1024:
        return web.Response(status=416, headers=_v_cors_headers({"Accept-Ranges": "none", "Content-Range": f"bytes */{sz}"}))

    start = max(0, min(start, sz - 1))
    end = max(start, min(end, sz - 1))
    bytes_needed = end - start + 1
    out_hdrs = {
        "Content-Type": mime,
        "Accept-Ranges": "none" if is_large_deflate else "bytes",
        "Content-Length": str(bytes_needed),
        "Cache-Control": "no-store",
    }
    if is_range:
        out_hdrs["Content-Range"] = f"bytes {start}-{end}/{sz}"
    if request.method == "HEAD":
        return web.Response(status=206 if is_range else 200, headers=_v_cors_headers(out_hdrs))

    # Offload contiguous unwrap / auth specs to CF Worker (/vmap or /http) for 0% VPS bandwidth
    if not is_deflate and not slices and request.query.get("no_worker") != "1":
        wp = (globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)) if _tenant_allows_shared_workers() else None
        if wp is not None:
            fname_u = unquote(str(request.match_info.get("fname") or spec.get("filename") or "video.mkv"))
            cf_redir = None
            try:
                if len(parts_map) == 1 and z_off == 0:
                    for _feat in ("stremio", "direct_stream"):
                        cf_redir = wp.build_http_stream_url(
                            target_url=parts_map[0]["url"],
                            headers=_hi_http_headers(parts_map[0]["url"], source=src),
                            filename=fname_u,
                            mime=mime,
                            file_size=sz,
                            feature=_feat,
                            ttl=43200,
                            count_dispatch=(not is_range or start == 0),
                        )
                        if cf_redir:
                            break
                else:
                    vparts_u = [
                        {
                            "u": p["url"],
                            "l": int(p.get("size") or 0),
                            "h": _hi_http_headers(p["url"], source=src),
                        }
                        for p in parts_map
                    ]
                    for _feat in ("stremio", "direct_stream"):
                        cf_redir = wp.build_virtual_stream_url(
                            parts=vparts_u,
                            total_size=sz,
                            inner_offset=z_off,
                            filename=fname_u,
                            mime=mime,
                            compression_method=0,
                            feature=_feat,
                            ttl=43200,
                            count_dispatch=(not is_range or start == 0),
                        )
                        if cf_redir:
                            break
            except Exception:
                cf_redir = None
            if cf_redir:
                return web.Response(status=302, headers=_v_cors_headers({"Location": cf_redir, "Cache-Control": "no-store"}))

    # Fast RAM head/tail probe cache for VPS proxy playback (eliminates repeated upstream probe RTTs)
    probe_key = None
    if not is_deflate and not slices and parts_map:
        is_head_probe = (start == 0 and bytes_needed <= 256 * 1024)
        is_tail_probe = (start >= max(0, sz - 512 * 1024) and bytes_needed <= 512 * 1024)
        if is_head_probe or is_tail_probe:
            probe_key = f"{parts_map[0]['url']}|{z_off}|{start}|{bytes_needed}"
            hit_bytes = _HI_PROBE_CACHE.get(probe_key)
            if hit_bytes is not None:
                return web.Response(status=206 if is_range else 200, body=hit_bytes, headers=_v_cors_headers(out_hdrs))

    async def _stream_parts(p_off: int, p_len: int):
        stream_sess_fn = globals().get("_video_stream_http") or _video_http
        sess = await stream_sess_fn()
        t_out = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=60)
        p_end = p_off + p_len
        for p in parts_map:
            ps, pe = int(p["start"]), int(p["end"])
            if pe <= p_off or ps >= p_end:
                continue
            sub_s = max(p_off, ps) - ps
            sub_e = min(p_end, pe) - ps - 1
            want = sub_e - sub_s + 1
            async with sess.get(
                p["url"],
                headers=_hi_http_headers(p["url"], {"Range": f"bytes={sub_s}-{sub_e}"}, source=src),
                allow_redirects=True,
                timeout=t_out,
            ) as up:
                if up.status >= 400 or (up.status == 200 and sub_s > 0):
                    raise RuntimeError(f"HTTP {up.status}")
                async for ch in up.content.iter_chunked(512 * 1024):
                    if not ch:
                        continue
                    if len(ch) > want:
                        ch = ch[:want]
                    yield ch
                    want -= len(ch)
                    if want <= 0:
                        break

    resp = web.StreamResponse(status=206 if is_range else 200, headers=_v_cors_headers(out_hdrs))
    try:
        await resp.prepare(request)
        if slices:
            cur_v = 0
            need_s, need_e = start, start + bytes_needed
            for s_off, s_len in slices:
                s_off, s_len = int(s_off), int(s_len)
                v_end = cur_v + s_len
                if v_end > need_s and cur_v < need_e:
                    sub_o = max(need_s, cur_v) - cur_v
                    sub_l = min(need_e, v_end) - max(need_s, cur_v)
                    async with aclosing(_stream_parts(s_off + sub_o, sub_l)) as strm:
                        async for ch in strm:
                            if request.transport is None or request.transport.is_closing():
                                return resp
                            await resp.write(ch)
                cur_v = v_end
                if cur_v >= need_e:
                    break
        elif is_deflate:
            import zlib
            to_skip, rem = start, bytes_needed
            if zo_m == 8 and zo_cs > 0:
                o_dec = zlib.decompressobj(-zlib.MAX_WBITS)
                i_dec = zlib.decompressobj(-zlib.MAX_WBITS) if z_m == 8 else None
                h_skip = z_skip
                async with aclosing(_stream_parts(zo_off, zo_cs)) as strm:
                    async for c_ch in strm:
                        if rem <= 0 or request.transport is None or request.transport.is_closing():
                            break
                        s1 = await asyncio.to_thread(o_dec.decompress, c_ch, 512 * 1024)
                        while s1 and rem > 0:
                            if h_skip > 0:
                                if len(s1) <= h_skip:
                                    h_skip -= len(s1); s1 = b""
                                else:
                                    s1 = s1[h_skip:]; h_skip = 0
                            if s1:
                                outs = [s1] if i_dec is None else []
                                if i_dec is not None:
                                    s2 = await asyncio.to_thread(i_dec.decompress, s1, 512 * 1024)
                                    while s2 and rem > 0:
                                        outs.append(s2)
                                        s2 = await asyncio.to_thread(i_dec.decompress, i_dec.unconsumed_tail, 512 * 1024) if i_dec.unconsumed_tail else b""
                                for ob in outs:
                                    if to_skip > 0:
                                        if len(ob) <= to_skip:
                                            to_skip -= len(ob); continue
                                        ob = ob[to_skip:]; to_skip = 0
                                    if ob and rem > 0:
                                        w = ob[:rem]; await resp.write(w); rem -= len(w)
                            s1 = await asyncio.to_thread(o_dec.decompress, o_dec.unconsumed_tail, 512 * 1024) if (o_dec.unconsumed_tail and rem > 0) else b""
                if rem > 0 and request.transport is not None and not request.transport.is_closing():
                    tail1 = await asyncio.to_thread(o_dec.flush)
                    if tail1 and h_skip > 0:
                        tail1 = tail1[h_skip:]
                    if i_dec is None:
                        ob = tail1
                    else:
                        ob = await asyncio.to_thread(i_dec.decompress, tail1) if tail1 else b""
                        ob += await asyncio.to_thread(i_dec.flush)
                    if to_skip > 0:
                        ob = ob[to_skip:]
                    if ob:
                        await resp.write(ob[:rem])
            else:
                dec = zlib.decompressobj(-zlib.MAX_WBITS)
                async with aclosing(_stream_parts(z_off, z_cs)) as strm:
                    async for c_ch in strm:
                        if rem <= 0 or request.transport is None or request.transport.is_closing():
                            break
                        ob = await asyncio.to_thread(dec.decompress, c_ch, 512 * 1024)
                        while ob and rem > 0:
                            if to_skip > 0:
                                if len(ob) <= to_skip:
                                    to_skip -= len(ob); ob = b""
                                else:
                                    ob = ob[to_skip:]; to_skip = 0
                            if ob:
                                w = ob[:rem]; await resp.write(w); rem -= len(w)
                            ob = await asyncio.to_thread(dec.decompress, dec.unconsumed_tail, 512 * 1024) if (dec.unconsumed_tail and rem > 0) else b""
                if rem > 0 and request.transport is not None and not request.transport.is_closing():
                    tail = await asyncio.to_thread(dec.flush)
                    if to_skip > 0:
                        tail = tail[to_skip:]
                    if tail:
                        await resp.write(tail[:rem])
        else:
            probe_acc = bytearray() if probe_key else None
            async with aclosing(_stream_parts(z_off + start, bytes_needed)) as strm:
                async for ch in strm:
                    if request.transport is None or request.transport.is_closing():
                        break
                    if probe_acc is not None:
                        probe_acc.extend(ch)
                    await resp.write(ch)
            if probe_key and probe_acc is not None and len(probe_acc) == bytes_needed:
                _HI_PROBE_CACHE.set(probe_key, bytes(probe_acc))
        if request.transport is not None and not request.transport.is_closing():
            await resp.write_eof()
    except (ConnectionError, asyncio.CancelledError, aiohttp.ClientError):
        pass
    return resp

_HI_CAT_CONTAINERS = frozenset({
    "movie", "movies", "film", "films", "cinema", "series", "show", "shows",
    "tv", "tvs", "drama", "dramas", "kdrama", "kdramas", "cdrama", "cdramas",
    "jdrama", "jdramas", "anime", "animes", "remux", "collections", "collection",
    "pack", "packs", "uploads", "misc", "others", "other", "documentaries",
})
_HI_CAT_MODIFIERS = frozenset({
    "web", "4k", "uhd", "hd", "fhd", "1080p", "720p", "480p", "hdr", "dv", "hevc",
    "bluray", "webdl", "rip", "hindi", "telugu", "tamil", "malayalam", "kannada",
    "bengali", "marathi", "punjabi", "english", "korean", "japanese", "chinese",
    "bollywood", "hollywood", "tollywood", "kollywood", "south", "indian", "asian",
    "dual", "multi", "audio", "dubbed", "subbed", "new", "latest", "top", "all",
    "old", "classic", "k", "c", "j", "thai", "netflix", "prime", "hotstar", "disney",
})
_HI_SKIP_CAT_DIR_RE = re.compile(
    r"^(?:\d{4}|movies?|films?|series|tv|tvs|shows?|anime|dramas?|kdramas?|cdramas?|jdramas?|"
    r"4k|uhd|1080p|720p|remux|bluray|web-?dl|hindi|telugu|tamil|malayalam|kannada|"
    r"english|bollywood|hollywood|tollywood|kollywood|south|dual\s*audio|collections?|packs?|uploads?|misc|others?)$",
    re.I,
)


def _hi_is_category_folder(name: str) -> bool:
    s = _hi_html.unescape(str(name or "")).strip().rstrip("/")
    if not s:
        return True
    if _HI_SKIP_CAT_DIR_RE.match(s):
        return True
    # Protect real title folders with trailing year like "Indian (2001)" or "1917 (2019)"
    if _HI_YEAR_TAIL_RE.search(s):
        return False
    toks = [t.lower() for t in re.split(r"[\s._\-/&|+()\[\]]+", s) if t]
    if not toks:
        return True
    if len(toks) == 1:
        return toks[0] in _HI_CAT_CONTAINERS or bool(re.fullmatch(r"(?:19|20)\d{2}", toks[0]))
    has_container = any(t in _HI_CAT_CONTAINERS for t in toks)
    all_cat = all(t in _HI_CAT_CONTAINERS or t in _HI_CAT_MODIFIERS or bool(re.fullmatch(r"(?:19|20)\d{2}", t)) for t in toks)
    return bool(has_container and all_cat)


def _hi_classify_cached_bucket(src: dict, rel_path: str) -> str:
    """Returns 'movie', 'series', or 'both' for a cached (source_id, rel_path) bucket."""
    dec_p = unquote(str(rel_path or "")).lower()
    has_s = bool(_HI_SERIES_HINT_RE.search(dec_p))
    has_m = bool(_HI_MOVIE_HINT_RE.search(dec_p))
    if has_s and not has_m:
        return "series"
    if has_m and not has_s:
        return "movie"
    if (has_s and has_m) or bool(re.search(r"\banime\b", dec_p)):
        return "both"
    norm_rp = "/" + dec_p.strip("/") + ("/" if dec_p.strip("/") else "")
    m_paths = {"/" + unquote(str(p)).lower().strip("/") + ("/" if unquote(str(p)).strip("/") else "") for p in ((src or {}).get("movie_paths") or [])}
    s_paths = {"/" + unquote(str(p)).lower().strip("/") + ("/" if unquote(str(p)).strip("/") else "") for p in ((src or {}).get("series_paths") or [])}
    in_m = norm_rp in m_paths
    in_s = norm_rp in s_paths
    if in_m and not in_s:
        return "movie"
    if in_s and not in_m:
        return "series"
    return "both"


def _hi_collect_catalog_raw(req_type: str, search_q: str = "", source_filter_id: str = None) -> list:
    cfg = HTTP_INDEX_STATE.get("config") or {}
    if not cfg.get("enabled", False):
        return []
    srcs_by_id = {str(s["id"]): s for s in (cfg.get("sources") or []) if s.get("enabled", True)}
    q = str(search_q or "").strip().lower()
    seen = set()
    out = []
    prefix = "httpidx_m" if req_type == "movie" else "httpidx_s"

    for (sid, rel_path), entry in list(_HI_ROOT_CACHE.items()):
        if source_filter_id and str(sid) != str(source_filter_id):
            continue
        src = srcs_by_id.get(str(sid))
        if not src:
            continue
        if _hi_is_global_root([rel_path]) and not (entry.get("files") or []) and 0 < len(entry.get("subdirs") or []) <= 30:
            continue
        kind = _hi_classify_cached_bucket(src, rel_path)
        if kind != "both" and kind != req_type:
            continue

        # 1. Directories — ALWAYS parse with source_category="auto" so movies never masquerade as series
        for raw_nt, items in (entry.get("by_title") or {}).items():
            yr0, raw_name, url = items[0]
            if not raw_nt or url in seen:
                continue
            disp = _hi_html.unescape(raw_name).rstrip("/")
            if _hi_is_category_folder(disp):
                continue
            p_dir = _video_parse_release_info(disp, source_category="auto")
            clean_disp = (p_dir.get("clean_title") or _HI_YEAR_TAIL_RE.sub("", disp).strip() or disp).strip()
            if _hi_is_category_folder(clean_disp):
                continue
            yr = int(p_dir.get("year") or yr0 or 0) or None
            nt = _hi_norm_title(clean_disp) or raw_nt
            if not nt or nt in seen:
                continue

            has_series_marker = (
                bool(_HI_DIR_SERIES_RE.search(disp))
                or (p_dir.get("season") is not None)
                or (p_dir.get("episode") is not None)
                or (p_dir.get("media_type") in ("series", "anime", "asian_drama") and not p_dir.get("is_anime_movie"))
            )
            if req_type == "movie" and has_series_marker:
                continue
            if kind == "both" and (req_type == "series") != has_series_marker:
                continue
            if q and q not in nt and q not in clean_disp.lower() and q not in disp.lower():
                continue
            seen.add(nt)
            seen.add(url)
            cid = f"{prefix}:{hashlib.md5(f'{nt}:{yr or 0}'.encode()).hexdigest()[:12]}"
            _HI_ID_CACHE.set(f"{req_type}::{cid}", {
                "fetched_at": time.time(),
                "title": clean_disp,
                "year": yr,
                "alts": list(dict.fromkeys(x for x in [nt, raw_nt] if x and x != _hi_norm_title(clean_disp))),
            })
            out.append({
                "cid": cid, "nt": nt, "name": clean_disp, "year": yr,
                "rel_path": rel_path, "bucket_kind": kind,
                "source_id": str(sid), "source_name": src.get("name") or "HTTP Index",
                "url": url, "is_dir": True, "size_bytes": 0, "raw_name": disp,
            })

        # 2. Loose root video files — ALWAYS parse with source_category="auto"
        for f_nt, f_yr, fname, furl, fsz in (entry.get("files") or []):
            if not f_nt or f_nt in seen or furl in seen:
                continue
            p = _video_parse_release_info(fname, source_category="auto")
            is_ep = (
                (p.get("episode") is not None)
                or (p.get("season") is not None)
                or bool(_HI_DIR_SERIES_RE.search(fname))
            )
            if req_type == "movie" and is_ep:
                continue
            if req_type == "series" and not is_ep:
                continue
            clean_disp = (p.get("clean_title") or fname).strip()
            if q and q not in f_nt and q not in clean_disp.lower():
                continue
            seen.add(f_nt)
            seen.add(furl)
            cid = f"{prefix}:{hashlib.md5(f'{f_nt}:{f_yr or 0}'.encode()).hexdigest()[:12]}"
            _HI_ID_CACHE.set(f"{req_type}::{cid}", {
                "fetched_at": time.time(),
                "title": clean_disp,
                "year": int(f_yr) if f_yr else None,
                "alts": [f_nt] if _hi_norm_title(clean_disp) != f_nt else [],
            })
            out.append({
                "cid": cid, "nt": f_nt, "name": clean_disp, "year": int(f_yr) if f_yr else None,
                "rel_path": rel_path, "bucket_kind": kind,
                "source_id": str(sid), "source_name": src.get("name") or "HTTP Index",
                "url": furl, "is_dir": False, "size_bytes": int(fsz or 0), "raw_name": fname,
            })

    out.sort(key=lambda m: (-(m["year"] or 0), m["name"].lower()))
    return out

def http_index_catalog_metas(req_type: str, search_q: str = "", skip: int = 0, limit: int = 60) -> list:
    raw = _hi_collect_catalog_raw(req_type, search_q=search_q)
    page = raw[skip:skip + limit]
    return [
        {k: v for k, v in {
            "id": r["cid"],
            "type": req_type,
            "name": r["name"],
            "releaseInfo": str(r["year"]) if r["year"] else None,
            "description": f"HTTP Index • {r['source_name']} ({r['rel_path']})",
        }.items() if v is not None}
        for r in page
    ]


async def http_index_catalog_metas_async(req_type: str, search_q: str = "", skip: int = 0, limit: int = 40) -> list:
    """Enriches the current Stremio page with real posters, ratings, genres & canonical IMDb IDs (cached)."""
    cfg = HTTP_INDEX_STATE.get("config") or {}
    if not cfg.get("enabled", False):
        return []
    if not _HI_ROOT_CACHE and (cfg.get("sources") or []):
        try:
            await asyncio.wait_for(refresh_http_indexes(), timeout=12.0)
        except Exception:
            pass

    raw = await asyncio.to_thread(_hi_collect_catalog_raw, req_type, search_q)
    page = raw[skip:skip + min(limit, 40)]
    if not page:
        return []

    sem = asyncio.Semaphore(6)

    async def _enrich_one(r: dict):
        ck = f"{req_type}::{r['nt']}::{r['year'] or 0}"
        hit = _HI_CAT_META_CACHE.get(ck)
        if hit is not None:
            return None if hit is False else hit
        meta = {}
        is_mixed = (r.get("bucket_kind") == "both")
        try:
            async with sem:
                meta = await asyncio.wait_for(
                    _resolve_video_metadata(
                        r["name"], year=r["year"],
                        media_type=("movie" if req_type == "movie" else "series"),
                        is_anime_movie=False,
                        allow_type_fallback=is_mixed,
                    ),
                    timeout=3.5,
                )
        except Exception:
            meta = {}

        res_t = str(meta.get("resolved_media_type") or "").lower()
        if res_t:
            res_is_mov = (
                (res_t == "movie")
                or bool(meta.get("resolved_is_anime_movie"))
                or bool(meta.get("resolved_is_asian_movie"))
            )
            if (req_type == "movie") != res_is_mov:
                _HI_CAT_META_CACHE.set(ck, False)
                return None

        imdb_id = meta.get("imdb_id")
        final_id = imdb_id or r["cid"]
        obj = {
            "id": final_id,
            "type": req_type,
            "name": meta.get("title") or r["name"],
            "poster": meta.get("poster"),
            "background": meta.get("background"),
            "releaseInfo": str(meta.get("year") or r["year"]) if (meta.get("year") or r["year"]) else None,
            "imdbRating": meta.get("rating"),
            "genres": meta.get("genres"),
            "description": meta.get("description") or f"HTTP Index • {r['source_name']} ({r['rel_path']})",
        }
        obj = {k: v for k, v in obj.items() if v is not None}
        _HI_CAT_META_CACHE.set(ck, obj)
        return obj

    enriched = [m for m in await asyncio.gather(*(_enrich_one(r) for r in page)) if isinstance(m, dict)]
    enriched.sort(key=lambda m: 0 if m.get("poster") else 1)
    return enriched

def http_index_dav_loose_movies() -> list:
    """Returns flat loose HTTP movie files so 01 - Global / 01 - Movies stays 100% flat (no folders)."""
    raw = _hi_collect_catalog_raw("movie")
    out = []
    for r in raw:
        if r["is_dir"]:
            continue
        p = _video_parse_release_info(r["raw_name"], source_category="movie")
        ext = r["raw_name"].rsplit(".", 1)[-1].lower() if "." in r["raw_name"] else "mkv"
        tech = " ".join(x for x in [p.get("resolution"), p.get("hdr"), p.get("rip")] if x)
        t_clean = re.sub(r"[:/\\?%*\"<>|]+", " - ", r["name"]).strip()
        yr_s = f" ({r['year']})" if r["year"] else ""
        fname = f"{t_clean}{yr_s} - {tech} [HTTP].{ext}" if tech else f"{t_clean}{yr_s} [HTTP].{ext}"
        rec = {
            "url": r["url"],
            "size_bytes": r["size_bytes"],
            "mime": VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska"),
            "source_id": r["source_id"],
            "source_name": r["source_name"],
            "filename": r["raw_name"],
            "display_name": fname,
            "year": r["year"] or 0,
            "resolution": p.get("resolution") or "HD",
            "hdr": p.get("hdr"),
        }
        _HI_DAV_FILE_CACHE.set(fname.lower(), rec)
        out.append(rec)
    return out


async def http_index_dav_list_dir(segs_lower: list):
    """
    Lazy WebDAV adapter for /stremio/dav/04 - HTTP Index/...
    Returns (canonical_tuple_or_None, child_dirs_or_None, child_files_or_None).
    """
    cfg = HTTP_INDEX_STATE.get("config") or {}
    if not cfg.get("enabled", False):
        return None, None, None
    sources = [s for s in (cfg.get("sources") or []) if s.get("enabled", True) and s.get("base_url")]
    if not sources:
        return None, None, None
    if not _HI_ROOT_CACHE:
        try:
            await asyncio.wait_for(refresh_http_indexes(), timeout=12.0)
        except Exception:
            pass

    n = len(segs_lower)
    if n == 0:
        return (), ["01 - Movies", "02 - Series", "03 - By Site"], None

    def _entries_for(req_type: str, sid=None):
        raw = _hi_collect_catalog_raw(req_type, source_filter_id=sid)
        dirs, files = [], []
        seen_d = set()
        for r in raw:
            if r["is_dir"]:
                t_clean = re.sub(r"[:/\\?%*\"<>|]+", " - ", r["name"]).strip()
                dname = f"{t_clean} ({r['year']})" if r["year"] else t_clean
                dl = dname.lower()
                if dl not in seen_d:
                    seen_d.add(dl)
                    dirs.append((dname, r["url"], r["source_id"]))
            else:
                ext = r["raw_name"].rsplit(".", 1)[-1].lower() if "." in r["raw_name"] else "mkv"
                rec = {
                    "url": r["url"], "size_bytes": r["size_bytes"],
                    "mime": VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska"),
                    "source_id": r["source_id"], "source_name": r["source_name"],
                    "filename": r["raw_name"], "display_name": r["raw_name"],
                }
                _HI_DAV_FILE_CACHE.set(r["raw_name"].lower(), rec)
                files.append(rec)
        return dirs, files

    async def _list_remote_dir(dir_url: str, sid: str, base_tuple: tuple, tail_segs: list):
        src = _hi_get_source_by_id(sid)
        cur_url = dir_url
        cur_tuple = list(base_tuple)
        for seg in tail_segs:
            rows = await _hi_get_subdir_rows(cur_url, source=src)
            hit = next((r for r in rows if r[2] and r[0].rstrip("/").lower() == seg), None)
            if not hit:
                return None, None, None
            cur_tuple.append(hit[0].rstrip("/"))
            cur_url = hit[1]
        rows = await _hi_get_subdir_rows(cur_url, source=src)
        c_dirs, c_files = [], []
        for nm, furl, is_d, fsz in rows:
            if is_d:
                c_dirs.append(nm.rstrip("/"))
            elif _hi_is_video_name(nm):
                ext = nm.rsplit(".", 1)[-1].lower() if "." in nm else "mkv"
                rec = {
                    "url": furl, "size_bytes": int(fsz or 0),
                    "mime": VIDEO_EXT_TO_MIME.get(ext, "video/x-matroska"),
                    "source_id": sid, "source_name": (src or {}).get("name") or "HTTP Index",
                    "filename": nm, "display_name": nm,
                }
                _HI_DAV_FILE_CACHE.set(nm.lower(), rec)
                c_files.append(rec)
        return tuple(cur_tuple), c_dirs, c_files

    s0 = segs_lower[0]
    if s0 in ("01 - movies", "02 - series"):
        req_t = "movie" if s0 == "01 - movies" else "series"
        disp0 = "01 - Movies" if req_t == "movie" else "02 - Series"
        dirs, files = await asyncio.to_thread(_entries_for, req_t)
        if n == 1:
            return (disp0,), [d[0] for d in dirs], files
        hit = next((d for d in dirs if d[0].lower() == segs_lower[1]), None)
        if not hit:
            return None, None, None
        return await _list_remote_dir(hit[1], hit[2], (disp0, hit[0]), segs_lower[2:])

    if s0 == "03 - by site":
        if n == 1:
            return ("03 - By Site",), [s.get("name") or s["id"] for s in sources], None
        src = next((s for s in sources if (s.get("name") or s["id"]).lower() == segs_lower[1]), None)
        if not src:
            return None, None, None
        sname = src.get("name") or src["id"]
        if n == 2:
            return ("03 - By Site", sname), ["01 - Movies", "02 - Series"], None
        if segs_lower[2] in ("01 - movies", "02 - series"):
            req_t = "movie" if segs_lower[2] == "01 - movies" else "series"
            disp2 = "01 - Movies" if req_t == "movie" else "02 - Series"
            dirs, files = await asyncio.to_thread(_entries_for, req_t, str(src["id"]))
            if n == 3:
                return ("03 - By Site", sname, disp2), [d[0] for d in dirs], files
            hit = next((d for d in dirs if d[0].lower() == segs_lower[3]), None)
            if not hit:
                return None, None, None
            return await _list_remote_dir(hit[1], hit[2], ("03 - By Site", sname, disp2, hit[0]), segs_lower[4:])
    return None, None, None


async def http_index_dav_handle_file(segs_lower: list, request):
    """Serves HEAD/GET for any HTTP Index WebDAV file via 302 Direct or CF Worker offload (0% VPS BW)."""
    if not segs_lower:
        return None
    rec = _HI_DAV_FILE_CACHE.get(segs_lower[-1])
    if not rec and len(segs_lower) >= 2:
        # Warm parent folder if cache entry was evicted
        await http_index_dav_list_dir(segs_lower[:-1])
        rec = _HI_DAV_FILE_CACHE.get(segs_lower[-1])
    if not rec:
        return None

    sz = int(rec.get("size_bytes") or 0)
    mime = rec.get("mime") or "video/x-matroska"
    if request.method == "HEAD" and sz > 0:
        return web.Response(
            status=200,
            headers=_v_cors_headers({
                "Content-Type": mime,
                "Content-Length": str(sz),
                "Accept-Ranges": "bytes",
                "Cache-Control": "no-store",
            }),
        )

    src = _hi_get_source_by_id(rec.get("source_id"))
    cfg = HTTP_INDEX_STATE.get("config") or {}
    auth_hdrs = _hi_source_headers(src)
    use_proxy = (src or {}).get("proxied_playback")
    if use_proxy is None:
        use_proxy = bool(cfg.get("proxied_playback", False))

    wp = (globals().get("WORKER_POOL") or getattr(__import__("builtins"), "WORKER_POOL", None)) if _tenant_allows_shared_workers() else None
    if (use_proxy or auth_hdrs) and wp is not None:
        cf_u = None
        for _feat in ("stremio", "direct_stream"):
            cf_u = wp.build_http_stream_url(
                target_url=rec["url"],
                headers=_hi_http_headers(rec["url"], source=src),
                filename=rec["filename"],
                mime=mime,
                file_size=sz,
                feature=_feat,
                ttl=43200,
                count_dispatch=True,
            )
            if cf_u:
                break
        if cf_u:
            return web.Response(status=302, headers=_v_cors_headers({"Location": cf_u, "Cache-Control": "no-store"}))

    if not auth_hdrs:
        return web.Response(status=302, headers=_v_cors_headers({"Location": rec["url"], "Cache-Control": "no-store"}))

    # Auth required + CF Worker OFF: stream through VPS with auth header (already WebDAV-authenticated)
    spec = {
        "source_id": rec.get("source_id"),
        "filename": rec.get("filename") or "video.mkv",
        "parts": [{"url": rec["url"], "start": 0, "end": sz, "size": sz}],
        "size": sz,
        "mime": mime,
        "offset": 0,
        "method": 0,
    }
    return await _hi_serve_unwrap_spec(request, spec)

async def http_index_get_meta(req_type: str, raw_id: str) -> dict:
    cache_key = f"{req_type}::{raw_id}"
    cached_meta = _HI_META_CACHE.get(cache_key)
    if cached_meta and (time.time() - cached_meta["ts"]) < _HI_SUBDIR_TTL_SEC:
        return cached_meta["meta"]

    id_info = _HI_ID_CACHE.get(cache_key)
    if not id_info:
        prefix = "httpidx_m" if req_type == "movie" else "httpidx_s"
        for (_sid, rel_path), entry in list(_HI_ROOT_CACHE.items()):
            kind = _hi_classify_cached_bucket(_hi_get_source_by_id(_sid), rel_path)
            if kind != "both" and kind != req_type:
                continue
            for nt, items in (entry.get("by_title") or {}).items():
                yr, raw_name, _url = items[0]
                cand_id = f"{prefix}:{hashlib.md5(f'{nt}:{yr or 0}'.encode()).hexdigest()[:12]}"
                if cand_id == raw_id:
                    disp = _HI_YEAR_TAIL_RE.sub("", _hi_html.unescape(raw_name).rstrip("/")).strip()
                    id_info = {
                        "fetched_at": time.time(),
                        "title": disp or nt,
                        "year": int(yr) if yr else None,
                        "alts": [nt] if _hi_norm_title(disp) != nt else [],
                    }
                    _HI_ID_CACHE.set(cache_key, id_info)
                    break
            if id_info:
                break

    if not id_info:
        return {}

    title = (id_info.get("title") or raw_id).strip()
    yr = id_info.get("year")
    meta = {
        "id": raw_id,
        "type": req_type,
        "name": title,
        "releaseInfo": str(yr) if yr else None,
        "description": "HTTP Open-Directory Index Item",
    }
    if req_type != "series":
        return meta

    norm_titles = list(dict.fromkeys(
        _hi_norm_title(t) for t in [title, *(id_info.get("alts") or [])] if _hi_norm_title(t)
    ))
    sources = [s for s in ((HTTP_INDEX_STATE.get("config") or {}).get("sources") or []) if s.get("enabled", True) and s.get("base_url")]
    ep_map = {}

    def _record_file(fname: str, hint_folder: str = ""):
        p = _video_parse_release_info(fname, caption=hint_folder, source_category="series")
        s_num = int(p.get("season") or 1)
        if hint_folder:
            sm = _HI_SEASON_DIR_RE.search(hint_folder)
            if sm and not re.search(r"\bS0?\d{1,2}\b", fname, re.I):
                s_num = int(sm.group(1))
        e1 = int(p.get("episode") or 0)
        if e1 <= 0:
            return
        e2 = max(e1, int(p.get("episode_end") or e1))
        for ep_n in range(e1, min(e2, e1 + 200) + 1):
            ep_map.setdefault((s_num, ep_n), fname)

    async def _collect_episodes():
        for src in sources:
            sid_s = str(src["id"])
            cached_paths = [
                rp for (k_sid, rp) in list(_HI_ROOT_CACHE.keys())
                if str(k_sid) == sid_s
            ] or (src.get("series_paths") or ["/"])
            for rel_path in cached_paths:
                idx = _HI_ROOT_CACHE.get((sid_s, rel_path))
                if not idx:
                    continue
                for f_nt, _f_yr, fname, _furl, _fsz in (idx.get("files") or []):
                    if f_nt in norm_titles:
                        _record_file(fname)
                for _yr, _dname, dir_url in _hi_match_root_dirs(idx, norm_titles, year=yr, is_series=True):
                    try:
                        rows = await _hi_get_subdir_rows(dir_url, source=src)
                    except Exception:
                        continue
                    q_meta = [(dir_url, "", 0)]
                    seen_m = {dir_url}
                    visited_m = 0
                    while q_meta and visited_m < 24:
                        m_url, m_hint, m_depth = q_meta.pop(0)
                        visited_m += 1
                        try:
                            m_rows = rows if (m_depth == 0 and m_url == dir_url) else await _hi_get_subdir_rows(m_url, source=src)
                        except Exception:
                            continue
                        c_dirs = []
                        for fname, furl, is_dir, _sz in m_rows:
                            if is_dir:
                                if furl not in seen_m:
                                    c_dirs.append((fname, furl))
                            elif _hi_is_video_name(fname):
                                _record_file(fname, hint_folder=m_hint)
                        if m_depth < 6:
                            for cname, curl in c_dirs[:12]:
                                seen_m.add(curl)
                                q_meta.append((curl, f"{m_hint}/{cname}".strip("/"), m_depth + 1))

    try:
        await asyncio.wait_for(_collect_episodes(), timeout=10.0)
    except Exception:
        pass

    if ep_map:
        released = f"{int(yr)}-01-01T00:00:00Z" if yr else _v_dt.now(_v_tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        meta["videos"] = [
            {
                "id": f"{raw_id}:{s_num}:{e_num}",
                "title": f"Episode {e_num}",
                "season": s_num,
                "episode": e_num,
                "released": released,
            }
            for (s_num, e_num) in sorted(ep_map.keys())
        ]
        _HI_META_CACHE.set(cache_key, {"ts": time.time(), "meta": meta})
    return meta

def register_http_index_routes(app_web):
    app_web.router.add_route("*", "/stremio/{secret}/http-unwrap/{token}/{fname:.*}", _hi_unwrap_stream_handler)
    app_web.router.add_get("/api/http-index/status", _api_http_index_status)
    app_web.router.add_post("/api/http-index/config", _api_http_index_save_config)
    app_web.router.add_post("/api/http-index/sources/add", _api_http_index_add_source)
    app_web.router.add_post("/api/http-index/sources/{source_id}/update", _api_http_index_update_source)
    app_web.router.add_post("/api/http-index/sources/{source_id}/delete", _api_http_index_delete_source)
    app_web.router.add_post("/api/http-index/refresh", _api_http_index_refresh)
    app_web.router.add_post("/api/http-index/test", _api_http_index_test)

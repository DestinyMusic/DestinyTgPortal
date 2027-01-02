# -*- coding: utf-8 -*-
"""
Per-user Local SQLite + FTS5 Disk Cache (Write-Through Mirror of MongoDB).
Keeps full Music & Stremio catalogs on local SSD (~4 MB RAM cap per DB) while
MongoDB remains the durable multi-shard cloud source of truth.
"""

import hashlib
import json
import os
import random
import re
import sqlite3
import threading
import time
from pathlib import Path
from urllib.parse import unquote

_SQLITE_DATA_DIR = Path(os.environ.get("SQLITE_CACHE_DIR", "/app/data"))
try:
    _SQLITE_DATA_DIR.mkdir(parents=True, exist_ok=True)
except OSError:
    _SQLITE_DATA_DIR = Path("./data")
    _SQLITE_DATA_DIR.mkdir(parents=True, exist_ok=True)

_FTS_TOKEN_RE = re.compile(r"[^\w\s]", re.UNICODE)
_SQL_PCT_RE = re.compile(r"%[0-9A-Fa-f]{2}")
_SQL_DAV_CLEAN_RE = re.compile(r'[/\\?%*:|"<>]')
_SQL_ISRC_RE = re.compile(r"^[A-Za-z]{2}[A-Za-z0-9]{3}\d{7}$")
_SQL_DAV_TID_RE = re.compile(r"\[([a-z0-9_]+)\]\.[^.]+$", re.I)
_SQL_SPATIAL_QUALS = (
    "02 - sony 360 reality audio",
    "03 - spatial & 360 audio",
    "04 - dolby atmos (truehd)",
    "05 - dolby atmos (e-ac-3 joc)",
)

def _sql_decode_pct(text: str) -> str:
    s = str(text or "")
    for _ in range(2):
        if not _SQL_PCT_RE.search(s):
            break
        dec = unquote(s)
        if dec == s:
            break
        s = dec
    return s


def _sql_sanitize_dav(name: str) -> str:
    return re.sub(r"\s+", " ", _SQL_DAV_CLEAN_RE.sub("_", _sql_decode_pct(name or ""))).strip()


def _sql_dir_id(prefix: str, *parts: str) -> str:
    return f"{prefix}_{hashlib.md5('::'.join(parts).encode('utf-8')).hexdigest()[:12]}"


def _sql_md5_10(prefix: str, val: str) -> str:
    return f"{prefix}_{hashlib.md5(val.encode('utf-8')).hexdigest()[:10]}"


class TenantSQLiteStore:
    def __init__(self, user_id: int):
        self.user_id = int(user_id)
        self.path = _SQLITE_DATA_DIR / f"tenant_{self.user_id}.db"
        self.lock = threading.RLock()
        self.has_fts5 = False
        self._music_ver = 0
        self._video_ver = 0
        self._sub_cache = {}
        self._dav_cache = {}
        self._q_cache = {}
        self._v_cache = {}
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        with self.lock:
            c = self.conn
            tier = globals().get("DESTINY_RAM_TIER", "low")
            if tier == "high":
                cache_kb, mmap_b = -64000, 268435456   # 64 MB cache, 256 MB OS mmap
            elif tier == "medium":
                cache_kb, mmap_b = -16000, 33554432    # 16 MB cache, 32 MB OS mmap
            else:
                cache_kb, mmap_b = -8000, 16777216     # 8 MB cache, 16 MB OS-evictable mmap

            c.execute("PRAGMA journal_mode=WAL;")
            c.execute("PRAGMA synchronous=NORMAL;")
            c.execute("PRAGMA busy_timeout=30000;")
            c.execute("PRAGMA journal_size_limit=16777216;")
            c.execute("PRAGMA temp_store=MEMORY;")
            c.execute(f"PRAGMA cache_size={cache_kb};")
            c.execute(f"PRAGMA mmap_size={mmap_b};")

            # Auto-upgrade music_tracks schema if new indexed columns are absent
            existing_cols = {
                r[1] for r in c.execute("PRAGMA table_info(music_tracks)").fetchall()
            }
            if existing_cols and "src_dir_id" not in existing_cols:
                c.executescript("""
                    DROP TABLE IF EXISTS music_tracks;
                    DROP TABLE IF EXISTS music_fts;
                    DROP TABLE IF EXISTS music_msg_refs;
                """)
                c.execute("DELETE FROM sync_meta WHERE key = 'music_synced'")

            # Auto-upgrade video_items schema if WebDAV columns are absent
            existing_vcols = {
                r[1] for r in c.execute("PRAGMA table_info(video_items)").fetchall()
            }
            if existing_vcols and "dav_p0" not in existing_vcols:
                c.executescript("""
                    DROP TABLE IF EXISTS video_items;
                    DROP TABLE IF EXISTS video_msg_refs;
                """)
                c.execute("DELETE FROM sync_meta WHERE key = 'video_synced'")

            c.executescript("""
                CREATE TABLE IF NOT EXISTS sync_meta (
                    key TEXT PRIMARY KEY,
                    val TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS music_tracks (
                    id TEXT PRIMARY KEY,
                    source_key TEXT NOT NULL DEFAULT '',
                    chat_id INTEGER NOT NULL DEFAULT 0,
                    msg_id INTEGER NOT NULL DEFAULT 0,
                    isrc TEXT NOT NULL DEFAULT '',
                    title TEXT NOT NULL DEFAULT '',
                    artist TEXT NOT NULL DEFAULT '',
                    artist_id TEXT NOT NULL DEFAULT '',
                    album TEXT NOT NULL DEFAULT '',
                    album_id TEXT NOT NULL DEFAULT '',
                    duration INTEGER NOT NULL DEFAULT 0,
                    has_art INTEGER NOT NULL DEFAULT 0,
                    tagged INTEGER NOT NULL DEFAULT 0,
                    is_atmos INTEGER NOT NULL DEFAULT 0,
                    is_zip_entry INTEGER NOT NULL DEFAULT 0,
                    src_dir TEXT NOT NULL DEFAULT '',
                    src_dir_l TEXT NOT NULL DEFAULT '',
                    src_dir_id TEXT NOT NULL DEFAULT '',
                    qual_dir TEXT NOT NULL DEFAULT '',
                    qual_dir_l TEXT NOT NULL DEFAULT '',
                    qual_dir_id TEXT NOT NULL DEFAULT '',
                    alb_dir TEXT NOT NULL DEFAULT '',
                    alb_dir_l TEXT NOT NULL DEFAULT '',
                    alb_dir_id TEXT NOT NULL DEFAULT '',
                    dav_fname_disp TEXT NOT NULL DEFAULT '',
                    dav_fname TEXT NOT NULL DEFAULT '',
                    alb_fname_norm TEXT NOT NULL DEFAULT '',
                    dav_full_norm TEXT NOT NULL DEFAULT '',
                    doc_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_mt_source ON music_tracks(source_key);
                CREATE INDEX IF NOT EXISTS idx_mt_isrc ON music_tracks(isrc) WHERE isrc != '';
                CREATE INDEX IF NOT EXISTS idx_mt_tagged ON music_tracks(tagged);
                CREATE INDEX IF NOT EXISTS idx_mt_chat_msg ON music_tracks(chat_id, msg_id);
                CREATE INDEX IF NOT EXISTS idx_mt_src_l ON music_tracks(src_dir_l, qual_dir_l, alb_dir_l);
                CREATE INDEX IF NOT EXISTS idx_mt_src_id ON music_tracks(src_dir_id);
                CREATE INDEX IF NOT EXISTS idx_mt_qual_id ON music_tracks(qual_dir_id);
                CREATE INDEX IF NOT EXISTS idx_mt_alb_id ON music_tracks(alb_dir_id);
                CREATE INDEX IF NOT EXISTS idx_mt_dav_full ON music_tracks(dav_full_norm);
                CREATE INDEX IF NOT EXISTS idx_mt_alb_fn ON music_tracks(alb_fname_norm);
                CREATE INDEX IF NOT EXISTS idx_mt_dav_fname ON music_tracks(dav_fname);
                CREATE INDEX IF NOT EXISTS idx_mt_artist_id ON music_tracks(artist_id);
                CREATE INDEX IF NOT EXISTS idx_mt_album_id ON music_tracks(album_id);
                CREATE INDEX IF NOT EXISTS idx_mt_title_l ON music_tracks(LOWER(title));
                CREATE INDEX IF NOT EXISTS idx_mt_dav_cover ON music_tracks(src_dir_l, src_dir, qual_dir_l, qual_dir, alb_dir_l, alb_dir);
                CREATE INDEX IF NOT EXISTS idx_mt_art_cover ON music_tracks(artist_id, artist, album_id, has_art, id);
                CREATE INDEX IF NOT EXISTS idx_mt_qual_cover ON music_tracks(qual_dir_l, qual_dir, alb_dir_l, alb_dir);
                DROP INDEX IF EXISTS idx_mt_alb_cover;
                CREATE INDEX IF NOT EXISTS idx_mt_alb_az ON music_tracks(alb_dir_l, alb_dir);
                CREATE INDEX IF NOT EXISTS idx_mt_alb_sub_cover ON music_tracks(album_id, alb_dir, artist, artist_id, duration, has_art, id, msg_id, qual_dir);
                CREATE INDEX IF NOT EXISTS idx_mt_art_az ON music_tracks(LOWER(artist), artist, alb_dir_l, alb_dir);
                CREATE INDEX IF NOT EXISTS idx_mt_atmos_alb ON music_tracks(is_atmos, alb_dir_l, alb_dir) WHERE is_atmos = 1;
                CREATE INDEX IF NOT EXISTS idx_mt_recent ON music_tracks(msg_id DESC, id);

                CREATE TABLE IF NOT EXISTS music_msg_refs (
                    chat_id INTEGER NOT NULL,
                    msg_id INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    track_id TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (chat_id, msg_id, kind)
                );
                CREATE INDEX IF NOT EXISTS idx_mmr_track ON music_msg_refs(track_id);

                CREATE TABLE IF NOT EXISTS video_items (
                    id TEXT PRIMARY KEY,
                    canonical_id TEXT NOT NULL DEFAULT '',
                    imdb_id TEXT NOT NULL DEFAULT '',
                    tmdb_id TEXT NOT NULL DEFAULT '',
                    kitsu_id TEXT NOT NULL DEFAULT '',
                    anilist_id TEXT NOT NULL DEFAULT '',
                    provider TEXT NOT NULL DEFAULT 'telegram',
                    source_key TEXT NOT NULL DEFAULT '',
                    chat_id INTEGER NOT NULL DEFAULT 0,
                    msg_id INTEGER NOT NULL DEFAULT 0,
                    media_type TEXT NOT NULL DEFAULT 'movie',
                    is_anime_movie INTEGER NOT NULL DEFAULT 0,
                    matched INTEGER NOT NULL DEFAULT 0,
                    title TEXT NOT NULL DEFAULT '',
                    year INTEGER NOT NULL DEFAULT 0,
                    added_at INTEGER NOT NULL DEFAULT 0,
                    dav_p0 TEXT NOT NULL DEFAULT '',
                    dav_p0_l TEXT NOT NULL DEFAULT '',
                    dav_p1 TEXT NOT NULL DEFAULT '',
                    dav_p1_l TEXT NOT NULL DEFAULT '',
                    dav_p2 TEXT NOT NULL DEFAULT '',
                    dav_p2_l TEXT NOT NULL DEFAULT '',
                    dav_p3 TEXT NOT NULL DEFAULT '',
                    dav_p3_l TEXT NOT NULL DEFAULT '',
                    dav_fname_disp TEXT NOT NULL DEFAULT '',
                    dav_fname TEXT NOT NULL DEFAULT '',
                    dav_full_norm TEXT NOT NULL DEFAULT '',
                    doc_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_vi_canon ON video_items(canonical_id);
                CREATE INDEX IF NOT EXISTS idx_vi_imdb ON video_items(imdb_id) WHERE imdb_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_tmdb ON video_items(tmdb_id) WHERE tmdb_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_kitsu ON video_items(kitsu_id) WHERE kitsu_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_anilist ON video_items(anilist_id) WHERE anilist_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_source ON video_items(source_key);
                CREATE INDEX IF NOT EXISTS idx_vi_chat_msg ON video_items(chat_id, msg_id);
                CREATE INDEX IF NOT EXISTS idx_vi_prov_type ON video_items(provider, media_type, added_at DESC);
                CREATE INDEX IF NOT EXISTS idx_vi_matched ON video_items(matched);
                CREATE INDEX IF NOT EXISTS idx_vi_dav_tree ON video_items(dav_p0_l, dav_p1_l, dav_p2_l, dav_p3_l);
                CREATE INDEX IF NOT EXISTS idx_vi_dav_cover ON video_items(dav_p0_l, dav_p0, dav_p1_l, dav_p1, dav_p2_l, dav_p2, dav_p3_l, dav_p3);
                CREATE INDEX IF NOT EXISTS idx_vi_dav_full ON video_items(dav_full_norm);
                CREATE INDEX IF NOT EXISTS idx_vi_dav_fn ON video_items(dav_fname);

                CREATE TABLE IF NOT EXISTS video_msg_refs (
                    chat_id INTEGER NOT NULL,
                    msg_id INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    item_id TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (chat_id, msg_id, kind)
                );
                CREATE INDEX IF NOT EXISTS idx_vmr_item ON video_msg_refs(item_id);

                CREATE TABLE IF NOT EXISTS video_subtitles (
                    id TEXT PRIMARY KEY,
                    canonical_id TEXT NOT NULL DEFAULT '',
                    imdb_id TEXT NOT NULL DEFAULT '',
                    tmdb_id TEXT NOT NULL DEFAULT '',
                    kitsu_id TEXT NOT NULL DEFAULT '',
                    anilist_id TEXT NOT NULL DEFAULT '',
                    source_key TEXT NOT NULL DEFAULT '',
                    doc_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_vs_canon ON video_subtitles(canonical_id);
                CREATE INDEX IF NOT EXISTS idx_vs_imdb ON video_subtitles(imdb_id) WHERE imdb_id != '';
                CREATE INDEX IF NOT EXISTS idx_vs_tmdb ON video_subtitles(tmdb_id) WHERE tmdb_id != '';
                CREATE INDEX IF NOT EXISTS idx_vs_kitsu ON video_subtitles(kitsu_id) WHERE kitsu_id != '';
                CREATE INDEX IF NOT EXISTS idx_vs_anilist ON video_subtitles(anilist_id) WHERE anilist_id != '';
                CREATE INDEX IF NOT EXISTS idx_vs_source ON video_subtitles(source_key);

                CREATE TABLE IF NOT EXISTS scan_skip_logs (
                    service TEXT NOT NULL,
                    source_key TEXT NOT NULL,
                    source_title TEXT NOT NULL DEFAULT '',
                    chat_id INTEGER NOT NULL DEFAULT 0,
                    topic_id INTEGER NOT NULL DEFAULT 0,
                    msg_id INTEGER NOT NULL DEFAULT 0,
                    msg_link TEXT NOT NULL DEFAULT '',
                    file_name TEXT NOT NULL DEFAULT '',
                    mime_type TEXT NOT NULL DEFAULT '',
                    size_bytes INTEGER NOT NULL DEFAULT 0,
                    category TEXT NOT NULL DEFAULT 'skipped',
                    reason TEXT NOT NULL DEFAULT '',
                    ts INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (service, source_key, msg_id)
                );
                CREATE INDEX IF NOT EXISTS idx_ssl_svc_ts ON scan_skip_logs(service, ts DESC, msg_id DESC);
                CREATE INDEX IF NOT EXISTS idx_ssl_svc_src ON scan_skip_logs(service, source_key, category);
            """)

            try:
                c.execute("""
                    CREATE VIRTUAL TABLE IF NOT EXISTS music_fts USING fts5(
                        track_id UNINDEXED,
                        title,
                        artist,
                        album,
                        isrc,
                        tokenize='unicode61 remove_diacritics 2'
                    );
                """)
                self.has_fts5 = True
            except sqlite3.OperationalError:
                self.has_fts5 = False
            if self.has_fts5 and c.execute("SELECT 1 FROM sync_meta WHERE key = 'fts_rowid_pinned'").fetchone() is None:
                c.execute("DELETE FROM music_fts")
                c.execute("""
                    INSERT INTO music_fts(rowid, track_id, title, artist, album, isrc)
                    SELECT rowid, id, title, artist, album, isrc FROM music_tracks
                """)
                c.execute("INSERT OR REPLACE INTO sync_meta(key, val) VALUES ('fts_rowid_pinned', '1')")
            c.commit()

    def get_meta(self, key: str, default: str = "") -> str:
        with self.lock:
            row = self.conn.execute("SELECT val FROM sync_meta WHERE key = ?", (key,)).fetchone()
            return row[0] if row else default

    def set_meta(self, key: str, val: str):
        with self.lock:
            self.conn.execute("INSERT OR REPLACE INTO sync_meta(key, val) VALUES (?, ?)", (key, str(val)))
            self.conn.commit()

    # ---------- MUSIC ----------
    def _decorate_music_doc(self, raw_json: str, row=None) -> dict:
        d = json.loads(raw_json)
        if row is not None:
            d["_webdav_source"] = row["src_dir"]
            d["_webdav_quality"] = row["qual_dir"]
            d["_webdav_album"] = row["alb_dir"]
            d["_webdav_filename"] = row["dav_fname_disp"]
        return d

    def upsert_music_tracks(self, docs: list, source_maps: tuple = None, seen_full: dict = None, is_fresh_bulk: bool = False):
        if not docs:
            return
        by_key, by_cid = source_maps if source_maps else ({}, {})
        qual_fn = globals().get("_music_classify_quality_folder")
        ext_fn = globals().get("_music_webdav_ext")
        art_fn = globals().get("_music_format_artist")
        if seen_full is None:
            seen_full = {}

        # Deduplicate in-batch by id (prevents FTS5 rowid UNIQUE collision on overlapping shards)
        dedup_docs = {}
        for d in docs:
            tid_k = str(d.get("id") or "")
            if tid_k:
                dedup_docs[tid_k] = d
        if not dedup_docs:
            return

        rows = []
        fts_ids = []
        fts_rows = []
        ref_rows = []

        with self.lock:
            for d in dedup_docs.values():
                tid = str(d.get("id") or "")
                if not tid:
                    continue
                clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
                for _fld in ("title", "artist", "album", "fileName", "sourceFolder"):
                    if clean.get(_fld) and _SQL_PCT_RE.search(str(clean[_fld])):
                        clean[_fld] = _sql_decode_pct(clean[_fld])
                if clean.get("artist") and callable(art_fn):
                    clean["artist"] = art_fn(clean["artist"])

                skey = str(clean.get("source_key") or "")
                chat_i = int(clean.get("chat_id") or 0)
                msg_i = int(clean.get("msg_id") or 0)
                cid_s = str(chat_i) if chat_i else ""

                src_dir = (
                    d.get("_webdav_source")
                    or by_key.get(skey)
                    or by_cid.get(cid_s)
                    or _sql_sanitize_dav(clean.get("sourceFolder") or "")
                    or _sql_sanitize_dav(f"Chat {cid_s}" if cid_s else "Music Library")
                )
                qual_dir = (
                    d.get("_webdav_quality")
                    or (qual_fn(clean) if callable(qual_fn) else clean.get("qualityFolder"))
                    or "21 - Other Audio"
                )
                alb_dir = d.get("_webdav_album") or _sql_sanitize_dav(clean.get("album") or "") or "Singles"
                ext = ext_fn(clean) if callable(ext_fn) else (str(clean.get("format") or "flac").lower() or "flac")
                artist = str(clean.get("artist") or "Unknown Artist")
                title = str(clean.get("title") or "Untitled")
                album = str(clean.get("album") or "")
                isrc = str(clean.get("isrc") or "").strip().upper()

                art_clean = _sql_sanitize_dav(artist) or "Unknown Artist"
                tit_clean = _sql_sanitize_dav(title) or "Untitled"
                base_fname = d.get("_webdav_filename") or f"{art_clean} - {tit_clean}.{ext}"
                src_l, qual_l, alb_l = src_dir.lower(), qual_dir.lower(), alb_dir.lower()
                dav_fn_l = base_fname.lower()
                full_norm = f"{src_l}/{qual_l}/{alb_l}/{dav_fn_l}"

                # Ensure deterministic unique WebDAV filename if another track already owns this path
                if full_norm in seen_full and seen_full[full_norm] != tid:
                    base_fname = f"{art_clean} - {tit_clean} ({tid[-5:]}).{ext}"
                    dav_fn_l = base_fname.lower()
                    full_norm = f"{src_l}/{qual_l}/{alb_l}/{dav_fn_l}"
                elif not is_fresh_bulk:
                    clash = self.conn.execute(
                        "SELECT id FROM music_tracks WHERE dav_full_norm = ? AND id != ? LIMIT 1",
                        (full_norm, tid),
                    ).fetchone()
                    if clash:
                        base_fname = f"{art_clean} - {tit_clean} ({tid[-5:]}).{ext}"
                        dav_fn_l = base_fname.lower()
                        full_norm = f"{src_l}/{qual_l}/{alb_l}/{dav_fn_l}"
                seen_full[full_norm] = tid

                tagged = 1 if (
                    clean.get("tagged") is True
                    or (clean.get("tagged") is not False and artist.strip().lower() not in ("", "unknown", "unknown artist", "<unknown>"))
                ) else 0

                rows.append((
                    tid, skey, chat_i, msg_i, isrc, title, artist,
                    _sql_md5_10("art", artist), album, _sql_md5_10("alb", alb_dir),
                    int(clean.get("duration") or 0),
                    1 if clean.get("hasArtwork") else 0,
                    tagged,
                    1 if clean.get("isAtmos") else 0,
                    1 if clean.get("is_zip_entry") else 0,
                    src_dir, src_l, _sql_dir_id("dir_src", src_dir),
                    qual_dir, qual_l, _sql_dir_id("dir_q", src_dir, qual_dir),
                    alb_dir, alb_l, _sql_dir_id("dir_a", src_dir, qual_dir, alb_dir),
                    base_fname, dav_fn_l, f"{alb_l}/{dav_fn_l}", full_norm,
                    json.dumps(clean, ensure_ascii=False, separators=(",", ":")),
                ))
                if self.has_fts5:
                    fts_ids.append((tid,))
                    fts_rows.append((tid, title, artist, album, isrc))

                if clean.get("is_zip_entry") and chat_i and msg_i:
                    ref_rows.append((chat_i, msg_i, "zip", tid))
                for p in (clean.get("zip_parts") or []):
                    if chat_i and p.get("msg_id"):
                        ref_rows.append((chat_i, int(p["msg_id"]), "split", tid))

            # Indexed PK lookup (~0.5us/row) — always safe even on overlapping multi-shard fresh bulk
            if self.has_fts5 and fts_ids:
                self.conn.executemany(
                    "DELETE FROM music_fts WHERE rowid = (SELECT rowid FROM music_tracks WHERE id = ?)",
                    fts_ids,
                )
            self.conn.executemany("""
                INSERT OR REPLACE INTO music_tracks (
                    id, source_key, chat_id, msg_id, isrc, title, artist, artist_id,
                    album, album_id, duration, has_art, tagged, is_atmos, is_zip_entry,
                    src_dir, src_dir_l, src_dir_id, qual_dir, qual_dir_l, qual_dir_id,
                    alb_dir, alb_dir_l, alb_dir_id, dav_fname_disp, dav_fname,
                    alb_fname_norm, dav_full_norm, doc_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, rows)
            if self.has_fts5 and fts_rows:
                self.conn.executemany(
                    "INSERT INTO music_fts(rowid, track_id, title, artist, album, isrc) "
                    "VALUES ((SELECT rowid FROM music_tracks WHERE id = ?), ?, ?, ?, ?, ?)",
                    [(r[0], r[0], r[1], r[2], r[3], r[4]) for r in fts_rows],
                )
            if ref_rows:
                self.conn.executemany(
                    "INSERT OR REPLACE INTO music_msg_refs(chat_id, msg_id, kind, track_id) VALUES (?,?,?,?)",
                    ref_rows,
                )
            self.conn.commit()
            self._music_ver += 1
            self._sub_cache.clear()
            self._dav_cache.clear()
            self._q_cache.clear()

    def get_music_track(self, tid: str):
        with self.lock:
            row = self.conn.execute(
                "SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json FROM music_tracks WHERE id = ?",
                (str(tid),),
            ).fetchone()
            return self._decorate_music_doc(row["doc_json"], row) if row else None

    def has_music_track(self, tid: str) -> bool:
        with self.lock:
            return self.conn.execute("SELECT 1 FROM music_tracks WHERE id = ? LIMIT 1", (str(tid),)).fetchone() is not None

    def get_music_track_status(self, tid: str) -> tuple:
        with self.lock:
            row = self.conn.execute("SELECT tagged FROM music_tracks WHERE id = ?", (str(tid),)).fetchone()
            return (True, bool(row[0])) if row else (False, False)

    def add_music_msg_ref(self, chat_id: int, msg_id: int, kind: str, track_id: str = ""):
        with self.lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO music_msg_refs(chat_id, msg_id, kind, track_id) VALUES (?,?,?,?)",
                (int(chat_id), int(msg_id), str(kind), str(track_id)),
            )
            self.conn.commit()

    def has_music_msg_ref(self, chat_id: int, msg_id: int, kind: str = None) -> bool:
        with self.lock:
            if kind:
                row = self.conn.execute(
                    "SELECT 1 FROM music_msg_refs WHERE chat_id = ? AND msg_id = ? AND kind = ? LIMIT 1",
                    (int(chat_id), int(msg_id), str(kind)),
                ).fetchone()
            else:
                row = self.conn.execute(
                    "SELECT 1 FROM music_msg_refs WHERE chat_id = ? AND msg_id = ? LIMIT 1",
                    (int(chat_id), int(msg_id)),
                ).fetchone()
            return row is not None

    def clear_music_msg_refs_for_chat(self, chat_id: int):
        with self.lock:
            self.conn.execute("DELETE FROM music_msg_refs WHERE chat_id = ?", (int(chat_id),))
            self.conn.commit()

    def count_music(self, source_key: str = None) -> tuple:
        with self.lock:
            if source_key:
                row = self.conn.execute(
                    "SELECT COUNT(*), COALESCE(SUM(tagged), 0) FROM music_tracks WHERE source_key = ?",
                    (str(source_key),),
                ).fetchone()
            else:
                row = self.conn.execute("SELECT COUNT(*), COALESCE(SUM(tagged), 0) FROM music_tracks").fetchone()
            tot = int(row[0] or 0)
            tag = int(row[1] or 0)
            return tot, tag, max(0, tot - tag)

    def find_music_by_isrc(self, isrc: str) -> list:
        code = str(isrc or "").strip().upper()
        if not code:
            return []
        with self.lock:
            rows = self.conn.execute(
                "SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json FROM music_tracks WHERE isrc = ?",
                (code,),
            ).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def find_music_duration_match(self, isrc: str = None, title: str = None):
        with self.lock:
            if isrc:
                row = self.conn.execute(
                    "SELECT duration FROM music_tracks WHERE isrc = ? AND duration > 0 LIMIT 1",
                    (str(isrc).strip().upper(),),
                ).fetchone()
                if row:
                    return int(row[0])
            if title:
                row = self.conn.execute(
                    "SELECT duration FROM music_tracks WHERE LOWER(title) = ? AND duration > 0 LIMIT 1",
                    (str(title).strip().lower(),),
                ).fetchone()
                if row:
                    return int(row[0])
        return None

    def get_random_music_tracks(self, limit: int = 25) -> list:
        with self.lock:
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                WHERE rowid IN (SELECT rowid FROM music_tracks ORDER BY RANDOM() LIMIT ?)
            """, (max(1, min(200, int(limit))),)).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def sample_music_tracks(self, limit: int = 20) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT doc_json FROM music_tracks LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
            return [json.loads(r[0]) for r in rows]

    def search_music_candidates(self, q: str, prefers_atmos: bool = False, limit: int = 250) -> list:
        clean_q = (q or "").strip()
        lim = max(1, int(limit))
        ck = (clean_q.lower(), bool(prefers_atmos), lim)
        with self.lock:
            hit = self._q_cache.get(ck)
            if hit and hit[0] == self._music_ver:
                return hit[1]

            def _cache_return(res: list) -> list:
                if len(self._q_cache) >= 64:
                    self._q_cache.clear()
                self._q_cache[ck] = (self._music_ver, res)
                return res

            if not clean_q:
                order = "ORDER BY is_atmos DESC, msg_id DESC" if prefers_atmos else "ORDER BY msg_id DESC"
                rows = self.conn.execute(
                    f"SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json FROM music_tracks {order} LIMIT ?",
                    (lim,),
                ).fetchall()
                return _cache_return([self._decorate_music_doc(r["doc_json"], r) for r in rows])

            if _SQL_ISRC_RE.match(clean_q):
                rows = self.conn.execute(
                    "SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json FROM music_tracks WHERE isrc = ? LIMIT ?",
                    (clean_q.upper(), lim),
                ).fetchall()
                if rows:
                    return _cache_return([self._decorate_music_doc(r["doc_json"], r) for r in rows])

            tokens = [t for t in _FTS_TOKEN_RE.sub(" ", clean_q).split() if len(t) >= 2][:8]
            if self.has_fts5 and tokens:
                # Exact match for short 2-char non-last tokens (e.g. "ar" in "ar rahman") avoids scanning 10k+ prefix postings
                n_toks = len(tokens)
                smart_terms = [
                    f'"{t}"' if (len(t) <= 2 and i < n_toks - 1) else f'"{t}"*'
                    for i, t in enumerate(tokens)
                ]
                fts_smart = " AND ".join(smart_terms)
                fts_wild = " AND ".join(f'"{t}"*' for t in tokens)
                try:
                    rows = self.conn.execute("""
                        SELECT m.src_dir, m.qual_dir, m.alb_dir, m.dav_fname_disp, m.doc_json
                        FROM music_fts f
                        JOIN music_tracks m ON m.rowid = f.rowid
                        WHERE music_fts MATCH ?
                        LIMIT ?
                    """, (fts_smart, lim)).fetchall()
                    if not rows and fts_smart != fts_wild:
                        rows = self.conn.execute("""
                            SELECT m.src_dir, m.qual_dir, m.alb_dir, m.dav_fname_disp, m.doc_json
                            FROM music_fts f
                            JOIN music_tracks m ON m.rowid = f.rowid
                            WHERE music_fts MATCH ?
                            LIMIT ?
                        """, (fts_wild, lim)).fetchall()
                    if len(rows) < 15 and n_toks > 1:
                        fts_or = " OR ".join(f'"{t}"*' for t in tokens if len(t) >= 3) or " OR ".join(f'"{t}"*' for t in tokens)
                        rows = self.conn.execute("""
                            SELECT m.src_dir, m.qual_dir, m.alb_dir, m.dav_fname_disp, m.doc_json
                            FROM music_fts f
                            JOIN music_tracks m ON m.rowid = f.rowid
                            WHERE music_fts MATCH ?
                            LIMIT ?
                        """, (fts_or, lim)).fetchall()
                    if rows:
                        return _cache_return([self._decorate_music_doc(r["doc_json"], r) for r in rows])
                except sqlite3.OperationalError:
                    pass

            like_p = f"%{clean_q}%"
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                WHERE title LIKE ? OR artist LIKE ? OR album LIKE ? OR isrc = ?
                LIMIT ?
            """, (like_p, like_p, like_p, clean_q.upper(), lim)).fetchall()
            return _cache_return([self._decorate_music_doc(r["doc_json"], r) for r in rows])

    def iter_music_tracks_ordered(self, batch_size: int = 1000):
        rconn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=30.0)
        rconn.row_factory = sqlite3.Row
        try:
            rconn.execute("PRAGMA query_only=ON;")
            rconn.execute("PRAGMA busy_timeout=30000;")
            rconn.execute("PRAGMA cache_size=-2000;")
            rconn.execute("PRAGMA temp_store=MEMORY;")
            cur = rconn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                ORDER BY src_dir_l, qual_dir_l, alb_dir_l
            """)
            while True:
                rows = cur.fetchmany(int(batch_size))
                if not rows:
                    break
                for r in rows:
                    yield self._decorate_music_doc(r["doc_json"], r)
        finally:
            rconn.close()

    # ---------- MUSIC WEBDAV QUERIES (ZERO RAM TREE) ----------
    def _dav_distinct_skip_scan(self, col_l: str, col_disp: str) -> list:
        res = []
        last = ""
        while True:
            row = self.conn.execute(
                f"SELECT {col_l}, {col_disp} FROM music_tracks WHERE {col_l} > ? ORDER BY {col_l} LIMIT 1",
                (last,),
            ).fetchone()
            if not row:
                break
            last = row[0]
            if row[1]:
                res.append(row[1])
        return res

    def dav_list_sources(self) -> list:
        with self.lock:
            c = self._sub_cache.get("dav_src")
            if c and c[0] == self._music_ver:
                return c[1]
            res = self._dav_distinct_skip_scan("src_dir_l", "src_dir")
            self._sub_cache["dav_src"] = (self._music_ver, res)
            return res

    def dav_list_qualities(self, src_dir: str) -> list:
        sl = src_dir.lower()
        ck = ("dav_q", sl)
        with self.lock:
            c = self._sub_cache.get(ck)
            if c and c[0] == self._music_ver:
                return c[1]
            res = [r[0] for r in self.conn.execute(
                "SELECT DISTINCT qual_dir FROM music_tracks WHERE src_dir_l = ? ORDER BY qual_dir_l",
                (sl,),
            ).fetchall() if r[0]]
            self._sub_cache[ck] = (self._music_ver, res)
            return res

    def dav_list_albums(self, src_dir: str, qual_dir: str) -> list:
        sl, ql = src_dir.lower(), qual_dir.lower()
        ck = ("dav_a", sl, ql)
        with self.lock:
            c = self._sub_cache.get(ck)
            if c and c[0] == self._music_ver:
                return c[1]
            res = [r[0] for r in self.conn.execute(
                "SELECT DISTINCT alb_dir FROM music_tracks WHERE src_dir_l = ? AND qual_dir_l = ? ORDER BY alb_dir_l",
                (sl, ql),
            ).fetchall() if r[0]]
            if len(self._sub_cache) > 256:
                self._sub_cache.clear()
            self._sub_cache[ck] = (self._music_ver, res)
            return res

    def get_next_album_track_id(self, tid: str):
        with self.lock:
            cur = self.conn.execute(
                "SELECT src_dir_l, qual_dir_l, alb_dir_l, dav_fname, msg_id FROM music_tracks WHERE id = ?",
                (str(tid),),
            ).fetchone()
            if not cur:
                return None
            nxt = self.conn.execute("""
                SELECT id FROM music_tracks
                WHERE src_dir_l = ? AND qual_dir_l = ? AND alb_dir_l = ?
                  AND (dav_fname > ? OR (dav_fname = ? AND msg_id > ?))
                ORDER BY dav_fname ASC, msg_id ASC
                LIMIT 1
            """, (cur[0], cur[1], cur[2], cur[3], cur[3], cur[4])).fetchone()
            return nxt[0] if nxt else None

    def dav_list_files(self, src_dir: str, qual_dir: str, alb_dir: str) -> list:
        with self.lock:
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                WHERE src_dir_l = ? AND qual_dir_l = ? AND alb_dir_l = ?
                ORDER BY dav_fname, msg_id
            """, (src_dir.lower(), qual_dir.lower(), alb_dir.lower())).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def dav_resolve_dir(self, segs_lower: list):
        with self.lock:
            n = len(segs_lower)
            if n == 1:
                r = self.conn.execute("SELECT src_dir FROM music_tracks WHERE src_dir_l = ? LIMIT 1", (segs_lower[0],)).fetchone()
                return (r[0],) if r else None
            if n == 2:
                r = self.conn.execute(
                    "SELECT src_dir, qual_dir FROM music_tracks WHERE src_dir_l = ? AND qual_dir_l = ? LIMIT 1",
                    (segs_lower[0], segs_lower[1]),
                ).fetchone()
                return (r[0], r[1]) if r else None
            if n == 3:
                r = self.conn.execute(
                    "SELECT src_dir, qual_dir, alb_dir FROM music_tracks WHERE src_dir_l = ? AND qual_dir_l = ? AND alb_dir_l = ? LIMIT 1",
                    (segs_lower[0], segs_lower[1], segs_lower[2]),
                ).fetchone()
                return (r[0], r[1], r[2]) if r else None
        return None

    def _dav_az_bounds(self, bucket_l: str):
        if len(bucket_l) == 1 and "a" <= bucket_l <= "z":
            return bucket_l, chr(ord(bucket_l) + 1)
        return None, None

    def _dav_list_az_buckets(self, col_expr: str, ckey: str) -> list:
        c = self._dav_cache.get(ckey)
        if c and c[0] == self._music_ver:
            return c[1]
        res = []
        has_hash = (
            self.conn.execute(
                f"SELECT 1 FROM music_tracks WHERE {col_expr} > '' AND {col_expr} < 'a' LIMIT 1"
            ).fetchone() is not None
            or self.conn.execute(
                f"SELECT 1 FROM music_tracks WHERE {col_expr} >= '{{' LIMIT 1"
            ).fetchone() is not None
        )
        if has_hash:
            res.append("#")
        for code in range(ord("a"), ord("z") + 1):
            lo, hi = chr(code), chr(code + 1)
            if self.conn.execute(
                f"SELECT 1 FROM music_tracks WHERE {col_expr} >= ? AND {col_expr} < ? LIMIT 1",
                (lo, hi),
            ).fetchone():
                res.append(lo.upper())
        self._dav_cache[ckey] = (self._music_ver, res)
        return res

    def _dav_artists_bucket_map(self, bucket_l: str) -> tuple:
        ck = ("art_b", bucket_l)
        c = self._dav_cache.get(ck)
        if c and c[0] == self._music_ver:
            return c[1]
        lo, hi = self._dav_az_bounds(bucket_l)
        if lo:
            rows = self.conn.execute(
                "SELECT DISTINCT artist FROM music_tracks WHERE LOWER(artist) >= ? AND LOWER(artist) < ? ORDER BY LOWER(artist)",
                (lo, hi),
            ).fetchall()
        elif bucket_l == "#":
            rows = self.conn.execute(
                "SELECT DISTINCT artist FROM music_tracks WHERE artist != '' AND (LOWER(artist) < 'a' OR LOWER(artist) >= '{') ORDER BY LOWER(artist)"
            ).fetchall()
        else:
            return [], {}
        disp_list = []
        norm_to_raw = {}
        for r in rows:
            raw_a = r[0]
            if not raw_a:
                continue
            disp = _sql_sanitize_dav(raw_a) or raw_a
            dl = disp.lower()
            if dl not in norm_to_raw:
                norm_to_raw[dl] = (disp, raw_a.lower())
                disp_list.append(disp)
        if len(self._dav_cache) > 512:
            self._dav_cache.clear()
        self._dav_cache[ck] = (self._music_ver, (disp_list, norm_to_raw))
        return disp_list, norm_to_raw

    def _dav_rows_to_files(self, rows) -> tuple:
        files = []
        seen = set()
        cover_tid = None
        for r in rows:
            tid = r["id"]
            if cover_tid is None and r["has_art"]:
                cover_tid = tid
            fn = r["dav_fname_disp"] or f"{tid}.flac"
            fl = fn.lower()
            if fl in seen:
                if "." in fn:
                    stem, ext = fn.rsplit(".", 1)
                    fn = f"{stem} [{tid}].{ext}"
                else:
                    fn = f"{fn} [{tid}]"
                fl = fn.lower()
            seen.add(fl)
            files.append({
                "id": tid,
                "fname": fn,
                "sizeBytes": int(r["sz"] or 0),
                "mimeType": r["mime"] or "audio/flac",
                "isAtmos": bool(r["is_atmos"]),
            })
        return files, cover_tid

    def dav_catalog_list_dir(self, segs_lower: list):
        """
        Zero-RAM catalog WebDAV directory resolver.
        Returns (canonical_tuple_or_None, child_dirs_or_None, child_files_or_None, cover_tid_or_None).
        """
        n = len(segs_lower)
        _f_cols = (
            "id, dav_fname_disp, is_atmos, has_art, alb_dir, "
            "COALESCE(json_extract(doc_json, '$.sizeBytes'), 0) AS sz, "
            "COALESCE(json_extract(doc_json, '$.mimeType'), '') AS mime"
        )
        with self.lock:
            if n == 0:
                c = self._dav_cache.get("roots")
                if c and c[0] == self._music_ver:
                    roots = c[1]
                else:
                    has_sp = self.conn.execute(
                        "SELECT 1 FROM music_tracks WHERE is_atmos = 1 OR qual_dir_l IN (?,?,?,?) LIMIT 1",
                        _SQL_SPATIAL_QUALS,
                    ).fetchone() is not None
                    roots = [
                        "01 - All Tracks",
                        "02 - Albums",
                        "03 - Artists",
                        "04 - By Quality",
                    ]
                    if has_sp:
                        roots.append("05 - Dolby Atmos & Spatial")
                    roots.extend(["06 - Recently Added", "07 - By Source (Channels)"])
                    self._dav_cache["roots"] = (self._music_ver, roots)
                return (), roots, None, None

            s0 = segs_lower[0]

            # 01 - All Tracks / A..Z
            if s0 == "01 - all tracks":
                if n == 1:
                    return ("01 - All Tracks",), self._dav_list_az_buckets("dav_fname", "az_tr"), None, None
                if n == 2:
                    b = segs_lower[1]
                    lo, hi = self._dav_az_bounds(b)
                    if lo:
                        rows = self.conn.execute(
                            f"SELECT {_f_cols} FROM music_tracks WHERE dav_fname >= ? AND dav_fname < ? ORDER BY dav_fname, msg_id",
                            (lo, hi),
                        ).fetchall()
                    elif b == "#":
                        rows = self.conn.execute(
                            f"SELECT {_f_cols} FROM music_tracks WHERE dav_fname != '' AND (dav_fname < 'a' OR dav_fname >= '{{') ORDER BY dav_fname, msg_id"
                        ).fetchall()
                    else:
                        return None, None, None, None
                    if not rows:
                        return None, None, None, None
                    files, _ = self._dav_rows_to_files(rows)
                    return ("01 - All Tracks", b.upper()), None, files, None
                return None, None, None, None

            # 02 - Albums / A..Z / {Album}
            if s0 == "02 - albums":
                if n == 1:
                    return ("02 - Albums",), self._dav_list_az_buckets("alb_dir_l", "az_alb"), None, None
                b = segs_lower[1]
                lo, hi = self._dav_az_bounds(b)
                if not lo and b != "#":
                    return None, None, None, None
                if n == 2:
                    ck = ("alb_b", b)
                    c = self._dav_cache.get(ck)
                    if c and c[0] == self._music_ver:
                        albs = c[1]
                    else:
                        if lo:
                            qrows = self.conn.execute(
                                "SELECT DISTINCT alb_dir FROM music_tracks WHERE alb_dir_l >= ? AND alb_dir_l < ? ORDER BY alb_dir_l",
                                (lo, hi),
                            ).fetchall()
                        else:
                            qrows = self.conn.execute(
                                "SELECT DISTINCT alb_dir FROM music_tracks WHERE alb_dir_l != '' AND (alb_dir_l < 'a' OR alb_dir_l >= '{') ORDER BY alb_dir_l"
                            ).fetchall()
                        albs = [r[0] for r in qrows if r[0]]
                        if len(self._dav_cache) > 512:
                            self._dav_cache.clear()
                        self._dav_cache[ck] = (self._music_ver, albs)
                    return ("02 - Albums", b.upper()), albs, None, None
                if n == 3:
                    rows = self.conn.execute(
                        f"SELECT {_f_cols} FROM music_tracks WHERE alb_dir_l = ? ORDER BY dav_fname, msg_id",
                        (segs_lower[2],),
                    ).fetchall()
                    if not rows:
                        return None, None, None, None
                    files, cov = self._dav_rows_to_files(rows)
                    return ("02 - Albums", b.upper(), rows[0]["alb_dir"]), None, files, cov
                return None, None, None, None

            # 03 - Artists / A..Z / {Artist} / {Album}
            if s0 == "03 - artists":
                if n == 1:
                    return ("03 - Artists",), self._dav_list_az_buckets("LOWER(artist)", "az_art"), None, None
                b = segs_lower[1]
                disp_list, norm_map = self._dav_artists_bucket_map(b)
                if not disp_list and b != "#" and not self._dav_az_bounds(b)[0]:
                    return None, None, None, None
                if n == 2:
                    return ("03 - Artists", b.upper()), disp_list, None, None
                hit = norm_map.get(segs_lower[2])
                if not hit:
                    return None, None, None, None
                art_disp, art_raw_l = hit
                if n == 3:
                    albs = [r[0] for r in self.conn.execute(
                        "SELECT DISTINCT alb_dir FROM music_tracks WHERE LOWER(artist) = ? ORDER BY alb_dir_l",
                        (art_raw_l,),
                    ).fetchall() if r[0]]
                    return ("03 - Artists", b.upper(), art_disp), albs, None, None
                if n == 4:
                    rows = self.conn.execute(
                        f"SELECT {_f_cols} FROM music_tracks WHERE LOWER(artist) = ? AND alb_dir_l = ? ORDER BY dav_fname, msg_id",
                        (art_raw_l, segs_lower[3]),
                    ).fetchall()
                    if not rows:
                        return None, None, None, None
                    files, cov = self._dav_rows_to_files(rows)
                    return ("03 - Artists", b.upper(), art_disp, rows[0]["alb_dir"]), None, files, cov
                return None, None, None, None

            # 04 - By Quality / {Quality} / {Album}
            if s0 == "04 - by quality":
                if n == 1:
                    c = self._dav_cache.get("all_q")
                    if c and c[0] == self._music_ver:
                        quals = c[1]
                    else:
                        quals = self._dav_distinct_skip_scan("qual_dir_l", "qual_dir")
                        self._dav_cache["all_q"] = (self._music_ver, quals)
                    return ("04 - By Quality",), quals, None, None
                ql = segs_lower[1]
                qchk = self.conn.execute("SELECT qual_dir FROM music_tracks WHERE qual_dir_l = ? LIMIT 1", (ql,)).fetchone()
                if not qchk:
                    return None, None, None, None
                qdisp = qchk[0]
                if n == 2:
                    ck = ("q_albs", ql)
                    c = self._dav_cache.get(ck)
                    if c and c[0] == self._music_ver:
                        albs = c[1]
                    else:
                        albs = [r[0] for r in self.conn.execute(
                            "SELECT DISTINCT alb_dir FROM music_tracks WHERE qual_dir_l = ? ORDER BY alb_dir_l",
                            (ql,),
                        ).fetchall() if r[0]]
                        if len(self._dav_cache) > 512:
                            self._dav_cache.clear()
                        self._dav_cache[ck] = (self._music_ver, albs)
                    return ("04 - By Quality", qdisp), albs, None, None
                if n == 3:
                    rows = self.conn.execute(
                        f"SELECT {_f_cols} FROM music_tracks WHERE qual_dir_l = ? AND alb_dir_l = ? ORDER BY dav_fname, msg_id",
                        (ql, segs_lower[2]),
                    ).fetchall()
                    if not rows:
                        return None, None, None, None
                    files, cov = self._dav_rows_to_files(rows)
                    return ("04 - By Quality", qdisp, rows[0]["alb_dir"]), None, files, cov
                return None, None, None, None

            # 05 - Dolby Atmos & Spatial / {Album}
            if s0 == "05 - dolby atmos & spatial":
                if n == 1:
                    c = self._dav_cache.get("sp_albs")
                    if c and c[0] == self._music_ver:
                        albs = c[1]
                    else:
                        albs = [r[0] for r in self.conn.execute(
                            "SELECT DISTINCT alb_dir FROM music_tracks WHERE is_atmos = 1 OR qual_dir_l IN (?,?,?,?) ORDER BY alb_dir_l",
                            _SQL_SPATIAL_QUALS,
                        ).fetchall() if r[0]]
                        self._dav_cache["sp_albs"] = (self._music_ver, albs)
                    return ("05 - Dolby Atmos & Spatial",), albs, None, None
                if n == 2:
                    rows = self.conn.execute(
                        f"SELECT {_f_cols} FROM music_tracks WHERE (is_atmos = 1 OR qual_dir_l IN (?,?,?,?)) AND alb_dir_l = ? ORDER BY dav_fname, msg_id",
                        (*_SQL_SPATIAL_QUALS, segs_lower[1]),
                    ).fetchall()
                    if not rows:
                        return None, None, None, None
                    files, cov = self._dav_rows_to_files(rows)
                    return ("05 - Dolby Atmos & Spatial", rows[0]["alb_dir"]), None, files, cov
                return None, None, None, None

            # 06 - Recently Added (flat latest 200 tracks)
            if s0 == "06 - recently added":
                if n == 1:
                    c = self._dav_cache.get("recent")
                    if c and c[0] == self._music_ver:
                        files = c[1]
                    else:
                        rows = self.conn.execute(
                            f"SELECT {_f_cols} FROM music_tracks ORDER BY msg_id DESC LIMIT 200"
                        ).fetchall()
                        files, _ = self._dav_rows_to_files(rows)
                        self._dav_cache["recent"] = (self._music_ver, files)
                    return ("06 - Recently Added",), None, files, None
                return None, None, None, None

            # 07 - By Source (Channels) / {Source} / {Quality} / {Album}
            if s0 == "07 - by source (channels)":
                tail = segs_lower[1:]
                if not tail:
                    return ("07 - By Source (Channels)",), self.dav_list_sources(), None, None
                dt = self.dav_resolve_dir(tail)
                if not dt:
                    return None, None, None, None
                full_t = ("07 - By Source (Channels)",) + dt
                if len(dt) == 1:
                    return full_t, self.dav_list_qualities(dt[0]), None, None
                if len(dt) == 2:
                    return full_t, self.dav_list_albums(dt[0], dt[1]), None, None
                if len(dt) == 3:
                    rows = self.conn.execute(
                        f"SELECT {_f_cols} FROM music_tracks WHERE src_dir_l = ? AND qual_dir_l = ? AND alb_dir_l = ? ORDER BY dav_fname, msg_id",
                        (dt[0].lower(), dt[1].lower(), dt[2].lower()),
                    ).fetchall()
                    files, cov = self._dav_rows_to_files(rows)
                    return full_t, None, files, cov
                return None, None, None, None

            # Legacy bookmark fallback: /{Source}/{Quality}/{Album}
            dt = self.dav_resolve_dir(segs_lower)
            if dt:
                if len(dt) == 1:
                    return dt, self.dav_list_qualities(dt[0]), None, None
                if len(dt) == 2:
                    return dt, self.dav_list_albums(dt[0], dt[1]), None, None
                if len(dt) == 3:
                    rows = self.conn.execute(
                        f"SELECT {_f_cols} FROM music_tracks WHERE src_dir_l = ? AND qual_dir_l = ? AND alb_dir_l = ? ORDER BY dav_fname, msg_id",
                        (dt[0].lower(), dt[1].lower(), dt[2].lower()),
                    ).fetchall()
                    files, cov = self._dav_rows_to_files(rows)
                    return dt, None, files, cov
        return None, None, None, None

    def dav_resolve_track_id(self, segs_lower: list):
        if not segs_lower:
            return None
        fn_l = segs_lower[-1]
        with self.lock:
            # 1. Disambiguated [tid] suffix -> exact O(1) PK hit
            m = _SQL_DAV_TID_RE.search(fn_l)
            if m:
                r = self.conn.execute("SELECT id FROM music_tracks WHERE id = ? LIMIT 1", (m.group(1),)).fetchone()
                if r:
                    return r[0]

            s0 = segs_lower[0]
            # 2. Folder-aware exact quality / artist / source disambiguation
            if s0 == "07 - by source (channels)" and len(segs_lower) == 5:
                r = self.conn.execute(
                    "SELECT id FROM music_tracks WHERE dav_full_norm = ? LIMIT 1",
                    ("/".join(segs_lower[1:]),),
                ).fetchone()
                if r:
                    return r[0]
            elif s0 == "04 - by quality" and len(segs_lower) == 4:
                r = self.conn.execute(
                    "SELECT id FROM music_tracks WHERE qual_dir_l = ? AND alb_dir_l = ? AND dav_fname = ? LIMIT 1",
                    (segs_lower[1], segs_lower[2], fn_l),
                ).fetchone()
                if r:
                    return r[0]
            elif s0 == "05 - dolby atmos & spatial" and len(segs_lower) == 3:
                r = self.conn.execute(
                    "SELECT id FROM music_tracks WHERE (is_atmos = 1 OR qual_dir_l IN (?,?,?,?)) AND alb_dir_l = ? AND dav_fname = ? LIMIT 1",
                    (*_SQL_SPATIAL_QUALS, segs_lower[1], fn_l),
                ).fetchone()
                if r:
                    return r[0]
            elif s0 == "03 - artists" and len(segs_lower) == 5:
                _, norm_map = self._dav_artists_bucket_map(segs_lower[1])
                hit = norm_map.get(segs_lower[2])
                if hit:
                    r = self.conn.execute(
                        "SELECT id FROM music_tracks WHERE LOWER(artist) = ? AND alb_dir_l = ? AND dav_fname = ? LIMIT 1",
                        (hit[1], segs_lower[3], fn_l),
                    ).fetchone()
                    if r:
                        return r[0]

            # 3. Standard legacy/album/filename fallbacks
            full_key = "/".join(segs_lower)
            r = self.conn.execute("SELECT id FROM music_tracks WHERE dav_full_norm = ? LIMIT 1", (full_key,)).fetchone()
            if r:
                return r[0]
            if len(segs_lower) >= 2:
                alb_fn = f"{segs_lower[-2]}/{fn_l}"
                r = self.conn.execute("SELECT id FROM music_tracks WHERE alb_fname_norm = ? LIMIT 1", (alb_fn,)).fetchone()
                if r:
                    return r[0]
            r = self.conn.execute("SELECT id FROM music_tracks WHERE dav_fname = ? LIMIT 1", (fn_l,)).fetchone()
            return r[0] if r else None

    # ---------- MUSIC SUBSONIC QUERIES (ZERO RAM CATALOG) ----------
    def subsonic_resolve_dir(self, dir_id: str):
        did = str(dir_id or "")
        with self.lock:
            if did.startswith("dir_src_"):
                r = self.conn.execute("SELECT src_dir FROM music_tracks WHERE src_dir_id = ? LIMIT 1", (did,)).fetchone()
                return {"id": did, "name": r[0], "parent": None, "level": 1, "path": (r[0],)} if r else None
            if did.startswith("dir_q_"):
                r = self.conn.execute(
                    "SELECT src_dir, src_dir_id, qual_dir FROM music_tracks WHERE qual_dir_id = ? LIMIT 1",
                    (did,),
                ).fetchone()
                return {"id": did, "name": r[2], "parent": r[1], "level": 2, "path": (r[0], r[2])} if r else None
            if did.startswith("dir_a_"):
                r = self.conn.execute(
                    "SELECT src_dir, qual_dir, qual_dir_id, alb_dir FROM music_tracks WHERE alb_dir_id = ? LIMIT 1",
                    (did,),
                ).fetchone()
                return {"id": did, "name": r[3], "parent": r[2], "level": 3, "path": (r[0], r[1], r[3])} if r else None
        return None

    def subsonic_get_artists(self) -> list:
        with self.lock:
            cached = self._sub_cache.get("artists")
            if cached and cached[0] == self._music_ver:
                return cached[1]
            rows = self.conn.execute("""
                SELECT artist_id, artist, COUNT(DISTINCT album_id) AS alb_cnt,
                       MAX(CASE WHEN has_art = 1 THEN id ELSE NULL END) AS cov
                FROM music_tracks
                GROUP BY artist_id
                ORDER BY LOWER(artist)
            """).fetchall()
            res = [{"id": r[0], "name": r[1], "albumCount": int(r[2] or 0), "coverArt": r[3]} for r in rows]
            self._sub_cache["artists"] = (self._music_ver, res)
            return res

    def subsonic_get_artist(self, artist_id: str):
        with self.lock:
            arow = self.conn.execute("SELECT artist FROM music_tracks WHERE artist_id = ? LIMIT 1", (str(artist_id),)).fetchone()
            if not arow:
                return None
            albs = self.conn.execute("""
                SELECT album_id, alb_dir, COUNT(*) AS scnt, COALESCE(SUM(duration), 0) AS dur,
                       MAX(CASE WHEN has_art = 1 THEN id ELSE NULL END) AS cov
                FROM music_tracks
                WHERE artist_id = ?
                GROUP BY album_id
                ORDER BY LOWER(alb_dir)
            """, (str(artist_id),)).fetchall()
            return {
                "id": str(artist_id),
                "name": arow[0],
                "albumCount": len(albs),
                "album": [
                    {
                        "id": r[0], "name": r[1], "artist": arow[0], "artistId": str(artist_id),
                        "songCount": int(r[2] or 0), "duration": int(r[3] or 0), "coverArt": r[4],
                    }
                    for r in albs
                ],
            }

    def _subsonic_all_albums_cached(self) -> list:
        cached = self._sub_cache.get("albums_raw")
        if cached and cached[0] == self._music_ver:
            return cached[1]
        rows = self.conn.execute("""
            SELECT album_id, alb_dir, MIN(artist) AS art, MIN(artist_id) AS art_id,
                   COUNT(*) AS scnt, COALESCE(SUM(duration), 0) AS dur,
                   MAX(CASE WHEN has_art = 1 THEN id ELSE NULL END) AS cov,
                   MAX(msg_id) AS max_mid,
                   MIN(qual_dir) AS qdir
            FROM music_tracks
            GROUP BY album_id
            ORDER BY LOWER(alb_dir)
        """).fetchall()
        raw_albs = [
            (
                {
                    "id": r[0], "name": r[1], "artist": r[2], "artistId": r[3],
                    "songCount": int(r[4] or 0), "duration": int(r[5] or 0), "coverArt": r[6],
                    "genre": re.sub(r"^\d+\s*-\s*", "", r[8] or "") or None,
                },
                int(r[7] or 0),
            )
            for r in rows
        ]
        self._sub_cache["albums_raw"] = (self._music_ver, raw_albs)
        self._sub_cache["albums"] = (self._music_ver, [x[0] for x in raw_albs])
        self._sub_cache["albums_newest"] = (self._music_ver, [x[0] for x in sorted(raw_albs, key=lambda x: -x[1])])
        self._sub_cache["albums_by_artist"] = (
            self._music_ver,
            [x[0] for x in sorted(raw_albs, key=lambda x: (str(x[0]["artist"] or "").lower(), str(x[0]["name"] or "").lower()))],
        )
        return raw_albs

    def subsonic_get_genres(self) -> list:
        with self.lock:
            c = self._sub_cache.get("genres")
            if c and c[0] == self._music_ver:
                return c[1]
            rows = self.conn.execute("""
                SELECT qual_dir, COUNT(*) AS scnt, COUNT(DISTINCT alb_dir_l) AS acnt
                FROM music_tracks
                WHERE qual_dir_l != ''
                GROUP BY qual_dir_l
                ORDER BY qual_dir_l
            """).fetchall()
            genres = []
            gmap = {}
            for r in rows:
                raw_q = r[0]
                clean_g = re.sub(r"^\d+\s*-\s*", "", raw_q).strip() or raw_q
                genres.append({"value": clean_g, "songCount": int(r[1] or 0), "albumCount": int(r[2] or 0)})
                gmap[clean_g.lower()] = raw_q.lower()
                gmap[raw_q.lower()] = raw_q.lower()
            self._sub_cache["genres"] = (self._music_ver, genres)
            self._sub_cache["genre_map"] = (self._music_ver, gmap)
            return genres

    def _subsonic_resolve_genre_qual(self, genre: str) -> str:
        g = str(genre or "").strip().lower()
        if not g:
            return ""
        self.subsonic_get_genres()
        gmap = (self._sub_cache.get("genre_map") or (0, {}))[1]
        if g in gmap:
            return gmap[g]
        for k, v in gmap.items():
            if g in k:
                return v
        return ""

    def subsonic_get_songs_by_genre(self, genre: str, offset: int = 0, count: int = 50) -> list:
        with self.lock:
            ql = self._subsonic_resolve_genre_qual(genre)
            if not ql:
                return []
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                WHERE qual_dir_l = ?
                ORDER BY alb_dir_l, dav_fname, msg_id
                LIMIT ? OFFSET ?
            """, (ql, max(1, min(500, int(count))), max(0, int(offset)))).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def subsonic_get_albums(self, offset: int = 0, size: int = 40, list_type: str = "alphabeticalByName", genre: str = "") -> list:
        off = max(0, int(offset))
        sz = max(1, min(500, int(size)))
        lt = str(list_type or "alphabeticalByName").strip()
        with self.lock:
            if lt == "starred":
                return []
            if lt == "byGenre" and genre:
                ql = self._subsonic_resolve_genre_qual(genre)
                if not ql:
                    return []
                rows = self.conn.execute("""
                    SELECT album_id, alb_dir, MIN(artist) AS art, MIN(artist_id) AS art_id,
                           COUNT(*) AS scnt, COALESCE(SUM(duration), 0) AS dur,
                           MAX(CASE WHEN has_art = 1 THEN id ELSE NULL END) AS cov,
                           MIN(qual_dir) AS qdir
                    FROM music_tracks
                    WHERE qual_dir_l = ?
                    GROUP BY album_id
                    ORDER BY LOWER(alb_dir)
                    LIMIT ? OFFSET ?
                """, (ql, sz, off)).fetchall()
                return [
                    {
                        "id": r[0], "name": r[1], "artist": r[2], "artistId": r[3],
                        "songCount": int(r[4] or 0), "duration": int(r[5] or 0), "coverArt": r[6],
                        "genre": re.sub(r"^\d+\s*-\s*", "", r[7] or "") or None,
                    }
                    for r in rows
                ]

            self._subsonic_all_albums_cached()
            if lt == "random":
                pool = self._sub_cache["albums"][1]
                return random.sample(pool, min(sz, len(pool))) if pool else []
            if lt in ("newest", "recent", "frequent", "highest"):
                albs = self._sub_cache["albums_newest"][1]
            elif lt == "alphabeticalByArtist":
                albs = self._sub_cache["albums_by_artist"][1]
            else:
                albs = self._sub_cache["albums"][1]
            return albs[off:off + sz]

    def subsonic_search_artists_albums(
        self, q: str, artist_offset: int = 0, artist_count: int = 20, album_offset: int = 0, album_count: int = 20
    ) -> tuple:
        ql = str(q or "").strip().lower()
        ao, ac = max(0, int(artist_offset)), max(0, min(500, int(artist_count)))
        bo, bc = max(0, int(album_offset)), max(0, min(500, int(album_count)))
        with self.lock:
            artists_all = self.subsonic_get_artists() if ac > 0 else []
            self._subsonic_all_albums_cached()
            albums_all = self._sub_cache["albums"][1] if bc > 0 else []

            if not ql or ql == "*":
                return artists_all[ao:ao + ac], albums_all[bo:bo + bc]

            if ac > 0:
                a_pre, a_sub = [], []
                for a in artists_all:
                    nl = str(a["name"] or "").lower()
                    if nl.startswith(ql):
                        a_pre.append(a)
                    elif ql in nl:
                        a_sub.append(a)
                art_hits = (a_pre + a_sub)[ao:ao + ac]
            else:
                art_hits = []

            if bc > 0:
                b_pre, b_sub = [], []
                for b in albums_all:
                    nl = str(b["name"] or "").lower()
                    al = str(b.get("artist") or "").lower()
                    if nl.startswith(ql):
                        b_pre.append(b)
                    elif ql in nl or ql in al:
                        b_sub.append(b)
                alb_hits = (b_pre + b_sub)[bo:bo + bc]
            else:
                alb_hits = []
            return art_hits, alb_hits

    def subsonic_list_songs_paged(self, offset: int = 0, count: int = 50) -> list:
        with self.lock:
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                ORDER BY msg_id DESC
                LIMIT ? OFFSET ?
            """, (max(1, min(500, int(count))), max(0, int(offset)))).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def subsonic_get_top_songs(self, artist_name: str, count: int = 50) -> list:
        an = str(artist_name or "").strip().lower()
        if not an:
            return []
        lim = max(1, min(200, int(count)))
        with self.lock:
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                WHERE LOWER(artist) = ?
                ORDER BY is_atmos DESC, msg_id DESC
                LIMIT ?
            """, (an, lim)).fetchall()
            if not rows:
                rows = self.conn.execute("""
                    SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                    FROM music_tracks
                    WHERE artist LIKE ?
                    ORDER BY is_atmos DESC, msg_id DESC
                    LIMIT ?
                """, (f"%{an}%", lim)).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def subsonic_get_similar_songs(self, item_id: str, count: int = 50) -> list:
        iid = str(item_id or "").strip()
        lim = max(1, min(200, int(count)))
        with self.lock:
            art_id, qual_l = None, None
            if iid.startswith("art_"):
                art_id = iid
            elif iid.startswith("alb_"):
                r = self.conn.execute("SELECT artist_id, qual_dir_l FROM music_tracks WHERE album_id = ? LIMIT 1", (iid,)).fetchone()
                if r:
                    art_id, qual_l = r[0], r[1]
            else:
                r = self.conn.execute("SELECT artist_id, qual_dir_l FROM music_tracks WHERE id = ? LIMIT 1", (iid,)).fetchone()
                if r:
                    art_id, qual_l = r[0], r[1]

            out = []
            seen = {iid}
            if art_id:
                rows = self.conn.execute("""
                    SELECT id, src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                    FROM music_tracks
                    WHERE artist_id = ? AND id != ?
                    ORDER BY RANDOM()
                    LIMIT ?
                """, (art_id, iid, lim)).fetchall()
                for r in rows:
                    seen.add(r["id"])
                    out.append(self._decorate_music_doc(r["doc_json"], r))
            if len(out) < lim and qual_l:
                need = lim - len(out)
                rows = self.conn.execute("""
                    SELECT id, src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                    FROM music_tracks
                    WHERE rowid IN (
                        SELECT rowid FROM music_tracks WHERE qual_dir_l = ? ORDER BY RANDOM() LIMIT ?
                    )
                """, (qual_l, need + 5)).fetchall()
                for r in rows:
                    if r["id"] not in seen and len(out) < lim:
                        seen.add(r["id"])
                        out.append(self._decorate_music_doc(r["doc_json"], r))
            if not out:
                return self.get_random_music_tracks(lim)
            return out

    def subsonic_resolve_cover_tid(self, raw_id: str) -> str:
        rid = str(raw_id or "").strip()
        if not rid:
            return ""
        with self.lock:
            if rid.startswith("alb_"):
                r = self.conn.execute("SELECT id FROM music_tracks WHERE album_id = ? AND has_art = 1 LIMIT 1", (rid,)).fetchone()
                return r[0] if r else ""
            if rid.startswith("art_"):
                r = self.conn.execute("SELECT id FROM music_tracks WHERE artist_id = ? AND has_art = 1 LIMIT 1", (rid,)).fetchone()
                return r[0] if r else ""
            return rid

    def subsonic_get_album(self, album_id: str):
        with self.lock:
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json, artist, artist_id, duration, has_art, id
                FROM music_tracks
                WHERE album_id = ?
                ORDER BY dav_fname, msg_id
            """, (str(album_id),)).fetchall()
            if not rows:
                return None
            songs = [self._decorate_music_doc(r["doc_json"], r) for r in rows]
            cov = next((r["id"] for r in rows if r["has_art"]), None)
            return {
                "id": str(album_id),
                "name": rows[0]["alb_dir"],
                "artist": rows[0]["artist"],
                "artistId": rows[0]["artist_id"],
                "songCount": len(songs),
                "duration": sum(int(r["duration"] or 0) for r in rows),
                "coverArt": cov,
                "tracks": songs,
            }

    def delete_music_ids(self, ids: list):
        if not ids:
            return
        params = [(str(x),) for x in ids]
        with self.lock:
            if self.has_fts5:
                self.conn.executemany(
                    "DELETE FROM music_fts WHERE rowid = (SELECT rowid FROM music_tracks WHERE id = ?)",
                    params,
                )
            self.conn.executemany("DELETE FROM music_tracks WHERE id = ?", params)
            self.conn.executemany("DELETE FROM music_msg_refs WHERE track_id = ?", params)
            self.conn.commit()
            self._music_ver += 1
            self._sub_cache.clear()
            self._dav_cache.clear()
            self._q_cache.clear()

    def delete_music_by_source(self, source_key: str):
        with self.lock:
            if self.has_fts5:
                self.conn.execute(
                    "DELETE FROM music_fts WHERE rowid IN (SELECT rowid FROM music_tracks WHERE source_key = ?)",
                    (str(source_key),),
                )
            self.conn.execute(
                "DELETE FROM music_msg_refs WHERE track_id IN (SELECT id FROM music_tracks WHERE source_key = ?)",
                (str(source_key),),
            )
            self.conn.execute("DELETE FROM music_tracks WHERE source_key = ?", (str(source_key),))
            self.conn.commit()
            self._music_ver += 1
            self._sub_cache.clear()
            self._dav_cache.clear()
            self._q_cache.clear()

    def clear_music(self):
        with self.lock:
            self.conn.execute("DELETE FROM music_tracks")
            self.conn.execute("DELETE FROM music_msg_refs")
            if self.has_fts5:
                self.conn.execute("DELETE FROM music_fts")
            self.conn.commit()
            self._music_ver += 1
            self._sub_cache.clear()
            self._dav_cache.clear()
            self._q_cache.clear()

    # ---------- VIDEO & SUBTITLES ----------
    def _decorate_video_doc(self, raw_json: str, row=None) -> dict:
        d = json.loads(raw_json)
        if row is not None:
            d["_dav_parts"] = (row["dav_p0"], row["dav_p1"], row["dav_p2"], row["dav_p3"])
            d["_dav_filename"] = row["dav_fname_disp"]
        return d

    def upsert_video_items(self, docs: list, source_maps: tuple = None, seen_full: dict = None, is_fresh_bulk: bool = False):
        if not docs:
            return
        by_key, by_cid, src_cats = source_maps if source_maps else ({}, {}, {})
        refine_fn = globals().get("_v_refine_media_type")
        norm_id_fn = globals().get("_v_normalize_lookup_id")
        q_bucket_fn = globals().get("_v_quality_bucket")
        if seen_full is None:
            seen_full = {}
        dedup_docs = {}
        for d in docs:
            iid_k = str(d.get("id") or "")
            if iid_k:
                dedup_docs[iid_k] = d
        if not dedup_docs:
            return

        rows = []
        ref_rows = []

        with self.lock:
            for d in dedup_docs.values():
                iid = str(d.get("id") or "")
                if not iid:
                    continue
                clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
                clean["id"] = iid
                for _fld in ("title", "clean_title", "fileName", "sourceFolder"):
                    if clean.get(_fld) and _SQL_PCT_RE.search(str(clean[_fld])):
                        clean[_fld] = _sql_decode_pct(clean[_fld])
                skey = str(clean.get("source_key") or "")
                if callable(refine_fn) and source_maps is not None:
                    refine_fn(clean, src_cats.get(skey, "auto"))

                cid_raw = clean.get("canonical_id") or f"destiny_m_{iid}"
                cid = norm_id_fn(cid_raw) if callable(norm_id_fn) else str(cid_raw).lower()
                clean["canonical_id"] = cid
                imdb_id = norm_id_fn(clean["imdb_id"]) if (clean.get("imdb_id") and callable(norm_id_fn)) else str(clean.get("imdb_id") or "").lower()
                tmdb_id = str(clean.get("tmdb_id") or "")
                kitsu_id = str(clean.get("kitsu_id") or "")
                anilist_id = str(clean.get("anilist_id") or "")

                chat_i = int(clean.get("chat_id") or 0)
                msg_i = int(clean.get("msg_id") or 0)
                cid_s = str(chat_i) if chat_i else ""
                mtype = str(clean.get("media_type") or "movie").lower()
                is_ani_mov = 1 if clean.get("is_anime_movie") else 0

                src_dir = (
                    by_key.get(skey)
                    or by_cid.get(cid_s)
                    or _sql_sanitize_dav(clean.get("sourceFolder") or "")
                    or _sql_sanitize_dav(f"Chat {cid_s}" if cid_s else "Cinema")
                )
                title = _sql_sanitize_dav(clean.get("title") or clean.get("clean_title") or "Untitled") or "Untitled"
                yr = int(clean.get("year") or 0)
                title_dir = f"{title} ({yr})" if yr else title

                raw_fname = _sql_sanitize_dav(clean.get("fileName") or f"{title}.mkv")
                seg_p = int(clean["segment_part"]) if clean.get("segment_part") else 0
                if seg_p:
                    if "." in raw_fname:
                        _stem, _ext = raw_fname.rsplit(".", 1)
                        _stem_clean = re.sub(r"(?i)[\s._-]*(?:part|cd|disc|disk)[\s._-]*0*\d{1,3}$", "", _stem).strip(" .-_")
                        if _stem_clean != _stem or not re.search(rf"(?i)\b(?:part|cd|disc|disk)[\s._-]*0*{seg_p}\b", _stem):
                            raw_fname = f"{_stem_clean or _stem} - Part {seg_p}.{_ext}"
                    elif not re.search(rf"(?i)\b(?:part|cd|disc|disk)[\s._-]*0*{seg_p}\b", raw_fname):
                        raw_fname = f"{raw_fname} - Part {seg_p}"

                is_asian_mov = 1 if clean.get("is_asian_movie") else 0
                if mtype == "movie" or is_ani_mov or is_asian_mov:
                    p1 = "03 - Anime Movies" if is_ani_mov else ("04 - Asian Movies" if is_asian_mov else "01 - Movies")
                    p2 = q_bucket_fn(clean) if callable(q_bucket_fn) else "04 - SD & Other"
                    p3 = title_dir
                else:
                    p1 = "03 - Anime" if mtype == "anime" else ("04 - Asian Dramas" if mtype == "asian_drama" else "02 - Series")
                    p2 = title_dir
                    p3 = f"Season {int(clean.get('season') or 1):02d}"
                p0 = src_dir

                dir_norm = f"{p0.lower()}/{p1.lower()}/{p2.lower()}/{p3.lower()}"
                fn_disp = raw_fname
                full_norm = f"{dir_norm}/{fn_disp.lower()}"
                clash = (full_norm in seen_full and seen_full[full_norm] != iid)
                if not clash and not is_fresh_bulk:
                    row_c = self.conn.execute(
                        "SELECT id FROM video_items WHERE dav_full_norm = ? AND id != ? LIMIT 1",
                        (full_norm, iid),
                    ).fetchone()
                    clash = row_c is not None
                if clash:
                    if "." in fn_disp:
                        st_n, ex_n = fn_disp.rsplit(".", 1)
                        fn_disp = f"{st_n} ({iid[-5:]}).{ex_n}"
                    else:
                        fn_disp = f"{fn_disp} ({iid[-5:]})"
                    full_norm = f"{dir_norm}/{fn_disp.lower()}"
                seen_full[full_norm] = iid

                rows.append((
                    iid, cid.lower(), imdb_id, tmdb_id, kitsu_id, anilist_id,
                    str(clean.get("provider") or "telegram"), skey, chat_i, msg_i,
                    mtype, is_ani_mov, 1 if clean.get("matched") else 0,
                    str(clean.get("title") or clean.get("clean_title") or ""),
                    yr, int(clean.get("added_at") or msg_i or 0),
                    p0, p0.lower(), p1, p1.lower(), p2, p2.lower(), p3, p3.lower(),
                    fn_disp, fn_disp.lower(), full_norm,
                    json.dumps(clean, ensure_ascii=False, separators=(",", ":")),
                ))

                if clean.get("is_zip_entry") and chat_i and msg_i:
                    ref_rows.append((chat_i, msg_i, "zip", iid))
                for p in (clean.get("zip_parts") or []):
                    if chat_i and p.get("msg_id"):
                        ref_rows.append((chat_i, int(p["msg_id"]), "split", iid))

            self.conn.executemany("""
                INSERT OR REPLACE INTO video_items (
                    id, canonical_id, imdb_id, tmdb_id, kitsu_id, anilist_id,
                    provider, source_key, chat_id, msg_id, media_type, is_anime_movie,
                    matched, title, year, added_at,
                    dav_p0, dav_p0_l, dav_p1, dav_p1_l, dav_p2, dav_p2_l, dav_p3, dav_p3_l,
                    dav_fname_disp, dav_fname, dav_full_norm, doc_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, rows)
            if ref_rows:
                self.conn.executemany(
                    "INSERT OR REPLACE INTO video_msg_refs(chat_id, msg_id, kind, item_id) VALUES (?,?,?,?)",
                    ref_rows,
                )
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def get_video_item(self, iid: str):
        with self.lock:
            row = self.conn.execute(
                "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE id = ?",
                (str(iid),),
            ).fetchone()
            return self._decorate_video_doc(row["doc_json"], row) if row else None

    def has_video_item(self, iid: str) -> bool:
        with self.lock:
            return self.conn.execute("SELECT 1 FROM video_items WHERE id = ? LIMIT 1", (str(iid),)).fetchone() is not None

    def find_videos_by_canonical(self, lookup_id: str) -> list:
        k = str(lookup_id or "").strip().lower()
        if not k:
            return []
        with self.lock:
            if k.startswith("tmdb:"):
                val = k.split(":", 1)[1]
                rows = self.conn.execute(
                    "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE tmdb_id = ? OR canonical_id = ?",
                    (val, k),
                ).fetchall()
            elif k.startswith("kitsu:"):
                val = k.split(":", 1)[1]
                rows = self.conn.execute(
                    "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE kitsu_id = ? OR canonical_id = ?",
                    (val, k),
                ).fetchall()
            elif k.startswith("anilist:"):
                val = k.split(":", 1)[1]
                rows = self.conn.execute(
                    "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE anilist_id = ? OR canonical_id = ?",
                    (val, k),
                ).fetchall()
            elif k.startswith("tt"):
                rows = self.conn.execute(
                    "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE imdb_id = ? OR canonical_id = ?",
                    (k, k),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE canonical_id = ?",
                    (k,),
                ).fetchall()
            return [self._decorate_video_doc(r["doc_json"], r) for r in rows]

    def add_video_msg_ref(self, chat_id: int, msg_id: int, kind: str, item_id: str = ""):
        with self.lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO video_msg_refs(chat_id, msg_id, kind, item_id) VALUES (?,?,?,?)",
                (int(chat_id), int(msg_id), str(kind), str(item_id)),
            )
            self.conn.commit()

    def has_video_msg_ref(self, chat_id: int, msg_id: int, kind: str = None) -> bool:
        with self.lock:
            if kind:
                r = self.conn.execute(
                    "SELECT 1 FROM video_msg_refs WHERE chat_id = ? AND msg_id = ? AND kind = ? LIMIT 1",
                    (int(chat_id), int(msg_id), str(kind)),
                ).fetchone()
            else:
                r = self.conn.execute(
                    "SELECT 1 FROM video_msg_refs WHERE chat_id = ? AND msg_id = ? LIMIT 1",
                    (int(chat_id), int(msg_id)),
                ).fetchone()
            return r is not None

    def clear_video_msg_refs_for_chat(self, chat_id: int):
        with self.lock:
            self.conn.execute("DELETE FROM video_msg_refs WHERE chat_id = ?", (int(chat_id),))
            self.conn.commit()

    def find_stale_zip_video_ids(self, chat_id: int, anchor_ids: set, keep_ids: set) -> list:
        if not anchor_ids:
            return []
        placeholders = ",".join("?" for _ in anchor_ids)
        with self.lock:
            rows = self.conn.execute(
                f"SELECT id FROM video_items WHERE chat_id = ? AND msg_id IN ({placeholders})",
                [int(chat_id), *[int(x) for x in anchor_ids]],
            ).fetchall()
            return [r[0] for r in rows if r[0] not in keep_ids and "_z" in r[0]]

    def list_video_items_by_source(self, source_key: str) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE source_key = ?",
                (str(source_key),),
            ).fetchall()
            return [self._decorate_video_doc(r["doc_json"], r) for r in rows]

    def list_unmatched_videos(self) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json FROM video_items WHERE matched = 0"
            ).fetchall()
            return [self._decorate_video_doc(r["doc_json"], r) for r in rows]

    def iter_video_items(self, batch_size: int = 1000):
        last_rowid = 0
        while True:
            with self.lock:
                rows = self.conn.execute("""
                    SELECT rowid, dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json
                    FROM video_items
                    WHERE rowid > ?
                    ORDER BY rowid ASC
                    LIMIT ?
                """, (last_rowid, int(batch_size))).fetchall()
            if not rows:
                break
            last_rowid = rows[-1][0]
            for r in rows:
                yield self._decorate_video_doc(r["doc_json"], r)

    def iter_video_items_m3u(self, batch_size: int = 1000):
        rconn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=30.0)
        rconn.row_factory = sqlite3.Row
        try:
            rconn.execute("PRAGMA query_only=ON;")
            rconn.execute("PRAGMA busy_timeout=30000;")
            rconn.execute("PRAGMA cache_size=-2000;")
            rconn.execute("PRAGMA temp_store=MEMORY;")
            cur = rconn.execute("""
                SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json
                FROM video_items
                ORDER BY dav_p0_l, media_type, LOWER(title), msg_id
            """)
            while True:
                rows = cur.fetchmany(int(batch_size))
                if not rows:
                    break
                for r in rows:
                    yield self._decorate_video_doc(r["doc_json"], r)
        finally:
            rconn.close()

    def sample_video_items(self, limit: int = 25) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT doc_json FROM video_items WHERE provider != 'gdrive' LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
            return [json.loads(r[0]) for r in rows]

    def count_video(self, source_key: str = None) -> tuple:
        with self.lock:
            if source_key:
                row = self.conn.execute(
                    "SELECT COUNT(*), COALESCE(SUM(matched), 0) FROM video_items WHERE source_key = ?",
                    (str(source_key),),
                ).fetchone()
            else:
                row = self.conn.execute("SELECT COUNT(*), COALESCE(SUM(matched), 0) FROM video_items").fetchone()
            tot = int(row[0] or 0)
            m = int(row[1] or 0)
            return tot, m, max(0, tot - m)

    def video_dashboard_stats(self) -> dict:
        with self.lock:
            r = self.conn.execute("""
                SELECT
                    COUNT(*),
                    COALESCE(SUM(CASE WHEN provider = 'gdrive' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'movie' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'series' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'anime' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'asian_drama' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(matched), 0)
                FROM video_items
            """).fetchone()
            tot = int(r[0] or 0)
            m = int(r[6] or 0)
            return {
                "total": tot,
                "gdrive": int(r[1] or 0),
                "movies": int(r[2] or 0),
                "series": int(r[3] or 0),
                "anime": int(r[4] or 0),
                "asian_dramas": int(r[5] or 0),
                "matched": m,
                "unmatched": max(0, tot - m),
            }

    def gdrive_video_stats(self) -> dict:
        with self.lock:
            r = self.conn.execute("""
                SELECT
                    COUNT(*),
                    COALESCE(SUM(CASE WHEN media_type = 'movie' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'series' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'anime' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN media_type = 'asian_drama' THEN 1 ELSE 0 END), 0)
                FROM video_items WHERE provider = 'gdrive'
            """).fetchone()
            return {
                "total": int(r[0] or 0),
                "movies": int(r[1] or 0),
                "series": int(r[2] or 0),
                "anime": int(r[3] or 0),
                "asian_dramas": int(r[4] or 0),
            }

    # ---------- VIDEO WEBDAV QUERIES (ZERO RAM TREE) ----------
    def video_dav_list_dir(self, segs_lower: list):
        """Returns (canonical_dir_tuple, child_dir_names_or_None, leaf_items_or_None)."""
        n = len(segs_lower)
        ck = ("vdav", tuple(segs_lower)) if n < 4 else None
        with self.lock:
            if ck is not None:
                hit = self._v_cache.get(ck)
                if hit and hit[0] == self._video_ver:
                    return hit[1]
            res = self._video_dav_list_dir_uncached(segs_lower, n)
            if ck is not None and res[0] is not None:
                if len(self._v_cache) > 512:
                    self._v_cache.clear()
                self._v_cache[ck] = (self._video_ver, res)
            return res

    def _video_dav_list_dir_uncached(self, segs_lower: list, n: int):
        if True:
            if n == 0:
                dirs = [r[0] for r in self.conn.execute(
                    "SELECT DISTINCT dav_p0 FROM video_items ORDER BY dav_p0_l"
                ).fetchall() if r[0]]
                return (), dirs, None
            if n == 1:
                chk = self.conn.execute("SELECT dav_p0 FROM video_items WHERE dav_p0_l = ? LIMIT 1", (segs_lower[0],)).fetchone()
                if not chk:
                    return None, None, None
                dirs = [r[0] for r in self.conn.execute(
                    "SELECT DISTINCT dav_p1 FROM video_items WHERE dav_p0_l = ? ORDER BY dav_p1_l",
                    (segs_lower[0],),
                ).fetchall() if r[0]]
                return (chk[0],), dirs, None
            if n == 2:
                chk = self.conn.execute(
                    "SELECT dav_p0, dav_p1 FROM video_items WHERE dav_p0_l = ? AND dav_p1_l = ? LIMIT 1",
                    (segs_lower[0], segs_lower[1]),
                ).fetchone()
                if not chk:
                    return None, None, None
                dirs = [r[0] for r in self.conn.execute(
                    "SELECT DISTINCT dav_p2 FROM video_items WHERE dav_p0_l = ? AND dav_p1_l = ? ORDER BY dav_p2_l",
                    (segs_lower[0], segs_lower[1]),
                ).fetchall() if r[0]]
                return (chk[0], chk[1]), dirs, None
            if n == 3:
                chk = self.conn.execute(
                    "SELECT dav_p0, dav_p1, dav_p2 FROM video_items WHERE dav_p0_l = ? AND dav_p1_l = ? AND dav_p2_l = ? LIMIT 1",
                    (segs_lower[0], segs_lower[1], segs_lower[2]),
                ).fetchone()
                if not chk:
                    return None, None, None
                dirs = [r[0] for r in self.conn.execute(
                    "SELECT DISTINCT dav_p3 FROM video_items WHERE dav_p0_l = ? AND dav_p1_l = ? AND dav_p2_l = ? ORDER BY dav_p3_l",
                    (segs_lower[0], segs_lower[1], segs_lower[2]),
                ).fetchall() if r[0]]
                return (chk[0], chk[1], chk[2]), dirs, None
            if n == 4:
                rows = self.conn.execute("""
                    SELECT dav_p0, dav_p1, dav_p2, dav_p3, dav_fname_disp, doc_json
                    FROM video_items
                    WHERE dav_p0_l = ? AND dav_p1_l = ? AND dav_p2_l = ? AND dav_p3_l = ?
                    ORDER BY dav_fname
                """, (segs_lower[0], segs_lower[1], segs_lower[2], segs_lower[3])).fetchall()
                if not rows:
                    return None, None, None
                r0 = rows[0]
                return (r0["dav_p0"], r0["dav_p1"], r0["dav_p2"], r0["dav_p3"]), None, [self._decorate_video_doc(r["doc_json"], r) for r in rows]
        return None, None, None

    def video_dav_resolve_item_id(self, segs_lower: list):
        if not segs_lower:
            return None
        with self.lock:
            full_norm = "/".join(segs_lower)
            r = self.conn.execute("SELECT id FROM video_items WHERE dav_full_norm = ? LIMIT 1", (full_norm,)).fetchone()
            if r:
                return r[0]
            r = self.conn.execute("SELECT id FROM video_items WHERE dav_fname = ? LIMIT 1", (segs_lower[-1],)).fetchone()
            return r[0] if r else None

    # ---------- VIDEO SUBTITLES ----------
    def upsert_video_subtitles(self, docs: list):
        if not docs:
            return
        norm_id_fn = globals().get("_v_normalize_lookup_id")
        dedup = {str(d["id"]): d for d in docs if isinstance(d, dict) and d.get("id")}
        if not dedup:
            return
        rows = []
        for d in dedup.values():
            sid = str(d.get("id") or "")
            if not sid:
                continue
            clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
            clean["id"] = sid
            if clean.get("fileName") and _SQL_PCT_RE.search(str(clean["fileName"])):
                clean["fileName"] = _sql_decode_pct(clean["fileName"])
            cid = norm_id_fn(clean["canonical_id"]) if (clean.get("canonical_id") and callable(norm_id_fn)) else str(clean.get("canonical_id") or "").lower()
            imdb = norm_id_fn(clean["imdb_id"]) if (clean.get("imdb_id") and callable(norm_id_fn)) else str(clean.get("imdb_id") or "").lower()
            rows.append((
                sid, cid.lower(), imdb.lower(),
                str(clean.get("tmdb_id") or ""),
                str(clean.get("kitsu_id") or ""),
                str(clean.get("anilist_id") or ""),
                str(clean.get("source_key") or ""),
                json.dumps(clean, ensure_ascii=False, separators=(",", ":")),
            ))
        with self.lock:
            self.conn.executemany("""
                INSERT OR REPLACE INTO video_subtitles (
                    id, canonical_id, imdb_id, tmdb_id, kitsu_id, anilist_id, source_key, doc_json
                ) VALUES (?,?,?,?,?,?,?,?)
            """, rows)
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def get_video_subtitle(self, sid: str):
        with self.lock:
            r = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE id = ?", (str(sid),)).fetchone()
            return json.loads(r[0]) if r else None

    def has_video_subtitle(self, sid: str) -> bool:
        with self.lock:
            return self.conn.execute("SELECT 1 FROM video_subtitles WHERE id = ? LIMIT 1", (str(sid),)).fetchone() is not None

    def find_subtitles_by_canonical(self, lookup_id: str) -> list:
        k = str(lookup_id or "").strip().lower()
        if not k:
            return []
        with self.lock:
            if k.startswith("tmdb:"):
                val = k.split(":", 1)[1]
                rows = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE tmdb_id = ? OR canonical_id = ?", (val, k)).fetchall()
            elif k.startswith("kitsu:"):
                val = k.split(":", 1)[1]
                rows = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE kitsu_id = ? OR canonical_id = ?", (val, k)).fetchall()
            elif k.startswith("anilist:"):
                val = k.split(":", 1)[1]
                rows = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE anilist_id = ? OR canonical_id = ?", (val, k)).fetchall()
            elif k.startswith("tt"):
                rows = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE imdb_id = ? OR canonical_id = ?", (k, k)).fetchall()
            else:
                rows = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE canonical_id = ?", (k,)).fetchall()
            return [json.loads(r[0]) for r in rows]

    def list_video_subtitles_by_source(self, source_key: str) -> list:
        with self.lock:
            rows = self.conn.execute("SELECT doc_json FROM video_subtitles WHERE source_key = ?", (str(source_key),)).fetchall()
            return [json.loads(r[0]) for r in rows]

    def count_video_subtitles(self) -> int:
        return self.count_table("video_subtitles")

    def delete_video_ids(self, ids: list):
        if not ids:
            return
        params = [(str(x),) for x in ids]
        with self.lock:
            self.conn.executemany("DELETE FROM video_items WHERE id = ?", params)
            self.conn.executemany("DELETE FROM video_msg_refs WHERE item_id = ?", params)
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def delete_video_items_by_source(self, source_key: str):
        with self.lock:
            self.conn.execute(
                "DELETE FROM video_msg_refs WHERE item_id IN (SELECT id FROM video_items WHERE source_key = ?)",
                (str(source_key),),
            )
            self.conn.execute("DELETE FROM video_items WHERE source_key = ?", (str(source_key),))
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def delete_video_subtitles(self, ids: list):
        if not ids:
            return
        with self.lock:
            self.conn.executemany("DELETE FROM video_subtitles WHERE id = ?", [(str(x),) for x in ids])
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def delete_video_subtitles_by_source(self, source_key: str):
        with self.lock:
            self.conn.execute("DELETE FROM video_subtitles WHERE source_key = ?", (str(source_key),))
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def clear_video(self):
        with self.lock:
            self.conn.execute("DELETE FROM video_items")
            self.conn.execute("DELETE FROM video_msg_refs")
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    def clear_video_subtitles(self):
        with self.lock:
            self.conn.execute("DELETE FROM video_subtitles")
            self.conn.commit()
            self._video_ver += 1
            self._v_cache.clear()

    # ---------- STREAMING EXPORT (ZERO RAM SPIKE FOR BACKUPS) ----------
    def iter_raw_json(self, table: str, batch_size: int = 1000):
        if table not in ("music_tracks", "video_items", "video_subtitles"):
            return
        last_rowid = 0
        while True:
            with self.lock:
                rows = self.conn.execute(
                    f"SELECT rowid, doc_json FROM {table} WHERE rowid > ? ORDER BY rowid ASC LIMIT ?",
                    (last_rowid, int(batch_size)),
                ).fetchall()
            if not rows:
                break
            last_rowid = rows[-1][0]
            for _, raw_j in rows:
                yield raw_j

    def count_table(self, table: str) -> int:
        if table not in ("music_tracks", "video_items", "video_subtitles"):
            return 0
        with self.lock:
            return int(self.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] or 0)

    # ---------- SCAN SKIP / ERROR / UNMATCHED LOGS ----------
    def record_scan_logs_bulk(self, entries: list, max_per_service: int = 2500):
        if not entries:
            return
        now_ts = int(time.time())
        rows = []
        services_seen = set()
        for e in entries:
            svc = str(e.get("service") or "").strip().lower()
            skey = str(e.get("source_key") or "").strip()
            mid = int(e.get("msg_id") or 0)
            if not svc or not skey or mid <= 0:
                continue
            services_seen.add(svc)
            rows.append((
                svc,
                skey,
                str(e.get("source_title") or skey)[:140],
                int(e.get("chat_id") or 0),
                int(e.get("topic_id") or 0),
                mid,
                str(e.get("msg_link") or "")[:300],
                str(e.get("file_name") or "")[:300],
                str(e.get("mime_type") or "")[:80],
                int(e.get("size_bytes") or 0),
                str(e.get("category") or "skipped").strip().lower(),
                str(e.get("reason") or "")[:300],
                int(e.get("ts") or now_ts),
            ))
        if not rows:
            return
        with self.lock:
            self.conn.executemany("""
                INSERT OR REPLACE INTO scan_skip_logs (
                    service, source_key, source_title, chat_id, topic_id, msg_id,
                    msg_link, file_name, mime_type, size_bytes, category, reason, ts
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, rows)
            for svc in services_seen:
                cnt = int(self.conn.execute(
                    "SELECT COUNT(*) FROM scan_skip_logs WHERE service = ?", (svc,)
                ).fetchone()[0] or 0)
                if cnt > max_per_service:
                    excess = cnt - max_per_service
                    self.conn.execute("""
                        DELETE FROM scan_skip_logs
                        WHERE rowid IN (
                            SELECT rowid FROM scan_skip_logs
                            WHERE service = ?
                            ORDER BY ts ASC, msg_id ASC
                            LIMIT ?
                        )
                    """, (svc, excess))
            self.conn.commit()

    def record_scan_log(self, **kwargs):
        self.record_scan_logs_bulk([kwargs])

    def list_scan_logs(self, service: str, source_key: str = "", category: str = "", limit: int = 400) -> tuple:
        svc = str(service or "").strip().lower()
        skey = str(source_key or "").strip()
        cat = str(category or "").strip().lower()
        lim = max(1, min(2500, int(limit or 400)))
        with self.lock:
            c_where = "WHERE service = ?"
            c_args = [svc]
            if skey:
                c_where += " AND source_key = ?"
                c_args.append(skey)
            cnt_row = self.conn.execute(f"""
                SELECT
                    COUNT(*),
                    COALESCE(SUM(CASE WHEN category = 'skipped' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN category = 'error' THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN category = 'unmatched' THEN 1 ELSE 0 END), 0)
                FROM scan_skip_logs {c_where}
            """, c_args).fetchone()
            counts = {
                "total": int(cnt_row[0] or 0),
                "skipped": int(cnt_row[1] or 0),
                "error": int(cnt_row[2] or 0),
                "unmatched": int(cnt_row[3] or 0),
            }

            where = c_where
            args = list(c_args)
            if cat and cat != "all":
                where += " AND category = ?"
                args.append(cat)
            args.append(lim)
            rows = self.conn.execute(f"""
                SELECT source_key, source_title, chat_id, topic_id, msg_id, msg_link,
                       file_name, mime_type, size_bytes, category, reason, ts
                FROM scan_skip_logs
                {where}
                ORDER BY ts DESC, msg_id DESC
                LIMIT ?
            """, args).fetchall()
            items = [
                {
                    "source_key": r["source_key"],
                    "source_title": r["source_title"],
                    "chat_id": int(r["chat_id"] or 0),
                    "topic_id": int(r["topic_id"] or 0),
                    "msg_id": int(r["msg_id"] or 0),
                    "msg_link": r["msg_link"],
                    "file_name": r["file_name"],
                    "mime_type": r["mime_type"],
                    "size_bytes": int(r["size_bytes"] or 0),
                    "category": r["category"],
                    "reason": r["reason"],
                    "ts": int(r["ts"] or 0),
                }
                for r in rows
            ]
            return items, counts

    def clear_scan_logs(self, service: str, source_key: str = None) -> int:
        svc = str(service or "").strip().lower()
        with self.lock:
            if source_key:
                cur = self.conn.execute(
                    "DELETE FROM scan_skip_logs WHERE service = ? AND source_key = ?",
                    (svc, str(source_key)),
                )
            else:
                cur = self.conn.execute("DELETE FROM scan_skip_logs WHERE service = ?", (svc,))
            self.conn.commit()
            return int(cur.rowcount or 0)

    def export_scan_logs_text(self, service: str, source_key: str = "", category: str = "") -> str:
        items, counts = self.list_scan_logs(service, source_key=source_key, category=category, limit=2500)
        label = "STREMIO / CINEMA" if str(service).lower() == "video" else "MUSIC SERVER"
        lines = [
            f"DESTINY TG PORTAL — {label} SCAN DIAGNOSTIC LOG",
            f"Exported: {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}",
            f"Filter: source={source_key or 'ALL'} | category={category or 'all'}",
            f"Totals: {counts['total']} total ({counts['skipped']} skipped, {counts['error']} errors, {counts['unmatched']} unmatched/untagged)",
            "=" * 78,
            "",
        ]
        if not items:
            lines.append("No skipped, errored, or unmatched entries recorded.")
            return "\n".join(lines) + "\n"

        def _fmt_sz(n: int) -> str:
            if not n or n <= 0:
                return "-"
            for u in ("B", "KB", "MB", "GB"):
                if n < 1024 or u == "GB":
                    return f"{n:.2f} {u}" if u in ("MB", "GB") else f"{int(n)} {u}"
                n /= 1024.0
            return f"{n:.2f} TB"

        for idx, it in enumerate(items, start=1):
            cat_tag = str(it["category"]).upper()
            meta_bits = []
            if it["size_bytes"] > 0:
                meta_bits.append(_fmt_sz(it["size_bytes"]))
            if it["mime_type"]:
                meta_bits.append(it["mime_type"])
            meta_str = f" ({' | '.join(meta_bits)})" if meta_bits else ""
            link_str = it["msg_link"] or f"msg #{it['msg_id']}"
            lines.append(f"{idx}. [{cat_tag}] {it['source_title']} ({it['source_key']})")
            lines.append(f"   Link  : {link_str}")
            lines.append(f"   File  : {it['file_name'] or '(no file)'}{meta_str}")
            lines.append(f"   Reason: {it['reason']}")
            lines.append("")
        return "\n".join(lines)

    def close(self):
        with self.lock:
            self._sub_cache.clear()
            self._dav_cache.clear()
            self._q_cache.clear()
            self._v_cache.clear()
            try:
                self.conn.execute("PRAGMA optimize;")
            except Exception:
                pass
            try:
                self.conn.close()
            except Exception:
                pass

class SQLiteCacheManager:
    def __init__(self):
        self._stores = {}
        self._lock = threading.Lock()

    def get(self, user_id: int) -> TenantSQLiteStore:
        uid = int(user_id)
        with self._lock:
            st = self._stores.get(uid)
            if st is None:
                st = TenantSQLiteStore(uid)
                self._stores[uid] = st
            return st

    def close_user(self, user_id: int):
        uid = int(user_id)
        with self._lock:
            st = self._stores.pop(uid, None)
        if st is not None:
            st.close()


sqlite_cache = SQLiteCacheManager()

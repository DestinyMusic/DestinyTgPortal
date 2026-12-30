# -*- coding: utf-8 -*-
"""
Per-user Local SQLite + FTS5 Disk Cache (Write-Through Mirror of MongoDB).
Keeps full Music & Stremio catalogs on local SSD (~4 MB RAM cap per DB) while
MongoDB remains the durable multi-shard cloud source of truth.
"""

import asyncio
import json
import os
import re
import sqlite3
import threading
import time
from pathlib import Path

_SQLITE_DATA_DIR = Path(os.environ.get("SQLITE_CACHE_DIR", "/app/data"))
try:
    _SQLITE_DATA_DIR.mkdir(parents=True, exist_ok=True)
except OSError:
    _SQLITE_DATA_DIR = Path("./data")
    _SQLITE_DATA_DIR.mkdir(parents=True, exist_ok=True)

_FTS_TOKEN_RE = re.compile(r"[^\w\s]", re.UNICODE)


class TenantSQLiteStore:
    def __init__(self, user_id: int):
        self.user_id = int(user_id)
        self.path = _SQLITE_DATA_DIR / f"tenant_{self.user_id}.db"
        self.lock = threading.RLock()
        self.has_fts5 = False
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        with self.lock:
            c = self.conn
            c.execute("PRAGMA journal_mode=WAL;")
            c.execute("PRAGMA synchronous=NORMAL;")
            c.execute("PRAGMA temp_store=MEMORY;")
            c.execute("PRAGMA cache_size=-4000;")  # ~4 MB page cache cap
            c.execute("PRAGMA mmap_size=33554432;")  # 32 MB OS mmap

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
                    album TEXT NOT NULL DEFAULT '',
                    tagged INTEGER NOT NULL DEFAULT 0,
                    is_atmos INTEGER NOT NULL DEFAULT 0,
                    is_zip_entry INTEGER NOT NULL DEFAULT 0,
                    src_dir TEXT NOT NULL DEFAULT '',
                    qual_dir TEXT NOT NULL DEFAULT '',
                    alb_dir TEXT NOT NULL DEFAULT '',
                    dav_fname TEXT NOT NULL DEFAULT '',
                    dav_full_norm TEXT NOT NULL DEFAULT '',
                    doc_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_mt_source ON music_tracks(source_key);
                CREATE INDEX IF NOT EXISTS idx_mt_isrc ON music_tracks(isrc) WHERE isrc != '';
                CREATE INDEX IF NOT EXISTS idx_mt_tagged ON music_tracks(tagged);
                CREATE INDEX IF NOT EXISTS idx_mt_chat_msg ON music_tracks(chat_id, msg_id);
                CREATE INDEX IF NOT EXISTS idx_mt_dav_tree ON music_tracks(src_dir, qual_dir, alb_dir);
                CREATE INDEX IF NOT EXISTS idx_mt_dav_full ON music_tracks(dav_full_norm);
                CREATE INDEX IF NOT EXISTS idx_mt_dav_fname ON music_tracks(dav_fname);
                CREATE INDEX IF NOT EXISTS idx_mt_artist ON music_tracks(artist);
                CREATE INDEX IF NOT EXISTS idx_mt_album ON music_tracks(album);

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
                    dav_full_norm TEXT NOT NULL DEFAULT '',
                    dav_fname TEXT NOT NULL DEFAULT '',
                    doc_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_vi_canon ON video_items(canonical_id);
                CREATE INDEX IF NOT EXISTS idx_vi_imdb ON video_items(imdb_id) WHERE imdb_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_tmdb ON video_items(tmdb_id) WHERE tmdb_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_kitsu ON video_items(kitsu_id) WHERE kitsu_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_anilist ON video_items(anilist_id) WHERE anilist_id != '';
                CREATE INDEX IF NOT EXISTS idx_vi_source ON video_items(source_key);
                CREATE INDEX IF NOT EXISTS idx_vi_prov_type ON video_items(provider, media_type, added_at DESC);
                CREATE INDEX IF NOT EXISTS idx_vi_dav_full ON video_items(dav_full_norm);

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
                CREATE INDEX IF NOT EXISTS idx_vs_source ON video_subtitles(source_key);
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
    def upsert_music_tracks(self, docs: list):
        if not docs:
            return
        rows = []
        fts_ids = []
        fts_rows = []
        for d in docs:
            tid = str(d.get("id") or "")
            if not tid:
                continue
            clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
            src_dir = str(d.get("_webdav_source") or clean.get("sourceFolder") or "Music Library")
            qual_dir = str(d.get("_webdav_quality") or clean.get("qualityFolder") or "21 - Other Audio")
            alb_dir = str(d.get("_webdav_album") or clean.get("album") or "Singles")
            dav_fname = str(d.get("_webdav_filename") or clean.get("fileName") or f"{tid}.flac")
            dav_full = f"{src_dir.lower()}/{qual_dir.lower()}/{alb_dir.lower()}/{dav_fname.lower()}"
            tagged = 1 if (
                clean.get("tagged") is True
                or (clean.get("tagged") is None and str(clean.get("artist") or "").strip().lower() not in ("", "unknown", "unknown artist", "<unknown>"))
            ) else 0
            title = str(clean.get("title") or "")
            artist = str(clean.get("artist") or "Unknown Artist")
            album = str(clean.get("album") or "")
            isrc = str(clean.get("isrc") or "").strip().upper()

            rows.append((
                tid,
                str(clean.get("source_key") or ""),
                int(clean.get("chat_id") or 0),
                int(clean.get("msg_id") or 0),
                isrc,
                title,
                artist,
                album,
                tagged,
                1 if clean.get("isAtmos") else 0,
                1 if clean.get("is_zip_entry") else 0,
                src_dir,
                qual_dir,
                alb_dir,
                dav_fname.lower(),
                dav_full,
                json.dumps(clean, ensure_ascii=False, separators=(",", ":")),
            ))
            if self.has_fts5:
                fts_ids.append((tid,))
                fts_rows.append((tid, title, artist, album, isrc))

        with self.lock:
            self.conn.executemany("""
                INSERT OR REPLACE INTO music_tracks (
                    id, source_key, chat_id, msg_id, isrc, title, artist, album,
                    tagged, is_atmos, is_zip_entry, src_dir, qual_dir, alb_dir,
                    dav_fname, dav_full_norm, doc_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, rows)
            if self.has_fts5 and fts_rows:
                self.conn.executemany("DELETE FROM music_fts WHERE track_id = ?", fts_ids)
                self.conn.executemany(
                    "INSERT INTO music_fts(track_id, title, artist, album, isrc) VALUES (?,?,?,?,?)",
                    fts_rows,
                )
            self.conn.commit()

    def get_music_track(self, tid: str):
        with self.lock:
            row = self.conn.execute("SELECT doc_json FROM music_tracks WHERE id = ?", (str(tid),)).fetchone()
            return json.loads(row[0]) if row else None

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

    def search_music_candidates(self, q: str, limit: int = 250) -> list:
        clean_q = (q or "").strip()
        with self.lock:
            if not clean_q:
                rows = self.conn.execute(
                    "SELECT doc_json FROM music_tracks ORDER BY is_atmos DESC, msg_id DESC LIMIT ?",
                    (int(limit),),
                ).fetchall()
                return [json.loads(r[0]) for r in rows]

            tokens = [t for t in _FTS_TOKEN_RE.sub(" ", clean_q).split() if len(t) >= 2][:8]
            if self.has_fts5 and tokens:
                # Prefix match on all tokens (AND), then broaden to OR if too few hits
                fts_and = " AND ".join(f'"{t}"*' for t in tokens)
                rows = self.conn.execute("""
                    SELECT m.doc_json FROM music_fts f
                    JOIN music_tracks m ON m.id = f.track_id
                    WHERE music_fts MATCH ?
                    LIMIT ?
                """, (fts_and, int(limit))).fetchall()
                if len(rows) < 15 and len(tokens) > 1:
                    fts_or = " OR ".join(f'"{t}"*' for t in tokens)
                    rows = self.conn.execute("""
                        SELECT m.doc_json FROM music_fts f
                        JOIN music_tracks m ON m.id = f.track_id
                        WHERE music_fts MATCH ?
                        LIMIT ?
                    """, (fts_or, int(limit))).fetchall()
                if rows:
                    return [json.loads(r[0]) for r in rows]

            like_p = f"%{clean_q}%"
            rows = self.conn.execute("""
                SELECT doc_json FROM music_tracks
                WHERE title LIKE ? OR artist LIKE ? OR album LIKE ? OR isrc = ?
                LIMIT ?
            """, (like_p, like_p, like_p, clean_q.upper(), int(limit))).fetchall()
            return [json.loads(r[0]) for r in rows]

    def delete_music_ids(self, ids: list):
        if not ids:
            return
        params = [(str(x),) for x in ids]
        with self.lock:
            self.conn.executemany("DELETE FROM music_tracks WHERE id = ?", params)
            if self.has_fts5:
                self.conn.executemany("DELETE FROM music_fts WHERE track_id = ?", params)
            self.conn.commit()

    def delete_music_by_source(self, source_key: str):
        with self.lock:
            if self.has_fts5:
                self.conn.execute(
                    "DELETE FROM music_fts WHERE track_id IN (SELECT id FROM music_tracks WHERE source_key = ?)",
                    (str(source_key),),
                )
            self.conn.execute("DELETE FROM music_tracks WHERE source_key = ?", (str(source_key),))
            self.conn.commit()

    def clear_music(self):
        with self.lock:
            self.conn.execute("DELETE FROM music_tracks")
            if self.has_fts5:
                self.conn.execute("DELETE FROM music_fts")
            self.conn.commit()

    # ---------- VIDEO ----------
    def upsert_video_items(self, docs: list):
        if not docs:
            return
        rows = []
        for d in docs:
            iid = str(d.get("id") or "")
            if not iid:
                continue
            clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
            dav_parts = d.get("_dav_parts") or ()
            dav_fname = str(d.get("_dav_filename") or clean.get("fileName") or f"{iid}.mkv")
            dav_full = ("/".join(str(p).lower() for p in dav_parts) + "/" + dav_fname.lower()) if dav_parts else dav_fname.lower()
            rows.append((
                iid,
                str(clean.get("canonical_id") or "").lower(),
                str(clean.get("imdb_id") or "").lower(),
                str(clean.get("tmdb_id") or ""),
                str(clean.get("kitsu_id") or ""),
                str(clean.get("anilist_id") or ""),
                str(clean.get("provider") or "telegram"),
                str(clean.get("source_key") or ""),
                int(clean.get("chat_id") or 0),
                int(clean.get("msg_id") or 0),
                str(clean.get("media_type") or "movie"),
                1 if clean.get("is_anime_movie") else 0,
                1 if clean.get("matched") else 0,
                str(clean.get("title") or clean.get("clean_title") or ""),
                int(clean.get("year") or 0),
                int(clean.get("added_at") or clean.get("msg_id") or 0),
                dav_full,
                dav_fname.lower(),
                json.dumps(clean, ensure_ascii=False, separators=(",", ":")),
            ))
        with self.lock:
            self.conn.executemany("""
                INSERT OR REPLACE INTO video_items (
                    id, canonical_id, imdb_id, tmdb_id, kitsu_id, anilist_id,
                    provider, source_key, chat_id, msg_id, media_type, is_anime_movie,
                    matched, title, year, added_at, dav_full_norm, dav_fname, doc_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, rows)
            self.conn.commit()

    def upsert_video_subtitles(self, docs: list):
        if not docs:
            return
        rows = []
        for d in docs:
            sid = str(d.get("id") or "")
            if not sid:
                continue
            clean = {k: v for k, v in d.items() if not k.startswith("_") and v is not None}
            rows.append((
                sid,
                str(clean.get("canonical_id") or "").lower(),
                str(clean.get("imdb_id") or "").lower(),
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

    def delete_video_ids(self, ids: list):
        if not ids:
            return
        with self.lock:
            self.conn.executemany("DELETE FROM video_items WHERE id = ?", [(str(x),) for x in ids])
            self.conn.commit()

    def delete_video_by_source(self, source_key: str):
        with self.lock:
            self.conn.execute("DELETE FROM video_items WHERE source_key = ?", (str(source_key),))
            self.conn.execute("DELETE FROM video_subtitles WHERE source_key = ?", (str(source_key),))
            self.conn.commit()

    def clear_video(self):
        with self.lock:
            self.conn.execute("DELETE FROM video_items")
            self.conn.commit()

    def clear_video_subtitles(self):
        with self.lock:
            self.conn.execute("DELETE FROM video_subtitles")
            self.conn.commit()

    # ---------- STREAMING EXPORT (ZERO RAM SPIKE FOR BACKUPS) ----------
    def iter_raw_json(self, table: str, batch_size: int = 1000):
        """Yields raw doc_json strings in small batches directly from SQLite disk."""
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

    def close(self):
        with self.lock:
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

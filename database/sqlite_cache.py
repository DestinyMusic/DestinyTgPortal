# -*- coding: utf-8 -*-
"""
Per-user Local SQLite + FTS5 Disk Cache (Write-Through Mirror of MongoDB).
Keeps full Music & Stremio catalogs on local SSD (~4 MB RAM cap per DB) while
MongoDB remains the durable multi-shard cloud source of truth.
"""

import hashlib
import json
import os
import re
import sqlite3
import threading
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
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        with self.lock:
            c = self.conn
            c.execute("PRAGMA journal_mode=WAL;")
            c.execute("PRAGMA synchronous=NORMAL;")
            c.execute("PRAGMA temp_store=MEMORY;")
            c.execute("PRAGMA cache_size=-4000;")   # ~4 MB page cache cap
            c.execute("PRAGMA mmap_size=33554432;")  # 32 MB OS mmap

            # Auto-upgrade Phase 1 music_tracks schema if new indexed columns are absent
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
    def _decorate_music_doc(self, raw_json: str, row=None) -> dict:
        d = json.loads(raw_json)
        if row is not None:
            d["_webdav_source"] = row["src_dir"]
            d["_webdav_quality"] = row["qual_dir"]
            d["_webdav_album"] = row["alb_dir"]
            d["_webdav_filename"] = row["dav_fname_disp"]
        return d

    def upsert_music_tracks(self, docs: list, source_maps: tuple = None):
        if not docs:
            return
        by_key, by_cid = source_maps if source_maps else ({}, {})
        qual_fn = globals().get("_music_classify_quality_folder")
        ext_fn = globals().get("_music_webdav_ext")
        art_fn = globals().get("_music_format_artist")
        seen_full = {}

        rows = []
        fts_ids = []
        fts_rows = []
        ref_rows = []

        with self.lock:
            for d in docs:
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
                else:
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
                self.conn.executemany("DELETE FROM music_fts WHERE track_id = ?", fts_ids)
                self.conn.executemany(
                    "INSERT INTO music_fts(track_id, title, artist, album, isrc) VALUES (?,?,?,?,?)",
                    fts_rows,
                )
            if ref_rows:
                self.conn.executemany(
                    "INSERT OR REPLACE INTO music_msg_refs(chat_id, msg_id, kind, track_id) VALUES (?,?,?,?)",
                    ref_rows,
                )
            self.conn.commit()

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
            rows = self.conn.execute(
                "SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json FROM music_tracks ORDER BY RANDOM() LIMIT ?",
                (max(1, min(200, int(limit))),),
            ).fetchall()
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
        with self.lock:
            if not clean_q:
                order = "ORDER BY is_atmos DESC, msg_id DESC" if prefers_atmos else "ORDER BY msg_id DESC"
                rows = self.conn.execute(
                    f"SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json FROM music_tracks {order} LIMIT ?",
                    (int(limit),),
                ).fetchall()
                return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

            tokens = [t for t in _FTS_TOKEN_RE.sub(" ", clean_q).split() if len(t) >= 2][:8]
            if self.has_fts5 and tokens:
                fts_and = " AND ".join(f'"{t}"*' for t in tokens)
                try:
                    rows = self.conn.execute("""
                        SELECT m.src_dir, m.qual_dir, m.alb_dir, m.dav_fname_disp, m.doc_json
                        FROM music_fts f
                        JOIN music_tracks m ON m.id = f.track_id
                        WHERE music_fts MATCH ?
                        LIMIT ?
                    """, (fts_and, int(limit))).fetchall()
                    if len(rows) < 20 and len(tokens) > 1:
                        fts_or = " OR ".join(f'"{t}"*' for t in tokens)
                        rows = self.conn.execute("""
                            SELECT m.src_dir, m.qual_dir, m.alb_dir, m.dav_fname_disp, m.doc_json
                            FROM music_fts f
                            JOIN music_tracks m ON m.id = f.track_id
                            WHERE music_fts MATCH ?
                            LIMIT ?
                        """, (fts_or, int(limit))).fetchall()
                    if rows:
                        return [self._decorate_music_doc(r["doc_json"], r) for r in rows]
                except sqlite3.OperationalError:
                    pass

            like_p = f"%{clean_q}%"
            rows = self.conn.execute("""
                SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                FROM music_tracks
                WHERE title LIKE ? OR artist LIKE ? OR album LIKE ? OR isrc = ?
                LIMIT ?
            """, (like_p, like_p, like_p, clean_q.upper(), int(limit))).fetchall()
            return [self._decorate_music_doc(r["doc_json"], r) for r in rows]

    def iter_music_tracks_ordered(self, batch_size: int = 1000):
        offset = 0
        while True:
            with self.lock:
                rows = self.conn.execute("""
                    SELECT src_dir, qual_dir, alb_dir, dav_fname_disp, doc_json
                    FROM music_tracks
                    ORDER BY src_dir_l, qual_dir, alb_dir_l, LOWER(title)
                    LIMIT ? OFFSET ?
                """, (int(batch_size), int(offset))).fetchall()
            if not rows:
                break
            offset += len(rows)
            for r in rows:
                yield self._decorate_music_doc(r["doc_json"], r)

    # ---------- MUSIC WEBDAV QUERIES (ZERO RAM TREE) ----------
    def dav_list_sources(self) -> list:
        with self.lock:
            return [r[0] for r in self.conn.execute(
                "SELECT DISTINCT src_dir FROM music_tracks ORDER BY src_dir_l"
            ).fetchall() if r[0]]

    def dav_list_qualities(self, src_dir: str) -> list:
        with self.lock:
            return [r[0] for r in self.conn.execute(
                "SELECT DISTINCT qual_dir FROM music_tracks WHERE src_dir_l = ? ORDER BY qual_dir",
                (src_dir.lower(),),
            ).fetchall() if r[0]]

    def dav_list_albums(self, src_dir: str, qual_dir: str) -> list:
        with self.lock:
            return [r[0] for r in self.conn.execute(
                "SELECT DISTINCT alb_dir FROM music_tracks WHERE src_dir_l = ? AND qual_dir_l = ? ORDER BY alb_dir_l",
                (src_dir.lower(), qual_dir.lower()),
            ).fetchall() if r[0]]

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

    def dav_resolve_track_id(self, segs_lower: list):
        if not segs_lower:
            return None
        with self.lock:
            full_key = "/".join(segs_lower)
            r = self.conn.execute("SELECT id FROM music_tracks WHERE dav_full_norm = ? LIMIT 1", (full_key,)).fetchone()
            if r:
                return r[0]
            if len(segs_lower) >= 2:
                alb_fn = f"{segs_lower[-2]}/{segs_lower[-1]}"
                r = self.conn.execute("SELECT id FROM music_tracks WHERE alb_fname_norm = ? LIMIT 1", (alb_fn,)).fetchone()
                if r:
                    return r[0]
            r = self.conn.execute("SELECT id FROM music_tracks WHERE dav_fname = ? LIMIT 1", (segs_lower[-1],)).fetchone()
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
            rows = self.conn.execute("""
                SELECT artist_id, artist, COUNT(DISTINCT album_id) AS alb_cnt,
                       MAX(CASE WHEN has_art = 1 THEN id ELSE NULL END) AS cov
                FROM music_tracks
                GROUP BY artist_id
                ORDER BY LOWER(artist)
            """).fetchall()
            return [{"id": r[0], "name": r[1], "albumCount": int(r[2] or 0), "coverArt": r[3]} for r in rows]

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

    def subsonic_get_albums(self, offset: int = 0, size: int = 40) -> list:
        with self.lock:
            rows = self.conn.execute("""
                SELECT album_id, alb_dir, MIN(artist) AS art, MIN(artist_id) AS art_id,
                       COUNT(*) AS scnt, COALESCE(SUM(duration), 0) AS dur,
                       MAX(CASE WHEN has_art = 1 THEN id ELSE NULL END) AS cov
                FROM music_tracks
                GROUP BY album_id
                ORDER BY LOWER(alb_dir)
                LIMIT ? OFFSET ?
            """, (int(size), int(offset))).fetchall()
            return [
                {
                    "id": r[0], "name": r[1], "artist": r[2], "artistId": r[3],
                    "songCount": int(r[4] or 0), "duration": int(r[5] or 0), "coverArt": r[6],
                }
                for r in rows
            ]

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
            self.conn.executemany("DELETE FROM music_tracks WHERE id = ?", params)
            self.conn.executemany("DELETE FROM music_msg_refs WHERE track_id = ?", params)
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
            self.conn.execute(
                "DELETE FROM music_msg_refs WHERE track_id IN (SELECT id FROM music_tracks WHERE source_key = ?)",
                (str(source_key),),
            )
            self.conn.execute("DELETE FROM music_tracks WHERE source_key = ?", (str(source_key),))
            self.conn.commit()

    def clear_music(self):
        with self.lock:
            self.conn.execute("DELETE FROM music_tracks")
            self.conn.execute("DELETE FROM music_msg_refs")
            if self.has_fts5:
                self.conn.execute("DELETE FROM music_fts")
            self.conn.commit()

    # ---------- VIDEO (READY FOR PHASE 3) ----------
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

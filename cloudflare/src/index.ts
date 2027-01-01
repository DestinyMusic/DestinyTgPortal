import {
  MtprotoRpcError,
  PhysicalSegment,
  ResolvedMediaBundle,
  streamTelegramStateless,
} from "./mtproto_stateless";
import { getCryptoStatus } from "./aes_ige";

export interface Env {
  STREAM_SECRET: string;
  PORTAL_URL?: string;
  MAX_WINDOW_MB?: string;
  TG_CHUNK_KB?: string;
}

type TgPartTuple = [number, number];

const WORKER_VERSION = 5;
const DEFAULT_WINDOW_MB = 3; // Aligned 3x1MB chunks stay safely under Free-tier 10ms CPU
const EDGE_CACHE_MAX_BYTES = 1024 * 1024;
const SYNC_MAX_AGE_SEC = 300;
const RESOLVE_CACHE_TTL_MS = 25 * 60 * 1000;
const RESOLVE_CACHE_MAX = 200;
const PROXY_REDIRECT_TTL_MS = 5 * 60 * 1000;
const PROXY_REDIRECT_MAX = 200;
const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder();

let _isolateUtcDay = "";
let _isolateReqCount = 0;
let _cachedSecret = "";
let _cachedHmacKey: CryptoKey | null = null;
let _syncedPortalUrl = "";
let _syncedBotCount = 0;

const _resolveCache = new Map<string, { bundle: ResolvedMediaBundle; expiresAt: number }>();
const _proxyRedirectCache = new Map<string, { kind: string; payload: any; expiresAt: number }>();
const _botFloodUntil = new Map<string, number>();

function utcDayNow(): string {
  return new Date().toISOString().slice(0, 10);
}

function bumpCounter() {
  const today = utcDayNow();
  if (_isolateUtcDay !== today) {
    _isolateUtcDay = today;
    _isolateReqCount = 0;
  }
  _isolateReqCount += 1;
}

function corsHeaders(extra: Record<string, string> = {}): Record<string, string> {
  return {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, HEAD, POST, PROPFIND, OPTIONS",
    "Access-Control-Allow-Headers": "Range, If-Range, Authorization, Depth, Content-Type, Accept, Origin",
    "Access-Control-Expose-Headers":
      "Content-Range, Content-Length, Accept-Ranges, Content-Type, Content-Disposition, X-Destiny-Worker, X-Destiny-Cache",
    "Access-Control-Max-Age": "86400",
    "X-Destiny-Worker": `v${WORKER_VERSION}-mtproto-stateless`,
    ...extra,
  };
}

function contentDispositionHeader(filename: string): string | null {
  const clean = String(filename || "").replace(/[\r\n"]/g, "_").trim();
  if (!clean) return null;
  const ascii = clean.replace(/[^\x20-\x7E]/g, "_");
  return `inline; filename="${ascii}"; filename*=UTF-8''${encodeURIComponent(clean)}`;
}

function b64urlToBytes(b64u: string): Uint8Array<ArrayBuffer> {
  const pad = "=".repeat((4 - (b64u.length % 4)) % 4);
  const b64 = b64u.replace(/-/g, "+").replace(/_/g, "/") + pad;
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function hexToBytes(hex: string): Uint8Array<ArrayBuffer> | null {
  const clean = String(hex || "").trim().toLowerCase();
  if (!clean || clean.length % 2 !== 0 || !/^[0-9a-f]+$/.test(clean)) return null;
  const out = new Uint8Array(clean.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(clean.slice(i * 2, i * 2 + 2), 16);
  return out;
}

function bytesToHex(buf: ArrayBuffer): string {
  return Array.from(new Uint8Array(buf), (b) => b.toString(16).padStart(2, "0")).join("");
}

async function getHmacKey(secret: string): Promise<CryptoKey> {
  if (_cachedHmacKey && _cachedSecret === secret) return _cachedHmacKey;
  _cachedSecret = secret;
  _cachedHmacKey = await crypto.subtle.importKey(
    "raw",
    TEXT_ENCODER.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["verify", "sign"]
  );
  return _cachedHmacKey;
}

async function signPortalHeaders(secret: string, method: string, path: string, bodyStr = ""): Promise<Record<string, string>> {
  const ts = String(Math.floor(Date.now() / 1000));
  const key = await getHmacKey(secret);
  const sigBuf = await crypto.subtle.sign(
    "HMAC",
    key,
    TEXT_ENCODER.encode(`${ts}\n${method.toUpperCase()} ${path}\n${bodyStr}`)
  );
  return { "X-CF-Time": ts, "X-CF-Sig": bytesToHex(sigBuf) };
}

async function verifyToken(token: string, secret: string, expectedKind: string): Promise<any> {
  if (!secret) throw { status: 500, msg: "Worker STREAM_SECRET is not configured." };
  if (!token) throw { status: 401, msg: "Missing stream token." };
  const dot = token.indexOf(".");
  if (dot <= 0 || dot !== token.lastIndexOf(".")) throw { status: 401, msg: "Malformed token." };

  const payloadB64 = token.slice(0, dot);
  const sigBytes = b64urlToBytes(token.slice(dot + 1));
  const key = await getHmacKey(secret);
  const ok = await crypto.subtle.verify("HMAC", key, sigBytes, TEXT_ENCODER.encode(payloadB64));
  if (!ok) throw { status: 403, msg: "Invalid signature." };

  const payload = JSON.parse(TEXT_DECODER.decode(b64urlToBytes(payloadB64)));
  const nowSec = Math.floor(Date.now() / 1000);
  if (payload.exp && nowSec > Number(payload.exp)) throw { status: 403, msg: "Token expired." };
  if (expectedKind && payload.k !== expectedKind) throw { status: 403, msg: "Route mismatch." };
  return payload;
}

async function verifySignedSyncRequest(
  secret: string,
  method: string,
  path: string,
  bodyStr: string,
  ts: string,
  sigHex: string
): Promise<boolean> {
  if (!secret || !ts || !sigHex) return false;
  const tsNum = Number(ts);
  if (!Number.isFinite(tsNum) || Math.abs(Math.floor(Date.now() / 1000) - tsNum) > SYNC_MAX_AGE_SEC) {
    return false;
  }
  const sigBytes = hexToBytes(sigHex);
  if (!sigBytes) return false;
  const key = await getHmacKey(secret);
  const msg = `${ts}\n${method.toUpperCase()} ${path}\n${bodyStr}`;
  return await crypto.subtle.verify("HMAC", key, sigBytes, new TextEncoder().encode(msg));
}

function normalizePortalOrigin(raw: string): string {
  let clean = String(raw || "").trim().replace(/\/+$/, "");
  if (!clean) return "";
  try {
    const u = new URL(clean);
    if (/^\d{1,3}(\.\d{1,3}){3}$/.test(u.hostname)) {
      u.hostname = `${u.hostname.replace(/\./g, "-")}.sslip.io`;
      clean = u.toString().replace(/\/+$/, "");
    }
  } catch {}
  return clean;
}

function getPortalOrigin(env: Env): string {
  return normalizePortalOrigin(_syncedPortalUrl || env.PORTAL_URL || "");
}

function clampWindowBytes(requested: any, env: Env): number {
  const maxMb = Math.max(1, Math.min(64, Number(env.MAX_WINDOW_MB || DEFAULT_WINDOW_MB)));
  const maxBytes = maxMb * 1024 * 1024;
  const req = Number(requested || maxBytes);
  if (!Number.isFinite(req) || req <= 0) return maxBytes;
  return Math.max(1024 * 1024, Math.min(maxBytes, Math.floor(req)));
}

function getChunkBytes(env: Env): number {
  return Number(env.TG_CHUNK_KB || 512) === 1024 ? 1024 * 1024 : 512 * 1024;
}

function alignClampedEnd(
  start: number,
  end: number,
  totalSize: number,
  windowBytes: number,
  innerOffset = 0,
  chunkSize = 0
): number {
  let clamped = Math.min(totalSize - 1, end);
  if (windowBytes <= 0) return clamped;

  if (chunkSize > 0 && clamped - start + 1 > chunkSize) {
    const physStart = innerOffset + start;
    const alignedPhysStart = Math.floor(physStart / chunkSize) * chunkSize;
    const maxChunks = Math.max(1, Math.floor(windowBytes / chunkSize));
    const maxLogicalEnd = alignedPhysStart + maxChunks * chunkSize - innerOffset - 1;
    if (clamped > maxLogicalEnd) {
      clamped = Math.max(start, maxLogicalEnd);
    }
  } else if (clamped - start + 1 > windowBytes) {
    clamped = Math.min(totalSize - 1, start + windowBytes - 1);
  }
  return clamped;
}

function parseRange(
  rangeHeader: string,
  totalSize: number,
  windowBytes: number,
  innerOffset = 0,
  chunkSize = 0
) {
  if (!rangeHeader || !rangeHeader.toLowerCase().startsWith("bytes=")) return null;
  const spec = rangeHeader.slice(6).split(",")[0].trim();
  const dash = spec.indexOf("-");
  if (dash === -1) throw { status: 416, msg: "Invalid Range." };

  const left = spec.slice(0, dash).trim();
  const right = spec.slice(dash + 1).trim();
  let start = 0;
  let end = totalSize - 1;

  if (left === "") {
    const suffix = Number(right);
    if (!Number.isInteger(suffix) || suffix <= 0) throw { status: 416, msg: "Invalid suffix Range." };
    start = Math.max(0, totalSize - suffix);
  } else {
    start = Number(left);
    if (!Number.isInteger(start) || start < 0 || start >= totalSize) {
      throw { status: 416, msg: "Range start out of bounds." };
    }
    if (right !== "") {
      end = Math.min(totalSize - 1, Number(right));
      if (!Number.isInteger(end) || end < start) throw { status: 416, msg: "Invalid Range end." };
    }
  }

  end = alignClampedEnd(start, end, totalSize, windowBytes, innerOffset, chunkSize);
  return { start, end, length: end - start + 1 };
}

function parseTgParts(rawParts: any): TgPartTuple[] | undefined {
  if (!Array.isArray(rawParts) || rawParts.length === 0) return undefined;
  const out: TgPartTuple[] = [];
  for (const item of rawParts) {
    if (Array.isArray(item) && item.length >= 2) {
      const mid = Number(item[0]);
      const sz = Number(item[1]);
      if (!Number.isInteger(mid) || mid <= 0 || !Number.isFinite(sz) || sz <= 0) {
        throw { status: 400, msg: "Invalid parts tuple." };
      }
      out.push([mid, Math.floor(sz)]);
    } else if (item && typeof item === "object") {
      const mid = Number(item.mid ?? item.msg_id ?? item.m);
      const sz = Number(item.s ?? item.size ?? item.l);
      if (!Number.isInteger(mid) || mid <= 0 || !Number.isFinite(sz) || sz <= 0) {
        throw { status: 400, msg: "Invalid parts entry." };
      }
      out.push([mid, Math.floor(sz)]);
    }
  }
  return out;
}

function activeExcludedBots(): string[] {
  const now = Date.now();
  const out: string[] = [];
  for (const [bid, until] of _botFloodUntil.entries()) {
    if (until > now) out.push(bid);
    else _botFloodUntil.delete(bid);
  }
  return out;
}

async function resolveViaPortal(
  env: Env,
  chatId: string | number,
  msgIds: number[],
  forceRefresh = false,
  extraExclude: string[] = []
): Promise<ResolvedMediaBundle> {
  const portal = getPortalOrigin(env);
  if (!portal) {
    throw { status: 503, msg: "PORTAL_URL secret is not configured on Worker." };
  }

  const uniqueMids = Array.from(new Set(msgIds)).sort((a, b) => a - b);
  const cacheKey = `${chatId}:${uniqueMids.join(",")}`;
  const now = Date.now();
  const excluded = new Set([...activeExcludedBots(), ...extraExclude]);

  if (!forceRefresh) {
    const hit = _resolveCache.get(cacheKey);
    if (hit && now < hit.expiresAt && !excluded.has(hit.bundle.botId)) {
      return hit.bundle;
    }
  }

  const qs = new URLSearchParams({
    cid: String(chatId),
    mids: uniqueMids.join(","),
  });
  if (forceRefresh) qs.set("force", "1");
  if (excluded.size > 0) qs.set("exclude", Array.from(excluded).join(","));

  const path = "/api/cf/resolve";
  const headers = await signPortalHeaders(String(env.STREAM_SECRET || ""), "GET", path, "");
  const resp = await fetch(`${portal}${path}?${qs.toString()}`, { method: "GET", headers });
  if (!resp.ok) {
    const txt = await resp.text().catch(() => "");
    throw { status: 502, msg: `Portal resolve failed (HTTP ${resp.status}): ${txt.slice(0, 140)}` };
  }

  const data = (await resp.json()) as any;
  if (!data?.ok || !data?.dc_keys || !data?.parts) {
    throw { status: 502, msg: `Invalid resolve payload: ${data?.error || "empty"}` };
  }

  const bundle: ResolvedMediaBundle = {
    botId: String(data.bot_id || "0"),
    apiId: Number(data.api_id || 0),
    dcKeys: data.dc_keys,
    parts: data.parts,
  };

  if (_resolveCache.size >= RESOLVE_CACHE_MAX) {
    const oldest = _resolveCache.keys().next().value;
    if (oldest) _resolveCache.delete(oldest);
  }
  _resolveCache.set(cacheKey, { bundle, expiresAt: now + RESOLVE_CACHE_TTL_MS });
  return bundle;
}

async function handleApiSync(request: Request, env: Env): Promise<Response> {
  const secret = String(env.STREAM_SECRET || "");
  if (!secret) {
    return new Response(JSON.stringify({ ok: false, error: "STREAM_SECRET missing" }), {
      status: 500,
      headers: { "Content-Type": "application/json" },
    });
  }
  const bodyStr = await request.text();
  const valid = await verifySignedSyncRequest(
    secret,
    "POST",
    "/api/sync",
    bodyStr,
    request.headers.get("X-CF-Time") || "",
    request.headers.get("X-CF-Sig") || ""
  );
  if (!valid) {
    return new Response(JSON.stringify({ ok: false, error: "Invalid signature" }), {
      status: 401,
      headers: { "Content-Type": "application/json" },
    });
  }

  try {
    const parsed = JSON.parse(bodyStr || "{}");
    const rawPortal = String(parsed.portal_url ?? parsed.portalUrl ?? "").trim().replace(/\/+$/, "");
    if (rawPortal) _syncedPortalUrl = rawPortal;
    if (Array.isArray(parsed.bots)) _syncedBotCount = parsed.bots.length;
    _resolveCache.clear();
    _proxyRedirectCache.clear();
    _botFloodUntil.clear();
    const portal = getPortalOrigin(env);
    return new Response(
      JSON.stringify({
        ok: true,
        source: "stateless",
        bot_slots: Math.max(1, _syncedBotCount),
        has_mtproto: Boolean(portal),
        has_portal_proxy: Boolean(portal),
      }),
      { status: 200, headers: { "Content-Type": "application/json" } }
    );
  } catch (err: any) {
    return new Response(JSON.stringify({ ok: false, error: String(err?.message || err) }), {
      status: 400,
      headers: { "Content-Type": "application/json" },
    });
  }
}

async function handleTgStateless(
  request: Request,
  payload: any,
  env: Env,
  ctx: ExecutionContext
): Promise<Response> {
  const chatId = payload.cid;
  const messageId = Number(payload.mid || 0);
  const totalSize = Number(payload.s || 0);
  const innerOffset = Math.max(0, Math.floor(Number(payload.o || 0)));
  const compMethod = Number(payload.z || 0);
  const parts = parseTgParts(payload.p);

  if (!chatId || !messageId || totalSize <= 0) {
    return new Response("Invalid MTProto token payload.", { status: 400, headers: corsHeaders() });
  }
  if (compMethod !== 0) {
    return new Response("DEFLATE ZIPs require server fallback in stateless mode.", {
      status: 501,
      headers: corsHeaders(),
    });
  }

  const windowBytes = clampWindowBytes(payload.w, env);
  const chunkSize = getChunkBytes(env);
  const rangeHdr = request.headers.get("Range") || "";
  const parsed = rangeHdr ? parseRange(rangeHdr, totalSize, windowBytes, innerOffset, chunkSize) : null;
  const cd = contentDispositionHeader(payload.n || "");

  // Non-Range HEAD must report the full file size (200 OK), not the clamped window
  if (request.method === "HEAD" && !parsed) {
    const headHeaders: Record<string, string> = {
      "Content-Type": payload.m || "application/octet-stream",
      "Accept-Ranges": "bytes",
      "Content-Length": String(totalSize),
      "Cache-Control": "private, max-age=3600",
    };
    if (cd) headHeaders["Content-Disposition"] = cd;
    return new Response(null, { status: 200, headers: corsHeaders(headHeaders) });
  }

  const start = parsed ? parsed.start : 0;
  // Clamp even non-Range GET requests to an aligned chunk boundary so Free CPU never overflows
  const end = parsed
    ? parsed.end
    : alignClampedEnd(0, totalSize - 1, totalSize, windowBytes, innerOffset, chunkSize);
  const expectedLen = end - start + 1;
  const status: 200 | 206 = parsed || end < totalSize - 1 ? 206 : 200;

  const baseHeaders: Record<string, string> = {
    "Content-Type": payload.m || "application/octet-stream",
    "Accept-Ranges": "bytes",
    "Content-Length": String(expectedLen),
    "Cache-Control": "private, max-age=3600",
  };
  if (status === 206) {
    baseHeaders["Content-Range"] = `bytes ${start}-${end}/${totalSize}`;
  }
  if (cd) baseHeaders["Content-Disposition"] = cd;

  if (request.method === "HEAD") {
    return new Response(null, { status, headers: corsHeaders(baseHeaders) });
  }

  // 1. Edge Cache for small header/tail probes (<= 1 MB)
  const isCacheableProbe = expectedLen <= EDGE_CACHE_MAX_BYTES;
  const cache = (caches as any).default as Cache | undefined;
  let cacheKey: Request | null = null;
  if (isCacheableProbe && cache) {
    const keyUrl = `https://edge-cache.destiny.internal/tg5/${encodeURIComponent(String(chatId))}/${messageId}/${innerOffset}/${start}-${end}`;
    cacheKey = new Request(keyUrl, { method: "GET" });
    const hit = await cache.match(cacheKey);
    if (hit) {
      const h = new Headers(hit.headers);
      h.set("X-Destiny-Cache", "HIT");
      return new Response(hit.body, { status, headers: h });
    }
  }

  // 2. Build physical byte segments across single file or .001 / ZIP64 split parts
  let segments: PhysicalSegment[];
  if (parts && parts.length > 0) {
    let cursor = 0;
    segments = parts.map(([mid, sz]) => {
      const seg: PhysicalSegment = { msgId: mid, start: cursor, end: cursor + sz, size: sz };
      cursor += sz;
      return seg;
    });
  } else {
    const singleEnd = Math.max(totalSize, innerOffset + end + 1);
    segments = [{ msgId: messageId, start: 0, end: singleEnd, size: singleEnd }];
  }

  const physStart = innerOffset + start;
  const physEndExcl = physStart + expectedLen;
  const neededMids = segments
    .filter((s) => s.end > physStart && s.start < physEndExcl)
    .map((s) => s.msgId);

  const excludeBots: string[] = [];

  // 3. Prime first chunk before sending HTTP headers so FILE_REFERENCE_EXPIRED / FLOOD_WAIT retry cleanly
  let bundle = await resolveViaPortal(env, chatId, neededMids, false);
  let gen!: AsyncGenerator<Uint8Array>;
  let firstChunk!: Uint8Array;

  for (let attempt = 0; attempt < 3; attempt++) {
    gen = streamTelegramStateless(bundle, segments, physStart, expectedLen, chunkSize, request.signal);
    try {
      const first = await gen.next();
      if (first.done || !first.value) {
        throw new Error("Telegram returned empty stream.");
      }
      firstChunk = first.value;
      break;
    } catch (err: any) {
      gen.return(undefined).catch(() => {});
      const msg = String(err?.rpcMessage || err?.message || "").toUpperCase();
      if (attempt < 2 && (msg.includes("FILE_REFERENCE") || msg.includes("LOCATION_INVALID") || msg.includes("AUTH_KEY") || msg.includes("TRANSPORT_ERROR_-404"))) {
        bundle = await resolveViaPortal(env, chatId, neededMids, true, excludeBots);
        continue;
      }
      if (attempt < 2 && msg.includes("FLOOD_WAIT")) {
        const m = msg.match(/FLOOD_WAIT_(\d+)/);
        const waitSec = m ? Math.max(15, Math.min(1800, Number(m[1]))) : 60;
        _botFloodUntil.set(bundle.botId, Date.now() + waitSec * 1000);
        excludeBots.push(bundle.botId);
        bundle = await resolveViaPortal(env, chatId, neededMids, true, excludeBots);
        continue;
      }
      throw err;
    }
  }

  let pendingFirst: Uint8Array | null = firstChunk;
  const bodyStream = new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        if (pendingFirst) {
          const c = pendingFirst;
          pendingFirst = null;
          controller.enqueue(c);
          return;
        }
        const { done, value } = await gen.next();
        if (done || !value) {
          controller.close();
          return;
        }
        controller.enqueue(value);
      } catch (err) {
        controller.error(err);
      }
    },
    cancel() {
      gen.return(undefined).catch(() => {});
    },
  });

  if (isCacheableProbe && cache && cacheKey) {
    const [forClient, forCache] = bodyStream.tee();
    const cacheHdrs = corsHeaders({ ...baseHeaders, "Cache-Control": "public, max-age=86400" });
    ctx.waitUntil(cache.put(cacheKey, new Response(forCache, { status: 200, headers: cacheHdrs })));
    return new Response(forClient, { status, headers: corsHeaders({ ...baseHeaders, "X-Destiny-Cache": "MISS" }) });
  }

  return new Response(bodyStream, { status, headers: corsHeaders(baseHeaders) });
}

async function handleImg(request: Request, payload: any): Promise<Response> {
  const upstream = await fetch(String(payload.u), {
    method: request.method === "HEAD" ? "HEAD" : "GET",
    headers: { Referer: "https://www.themoviedb.org/" },
    cf: { cacheEverything: true, cacheTtl: 86400 },
  });
  return new Response(request.method === "HEAD" ? null : upstream.body, {
    status: upstream.status,
    headers: corsHeaders({
      "Content-Type": upstream.headers.get("Content-Type") || "image/jpeg",
      "Cache-Control": "public, max-age=86400, immutable",
    }),
  });
}

async function handleHttp(request: Request, payload: any, env: Env): Promise<Response> {
  const targetUrl = String(payload.u || "");
  const isGdrive = targetUrl.includes("googleapis.com/drive/v3/files/");
  const totalKnown = Number(payload.s) > 0 ? Number(payload.s) : 0;
  const incomingRange = request.headers.get("Range") || "";

  // Instant HEAD response when file size is known (0 upstream quota hits)
  if (request.method === "HEAD" && totalKnown > 0 && !incomingRange) {
    const hOut = corsHeaders({
      "Accept-Ranges": "bytes",
      "Content-Type": payload.m || "application/octet-stream",
      "Content-Length": String(totalKnown),
      "Cache-Control": "no-store",
    });
    const cd = contentDispositionHeader(payload.n || "");
    if (cd) hOut["Content-Disposition"] = cd;
    return new Response(null, { status: 200, headers: hOut });
  }

  const baseHeaders = new Headers(payload.h || {});
  baseHeaders.set("Accept-Encoding", "identity");

  const fetchSlice = async (url: string, rangeVal: string) => {
    const h = new Headers(baseHeaders);
    if (rangeVal) h.set("Range", rangeVal);
    return await fetch(url, {
      method: request.method === "HEAD" ? "HEAD" : "GET",
      headers: h,
      redirect: "follow",
      signal: request.signal,
    });
  };

  // Standard zero-overhead pass-through for non-GDrive HTTP sources
  if (!isGdrive) {
    const up = await fetchSlice(targetUrl, incomingRange);
    const out = corsHeaders({
      "Accept-Ranges": "bytes",
      "Content-Type": payload.m || up.headers.get("Content-Type") || "application/octet-stream",
      "Cache-Control": "no-store",
    });
    for (const k of ["Content-Length", "Content-Range"]) {
      const v = up.headers.get(k);
      if (v) out[k] = v;
    }
    const cd = contentDispositionHeader(payload.n || "");
    if (cd) out["Content-Disposition"] = cd;
    return new Response(request.method === "HEAD" ? null : up.body, { status: up.status, headers: out });
  }

  // Parse requested range for Google Drive bounded-window streaming
  let reqStart = 0;
  let reqEnd = totalKnown > 0 ? totalKnown - 1 : -1;
  let hasRange = false;
  if (incomingRange) {
    const m = /^bytes=(\d*)-(\d*)$/i.exec(incomingRange.trim());
    if (m) {
      const a = m[1];
      const b = m[2];
      if (a === "" && b !== "" && totalKnown > 0) {
        reqStart = Math.max(0, totalKnown - Number(b));
        reqEnd = totalKnown - 1;
        hasRange = true;
      } else if (a !== "") {
        reqStart = Number(a);
        reqEnd = b !== "" ? Number(b) : (totalKnown > 0 ? totalKnown - 1 : -1);
        hasRange = true;
      }
    }
  }

  const maxWin = Math.min(Math.max(Number(payload.w) || 16 * 1024 * 1024, 1024 * 1024), 16 * 1024 * 1024);
  const plainUrl = targetUrl.replace(/&acknowledgeAbuse=true/gi, "");
  let activeUrl = targetUrl;

  const isOpenOrLarge = reqEnd < 0 || (reqEnd - reqStart + 1) > maxWin;
  let stepSize = isOpenOrLarge ? maxWin : Math.max(1, reqEnd - reqStart + 1);
  let sliceEnd = reqEnd >= 0 ? Math.min(reqEnd, reqStart + stepSize - 1) : (reqStart + stepSize - 1);

  let up: Response | null = null;
  let lastErrBody = "";
  for (let attempt = 0; attempt < 4; attempt++) {
    const resp = await fetchSlice(activeUrl, `bytes=${reqStart}-${sliceEnd}`);
    if (resp.status === 200 || resp.status === 206) {
      up = resp;
      break;
    }
    if (resp.status === 403) {
      lastErrBody = await resp.text().catch(() => "");
      if (lastErrBody.includes("downloadQuotaExceeded") && stepSize > 1024 * 1024) {
        stepSize = stepSize > 4 * 1024 * 1024 ? 4 * 1024 * 1024 : 1024 * 1024;
        sliceEnd = reqEnd >= 0 ? Math.min(reqEnd, reqStart + stepSize - 1) : (reqStart + stepSize - 1);
        continue;
      }
      if (!lastErrBody.includes("downloadQuotaExceeded") && activeUrl !== plainUrl) {
        activeUrl = plainUrl;
        continue;
      }
      return new Response(lastErrBody || "Google Drive 403 Forbidden", { status: 403, headers: corsHeaders() });
    }
    return new Response(resp.body, { status: resp.status, headers: corsHeaders() });
  }

  if (!up) {
    return new Response(lastErrBody || "Google Drive stream failed", { status: 403, headers: corsHeaders() });
  }

  let totalSize = totalKnown;
  const upCR = up.headers.get("Content-Range") || "";
  const crMatch = /\/(\d+)$/.exec(upCR);
  if (crMatch) totalSize = Number(crMatch[1]);
  const actualEnd = totalSize > 0 ? Math.min(sliceEnd, totalSize - 1) : sliceEnd;
  const firstLen = Math.max(0, actualEnd - reqStart + 1);

  // If quota forced 1MB chunks on an open-ended request, stitch up to 8MB per response (8 subrequests)
  const targetWindow = (isOpenOrLarge && stepSize < 4 * 1024 * 1024 && totalSize > 0 && request.method !== "HEAD")
    ? Math.min(reqEnd >= 0 ? reqEnd : totalSize - 1, reqStart + 8 * 1024 * 1024 - 1)
    : actualEnd;

  const isFullNoRange = !hasRange && reqStart === 0 && totalSize > 0 && targetWindow === totalSize - 1;
  const outStatus = isFullNoRange ? 200 : 206;
  const out = corsHeaders({
    "Accept-Ranges": "bytes",
    "Content-Type": payload.m || up.headers.get("Content-Type") || "application/octet-stream",
    "Content-Length": String(Math.max(0, targetWindow - reqStart + 1)),
    "Cache-Control": "no-store",
  });
  if (outStatus === 206) {
    if (totalSize > 0) {
      out["Content-Range"] = `bytes ${reqStart}-${targetWindow}/${totalSize}`;
    } else if (upCR) {
      out["Content-Range"] = upCR;
    }
  }
  const cd = contentDispositionHeader(payload.n || "");
  if (cd) out["Content-Disposition"] = cd;

  if (request.method === "HEAD") {
    try { await up.body?.cancel(); } catch {}
    return new Response(null, { status: outStatus, headers: out });
  }

  if (targetWindow <= actualEnd || !up.body) {
    return new Response(up.body, { status: outStatus, headers: out });
  }

  const firstBody = up.body;
  const stream = new ReadableStream({
    async start(controller) {
      let cur = reqStart;
      try {
        const pipeStream = async (body: ReadableStream<Uint8Array>, maxBytes: number) => {
          const reader = body.getReader();
          let rem = maxBytes;
          try {
            while (rem > 0) {
              const { done, value } = await reader.read();
              if (done || !value) break;
              const slice = value.byteLength > rem ? value.subarray(0, rem) : value;
              controller.enqueue(slice);
              cur += slice.byteLength;
              rem -= slice.byteLength;
            }
          } finally {
            try { await reader.cancel(); } catch {}
          }
          return maxBytes - rem;
        };

        await pipeStream(firstBody, firstLen);

        while (cur <= targetWindow && !request.signal.aborted) {
          const nextEnd = Math.min(targetWindow, cur + stepSize - 1);
          const nextResp = await fetchSlice(activeUrl, `bytes=${cur}-${nextEnd}`);
          if ((nextResp.status !== 200 && nextResp.status !== 206) || !nextResp.body) {
            try { await nextResp.body?.cancel(); } catch {}
            break;
          }
          const written = await pipeStream(nextResp.body, nextEnd - cur + 1);
          if (written <= 0) break;
        }
        controller.close();
      } catch (e) {
        try { controller.error(e); } catch {}
      }
    },
  });

  return new Response(stream, { status: outStatus, headers: out });
}

async function handleVmap(request: Request, payload: any, env: Env): Promise<Response> {
  const totalSize = Number(payload.s || 0);
  const innerOffset = Math.max(0, Math.floor(Number(payload.o || 0)));
  const rawParts = Array.isArray(payload.p) ? payload.p : [];
  if (totalSize <= 0 || rawParts.length === 0) {
    return new Response("Invalid vmap payload.", { status: 400, headers: corsHeaders() });
  }

  let cursor = 0;
  const segments = rawParts.map((p: any) => {
    const len = Number(p.l || 0);
    const seg = { url: String(p.u), headers: p.h || {}, start: cursor, end: cursor + len, size: len };
    cursor += len;
    return seg;
  });
  if (cursor < innerOffset + totalSize) {
    return new Response("vmap parts smaller than requested range.", { status: 400, headers: corsHeaders() });
  }

  // /vmap uses native HTTPS fetch (0 AES CPU): never choke by MTProto MAX_WINDOW_MB
  const hasGdrivePart = segments.some((s: any) => s.url.includes("googleapis.com/drive/v3/files/"));
  const vmapWin = hasGdrivePart ? 16 * 1024 * 1024 : 0;
  const rangeHdr = request.headers.get("Range") || "";
  const parsed = rangeHdr ? parseRange(rangeHdr, totalSize, vmapWin) : null;
  const start = parsed ? parsed.start : 0;
  const end = parsed
    ? parsed.end
    : (vmapWin > 0 ? Math.min(totalSize - 1, vmapWin - 1) : totalSize - 1);
  const expectedLen = end - start + 1;
  const status: 200 | 206 = parsed || end < totalSize - 1 ? 206 : 200;

  const outHeaders = corsHeaders({
    "Content-Type": payload.m || "application/octet-stream",
    "Accept-Ranges": "bytes",
    "Content-Length": String(expectedLen),
    "Cache-Control": "no-store",
  });
  if (status === 206) outHeaders["Content-Range"] = `bytes ${start}-${end}/${totalSize}`;
  const cd = contentDispositionHeader(payload.n || "");
  if (cd) outHeaders["Content-Disposition"] = cd;
  if (request.method === "HEAD") return new Response(null, { status, headers: outHeaders });

  const physStart = innerOffset + start;
  const physEndExcl = innerOffset + end + 1;
  const abortCtrl = new AbortController();

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      try {
        for (const seg of segments) {
          if (abortCtrl.signal.aborted) break;
          if (seg.end <= physStart || seg.start >= physEndExcl) continue;
          const pStart = Math.max(physStart, seg.start) - seg.start;
          const pEndIncl = Math.min(physEndExcl, seg.end) - seg.start - 1;
          const isGdSeg = seg.url.includes("googleapis.com/drive/v3/files/");
          let curPos = pStart;
          let step = pEndIncl - pStart + 1;

          while (curPos <= pEndIncl && !abortCtrl.signal.aborted) {
            const reqEnd = Math.min(pEndIncl, curPos + step - 1);
            const hdrs = new Headers(seg.headers);
            hdrs.set("Range", `bytes=${curPos}-${reqEnd}`);
            const up = await fetch(seg.url, { headers: hdrs, redirect: "follow", signal: abortCtrl.signal });
            if (up.status === 403 && isGdSeg && step > 1024 * 1024) {
              const errTxt = await up.text().catch(() => "");
              if (errTxt.includes("downloadQuotaExceeded")) {
                step = step > 4 * 1024 * 1024 ? 4 * 1024 * 1024 : 1024 * 1024;
                continue;
              }
              throw new Error("Upstream HTTP 403");
            }
            if (!up.ok && up.status !== 206) throw new Error(`Upstream HTTP ${up.status}`);
            if (!up.body) break;
            const reader = up.body.getReader();
            let want = reqEnd - curPos + 1;
            let got = 0;
            try {
              while (want > 0) {
                const { done, value } = await reader.read();
                if (done || abortCtrl.signal.aborted) break;
                if (value && value.byteLength > 0) {
                  const slice = value.byteLength > want ? value.subarray(0, want) : value;
                  controller.enqueue(slice);
                  got += slice.byteLength;
                  want -= slice.byteLength;
                }
              }
              if (want <= 0) {
                try { await reader.cancel(); } catch {}
              }
            } finally {
              reader.releaseLock();
            }
            if (got <= 0) break;
            curPos += got;
          }
        }
        if (!abortCtrl.signal.aborted) controller.close();
      } catch (err) {
        if (!abortCtrl.signal.aborted) controller.error(err);
      }
    },
    cancel() {
      abortCtrl.abort();
    },
  });

  return new Response(stream, { status, headers: outHeaders });
}

async function proxyPortalAddon(request: Request, env: Env, ctx: ExecutionContext, portalUrl: string): Promise<Response> {
  const cleanOrigin = normalizePortalOrigin(portalUrl);
  if (!cleanOrigin) {
    return new Response("PORTAL_URL secret not configured on Worker.", { status: 503, headers: corsHeaders() });
  }
  const inUrl = new URL(request.url);
  const isRead = request.method === "GET" || request.method === "HEAD";
  const authSig = request.headers.get("Authorization") || "";
  const redirectKey = isRead ? `${inUrl.pathname}${inUrl.search}|${authSig}` : "";

  // Fast path: skip VPS completely for windows #2..#N on already-resolved stream URLs
  if (redirectKey) {
    const cached = _proxyRedirectCache.get(redirectKey);
    if (cached) {
      if (Date.now() < cached.expiresAt) {
        if (cached.kind === "tg") return await handleTgStateless(request, cached.payload, env, ctx);
        if (cached.kind === "http") return await handleHttp(request, cached.payload, env);
        if (cached.kind === "vmap") return await handleVmap(request, cached.payload, env);
        if (cached.kind === "img") return await handleImg(request, cached.payload);
      } else {
        _proxyRedirectCache.delete(redirectKey);
      }
    }
  }

  const targetUrl = `${cleanOrigin}${inUrl.pathname}${inUrl.search}`;
  const fwdHeaders = new Headers(request.headers);
  fwdHeaders.set("X-Forwarded-Proto", inUrl.protocol.replace(":", ""));
  fwdHeaders.set("X-Forwarded-Host", inUrl.host);
  fwdHeaders.delete("host");

  const init: RequestInit = { method: request.method, headers: fwdHeaders, redirect: "manual" };
  if (!isRead) init.body = request.body;

  const up = await fetch(targetUrl, init);

  // Zero-hop inline dispatch for /tg, /http, /vmap, /img redirects + isolate cache
  if (
    (up.status === 301 || up.status === 302 || up.status === 307 || up.status === 308) &&
    isRead
  ) {
    const loc = up.headers.get("Location");
    if (loc) {
      try {
        const locUrl = new URL(loc, inUrl.origin);
        const locPath = locUrl.pathname.replace(/\/+$/, "") || "/";
        const kindMap: Record<string, string> = { "/tg": "tg", "/http": "http", "/vmap": "vmap", "/img": "img" };
        const kind = kindMap[locPath];
        if (locUrl.origin === inUrl.origin && kind) {
          const token = locUrl.searchParams.get("t") || "";
          const payload = await verifyToken(token, String(env.STREAM_SECRET || ""), kind);
          if (redirectKey) {
            const nowMs = Date.now();
            const tokenExpMs = payload.exp ? Number(payload.exp) * 1000 - 5000 : nowMs + PROXY_REDIRECT_TTL_MS;
            const expiresAt = Math.min(nowMs + PROXY_REDIRECT_TTL_MS, tokenExpMs);
            if (expiresAt > nowMs) {
              if (_proxyRedirectCache.size >= PROXY_REDIRECT_MAX) {
                const oldest = _proxyRedirectCache.keys().next().value;
                if (oldest) _proxyRedirectCache.delete(oldest);
              }
              _proxyRedirectCache.set(redirectKey, { kind, payload, expiresAt });
            }
          }
          if (kind === "tg") return await handleTgStateless(request, payload, env, ctx);
          if (kind === "http") return await handleHttp(request, payload, env);
          if (kind === "vmap") return await handleVmap(request, payload, env);
          if (kind === "img") return await handleImg(request, payload);
        }
      } catch {}
    }
  }

  const outHeaders = new Headers(up.headers);
  outHeaders.set("Access-Control-Allow-Origin", "*");
  return new Response(request.method === "HEAD" ? null : up.body, { status: up.status, headers: outHeaders });
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, "") || "/";

    if (request.method === "OPTIONS") {
      const extra = path.includes("/dav")
        ? { DAV: "1, 2", "MS-Author-Via": "DAV", Allow: "OPTIONS, GET, HEAD, PROPFIND" }
        : {};
      return new Response(null, { status: 204, headers: corsHeaders(extra) });
    }

    if (path.startsWith("/music/") || path === "/music" || path.startsWith("/stremio/") || path === "/stremio") {
      bumpCounter();
      return await proxyPortalAddon(request, env, ctx, getPortalOrigin(env));
    }

    if (path === "/api/sync" && request.method === "POST") {
      return await handleApiSync(request, env);
    }

    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method not allowed.", { status: 405, headers: corsHeaders() });
    }

    if (path === "/" || path === "/health") {
      const today = utcDayNow();
      if (_isolateUtcDay !== today) {
        _isolateUtcDay = today;
        _isolateReqCount = 0;
      }
      const portal = getPortalOrigin(env);
      const cryptoSt = getCryptoStatus();
      return new Response(
        JSON.stringify({
          ok: true,
          service: "destiny-edge-worker",
          mode: "mtproto-stateless",
          version: WORKER_VERSION,
          durable_objects: false,
          supports_zip_split: true,
          parallel_bots: 1,
          wasm_ready: cryptoSt.wasmReady,
          wasm_simd: cryptoSt.simd,
          max_window_mb: Math.max(1, Math.min(64, Number(env.MAX_WINDOW_MB || DEFAULT_WINDOW_MB))),
          utc_day: today,
          requests: _isolateReqCount,
          has_secret: Boolean(env.STREAM_SECRET),
          has_mtproto: Boolean(portal && env.STREAM_SECRET),
          has_portal_proxy: Boolean(portal),
          bot_slots: Math.max(1, _syncedBotCount),
          quota_exceeded: false,
        }),
        { status: 200, headers: corsHeaders({ "Content-Type": "application/json" }) }
      );
    }

    bumpCounter();
    const kindMap: Record<string, string> = { "/img": "img", "/http": "http", "/vmap": "vmap", "/tg": "tg" };
    const kind = kindMap[path];
    if (!kind) return new Response("Not found.", { status: 404, headers: corsHeaders() });

    try {
      const token = url.searchParams.get("t") || "";
      const payload = await verifyToken(token, String(env.STREAM_SECRET || ""), kind);
      if (kind === "img") return await handleImg(request, payload);
      if (kind === "http") return await handleHttp(request, payload, env);
      if (kind === "vmap") return await handleVmap(request, payload, env);
      if (kind === "tg") return await handleTgStateless(request, payload, env, ctx);
      return new Response("Not found.", { status: 404, headers: corsHeaders() });
    } catch (err: any) {
      const msg = err?.msg || err?.message || "Worker error.";
      const status = Number(err?.status) || (err instanceof MtprotoRpcError ? 502 : 500);
      return new Response(msg, { status, headers: corsHeaders() });
    }
  },
};

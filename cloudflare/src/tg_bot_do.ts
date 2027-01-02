import { DurableObject } from "cloudflare:workers";
import type { Env } from "./index";
import { signPortalHeaders } from "./index";
import {
  DcSession,
  MtprotoRpcError,
  PhysicalSegment,
  ResolvedMediaBundle,
  WarmSocketPool,
  streamTelegramStateless,
  updateLiveDcIps,
} from "./mtproto_stateless";

interface PersistedConfig {
  portal_url: string;
  bot_count: number;
  stream_bot_count?: number;
  music_bot_count?: number;
  api_id?: number;
  api_hash?: string;
  bots?: string[];
  updated_at?: number;
}

interface StreamPayload {
  cid: string | number;
  mid: number;
  s: number;
  o: number;
  z: number;
  cs: number;
  p?: [number, number][];
  start: number;
  end: number;
  chunkSize: number;
  portalUrl: string;
  pool?: "stream" | "music";
  slot?: number;
}

const RESOLVE_CACHE_TTL_MS = 25 * 60 * 1000;
const RESOLVE_CACHE_MAX = 250;
const WARM_SOCKET_TTL_MS = 30_000;
const WARM_SOCKETS_MAX_PER_KEY = 4;
const TEXT_DECODER = new TextDecoder();

function b64ToText(b64: string): string {
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return TEXT_DECODER.decode(bytes);
}

export class TgBotDO extends DurableObject<Env> {
  private resolveCache = new Map<string, { bundle: ResolvedMediaBundle; expiresAt: number }>();
  private botFloodUntil = new Map<string, number>();
  private warmSockets = new Map<string, Array<{ sess: DcSession; idleAt: number }>>();

  // In-memory runtime metrics (0 SQLite writes during streaming; resets cleanly on DO sleep)
  private startedAt = Date.now();
  private activeStreams = 0;
  private totalRequests = 0;
  private totalBytes = 0;
  private totalErrors = 0;
  private lastError: { message: string; at: number } | null = null;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
  }

  private pruneWarmSockets(now = Date.now()): void {
    for (const [k, list] of this.warmSockets.entries()) {
      const kept: Array<{ sess: DcSession; idleAt: number }> = [];
      for (const entry of list) {
        if (now - entry.idleAt <= WARM_SOCKET_TTL_MS && entry.sess.isReusable()) {
          kept.push(entry);
        } else {
          entry.sess.close();
        }
      }
      if (kept.length > 0) this.warmSockets.set(k, kept);
      else this.warmSockets.delete(k);
    }
  }

  private clearAllWarmSockets(): void {
    for (const list of this.warmSockets.values()) {
      for (const entry of list) entry.sess.close();
    }
    this.warmSockets.clear();
  }

  private createWarmPool(): WarmSocketPool {
    return {
      borrow: async (dc: number, botId: string, apiId: number, authKey: Uint8Array, ipIdx = 0): Promise<DcSession> => {
        const now = Date.now();
        this.pruneWarmSockets(now);
        const key = `${botId}:${dc}`;
        const list = this.warmSockets.get(key);
        while (list && list.length > 0) {
          const entry = list.pop()!;
          if (now - entry.idleAt <= WARM_SOCKET_TTL_MS && entry.sess.isReusable()) {
            return entry.sess;
          }
          entry.sess.close();
        }
        const sess = new DcSession(dc, botId, apiId, authKey);
        try {
          await sess.open(443, ipIdx);
          return sess;
        } catch (err: any) {
          sess.close();
          throw new Error(`[open:${dc}:443:${ipIdx}] ${err?.message || err}`);
        }
      },
      release: (sess: DcSession): void => {
        if (!sess.isReusable()) {
          sess.close();
          return;
        }
        const now = Date.now();
        this.pruneWarmSockets(now);
        const key = sess.saltKey;
        let list = this.warmSockets.get(key);
        if (!list) {
          list = [];
          this.warmSockets.set(key, list);
        }
        if (list.length >= WARM_SOCKETS_MAX_PER_KEY) {
          const oldest = list.shift();
          oldest?.sess.close();
        }
        list.push({ sess, idleAt: now });
      },
    };
  }

  private activeExcludedBots(): string[] {
    const now = Date.now();
    const out: string[] = [];
    for (const [bid, until] of this.botFloodUntil.entries()) {
      if (until > now) out.push(bid);
      else this.botFloodUntil.delete(bid);
    }
    return out;
  }

  private async resolveViaPortal(
    portalUrl: string,
    chatId: string | number,
    msgIds: number[],
    forceRefresh = false,
    extraExclude: string[] = [],
    pool: "stream" | "music" = "stream",
    slot = 0
  ): Promise<ResolvedMediaBundle> {
    const uniqueMids = Array.from(new Set(msgIds)).sort((a, b) => a - b);
    const cacheKey = `${pool}:${slot}:${chatId}:${uniqueMids.join(",")}`;
    const now = Date.now();
    const excluded = new Set([...this.activeExcludedBots(), ...extraExclude]);

    if (!forceRefresh) {
      const hit = this.resolveCache.get(cacheKey);
      if (hit && now < hit.expiresAt && !excluded.has(hit.bundle.botId)) {
        return hit.bundle;
      }
    }

    const qs = new URLSearchParams({
      cid: String(chatId),
      mids: uniqueMids.join(","),
      pool,
      slot: String(slot),
    });
    if (forceRefresh) qs.set("force", "1");
    if (excluded.size > 0) qs.set("exclude", Array.from(excluded).join(","));

    const path = "/api/cf/resolve";
    const headers = await signPortalHeaders(String(this.env.STREAM_SECRET || ""), "GET", path, "");
    const resp = await fetch(`${portalUrl.replace(/\/+$/, "")}${path}?${qs.toString()}`, {
      method: "GET",
      headers,
    });

    if (!resp.ok) {
      const txt = await resp.text().catch(() => "");
      throw { status: 502, msg: `Portal resolve failed (HTTP ${resp.status}): ${txt.slice(0, 140)}` };
    }

    const data = (await resp.json()) as any;
    if (!data?.ok || !data?.dc_keys || !data?.parts) {
      throw { status: 502, msg: `Invalid resolve payload: ${data?.error || "empty"}` };
    }

    if (data.dc_ips && typeof data.dc_ips === "object") {
      updateLiveDcIps(data.dc_ips);
    }

    const bundle: ResolvedMediaBundle = {
      botId: String(data.bot_id || "0"),
      apiId: Number(data.api_id || 0),
      dcKeys: data.dc_keys,
      parts: data.parts,
      dcIps: data.dc_ips && typeof data.dc_ips === "object" ? data.dc_ips : undefined,
    };

    if (this.resolveCache.size >= RESOLVE_CACHE_MAX) {
      const oldest = this.resolveCache.keys().next().value;
      if (oldest) this.resolveCache.delete(oldest);
    }
    this.resolveCache.set(cacheKey, { bundle, expiresAt: now + RESOLVE_CACHE_TTL_MS });
    return bundle;
  }

  private async handleConfig(request: Request): Promise<Response> {
    if (request.method === "GET") {
      const cfg = (await this.ctx.storage.get<PersistedConfig>("config")) || {
        portal_url: "",
        bot_count: 1,
      };
      const total = Math.max(1, Number(cfg.bot_count || 1));
      return Response.json({
        portal_url: cfg.portal_url || "",
        bot_count: total,
        stream_bot_count: Math.max(1, Number(cfg.stream_bot_count || total)),
        music_bot_count: Math.max(1, Number(cfg.music_bot_count || total)),
        api_id: Number(cfg.api_id || 0),
        updated_at: cfg.updated_at || 0,
      });
    }

    if (request.method === "POST") {
      const body = (await request.json().catch(() => ({}))) as Partial<PersistedConfig> & {
        clear_caches?: boolean;
      };
      const prev = (await this.ctx.storage.get<PersistedConfig>("config")) || {
        portal_url: "",
        bot_count: 1,
      };
      const botCount = Math.max(1, Number(body.bot_count || prev.bot_count || 1));
      const next: PersistedConfig = {
        portal_url: body.portal_url ? String(body.portal_url).trim().replace(/\/+$/, "") : prev.portal_url,
        bot_count: botCount,
        stream_bot_count: Math.max(1, Number(body.stream_bot_count || prev.stream_bot_count || botCount)),
        music_bot_count: Math.max(1, Number(body.music_bot_count || prev.music_bot_count || botCount)),
        api_id: Number(body.api_id || prev.api_id || 0),
        api_hash: body.api_hash !== undefined ? String(body.api_hash) : prev.api_hash,
        bots: Array.isArray(body.bots) ? body.bots : prev.bots,
        updated_at: Date.now(),
      };
      await this.ctx.storage.put("config", next);
      if (body.clear_caches) {
        this.resolveCache.clear();
        this.botFloodUntil.clear();
        this.clearAllWarmSockets();
      }
      return Response.json({
        ok: true,
        bot_count: next.bot_count,
        stream_bot_count: next.stream_bot_count,
        music_bot_count: next.music_bot_count,
        portal_url: next.portal_url,
      });
    }

    return new Response("Method not allowed", { status: 405 });
  }

  private handleStats(): Response {
    this.pruneWarmSockets();
    let warmCount = 0;
    for (const list of this.warmSockets.values()) warmCount += list.length;
    return Response.json({
      active_streams: this.activeStreams,
      requests: this.totalRequests,
      bytes: this.totalBytes,
      errors: this.totalErrors,
      last_error: this.lastError,
      cached_resolutions: this.resolveCache.size,
      warm_sockets: warmCount,
      awake_ms: Date.now() - this.startedAt,
    });
  }

  private async handleStream(request: Request): Promise<Response> {
    const b64 = request.headers.get("X-Destiny-Payload-B64") || "";
    if (!b64) {
      return new Response("Missing stream payload.", { status: 400 });
    }

    let p: StreamPayload;
    try {
      p = JSON.parse(b64ToText(b64));
    } catch {
      return new Response("Malformed stream payload.", { status: 400 });
    }

    const totalSize = Number(p.s || 0);
    const innerOffset = Math.max(0, Math.floor(Number(p.o || 0)));
    const compMethod = Number(p.z || 0);
    const compSize = Math.max(0, Math.floor(Number(p.cs || 0)));
    const start = Math.max(0, Math.floor(Number(p.start || 0)));
    const end = Math.min(totalSize - 1, Math.floor(Number(p.end ?? totalSize - 1)));
    const expectedLen = end - start + 1;
    const chunkSize = Number(p.chunkSize) === 1024 * 1024 ? 1024 * 1024 : 512 * 1024;

    if (!p.cid || !p.mid || totalSize <= 0 || expectedLen <= 0 || !p.portalUrl) {
      return new Response("Invalid stream parameters.", { status: 400 });
    }
    if (compMethod === 8 && compSize <= 0) {
      return new Response("Missing compressed size for DEFLATE.", { status: 400 });
    }

    // Build physical byte map across single file, .001 splits, or split ZIP64 archives
    let segments: PhysicalSegment[];
    if (Array.isArray(p.p) && p.p.length > 0) {
      let cursor = 0;
      segments = p.p.map(([mid, sz]) => {
        const seg: PhysicalSegment = { msgId: mid, start: cursor, end: cursor + sz, size: sz };
        cursor += sz;
        return seg;
      });
    } else {
      const singleEnd =
        compMethod === 8 && compSize > 0
          ? innerOffset + compSize
          : Math.max(totalSize, innerOffset + end + 1);
      segments = [{ msgId: p.mid, start: 0, end: singleEnd, size: singleEnd }];
    }

    const isDeflate = compMethod === 8 && compSize > 0;
    const physStart = isDeflate ? innerOffset : innerOffset + start;
    const physLen = isDeflate ? compSize : expectedLen;
    const physEndExcl = physStart + physLen;

    const neededMids = segments
      .filter((s) => s.end > physStart && s.start < physEndExcl)
      .map((s) => s.msgId);

    if (neededMids.length === 0) {
      return new Response("Requested range falls outside part map.", { status: 416 });
    }

    this.totalRequests += 1;
    const excludeBots: string[] = [];

    const poolName: "stream" | "music" = p.pool === "music" ? "music" : "stream";
    const slotIdx = Math.max(0, Math.floor(Number(p.slot || 0)));

    const streamAbort = new AbortController();
    let cleaned = false;
    let streamCounted = false;
    let gen: AsyncGenerator<Uint8Array> | null = null;

    function onReqAbort() {
      cleanupStream();
    }

    const cleanupStream = () => {
      if (cleaned) return;
      cleaned = true;
      request.signal.removeEventListener("abort", onReqAbort);
      streamAbort.abort();
      if (gen) {
        gen.return(undefined).catch(() => {});
        gen = null;
      }
      if (streamCounted) {
        streamCounted = false;
        this.activeStreams = Math.max(0, this.activeStreams - 1);
      }
    };

    if (request.signal.aborted) {
      return new Response("Client aborted.", { status: 499 });
    }
    request.signal.addEventListener("abort", onReqAbort, { once: true });

    const failResponse = (err: any): Response => {
      cleanupStream();
      this.totalErrors += 1;
      this.lastError = { message: String(err?.msg || err?.message || err), at: Date.now() };
      const status = Number(err?.status) || (err instanceof MtprotoRpcError ? 502 : 500);
      return new Response(this.lastError.message, { status });
    };

    // Prime first chunk before sending headers so FILE_REFERENCE_EXPIRED / FLOOD_WAIT retry cleanly
    let bundle: ResolvedMediaBundle;
    try {
      bundle = await this.resolveViaPortal(p.portalUrl, p.cid, neededMids, false, [], poolName, slotIdx);
    } catch (err: any) {
      return failResponse(err);
    }

    const warmPool = this.createWarmPool();
    const conc = this.activeStreams + 1;
    const maxSockets = conc <= 1 ? 4 : conc <= 2 ? 2 : 1;
    let firstChunk!: Uint8Array;

    for (let attempt = 0; attempt < 3; attempt++) {
      gen = streamTelegramStateless(bundle, segments, physStart, physLen, chunkSize, streamAbort.signal, warmPool, maxSockets);
      try {
        const first = await gen.next();
        if (first.done || !first.value) {
          throw new Error("Telegram returned empty stream.");
        }
        firstChunk = first.value;
        break;
      } catch (err: any) {
        gen.return(undefined).catch(() => {});
        gen = null;
        const msg = String(err?.rpcMessage || err?.message || "").toUpperCase();
        if (
          attempt < 2 &&
          (msg.includes("FILE_REFERENCE") ||
            msg.includes("LOCATION_INVALID") ||
            msg.includes("AUTH_KEY") ||
            msg.includes("TRANSPORT_ERROR_-404"))
        ) {
          try {
            bundle = await this.resolveViaPortal(p.portalUrl, p.cid, neededMids, true, excludeBots, poolName, slotIdx);
            continue;
          } catch (reErr: any) {
            return failResponse(reErr);
          }
        }
        if (attempt < 2 && msg.includes("FLOOD_WAIT")) {
          const m = msg.match(/FLOOD_WAIT_(\d+)/);
          const waitSec = m ? Math.max(15, Math.min(1800, Number(m[1]))) : 60;
          this.botFloodUntil.set(bundle.botId, Date.now() + waitSec * 1000);
          excludeBots.push(bundle.botId);
          try {
            bundle = await this.resolveViaPortal(p.portalUrl, p.cid, neededMids, true, excludeBots, poolName, slotIdx);
            continue;
          } catch (reErr: any) {
            return failResponse(reErr);
          }
        }
        if (
          attempt < 2 &&
          (msg.includes("NETWORK CONNECTION LOST") ||
            msg.includes("TCP") ||
            msg.includes("[OPEN:") ||
            msg.includes("[SEND:") ||
            msg.includes("[READ:"))
        ) {
          this.clearAllWarmSockets();
          continue;
        }
        return failResponse(err);
      }
    }

    const resolvedDc = Number(bundle.parts[String(neededMids[0])]?.dc || 0);
    const outHeaders: Record<string, string> = {};
    if (resolvedDc >= 1 && resolvedDc <= 5) {
      outHeaders["X-Destiny-DC"] = String(resolvedDc);
    }

    this.activeStreams += 1;
    streamCounted = true;

    let pendingFirst: Uint8Array | null = firstChunk;
    let rawSent = 0;
    let streamClosed = false;

    const finishGracefully = (controller: ReadableStreamDefaultController<Uint8Array>) => {
      if (streamClosed) return;
      streamClosed = true;
      const finishingGen = gen;
      gen = null;
      cleaned = true;
      request.signal.removeEventListener("abort", onReqAbort);
      if (streamCounted) {
        streamCounted = false;
        this.activeStreams = Math.max(0, this.activeStreams - 1);
      }
      try {
        controller.close();
      } catch {}
      if (finishingGen) {
        this.ctx.waitUntil(finishingGen.next().catch(() => {}));
      }
    };

    const rawStream = new ReadableStream<Uint8Array>({
      pull: async (controller) => {
        if (streamClosed || cleaned) return;
        try {
          if (pendingFirst) {
            const c = pendingFirst;
            pendingFirst = null;
            rawSent += c.byteLength;
            this.totalBytes += c.byteLength;
            controller.enqueue(c);
            if (rawSent >= physLen) finishGracefully(controller);
            return;
          }
          if (!gen) {
            finishGracefully(controller);
            return;
          }
          const { done, value } = await gen.next();
          if (streamClosed || cleaned) return;
          if (done || !value) {
            finishGracefully(controller);
            return;
          }
          rawSent += value.byteLength;
          this.totalBytes += value.byteLength;
          controller.enqueue(value);
          if (rawSent >= physLen) finishGracefully(controller);
        } catch (err: any) {
          const wasClosed = streamClosed || cleaned;
          streamClosed = true;
          cleanupStream();
          if (wasClosed) return;
          this.totalErrors += 1;
          this.lastError = { message: String(err?.message || err), at: Date.now() };
          try {
            controller.error(err);
          } catch {}
        }
      },
      cancel: () => {
        streamClosed = true;
        cleanupStream();
      },
    });

    // Standard raw / split / STORED ZIP stream
    if (!isDeflate) {
      return new Response(rawStream, { status: 200, headers: outHeaders });
    }

    // DEFLATE (method 8) ZIP streaming with native edge DecompressionStream("deflate-raw")
    const ds = new DecompressionStream("deflate-raw" as CompressionFormat);
    const inflatedReadable = rawStream.pipeThrough(ds as unknown as TransformStream<Uint8Array, Uint8Array>);
    const reader = inflatedReadable.getReader();
    let toSkip = start;
    let remaining = expectedLen;

    const slicedInflated = new ReadableStream<Uint8Array>({
      pull: async (controller) => {
        try {
          while (remaining > 0) {
            const { done, value } = await reader.read();
            if (done || !value) {
              cleanupStream();
              controller.close();
              return;
            }
            let chunk = value;
            if (toSkip > 0) {
              if (chunk.byteLength <= toSkip) {
                toSkip -= chunk.byteLength;
                continue;
              }
              chunk = chunk.subarray(toSkip);
              toSkip = 0;
            }
            const take = Math.min(remaining, chunk.byteLength);
            remaining -= take;
            controller.enqueue(chunk.subarray(0, take));
            if (remaining <= 0) {
              cleanupStream();
              reader.cancel().catch(() => {});
              controller.close();
            }
            return;
          }
          cleanupStream();
          controller.close();
        } catch (err) {
          cleanupStream();
          reader.cancel().catch(() => {});
          controller.error(err);
        }
      },
      cancel: () => {
        cleanupStream();
        reader.cancel().catch(() => {});
      },
    });

    return new Response(slicedInflated, { status: 200, headers: outHeaders });
  }

  async fetch(request: Request): Promise<Response> {
    const path = new URL(request.url).pathname;
    if (path === "/config") return await this.handleConfig(request);
    if (path === "/clear") {
      this.resolveCache.clear();
      this.botFloodUntil.clear();
      this.clearAllWarmSockets();
      return Response.json({ ok: true });
    }
    if (path === "/stats") return this.handleStats();
    if (path === "/stream") return await this.handleStream(request);
    return new Response("Not found", { status: 404 });
  }
}

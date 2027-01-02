# ==============================================================================
# --- FULL-STACK STREMIO WEB ENGINE & AUTHENTICATION BRIDGE ---
# ==============================================================================
try:
    from aiohttp import web
except ImportError:
    web = None

import hashlib
import hmac
import json
import secrets
import re
from urllib.parse import urlencode, unquote

WEB_AUTH_COOKIE = "web_auth"
WEB_SESSION_TTL = 12 * 60 * 60
STREAM_LINK_TTL = 12 * 60 * 60
PASSWORD_RESET_REQUESTS = {}
STREAM_AUTH_PATHS = {
    "/api/stream": {"link", "quality", "audio_idx", "audio_codec", "start", "transcode", "force_x264", "hevc", "ac3", "opus", "flac", "vp9", "av1", "zip_idx", "external"},
    "/api/tg_stream": {"link", "chat_id", "msg_id", "range", "zip_idx"},
    "/api/direct_stream": {"url", "zip_idx"},
}
PUBLIC_AUTH_PATHS = {
    "/api/auth/login",
    "/api/auth/forgot",
    "/api/auth/reset",
    "/api/i18n/translate",
    "/api/cf/config",
    "/api/cf/resolve",
}
API_SUCCESS_LOG_PATHS = {
    "/api/auth/login", "/api/auth/reset", "/api/auth/logout", "/api/auth/password",
    "/api/auth/stream-link", "/api/task/add", "/api/task/cancel",
    "/api/watcher/add", "/api/watcher/cancel", "/api/edit_media",
    "/api/mediainfo", "/api/spectrogram", "/api/media_probe",
    "/api/playlist", "/api/subtitles", "/api/tg/send_code",
    "/api/tg/verify", "/api/tg/verify_2fa", "/api/tg/logout",
    "/api/settings/tokens", "/api/settings/bots/promote", "/api/settings/bots/auto_promote",
    "/api/stream/kill", "/api/editor_cancel",
    "/api/admin/users/add", "/api/admin/users/remove",
    "/api/admin/update", "/api/admin/update/config", "/api/admin/restart",
    "/api/cookies/upload", "/api/cookies/delete", "/api/topics", "/api/chats",
    "/api/admin/workers/toggle", "/api/admin/workers/config",
    "/api/admin/workers/add", "/api/admin/workers/update",
    "/api/admin/workers/remove", "/api/admin/workers/refresh",
    "/api/admin/workers/select", "/api/admin/workers/sync",
    "/api/gdrive/config", "/api/gdrive/accounts/upload-pickle",
    "/api/gdrive/oauth/start", "/api/gdrive/oauth/complete",
    "/api/gdrive/sync",
    "/api/http-index/config", "/api/http-index/sources/add",
    "/api/http-index/refresh", "/api/http-index/test",
    "/api/admin/users/permissions", "/api/admin/users/kill",
    "/api/admin/tasks/cancel", "/api/admin/tasks/cancel-all",
    "/api/admin/watchers/cancel", "/api/admin/watchers/cancel-all",
    "/api/storage/add", "/api/storage/remove", "/api/storage/mode", "/api/storage/refresh",
    "/api/backup/config", "/api/backup/run", "/api/backup/restore",
}

# 🟢 CRITICAL IMPORTS ADDED HERE TO PREVENT CRASHES
import builtins
import asyncio
import time
import os
import uuid
from pyrogram import Client, enums, raw
from pyrogram.handlers import MessageHandler, RawUpdateHandler
from pyrogram.errors import SessionPasswordNeeded, PasswordHashInvalid, PeerIdInvalid, FloodWait

import importlib.metadata

def get_tg_client_meta(device_name="Destiny TG Portal"):
    """Returns consistent device_model and auto-detected Telegram library + version."""
    detected = None
    try:
        dist_map = importlib.metadata.packages_distributions()
        for mod in ("pyrogram", "telethon"):
            dists = dist_map.get(mod)
            if dists:
                dist_name = dists[0]
                detected = f"{dist_name} {importlib.metadata.version(dist_name)}"
                break
    except Exception:
        pass

    if not detected:
        for pkg in ("wzgram", "kurigram", "pyrofork", "pyrotgfork", "hydrogram", "pyrogram", "telethon"):
            try:
                detected = f"{pkg} {importlib.metadata.version(pkg)}"
                break
            except importlib.metadata.PackageNotFoundError:
                continue

    if not detected:
        import pyrogram
        detected = f"pyrogram {getattr(pyrogram, '__version__', 'unknown')}"

    return {
        "device_model": device_name,
        "app_version": detected,
        "system_version": f"{platform.system()} {platform.release()}",
    }

builtins.get_tg_client_meta = get_tg_client_meta

async def ensure_user_client(user_id):
    """Helper to wake up a user session dynamically."""
    uclient = USER_CLIENTS.get(user_id)
    if uclient and getattr(uclient, "is_connected", False):
        return uclient

    session_str = await db.get_session(user_id)
    if not session_str:
        return None

    api_id = await db.get_api_id(user_id) or API_ID
    api_hash = await db.get_api_hash(user_id) or API_HASH

    uclient = Client(
        f"User_{user_id}",
        session_string=session_str,
        api_id=api_id,
        api_hash=api_hash,
        in_memory=True,
        workers=8,
        sleep_threshold=60,
        ipv6=False,
        **get_tg_client_meta(),
        **get_transmission_kwargs(workers=8, is_bot=False),
    )
    
    if "user_watcher_handler" in globals() and "is_watched_chat" in globals():
        uclient.add_handler(MessageHandler(user_watcher_handler, is_watched_chat))
    if "_music_realtime_handler" in globals() and "_is_music_source_filter" in globals():
        uclient.add_handler(MessageHandler(_music_realtime_handler, _is_music_source_filter), group=2)
        if "MUSIC_STATE" in globals():
            MUSIC_STATE["handlers_bound"].add(id(uclient))
    if "_video_realtime_handler" in globals() and "_is_video_source_filter" in globals():
        uclient.add_handler(MessageHandler(_video_realtime_handler, _is_video_source_filter), group=3)
        if "VIDEO_STATE" in globals():
            VIDEO_STATE["handlers_bound"].add(id(uclient))
        
    await uclient.start()
    USER_CLIENTS[user_id] = uclient
    return uclient

# 🟢 INJECT GLOBALLY TO PREVENT "ensure_user_client is not defined" ERROR
builtins.ensure_user_client = ensure_user_client
    
def _diagnostic_safe_reason(value):
    text = str(value or "")
    text = re.sub(r"https?://[^\s\]\[<>'\"]+", "[url-redacted]", text)
    text = re.sub(
        r"(?i)\b(token|password|api[_-]?hash|authorization|cookie)(\s*[:=]\s*)[^\s,;]+",
        r"\1\2[redacted]",
        text,
    )
    return text[:400]


def _log_api_result(request, result, http_status, elapsed_ms, reason=None):
    user_id = request.get("authenticated_user_id", "-")
    message = (
        "API_RESULT request_id=%s method=%s path=%s user_id=%s http_status=%s "
        "result=%s duration_ms=%.1f reason=%r"
    )
    args = (
        request.get("diagnostic_request_id", "-"),
        request.method,
        request.path,
        user_id,
        http_status,
        result,
        elapsed_ms,
        _diagnostic_safe_reason(reason),
    )
    if result == "FAILED":
        logger.warning(message, *args)
    else:
        logger.info(message, *args)


@web.middleware
async def _api_diagnostics_middleware(request, handler):
    if not request.path.startswith("/api/"):
        return await handler(request)

    request["diagnostic_request_id"] = uuid.uuid4().hex[:12]
    started = time.monotonic()
    try:
        response = await handler(request)
    except web.HTTPException as exc:
        status = exc.status
        # 🟢 FIX: Add 401 to the ignore list
        if status >= 400 and status not in {401, 416, 499}:
            _log_api_result(request, "FAILED", status, (time.monotonic() - started) * 1000, exc.reason)
        raise
    except Exception as exc:
        _log_api_result(
            request,
            "FAILED",
            500,
            (time.monotonic() - started) * 1000,
            f"{type(exc).__name__}: {exc}",
        )
        raise

    result = "SUCCESS"
    reason = None
    # 🟢 FIX: Add 401 to the ignore list here as well
    if response.status >= 400 and response.status not in {401, 416, 499}:
        result = "FAILED"
        reason = f"HTTP {response.status}"
        # 🟢 CRITICAL FIX: Safe check for StreamResponses to stop the server crashing
        if hasattr(response, "body") and response.content_type.startswith("text/") and response.body:
            reason = response.body[:2048].decode("utf-8", errors="replace")
    elif hasattr(response, "body") and response.content_type == "application/json" and response.body:
        try:
            payload = json.loads(response.body)
            if isinstance(payload, dict) and payload.get("status") == "error":
                result = "FAILED"
                reason = payload.get("message") or "API returned status=error"
        except (TypeError, ValueError):
            pass

    # 🟢 FIX: Hard-block 401 HTTP codes from triggering the logger under any circumstance
    if (result == "FAILED" or request.path in API_SUCCESS_LOG_PATHS) and response.status != 401:
        _log_api_result(request, result, response.status, (time.monotonic() - started) * 1000, reason)
    return response

def _hash_web_password(password):
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1)
    return f"scrypt${salt.hex()}${digest.hex()}"


def _verify_web_password(password, stored_password):
    if not isinstance(password, str) or not isinstance(stored_password, str):
        return False
    if stored_password.startswith("scrypt$"):
        try:
            _, salt_hex, digest_hex = stored_password.split("$", 2)
            salt = bytes.fromhex(salt_hex)
            expected = bytes.fromhex(digest_hex)
            actual = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1)
            return hmac.compare_digest(actual, expected)
        except (ValueError, TypeError):
            return False
    return hmac.compare_digest(password, stored_password)


def _stream_signature(path, params, expires):
    canonical_query = urlencode(sorted(params.items()))
    message = f"{path}\n{canonical_query}\n{expires}".encode("utf-8")
    return hmac.new(API_HASH.encode("utf-8"), message, hashlib.sha256).hexdigest()


def _build_signed_stream_url(path, params, user_id, session_id):
    if path not in STREAM_AUTH_PATHS or not isinstance(params, dict):
        raise ValueError("Unsupported stream route")
    if not isinstance(session_id, str) or not session_id:
        raise ValueError("Missing web session")
    clean_params = {}
    for key, value in params.items():
        if key not in STREAM_AUTH_PATHS[path] or not isinstance(value, (str, int, float, bool)):
            raise ValueError("Invalid stream parameter")
        clean_params[key] = str(value)
    clean_params["user_id"] = str(int(user_id))
    clean_params["session_id"] = session_id
    expires = str(int(time.time()) + STREAM_LINK_TTL)
    signature = _stream_signature(path, clean_params, expires)
    query = urlencode(sorted(clean_params.items()))
    return f"{path}?{query}&expires={expires}&sig={signature}"


def _normalize_keyword_list(value):
    values = value.split(",") if isinstance(value, str) else value if isinstance(value, list) else []
    return list(dict.fromkeys(str(item).strip() for item in values if str(item).strip()))[:20]


def _normalize_task_thumb_data(value):
    if not value:
        return None
    if value == "REMOVE":
        return "REMOVE"
    if not isinstance(value, str) or len(value) > 30_000_000: # 🟢 INCREASED LIMIT
        raise ValueError("Thumbnail image is too large.")
    import base64
    import io
    from PIL import Image

    encoded = value.split(",", 1)[-1]
    try:
        raw = base64.b64decode(encoded, validate=True)
        if not raw:
            raise ValueError("Invalid thumbnail image.")
        with Image.open(io.BytesIO(raw)) as source:
            image = source.convert("RGB")
            for dimensions in ((320, 320), (256, 256), (160, 160)):
                image.thumbnail(dimensions)
                for quality in (80, 65, 50):
                    output = io.BytesIO()
                    image.save(output, format="JPEG", quality=quality, optimize=True)
                    if output.tell() <= 200_000:
                        return "data:image/jpeg;base64," + base64.b64encode(output.getvalue()).decode("ascii")
        raise ValueError("Could not compress thumbnail below 200 KB.")
    except (OSError, base64.binascii.Error) as exc:
        raise ValueError("Invalid thumbnail image.") from exc


def _get_signed_stream_user(request):
    try:
        expires = int(request.query.get("expires", "0"))
        user_id = int(request.query.get("user_id", "0"))
        session_id = request.query.get("session_id", "")
    except (TypeError, ValueError):
        return None
    now = int(time.time())
    if expires <= now or expires > now + STREAM_LINK_TTL:
        return None
    params = {key: value for key, value in request.query.items() if key not in {"expires", "sig"}}
    expected = _stream_signature(request.path, params, str(expires))
    if not hmac.compare_digest(expected, request.query.get("sig", "")):
        return None
    if not re.fullmatch(r"[a-f0-9]{64}", session_id):
        return None
    return user_id, session_id


@web.middleware
async def _web_auth_middleware(request, handler):
    if not request.path.startswith("/api/") or request.path in PUBLIC_AUTH_PATHS:
        return await handler(request)

    # 🟢 FIX: Only bypass auth for genuine local FFprobe/FFmpeg loopback (never behind reverse proxies or spoofed headers)
    has_proxy_hdr = bool(
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For")
        or request.headers.get("X-Forwarded-Host")
    )
    is_loopback = (request.remote in {"127.0.0.1", "::1"}) and not has_proxy_hdr
    if is_loopback and request.path in STREAM_AUTH_PATHS and not request.cookies.get(WEB_AUTH_COOKIE):
        request["authenticated_user_id"] = int(request.query.get("user_id", 0))
        request["web_auth_token"] = "loopback"
        request["web_session_id"] = "loopback"
        return await handler(request)

    payload = {}
    if request.content_type == "application/json" and request.can_read_body:
        try:
            payload = await request.json()
        except (ValueError, TypeError):
            payload = {}
    if not isinstance(payload, dict):
        payload = {}

    token = request.cookies.get(WEB_AUTH_COOKIE, "")
    if token:
        user_doc = await db.col.find_one({"$or": [{"web_tokens": token}, {"web_token": token}]})
        if not user_doc:
            return web.json_response({"status": "error", "message": "Invalid or expired session."}, status=401)
        token_expiries = user_doc.get("web_token_expiries", {})
        token_expiry = token_expiries.get(token) if isinstance(token_expiries, dict) else None
        if not isinstance(token_expiry, (int, float)) or token_expiry <= time.time():
            return web.json_response({"status": "error", "message": "Invalid or expired session."}, status=401)
        user_id = int(user_doc["id"])
        session_id = hashlib.sha256(token.encode("utf-8")).hexdigest()
    elif request.path in STREAM_AUTH_PATHS:
        signed_identity = _get_signed_stream_user(request)
        if signed_identity is None:
            return web.json_response({"status": "error", "message": "Invalid or expired stream link."}, status=401)
        user_id, session_id = signed_identity
        user_doc = await db.col.find_one({"id": user_id})
        if not user_doc:
            return web.json_response({"status": "error", "message": "Invalid or expired stream link."}, status=401)
        token_expiries = user_doc.get("web_token_expiries", {})
        active_session = any(
            hmac.compare_digest(hashlib.sha256(active_token.encode("utf-8")).hexdigest(), session_id)
            and isinstance(expiry, (int, float))
            and expiry > time.time()
            for active_token, expiry in token_expiries.items()
        ) if isinstance(token_expiries, dict) else False
        if not active_session:
            return web.json_response({"status": "error", "message": "Invalid or expired stream link."}, status=401)
    else:
        return web.json_response({"status": "error", "message": "Authentication required."}, status=401)

    if not await db.is_user_approved(user_id):
        return web.json_response({"status": "error", "message": "Account access is not approved."}, status=403)

    requested_user_id = payload.get("user_id", request.query.get("user_id"))
    if requested_user_id is not None:
        try:
            if int(requested_user_id) != user_id:
                return web.json_response({"status": "error", "message": "Cannot access another user's account."}, status=403)
        except (TypeError, ValueError):
            return web.json_response({"status": "error", "message": "Invalid user ID."}, status=400)

    # 1. Strict Owner/Admin-ONLY routes (Sudo is explicitly blocked)
    if (
        request.path.startswith("/api/admin/")
        or request.path == "/api/logs/download"
        or (request.path == "/api/settings/branding" and request.method == "POST")
    ):
        if not await db.is_user_admin(user_id):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)

    # 2. Per-user module restriction gates (Admins always pass via has_permission)
    _perm_route_gates = (
        ("/api/task/", "allow_dl", "Downloads are restricted on your account."),
        ("/api/watcher/", "allow_watch", "Watchers are restricted on your account."),
        ("/api/gdrive/", "allow_gdrive", "Google Drive addon is restricted on your account."),
        ("/api/http-index/", "allow_http_index", "HTTP Index addon is restricted on your account."),
        ("/api/backup/", "allow_auto_backup", "Backup & Restore is restricted on your account."),
    )
    for _prefix, _pkey, _pmsg in _perm_route_gates:
        if request.path.startswith(_prefix):
            if not await db.has_permission(user_id, _pkey):
                return web.json_response({"status": "error", "message": _pmsg}, status=403)
            break

    request["authenticated_user_id"] = user_id
    request["web_auth_token"] = token
    request["web_session_id"] = session_id
    request["json_payload"] = payload
    return await handler(request)

HTML_DASHBOARD = (BASE_DIR / "web" / "templates" / "dashboard.html").read_text(encoding="utf-8")
async def _dashboard_ui_handler(request):
    resp = web.Response(text=HTML_DASHBOARD, content_type='text/html', status=200)
    resp.enable_compression()
    return resp

async def _api_login_handler(request):
    try:
        data = await request.json()
        user_id = int(data.get("user_id"))
        password = data.get("password")
        if not isinstance(password, str) or not password:
            return web.json_response({"status": "error", "message": "Enter your password."}, status=400)
        
        if not await db.is_user_approved(user_id):
            return web.json_response({"status": "error", "message": "⛔ Unauthorized: You are not allowed to access this dashboard."})
            
        user = await db.col.find_one({"id": user_id})
        if not user:
            return web.json_response({"status": "error", "message": "Account not found! Please go to Telegram and send /start to the bot first."})

        stored_pwd = user.get("web_password")
        if not stored_pwd:
            if len(password) < 6:
                return web.json_response({
                    "status": "error",
                    "message": "Choose a password with at least 6 characters.",
                }, status=400)
            stored_pwd = _hash_web_password(password)
            await db.col.update_one({"id": user_id}, {"$set": {"web_password": stored_pwd}})
        if _verify_web_password(password, stored_pwd):
            web_token = secrets.token_hex(16)
            
            now = time.time()
            existing_tokens = user.get("web_tokens")
            if not isinstance(existing_tokens, list): 
                existing_tokens = [user.get("web_token")] if user.get("web_token") else []
            existing_expiries = user.get("web_token_expiries")
            if not isinstance(existing_expiries, dict):
                existing_expiries = {}
            existing_tokens = [
                token for token in existing_tokens
                if isinstance(token, str) and existing_expiries.get(token, 0) > now
            ]
            existing_tokens.append(web_token)
            if len(existing_tokens) > 5:
                existing_tokens = existing_tokens[-5:]
            token_expiries = {
                token: existing_expiries[token]
                for token in existing_tokens
                if token in existing_expiries
            }
            token_expiries[web_token] = now + WEB_SESSION_TTL
                
            update_data = {
                "web_tokens": existing_tokens, 
                "web_token": web_token,
                "web_token_expiries": token_expiries,
            }
            
            if not stored_pwd.startswith("scrypt$"):
                update_data["web_password"] = _hash_web_password(password)
                
            await db.col.update_one({"id": user_id}, {"$set": update_data})
            response = web.json_response({"status": "success"})
            forwarded_proto = request.headers.get("X-Forwarded-Proto", "").split(",", 1)[0].strip().lower()
            response.set_cookie(
                WEB_AUTH_COOKIE,
                web_token,
                httponly=True,
                secure=request.secure or forwarded_proto == "https",
                samesite="Strict",
                max_age=WEB_SESSION_TTL,
                path="/api",
            )
            return response
        else:
            return web.json_response({"status": "error", "message": "Incorrect password!"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)}, status=400)

async def _api_forgot_password_handler(request):
    try:
        data = await request.json()
        user_id = int(data.get("user_id"))
        now = time.monotonic()
        
        # 1. Intelligent Resume: If requested within 60s, advance UI without resending
        if now - PASSWORD_RESET_REQUESTS.get(user_id, 0) < 60:
            return web.json_response({
                "status": "success", 
                "message": "A reset token was recently sent! Please paste it below."
            })
            
        PASSWORD_RESET_REQUESTS[user_id] = now

        user = await db.col.find_one({"id": user_id})
        if user and await db.is_user_approved(user_id):
            reset_token = secrets.token_urlsafe(32)
            await db.col.update_one(
                {"id": user_id},
                {"$set": {
                    "web_password_reset_hash": hashlib.sha256(reset_token.encode("utf-8")).hexdigest(),
                    "web_password_reset_expires": time.time() + 600,
                }},
            )
            
            # 2. Attempt Delivery
            try:
                await app.send_message(
                    chat_id=user_id,
                    text=f"Web dashboard password reset token (valid for 10 minutes): {reset_token}",
                )
            except Exception as e:
                # Revert database changes
                await db.col.update_one(
                    {"id": user_id},
                    {"$unset": {"web_password_reset_hash": "", "web_password_reset_expires": ""}},
                )
                
                # 3. STOP AND ALERT UI: Force the red error box with instructions
                return web.json_response({
                    "status": "error", 
                    "message": "Cannot send message! Please open the bot on Telegram, send /start (or unblock it), and try again."
                }, status=400)

        # 4. Success UI
        return web.json_response({
            "status": "success",
            "message": "If the account is eligible, password reset instructions have been sent to Telegram.",
        })
        
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)}, status=400)

async def _api_reset_password_handler(request):
    try:
        data = await request.json()
        user_id = int(data.get("user_id"))
        reset_token = data.get("reset_token", "")
        password = data.get("password", "")
        if not isinstance(password, str) or len(password) < 12:
            return web.json_response({"status": "error", "message": "Use a password with at least 12 characters."}, status=400)
        if not isinstance(reset_token, str) or not reset_token:
            return web.json_response({"status": "error", "message": "Invalid or expired reset token."}, status=400)

        user = await db.col.find_one({"id": user_id})
        reset_hash = hashlib.sha256(reset_token.encode("utf-8")).hexdigest()
        if (
            not user
            or not await db.is_user_approved(user_id)
            or user.get("web_password_reset_expires", 0) < time.time()
            or not hmac.compare_digest(user.get("web_password_reset_hash", ""), reset_hash)
        ):
            return web.json_response({"status": "error", "message": "Invalid or expired reset token."}, status=400)

        await db.col.update_one(
            {"id": user_id, "web_password_reset_hash": reset_hash},
            {
                "$set": {"web_password": _hash_web_password(password), "web_tokens": []},
                "$unset": {
                    "web_token": "",
                    "web_token_expiries": "",
                    "web_password_reset_hash": "",
                    "web_password_reset_expires": "",
                },
            },
        )
        return web.json_response({"status": "success", "message": "Password reset. Please log in with your new password."})
    except Exception:
        return web.json_response({"status": "error", "message": "Unable to reset password."}, status=400)


async def _api_logout_handler(request):
    user_id = request["authenticated_user_id"]
    token = request["web_auth_token"]
    await db.col.update_one({"id": user_id}, {"$pull": {"web_tokens": token}})
    await db.col.update_one({"id": user_id, "web_token": token}, {"$unset": {"web_token": ""}})
    await db.col.update_one({"id": user_id}, {"$unset": {f"web_token_expiries.{token}": ""}})
    response = web.json_response({"status": "success"})
    response.del_cookie(WEB_AUTH_COOKIE, path="/api")
    return response


async def _api_stream_link_handler(request):
    try:
        data = await request.json()
        path = data.get("path")
        params = data.get("params")
        user_id = request["authenticated_user_id"]
        if path not in STREAM_AUTH_PATHS or not isinstance(params, dict):
            return web.json_response({"status": "error", "message": "Unsupported stream request."}, status=400)
        signed_url = _build_signed_stream_url(path, params, user_id, request["web_session_id"])
        return web.json_response({"status": "success", "url": signed_url, "expires_in": STREAM_LINK_TTL})
    except (TypeError, ValueError):
        return web.json_response({"status": "error", "message": "Invalid stream request."}, status=400)
    except Exception:
        return web.json_response({"status": "error", "message": "Unable to create stream link."}, status=500)


async def _api_password_handler(request):
    try:
        data = await request.json()
        password = data.get("password")
        if not isinstance(password, str) or len(password) < 12:
            return web.json_response({"status": "error", "message": "Use a password with at least 12 characters."}, status=400)
        user_id = request["authenticated_user_id"]
        token = request["web_auth_token"]
        await db.col.update_one(
            {"id": user_id},
            {"$set": {
                "web_password": _hash_web_password(password),
                "web_tokens": [token],
                "web_token": token,
                "web_token_expiries": {token: time.time() + WEB_SESSION_TTL},
            }},
        )
        return web.json_response({"status": "success"})
    except Exception:
        return web.json_response({"status": "error"}, status=400)

def _resolve_task_progress(t_id: str, info: dict) -> dict:
    """Computes consistent phase, byte progress, speed, ETA, and percent across all task types."""
    tot = int(info.get("total", 0) or 0)
    curr = int(info.get("current", 0) or 0)
    batch_pct = min(100.0, (curr / tot * 100.0)) if tot > 0 else 0.0

    prog_down = PROGRESS.get(f"{t_id}:down")
    prog_up = PROGRESS.get(f"{t_id}:up")

    raw_phase = str(info.get("phase") or "").strip()
    phase_detail = str(info.get("phase_detail") or "").strip()
    part_index = info.get("part_index")
    part_total = info.get("part_total")
    part_suffix = f" (Part {part_index}/{part_total})" if (part_index and part_total) else ""

    explicit_non_transfer = {
        "Starting", "Preparing", "Scanning", "Copying", "Delay", "Waiting",
        "Cleaning Metadata", "Splitting", "Preparing Upload", "Finalizing",
        "Queued", "FloodWait",
    }

    phase = raw_phase or "Processing"
    speed = 0.0
    eta = 0
    file_current = 0
    file_total = 0
    percent = batch_pct

    if raw_phase in explicit_non_transfer:
        active_prog = prog_up if prog_up is not None else prog_down
        if raw_phase in ("Cleaning Metadata", "Splitting", "Preparing Upload", "Finalizing"):
            if active_prog:
                file_total = int(active_prog.get("total", 0) or 0)
                file_current = file_total if file_total > 0 else int(active_prog.get("current", 0) or 0)
            percent = 100.0
        elif raw_phase in ("FloodWait", "Queued") and active_prog and int(active_prog.get("total", 0) or 0) > 0:
            file_current = int(active_prog.get("current", 0) or 0)
            file_total = int(active_prog.get("total", 0) or 0)
            percent = float(active_prog.get("percent", 0.0) or 0.0)
        else:
            percent = batch_pct
    elif prog_up is not None and (raw_phase in ("", "Uploading") or int(prog_up.get("current", 0) or 0) > 0):
        file_current = int(prog_up.get("current", 0) or 0)
        file_total = int(prog_up.get("total", 0) or 0)
        if file_total > 0 and file_current >= file_total:
            phase = f"Finalizing on Telegram{part_suffix}"
            file_current = file_total
            percent = 100.0
        else:
            phase = f"Uploading{part_suffix}"
            speed = float(prog_up.get("speed", 0) or 0)
            eta = int(prog_up.get("eta") or 0)
            percent = float(prog_up.get("percent", 0.0) or 0.0)
    elif prog_down is not None and (raw_phase in ("", "Downloading") or int(prog_down.get("current", 0) or 0) > 0):
        file_current = int(prog_down.get("current", 0) or 0)
        file_total = int(prog_down.get("total", 0) or 0)
        if file_total > 0 and file_current >= file_total:
            phase = "Finalizing Download"
            file_current = file_total
            percent = 100.0
        else:
            phase = "Downloading"
            speed = float(prog_down.get("speed", 0) or 0)
            eta = int(prog_down.get("eta") or 0)
            percent = float(prog_down.get("percent", 0.0) or 0.0)
    else:
        phase = raw_phase or "Processing"
        percent = batch_pct

    return {
        "phase": phase,
        "phase_detail": phase_detail,
        "speed": speed,
        "eta": eta,
        "file_current": file_current,
        "file_total": file_total,
        "percent": round(max(0.0, min(100.0, percent)), 2),
        "batch_percent": round(max(0.0, min(100.0, batch_pct)), 2),
        "part_index": part_index,
        "part_total": part_total,
    }


async def _api_stats_handler(request):
    user_id = request["authenticated_user_id"]

    uptime_seconds = int(time.time() - BOT_START_TIME)
    days, rem = divmod(uptime_seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, seconds = divmod(rem, 60)
    uptime_str = f"{days}d, {hours:02d}h: {minutes:02d}m" if days > 0 else f"{hours:02d}h: {minutes:02d}m"
    
    # User-specific tasks
    user_tasks = ACTIVE_PROCESSES.get(user_id, {})
    task_details = []
    for t_id, info in list(user_tasks.items()):
        tot = int(info.get("total", 0) or 0)
        curr = int(info.get("current", 0) or 0)
        tp = _resolve_task_progress(t_id, info)

        src_name = info.get("source_title")
        if not src_name or src_name == "Unknown Source":
            src_name = info.get("item", "Task")
            
        task_details.append({
            "id": t_id,
            "name": src_name,
            "dest": info.get("dest_title_name", "DM"),
            "is_watcher": bool(info.get("is_watcher", False)),
            "batch_current": curr,
            "batch_total": tot,
            "batch_percent": tp["batch_percent"],
            "phase": tp["phase"],
            "phase_detail": tp["phase_detail"],
            "part_index": tp["part_index"],
            "part_total": tp["part_total"],
            "speed": tp["speed"],
            "eta": tp["eta"],
            "file_current": tp["file_current"],
            "file_total": tp["file_total"],
            "percent": tp["percent"],
            "success": info.get("success", 0),
            "skipped": info.get("skipped", 0),
            "failed": info.get("failed", 0),
            "current_file": info.get("current_file", ""),
            "fetcher": info.get("fetcher", "🤖 Unknown"),
            "uploader": info.get("uploader", "🤖 Unknown"),
            "delay": info.get("delay", 3),
            "allowed_types": info.get("allowed_types", []),
            "include_keywords": info.get("include_keywords", []),
            "exclude_keywords": info.get("exclude_keywords", []),
            "cleanup_keywords": info.get("cleanup_keywords", []),
            "thumb_file_id": info.get("thumb_file_id"),
            "thumb_b64": info.get("thumb_b64")
        })

    # User-specific watchers (enriched with live transfer/copy status)
    w_live_map = globals().get("WATCHER_LIVE_STATE") or {}
    w_queues = globals().get("WATCHER_QUEUES") or {}
    watcher_cursor = db.db.watchers.find({"user_id": user_id})
    watcher_details = []
    async for w in watcher_cursor:
        wid_str = str(w["_id"])
        stats = w.get("stats", {})
        w_live = w_live_map.get(wid_str)
        live_info = None
        if isinstance(w_live, dict):
            w_tid = w_live.get("task_uuid")
            if w_tid and w_tid in user_tasks:
                w_tp = _resolve_task_progress(w_tid, user_tasks[w_tid])
                live_info = {
                    "phase": w_tp["phase"],
                    "detail": w_tp["phase_detail"],
                    "current_file": user_tasks[w_tid].get("current_file") or w_live.get("current_file", ""),
                    "percent": w_tp["percent"],
                    "speed": w_tp["speed"],
                    "eta": w_tp["eta"],
                    "file_current": w_tp["file_current"],
                    "file_total": w_tp["file_total"],
                }
            else:
                live_info = {
                    "phase": w_live.get("phase", "Active"),
                    "detail": w_live.get("detail", ""),
                    "current_file": w_live.get("current_file", ""),
                    "percent": 0.0,
                    "speed": 0,
                    "eta": 0,
                    "file_current": 0,
                    "file_total": 0,
                }
        q_obj = w_queues.get(wid_str)
        q_size = q_obj.qsize() if q_obj is not None else 0

        watcher_details.append({
            "id": wid_str,
            "source": w.get("source_title", "Source"),
            "dest": w.get("dest_title", "Destination"),
            "detected": stats.get("detected", 0),
            "success": stats.get("success", 0),
            "skipped": stats.get("skipped", 0),
            "failed": stats.get("failed", 0),
            "fetcher": w.get("fetcher", "⏳ Waiting..."),
            "uploader": w.get("uploader", "⏳ Waiting..."),
            "delay": w.get("delay", 3),
            "allowed_types": w.get("allowed_types", []),
            "include_keywords": w.get("include_keywords", []),
            "exclude_keywords": w.get("exclude_keywords", []),
            "cleanup_keywords": w.get("cleanup_keywords", []),
            "thumb_file_id": w.get("thumb_file_id"),
            "thumb_b64": w.get("thumb_b64"),
            "live": live_info,
            "queue_size": q_size,
        })

    total_watchers = await db.db.watchers.count_documents({"user_id": user_id})
    
    # Check if user session exists in DB
    user_doc = await db.col.find_one({"id": user_id})
    tg_session_active = bool(user_doc and user_doc.get("session"))
    user_name = user_doc.get("name", "User") if user_doc else "User"
    is_owner = db.is_owner(user_id)
    is_admin = await db.is_user_admin(user_id)
    is_sudo = await db.is_user_sudo(user_id)
    role = await db.get_user_role(user_id)
    permissions = await db.get_user_permissions(user_id)
    queued_tasks = [
        {
            "id": str(q.get("task_uuid", "")),
            "name": str(q.get("source_title") or q.get("link") or "Queued Task")[:90],
            "dest": str(q.get("dest_title") or "DM"),
            "phase": "Queued",
        }
        for q in TASK_QUEUE.get(user_id, [])
    ]

    return web.json_response({
        "uptime": uptime_str,
        "user_name": user_name,
        "role": role,
        "is_owner": is_owner,
        "is_admin": is_admin,
        "is_sudo": is_sudo,
        "permissions": permissions,
        "ram": psutil.virtual_memory().percent,
        "cpu": psutil.cpu_percent(),
        "active_tasks": len(user_tasks),
        "queued_tasks": queued_tasks,
        "active_watchers": total_watchers,
        "tg_session_active": tg_session_active,
        "tasks": task_details,
        "watchers": watcher_details
    })

async def _api_add_task(request):
    try:
        data = await request.json()
        user_id = request["authenticated_user_id"]
        link = data.get("link")
        dest_str = data.get("dest", "")
        delay = max(3, min(int(data.get("delay", 3)), 3600))
        allowed_types = data.get("filters", ["Video", "Document"])
        if not isinstance(allowed_types, list):
            allowed_types = ["Video", "Document"]
        allowed_types = [t for t in allowed_types if t in ALL_MSG_TYPES]
        include_keywords = _normalize_keyword_list(data.get("include_keywords"))
        exclude_keywords = _normalize_keyword_list(data.get("exclude_keywords"))
        cleanup_keywords = _normalize_keyword_list(data.get("cleanup_keywords")) # 🟢 NEW
        try:
            thumb_b64 = _normalize_task_thumb_data(data.get("thumb_b64"))
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)

        if not link: return web.json_response({"status": "error", "message": "No link provided"})

        dest_chat_id = user_id
        dest_thread_id = None
        dest_title = "Saved Messages"
        
        if dest_str:
            dest_chat_id, dest_thread_id = _parse_chat_target(dest_str)
            uclient = USER_CLIENTS.get(user_id, app)
            try:
                d_chat = await uclient.get_chat(dest_chat_id)
                dest_title = d_chat.title or d_chat.first_name or str(dest_chat_id)
                if dest_thread_id: 
                    dest_title += await get_topic_title(uclient, dest_chat_id, dest_thread_id)
            except:
                dest_title = str(dest_chat_id)

        # 🟢 NEW: Optional Auto-Promote + Check Worker Bots access
        worker_bots = USER_TASK_BOTS.get(user_id, [])
        is_dm = str(dest_chat_id).lstrip("-").isdigit() and not str(dest_chat_id).startswith("-100") and int(dest_chat_id) > 0
        if worker_bots and not is_dm:
            try:
                await asyncio.wait_for(_auto_promote_user_bots(user_id, dest_chat_id, pools=("task",)), timeout=20.0)
            except Exception:
                pass
            has_worker_access = False
            for wb in worker_bots:
                try:
                    if not getattr(wb, "is_connected", False): await wb.connect()
                    wb_member = await wb.get_chat_member(dest_chat_id, "me")
                    if wb_member.status in [enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER]:
                        has_worker_access = True
                        break
                except Exception: pass
            if not has_worker_access:
                try: await app.send_message(user_id, f"⚠️ **Worker Bot Warning:** You just started a Batch Task to `{dest_title}` via the Web UI, but your Worker Bots are not Admins there!\n\nI will fallback to your User Session. Add your worker bots as Admins for maximum speed.")
                except Exception: pass

        if not await check_disk_space():
            return web.json_response({"status": "error", "message": "Server disk is almost full (<500MB). Please wait."})

        perms = await db.get_user_permissions(user_id)
        max_dl = int(perms.get("max_concurrent_dl", MAX_CONCURRENT_TASKS_PER_USER))
        if not await db.is_user_admin(user_id) and batch_temp.ACTIVE_TASKS[user_id] >= max_dl:
            return web.json_response({"status": "error", "message": f"Task limit reached ({max_dl} max). Wait for existing tasks to finish."})

        is_restricted, err_msg = await check_link_restriction(user_id, link)
        if is_restricted is None: 
            return web.json_response({"status": "error", "message": err_msg or "Cannot access this link. Please ensure your account has access."})

        task_uuid = uuid.uuid4().hex
        batch_temp.ACTIVE_TASKS[user_id] += 1
        batch_temp.IS_BATCH[user_id] = False

        # 🟢 Pre-resolve In & Out clients
        needs_reupload = bool(is_restricted or thumb_b64 or cleanup_keywords)
        client_in, client_out = await resolve_task_clients(user_id, link, dest_chat_id, needs_reupload=needs_reupload)

        if user_id not in ACTIVE_PROCESSES: ACTIVE_PROCESSES[user_id] = {}
        ACTIVE_PROCESSES[user_id][task_uuid] = {
            "user": f"WebUI({user_id})",
            "dest_title_name": dest_title,
            "item": link,
            "started": time.time(),
            "phase": "Starting",
            "phase_detail": "Initializing batch task...",
            "total": 0,
            "current": 0,
            "include_keywords": include_keywords,
            "exclude_keywords": exclude_keywords,
            "thumb_b64": thumb_b64,
            "fetcher": _get_client_label(client_in),
            "uploader": _get_client_label(client_out),
        }

        task_coro = asyncio.create_task(
            process_links_logic(
                client=app,
                message=None,
                text=link,
                dest_chat_id=dest_chat_id,
                dest_thread_id=dest_thread_id,
                dest_title=dest_title,
                delay=delay,
                acc_user_id=user_id,
                task_uuid=task_uuid,
                is_restricted=is_restricted,
                allowed_types=allowed_types,
                include_keywords=include_keywords,
                exclude_keywords=exclude_keywords,
                cleanup_keywords=cleanup_keywords, # 🟢 ADDED THIS
                thumb_b64=thumb_b64,
            )
        )
        ACTIVE_TASK_OBJECTS[task_uuid] = task_coro # 🟢 Save task handle for hard cancel
        return web.json_response({"status": "success"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)}, status=500)

async def _api_cancel_task(request):
    try:
        data = request.get("json_payload") or await request.json()
        task_id = str(data.get("task_id") or "").strip()
        user_id = request["authenticated_user_id"]
        if task_id and await force_cancel_user_task(user_id, task_id):
            return web.json_response({"status": "success"})
    except Exception:
        pass
    return web.json_response({"status": "error", "message": "Task not found"}, status=400)

async def _api_add_watcher(request):
    try:
        data = await request.json()
        user_id = request["authenticated_user_id"]
        link = data.get("link")
        dest_str = data.get("dest", "")
        delay = max(3, min(int(data.get("delay", 3)), 3600))
        allowed_types = data.get("filters", ["Video", "Document"])
        if not isinstance(allowed_types, list):
            allowed_types = ["Video", "Document"]
        allowed_types = [t for t in allowed_types if t in ALL_MSG_TYPES]
        include_keywords = _normalize_keyword_list(data.get("include_keywords"))
        exclude_keywords = _normalize_keyword_list(data.get("exclude_keywords"))
        cleanup_keywords = _normalize_keyword_list(data.get("cleanup_keywords"))
        try:
            thumb_b64 = _normalize_task_thumb_data(data.get("thumb_b64"))
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)

        if not await db.is_user_admin(user_id):
            perms = await db.get_user_permissions(user_id)
            max_w = int(perms.get("max_watchers", 10))
            cur_w = await db.db.watchers.count_documents({"user_id": user_id})
            if cur_w >= max_w:
                return web.json_response(
                    {"status": "error", "message": f"Watcher limit reached ({max_w} max). Delete an existing watcher first."},
                    status=400,
                )

        dest_chat_id = user_id
        dest_thread_id = None
        if dest_str:
            dest_chat_id, dest_thread_id = _parse_chat_target(dest_str)

        # 🟢 Pass is_watcher=True so deleted sample messages don't block Watcher creation
        is_restricted, err_msg = await check_link_restriction(user_id, link, is_watcher=True)
        if is_restricted is None: 
            return web.json_response({"status": "error", "message": err_msg or "Cannot access this link. Please ensure your account has access."})

        parsed = _parse_source_link(link)
        source_thread = parsed.get("topic_id")
        
        # 🟢 Wake up persistent User Session FIRST
        user_client = (await ensure_user_client(user_id)) or app
        target_ref = parsed["join_target"] if parsed["kind"] == "public" else parsed["chat_id"]
        source_title = "Watched Source"

        # 🟢 Safely resolve and cache peer without crashing storage.update_peers
        source_id, peer_kind = await resolve_and_cache_peer(user_client, target_ref)

        chat = None
        try:
            chat = await user_client.get_chat(source_id)
            source_id = chat.id
            source_title = chat.title or getattr(chat, "first_name", None) or str(source_id)
            if getattr(chat, "last_name", None):
                source_title += f" {chat.last_name}"
        except Exception:
            if isinstance(source_id, int) and source_id > 0 and peer_kind not in ("bot", "user"):
                try:
                    alt_id = int(f"-100{source_id}")
                    chat = await user_client.get_chat(alt_id)
                    source_id = chat.id  
                    source_title = chat.title or getattr(chat, "first_name", None) or str(source_id)
                except Exception:
                    pass
            
            if not isinstance(source_id, int) and not (isinstance(source_id, str) and str(source_id).lstrip('-').isdigit()):
                return web.json_response({"status": "error", "message": f"Could not extract numeric ID for username '{target_ref}'."}, status=400)
            source_id = int(source_id)

        # 🟢 Ensure Bot/User DMs never treat a message ID as a forum topic ID
        chat_type = getattr(chat, "type", None) if chat else None
        is_private_source = (
            peer_kind in ("bot", "user")
            or str(chat_type) in ["ChatType.PRIVATE", "ChatType.BOT"]
            or (isinstance(source_id, int) and source_id > 0)
        )
        if is_private_source:
            source_thread = None
        elif source_thread:
            source_title += await get_topic_title(user_client, source_id, source_thread)

        # 🟢 THE PYROFORK BYPASS: Extract the numeric ID via RAW API!
        if isinstance(target_ref, str) and not str(target_ref).lstrip('-').isdigit():
            from pyrogram.raw.functions.contacts import ResolveUsername
            clean_user = target_ref.replace("@", "")
            try:
                r = await user_client.invoke(ResolveUsername(username=clean_user))
                if r.chats:
                    rid = r.chats[0].id
                    is_chan = getattr(r.chats[0], "broadcast", False) or getattr(r.chats[0], "megagroup", False)
                    source_id = int(f"-100{rid}") if is_chan else rid
                elif r.users:
                    source_id = r.users[0].id
            except Exception:
                pass

        if not source_id:
            source_id = target_ref

        try:
            chat = await user_client.get_chat(source_id)
            source_id = chat.id
            source_title = chat.title or getattr(chat, "first_name", None) or str(source_id)
            if parsed.get("topic_id"): 
                source_title += await get_topic_title(user_client, source_id, parsed["topic_id"])
        except Exception:
            if not isinstance(source_id, int) and not (isinstance(source_id, str) and str(source_id).lstrip('-').isdigit()):
                return web.json_response({"status": "error", "message": f"Could not extract numeric ID for username '{target_ref}'."}, status=400)
            
        dest_title = "Saved Messages" if dest_chat_id == user_id else str(dest_chat_id)
        if dest_chat_id != user_id:
            try:
                try: await user_client.resolve_peer(dest_chat_id)
                except Exception: pass
                d_chat = await user_client.get_chat(dest_chat_id)
                dest_title = d_chat.title or d_chat.first_name or str(dest_chat_id)
                if dest_thread_id: 
                    dest_title += await get_topic_title(user_client, dest_chat_id, dest_thread_id)
            except: pass

        # 🟢 NEW: Optional Auto-Promote + Check Worker Bots access
        worker_bots = USER_TASK_BOTS.get(user_id, [])
        is_dm = str(dest_chat_id).lstrip("-").isdigit() and not str(dest_chat_id).startswith("-100") and int(dest_chat_id) > 0
        if worker_bots and not is_dm:
            try:
                await asyncio.wait_for(_auto_promote_user_bots(user_id, dest_chat_id, pools=("task",)), timeout=20.0)
            except Exception:
                pass
            has_worker_access = False
            for wb in worker_bots:
                try:
                    if not getattr(wb, "is_connected", False): await wb.connect()
                    wb_member = await wb.get_chat_member(dest_chat_id, "me")
                    if wb_member.status in [enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER]:
                        has_worker_access = True
                        break
                except Exception: pass
            if not has_worker_access:
                try: await app.send_message(user_id, f"⚠️ **Worker Bot Warning:** You just started a Live Watcher to `{dest_title}` via the Web UI, but your Worker Bots are not Admins there!\n\nI will fallback to your User Session. Add your worker bots as Admins for maximum forwarding speed.")
                except Exception: pass

        if user_id not in USER_CLIENTS:
            user_session = await db.get_session(user_id)
            if user_session:
                u_api = await db.get_api_id(user_id) or API_ID
                u_hash = await db.get_api_hash(user_id) or API_HASH
                new_client = Client(f"User_{user_id}", session_string=user_session, api_id=u_api, api_hash=u_hash, in_memory=True, workers=6, ipv6=False, **get_tg_client_meta())
                new_client.add_handler(MessageHandler(user_watcher_handler, is_watched_chat))
                await new_client.start()
                USER_CLIENTS[user_id] = new_client

        last_msg_id = 0
        try:
            async for m in USER_CLIENTS.get(user_id, app).get_chat_history(source_id, limit=1):
                last_msg_id = m.id
        except: pass

        await db.add_watcher(
            user_id=user_id,
            source_id=source_id,
            dest_id=dest_chat_id,
            source_thread=source_thread,
            dest_thread=dest_thread_id,
            delay=delay,
            is_restricted=is_restricted,
            source_title=source_title,
            dest_title=dest_title,
            allowed_types=allowed_types,
            include_keywords=include_keywords,
            exclude_keywords=exclude_keywords,
            cleanup_keywords=cleanup_keywords, # 🟢 ADDED THIS
            thumb_b64=thumb_b64,
            last_msg_id=last_msg_id
        )
        GLOBAL_WATCHER_SOURCES.add(source_id) # 🟢 UPDATE CACHE
        return web.json_response({"status": "success"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)}, status=500)

async def _api_cancel_watcher(request):
    try:
        data = request.get("json_payload") or await request.json()
        watcher_id = str(data.get("watcher_id") or "").strip()
        user_id = request["authenticated_user_id"]
        if watcher_id and await force_stop_user_watcher(user_id, watcher_id):
            return web.json_response({"status": "success"})
    except Exception:
        pass
    return web.json_response({"status": "error", "message": "Watcher not found"}, status=400)

from collections import deque

_LOG_ERR_RE = re.compile(r"( - ERROR - | - WARNING - |Traceback|Exception|Error:)", re.I)
_LOG_MEDIA_RE = re.compile(r"(\[VideoAddon\]|\[MusicAddon\]|\[GDrive\]|\[HttpIndex\]|\[TG WZGRAM\]|\[TG RAW\]|\[TG HYPER-STREAM\]|\[HyperDL\]|/stremio/|/music/)", re.I)

def _read_logs_sync(level="all", limit=200):
    """Streams bot.log with low RAM and filters server-side so tracebacks don't wipe out media logs."""
    if not os.path.exists("bot.log"):
        return "Log file not created yet."
    limit = max(50, min(500, int(limit or 200)))
    lvl = (level or "all").strip().lower()
    rx = _LOG_MEDIA_RE if lvl == "media" else (_LOG_ERR_RE if lvl == "err" else None)

    max_scan_bytes = (512 * 1024) if rx is None else (15 * 1024 * 1024)
    buf = deque(maxlen=limit)
    with open("bot.log", "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        if size > max_scan_bytes:
            f.seek(size - max_scan_bytes)
            f.readline()  # discard partial first line
        else:
            f.seek(0)
        for raw_line in f:
            line = raw_line.decode("utf-8", errors="ignore")
            if rx is None or rx.search(line):
                buf.append(line)
    return "".join(buf)

async def _api_logs_handler(request):
    uid = request["authenticated_user_id"]

    if not await db.is_user_admin(uid):
        return web.json_response({"logs": "⚠️ ACCESS DENIED: You must be a Bot Admin to view server logs."})

    level = (request.query.get("level") or "all").strip().lower()
    try:
        limit = int(request.query.get("limit") or 200)
    except ValueError:
        limit = 200

    try:
        logs = await asyncio.to_thread(_read_logs_sync, level, limit)
        return web.json_response({"logs": logs})
    except Exception as e:
        return web.json_response({"logs": f"Error reading logs: {e}"})

async def _api_download_log_handler(request):
    uid = request["authenticated_user_id"]
    if not await db.is_user_admin(uid):
        return web.Response(text="ACCESS DENIED: Admins Only", status=403)
        
    try:
        if os.path.exists("bot.log"):
            return web.FileResponse("bot.log", headers={"Content-Disposition": "attachment; filename=bot.log"})
        return web.Response(text="Log file not found.", status=404)
    except Exception:
        return web.Response(text="Error downloading logs.", status=500)

async def _api_clear_logs_handler(request):
    uid = request["authenticated_user_id"]
    if not await db.is_user_admin(uid):
        return web.json_response({"status": "error", "message": "Admin access required."}, status=403)

    try:
        def _truncate_log_sync():
            import logging
            for h in logging.getLogger().handlers:
                if isinstance(h, logging.FileHandler):
                    try:
                        h.flush()
                    except Exception:
                        pass
            if os.path.exists("bot.log"):
                with open("bot.log", "r+", encoding="utf-8", errors="ignore") as f:
                    f.truncate(0)
            else:
                open("bot.log", "a", encoding="utf-8").close()

        await asyncio.to_thread(_truncate_log_sync)
        logger.info(f"🧹 [Logs] Cleared by admin {uid}.")
        return web.json_response({"status": "success", "message": "Logs cleared & reset cleanly!"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)}, status=500)

import base64
import uuid
from urllib.parse import quote
from pyrogram import raw

TG_QR_LOGIN_SESSIONS = {}
WEB_AUTH_CACHE = {}

# ==============================================================================
# --- FIXED: TELEGRAM QR & OTP LOGIN ENGINE ---
# ==============================================================================

async def _cleanup_user_qr_sessions(user_id):
    """Disconnects any previous QR login client for this user to avoid leaking sockets."""
    for old_key, old_data in list(TG_QR_LOGIN_SESSIONS.items()):
        if old_data.get("user_id") == user_id:
            TG_QR_LOGIN_SESSIONS.pop(old_key, None)
            try:
                await old_data["client"].disconnect()
            except Exception:
                pass


async def _finalize_qr_login(qr_key, user_id, temp_client, auth_user=None):
    """Exports and saves the authenticated QR session to MongoDB."""
    if auth_user is not None:
        if callable(getattr(temp_client.storage, "user_id", None)):
            await temp_client.storage.user_id(auth_user.id)
        if callable(getattr(temp_client.storage, "is_bot", None)):
            await temp_client.storage.is_bot(False)

    session_str = await temp_client.export_session_string()
    await db.set_session(user_id, session_str)
    await db.set_api_id(user_id, API_ID)
    await db.set_api_hash(user_id, API_HASH)

    TG_QR_LOGIN_SESSIONS.pop(qr_key, None)
    try:
        await temp_client.disconnect()
    except Exception:
        pass

    try:
        await ensure_user_client(user_id)
    except Exception as e:
        logger.warning(f"QR post-login wake-up warning for {user_id}: {e}")


async def _api_tg_qr_start(request):
    temp_client = None
    try:
        user_id = request["authenticated_user_id"]
        await _cleanup_user_qr_sessions(user_id)

        qr_key = uuid.uuid4().hex
        temp_client = Client(
            f"qr_{qr_key[:8]}",
            api_id=API_ID,
            api_hash=API_HASH,
            in_memory=True,
            no_updates=True,
            ipv6=False,
            **get_tg_client_meta(),
        )
        await temp_client.connect()

        res = await temp_client.invoke(
            raw.functions.auth.ExportLoginToken(
                api_id=int(API_ID),
                api_hash=str(API_HASH),
                except_ids=[]
            )
        )

        if isinstance(res, raw.types.auth.LoginToken):
            b64_tok = base64.urlsafe_b64encode(res.token).decode("utf-8").rstrip("=")
            tg_qr_url = f"tg://login?token={b64_tok}"

            TG_QR_LOGIN_SESSIONS[qr_key] = {
                "user_id": user_id,
                "client": temp_client,
                "expires": res.expires,
                "state": "pending",
                "lock": asyncio.Lock(),
            }

            return web.json_response({
                "status": "success",
                "qr_key": qr_key,
                "qr_url": tg_qr_url,
                "expires_in": max(15, int(res.expires - time.time()))
            })

        await temp_client.disconnect()
        return web.json_response({"status": "error", "message": "Failed to generate QR token"}, status=500)
    except Exception as e:
        if temp_client:
            try:
                await temp_client.disconnect()
            except Exception:
                pass
        return web.json_response({"status": "error", "message": str(e)}, status=500)


async def _api_tg_qr_check(request):
    qr_key = request.query.get("qr_key", "").strip()
    session_data = TG_QR_LOGIN_SESSIONS.get(qr_key)
    if not session_data or session_data["user_id"] != request["authenticated_user_id"]:
        return web.json_response({"status": "expired", "message": "Session expired"})

    async with session_data["lock"]:
        if session_data.get("state") == "2fa_required":
            return web.json_response({"status": "2fa_required", "message": "Two-Step Verification password required."})

        temp_client = session_data["client"]
        user_id = session_data["user_id"]

        try:
            res = await temp_client.invoke(
                raw.functions.auth.ExportLoginToken(
                    api_id=int(API_ID),
                    api_hash=str(API_HASH),
                    except_ids=[]
                )
            )

            # Still waiting for user to scan the QR
            if isinstance(res, raw.types.auth.LoginToken):
                return web.json_response({"status": "pending"})

            # Case 1: Account is on current DC without 2FA
            if isinstance(res, raw.types.auth.LoginTokenSuccess):
                await _finalize_qr_login(qr_key, user_id, temp_client, res.authorization.user)
                return web.json_response({"status": "authorized", "message": "Telegram session connected successfully!"})

            # Case 2: Account is on another DC (e.g. DC 5) -> Migrate in-place!
            if isinstance(res, raw.types.auth.LoginTokenMigrateTo):
                from pyrogram.session import Auth, Session

                target_dc = res.dc_id
                transfer_token = res.token
                test_mode = await temp_client.storage.test_mode()

                await temp_client.session.stop()
                await temp_client.storage.dc_id(target_dc)
                new_auth_key = await Auth(temp_client, target_dc, test_mode).create()
                await temp_client.storage.auth_key(new_auth_key)
                temp_client.session = Session(temp_client, target_dc, new_auth_key, test_mode)
                await temp_client.session.start()

                try:
                    import_res = await temp_client.invoke(
                        raw.functions.auth.ImportLoginToken(token=transfer_token)
                    )
                    if isinstance(import_res, raw.types.auth.LoginTokenSuccess):
                        await _finalize_qr_login(qr_key, user_id, temp_client, import_res.authorization.user)
                        return web.json_response({"status": "authorized", "message": "Telegram session connected successfully!"})
                    return web.json_response({"status": "pending"})
                except Exception as import_err:
                    err_text = str(import_err).lower()
                    if "session_password_needed" in err_text or isinstance(import_err, SessionPasswordNeeded):
                        session_data["state"] = "2fa_required"
                        return web.json_response({"status": "2fa_required", "message": "Two-Step Verification password required."})
                    logger.warning(f"QR ImportLoginToken error for {user_id} (DC {target_dc}): {import_err}")
                    return web.json_response({"status": "error", "message": str(import_err)})

            return web.json_response({"status": "pending"})
        except Exception as e:
            err_text = str(e).lower()
            if "session_password_needed" in err_text or isinstance(e, SessionPasswordNeeded):
                session_data["state"] = "2fa_required"
                return web.json_response({"status": "2fa_required", "message": "Two-Step Verification password required."})
            if "auth_token_expired" in err_text:
                await _cleanup_user_qr_sessions(user_id)
                return web.json_response({"status": "expired", "message": "QR code expired."})
            logger.warning(f"QR check error for {user_id}: {e}")
            return web.json_response({"status": "error", "message": str(e)})


async def _api_tg_qr_verify_2fa(request):
    data = await request.json()
    qr_key = data.get("qr_key", "").strip()
    pwd = data.get("password", "")

    session_data = TG_QR_LOGIN_SESSIONS.get(qr_key)
    if not session_data or session_data["user_id"] != request["authenticated_user_id"]:
        return web.json_response({"status": "error", "message": "QR login session expired. Please generate a new QR code."})

    temp_client = session_data["client"]
    user_id = session_data["user_id"]

    try:
        me = await temp_client.check_password(pwd)
        await _finalize_qr_login(qr_key, user_id, temp_client, me)
        return web.json_response({"status": "success", "message": "Logged in successfully!"})
    except (PasswordHashInvalid, SessionPasswordNeeded):
        return web.json_response({"status": "error", "message": "Incorrect 2FA password! Please try again."})
    except Exception as e:
        logger.warning(f"QR 2FA verify error for {user_id}: {e}")
        return web.json_response({"status": "error", "message": str(e)})

async def _api_tg_send_code(request):
    data = await request.json()
    uid = int(data.get("user_id"))
    phone = data.get("phone")
    
    client = Client(
        f"web_auth_{uid}_{uuid.uuid4().hex[:8]}",
        in_memory=True,
        api_id=API_ID,
        api_hash=API_HASH,
        no_updates=True,
        ipv6=False,
        **get_tg_client_meta(),
    )
    await client.connect()
    try:
        code = await client.send_code(phone)
        WEB_AUTH_CACHE[uid] = {"client": client, "phone": phone, "hash": code.phone_code_hash}
        return web.json_response({"status": "success"})
    except Exception as e:
        await client.disconnect()
        return web.json_response({"status": "error", "message": str(e)})

async def _api_tg_verify_code(request):
    data = await request.json()
    uid = int(data.get("user_id"))
    code = data.get("code")
    
    cache = WEB_AUTH_CACHE.get(uid)
    if not cache: return web.json_response({"status": "error", "message": "Session expired. Try again."})
    
    client = cache["client"]
    try:
        await client.sign_in(cache["phone"], cache["hash"], code)
        
        me = await client.get_me()
        if me.id != uid:
            await client.disconnect()
            del WEB_AUTH_CACHE[uid]
            return web.json_response({"status": "error", "message": f"⚠️ ID Mismatch! You logged into the Web UI as {uid}, but this phone number belongs to {me.id}."})
            
        session_str = await client.export_session_string()
        await client.disconnect()
        del WEB_AUTH_CACHE[uid]
        
        await db.set_session(uid, session_str)
        await db.set_api_id(uid, API_ID)
        await db.set_api_hash(uid, API_HASH)
        
        await ensure_user_client(uid)
        
        return web.json_response({"status": "success"})
        
    except SessionPasswordNeeded:
        return web.json_response({"status": "2fa_required"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)})

async def _api_tg_verify_2fa(request):
    data = await request.json()
    uid = int(data.get("user_id"))
    pwd = data.get("password")
    
    cache = WEB_AUTH_CACHE.get(uid)
    if not cache: return web.json_response({"status": "error", "message": "Session expired."})
    
    client = cache["client"]
    try:
        await client.check_password(pwd)
        
        me = await client.get_me()
        if me.id != uid:
            await client.disconnect()
            del WEB_AUTH_CACHE[uid]
            return web.json_response({"status": "error", "message": f"⚠️ ID Mismatch! You logged into the Web UI as {uid}, but this phone number belongs to {me.id}."})
            
        session_str = await client.export_session_string()
        await client.disconnect()
        del WEB_AUTH_CACHE[uid]
        
        await db.set_session(uid, session_str)
        await db.set_api_id(uid, API_ID)
        await db.set_api_hash(uid, API_HASH)
        
        await ensure_user_client(uid)
        
        return web.json_response({"status": "success"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)})

async def _api_tg_logout(request):
    data = await request.json()
    uid = int(data.get("user_id", 0))
    
    uclient = USER_CLIENTS.pop(uid, None)
    if uclient:
        try: await uclient.log_out()
        except: pass
        try: await uclient.stop()
        except: pass
        
    await db.set_session(uid, None)
    await db.set_api_id(uid, None)
    await db.set_api_hash(uid, None)
    
    user_tasks = list(ACTIVE_PROCESSES.get(uid, {}).keys())
    for tid in user_tasks: CANCEL_FLAGS[tid] = True
    batch_temp.IS_BATCH[uid] = True
    try: await db.db.active_tasks.delete_many({"user_id": uid})
    except: pass
    
    return web.json_response({"status": "success"})

async def _api_chats_handler(request):
    uid = request["authenticated_user_id"]
        
    session_str = await db.get_session(uid)
    
    if not session_str:
        return web.json_response({"status": "error", "message": "Not connected to Telegram. Please login."})

    # 🟢 DYNAMIC WAKE-UP: Call your new helper function
    try:
        uclient = await ensure_user_client(uid)
        if not uclient:
            return web.json_response({"status": "error", "message": "Session missing or invalid."})
    except Exception as e:
        return web.json_response({"status": "error", "message": f"Session invalid: {e}"})

    dialog_collection = []

    try:
        async def execute_raw_pagination(target_folder_id):
            import pyrogram.raw.types as raw_types
            from pyrogram.raw.functions.messages import GetDialogs
            
            offset_date = 0
            offset_id = 0
            offset_peer = raw_types.InputPeerEmpty()

            while True:
                try:
                    response = await asyncio.wait_for(
                        uclient.invoke(
                            GetDialogs(
                                offset_date=offset_date,
                                offset_id=offset_id,
                                offset_peer=offset_peer,
                                limit=100,
                                hash=0,
                                folder_id=target_folder_id
                            ),
                            sleep_threshold=15
                        ),
                        timeout=20.0,
                    )
                    
                    if not getattr(response, "dialogs", None):
                        break

                    resolved_users = {u.id: u for u in (getattr(response, "users", None) or [])}
                    resolved_chats = {c.id: c for c in (getattr(response, "chats", None) or [])}

                    for dialog in response.dialogs:
                        peer = dialog.peer
                        raw_chat_id = getattr(peer, "channel_id", getattr(peer, "chat_id", getattr(peer, "user_id", None)))
                        if not raw_chat_id: continue

                        if hasattr(peer, "channel_id"):
                            chat_id = int(f"-100{raw_chat_id}")
                        elif hasattr(peer, "chat_id"):
                            chat_id = int(f"-{raw_chat_id}")
                        else:
                            chat_id = raw_chat_id
                        
                        title = "Unknown Object"
                        category_label = "Unknown"
                        is_forum = False
                        
                        if chat_id > 0:
                            u = resolved_users.get(chat_id)
                            if u:
                                title = getattr(u, "first_name", None)
                                if not title:
                                    title = "Unknown User"
                                if getattr(u, "last_name", None):
                                    title += f" {u.last_name}"
                                category_label = "🤖 Bot" if getattr(u, "bot", False) else "👤 User"
                        else:
                            c = resolved_chats.get(abs(chat_id)) or resolved_chats.get(getattr(peer, "channel_id", 0)) or resolved_chats.get(getattr(peer, "chat_id", 0))
                            if c:
                                title = getattr(c, "title", None)
                                if not title:
                                    title = "Unknown Group"
                                category_label = "📢 Channel" if getattr(c, "broadcast", False) else "👥 Group"
                                is_forum = getattr(c, "forum", False)

                        dialog_collection.append({
                            "id": str(chat_id), 
                            "name": f"[{category_label}] {title}", 
                            "is_forum": is_forum
                        })

                    if len(response.dialogs) < 100:
                        break
                        
                    last_dialog = response.dialogs[-1]
                    offset_id = getattr(last_dialog, "top_message", 0)
                    
                    resp_msgs = getattr(response, "messages", None) or []
                    offset_date = 0
                    for msg in resp_msgs:
                        if getattr(msg, "id", 0) == offset_id:
                            offset_date = getattr(msg, "date", 0)
                            break
                    if offset_date == 0 and resp_msgs:
                        offset_date = getattr(resp_msgs[-1], "date", 0)

                    last_peer = last_dialog.peer
                    raw_last_id = getattr(last_peer, "channel_id", getattr(last_peer, "chat_id", getattr(last_peer, "user_id", 0)))
                    
                    if hasattr(last_peer, "channel_id"):
                        last_peer_id = int(f"-100{raw_last_id}")
                    elif hasattr(last_peer, "chat_id"):
                        last_peer_id = int(f"-{raw_last_id}")
                    else:
                        last_peer_id = raw_last_id

                    if hasattr(last_peer, "channel_id"):
                        c = resolved_chats.get(raw_last_id)
                        offset_peer = raw_types.InputPeerChannel(channel_id=raw_last_id, access_hash=getattr(c, "access_hash", 0)) if c else raw_types.InputPeerEmpty()
                    elif hasattr(last_peer, "chat_id"):
                        offset_peer = raw_types.InputPeerChat(chat_id=raw_last_id)
                    else:
                        u = resolved_users.get(raw_last_id)
                        offset_peer = raw_types.InputPeerUser(user_id=raw_last_id, access_hash=getattr(u, "access_hash", 0)) if u else raw_types.InputPeerEmpty()

                    await asyncio.sleep(0.35)

                except FloodWait as e:
                    if int(getattr(e, "value", 0) or 0) > 20:
                        break
                    await asyncio.sleep(e.value + 1)
                except Exception as e:
                    logger.warning(f"Raw dialog pagination error: {e}")
                    break

        async def populate_web_dialogs():
            await execute_raw_pagination(0) # Standard Chats
            await execute_raw_pagination(1) # Archived Chats

        try:
            await asyncio.wait_for(populate_web_dialogs(), timeout=90.0)
        except asyncio.TimeoutError:
            logger.warning("Web dialog fetch reached the 90s timeout ceiling. Returning the partial payload.")
            
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)})

    # Deduplicate arrays safely before returning to web UI
    sanitized_collection = {c['id']: c for c in dialog_collection}.values()
    return web.json_response({"status": "success", "chats": list(sanitized_collection)})

async def _api_speedtest_handler(request):
    uid = request["authenticated_user_id"]
    
    session_str = await db.get_session(uid)
    if not session_str and uid not in ADMINS:
        return web.json_response({"status": "error", "message": "Unauthorized"})

    def run_speedtest_sync():
        try:
            import speedtest as _speedtest
            st = _speedtest.Speedtest(secure=True)
            st.get_best_server()
            st.download()
            st.upload()
            try:
                st.results.share()
            except Exception:
                pass
            return st.results.dict(), None
        except Exception as e:
            return None, str(e)

    result, error = await asyncio.to_thread(run_speedtest_sync)
    if error or not result:
        return web.json_response({"status": "error", "message": error or "Speedtest failed"})

    dl_mbps = result['download'] / 1_000_000
    ul_mbps = result['upload'] / 1_000_000
    
    return web.json_response({
        "status": "success",
        "download": f"{dl_mbps:.2f} Mbps",
        "upload": f"{ul_mbps:.2f} Mbps",
        "ping": f"{result['ping']} ms",
        "server": f"{result['server']['name']} ({result['server']['country']})",
        "sponsor": result['server']['sponsor'],
        "share_image": result.get("share", "")
    })

def _get_sos_sync():
    """Fetches system OS and IO stats safely in a background thread."""
    try:
        with open("/etc/os-release") as f:
            os_info = dict(line.strip().split("=", 1) for line in f if "=" in line)
        os_name = os_info.get("PRETTY_NAME", f'"{platform.system()} {platform.release()}"').strip('"')
    except Exception:
        os_name = f"{platform.system()} {platform.release()}"
    return os_name, psutil.virtual_memory(), psutil.disk_usage('/'), psutil.net_io_counters(), psutil.cpu_percent(interval=0.1)

async def _api_sos_handler(request):
    uid = request["authenticated_user_id"]
    if not await db.is_user_sudo(uid):
        return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)

    os_name, mem, disk, net, cpu_pct = await asyncio.to_thread(_get_sos_sync)
    bytes_recv_total = net.bytes_recv
    bytes_sent_total = net.bytes_sent
    bytes_combined = bytes_recv_total + bytes_sent_total

    worker_bots_count = len(USER_TASK_BOTS.get(uid, [])) + len(USER_STREAM_BOTS.get(uid, [])) + len(USER_MUSIC_BOTS.get(uid, []))

    return web.json_response({
        "status": "success",
        "cpu_cores": psutil.cpu_count(logical=True),
        "cpu_percent": cpu_pct,
        "ram_used_gb": round((mem.total - mem.available) / (1024**3), 2),
        "ram_total_gb": round(mem.total / (1024**3), 2),
        "ram_percent": mem.percent,
        "disk_used_gb": round(disk.used / (1024**3), 2),
        "disk_total_gb": round(disk.total / (1024**3), 2),
        "disk_percent": disk.percent,
        "disk_free_gb": round(disk.free / (1024**3), 2),
        "bandwidth": {
            "total_bytes": bytes_combined,
            "recv_bytes": bytes_recv_total,
            "sent_bytes": bytes_sent_total,
            "active_streams": _live_active_count()
        },
        "workers_online": worker_bots_count
    })

APP_LOGO_THEMES = {
    "portal":  ("#0f172a", "#38bdf8", "#818cf8", "#ffffff"),  # Default Blue Portal
    "crimson": ("#1a0508", "#ef4444", "#f97316", "#fff1f2"),  # Crimson Blade
    "gold":    ("#140b03", "#fbbf24", "#f59e0b", "#fffbeb"),  # Royal Gold
    "emerald": ("#041a12", "#10b981", "#2dd4bf", "#ecfdf5"),  # Emerald Matrix
    "violet":  ("#120724", "#8b5cf6", "#d946ef", "#f5f3ff"),  # Domain Violet
    "sakura":  ("#1f0816", "#f472b6", "#fb7185", "#fdf2f8"),  # Sakura Neon
    "cyber":   ("#020617", "#06b6d4", "#ec4899", "#f8fafc"),  # Cyber Glitch
    "amoled":  ("#000000", "#334155", "#94a3b8", "#ffffff"),  # Minimal AMOLED
}

async def _logo_svg_handler(request):
    style = request.query.get("style", "portal").strip().lower()
    bg, c1, c2, fg = APP_LOGO_THEMES.get(style, APP_LOGO_THEMES["portal"])
    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
  <defs>
    <linearGradient id="g" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="{c1}"/>
      <stop offset="100%" stop-color="{c2}"/>
    </linearGradient>
  </defs>
  <rect width="512" height="512" rx="115" fill="{bg}"/>
  <rect x="20" y="20" width="472" height="472" rx="98" fill="none" stroke="url(#g)" stroke-width="14" opacity="0.85"/>
  <circle cx="256" cy="256" r="150" fill="url(#g)" opacity="0.18"/>
  <path d="M138 252 L366 154 C378 149 389 159 384 172 L338 358 C334 373 317 379 305 370 L238 318 L200 354 C192 361 180 356 180 345 L184 288 L314 196 L176 268 L138 256 Z" fill="{fg}"/>
</svg>'''
    return web.Response(
        text=svg,
        content_type="image/svg+xml",
        headers={"Cache-Control": "public, max-age=86400"},
    )

async def _manifest_handler(request):
    saved = {}
    try:
        saved = await db.get_app_branding()
    except Exception:
        saved = {}

    app_name = (
        request.query.get("name")
        or saved.get("app_name")
        or "Destiny TG Portal"
    ).strip()[:40] or "Destiny TG Portal"

    logo_style = (
        request.query.get("style")
        or saved.get("logo_style")
        or "portal"
    ).strip().lower()

    custom_icon = (
        request.query.get("icon")
        or saved.get("logo_url")
        or ""
    ).strip()

    if custom_icon.startswith(("http://", "https://")):
        icon_src = custom_icon
        icon_type = "image/png"
    else:
        if logo_style not in APP_LOGO_THEMES:
            logo_style = "portal"
        icon_src = f"/logo.svg?style={logo_style}"
        icon_type = "image/svg+xml"

    manifest = {
        "name": app_name,
        "short_name": app_name[:18],
        "start_url": "/",
        "display": "standalone",
        "background_color": "#000000",
        "theme_color": "#000000",
        "orientation": "portrait-primary",
        "icons": [
            {"src": icon_src, "sizes": "192x192", "type": icon_type, "purpose": "any maskable"},
            {"src": icon_src, "sizes": "512x512", "type": icon_type, "purpose": "any maskable"},
        ],
    }
    return web.json_response(manifest)


async def _api_get_branding(request):
    branding = await db.get_app_branding()
    return web.json_response({"status": "success", **branding})


async def _api_save_branding(request):
    data = request.get("json_payload") or (await request.json() if request.body_exists else {})
    app_name = str(data.get("app_name") or "").strip()[:40]
    logo_style = str(data.get("logo_style") or "portal").strip().lower()
    logo_url = str(data.get("logo_url") or "").strip()

    if logo_style not in APP_LOGO_THEMES:
        logo_style = "portal"
    if logo_url and not logo_url.startswith(("http://", "https://")):
        return web.json_response(
            {"status": "error", "message": "Custom logo URL must start with http:// or https://."},
            status=400,
        )

    await db.set_app_branding(app_name=app_name, logo_style=logo_style, logo_url=logo_url)
    return web.json_response({
        "status": "success",
        "app_name": app_name,
        "logo_style": logo_style,
        "logo_url": logo_url,
    })

# ==============================================================================
# --- GLOBAL FULL-PORTAL i18n ENGINE (50 LANGUAGES • 3 PROVIDERS • MONGODB) ---
# ==============================================================================
_I18N_SUPPORTED_LANGS = {
    # Indian Languages
    "en", "te", "hi", "ta", "kn", "ml", "mr", "bn", "gu", "pa", "ur", "ne", "si",
    # Americas & Europe
    "es", "pt", "de", "fr", "it", "ru", "nl", "pl", "uk", "sv", "no", "da", "fi",
    "cs", "ro", "hu", "el", "bg", "hr", "sr", "sk", "ca",
    # Asia-Pacific
    "zh-CN", "zh-TW", "ja", "ko", "id", "ms", "vi", "th", "tl", "my", "km",
    # Middle East & Africa
    "ar", "tr", "fa", "he", "sw", "af",
}
_I18N_EDGE_LANG_MAP = {
    "zh-CN": "zh-Hans",
    "zh-TW": "zh-Hant",
    "tl": "fil",
    "no": "nb",
    "sr": "sr-Latn",
}
_I18N_PROTECTED_TERMS = (
    "Destiny TG Portal", "Destiny TG", "OpenSubsonic", "MKVToolNix", "Android TV",
    "Cloudflare", "BitChord", "Resonada", "Telegram", "Stremio", "Subsonic",
    "MongoDB", "MTProto", "WebDAV", "VidHub", "Infuse", "FFmpeg", "GitHub",
    "Docker", "AMOLED", "WebGL", "Nuvio", "Laya", "Kodi", "VLC", "mpv",
    "M3U8", "M3U", "ZIP64", "SoX", "PWA", "TMDB", "OMDb", "IMDb", "MAL",
    "Cinemeta", "AniList", "Kitsu", "Jikan", "MyDramaList", "GoFile.io",
    "Google Drive", "GDrive", "Terabox", "HXFile", "YouTube", "RAM", "CPU",
    "NVMe", "OTP", "2FA", "QR",
)
_I18N_PROTECTED_RX = re.compile(
    r"(?<!\w)(" + "|".join(re.escape(t) for t in sorted(_I18N_PROTECTED_TERMS, key=len, reverse=True)) + r")(?!\w)"
)
_I18N_MEM_CACHE = {}           # dict[lang, dict[md5_16, translated_str]] (max 10 langs in RAM)
_I18N_IP_HITS = {}             # dict[ip, list[monotonic_ts]]
_I18N_PROVIDER_DOWN_UNTIL = {} # Circuit breaker: dict[provider_name, monotonic_ts]
_I18N_EDGE_TOKEN = {"token": "", "expires": 0.0}


def _i18n_key(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()[:16]


def _i18n_mask_terms(text: str):
    tokens = []
    def _repl(match):
        tok = f"XNT{len(tokens)}X"
        tokens.append((tok, match.group(0)))
        return tok
    return _I18N_PROTECTED_RX.sub(_repl, text), tokens


def _i18n_unmask_terms(text: str, tokens):
    out = text
    for tok, orig in tokens:
        out = re.sub(rf"\b{re.escape(tok)}\b", lambda _: orig, out, flags=re.IGNORECASE)
    return out


def _i18n_provider_ok(name: str) -> bool:
    return time.monotonic() >= _I18N_PROVIDER_DOWN_UNTIL.get(name, 0.0)


def _i18n_trip_provider(name: str, cooldown: float = 600.0):
    _I18N_PROVIDER_DOWN_UNTIL[name] = time.monotonic() + cooldown
    logger.warning(f"[i18n] Provider '{name}' unavailable/blocked — bypassing for {int(cooldown)}s.")


async def _i18n_get_edge_token(session, headers: dict) -> str:
    now = time.monotonic()
    if _I18N_EDGE_TOKEN["token"] and now < _I18N_EDGE_TOKEN["expires"]:
        return _I18N_EDGE_TOKEN["token"]
    async with session.get("https://edge.microsoft.com/translate/auth", headers=headers) as resp:
        if resp.status == 200:
            tok = (await resp.text()).strip()
            if tok and tok.count(".") == 2:
                _I18N_EDGE_TOKEN["token"] = tok
                _I18N_EDGE_TOKEN["expires"] = now + 480.0
                return tok
    return ""


async def _i18n_batch_edge(session, masked_items: list, target_lang: str, headers: dict) -> dict:
    """Microsoft Edge Translator — native JSON array batching, works globally including mainland China."""
    from urllib.parse import quote
    out = {}
    if not _i18n_provider_ok("edge"):
        return out
    try:
        token = await _i18n_get_edge_token(session, headers)
        if not token:
            _i18n_trip_provider("edge", 300.0)
            return out
        ms_lang = _I18N_EDGE_LANG_MAP.get(target_lang, target_lang)
        url = f"https://api-edge.cognitive.microsofttranslator.com/translate?from=en&to={quote(ms_lang)}&api-version=3.0"
        post_headers = {
            **headers,
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        body = [{"Text": m_txt} for _, m_txt, _ in masked_items]
        async with session.post(url, headers=post_headers, json=body) as resp:
            if resp.status == 401:
                _I18N_EDGE_TOKEN["token"] = ""
                return out
            if resp.status != 200:
                if resp.status in (403, 429, 500, 502, 503):
                    _i18n_trip_provider("edge", 300.0)
                return out
            data = await resp.json(content_type=None)
            if isinstance(data, list) and len(data) == len(masked_items):
                for (raw_src, _, toks), item in zip(masked_items, data):
                    tr_list = item.get("translations") if isinstance(item, dict) else None
                    if tr_list and isinstance(tr_list[0], dict) and tr_list[0].get("text"):
                        out[raw_src] = _i18n_unmask_terms(tr_list[0]["text"].strip(), toks)
    except Exception:
        _i18n_trip_provider("edge", 300.0)
    return out


async def _i18n_batch_google(session, masked_items: list, target_lang: str, headers: dict) -> dict:
    from urllib.parse import quote
    out = {}
    if not _i18n_provider_ok("google"):
        return out
    joined = "\n".join(x[1] for x in masked_items)
    url = f"https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl={quote(target_lang)}&dt=t&q={quote(joined)}"
    try:
        async with session.get(url, headers=headers) as resp:
            if resp.status != 200:
                if resp.status in (403, 429):
                    _i18n_trip_provider("google", 300.0)
                return out
            data = await resp.json(content_type=None)
            if isinstance(data, list) and data and isinstance(data[0], list):
                full_tr = "".join(seg[0] for seg in data[0] if isinstance(seg, list) and seg and seg[0])
                lines = full_tr.split("\n")
                if len(lines) == len(masked_items):
                    for (raw_src, _, toks), tr_line in zip(masked_items, lines):
                        val = _i18n_unmask_terms(tr_line.strip(), toks)
                        if val:
                            out[raw_src] = val
    except Exception:
        _i18n_trip_provider("google", 600.0)
    return out


async def _i18n_single_mymemory(session, raw_src: str, masked: str, toks: list, target_lang: str, headers: dict):
    from urllib.parse import quote
    if not _i18n_provider_ok("mymemory"):
        return None
    url = f"https://api.mymemory.translated.net/get?q={quote(masked)}&langpair=en|{quote(target_lang)}"
    try:
        async with session.get(url, headers=headers) as resp:
            if resp.status != 200:
                if resp.status == 429:
                    _i18n_trip_provider("mymemory", 600.0)
                return None
            data = await resp.json(content_type=None)
            if isinstance(data, dict) and data.get("responseStatus") == 200:
                tr = str((data.get("responseData") or {}).get("translatedText") or "").strip()
                if tr and "MYMEMORY WARNING" not in tr.upper():
                    return _i18n_unmask_terms(tr, toks)
    except Exception:
        _i18n_trip_provider("mymemory", 300.0)
    return None


async def _i18n_translate_batch(texts: list, target_lang: str) -> dict:
    import aiohttp

    results = {}
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"}
    timeout = aiohttp.ClientTimeout(total=10, connect=5)
    connector = aiohttp.TCPConnector(ssl=False)

    chunks, cur_chunk, cur_len = [], [], 0
    for item in texts:
        clean = " ".join(item.split())
        if not clean:
            results[item] = item
            continue
        masked, toks = _i18n_mask_terms(clean)
        if not re.search(r"[A-Za-z]{2,}", re.sub(r"XNT\d+X", "", masked)):
            results[item] = item
            continue
        if cur_chunk and (cur_len + len(masked) + 1 > 1300 or len(cur_chunk) >= 22):
            chunks.append(cur_chunk)
            cur_chunk, cur_len = [], 0
        cur_chunk.append((item, masked, toks))
        cur_len += len(masked) + 1
    if cur_chunk:
        chunks.append(cur_chunk)

    sem = asyncio.Semaphore(4)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        async def _process_chunk(chunk):
            async with sem:
                # 1. Google Translate (skipped immediately if circuit-broken)
                got = await _i18n_batch_google(session, chunk, target_lang, headers)
                if len(got) == len(chunk):
                    results.update(got)
                    return
                results.update(got)

                # 2. Microsoft Edge Translator (works globally including China/LatAm/EU)
                rem = [x for x in chunk if x[0] not in results]
                if rem:
                    got_edge = await _i18n_batch_edge(session, rem, target_lang, headers)
                    results.update(got_edge)

                # 3. MyMemory independent per-item fallback
                rem2 = [x for x in chunk if x[0] not in results]
                for raw_src, masked, toks in rem2:
                    tr = await _i18n_single_mymemory(session, raw_src, masked, toks, target_lang, headers)
                    if tr:
                        results[raw_src] = tr

        await asyncio.gather(*(_process_chunk(ch) for ch in chunks))
    return results


async def _api_i18n_translate(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"status": "error", "message": "Invalid JSON"}, status=400)

    lang = str(data.get("lang") or "en").strip()
    if lang not in _I18N_SUPPORTED_LANGS:
        return web.json_response({"status": "error", "message": "Unsupported language"}, status=400)

    raw_texts = data.get("texts")
    if not isinstance(raw_texts, list):
        return web.json_response({"status": "error", "message": "texts must be a list"}, status=400)

    unique_texts = []
    seen = set()
    for t in raw_texts[:120]:
        if isinstance(t, str):
            s = t.strip()
            if s and len(s) <= 260 and s not in seen:
                seen.add(s)
                unique_texts.append(s)

    if lang == "en" or not unique_texts:
        return web.json_response({"status": "success", "lang": lang, "translations": {t: t for t in unique_texts}})

    lang_map = _I18N_MEM_CACHE.get(lang)
    if lang_map is None:
        doc = None
        try:
            doc = await db.db.i18n_cache.find_one({"_id": lang})
        except Exception:
            doc = None
        lang_map = dict(doc.get("map") or {}) if isinstance(doc, dict) else {}
        if len(_I18N_MEM_CACHE) >= 10:
            _I18N_MEM_CACHE.pop(next(iter(_I18N_MEM_CACHE)), None)
        _I18N_MEM_CACHE[lang] = lang_map

    translations = {}
    missing = []
    for t in unique_texts:
        h = _i18n_key(t)
        cached = lang_map.get(h)
        if cached:
            translations[t] = cached
        else:
            missing.append(t)

    if missing:
        ip = (request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For", "").split(",")[0] or request.remote or "local").strip()
        now_m = time.monotonic()
        hits = [ts for ts in _I18N_IP_HITS.get(ip, []) if now_m - ts < 60.0]
        if len(hits) >= 45:
            for t in missing:
                translations[t] = t
            return web.json_response({"status": "success", "lang": lang, "translations": translations, "throttled": True})
        hits.append(now_m)
        _I18N_IP_HITS[ip] = hits

        fresh = await _i18n_translate_batch(missing, lang)
        db_updates = {}
        for src in missing:
            dst = fresh.get(src)
            if dst:
                translations[src] = dst
                h = _i18n_key(src)
                lang_map[h] = dst
                db_updates[f"map.{h}"] = dst
            else:
                translations[src] = src
        if db_updates:
            try:
                await db.db.i18n_cache.update_one(
                    {"_id": lang},
                    {"$set": db_updates},
                    upsert=True,
                )
            except Exception as exc:
                logger.warning(f"[i18n] MongoDB cache write skipped for {lang}: {exc}")

    return web.json_response({"status": "success", "lang": lang, "translations": translations})

async def _sw_handler(request):
    sw_code = "self.addEventListener('fetch', function(e) {});"
    return web.Response(text=sw_code, content_type='application/javascript')

async def _api_topics_handler(request):
    uid = int(request.query.get("user_id", 0))
    chat_id = request.query.get("chat_id", "")
    try: chat_id = int(chat_id)
    except: pass
    
    session_str = await db.get_session(uid)
    if not session_str:
        return web.json_response({"status": "error", "message": "Not connected to Telegram."})

    uclient = USER_CLIENTS.get(uid)

    # 🟢 DYNAMIC WAKE-UP
    if not uclient or not uclient.is_connected:
        try:
            api_id = await db.get_api_id(uid) or API_ID
            api_hash = await db.get_api_hash(uid) or API_HASH
            uclient = Client(
                f"User_{uid}",
                session_string=session_str,
                api_id=api_id,
                api_hash=api_hash,
                in_memory=True,
                workers=6,
                ipv6=False,
                **get_tg_client_meta(),
            )
            uclient.add_handler(MessageHandler(user_watcher_handler, is_watched_chat))
            await uclient.start()
            USER_CLIENTS[uid] = uclient
        except Exception as e:
            return web.json_response({"status": "error", "message": f"Session invalid: {e}"})
    
    topics = []
    try:
        async def fetch_tg_topics():
            try:
                count = 0
                # 🟢 SPEED FIX: Lowered limit to 250 and batched the sleeps!
                async for topic in uclient.get_forum_topics(chat_id, limit=250):
                    topics.append({"id": topic.id, "title": topic.title})
                    count += 1
                    # 🟢 CRITICAL: Yield only every 25 topics to eliminate artificial lag!
                    if count % 25 == 0:
                        await asyncio.sleep(0.01)
            except Exception as e:
                # Graceful handling of Pyrogram pagination bug
                if "'NoneType'" not in str(e):
                    logger.warning(f"Topic pagination interrupted: {e}")
            
        try:
            await asyncio.wait_for(fetch_tg_topics(), timeout=25.0)
        except asyncio.TimeoutError:
            logger.warning(f"Topics endpoint timed out. Returning {len(topics)} topics found so far.")
        except Exception as e:
            logger.warning(f"Topics endpoint exception: {repr(e)}")
                
    except Exception as e:
        logger.warning(f"Topics endpoint error: {repr(e)}")

    return web.json_response({"status": "success", "topics": topics})

# 🟢 NEW: Deep Chat Details & MetaData Fetcher
import traceback

async def _api_chat_details_handler(request):
    uid = request["authenticated_user_id"]
    raw_chat_string = request.query.get("chat_id", "").strip()
    
    if not raw_chat_string:
        return web.json_response({"status": "error", "message": "Missing required chat_id parameter."})
        
    try: 
        chat_id = int(raw_chat_string)
    except ValueError: 
        chat_id = raw_chat_string if raw_chat_string.startswith("@") else f"@{raw_chat_string}"

    session_str = await db.get_session(uid)
    if not session_str:
        return web.json_response({"status": "error", "message": "Not logged in."})

    uclient = USER_CLIENTS.get(uid)
    
    # Wake up routine to prevent locks
    if not uclient or not uclient.is_connected:
        try:
            api_id = await db.get_api_id(uid) or API_ID
            api_hash = await db.get_api_hash(uid) or API_HASH
            uclient = Client(f"User_{uid}", session_string=session_str, api_id=api_id, api_hash=api_hash, in_memory=True, workers=6, ipv6=False, **get_tg_client_meta())
            uclient.add_handler(MessageHandler(user_watcher_handler, is_watched_chat))
            await uclient.start()
            USER_CLIENTS[uid] = uclient
        except Exception as e:
            logger.error(f"[CHAT DETAILS] Client connection failed: {e}")
            return web.json_response({"status": "error", "message": f"Session invalid: {e}"})

    try:
        # 🟢 FIX 1: Safely resolve ALL chat types (Users, Bots, Channels, Groups)
        try:
            chat = await asyncio.wait_for(uclient.get_chat(chat_id), timeout=12.0)
        except PeerIdInvalid:
            try:
                resolved_peer = await asyncio.wait_for(uclient.resolve_peer(chat_id), timeout=8.0)
                chat = await asyncio.wait_for(uclient.get_chat(resolved_peer), timeout=12.0)
            except Exception as inner_e:
                raise Exception(f"Fatal resolution failure. ({inner_e})")
        
        is_forum = getattr(chat, "is_forum", False)
        is_supergroup = getattr(chat, "type", None) == enums.ChatType.SUPERGROUP
        topics = []
        
        # 🟢 SPEED FIX 1: Wrap message count in its own async function
        async def fetch_msg_count():
            try:
                return await asyncio.wait_for(uclient.get_chat_history_count(chat_id), timeout=3.0)
            except Exception:
                return "Unknown"
                
        # 🟢 SPEED FIX 2: Optimize the Topic Fetcher
        async def fetch_forum_topology():
            if not (is_forum and is_supergroup):
                return
            try:
                count = 0
                # Lowered limit to 250 for instant UI preview
                async for t in uclient.get_forum_topics(chat_id, limit=250):
                    top_msg_data = getattr(t, "top_message", "?")
                    topics.append({
                        "id": t.id,
                        "title": t.title,
                        "top_msg": str(getattr(top_msg_data, "id", top_msg_data))
                    })
                    count += 1
                    # 🟢 CRITICAL: Yield every 25 topics so the 250-item loop doesn't freeze the server
                    if count % 25 == 0:
                        await asyncio.sleep(0.01) 
            except Exception as inner_e:
                if "'NoneType'" not in str(inner_e):
                    logger.warning(f"[CHAT DETAILS] Topic pagination interrupted: {inner_e}")

        # 🟢 SPEED FIX 3: Run both network requests at the EXACT SAME TIME!
        total_msgs_result, _ = await asyncio.gather(
            fetch_msg_count(),
            asyncio.wait_for(fetch_forum_topology(), timeout=5.0) if (is_forum and is_supergroup) else asyncio.sleep(0)
        )
        
        total_msgs = total_msgs_result

        return web.json_response({
            "status": "success",
            "id": str(chat.id),
            "title": chat.title or getattr(chat, "first_name", "Unknown"),
            "type": str(getattr(chat, "type", "Unknown")).replace("ChatType.", "").upper(),
            "members": getattr(chat, "members_count", 0),
            "total_messages": total_msgs,
            "description": getattr(chat, "description", getattr(chat, "bio", "")),
            "is_forum": is_forum,
            "topics": topics
        })
    except Exception as e:
        import traceback
        err_trace = traceback.format_exc()
        logger.error(f"[CHAT DETAILS ERROR] Traceback:\n{err_trace}")
        return web.json_response({"status": "error", "message": f"API Error: {str(e)}"})

async def _api_mediainfo_web_handler(request):
    data = await request.json()
    uid = int(data.get("user_id", 0))
    url = data.get("link", "")
    if not url: return web.json_response({"status": "error", "message": "No link provided"})
    
    file_path = Path(os.getcwd()) / f"web_mi_{uid}_{int(time.time())}.dat"
    file_name_display = "Unknown_File"
    file_size_display = 0
    
    try:
        # 🟢 FIX: Prioritize Telegram links FIRST so they don't get trapped by the HTTP downloader
        if "t.me" in url or "telegram.me" in url:
            parsed = _parse_source_link(url)
            chat_id = parsed.get("chat_id")
            msg_id = parsed.get("msg_id")
            
            # 🟢 DYNAMIC WAKE-UP: Automatically reconnect session if it fell asleep
            uclient = USER_CLIENTS.get(uid)
            if not uclient or not uclient.is_connected:
                session_str = await db.get_session(uid)
                if not session_str:
                    return web.json_response({"status": "error", "message": "Telegram session not active. Connect in Settings."})
                try:
                    api_id = await db.get_api_id(uid) or API_ID
                    api_hash = await db.get_api_hash(uid) or API_HASH
                    uclient = Client(f"User_{uid}", session_string=session_str, api_id=api_id, api_hash=api_hash, in_memory=True, workers=6, ipv6=False, **get_tg_client_meta())
                    uclient.add_handler(MessageHandler(user_watcher_handler, is_watched_chat))
                    await uclient.start()
                    USER_CLIENTS[uid] = uclient
                except Exception as e:
                    return web.json_response({"status": "error", "message": f"Session invalid: {e}"})
                
            try:
                msg = await uclient.get_messages(chat_id, msg_id)
            except Exception as e:
                return web.json_response({"status": "error", "message": f"Failed to fetch message: {e}"})
                
            if not msg or msg.empty: return web.json_response({"status": "error", "message": "Message not found or inaccessible"})
            
            media_obj = msg.document or msg.video or msg.audio or msg.photo
            if not media_obj: return web.json_response({"status": "error", "message": "No media found in the provided link"})
            
            file_name_display = getattr(media_obj, 'file_name', 'Telegram_Media')
            file_size_display = getattr(media_obj, 'file_size', 0)
            
            await partial_download_tg(uclient, msg, file_path, limit_mb=15)

        elif url.startswith("http"):
            file_size_display, detected_name = await partial_download_http(url, file_path, limit_mb=15)
            file_name_display = detected_name
        else:
            return web.json_response({"status": "error", "message": "Invalid link format"})
            
        real_ext = Path(file_name_display).suffix
        if real_ext:
            new_path = file_path.with_suffix(real_ext)
            file_path.rename(new_path)
            file_path = new_path
            
        cmd = ["mediainfo", str(file_path)]
        process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, _ = await process.communicate()
        raw_output = stdout.decode('utf-8', errors='ignore').strip()
        
        if not raw_output:
            return web.json_response({"status": "error", "message": "Could not read media metadata. File might be empty or invalid."})
            
        raw_output = raw_output.replace(str(file_path), file_name_display).replace(str(file_path.absolute()), file_name_display)
        html_formatted = f"<div style='color:var(--accent); font-weight:bold; font-size:15px;'>📌 {html.escape(file_name_display)}</div><br>" + parseinfo(raw_output, file_size_display)
        
        return web.json_response({"status": "success", "html": html_formatted})
        
    except Exception as e:
        # 🟢 FIX: Force empty string errors to print their raw representation so the popup is never blank
        err_msg = str(e) if str(e).strip() else repr(e)
        return web.json_response({"status": "error", "message": f"Processing error: {err_msg}"})
    finally:
        if 'file_path' in locals() and file_path.exists():
            try: os.remove(file_path)
            except: pass

async def _api_spectrogram_web_handler(request):
    data = await request.json()
    uid = int(data.get("user_id", 0))
    url = data.get("link", "")
    if not url: return web.json_response({"status": "error", "message": "No link provided"})
    
    temp_dir = Path(f"./temp_sox_web_{uid}_{int(time.time())}")
    temp_dir.mkdir(parents=True, exist_ok=True)
    
    original_file = temp_dir / "audio_input.dat"
    wav_file = temp_dir / "converted.wav"
    output_img = temp_dir / "spectrogram.png"
    
    try:
        # 1. DOWNLOAD FULL FILE
        if "t.me" in url or "telegram.me" in url:
            parsed = _parse_source_link(url)
            chat_id = parsed.get("chat_id")
            msg_id = parsed.get("msg_id")
            
            uclient = USER_CLIENTS.get(uid)
            if not uclient or not uclient.is_connected:
                return web.json_response({"status": "error", "message": "Telegram session not active. Connect in Settings."})
                
            msg = await uclient.get_messages(chat_id, msg_id)
            if msg.empty: return web.json_response({"status": "error", "message": "Message not found or inaccessible"})
            await hyper_download_media(uclient, msg, file_name=str(original_file), user_id=uid)
        elif url.startswith("http"):
            await full_download_http(url, original_file)
        else:
            return web.json_response({"status": "error", "message": "Invalid link format"})

        # 2. FFMPEG
        ffmpeg_cmd = ["ffmpeg", "-i", str(original_file), "-vn", "-ac", "2", "-c:a", "pcm_f32le", str(wav_file), "-y"]
        process = await asyncio.create_subprocess_exec(*ffmpeg_cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        await process.wait()
        
        if not wav_file.exists(): return web.json_response({"status": "error", "message": "Audio Extraction Failed."})

        # 3. DSP & SOX
        stats = await asyncio.to_thread(generate_audio_stats_dsp, str(wav_file), str(original_file), "Web Audio")
        if not stats: return web.json_response({"status": "error", "message": "DSP Processing Failed."})

        sox_cmd = ["sox", str(wav_file), "-n", "spectrogram", "-o", str(output_img), "-x", "1000", "-Y", "800", "-c", "Audio", "-t", " "]
        process_sox = await asyncio.create_subprocess_exec(*sox_cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        await process_sox.communicate()

        if not output_img.exists(): return web.json_response({"status": "error", "message": "SoX Generation Failed."})

        # 4. CONVERT TO BASE64 & HTML
        with open(output_img, "rb") as img_f:
            img_b64 = base64.b64encode(img_f.read()).decode('utf-8')

        m = stats['mastering']
        mastering_html = ""
        if m:
            mastering_html = (
                f"<br><span style='color:var(--accent);'><b>— MASTERING ANALYSIS —</b></span><br>"
                f"🎚 <b>Dynamic Range:</b> DR {m['dr']}<br>"
                f"🔊 <b>Loudness:</b> {m['lufs']:.1f} LUFS<br>"
                f"📈 <b>Peak / RMS:</b> {m['peak']:.2f} dBFS / {m['rms']:.2f} dB<br>"
                f"🏷 <b>Score:</b> {m['grade']}"
            )

        html_stats = (
            f"<span style='color:#10b981;'><b>{stats['auth_badge']}</b></span><br>"
            f"<i>{stats['auth_desc']}</i><br><br>"
            f"📀 <b>Format:</b> {stats['format']} • {stats['channel_str']} • {stats['bit_depth']}-bit • {stats['sample_rate']/1000} kHz<br>"
            f"📈 <b>Cutoff:</b> {stats['cutoff']} kHz<br>"
            f"🧱 <b>Cliff Drop:</b> {stats['cliff_drop']:.1f} dB"
            f"{mastering_html}"
        )

        return web.json_response({"status": "success", "image": img_b64, "html": html_stats})

    except Exception as e:
        return web.json_response({"status": "error", "message": f"Processing error: {e}"})
    finally:
        import shutil
        try: shutil.rmtree(str(temp_dir), ignore_errors=True)
        except: pass

# ==============================================================================
from collections import defaultdict

USER_STREAM_BOTS = defaultdict(list)
USER_MUSIC_BOTS = defaultdict(list)
USER_TASK_BOTS = defaultdict(list)
_MUSIC_KEEPALIVE_TASKS = {}
_DC_PREWARM_TASKS = {}
_DC_HEAL_LAST_TRY = {}
_WORKER_INIT_LOCK = asyncio.Lock()
_DC_PREWARM_COMMON_DCS = (1, 2, 3, 4, 5)
_DC_HEAL_COOLDOWN_SEC = 180.0
_DC_KEEPALIVE_INTERVAL_SEC = 90.0
_HOT_DC_TTL_SEC = 3600.0  # Keep ad-hoc Media Theater DCs live for 60 min after last play

# Per-pool auto-detected DCs:
#   _DC_CATALOG_CACHE[pool] = {"count": int, "dcs": set[int]}
#   _HOT_DCS[pool]          = {dc_id: last_used_monotonic}
_DC_CATALOG_CACHE = {
    "stream": {"count": -1, "dcs": set()},
    "music": {"count": -1, "dcs": set()},
}
_HOT_DCS = {
    "stream": {},
    "music": {},
}
_THEATER_PROBE_CACHE = {}  # (chat_id, msg_id) -> (dc_id, monotonic_ts)


def _is_media_session_alive(sess) -> bool:
    if sess is None:
        return False
    if isinstance(sess, (list, tuple, set)):
        return any(_is_media_session_alive(s) for s in sess)
    if not getattr(sess, "auth_key", None):
        return False
    is_started = getattr(sess, "is_started", None)
    if hasattr(is_started, "is_set") and not is_started.is_set():
        return False
    is_conn = getattr(sess, "is_connected", None)
    if isinstance(is_conn, bool) and not is_conn:
        return False
    if hasattr(sess, "connection") and sess.connection is None:
        return False
    return True


async def _safe_stop_session(sess):
    if sess is None:
        return
    if isinstance(sess, (list, tuple, set)):
        for s in list(sess):
            await _safe_stop_session(s)
        return
    try:
        await asyncio.wait_for(sess.stop(), timeout=3.0)
    except Exception:
        pass

def mark_hot_dc(pool: str, dc_id: int, uid: int = 0):
    """Marks a DC as actively used (e.g. Media Theater / CF resolve) and warms it on that pool if cold."""
    try:
        dc = int(dc_id)
    except (TypeError, ValueError):
        return
    if dc < 1 or dc > 5:
        return
    pool = "music" if pool == "music" else "stream"
    bucket = _HOT_DCS[pool]
    now_m = time.monotonic()
    was_hot = (now_m - bucket.get(dc, 0.0)) < _HOT_DC_TTL_SEC
    bucket[dc] = now_m
    if not was_hot:
        logger.info(f"[DCAuto] Hot DC {dc} registered for '{pool}' pool (TTL={int(_HOT_DC_TTL_SEC // 60)}m)")

    # Background-warm this DC across the pool if any bot doesn't have it live yet
    pool_map = USER_MUSIC_BOTS if pool == "music" else USER_STREAM_BOTS
    targets = list(pool_map.get(uid, [])) if uid else [b for bots in pool_map.values() for b in bots]
    cold_bots = [
        b for b in targets
        if getattr(b, "is_connected", False)
        and not _is_media_session_alive((getattr(b, "media_sessions", None) or {}).get(dc))
    ]
    if cold_bots:
        async def _warm_hot():
            sem = asyncio.Semaphore(2)
            async def _one(bot):
                async with sem:
                    await prewarm_client_dcs(bot, dcs=(dc,), per_dc_timeout=15.0, max_dc_attempts=2, quiet=True)
            await asyncio.gather(*(_one(b) for b in cold_bots), return_exceptions=True)
        try:
            asyncio.create_task(_warm_hot())
        except RuntimeError:
            pass


builtins.mark_hot_dc = mark_hot_dc


async def _touch_theater_dc(uid: int, request):
    """Non-blocking helper for Media Theater: detects the Telegram DC of a played link and marks it hot."""
    try:
        chat_id = None
        msg_id = None
        link = (request.query.get("link") or "").strip()
        if link and "_is_tg_link" in globals() and _is_tg_link(link):
            parsed = _parse_source_link(link)
            chat_id = parsed.get("chat_id")
            msg_id = parsed.get("msg_id")
        else:
            raw_cid = (request.query.get("chat_id") or "").strip()
            raw_mid = (request.query.get("msg_id") or "").strip()
            if raw_cid and raw_mid.isdigit():
                chat_id = int(raw_cid) if raw_cid.lstrip("-").isdigit() else raw_cid
                msg_id = int(raw_mid)
        if not chat_id or not msg_id:
            return

        cache_key = (str(chat_id), int(msg_id))
        now_m = time.monotonic()
        cached = _THEATER_PROBE_CACHE.get(cache_key)
        if cached and (now_m - cached[1]) < 300.0:
            if cached[0]:
                mark_hot_dc("stream", cached[0], uid=uid)
            return

        # Mark in-progress so parallel byte-range requests don't stampede Telegram
        _THEATER_PROBE_CACHE[cache_key] = (0, now_m)
        if len(_THEATER_PROBE_CACHE) > 200:
            _THEATER_PROBE_CACHE.pop(next(iter(_THEATER_PROBE_CACHE)), None)

        from pyrogram.file_id import FileId

        candidates = list(USER_STREAM_BOTS.get(uid, []))
        if "app" in globals() and app is not None:
            candidates.append(app)
        uclient = USER_CLIENTS.get(uid)
        if uclient is not None:
            candidates.append(uclient)

        for c in candidates:
            if not getattr(c, "is_connected", False):
                continue
            try:
                if "get_client_msg" in globals():
                    msg = await asyncio.wait_for(get_client_msg(c, chat_id, int(msg_id)), timeout=8.0)
                else:
                    msg = await asyncio.wait_for(c.get_messages(chat_id, int(msg_id)), timeout=8.0)
                media = getattr(msg, "document", None) or getattr(msg, "video", None) or getattr(msg, "audio", None)
                fid = getattr(media, "file_id", None) if media else None
                if fid:
                    dc = int(FileId.decode(fid).dc_id)
                    _THEATER_PROBE_CACHE[cache_key] = (dc, time.monotonic())
                    mark_hot_dc("stream", dc, uid=uid)
                    return
            except Exception:
                continue
    except Exception:
        pass


def _extract_item_dc(item, decode_fn):
    """Returns int dc_id (1..5) directly from a catalog item if stored, else None."""
    if not isinstance(item, dict):
        return None
    for key in ("dc_id", "dc"):
        val = item.get(key)
        if isinstance(val, int) and 1 <= val <= 5:
            return val
    fid = item.get("file_id") or item.get("fileId")
    if isinstance(fid, str) and fid:
        try:
            dc = int(decode_fn(fid).dc_id)
            if 1 <= dc <= 5:
                return dc
        except Exception:
            pass
    parts = item.get("parts")
    if isinstance(parts, list):
        for p in parts:
            if isinstance(p, dict):
                dc = _extract_item_dc(p, decode_fn)
                if dc:
                    return dc
    return None


def _extract_item_ref(item):
    """Returns (chat_id, msg_id) from a catalog item if present, else (None, None)."""
    if not isinstance(item, dict):
        return None, None
    cid = item.get("chat_id") or item.get("chatId") or item.get("source_chat_id") or item.get("channel_id")
    mid = item.get("msg_id") or item.get("msgId") or item.get("message_id") or item.get("messageId")
    if not mid and isinstance(item.get("parts"), list) and item["parts"]:
        p0 = item["parts"][0]
        if isinstance(p0, dict):
            mid = p0.get("msg_id") or p0.get("message_id")
            cid = cid or p0.get("chat_id")
    try:
        if cid is not None and mid is not None:
            return int(cid), int(mid)
    except (TypeError, ValueError):
        pass
    return None, None


async def _refresh_catalog_dcs(pool: str, clients: list, uid: int) -> bool:
    """Auto-detects which Telegram DCs a library (VideoAddon / MusicAddon) actually uses. Returns True if updated."""
    state_name = "VIDEO_STATE" if pool == "stream" else "MUSIC_STATE"
    st_proxy = globals().get(state_name)
    st_dict = st_proxy._stores.get(int(uid), {}) if hasattr(st_proxy, "_stores") else (st_proxy or {})
    if not st_dict.get("ready"):
        return False
    if "sqlite_cache" not in globals():
        return False
    cache = _DC_CATALOG_CACHE[pool]
    st = sqlite_cache.get(uid)
    if pool == "music":
        cur_len = st.count_music()[0]
        if not cur_len or (cache["count"] == cur_len and cache["dcs"]):
            return False
        sample_items = await asyncio.to_thread(st.sample_music_tracks, 25)
    else:
        cur_len = st.count_video()[0]
        if not cur_len or (cache["count"] == cur_len and cache["dcs"]):
            return False
        sample_items = await asyncio.to_thread(st.sample_video_items, 25)

    from pyrogram.file_id import FileId

    found_dcs = set()
    chat_mids = defaultdict(list)

    for idx, item in enumerate(sample_items):
        if idx and idx % 10000 == 0:
            await asyncio.sleep(0)
        dc = _extract_item_dc(item, FileId.decode)
        if dc:
            found_dcs.add(dc)
        else:
            cid, mid = _extract_item_ref(item)
            if cid and mid:
                chat_mids[cid].append(mid)

    # If catalog only stores chat_id + msg_id (no dc_id/file_id), sample up to 5 evenly-spaced items per chat
    if chat_mids:
        probe_clients = [c for c in clients if getattr(c, "is_connected", False)]
        if "app" in globals() and getattr(app, "is_connected", False):
            probe_clients.append(app)
        uc = USER_CLIENTS.get(uid)
        if uc is not None and getattr(uc, "is_connected", False):
            probe_clients.append(uc)

        samples = []
        for cid, mids in list(chat_mids.items())[:8]:
            mids.sort()
            n = len(mids)
            if n <= 5:
                picked = mids
            else:
                picked = [mids[0], mids[n // 4], mids[n // 2], mids[(3 * n) // 4], mids[-1]]
            for m in dict.fromkeys(picked):
                samples.append((cid, m))
                if len(samples) >= 20:
                    break

        for cid, mid in samples:
            for c in probe_clients:
                try:
                    if "get_client_msg" in globals():
                        msg = await asyncio.wait_for(get_client_msg(c, cid, mid), timeout=8.0)
                    else:
                        msg = await asyncio.wait_for(c.get_messages(cid, mid), timeout=8.0)
                    media = getattr(msg, "document", None) or getattr(msg, "video", None) or getattr(msg, "audio", None)
                    fid = getattr(media, "file_id", None) if media else None
                    if fid:
                        dc = int(FileId.decode(fid).dc_id)
                        if 1 <= dc <= 5:
                            found_dcs.add(dc)
                        break
                except Exception:
                    continue

    changed = found_dcs != cache["dcs"]
    cache["count"] = cur_len
    if found_dcs:
        cache["dcs"] = found_dcs
        if changed:
            logger.info(f"[DCAuto] {pool} pool detected active DCs={sorted(found_dcs)} (from {cur_len} catalog items)")
    return changed


def _get_active_dcs_for_bot(pool: str, home_dc: int, now_m: float) -> tuple:
    """Returns sorted active DCs for a bot: home DC + catalog DCs + unexpired hot DCs."""
    dcs = set()
    if 1 <= int(home_dc or 0) <= 5:
        dcs.add(int(home_dc))
    dcs.update(_DC_CATALOG_CACHE.get(pool, {}).get("dcs", ()))

    hot_bucket = _HOT_DCS.get(pool, {})
    for dc_id, ts in list(hot_bucket.items()):
        if (now_m - ts) < _HOT_DC_TTL_SEC:
            dcs.add(int(dc_id))
        else:
            hot_bucket.pop(dc_id, None)
    return tuple(sorted(dcs))


async def _ping_client_media_sessions(client, active_dcs=None):
    """Pings only active DCs on this bot and cleanly closes any expired idle sessions."""
    media_sessions = getattr(client, "media_sessions", None)
    if not isinstance(media_sessions, dict) or not media_sessions:
        return
    active_set = set(active_dcs) if active_dcs is not None else None

    async def _handle_one(dc_id: int, sess):
        # Leave wzgram-managed session pools alone (wzgram manages their idle timeout internally)
        if isinstance(sess, (list, tuple, set)):
            return
        # Evict expired hot DCs that are no longer needed
        if active_set is not None and dc_id not in active_set:
            if media_sessions.get(dc_id) is sess:
                media_sessions.pop(dc_id, None)
                await _safe_stop_session(sess)
            return

        if not _is_media_session_alive(sess):
            return
        rpc_fn = getattr(sess, "invoke", None) or getattr(sess, "send", None)
        if rpc_fn is None:
            return
        try:
            ping_id = (int(time.time() * 1000) ^ (dc_id << 20)) & 0x7FFFFFFFFFFFFFFF
            await asyncio.wait_for(rpc_fn(raw.functions.Ping(ping_id=ping_id)), timeout=8.0)
        except asyncio.CancelledError:
            raise
        except Exception:
            if media_sessions.get(dc_id) is sess:
                media_sessions.pop(dc_id, None)
                await _safe_stop_session(sess)

    await asyncio.gather(
        *(_handle_one(dc_id, sess) for dc_id, sess in list(media_sessions.items())),
        return_exceptions=True,
    )


async def _music_bot_keepalive_loop(uid: int):
    """Auto-discovers active Stream/Music DCs, pings only live DCs every 90s, and heals dropped active DCs."""
    started_m = time.monotonic()
    last_ping_m = started_m
    dc_map = globals().get("_TG_CLIENT_DC_MAP")

    while True:
        # Poll faster (15s) during first 3 min until VideoAddon & MusicAddon finish loading from MongoDB
        catalogs_pending = (
            (not _DC_CATALOG_CACHE["stream"]["dcs"] or not _DC_CATALOG_CACHE["music"]["dcs"])
            and (time.monotonic() - started_m) < 180.0
        )
        await asyncio.sleep(15.0 if catalogs_pending else _DC_KEEPALIVE_INTERVAL_SEC)

        stream_bots = [c for c in list(USER_STREAM_BOTS.get(uid, [])) if c is not None]
        music_bots = [c for c in list(USER_MUSIC_BOTS.get(uid, [])) if c is not None]
        if not stream_bots and not music_bots:
            continue

        # Skip while initial boot home-DC prewarm is still running
        pw_task = _DC_PREWARM_TASKS.get(uid)
        if pw_task is not None and not pw_task.done():
            continue

        # Auto-discover DCs whenever VideoAddon or MusicAddon finishes loading / rescanning
        stream_updated = await _refresh_catalog_dcs("stream", stream_bots, uid)
        music_updated = await _refresh_catalog_dcs("music", music_bots, uid)

        now_m = time.monotonic()
        do_ping = (now_m - last_ping_m) >= _DC_KEEPALIVE_INTERVAL_SEC
        if do_ping:
            last_ping_m = now_m

        # Only run work on a ping tick or immediately after a catalog discovers new DCs
        if not do_ping and not stream_updated and not music_updated:
            continue

        inflight_map = globals().get("_TG_BOT_INFLIGHT")
        wz_active_map = globals().get("_TG_WZ_ACTIVE")
        pool_entries = [(c, "stream") for c in stream_bots] + [(c, "music") for c in music_bots]
        for c, pool in pool_entries:
            try:
                cid = id(c)
                if isinstance(inflight_map, dict) and inflight_map.get(cid, 0) > 0:
                    continue
                if isinstance(wz_active_map, dict) and wz_active_map.get(cid, 0) > 0:
                    continue

                if not getattr(c, "is_connected", False):
                    await asyncio.wait_for(c.connect(), timeout=15.0)

                dc_lock = getattr(c, "__dict__", {}).get("_dc_prewarm_lock")
                if dc_lock is not None and dc_lock.locked():
                    continue

                home_dc = dc_map.get(cid) if isinstance(dc_map, dict) else None
                if not home_dc:
                    try:
                        home_dc = int(await asyncio.wait_for(c.storage.dc_id(), timeout=5.0))
                        if isinstance(dc_map, dict):
                            dc_map[cid] = home_dc
                    except Exception:
                        home_dc = 0

                active_dcs = _get_active_dcs_for_bot(pool, home_dc, now_m)

                if do_ping:
                    await _ping_client_media_sessions(c, active_dcs=active_dcs)

                media_sessions = getattr(c, "media_sessions", None)
                if not isinstance(media_sessions, dict):
                    continue

                force_new = (pool == "stream" and stream_updated) or (pool == "music" and music_updated)
                tried_map = _DC_HEAL_LAST_TRY.setdefault(cid, {})
                missing_dcs = [
                    dc for dc in active_dcs
                    if not _is_media_session_alive(media_sessions.get(dc))
                    and (force_new or (now_m - tried_map.get(dc, 0.0)) >= _DC_HEAL_COOLDOWN_SEC)
                ]
                if missing_dcs:
                    for dc in missing_dcs:
                        tried_map[dc] = now_m
                    await prewarm_client_dcs(
                        c,
                        dcs=tuple(missing_dcs),
                        per_dc_timeout=15.0,
                        max_dc_attempts=2 if force_new else 1,
                        quiet=not force_new,
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                pass

async def prewarm_client_dcs(
    client,
    dcs=_DC_PREWARM_COMMON_DCS,
    per_dc_timeout: float = 20.0,
    max_dc_attempts: int = 3,
    quiet: bool = False,
):
    """Prewarms media sessions for common Telegram DCs on a single bot without leaking sockets."""
    if client is None or not getattr(client, "is_connected", False):
        return
    media_sessions = getattr(client, "media_sessions", None)
    if not isinstance(media_sessions, dict):
        media_sessions = {}
        try:
            client.media_sessions = media_sessions
        except Exception:
            return

    try:
        from pyrogram.errors import AuthBytesInvalid
        from pyrogram.session import Auth, Session

        test_mode = await asyncio.wait_for(client.storage.test_mode(), timeout=10.0)
        current_dc = int(await asyncio.wait_for(client.storage.dc_id(), timeout=10.0))
    except Exception as exc:
        logger.warning(f"[DCPrewarm] Skip {getattr(client, 'name', 'client')}: {exc}")
        return

    lock_map = getattr(client, "__dict__", None)
    dc_lock = lock_map.setdefault("_dc_prewarm_lock", asyncio.Lock()) if isinstance(lock_map, dict) else None
    ms_lock = getattr(client, "media_sessions_lock", None)

    async def _commit_session(dc_id: int, sess) -> bool:
        if not getattr(client, "is_connected", False):
            return False
        if ms_lock is not None:
            async with ms_lock:
                existing = media_sessions.get(dc_id)
                if _is_media_session_alive(existing):
                    return False
                stale = existing
                media_sessions[dc_id] = sess
        else:
            existing = media_sessions.get(dc_id)
            if _is_media_session_alive(existing):
                return False
            stale = existing
            media_sessions[dc_id] = sess
        if stale is not None and stale is not sess:
            await _safe_stop_session(stale)
        return True

    async def _warm_one(dc_id: int) -> bool:
        dc_id = int(dc_id)
        if not getattr(client, "is_connected", False):
            return False
        if _is_media_session_alive(media_sessions.get(dc_id)):
            return False

        last_err = "unknown error"
        for attempt in range(1, max_dc_attempts + 1):
            if not getattr(client, "is_connected", False):
                return False
            if _is_media_session_alive(media_sessions.get(dc_id)):
                return False

            session = None
            committed = False
            try:
                if dc_id == current_dc:
                    auth_key = await asyncio.wait_for(client.storage.auth_key(), timeout=per_dc_timeout)
                else:
                    auth_key = await asyncio.wait_for(Auth(client, dc_id, test_mode).create(), timeout=per_dc_timeout)

                session = Session(client, dc_id, auth_key, test_mode, is_media=True)
                session.no_updates = True
                session.timeout = 30
                session.sleep_threshold = 0
                await asyncio.wait_for(session.start(), timeout=per_dc_timeout)

                imported = dc_id == current_dc
                if not imported:
                    rpc_fn = getattr(session, "invoke", None) or session.send
                    for _ in range(6):
                        try:
                            exported = await asyncio.wait_for(
                                client.invoke(raw.functions.auth.ExportAuthorization(dc_id=dc_id)),
                                timeout=12.0,
                            )
                            await asyncio.wait_for(
                                rpc_fn(raw.functions.auth.ImportAuthorization(id=exported.id, bytes=exported.bytes)),
                                timeout=12.0,
                            )
                            imported = True
                            break
                        except FloodWait as fw:
                            wait_s = float(getattr(fw, "value", 2) or 2)
                            if wait_s > 15.0:
                                logger.warning(
                                    f"[DCPrewarm] {getattr(client, 'name', 'client')} DC {dc_id}: "
                                    f"FloodWait({int(wait_s)}s) on ImportAuthorization; skipping"
                                )
                                return False
                            await asyncio.sleep(wait_s + 0.5)
                        except AuthBytesInvalid as exc:
                            last_err = repr(exc)
                            await asyncio.sleep(0.5)
                        except (OSError, TimeoutError, asyncio.TimeoutError) as exc:
                            last_err = f"{type(exc).__name__}: {exc}"
                            await asyncio.sleep(1.0)
                        except Exception as exc:
                            last_err = f"{type(exc).__name__}: {exc}"
                            break

                if imported:
                    committed = await _commit_session(dc_id, session)
                    return committed

                if attempt < max_dc_attempts:
                    await asyncio.sleep(min(2.0 * attempt, 6.0))
            except FloodWait as fw:
                wait_s = float(getattr(fw, "value", 3) or 3)
                if wait_s > 20.0:
                    logger.warning(
                        f"[DCPrewarm] {getattr(client, 'name', 'client')} DC {dc_id}: "
                        f"FloodWait({int(wait_s)}s); skipping"
                    )
                    return False
                last_err = f"FloodWait({int(wait_s)}s)"
                await asyncio.sleep(wait_s + 0.5)
            except Exception as exc:
                last_err = f"{type(exc).__name__}: {exc}"
                if attempt < max_dc_attempts:
                    await asyncio.sleep(min(2.0 * attempt, 6.0))
            finally:
                if session is not None and not committed:
                    await _safe_stop_session(session)

        logger.warning(
            f"[DCPrewarm] {getattr(client, 'name', 'client')} DC {dc_id} failed after {max_dc_attempts} tries: {last_err}"
        )
        return False

    warmed_dcs = []

    async def _run():
        target_dcs = [int(d) for d in dcs]
        ordered = ([current_dc] if current_dc in target_dcs else []) + [d for d in target_dcs if d != current_dc]
        for dc_id in ordered:
            if await _warm_one(dc_id):
                warmed_dcs.append(dc_id)
            await asyncio.sleep(0.2)

    if dc_lock is not None:
        async with dc_lock:
            await _run()
    else:
        await _run()

    if warmed_dcs:
        raw_warm_fn = globals().get("_tg_get_media_session")
        if callable(raw_warm_fn):
            async def _warm_raw_probes(_c=client, _dcs=tuple(warmed_dcs)):
                for _dc in _dcs:
                    try:
                        await asyncio.wait_for(raw_warm_fn(_c, _dc), timeout=15.0)
                    except Exception:
                        pass
            asyncio.create_task(_warm_raw_probes())

    if not quiet or warmed_dcs:
        live_dcs = sorted(k for k, s in media_sessions.items() if _is_media_session_alive(s))
        if quiet:
            logger.info(f"[DCHeal] {getattr(client, 'name', 'client')} healed={sorted(warmed_dcs)} media_sessions={live_dcs}")
        else:
            logger.info(f"[DCPrewarm] {getattr(client, 'name', 'client')} media_sessions={live_dcs}")

async def init_worker_bots(user_id=None):
    """Serialized entry point so concurrent token saves cannot race bot teardown/prewarm."""
    async with _WORKER_INIT_LOCK:
        await _init_worker_bots_locked(user_id=user_id)


async def _init_worker_bots_locked(user_id=None):
    """Initializes isolated bot pools concurrently: Stream (Stremio/Theater), Music (constant), and Task."""
    user_ids_to_init = [user_id] if user_id else []
    if not user_id:
        cursor = db.col.find({"$or": [
            {"stream_tokens": {"$exists": True, "$ne": []}},
            {"music_tokens": {"$exists": True, "$ne": []}},
            {"task_tokens": {"$exists": True, "$ne": []}},
            {"bot_tokens": {"$exists": True, "$ne": []}}
        ]})
        async for u in cursor:
            user_ids_to_init.append(u["id"])

    def _forget_bot_state(client_obj):
        cid = id(client_obj)
        for gname in ("_TG_CLIENT_DC_MAP", "_TG_BOT_INFLIGHT", "_TG_WZ_ACTIVE", "_TG_BOT_COOLDOWN", "_DC_HEAL_LAST_TRY"):
            gdict = globals().get(gname)
            if isinstance(gdict, dict):
                gdict.pop(cid, None)

    for uid in user_ids_to_init:
        if not uid or int(uid) <= 0:
            continue
        old_ka = _MUSIC_KEEPALIVE_TASKS.pop(uid, None)
        if old_ka and not old_ka.done():
            old_ka.cancel()
            try:
                await asyncio.wait_for(old_ka, timeout=2.0)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                pass
        old_pw = _DC_PREWARM_TASKS.pop(uid, None)
        if old_pw and not old_pw.done():
            old_pw.cancel()
            try:
                await asyncio.wait_for(old_pw, timeout=4.0)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                pass

        for pool_map in (USER_STREAM_BOTS, USER_MUSIC_BOTS, USER_TASK_BOTS):
            for c in pool_map.get(uid, []):
                _forget_bot_state(c)
                try: await asyncio.wait_for(c.stop(), timeout=3)
                except Exception: pass
            pool_map[uid].clear()

        if "_MUSIC_BOT_CHAT_ACCESS" in globals():
            _MUSIC_BOT_CHAT_ACCESS.clear()
        
        user_doc = await db.col.find_one({"id": uid})
        if not user_doc: continue
        
        stream_tokens = user_doc.get("stream_tokens", [])
        if not stream_tokens and user_doc.get("bot_tokens"):
            stream_tokens = user_doc.get("bot_tokens")
        music_tokens = user_doc.get("music_tokens", [])
        task_tokens = user_doc.get("task_tokens", [])
        
        low_ram = os.environ.get("LOW_RAM_MODE", "").lower() in {"1", "true", "yes"}
        if not low_ram:
            for cg_path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
                try:
                    raw_lim = open(cg_path, "r", encoding="utf-8").read().strip()
                    if raw_lim.isdigit() and 0 < int(raw_lim) <= 1024 * 1024 * 1024:
                        low_ram = True
                        break
                except Exception:
                    pass
        if not low_ram and "_total_ram_gb" in globals() and _total_ram_gb < 1.0:
            low_ram = True

        async def _start_one_bot(kind: str, idx: int, token: str, workers_n: int, sleep_thr: int = 100):
            tok = str(token or "").strip()
            if not tok:
                return idx, None
            extra = get_transmission_kwargs(workers=workers_n, is_bot=True) if kind in ("stream", "music", "task") else {}
            for attempt in range(2):
                bot_client = Client(
                    f"{kind}_bot_{uid}_{idx}",
                    api_id=API_ID,
                    api_hash=API_HASH,
                    bot_token=tok,
                    in_memory=True,
                    workers=workers_n,
                    no_updates=True,
                    sleep_threshold=sleep_thr,
                    ipv6=False,
                    **extra,
                )
                try:
                    await asyncio.wait_for(bot_client.start(), timeout=30.0)
                    dc_str = ""
                    try:
                        dc_val = int(await bot_client.storage.dc_id())
                        dc_map = globals().get("_TG_CLIENT_DC_MAP")
                        if isinstance(dc_map, dict):
                            dc_map[id(bot_client)] = dc_val
                        dc_str = f", DC {dc_val}"
                    except Exception:
                        pass
                    if kind == "stream":
                        logger.info(f"🚀 Stream Bot {idx} active for user {uid} (workers={workers_n}{dc_str})")
                    elif kind == "music":
                        logger.info(f"🎵 Music Bot {idx} active for user {uid} (workers={workers_n}{dc_str})")
                    else:
                        logger.info(f"🚀 Task Bot {idx} active for user {uid} (workers={workers_n}{dc_str})")
                    return idx, bot_client
                except FloodWait as fw:
                    try: await bot_client.stop()
                    except Exception: pass
                    wait_s = int(getattr(fw, "value", 0) or 0)
                    if attempt == 0 and wait_s <= 60:
                        logger.warning(f"⏳ {kind}_bot_{idx} FloodWait {wait_s}s on startup — retrying...")
                        await asyncio.sleep(wait_s + 1)
                        continue
                    logger.warning(f"Failed to load {kind} token {idx} for {uid}: {fw}")
                    return idx, None
                except Exception as e:
                    try: await bot_client.stop()
                    except Exception: pass
                    if attempt == 0 and isinstance(e, (OSError, TimeoutError, asyncio.TimeoutError)):
                        logger.warning(f"⚠️ {kind}_bot_{idx} transient startup error ({e}) — retrying in 3s...")
                        await asyncio.sleep(3.0)
                        continue
                    logger.warning(f"Failed to load {kind} token {idx} for {uid}: {e}")
                    return idx, None
            return idx, None

        # 1. Initialize Stream Bots concurrently (Stremio + Media Theater)
        s_workers = 8
        s_sleep = 5 if len(stream_tokens) > 1 else 20
        if stream_tokens:
            s_res = await asyncio.gather(
                *(_start_one_bot("stream", idx, tok, s_workers, sleep_thr=s_sleep) for idx, tok in enumerate(stream_tokens, start=1))
            )
            for _, bc in sorted(s_res, key=lambda x: x[0]):
                if bc is not None:
                    USER_STREAM_BOTS[uid].append(bc)

        # 2. Initialize Dedicated Music Bots concurrently (full wzgram pool for 2GB Hi-Res/DSD/Atmos)
        m_workers = 8
        m_sleep = 5 if len(music_tokens) > 1 else 20
        if music_tokens:
            m_res = await asyncio.gather(
                *(_start_one_bot("music", idx, tok, m_workers, sleep_thr=m_sleep) for idx, tok in enumerate(music_tokens, start=1))
            )
            for _, bc in sorted(m_res, key=lambda x: x[0]):
                if bc is not None:
                    USER_MUSIC_BOTS[uid].append(bc)

        # 3. Initialize Task Bots concurrently
        t_workers = 8
        if task_tokens:
            t_res = await asyncio.gather(
                *(_start_one_bot("task", idx, tok, t_workers, sleep_thr=100) for idx, tok in enumerate(task_tokens, start=1))
            )
            for _, bc in sorted(t_res, key=lambda x: x[0]):
                if bc is not None:
                    USER_TASK_BOTS[uid].append(bc)

        # Keep both Stream and Music bot sockets alive & auto-heal dropped DCs
        if USER_STREAM_BOTS[uid] or USER_MUSIC_BOTS[uid]:
            _MUSIC_KEEPALIVE_TASKS[uid] = asyncio.create_task(_music_bot_keepalive_loop(uid))

        # Warm only home DC (+ any already-detected catalog/hot DCs) for Stream & Music bots; skip Task bots
        warm_entries = (
            [(c, "stream") for c in USER_STREAM_BOTS[uid]]
            + [(c, "music") for c in USER_MUSIC_BOTS[uid]]
        )
        if warm_entries:
            async def _warm_all_worker_dcs(entries, max_parallel: int):
                sem = asyncio.Semaphore(max_parallel)
                dc_map = globals().get("_TG_CLIENT_DC_MAP")

                async def _bounded(c, pool):
                    async with sem:
                        home_dc = dc_map.get(id(c)) if isinstance(dc_map, dict) else 0
                        if not home_dc:
                            try:
                                home_dc = int(await asyncio.wait_for(c.storage.dc_id(), timeout=5.0))
                            except Exception:
                                home_dc = 0
                        target_dcs = _get_active_dcs_for_bot(pool, home_dc, time.monotonic())
                        if target_dcs:
                            await prewarm_client_dcs(c, dcs=target_dcs)

                await asyncio.gather(*(_bounded(c, pool) for c, pool in entries), return_exceptions=True)

            _DC_PREWARM_TASKS[uid] = asyncio.create_task(
                _warm_all_worker_dcs(warm_entries, max_parallel=2 if low_ram else 3)
            )

async def _collect_user_bots(uid: int, pools=None, include_main: bool = True) -> list:
    """Returns list of (pool_name, index, client, meta_dict) with real bot names and @usernames."""
    allowed = set(pools) if pools else {"main", "task", "stream", "music"}
    raw_entries = []
    if include_main and "main" in allowed and "app" in globals() and app is not None:
        raw_entries.append(("main", 1, app))
    if "task" in allowed:
        for i, b in enumerate(USER_TASK_BOTS.get(uid, []), start=1):
            raw_entries.append(("task", i, b))
    if "stream" in allowed:
        for i, b in enumerate(USER_STREAM_BOTS.get(uid, []), start=1):
            raw_entries.append(("stream", i, b))
    if "music" in allowed:
        for i, b in enumerate(USER_MUSIC_BOTS.get(uid, []), start=1):
            raw_entries.append(("music", i, b))

    dc_map = globals().get("_TG_CLIENT_DC_MAP") or {}
    out = []
    seen = set()
    for pool_name, idx, c in raw_entries:
        if c is None or id(c) in seen:
            continue
        seen.add(id(c))
        me = getattr(c, "me", None)
        if me is None and getattr(c, "is_connected", False):
            try:
                me = await asyncio.wait_for(c.get_me(), timeout=5.0)
            except Exception:
                me = None
        bot_id = int(getattr(me, "id", 0) or 0) if me else 0
        fn = " ".join(x for x in (getattr(me, "first_name", None), getattr(me, "last_name", None)) if x).strip() if me else ""
        uname = str(getattr(me, "username", "") or "").strip() if me else ""
        display_name = fn or getattr(c, "name", f"{pool_name}_{idx}")
        meta = {
            "key": f"{pool_name}:{bot_id or idx}",
            "pool": pool_name,
            "index": idx,
            "bot_id": bot_id,
            "name": display_name,
            "username": uname,
            "label": f"{display_name} (@{uname})" if uname else display_name,
            "connected": bool(getattr(c, "is_connected", False)),
            "dc_id": int(dc_map.get(id(c), 0) or 0),
        }
        out.append((pool_name, idx, c, meta))
    return out


def _invalidate_bot_chat_caches(bot, chat_id):
    try:
        cid_int = int(chat_id)
    except Exception:
        cid_int = None
    for cname in ("_HYPER_CHAT_ACCESS_CACHE", "_HYPER_READ_DENY_CACHE"):
        cdict = globals().get(cname)
        if isinstance(cdict, dict) and cid_int is not None:
            cdict.pop((id(bot), cid_int), None)
    for cname in ("TG_ACCESS_CACHE", "_MUSIC_BOT_CHAT_ACCESS"):
        cdict = globals().get(cname)
        if isinstance(cdict, dict):
            cdict.clear()


async def _resolve_target_chat_for_bots(uclient, raw_target):
    raw_s = str(raw_target or "").strip()
    if not raw_s:
        raise ValueError("Enter a Chat ID, @username, or Telegram link.")
    if "t.me/" in raw_s or "telegram.me/" in raw_s or raw_s.startswith("tg://"):
        parsed = _parse_source_link(raw_s)
        target_ref = parsed.get("chat_id") if parsed else None
    else:
        target_ref, _ = _parse_chat_target(raw_s)
    if target_ref is None:
        raise ValueError("Could not parse that chat target.")
    chat_id, _ = await resolve_and_cache_peer(uclient, target_ref)
    chat = await asyncio.wait_for(uclient.get_chat(chat_id), timeout=12.0)
    ctype = getattr(chat, "type", None)
    if ctype in (enums.ChatType.PRIVATE, enums.ChatType.BOT) or int(chat.id) > 0:
        raise ValueError("Bots cannot be promoted in Private DMs. Choose a Channel or Group.")
    return chat


def _build_safe_bot_privileges(chat, me_member):
    import inspect
    from pyrogram.types import ChatPrivileges

    sig_params = set(inspect.signature(ChatPrivileges.__init__).parameters.keys()) - {"self"}
    is_owner = getattr(me_member, "status", None) == enums.ChatMemberStatus.OWNER
    me_priv = getattr(me_member, "privileges", None)
    is_channel = getattr(chat, "type", None) == enums.ChatType.CHANNEL
    is_forum = bool(getattr(chat, "is_forum", False))

    def _allow(attr: str, want: bool) -> bool:
        if not want or attr not in sig_params:
            return False
        return True if is_owner else bool(getattr(me_priv, attr, False))

    if is_channel:
        desired = {
            "can_manage_chat": True,
            "can_post_messages": True,
            "can_edit_messages": True,
            "can_delete_messages": True,
            "can_invite_users": False,
            "can_restrict_members": False,
            "can_pin_messages": False,
            "can_promote_members": False,
            "is_anonymous": False,
        }
    else:
        desired = {
            "can_manage_chat": True,
            "can_delete_messages": True,
            "can_invite_users": True,
            "can_pin_messages": True,
            "can_manage_topics": is_forum,
            "can_post_messages": False,
            "can_edit_messages": False,
            "can_restrict_members": False,
            "can_promote_members": False,
            "is_anonymous": False,
        }

    kw = {k: _allow(k, v) for k, v in desired.items() if k in sig_params}
    if not any(kw.values()):
        for fb in ("can_post_messages", "can_delete_messages", "can_manage_chat", "can_invite_users"):
            if fb in sig_params and (is_owner or getattr(me_priv, fb, False)):
                kw[fb] = True
                break
    return ChatPrivileges(**kw)


async def _check_bot_status_in_chat(bot_client, uclient, chat_id: int, meta: dict) -> dict:
    status_code = "not_in_chat"
    detail = ""
    try:
        if not getattr(bot_client, "is_connected", False):
            await asyncio.wait_for(bot_client.connect(), timeout=10.0)
        mb = await asyncio.wait_for(bot_client.get_chat_member(chat_id, "me"), timeout=10.0)
        st = getattr(mb, "status", None)
        if st in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
            status_code = "admin"
        elif st == enums.ChatMemberStatus.MEMBER:
            status_code = "member"
        elif st == enums.ChatMemberStatus.BANNED:
            status_code = "banned"
        elif st == enums.ChatMemberStatus.RESTRICTED:
            status_code = "member"
        else:
            status_code = "not_in_chat"
    except Exception as exc:
        err_u = str(exc).upper()
        if "USER_NOT_PARTICIPANT" in err_u or "CHANNEL_PRIVATE" in err_u or "PEER_ID_INVALID" in err_u:
            status_code = "not_in_chat"
        elif uclient and getattr(uclient, "is_connected", False) and (meta.get("username") or meta.get("bot_id")):
            try:
                bot_ref = meta["username"] or meta["bot_id"]
                bot_uid, _ = await resolve_and_cache_peer(uclient, bot_ref)
                mb2 = await asyncio.wait_for(uclient.get_chat_member(chat_id, bot_uid), timeout=10.0)
                st2 = getattr(mb2, "status", None)
                if st2 in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
                    status_code = "admin"
                elif st2 in (enums.ChatMemberStatus.MEMBER, enums.ChatMemberStatus.RESTRICTED):
                    status_code = "member"
                elif st2 == enums.ChatMemberStatus.BANNED:
                    status_code = "banned"
            except Exception:
                status_code = "not_in_chat"
                detail = str(exc)[:120]
        else:
            detail = str(exc)[:120]
    return {**meta, "chat_status": status_code, "detail": detail}


async def _promote_single_bot_in_chat(uclient, chat, me_member, bot_client, meta: dict) -> dict:
    chat_id = int(chat.id)
    cur = await _check_bot_status_in_chat(bot_client, uclient, chat_id, meta)
    if cur["chat_status"] == "admin":
        _invalidate_bot_chat_caches(bot_client, chat_id)
        return {"key": meta["key"], "label": meta["label"], "ok": True, "status": "already_admin", "message": "Already Admin"}

    bot_ref = meta.get("username") or meta.get("bot_id")
    if not bot_ref:
        return {"key": meta["key"], "label": meta["label"], "ok": False, "status": "error", "message": "Bot offline or missing ID"}

    try:
        bot_uid, _ = await resolve_and_cache_peer(uclient, bot_ref)
        ctype = getattr(chat, "type", None)

        if ctype == enums.ChatType.GROUP:
            try:
                await asyncio.wait_for(uclient.add_chat_members(chat_id, bot_uid), timeout=15.0)
            except Exception as add_err:
                if "ALREADY_PARTICIPANT" not in str(add_err).upper():
                    raise
            _invalidate_bot_chat_caches(bot_client, chat_id)
            return {"key": meta["key"], "label": meta["label"], "ok": True, "status": "added_member", "message": "Added to basic group (upgrade to Supergroup for admin rights)"}

        if ctype == enums.ChatType.SUPERGROUP and cur["chat_status"] == "not_in_chat":
            try:
                await asyncio.wait_for(uclient.add_chat_members(chat_id, bot_uid), timeout=15.0)
                await asyncio.sleep(0.4)
            except Exception as add_err:
                if "ALREADY_PARTICIPANT" not in str(add_err).upper():
                    logger.debug(f"[BotPromote] add_chat_members note for {meta['label']}: {add_err}")

        privs = _build_safe_bot_privileges(chat, me_member)
        await asyncio.wait_for(uclient.promote_chat_member(chat_id, bot_uid, privileges=privs), timeout=15.0)
        _invalidate_bot_chat_caches(bot_client, chat_id)
        return {"key": meta["key"], "label": meta["label"], "ok": True, "status": "promoted", "message": "Promoted to Admin"}
    except FloodWait as fw:
        return {"key": meta["key"], "label": meta["label"], "ok": False, "status": "floodwait", "message": f"FloodWait {fw.value}s"}
    except Exception as exc:
        return {"key": meta["key"], "label": meta["label"], "ok": False, "status": "error", "message": str(exc)[:160]}


async def _auto_promote_user_bots(uid: int, chat_id, pools=("task",)) -> int:
    """If user enabled auto_promote_bots, promotes missing pool bots in chat_id via User Session."""
    try:
        cid_int = int(chat_id)
    except Exception:
        return 0
    if cid_int > 0:
        return 0
    doc = await db.col.find_one({"id": uid}, {"auto_promote_bots": 1})
    if not doc or not doc.get("auto_promote_bots"):
        return 0
    uclient = await ensure_user_client(uid)
    if not uclient or not getattr(uclient, "is_connected", False):
        return 0
    try:
        chat = await asyncio.wait_for(uclient.get_chat(cid_int), timeout=10.0)
        me_member = await asyncio.wait_for(uclient.get_chat_member(cid_int, "me"), timeout=10.0)
        is_owner = getattr(me_member, "status", None) == enums.ChatMemberStatus.OWNER
        can_prom = is_owner or bool(getattr(getattr(me_member, "privileges", None), "can_promote_members", False))
        if not can_prom:
            return 0
    except Exception:
        return 0

    bots = await _collect_user_bots(uid, pools=pools, include_main=False)
    promoted_n = 0
    for _pool, _idx, bclient, meta in bots:
        res = await _promote_single_bot_in_chat(uclient, chat, me_member, bclient, meta)
        if res.get("status") == "promoted":
            promoted_n += 1
            await asyncio.sleep(1.0)
    if promoted_n > 0:
        logger.info(f"⚡ [AutoPromote] User {uid}: promoted {promoted_n} bot(s) in '{getattr(chat, 'title', cid_int)}'")
    return promoted_n


async def _api_bots_roster(request):
    uid = request["authenticated_user_id"]
    doc = await db.col.find_one({"id": uid}, {"auto_promote_bots": 1}) or {}
    bots = await _collect_user_bots(uid, include_main=True)
    return web.json_response({
        "status": "success",
        "auto_promote_bots": bool(doc.get("auto_promote_bots", False)),
        "bots": [m for _, _, _, m in bots],
    })


async def _api_bots_set_auto_promote(request):
    uid = request["authenticated_user_id"]
    data = request.get("json_payload") or await request.json()
    enabled = bool(data.get("enabled", False))
    await db.col.update_one({"id": uid}, {"$set": {"auto_promote_bots": enabled}}, upsert=True)
    return web.json_response({
        "status": "success",
        "auto_promote_bots": enabled,
        "message": f"Auto-Promote bots turned {'ON' if enabled else 'OFF'}.",
    })


async def _api_bots_check_admin(request):
    uid = request["authenticated_user_id"]
    data = request.get("json_payload") or await request.json()
    raw_chat = str(data.get("chat_id") or "").strip()
    pool_filter = str(data.get("pool") or "all").strip().lower()
    pools = None if pool_filter == "all" else {pool_filter}

    uclient = await ensure_user_client(uid)
    if not uclient or not getattr(uclient, "is_connected", False):
        return web.json_response({"status": "error", "message": "Connect your Telegram User Session first."}, status=400)

    try:
        chat = await _resolve_target_chat_for_bots(uclient, raw_chat)
    except Exception as exc:
        return web.json_response({"status": "error", "message": str(exc)}, status=400)

    can_promote = False
    user_role = "member"
    try:
        me_member = await asyncio.wait_for(uclient.get_chat_member(chat.id, "me"), timeout=10.0)
        st = getattr(me_member, "status", None)
        if st == enums.ChatMemberStatus.OWNER:
            user_role = "owner"
            can_promote = True
        elif st == enums.ChatMemberStatus.ADMINISTRATOR:
            user_role = "admin"
            can_promote = bool(getattr(getattr(me_member, "privileges", None), "can_promote_members", False))
    except Exception:
        user_role = "unknown"

    bots = await _collect_user_bots(uid, pools=pools, include_main=(pool_filter in ("all", "main")))
    results = await asyncio.gather(
        *(_check_bot_status_in_chat(bc, uclient, int(chat.id), meta) for _, _, bc, meta in bots)
    )
    return web.json_response({
        "status": "success",
        "chat": {
            "id": str(chat.id),
            "title": chat.title or str(chat.id),
            "type": str(getattr(chat, "type", "")).replace("ChatType.", "").upper(),
            "is_forum": bool(getattr(chat, "is_forum", False)),
        },
        "user_role": user_role,
        "can_promote": can_promote,
        "bots": list(results),
    })


async def _api_bots_promote(request):
    uid = request["authenticated_user_id"]
    data = request.get("json_payload") or await request.json()
    raw_chat = str(data.get("chat_id") or "").strip()
    bot_keys = data.get("bot_keys")
    pool_filter = str(data.get("pool") or "all").strip().lower()
    pools = None if pool_filter == "all" else {pool_filter}

    uclient = await ensure_user_client(uid)
    if not uclient or not getattr(uclient, "is_connected", False):
        return web.json_response({"status": "error", "message": "Connect your Telegram User Session first."}, status=400)

    try:
        chat = await _resolve_target_chat_for_bots(uclient, raw_chat)
    except Exception as exc:
        return web.json_response({"status": "error", "message": str(exc)}, status=400)

    try:
        me_member = await asyncio.wait_for(uclient.get_chat_member(chat.id, "me"), timeout=10.0)
        is_owner = getattr(me_member, "status", None) == enums.ChatMemberStatus.OWNER
        can_promote = is_owner or bool(getattr(getattr(me_member, "privileges", None), "can_promote_members", False))
        if not can_promote:
            return web.json_response({
                "status": "error",
                "message": f"Your Telegram account does not have 'Add Admins' permission in '{chat.title or chat.id}'.",
            }, status=403)
    except Exception as exc:
        return web.json_response({"status": "error", "message": f"Could not verify your permissions: {exc}"}, status=400)

    bots = await _collect_user_bots(uid, pools=pools, include_main=(pool_filter in ("all", "main")))
    key_set = set(bot_keys) if isinstance(bot_keys, list) and bot_keys else None
    targets = [(p, i, bc, meta) for p, i, bc, meta in bots if (key_set is None or meta["key"] in key_set)]
    if not targets:
        return web.json_response({"status": "error", "message": "No matching connected bots found."}, status=400)

    outcomes = []
    for idx_t, (_p, _i, bc, meta) in enumerate(targets):
        res = await _promote_single_bot_in_chat(uclient, chat, me_member, bc, meta)
        outcomes.append(res)
        if res.get("status") == "promoted" and idx_t < len(targets) - 1:
            await asyncio.sleep(1.0)

    promoted_cnt = sum(1 for r in outcomes if r.get("status") == "promoted")
    already_cnt = sum(1 for r in outcomes if r.get("status") == "already_admin")
    failed_cnt = sum(1 for r in outcomes if not r.get("ok"))
    msg = f"Promoted {promoted_cnt} bot(s)" + (f", {already_cnt} already admin" if already_cnt else "") + (f", {failed_cnt} failed" if failed_cnt else "")
    return web.json_response({
        "status": "success" if failed_cnt < len(outcomes) else "error",
        "message": msg,
        "results": outcomes,
    })


async def _api_get_worker_tokens(request):
    uid = request["authenticated_user_id"]
    doc = await db.col.find_one({"id": uid})
        
    stream_tokens = doc.get("stream_tokens", []) if doc else []
    if not stream_tokens and doc and doc.get("bot_tokens"):
        stream_tokens = doc.get("bot_tokens")
    bots = await _collect_user_bots(uid, include_main=True)
        
    return web.json_response({
        "status": "success", 
        "stream_tokens": stream_tokens,
        "music_tokens": doc.get("music_tokens", []) if doc else [],
        "task_tokens": doc.get("task_tokens", []) if doc else [],
        "auto_promote_bots": bool(doc.get("auto_promote_bots", False)) if doc else False,
        "bots": [m for _, _, _, m in bots],
    })

async def _api_save_worker_tokens(request):
    data = await request.json()
    uid = request["authenticated_user_id"]
    
    stream_tokens = [t.strip() for t in data.get("stream_tokens", []) if ":" in t]
    task_tokens = [t.strip() for t in data.get("task_tokens", []) if ":" in t]
    update_doc = {"stream_tokens": stream_tokens, "task_tokens": task_tokens}
    if "music_tokens" in data:
        music_tokens = [t.strip() for t in data.get("music_tokens", []) if ":" in t]
        update_doc["music_tokens"] = music_tokens
    else:
        existing = await db.col.find_one({"id": uid}) or {}
        music_tokens = existing.get("music_tokens", [])
    
    await db.col.update_one(
        {"id": uid}, 
        {"$set": update_doc}, 
        upsert=True
    )
    asyncio.create_task(init_worker_bots(uid))
    wp = getattr(builtins, "WORKER_POOL", None)
    if wp is not None and getattr(wp, "_cfg", {}).get("workers"):
        asyncio.create_task(wp.sync_workers())
    
    TG_ACCESS_CACHE.clear()
    if "_MUSIC_BOT_CHAT_ACCESS" in globals():
        _MUSIC_BOT_CHAT_ACCESS.clear()
    
    return web.json_response({
        "status": "success",
        "message": f"Saved {len(stream_tokens)} Stream, {len(music_tokens)} Music, and {len(task_tokens)} Task Bots. Pools reloading."
    })

# ==============================================================================
# --- LIVE ACTIVITY & STREAM MONITOR (SESSION COALESCING + CLIENT AUDITING) ---
# ==============================================================================
LIVE_ACTIVITY_STORE = {
    "active": {},   # dict[session_key, dict]
    "recent": [],   # list[dict], newest first, max 80, 24h retention
}
_LIVE_GRACE_SECONDS = 45.0
_LIVE_RECENT_MERGE_WINDOW = 600.0
_LIVE_RECENT_TTL = 86400.0
_LIVE_RECENT_MAX = 80
_LIVE_AUDIO_EXTS = (".flac", ".dsf", ".dff", ".alac", ".m4a", ".mp3", ".wav", ".aac", ".opus", ".ogg", ".mka", ".ac3", ".eac3", ".dts", ".wv", ".ape")
_LIVE_SKIP_EXTS = (".json", ".xml", ".nfo", ".jpg", ".jpeg", ".png", ".webp", ".svg", ".ico", ".srt", ".vtt", ".ass", ".lrc", ".m3u", ".m3u8", ".txt", ".js", ".css")


def _live_detect_client(request) -> str:
    # OpenSubsonic clients explicitly report their app name via ?c=
    sub_client = (request.query.get("c") or "").strip()
    ua = (request.headers.get("User-Agent") or "").strip()
    ua_l = ua.lower()

    os_tag = ""
    if "android tv" in ua_l or "googletv" in ua_l or "smarttv" in ua_l or "aft" in ua_l:
        os_tag = "Android TV"
    elif "android" in ua_l:
        os_tag = "Android"
    elif "ipad" in ua_l:
        os_tag = "iPadOS"
    elif "iphone" in ua_l or "ios" in ua_l or "cfnetwork" in ua_l or "darwin" in ua_l:
        os_tag = "iOS"
    elif "windows" in ua_l:
        os_tag = "Windows"
    elif "mac os" in ua_l or "macintosh" in ua_l:
        os_tag = "macOS"
    elif "linux" in ua_l:
        os_tag = "Linux"

    if sub_client:
        app_name = sub_client[:28]
        return f"{app_name} ({os_tag})" if os_tag and os_tag.lower() not in app_name.lower() else app_name

    app_rules = (
        ("resonada", "Resonada"),
        ("bitchord", "BitChord"),
        ("laya", "Laya"),
        ("stremio", "Stremio"),
        ("nuvio", "Nuvio"),
        ("infuse", "Infuse"),
        ("vidhub", "VidHub"),
        ("symfonium", "Symfonium"),
        ("poweramp", "Poweramp"),
        ("musicolet", "Musicolet"),
        ("feishin", "Feishin"),
        ("amperfy", "Amperfy"),
        ("tempo", "Tempo"),
        ("kodi", "Kodi"),
        ("xbmc", "Kodi"),
        ("libvlc", "VLC"),
        ("vlc", "VLC"),
        ("libmpv", "mpv"),
        ("mpv", "mpv"),
        ("mxplayer", "MX Player"),
        ("outplayer", "Outplayer"),
        ("nova", "Nova Player"),
        ("exoplayer", "ExoPlayer"),
        ("media3", "Android Media3"),
        ("applecoremedia", "Apple Media"),
        ("avfoundation", "Apple Media"),
        ("lavf", "FFmpeg Player"),
        ("ffmpeg", "FFmpeg"),
        ("edg/", "Edge"),
        ("firefox/", "Firefox"),
        ("chrome/", "Chrome"),
        ("safari/", "Safari"),
        ("dart/", "Mobile App"),
        ("okhttp", "Android App"),
        ("dalvik", "Android App"),
    )
    app_name = "Media Client"
    for needle, label in app_rules:
        if needle in ua_l:
            app_name = label
            break
    return f"{app_name} ({os_tag})" if os_tag and os_tag.lower() not in app_name.lower() else app_name


def _live_extract_ip_country(request):
    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0]
        or request.remote
        or "unknown"
    ).strip()
    country = (
        request.headers.get("CF-IPCountry")
        or request.headers.get("X-Country-Code")
        or ""
    ).strip().upper()
    if not country:
        if ip.startswith(("127.", "10.", "192.168.", "::1")) or re.match(r"^172\.(1[6-9]|2\d|3[01])\.", ip):
            country = "LAN"
        else:
            country = "--"
    return ip, country


def _live_extract_auth_user(request, category: str):
    auth_hdr = request.headers.get("Authorization", "")
    if auth_hdr.lower().startswith("basic "):
        try:
            decoded = base64.b64decode(auth_hdr.split(" ", 1)[1].strip()).decode("utf-8", errors="ignore")
            uname = decoded.split(":", 1)[0].strip()
            if uname:
                return uname
        except Exception:
            pass
    sub_u = (request.query.get("u") or "").strip()
    if sub_u:
        return sub_u
    auth_uid = request.get("authenticated_user_id")
    if auth_uid:
        return str(auth_uid)
    if category == "music" and "MUSIC_STATE" in globals():
        owner = MUSIC_STATE.get("owner_user_id")
        if owner:
            return str(owner)
    if category == "stremio" and "VIDEO_STATE" in globals():
        owner = VIDEO_STATE.get("owner_user_id")
        if owner:
            return str(owner)
    return "Owner"


def _live_classify_request(request):
    """Returns metadata dict for real media stream requests, or None for non-stream/API traffic."""
    if request.method != "GET":
        return None
    if request.remote in {"127.0.0.1", "::1"} and request.headers.get("X-Internal-Loopback") == "true":
        return None

    path = request.path or ""
    path_l = path.lower()
    if any(path_l.endswith(ext) for ext in _LIVE_SKIP_EXTS):
        return None

    protocol = None
    category = None
    media_type = "video"
    filename = ""
    quality = ""
    media_key = ""

    req_uid = request.get("authenticated_user_id")
    if not req_uid:
        segs_p = [p for p in path.split("/") if p]
        basic_u = ""
        auth_h = request.headers.get("Authorization", "")
        if auth_h.lower().startswith("basic "):
            try:
                basic_u = base64.b64decode(auth_h.split(" ", 1)[1].strip()).decode("utf-8", errors="ignore").split(":", 1)[0].strip().lower()
            except Exception:
                basic_u = ""
        if len(segs_p) >= 2 and segs_p[0] == "music":
            if segs_p[1] not in ("dav", "rest") and "MUSIC_SECRET_TO_UID" in globals():
                req_uid = MUSIC_SECRET_TO_UID.get(segs_p[1])
            elif "MUSIC_AUTHUSER_TO_UID" in globals():
                req_uid = MUSIC_AUTHUSER_TO_UID.get((basic_u or request.query.get("u") or "").strip().lower())
        elif len(segs_p) >= 2 and segs_p[0] == "stremio":
            if segs_p[1] != "dav" and "STREMIO_SECRET_TO_UID" in globals():
                req_uid = STREMIO_SECRET_TO_UID.get(segs_p[1])
            elif basic_u and "STREMIO_AUTHUSER_TO_UID" in globals():
                req_uid = STREMIO_AUTHUSER_TO_UID.get(basic_u)
    _sql_store = sqlite_cache.get(req_uid) if (req_uid and "sqlite_cache" in globals()) else None

    if "/rest/stream" in path_l or "/rest/download" in path_l:
        protocol, category, media_type = "OpenSubsonic", "music", "audio"
        tid = (request.query.get("id") or "").strip()
        media_key = tid or path
        tr = _sql_store.get_music_track(tid) if (tid and _sql_store is not None) else None
        if isinstance(tr, dict):
            artist = (tr.get("artist") or "").strip()
            title = (tr.get("title") or tr.get("fileName") or tid).strip()
            filename = f"{artist} - {title}" if artist and artist.lower() != "unknown artist" else title
            quality = (tr.get("quality") or tr.get("format") or "").strip()
        if not filename:
            filename = f"Track {tid}" if tid else "OpenSubsonic Stream"

    elif path_l.startswith("/music/") and "/dav/" in path_l and not path_l.endswith("/"):
        protocol, category, media_type = "Music WebDAV", "music", "audio"
        raw_name = unquote(path.rsplit("/", 1)[-1]).strip()
        filename = raw_name or "Music WebDAV Stream"
        media_key = raw_name.lower()
        if _sql_store is not None:
            dav_rel = unquote(path.split("/dav/", 1)[-1]).strip("/")
            segs_l = [s.strip().lower() for s in dav_rel.split("/") if s]
            tid = _sql_store.dav_resolve_track_id(segs_l)
            tr = _sql_store.get_music_track(tid) if tid else None
            if isinstance(tr, dict):
                artist = (tr.get("artist") or "").strip()
                title = (tr.get("title") or raw_name).strip()
                filename = f"{artist} - {title}" if artist and artist.lower() != "unknown artist" else title
                quality = (tr.get("quality") or tr.get("format") or "").strip()
                media_key = str(tr.get("id") or media_key)

    elif path_l.startswith("/music/") and any(seg in path_l for seg in ("/audio/", "/stream/", "/play/", "/track/")):
        protocol, category, media_type = "Music Addon", "music", "audio"
        seg = unquote(path.rsplit("/", 1)[-1]).strip()
        tid = seg.rsplit(".", 1)[0] if "." in seg else seg
        media_key = tid or seg
        tr = (_sql_store.get_music_track(tid) or _sql_store.get_music_track(seg)) if _sql_store is not None else None
        if isinstance(tr, dict):
            artist = (tr.get("artist") or "").strip()
            title = (tr.get("title") or tr.get("fileName") or seg).strip()
            filename = f"{artist} - {title}" if artist and artist.lower() != "unknown artist" else title
            quality = (tr.get("quality") or tr.get("format") or "").strip()
        if not filename:
            filename = seg or "Music Stream"

    elif path_l.startswith("/stremio/") and "/dav/" in path_l and not path_l.endswith("/"):
        protocol, category, media_type = "Stremio WebDAV", "stremio", "video"
        raw_name = unquote(path.rsplit("/", 1)[-1]).strip()
        filename = raw_name or "Cinema WebDAV Stream"
        media_key = raw_name.lower()
        if _sql_store is not None:
            dav_rel = unquote(path.split("/dav/", 1)[-1]).strip("/")
            segs_l = [s.strip().lower() for s in dav_rel.split("/") if s]
            vid = _sql_store.video_dav_resolve_item_id(segs_l)
            vi = _sql_store.get_video_item(vid) if vid else None
            if isinstance(vi, dict):
                title = (vi.get("title") or raw_name).strip()
                s_num, e_num = vi.get("season"), vi.get("episode")
                if s_num is not None and e_num is not None:
                    title = f"{title} S{int(s_num):02d}E{int(e_num):02d}"
                filename = title
                quality = (vi.get("resolution") or vi.get("quality") or "").strip()
                media_key = str(vi.get("id") or media_key)

    elif path_l.startswith("/stremio/") and any(seg in path_l for seg in ("/play/", "/video/", "/file/", "/media/")):
        protocol, category, media_type = "Stremio", "stremio", "video"
        seg = unquote(path.rsplit("/", 1)[-1]).strip()
        # Handle /stremio/{secret}/video/{id}/{filename} as well as /video/{id}
        parts_v = [p for p in path.split("/") if p]
        vid = ""
        for idx_p, part_p in enumerate(parts_v):
            if part_p.lower() in ("play", "video", "file", "media") and idx_p + 1 < len(parts_v):
                vid = unquote(parts_v[idx_p + 1]).strip()
                break
        if not vid:
            vid = seg.rsplit(".", 1)[0] if "." in seg else seg
        media_key = vid or seg
        vi = (_sql_store.get_video_item(vid) or _sql_store.get_video_item(seg)) if _sql_store is not None else None
        if isinstance(vi, dict):
            title = (vi.get("title") or vi.get("fileName") or seg).strip()
            s_num, e_num = vi.get("season"), vi.get("episode")
            if s_num is not None and e_num is not None:
                title = f"{title} S{int(s_num):02d}E{int(e_num):02d}"
            filename = title
            quality = (vi.get("resolution") or vi.get("quality") or "").strip()
        if not filename:
            filename = seg or "Stremio Stream"

    elif path_l in {"/api/stream", "/api/tg_stream", "/api/direct_stream"}:
        category = "theater"
        protocol = "External Player" if request.query.get("sig") else "Media Theater"
        link_ref = (request.query.get("link") or request.query.get("url") or "").strip()
        zip_idx = (request.query.get("zip_idx") or "").strip()
        media_key = f"{link_ref}|{zip_idx}" if link_ref else path_l
        if link_ref and not link_ref.startswith(("https://t.me/", "http://t.me/", "https://telegram.me/")):
            filename = unquote(link_ref.split("?", 1)[0].rsplit("/", 1)[-1]) or "Direct Stream"
        else:
            filename = "Telegram Media Stream"
        if filename.lower().endswith(_LIVE_AUDIO_EXTS):
            media_type = "audio"

    if not protocol:
        return None

    owner_uid = req_uid or request.get("authenticated_user_id")
    if not owner_uid:
        owner_uid = ADMINS[0] if ADMINS else 0

    return {
        "protocol": protocol,
        "category": category,
        "media_type": media_type,
        "filename": filename,
        "quality": quality,
        "media_key": media_key or filename.lower(),
        "owner_uid": str(owner_uid),
        "user_label": _live_extract_auth_user(request, category),
    }


def _live_estimate_bytes(request, response) -> int:
    if response is None:
        return 0
    try:
        cr = response.headers.get("Content-Range", "")
        if cr.lower().startswith("bytes ") and "-" in cr:
            span = cr.split(" ", 1)[1].split("/", 1)[0]
            s_str, e_str = span.split("-", 1)
            val = int(e_str) - int(s_str) + 1
            if val > 0:
                return val
        cl = response.headers.get("Content-Length")
        if cl and str(cl).isdigit():
            return int(cl)
    except Exception:
        pass
    return 0


def _live_retire_session(skey: str, session: dict, now: float):
    LIVE_ACTIVITY_STORE["active"].pop(skey, None)
    # Ignore empty/failed zero-request shells
    if session.get("requests", 0) <= 0:
        return
    entry = {
        "session_key": skey,
        "user_id": session.get("user_id", ""),
        "user_label": session.get("user_label", "Owner"),
        "filename": session.get("filename", "Media"),
        "quality": session.get("quality", ""),
        "protocol": session.get("protocol", "Stream"),
        "category": session.get("category", "theater"),
        "media_type": session.get("media_type", "video"),
        "device": session.get("device", "Media Client"),
        "ip": session.get("ip", ""),
        "country": session.get("country", "--"),
        "start_time": session.get("start_time", now),
        "end_time": session.get("last_seen", now),
        "duration_sec": max(1, int(session.get("last_seen", now) - session.get("start_time", now))),
        "bytes_sent": int(session.get("bytes_sent", 0)),
        "requests": int(session.get("requests", 1)),
    }
    recent = LIVE_ACTIVITY_STORE["recent"]
    # Merge with an existing recent entry for the same IP + protocol + media within 10 minutes
    for idx, old in enumerate(recent):
        if old.get("session_key") == skey and (entry["end_time"] - old.get("end_time", 0)) <= _LIVE_RECENT_MERGE_WINDOW:
            entry["start_time"] = min(old.get("start_time", entry["start_time"]), entry["start_time"])
            entry["bytes_sent"] += int(old.get("bytes_sent", 0))
            entry["requests"] += int(old.get("requests", 0))
            entry["duration_sec"] = max(1, int(entry["end_time"] - entry["start_time"]))
            if not entry["quality"] and old.get("quality"):
                entry["quality"] = old["quality"]
            recent.pop(idx)
            break
    recent.insert(0, entry)
    if len(recent) > _LIVE_RECENT_MAX:
        del recent[_LIVE_RECENT_MAX:]


def _live_sweep_sessions(now: float = None):
    now = now or time.time()
    for skey, sess in list(LIVE_ACTIVITY_STORE["active"].items()):
        open_c = int(sess.get("open_conns", 0))
        idle_s = now - float(sess.get("last_seen", now))
        # Retire idle sessions after grace window, or stale stuck sockets after 2h
        if (open_c <= 0 and idle_s >= _LIVE_GRACE_SECONDS) or idle_s >= 7200:
            _live_retire_session(skey, sess, now)
    cutoff = now - _LIVE_RECENT_TTL
    LIVE_ACTIVITY_STORE["recent"][:] = [
        r for r in LIVE_ACTIVITY_STORE["recent"] if float(r.get("end_time", 0)) >= cutoff
    ][:_LIVE_RECENT_MAX]


def _live_active_count() -> int:
    _live_sweep_sessions()
    return len(LIVE_ACTIVITY_STORE["active"])


@web.middleware
async def _stream_activity_middleware(request, handler):
    meta = _live_classify_request(request)
    if meta is None:
        return await handler(request)

    now = time.time()
    ip, country = _live_extract_ip_country(request)
    client_app = _live_detect_client(request)
    skey = f"{ip}|{meta['protocol']}|{meta['media_key']}"

    # If this exact client app switched to a new track/movie, retire its earlier idle session (>8s old)
    for other_key, other in list(LIVE_ACTIVITY_STORE["active"].items()):
        if (
            other_key != skey
            and other.get("ip") == ip
            and other.get("protocol") == meta["protocol"]
            and other.get("device") == client_app
            and int(other.get("open_conns", 0)) <= 0
            and (now - float(other.get("last_seen", now))) >= 8.0
        ):
            _live_retire_session(other_key, other, now)

    sess = LIVE_ACTIVITY_STORE["active"].get(skey)
    is_new = sess is None
    if is_new:
        sess = {
            "session_key": skey,
            "user_id": meta["owner_uid"],
            "user_label": meta["user_label"],
            "filename": meta["filename"],
            "quality": meta["quality"],
            "protocol": meta["protocol"],
            "category": meta["category"],
            "media_type": meta["media_type"],
            "device": client_app,
            "ip": ip,
            "country": country,
            "start_time": now,
            "last_seen": now,
            "open_conns": 0,
            "bytes_sent": 0,
            "requests": 0,
        }
        LIVE_ACTIVITY_STORE["active"][skey] = sess

    sess["open_conns"] = int(sess.get("open_conns", 0)) + 1
    sess["last_seen"] = now
    if meta["user_label"] and sess.get("user_label") in ("Owner", ""):
        sess["user_label"] = meta["user_label"]

    if meta["category"] == "theater":
        try:
            t_uid = int(meta.get("owner_uid") or 0)
        except (TypeError, ValueError):
            t_uid = 0
        if t_uid > 0:
            asyncio.create_task(_touch_theater_dc(t_uid, request))

    response = None
    succeeded = False
    try:
        response = await handler(request)
        if response is not None and response.status in (200, 206, 302):
            succeeded = True
            sess["requests"] = int(sess.get("requests", 0)) + 1
            if response.status in (200, 206):
                sess["bytes_sent"] = int(sess.get("bytes_sent", 0)) + _live_estimate_bytes(request, response)
        return response
    except (asyncio.CancelledError, ConnectionResetError):
        succeeded = True
        sess["requests"] = int(sess.get("requests", 0)) + 1
        raise
    finally:
        end_now = time.time()
        sess["open_conns"] = max(0, int(sess.get("open_conns", 1)) - 1)
        sess["last_seen"] = end_now

        # For Media Theater /tg_stream, adopt the real resolved filename from GLOBAL_NETWORK_STATS if available
        if meta["category"] == "theater" and sess.get("filename") in ("Telegram Media Stream", "Direct Stream"):
            try:
                pool_entries = list(GLOBAL_NETWORK_STATS.get("active", {}).values()) + list(GLOBAL_NETWORK_STATS.get("recent", [])[:5])
                for gs in pool_entries:
                    if gs.get("ip") == ip and gs.get("filename") and abs(float(gs.get("start_time", 0)) - now) < 30:
                        fn = str(gs["filename"]).strip()
                        if fn:
                            sess["filename"] = fn
                            if fn.lower().endswith(_LIVE_AUDIO_EXTS):
                                sess["media_type"] = "audio"
                            break
            except Exception:
                pass

        if not succeeded and is_new and int(sess.get("requests", 0)) <= 0 and int(sess.get("open_conns", 0)) <= 0:
            LIVE_ACTIVITY_STORE["active"].pop(skey, None)


async def _api_network_stats(request):
    uid = request["authenticated_user_id"]
    is_admin = await db.is_user_admin(uid)
    now = time.time()
    _live_sweep_sessions(now)

    active_list = []
    for s in sorted(LIVE_ACTIVITY_STORE["active"].values(), key=lambda x: x.get("last_seen", 0), reverse=True):
        if not is_admin and str(s.get("user_id", "")) != str(uid):
            continue
        item = dict(s)
        item["state"] = "streaming" if int(s.get("open_conns", 0)) > 0 else "buffered"
        item["duration_sec"] = max(1, int(now - float(s.get("start_time", now))))
        active_list.append(item)

    recent_list = []
    for r in LIVE_ACTIVITY_STORE["recent"]:
        if not is_admin and str(r.get("user_id", "")) != str(uid):
            continue
        recent_list.append(dict(r))

    total_bytes_24h = sum(int(x.get("bytes_sent", 0)) for x in active_list) + sum(int(x.get("bytes_sent", 0)) for x in recent_list)
    stream_bots = len(USER_STREAM_BOTS.get(uid, []))
    music_bots = len(USER_MUSIC_BOTS.get(uid, []))
    task_bots = len(USER_TASK_BOTS.get(uid, []))

    return web.json_response({
        "status": "success",
        "active": active_list,
        "recent": recent_list,
        "total_bytes_24h": total_bytes_24h,
        "stream_bots_count": stream_bots,
        "music_bots_count": music_bots,
        "task_bots_count": task_bots,
        "worker_bots_count": stream_bots + music_bots + task_bots,
        "can_clear": is_admin,
    })

async def _api_network_clear(request):
    uid = request["authenticated_user_id"]
    is_admin = await db.is_user_admin(uid)
    if is_admin:
        LIVE_ACTIVITY_STORE["recent"].clear()
        if "GLOBAL_NETWORK_STATS" in globals() and isinstance(GLOBAL_NETWORK_STATS.get("recent"), list):
            GLOBAL_NETWORK_STATS["recent"].clear()
    else:
        LIVE_ACTIVITY_STORE["recent"][:] = [
            r for r in LIVE_ACTIVITY_STORE["recent"] if str(r.get("user_id", "")) != str(uid)
        ]
    return web.json_response({"status": "success", "message": "Stream history cleared."})

# --- NEW: STEALTH IMAGE PROXY TO BYPASS HUGGINGFACE & TMDB ---
async def _api_bg_proxy(request):
    url = request.query.get("url", "").strip()
    if not url: return web.Response(status=400)
    # Offload wallpaper fetch to active Cloudflare Worker when enabled (0 KB Render egress)
    wp = getattr(builtins, "WORKER_POOL", None)
    if wp is not None:
        try:
            offload_url = wp.build_bg_proxy_url(url)
            if offload_url:
                return web.Response(
                    status=302,
                    headers={"Location": offload_url, "Cache-Control": "public, max-age=300"},
                )
        except Exception:
            pass
    import aiohttp
    try:
        # 🟢 FIX: Mimic Google Chrome perfectly to bypass TMDB's 403 Anti-Bot Protection
        stealth_headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
            "Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.themoviedb.org/",
            "Sec-Fetch-Dest": "image",
            "Sec-Fetch-Mode": "no-cors",
            "Sec-Fetch-Site": "cross-site"
        }
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=stealth_headers) as resp:
                body = await resp.read()
                return web.Response(body=body, headers={"Content-Type": "image/jpeg", "Cache-Control": "public, max-age=8640000"})
    except Exception:
        return web.Response(status=500)

async def _api_playlist_handler(request):
    """Extracts playlist array from ZIPs and Split ZIPs for continuous album playback."""
    try: user_id = int(request.query.get("user_id", 0))
    except: user_id = 0
    link = request.query.get("link", "").strip()
    if not link: return web.json_response({"status": "error"})
    
    is_tg = _is_tg_link(link)
    playlist = []
    try:
        if is_tg:
            parsed = _parse_source_link(link)
            chat_id = parsed.get("chat_id")
            msg_id = parsed.get("msg_id")
            pool, _ = await _get_working_tg_pool(user_id, chat_id, msg_id)
            primary_client = pool[0]
            
            msg = await get_client_msg(primary_client, chat_id, msg_id)
            media = msg.document or msg.video or msg.audio
            filename = str(getattr(media, "file_name", "")).lower()
            
            # 🟢 FIX: Support all major archive extensions for the playlist extractor (.zip.001, .7z.001, etc)
            is_zip = bool(re.search(r'\.(zip|7z|rar|tar|gz)(\.\d{3})?$', filename))
            if not is_zip: return web.json_response({"status": "success", "playlist": []})
            
            parts_map = []
            global_offset = 0
            match = re.search(r'\.(\d{2,3})$', filename)
            if match and int(match.group(1)) == 1:
                current_id = msg_id
                while True:
                    try:
                        m = await get_client_msg(primary_client, chat_id, current_id)
                        doc = m.document or m.video or m.audio
                        if not doc: break
                        psz = int(doc.file_size or 0)
                        parts_map.append({"msg_id": m.id, "start": global_offset, "end": global_offset + psz, "size": psz})
                        global_offset += psz
                        current_id += 1
                        next_m = await get_client_msg(primary_client, chat_id, current_id)
                        next_doc = next_m.document or next_m.video or next_m.audio
                        if not next_doc or not re.search(r'\.\d{2,3}$', next_doc.file_name or ""): break
                    except Exception: break
            else:
                part_size = int(getattr(media, "file_size", 0) or 0)
                parts_map.append({"msg_id": msg_id, "start": 0, "end": part_size, "size": part_size})
                global_offset = part_size
                
            async def zip_read_tg(off, length):
                buf = bytearray()
                async for chunk in parallel_stream_generator(primary_client, chat_id, parts_map, off, length, valid_pool=pool):
                    buf.extend(chunk)
                    if len(buf) >= length: break
                return bytes(buf[:length])
                
            playlist = await get_zip_playlist(zip_read_tg, global_offset)
        else:
            actual_url = await resolve_direct_link(link)
            filename = _guess_filename_from_url(actual_url, original_url=link).lower()
            
            is_zip = bool(re.search(r'\.(zip|7z|rar|tar|gz)(\.\d{3})?$', filename))
            if not is_zip: return web.json_response({"status": "success", "playlist": []})
            
            session = await _get_direct_http_session()
            
            zip_headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0"}
            from streaming.direct_stream import DIRECT_HEADER_CACHE
            cached_h = DIRECT_HEADER_CACHE.get(actual_url) or DIRECT_HEADER_CACHE.get(link) or {}
            for h_key in ["Cookie", "Referer", "Authorization", "User-Agent"]:
                if h_key in cached_h: 
                    zip_headers[h_key] = cached_h[h_key]

            raw_size = int(cached_h.get("meta_content_length", 0))
            if raw_size <= 0:
                try:
                    # 🟢 FAST NATIVE STRING (No _safe_yarl corruption)
                    async with session.head(actual_url, headers=zip_headers, allow_redirects=True) as h_resp:
                        raw_size = int(h_resp.headers.get("Content-Length", 0))
                except Exception: pass
                
            if raw_size <= 0:
                try:
                    get_h = zip_headers.copy()
                    get_h["Range"] = "bytes=0-0"
                    async with session.get(actual_url, headers=get_h, allow_redirects=True) as g_resp:
                        cr = g_resp.headers.get("Content-Range", "")
                        if cr and "/" in cr:
                            raw_size = int(cr.split("/")[-1])
                        else:
                            raw_size = int(g_resp.headers.get("Content-Length", 0))
                except Exception: pass

            if raw_size <= 0:
                return web.json_response({"status": "error", "message": "Failed to determine ZIP size. Host may be blocking requests."})

            async def zip_read_http(off, length):
                z_req_headers = zip_headers.copy()
                z_req_headers["Range"] = f"bytes={off}-{off+length-1}"
                async with session.get(actual_url, headers=z_req_headers) as r:
                    return await r.read()
                    
            playlist = await get_zip_playlist(zip_read_http, raw_size)

        return web.json_response({"status": "success", "playlist": playlist})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)})

# ==============================================================================
# --- NEW: WORLD EXPLORER PROXY ENDPOINTS ---
# ==============================================================================
async def _api_proxy_country(request):
    iso = request.query.get("iso", "").strip()
    name = request.query.get("name", "").strip()
    import aiohttp
    import json
    from urllib.parse import quote

    async def fetch_api(url):
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        try:
            # 🟢 FIX: Increased timeout to 10s and disabled strict SSL to prevent Koyeb blocks
            timeout = aiohttp.ClientTimeout(total=10)
            connector = aiohttp.TCPConnector(ssl=False)
            async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
                async with session.get(url, headers=headers) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if isinstance(data, list) and len(data) > 0: return data
                        if isinstance(data, dict): return [data] # Always format as list
        except Exception as e:
            print(f"[Globe API] Backend failed: {e}")
        return None

    try:
        data = None
        # Attempt 1: Try ISO Code
        if iso and iso != "-99":
            data = await fetch_api(f"https://restcountries.com/v3.1/alpha/{iso}")
        
        # Attempt 2: Fallback to Exact Name Search
        if not data and name:
            data = await fetch_api(f"https://restcountries.com/v3.1/name/{quote(name)}?fullText=true")
            
        # Attempt 3: Fallback to Partial Name Search
        if not data and name:
            data = await fetch_api(f"https://restcountries.com/v3.1/name/{quote(name)}")

        # Attempt 4: Fallback to V2 API if V3 is rate-limited
        if not data and iso and iso != "-99":
            data = await fetch_api(f"https://restcountries.com/v2/alpha/{iso}")

        if data:
            return web.json_response(data)
        else:
            # 🟢 FIX: Return real Earth icon if API fails
            mock_data = {
                "name": {"common": name or "Unknown Country"},
                "capital": ["Unavailable"],
                "region": "Unavailable",
                "population": "Unavailable",
                "timezones": ["UTC"],
                "flags": {"png": "https://cdn-icons-png.flaticon.com/512/44/44386.png"} 
            }
            return web.json_response([mock_data])
            
    except Exception as e:
        mock_data = {
            "name": {"common": name or "Unknown Country"},
            "capital": ["Unavailable"],
            "region": "Unavailable",
            "population": "Unavailable",
            "timezones": ["UTC"],
            "flags": {"png": "https://cdn-icons-png.flaticon.com/512/44/44386.png"}
        }
        return web.json_response([mock_data])

async def _api_proxy_wiki(request):
    q = request.query.get("q", "").strip()
    import aiohttp
    from urllib.parse import quote
    try:
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        async with aiohttp.ClientSession() as session:
            url = f"https://en.wikipedia.org/api/rest_v1/page/summary/{quote(q)}"
            async with session.get(url, headers=headers) as resp:
                text = await resp.text()
                return web.Response(status=resp.status, text=text, content_type="application/json")
    except Exception as e:
        return web.Response(status=500, text=str(e))

# ==============================================================================
# --- MEDIA EDITOR PROGRESS TRACKER ---
# ==============================================================================
EDITOR_UI_STATE = {}
EDITOR_ACTIVE_TASKS = {}  # 🟢 Track active Python tasks for cancellation

async def _api_editor_cancel(request):
    try:
        data = await request.json()
        task_uuid = data.get("task_uuid")
        uid = request["authenticated_user_id"]

        if task_uuid == "all":
            for tid, tinfo in list(EDITOR_ACTIVE_TASKS.items()):
                if tinfo["user_id"] == uid:
                    tinfo["task"].cancel()
            return web.json_response({"status": "success", "message": "All tasks cancelled."})
            
        if task_uuid in EDITOR_ACTIVE_TASKS:
            tinfo = EDITOR_ACTIVE_TASKS[task_uuid]
            if tinfo["user_id"] == uid:
                tinfo["task"].cancel()
                return web.json_response({"status": "success"})
        return web.json_response({"status": "error", "message": "Task not found"})
    except Exception as e:
        return web.json_response({"status": "error", "message": str(e)})

async def _api_editor_progress(request):
    task_uuid = request.query.get("task_uuid")
    if not task_uuid or task_uuid not in EDITOR_UI_STATE:
        return web.json_response({"status": "error", "message": "Task not found"})
    
    state = EDITOR_UI_STATE[task_uuid]
    if state.get("user_id") != request["authenticated_user_id"]:
        return web.json_response({"status": "error", "message": "Task not found"}, status=404)
    resp = {
        "status": "success", "phase": state["phase"], "done": state["done"], 
        "result": "FAILED" if state.get("error") else "SUCCESS" if state.get("done") else "RUNNING",
        "error": state["error"], "fetcher": state.get("fetcher", "🤖 Unknown"), 
        "uploader": state.get("uploader", "🤖 Unknown")
    }
    
    # 🟢 Bridge download AND split uploads ("Uploading Part 1/3") into the Web UI
    typ = "down" if "Downloading" in state["phase"] else ("up" if "Uploading" in state["phase"] else None)
    if typ:
        prog = PROGRESS.get(f"{task_uuid}:{typ}")
        if prog:
            resp["percent"] = prog.get("percent", 0)
            resp["speed"] = prog.get("speed", 0)
            resp["current"] = prog.get("current", 0)
            resp["total"] = prog.get("total", 0)
            resp["eta"] = int(prog.get("eta") or 0)
    return web.json_response(resp)

# 🟢 NEW ENDPOINT: Restores tasks when you refresh your browser
async def _api_editor_active_tasks(request):
    uid = request["authenticated_user_id"]
    active = {}
    for t_uuid, t_info in list(EDITOR_ACTIVE_TASKS.items()):
        if t_info.get("user_id") == uid:
            state = EDITOR_UI_STATE.get(t_uuid, {})
            active[t_uuid] = {
                "file_name": state.get("file_name", "Media Task"),
                "fetcher": state.get("fetcher", "🌐 Direct Link"),
                "uploader": state.get("uploader", "🤖 Pending")
            }
    return web.json_response({"status": "success", "tasks": active})

async def _api_edit_media_handler(request):
    data = await request.json()
    uid = int(data.get("user_id", 0))
    link = data.get("link", "")
    is_archive = data.get("is_archive", False)
    config = data.get("config", [])
    new_name = build_media_filename(str(data.get("new_name", "output.mkv")))
    dest = data.get("dest", "tg")
    upload_mode = data.get("upload_mode", "document").lower()
    thumb_b64 = data.get("thumb", "")
    global_tags = data.get("global_tags", {})
    if not isinstance(global_tags, dict):
        global_tags = {}
    global_tags = {str(key): clean_media_text(value) for key, value in global_tags.items()}
    if isinstance(config, list):
        for track in config:
            if isinstance(track, dict) and "title" in track:
                track["title"] = clean_media_text(track["title"])
    
    if not link or (not is_archive and not config):
        return web.json_response({"status": "error", "message": "Missing link or config"})
        
    # 🟢 1. PRE-FLIGHT ACCESS CHECK & DESTINATION PARSING
    upload_chat_id = dest
    upload_thread_id = None
    
    if dest not in ["tg", "gofile"]:
        if "/" in str(dest):
            parts = str(dest).split("/", 1)
            upload_chat_id = parts[0]
            upload_thread_id = int(parts[1])
        try: upload_chat_id = int(upload_chat_id)
        except: pass
        
        uclient = USER_CLIENTS.get(uid)
        task_bots = USER_TASK_BOTS.get(uid, [])
        stream_bots = USER_STREAM_BOTS.get(uid, [])
        has_access = False
        
        # Priority 1: Test Task Bots, Stream Bots, and Main Bot
        for b in task_bots + stream_bots + [app]:
            try:
                if not getattr(b, "is_connected", False): await b.connect()
                await b.get_chat(upload_chat_id)
                has_access = True
                break
            except: pass
            
        # Priority 2: Fallback test User Session
        if not has_access and uclient and uclient.is_connected:
            try:
                await uclient.get_chat(upload_chat_id)
                has_access = True
            except: pass
            
        if not has_access:
            return web.json_response({"status": "error", "message": "Access Denied: Neither your Stream Bots, Main Bot, nor User Session have access to that Chat/Channel ID. Please add them to the chat as Admins first!"})

    import time
    import math
    from pathlib import Path
    import shutil
    import base64
    import os
    import zipfile
    import re  # 🟢 THE FIX: Moved to the top so HTTP links can use it!
    
    task_uuid = uuid.uuid4().hex[:8]
    temp_dir = Path(f"./temp_remux_{uid}_{task_uuid}")
    EDITOR_UI_STATE[task_uuid] = {
        "phase": "Starting...", "status_msg_id": None, "error": None, "done": False,
        "user_id": uid, "file_name": new_name, "fetcher": "🌐 Direct Link", "uploader": "🤖 Pending..."
    }
    
    def _lbl(c):
        return _get_client_label(c)

    async def safe_tg_edit(msg, text):
        try: await msg.edit_text(text)
        except Exception: pass

    async def background_editor():
        nonlocal new_name
        temp_dir.mkdir(parents=True, exist_ok=True)
        input_file = temp_dir / "input_media.dat"
        output_file = temp_dir / sanitize_filename(new_name)
        thumb_path = None

        # 🟢 MOVED TO TOP: RICH CAPTION & METADATA EXTRACTORS
        async def generate_rich_caption(file_path, file_name, pre_probed_info=None):
            try:
                import json, math, os, re
                
                # 1. Exact Size
                try: size_bytes = os.path.getsize(file_path)
                except Exception: size_bytes = 0
                k = 1024
                sizes = ['B', 'KB', 'MB', 'GB', 'TB']
                i = 0 if size_bytes == 0 else math.floor(math.log(size_bytes) / math.log(k))
                size_str = f"{(size_bytes / (k**i)):.1f} {sizes[i]}"
                
                caption = f"`{file_name}`\n\n🗂 {size_str}"
                
                # 2. Bypass FFprobe for chunks if we don't have pre-probed info
                info = pre_probed_info
                file_name_lower = str(file_name).lower()
                is_archive_or_split = file_name_lower.endswith(('.zip', '.rar', '.7z', '.tar', '.gz')) or re.search(r'\.\d{3}$', file_name_lower)
                
                if not info:
                    if is_archive_or_split:
                        return caption
                    cmd = ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", str(file_path)]
                    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                    stdout, _ = await proc.communicate()
                    info = json.loads(stdout)
                
                # 3. Dynamic Time Formatter (Days, Hours, Mins, Secs)
                dur_sec = float(info.get('format', {}).get('duration', 0))
                d = math.floor(dur_sec / 86400)
                h = math.floor((dur_sec % 86400) / 3600)
                m = math.floor((dur_sec % 3600) / 60)
                s = math.floor(dur_sec % 60)
                
                if d > 0: dur_str = f"{d}d {h}h {m}m {s}s"
                elif h > 0: dur_str = f"{h}h {m}m {s}s"
                elif m > 0: dur_str = f"{m}m {s}s"
                else: dur_str = f"{s}s"
                
                v_stream = next((st for st in info.get('streams', []) if st.get('codec_type') == 'video' and st.get('codec_name') not in ['mjpeg', 'png']), None)
                a_streams = [st for st in info.get('streams', []) if st.get('codec_type') == 'audio']
                s_streams = [st for st in info.get('streams', []) if st.get('codec_type') == 'subtitle']
                
                if v_stream:
                    w = v_stream.get('width', '?')
                    h = v_stream.get('height', '?')
                    
                    a_langs = []
                    for a in a_streams:
                        lng = a.get('tags', {}).get('language', a.get('tags', {}).get('LANGUAGE', 'Unknown')).title()
                        if lng not in a_langs: a_langs.append(lng)
                    
                    s_langs = []
                    for sub in s_streams:
                        lng = sub.get('tags', {}).get('language', sub.get('tags', {}).get('LANGUAGE', 'None')).title()
                        if lng not in s_langs: s_langs.append(lng)
                        
                    a_str = ", ".join(a_langs) if a_langs else "Unknown"
                    s_str = ", ".join(s_langs) if s_langs else "None"
                    
                    caption += f" 💎 {w}x{h}\n⏳ {dur_str} 💬 {s_str}\n🔊 {a_str}"
                elif a_streams:
                    # 🟢 Hide Audio Tags if zipped/split (per your request)
                    if is_archive_or_split:
                        return caption
                        
                    a = a_streams[0]
                    codec = str(a.get('codec_name', 'Unknown')).upper()
                    
                    if codec == 'EAC3': codec = 'E-AC-3 (Dolby Digital Plus / Atmos)'
                    elif codec == 'TRUEHD': codec = 'TrueHD (Dolby Atmos)'
                    elif 'DSD' in codec: codec = 'DSD (Direct Stream Digital)'
                    elif codec == 'DCA': codec = 'DTS Audio'
                    elif codec == 'ALAC': codec = 'Apple Lossless (ALAC)'
                    
                    sr = int(a.get('sample_rate', 0)) / 1000
                    bits = a.get('bits_per_raw_sample') or a.get('bits_per_sample') or '16'
                    
                    if 'DSD' in codec:
                        caption += f"\n🎧 {codec} • 1-Bit - {sr}kHz"
                    else:
                        caption += f"\n🎧 {codec} • {bits}Bit - {sr}kHz"
                    
                return caption
            except Exception:
                return f"`{file_name}`"

        async def get_audio_metadata(file_path):
            try:
                import json, math, os
                cmd = ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", str(file_path)]
                proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                stdout, _ = await proc.communicate()
                info = json.loads(stdout)
                
                duration = math.ceil(float(info.get('format', {}).get('duration', 0)))
                
                all_tags = {}
                for s in info.get('streams', []):
                    if s.get('codec_type') == 'audio':
                        for k, v in s.get('tags', {}).items():
                            all_tags[k.lower()] = str(v).strip()
                            
                for k, v in info.get('format', {}).get('tags', {}).items():
                    all_tags[k.lower()] = str(v).strip()
                    
                title = all_tags.get('title') or all_tags.get('©nam') or file_path.name
                
                artist = None
                for k in ['artist', 'album_artist', 'albumartist', 'performer', 'author', 'composer', '©art', 'aart']:
                    if k in all_tags:
                        artist = all_tags[k]
                        break
                        
                if not artist:
                    for k, v in all_tags.items():
                        if 'artist' in k or 'author' in k:
                            artist = v
                            break
                            
                if not artist:
                    artist = "Unknown Artist"
                
                cover_path = str(file_path) + "_cover.jpg"
                c_cmd = ["ffmpeg", "-y", "-i", str(file_path), "-an", "-vcodec", "copy", cover_path]
                c_proc = await asyncio.create_subprocess_exec(*c_cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                await c_proc.communicate()
                
                if not os.path.exists(cover_path) or os.path.getsize(cover_path) == 0:
                    c_cmd = ["ffmpeg", "-y", "-i", str(file_path), "-an", "-vframes", "1", cover_path]
                    c_proc = await asyncio.create_subprocess_exec(*c_cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                    await c_proc.communicate()
                    
                if not os.path.exists(cover_path) or os.path.getsize(cover_path) == 0:
                    cover_path = None
                    
                return {"duration": duration, "performer": artist, "title": title, "thumb": cover_path}
            except Exception:
                return {}

        async def _pick_editor_uploader(target_chat_id, fsize, is_prem, uclient_ref):
            if fsize > (1980 * 1024 * 1024) and is_prem:
                if uclient_ref and getattr(uclient_ref, "is_connected", False):
                    return uclient_ref, False
            loads = globals().get("_HYPER_WORK_LOADS") or {}
            for pool_bots in (USER_TASK_BOTS.get(uid, []), USER_STREAM_BOTS.get(uid, [])):
                for b in sorted(list(pool_bots), key=lambda c: loads.get(id(c), 0)):
                    try:
                        if not getattr(b, "is_connected", False):
                            await b.connect()
                        await b.get_chat(target_chat_id)
                        return b, True
                    except Exception:
                        pass
            try:
                await app.get_chat(target_chat_id)
                return app, True
            except Exception:
                if uclient_ref and getattr(uclient_ref, "is_connected", False):
                    return uclient_ref, False
            return app, True
        
        try:
            status_msg = await app.send_message(uid, f"⚙️ **Media Editor Task Started!**\n\n📄 **Target:** `{new_name}`\n⏳ **Phase:** Downloading sources...")
            EDITOR_UI_STATE[task_uuid]["status_msg_id"] = status_msg.id
            
            if thumb_b64:
                try:
                    thumb_data = base64.b64decode(thumb_b64.split(",")[1] if "," in thumb_b64 else thumb_b64)
                    thumb_path = temp_dir / "thumb.jpg"
                    with open(thumb_path, "wb") as f:
                        f.write(thumb_data)
                except Exception as e:
                    logger.warning(f"Thumb decode failed: {e}")

            # DOWNLOAD EXTERNAL TRACKS
            EDITOR_UI_STATE[task_uuid]["phase"] = "Downloading"
            for idx, track in enumerate(config):
                if track.get("type") in ["ext_audio", "ext_sub"]:
                    ext_path = temp_dir / f"ext_track_{idx}_{track['type']}.dat"
                    if track.get("b64"):
                        try:
                            b64_data = track["b64"].split(",")[1] if "," in track["b64"] else track["b64"]
                            with open(ext_path, "wb") as f:
                                f.write(base64.b64decode(b64_data))
                        except Exception: pass
                    elif track.get("url"):
                        ext_link = track["url"]
                        try:
                            if _is_tg_link(ext_link):
                                eparsed = _parse_source_link(ext_link)
                                wp, _ = await _get_working_tg_pool(uid, eparsed["chat_id"], eparsed["msg_id"])
                                eclient = wp[0] if wp else app
                                emsg = await get_client_msg(eclient, eparsed["chat_id"], eparsed["msg_id"])
                                await hyper_download_media(eclient, emsg, file_name=str(ext_path), user_id=uid)
                            else:
                                await full_download_http(ext_link, str(ext_path), task_uuid=task_uuid)
                        except Exception: pass
                    if ext_path.exists():
                        track["local_path"] = str(ext_path)

            # 🟢 DOWNLOAD MAIN FILE (WITH SMART STITCHING ENGINE FOR .001 & BATCH RANGES)
            is_tg = _is_tg_link(link)
            if is_tg:
                parsed = _parse_source_link(link)
                chat_id = parsed["chat_id"]
                start_id = parsed["msg_id"]
                end_id = parsed.get("msg_id_end")
                
                working_pool, _ = await _get_working_tg_pool(uid, chat_id, start_id)
                client_to_use = working_pool[0] if working_pool else app
                EDITOR_UI_STATE[task_uuid]["fetcher"] = _lbl(client_to_use)
                
                messages_to_stitch = []
                total_bytes = 0
                
                EDITOR_UI_STATE[task_uuid]["phase"] = "Analyzing Split Parts..."
                
                # SCENARIO A: Explicit Range given (e.g. 517544 - 517547)
                if end_id and end_id > start_id:
                    for i in range(start_id, end_id + 1):
                        try:
                            m = await get_client_msg(client_to_use, chat_id, i)
                            doc = m.document or m.video or m.audio
                            if doc:
                                messages_to_stitch.append(m)
                                total_bytes += getattr(doc, "file_size", 0)
                        except Exception: pass
                        
                # SCENARIO B: Single link, but auto-discover if it's a .001 file!
                else:
                    m = await get_client_msg(client_to_use, chat_id, start_id)
                    doc = m.document or m.video or m.audio
                    if doc:
                        messages_to_stitch.append(m)
                        total_bytes += getattr(doc, "file_size", 0)
                        fname = str(getattr(doc, "file_name", "")).lower()
                        
                        if re.search(r'\.001$', fname):
                            curr_id = start_id + 1
                            while True:
                                try:
                                    next_m = await get_client_msg(client_to_use, chat_id, curr_id)
                                    next_doc = next_m.document or next_m.video or next_m.audio
                                    if not next_doc or not re.search(r'\.\d{3}$', str(getattr(next_doc, "file_name", "")).lower()):
                                        break
                                    messages_to_stitch.append(next_m)
                                    total_bytes += getattr(next_doc, "file_size", 0)
                                    curr_id += 1
                                except Exception: break

                if not messages_to_stitch:
                    raise Exception("No valid media found in the provided link or range.")

                num_parts = len(messages_to_stitch)
                EDITOR_UI_STATE[task_uuid]["phase"] = f"Downloading {num_parts} Part{'s' if num_parts > 1 else ''}"
                await safe_tg_edit(status_msg, f"📥 **Downloading & Stitching {num_parts} Part{'s' if num_parts > 1 else ''}...**\n\n📄 `{new_name}`")
                
                # HYPER-DL / MULTI-BOT STITCHING DOWNLOADER
                init_task_transfer(task_uuid, "down", total_bytes)
                if num_parts == 1:
                    ed_dump = upload_chat_id if dest not in ("tg", "gofile") else None
                    ed_thread = upload_thread_id if dest not in ("tg", "gofile") else None
                    await hyper_download_media(
                        client_to_use, messages_to_stitch[0], file_name=str(input_file),
                        user_id=uid, dump_chat=ed_dump, dump_thread_id=ed_thread,
                        progress=progress, progress_args=["down", task_uuid],
                    )
                else:
                    parts_map = []
                    cur_off = 0
                    for m in messages_to_stitch:
                        mdoc = m.document or m.video or m.audio
                        psz = int(getattr(mdoc, "file_size", 0) or 0)
                        if psz > 0:
                            parts_map.append({"msg_id": m.id, "start": cur_off, "end": cur_off + psz, "size": psz})
                            cur_off += psz
                    with open(input_file, "wb") as f_out:
                        downloaded = 0
                        if parts_map and cur_off > 0:
                            async for chunk in parallel_stream_generator(
                                client_to_use, chat_id, parts_map, 0, cur_off, valid_pool=working_pool
                            ):
                                await asyncio.to_thread(f_out.write, chunk)
                                downloaded += len(chunk)
                                try:
                                    if asyncio.iscoroutinefunction(progress):
                                        await progress(downloaded, cur_off, "down", task_uuid)
                                    else:
                                        progress(downloaded, cur_off, "down", task_uuid)
                                except Exception as e:
                                    if "CANCELLED" in str(e).upper():
                                        raise Exception("Download Cancelled by User")
                        else:
                            for msg in messages_to_stitch:
                                async for chunk in client_to_use.stream_media(msg):
                                    await asyncio.to_thread(f_out.write, chunk)
                                    downloaded += len(chunk)
                                    try:
                                        if asyncio.iscoroutinefunction(progress):
                                            await progress(downloaded, total_bytes, "down", task_uuid)
                                        else:
                                            progress(downloaded, total_bytes, "down", task_uuid)
                                    except Exception as e:
                                        if "CANCELLED" in str(e).upper():
                                            raise Exception("Download Cancelled by User")
            else:
                await full_download_http(link, str(input_file), task_uuid=task_uuid)
                
            # 🟢 DYNAMIC BRANCH: ARCHIVE EXTRACTION & TRACK-BY-TRACK UPLOADER
            if is_archive or str(input_file).lower().endswith(('.zip', '.tar', '.gz', '.7z', '.rar')) or re.search(r'\.(zip|7z|rar)\.\d{3}$', link.lower()):
                EDITOR_UI_STATE[task_uuid]["phase"] = "Extracting Archive"
                await safe_tg_edit(status_msg, "🗜 **Unpacking Archive Tracks...**")
                
                extract_dir = temp_dir / "extracted_media"
                extract_dir.mkdir(parents=True, exist_ok=True)
                
                async def unpack_archive():
                    # 🟢 FIX: Use robust 7-Zip engine to handle RAR, 7Z, and heavy Split-ZIPs seamlessly
                    cmd = ["7z", "x", str(input_file), f"-o{extract_dir}", "-y"]
                    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                    await proc.communicate()
                    
                    if proc.returncode != 0:
                        # Fallback to Python's native zip extractor
                        def fallback_unzip():
                            import zipfile
                            with zipfile.ZipFile(input_file, 'r') as zf:
                                zf.extractall(extract_dir)
                        await asyncio.to_thread(fallback_unzip)
                
                try:
                    await unpack_archive()
                except Exception as e:
                    raise Exception(f"Failed to extract archive. Corrupt or unsupported format: {e}")
                
                # 🟢 Gather media and document tracks
                audio_exts = ('.flac', '.mp3', '.m4a', '.wav', '.aac', '.opus', '.ogg', '.alac', '.mka', '.dsf', '.dff', '.ac3', '.eac3', '.dts')
                video_exts = ('.mp4', '.mkv', '.webm', '.avi', '.ts', '.mov', '.m4v')
                doc_exts = ('.txt', '.lrc', '.srt', '.vtt', '.nfo', '.jpg', '.jpeg', '.png', '.pdf')
                
                audio_files = []
                video_files = []
                doc_files = []
                
                for root, _, files in os.walk(extract_dir):
                    for f in sorted(files):
                        f_low = f.lower()
                        p = Path(root) / f
                        if f_low.endswith(audio_exts):
                            audio_files.append(p)
                        elif f_low.endswith(video_exts):
                            video_files.append(p)
                        elif f_low.endswith(doc_exts):
                            doc_files.append(p)
                            
                all_media = audio_files + video_files + doc_files
                if not all_media:
                    raise Exception("No supported audio, video, or document files found inside the archive.")
                    
                total_tracks = len(all_media)
                final_chat_id = uid if dest == "tg" else upload_chat_id
                
                uclient = USER_CLIENTS.get(uid)
                is_premium = False
                if uclient and uclient.is_connected:
                    try:
                        me = uclient.me or await uclient.get_me()
                        is_premium = getattr(me, "is_premium", False)
                    except: pass
                    
                # Process and upload each track cleanly
                for t_idx, track_path in enumerate(all_media, start=1):
                    is_audio = track_path in audio_files
                    is_video = track_path in video_files
                    t_type = "Audio" if is_audio else ("Video" if is_video else "Document")
                    
                    EDITOR_UI_STATE[task_uuid]["phase"] = f"Uploading {t_type} {t_idx}/{total_tracks}"
                    await safe_tg_edit(status_msg, f"☁️ **Uploading {t_type} {t_idx} of {total_tracks}...**\n`{track_path.name}`")
                    
                    if dest == "gofile":
                        url = await upload_to_gofile(str(track_path))
                        await app.send_message(uid, f"✅ **{t_type} {t_idx} Extracted & Uploaded!**\n\n🔗 **GoFile Link:** {url}", disable_web_page_preview=True)
                        try: os.remove(track_path)
                        except Exception: pass
                        continue

                    # Telegram Dynamic Upload Routing & >2GB Fallback
                    file_size = os.path.getsize(track_path)
                    max_size = (3980 * 1024 * 1024) if is_premium else (1980 * 1024 * 1024)
                    
                    upload_client, is_bot = await _pick_editor_uploader(final_chat_id, file_size, is_premium, uclient)
                    EDITOR_UI_STATE[task_uuid]["uploader"] = _lbl(upload_client)
                    
                    if file_size > max_size:
                        total_parts = math.ceil(file_size / max_size)
                        EDITOR_UI_STATE[task_uuid]["phase"] = f"Splitting {t_type} {t_idx}"
                        part_num = 1
                        with open(track_path, 'rb') as f:
                            while True:
                                chunk = f.read(max_size)
                                if not chunk: break
                                part_path = temp_dir / f"{track_path.name}.{part_num:03d}"
                                with open(part_path, 'wb') as pf: pf.write(chunk)
                                EDITOR_UI_STATE[task_uuid]["phase"] = f"Uploading {t_type} {t_idx} Part {part_num}/{total_parts}"
                                init_task_transfer(task_uuid, "up", os.path.getsize(part_path))
                                part_caption = await generate_rich_caption(part_path, part_path.name)
                                async with hyper_upload_lease(upload_client):
                                    await safe_send(
                                        upload_client, uid, final_chat_id, task_uuid, is_bot, upload_client.send_document,
                                        progress=progress, progress_args=["up", task_uuid],
                                        chat_id=final_chat_id, message_thread_id=upload_thread_id,
                                        document=str(part_path), thumb=str(thumb_path) if (thumb_path and thumb_path.exists()) else None,
                                        caption=part_caption
                                    )
                                try: os.remove(part_path)
                                except Exception: pass
                                part_num += 1
                                await asyncio.sleep(1.5)
                        try: os.remove(track_path)
                        except Exception: pass
                    else:
                        extra_kw = {}
                        track_thumb = thumb_path
                        audio_meta = {}
                        
                        # 🟢 FORCE DOCUMENTS IF SELECTED IN UI
                        if upload_mode == "document" or not (is_audio or is_video):
                            caption_text = f"`{track_path.name}`"
                            send_fn = upload_client.send_document
                            doc_key = "document"
                        else:
                            caption_text = await generate_rich_caption(track_path, track_path.name)
                            if is_audio:
                                send_fn = upload_client.send_audio
                                doc_key = "audio"
                                audio_meta = await get_audio_metadata(track_path)
                                extra_kw.update({
                                    "duration": audio_meta.get("duration", 0),
                                    "performer": audio_meta.get("performer", "Unknown Artist"),
                                    "title": audio_meta.get("title", track_path.name)
                                })
                                if not track_thumb and audio_meta.get("thumb"):
                                    track_thumb = Path(audio_meta["thumb"])
                            elif is_video:
                                send_fn = upload_client.send_video
                                doc_key = "video"
                                extra_kw = {"supports_streaming": True}
                        
                        init_task_transfer(task_uuid, "up", file_size)
                        async with hyper_upload_lease(upload_client):
                            await safe_send(
                                upload_client, uid, final_chat_id, task_uuid, is_bot, send_fn,
                                progress=progress, progress_args=["up", task_uuid],
                                chat_id=final_chat_id, message_thread_id=upload_thread_id,
                                thumb=str(track_thumb) if track_thumb else None, 
                                caption=caption_text, **{doc_key: str(track_path)}, **extra_kw
                            )
                        
                        try: os.remove(track_path)
                        except Exception: pass
                        if audio_meta.get("thumb"):
                            try: os.remove(audio_meta["thumb"])
                            except Exception: pass
                        await asyncio.sleep(1.5)
                    
                try: await status_msg.delete()
                except Exception: pass
                await app.send_message(uid, f"✅ **Album/Archive Completed!**\nDelivered {total_tracks} tracks successfully to your selected destination.")
                
                EDITOR_UI_STATE[task_uuid]["done"] = True
                return  # Skip standard MKVToolNix remuxing

            # 🟢 REMUX OR BYPASS (Standard Video vs Audio)
            is_single_audio = str(new_name).lower().endswith(('.flac', '.mp3', '.m4a', '.wav', '.aac', '.opus', '.ogg', '.alac', '.mka', '.dsf', '.dff', '.ac3', '.eac3', '.dts'))

            # 🟢 FIX: TRACK EXTRACTION ENGINE (Rips selected tracks to standalone files!)
            if upload_mode in ["extract_audio", "extract_sub", "extract_video"]:
                EDITOR_UI_STATE[task_uuid]["phase"] = "Extracting Tracks"
                await safe_tg_edit(status_msg, f"⚙️ **Extracting Selected Tracks As-Is...**\n\n📄 `{new_name}`")
                
                extracted_files = []
                for track in config:
                    if track.get("type") in ["ext_audio", "ext_sub"]: continue 
                    
                    idx_str = str(track.get('index', '0'))
                    t_idx = idx_str.replace('v:', '').replace('a:', '').replace('s:', '')
                    t_type = track.get("type", "")
                    codec = track.get("codec", "").lower()
                    
                    if "v" in idx_str: t_type = "video"
                    elif "a" in idx_str: t_type = "audio"
                    elif "s" in idx_str: t_type = "subtitle"
                    
                    if upload_mode == "extract_audio" and t_type != "audio": continue
                    if upload_mode == "extract_sub" and t_type != "subtitle": continue
                    if upload_mode == "extract_video" and t_type != "video": continue
                    
                    # 🟢 FIX: 100% "As-Is" Raw Stream Mapping. Zero conversion.
                    if t_type == "audio":
                        ext = f".{codec}" if codec in ["aac", "ac3", "eac3", "flac", "mp3", "opus", "dts", "wav"] else ".mka"
                    elif t_type == "subtitle":
                        ext = ".srt" if codec == "subrip" else (".ass" if codec == "ass" else ".vtt")
                    else:
                        ext = ".mkv" # Safest native container for raw video chunks without transcoding
                        
                    out_name = f"Track_{t_idx}_{sanitize_filename(new_name)}{ext}"
                    out_path = temp_dir / out_name
                    
                    # -c copy ensures bit-for-bit extraction with no re-encoding
                    ex_cmd = ["ffmpeg", "-y", "-i", str(input_file), "-map", f"0:{t_idx}", "-c", "copy", str(out_path)]
                    proc = await asyncio.create_subprocess_exec(*ex_cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                    await proc.communicate()
                    
                    if out_path.exists(): extracted_files.append(out_path)
                
                if not extracted_files: 
                    raise Exception(f"No tracks matched your extraction choice ({upload_mode}).")
                    
                total_tracks = len(extracted_files)
                
                final_chat_id = uid if dest == "tg" else upload_chat_id
                uclient = USER_CLIENTS.get(uid)
                is_premium = False
                if uclient and uclient.is_connected:
                    try:
                        me = uclient.me or await uclient.get_me()
                        is_premium = getattr(me, "is_premium", False)
                    except: pass
                    
                for i, ex_file in enumerate(extracted_files, start=1):
                    EDITOR_UI_STATE[task_uuid]["phase"] = f"Uploading Track {i}/{total_tracks}"
                    await safe_tg_edit(status_msg, f"☁️ **Uploading Extracted Track {i} of {total_tracks}...**\n`{ex_file.name}`")
                    
                    if dest == "gofile":
                        url = await upload_to_gofile(str(ex_file))
                        await app.send_message(uid, f"✅ **Track {i} Extracted & Uploaded!**\n\n🔗 **GoFile Link:** {url}", disable_web_page_preview=True)
                        try: os.remove(ex_file)
                        except Exception: pass
                        continue

                    file_size = os.path.getsize(ex_file)
                    max_size = (3980 * 1024 * 1024) if is_premium else (1980 * 1024 * 1024)
                    
                    upload_client, is_bot = await _pick_editor_uploader(final_chat_id, file_size, is_premium, uclient)
                    EDITOR_UI_STATE[task_uuid]["uploader"] = _lbl(upload_client)
                    
                    if file_size > max_size:
                        total_parts = math.ceil(file_size / max_size)
                        EDITOR_UI_STATE[task_uuid]["phase"] = f"Splitting Track {i} into {total_parts} parts"
                        part_num = 1
                        with open(ex_file, 'rb') as f:
                            while True:
                                chunk = f.read(max_size)
                                if not chunk: break
                                part_path = temp_dir / f"{ex_file.name}.{part_num:03d}"
                                with open(part_path, 'wb') as pf: pf.write(chunk)
                                EDITOR_UI_STATE[task_uuid]["phase"] = f"Uploading Track {i} Part {part_num}/{total_parts}"
                                init_task_transfer(task_uuid, "up", os.path.getsize(part_path))
                                part_caption = await generate_rich_caption(part_path, part_path.name)
                                async with hyper_upload_lease(upload_client):
                                    await safe_send(
                                        upload_client, uid, final_chat_id, task_uuid, is_bot, upload_client.send_document,
                                        progress=progress, progress_args=["up", task_uuid],
                                        chat_id=final_chat_id, message_thread_id=upload_thread_id,
                                        document=str(part_path), thumb=str(thumb_path) if (thumb_path and thumb_path.exists()) else None,
                                        caption=part_caption
                                    )
                                try: os.remove(part_path)
                                except Exception: pass
                                part_num += 1
                                await asyncio.sleep(1.5)
                        try: os.remove(ex_file)
                        except Exception: pass
                    else:
                        is_audio_file = str(ex_file).lower().endswith(('.flac', '.mp3', '.m4a', '.wav', '.aac', '.opus', '.ogg'))
                        if upload_mode == "extract_audio" and is_audio_file:
                            send_fn = upload_client.send_audio
                            doc_key = "audio"
                            audio_meta = await get_audio_metadata(ex_file)
                            extra_kwargs = {
                                "duration": audio_meta.get("duration", 0), "performer": audio_meta.get("performer", "Unknown Artist"),
                                "title": audio_meta.get("title", ex_file.name), "thumb": str(thumb_path) if (thumb_path and thumb_path.exists()) else audio_meta.get("thumb")
                            }
                        else:
                            send_fn = upload_client.send_document
                            doc_key = "document"
                            extra_kwargs = {"thumb": str(thumb_path) if (thumb_path and thumb_path.exists()) else None}
                            
                        cap = await generate_rich_caption(ex_file, ex_file.name)
                        init_task_transfer(task_uuid, "up", file_size)
                        async with hyper_upload_lease(upload_client):
                            await safe_send(upload_client, uid, final_chat_id, task_uuid, is_bot, send_fn, progress=progress, progress_args=["up", task_uuid], chat_id=final_chat_id, message_thread_id=upload_thread_id, caption=cap, **{doc_key: str(ex_file)}, **extra_kwargs)
                        try: os.remove(ex_file)
                        except Exception: pass
                    
                EDITOR_UI_STATE[task_uuid]["done"] = True
                await safe_tg_edit(status_msg, f"✅ **Extraction Completed!**\nDelivered {total_tracks} tracks.")
                return

            if is_single_audio:
                EDITOR_UI_STATE[task_uuid]["phase"] = "Processing Audio"
                await safe_tg_edit(status_msg, f"⚙️ **Processing Audio File (Preserving Tags)...**\n\n📄 `{new_name}`")
                
                # Re-apply cleaned global tags; empty values explicitly clear existing metadata fields.
                metadata_args = []
                for key, value in global_tags.items():
                    if re.fullmatch(r"[A-Za-z0-9_.-]+", key):
                        metadata_args.extend(["-metadata", f"{key}={clean_media_text(value)}"])
                if metadata_args:
                    ffmpeg_cmd = [
                        "ffmpeg", "-y", "-i", str(input_file),
                        "-c", "copy",
                        *metadata_args,
                        str(output_file)
                    ]
                    proc = await asyncio.create_subprocess_exec(*ffmpeg_cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                    await proc.communicate()
                else:
                    shutil.copy(str(input_file), str(output_file))
            else:
                EDITOR_UI_STATE[task_uuid]["phase"] = "Remuxing"
                await safe_tg_edit(status_msg, f"⚙️ **Remuxing Tracks (MKVToolNix)...**\n\n📄 `{new_name}`")
                await process_remux(str(input_file), str(output_file), config, global_tags)
            
            # 🟢 PRE-PROBE INTact MEDIA HERE (Before Zipping/Splitting)
            intact_media_info = None
            try:
                import json
                cmd = ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", str(output_file)]
                proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                stdout, _ = await proc.communicate()
                intact_media_info = json.loads(stdout)
            except:
                pass
            
            # ZIP COMPRESSION
            if upload_mode == "zip":
                EDITOR_UI_STATE[task_uuid]["phase"] = "Zipping"
                await safe_tg_edit(status_msg, f"🗜 **Zipping Media...**\n\n📄 `{new_name}.zip`")
                zip_path = str(output_file) + ".zip"
                
                def create_stored_zip():
                    with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_STORED) as zf:
                        zf.write(output_file, arcname=output_file.name)
                        
                await asyncio.to_thread(create_stored_zip)
                try: os.remove(output_file)
                except Exception: pass
                output_file = Path(zip_path)
                new_name = output_file.name

            if dest == "gofile":
                EDITOR_UI_STATE[task_uuid]["phase"] = "Uploading"
                await safe_tg_edit(status_msg, "☁️ **Uploading to GoFile...**")
                url = await upload_to_gofile(str(output_file))
                await status_msg.delete()
                await app.send_message(uid, f"✅ **Media Editor Completed!**\n\n🔗 **GoFile Link:** {url}", disable_web_page_preview=True)
            else:
                # 🟢 2. SMART UPLOAD ROUTING (Stream Bots -> Main Bot -> User)
                final_chat_id = uid if dest == "tg" else upload_chat_id
                
                uclient = USER_CLIENTS.get(uid)
                is_premium = False
                if uclient and uclient.is_connected:
                    try:
                        me = uclient.me or await uclient.get_me()
                        is_premium = getattr(me, "is_premium", False)
                    except: pass

                file_size = os.path.getsize(output_file)
                max_size = (3980 * 1024 * 1024) if is_premium else (1980 * 1024 * 1024)
                needs_split = file_size > max_size
                
                upload_client, is_bot = await _pick_editor_uploader(final_chat_id, file_size, is_premium, uclient)
                EDITOR_UI_STATE[task_uuid]["uploader"] = _lbl(upload_client)
                total_parts = math.ceil(file_size / max_size)
                final_thumb = str(thumb_path) if (thumb_path and thumb_path.exists()) else None

                # 🟢 3. MULTI-PART SPLIT UPLOAD
                if total_parts > 1:
                    EDITOR_UI_STATE[task_uuid]["phase"] = f"Splitting into {total_parts} parts"
                    await safe_tg_edit(status_msg, f"✂️ **Splitting into {total_parts} Parts...**\n({_pretty_bytes(file_size)})")
                    
                    part_num = 1
                    with open(output_file, 'rb') as f:
                        while True:
                            chunk = f.read(max_size)
                            if not chunk: break
                                
                            part_path = temp_dir / f"{new_name}.{part_num:03d}"
                            with open(part_path, 'wb') as pf: pf.write(chunk)
                                
                            EDITOR_UI_STATE[task_uuid]["phase"] = f"Uploading Part {part_num}/{total_parts}"
                            await safe_tg_edit(status_msg, f"☁️ **Uploading Part {part_num} of {total_parts}...**")
                            
                            # Generate rich caption for parts
                            part_caption = await generate_rich_caption(part_path, part_path.name, pre_probed_info=intact_media_info)
                            init_task_transfer(task_uuid, "up", os.path.getsize(part_path))
                            
                            async with hyper_upload_lease(upload_client):
                                await safe_send(
                                    upload_client, uid, final_chat_id, task_uuid, is_bot, upload_client.send_document, 
                                    progress=progress, progress_args=["up", task_uuid],
                                    chat_id=final_chat_id, message_thread_id=upload_thread_id,
                                    document=str(part_path), thumb=final_thumb,
                                    caption=part_caption
                                )
                            try: os.remove(part_path)
                            except Exception: pass
                            part_num += 1
                            await asyncio.sleep(1.5)
                # 🟢 4. SINGLE FILE UPLOAD
                else:
                    EDITOR_UI_STATE[task_uuid]["phase"] = "Uploading"
                    await safe_tg_edit(status_msg, f"☁️ **Uploading Media...**\n*(Mode: {upload_mode.title()})*")
                    
                    # 🟢 THE FIX: Smart Routing for Audio vs Video with Native Metadata
                    is_video = str(output_file).lower().endswith(('.mp4', '.mkv', '.webm', '.avi', '.ts'))
                    is_audio = str(output_file).lower().endswith(('.flac', '.mp3', '.m4a', '.wav', '.aac', '.opus', '.ogg', '.alac', '.mka', '.dsf', '.dff', '.ac3', '.eac3', '.dts'))
                    
                    extra_kwargs = {}
                    track_thumb = final_thumb
                    audio_meta = {}

                    if upload_mode == "video":
                        if is_audio:
                            send_fn = upload_client.send_audio
                            doc_key = "audio"
                            audio_meta = await get_audio_metadata(output_file)
                            extra_kwargs.update({
                                "duration": audio_meta.get("duration", 0),
                                "performer": audio_meta.get("performer", "Unknown Artist"),
                                "title": audio_meta.get("title", output_file.name)
                            })
                            if not track_thumb and audio_meta.get("thumb"):
                                track_thumb = audio_meta["thumb"]
                        else:
                            send_fn = upload_client.send_video
                            doc_key = "video"
                            extra_kwargs = {"supports_streaming": True}
                    else:
                        send_fn = upload_client.send_document
                        doc_key = "document"
                    
                    # Generate rich caption for single file
                    final_caption = await generate_rich_caption(output_file, new_name, pre_probed_info=intact_media_info)
                    init_task_transfer(task_uuid, "up", file_size)
                        
                    async with hyper_upload_lease(upload_client):
                        await safe_send(
                            upload_client, uid, final_chat_id, task_uuid, is_bot, send_fn,
                            progress=progress, progress_args=["up", task_uuid],
                            chat_id=final_chat_id, message_thread_id=upload_thread_id,
                            thumb=str(track_thumb) if track_thumb else None, 
                            caption=final_caption, **{doc_key: str(output_file)}, **extra_kwargs
                        )
                    
                    if audio_meta.get("thumb"):
                        try: os.remove(audio_meta["thumb"])
                        except Exception: pass

                try: await status_msg.delete()
                except Exception: pass

                if str(final_chat_id) != str(uid):
                    await app.send_message(uid, f"✅ **Media Editor Completed!**\nFile `{new_name}` uploaded successfully.")
                    
            EDITOR_UI_STATE[task_uuid]["done"] = True
            log_file_result("editor", uid, task_uuid, "editor-input", None, new_name, "SUCCESS")
        except asyncio.CancelledError:
            # 🟢 Cleanly handle the kill signal
            EDITOR_UI_STATE[task_uuid]["phase"] = "Cancelled"
            EDITOR_UI_STATE[task_uuid]["error"] = "Cancelled by User"
            EDITOR_UI_STATE[task_uuid]["done"] = True
            log_file_result("editor", uid, task_uuid, "editor-input", None, new_name, "CANCELLED", "cancelled by user")
            try: await app.send_message(uid, f"🚫 **Task Cancelled:** `{new_name}`")
            except: pass
        except Exception as e:
            phase = EDITOR_UI_STATE.get(task_uuid, {}).get("phase", "unknown")
            EDITOR_UI_STATE[task_uuid]["phase"] = "Failed"
            EDITOR_UI_STATE[task_uuid]["error"] = str(e)
            EDITOR_UI_STATE[task_uuid]["done"] = True
            log_file_result("editor", uid, task_uuid, "editor-input", None, new_name, "FAILED", f"phase={phase}; {type(e).__name__}: {e}")
            logger.error(f"Media editor task {task_uuid} failed during {phase} for user {uid}: {e}", exc_info=True)
            try: await app.send_message(uid, f"❌ **Media Editor Failed:**\n`{str(e)}`")
            except: pass
        finally:
            PROGRESS.pop(f"{task_uuid}:down", None)
            PROGRESS.pop(f"{task_uuid}:up", None)
            await asyncio.to_thread(shutil.rmtree, str(temp_dir), True)
            EDITOR_ACTIVE_TASKS.pop(task_uuid, None) # Remove from active list
            
    # 🟢 Register the task so it can be cancelled
    task_obj = asyncio.create_task(background_editor())
    EDITOR_ACTIVE_TASKS[task_uuid] = {"task": task_obj, "user_id": uid}
    
    return web.json_response({"status": "success", "task_uuid": task_uuid})

# ==============================================================================
# --- PER-SITE COOKIES API ---
# ==============================================================================
async def _api_cookies_status(request):
    cookies_doc = await db.get_all_cookies()
    return web.json_response({
        "terabox": bool(cookies_doc.get("terabox")),
        "hxfile": bool(cookies_doc.get("hxfile")),
        "youtube": bool(cookies_doc.get("youtube"))
    })

def _get_cookie_filename(site):
    if site == "terabox": return "terabox.txt"
    if site == "hxfile": return "hxfile.txt"
    if site == "youtube": return "cookies.txt"
    return f"{site}.txt"

async def _api_cookies_upload(request):
    data = await request.post()
    site = data.get("site")
    file_field = data.get("file")
    if not site or not file_field:
        return web.Response(status=400, text="Missing site or file payload")

    content = file_field.file.read().decode("utf-8", errors="ignore")
    await db.save_cookie_file(site, content)

    filename = _get_cookie_filename(site)
    with open(filename, "w", encoding="utf-8") as f:
        f.write(content)

    return web.json_response({"status": "success"})

async def _api_cookies_delete(request):
    data = await request.post()
    site = data.get("site")
    if not site:
        return web.Response(status=400, text="Missing site identifier")

    await db.delete_cookie_file(site)
    
    filename = _get_cookie_filename(site)
    import os
    if os.path.exists(filename):
        try: os.remove(filename)
        except Exception: pass

    return web.json_response({"status": "success"})

WEB_RUNNER = None

async def start_koyeb_health_check(host: str = "0.0.0.0"):
    if web is None: return
    global PORT
    
    # 🟢 FIX: 500MB Payload Limit for High-Res Audio/Thumbnails
    app_web = web.Application(
        client_max_size=1024**2 * 500,
        middlewares=[_api_diagnostics_middleware, _web_auth_middleware, _stream_activity_middleware],
    )
    
    _boot_id = str(int(BOT_START_TIME))

    async def _health_check_handler(request):
        return web.Response(
            text="OK",
            content_type="text/plain",
            status=200,
            headers={"X-Boot-Id": _boot_id, "Cache-Control": "no-store"},
        )

    # Core & Dashboard
    app_web.router.add_get("/", _dashboard_ui_handler)
    app_web.router.add_get("/health", _health_check_handler)
    app_web.router.add_get("/manifest.json", _manifest_handler)
    app_web.router.add_get("/logo.svg", _logo_svg_handler)
    app_web.router.add_get("/sw.js", _sw_handler)
    
    # Stats & Logs
    app_web.router.add_get("/api/stats", _api_stats_handler)
    app_web.router.add_get("/api/logs", _api_logs_handler)
    app_web.router.add_get("/api/logs/download", _api_download_log_handler)
    app_web.router.add_post("/api/logs/clear", _api_clear_logs_handler)
    app_web.router.add_get("/api/network", _api_network_stats)
    app_web.router.add_post("/api/network/clear", _api_network_clear)
    app_web.router.add_get("/api/sos", _api_sos_handler)
    app_web.router.add_get("/api/speedtest", _api_speedtest_handler)
    
    # Auth & Settings
    app_web.router.add_post("/api/auth/login", _api_login_handler)
    app_web.router.add_post("/api/auth/forgot", _api_forgot_password_handler)
    app_web.router.add_post("/api/auth/reset", _api_reset_password_handler)
    app_web.router.add_post("/api/auth/logout", _api_logout_handler)
    app_web.router.add_post("/api/auth/stream-link", _api_stream_link_handler)
    app_web.router.add_post("/api/auth/password", _api_password_handler)
    app_web.router.add_get("/api/settings/tokens", _api_get_worker_tokens)
    app_web.router.add_post("/api/settings/tokens", _api_save_worker_tokens)
    app_web.router.add_get("/api/settings/bots/roster", _api_bots_roster)
    app_web.router.add_post("/api/settings/bots/auto_promote", _api_bots_set_auto_promote)
    app_web.router.add_post("/api/settings/bots/check_admin", _api_bots_check_admin)
    app_web.router.add_post("/api/settings/bots/promote", _api_bots_promote)
    app_web.router.add_get("/api/settings/branding", _api_get_branding)
    app_web.router.add_post("/api/settings/branding", _api_save_branding)
    app_web.router.add_post("/api/i18n/translate", _api_i18n_translate)
    
    # Telegram Connect
    app_web.router.add_post("/api/tg_qr/start", _api_tg_qr_start)
    app_web.router.add_get("/api/tg_qr/check", _api_tg_qr_check)
    app_web.router.add_post("/api/tg_qr/verify_2fa", _api_tg_qr_verify_2fa)
    app_web.router.add_post("/api/tg/send_code", _api_tg_send_code)
    app_web.router.add_post("/api/tg/verify", _api_tg_verify_code)
    app_web.router.add_post("/api/tg/verify_2fa", _api_tg_verify_2fa)
    app_web.router.add_post("/api/tg/logout", _api_tg_logout)
    
    # Media & Streams
    app_web.router.add_get("/api/chats", _api_chats_handler)
    app_web.router.add_get("/api/topics", _api_topics_handler)
    app_web.router.add_get("/api/cookies", _api_cookies_status)
    app_web.router.add_post("/api/cookies/upload", _api_cookies_upload)
    app_web.router.add_post("/api/cookies/delete", _api_cookies_delete)
    app_web.router.add_post("/api/mediainfo", _api_mediainfo_web_handler)
    app_web.router.add_post("/api/spectrogram", _api_spectrogram_web_handler)
    app_web.router.add_get("/api/media_probe", _api_media_probe_handler)
    app_web.router.add_get("/api/playlist", _api_playlist_handler)
    app_web.router.add_get("/api/stream", _api_stream_handler)
    app_web.router.add_get("/api/direct_stream", _api_direct_stream_handler)
    app_web.router.add_get("/api/tg_stream", _api_tg_stream_handler)
    app_web.router.add_get("/api/subtitles", _api_subtitles_handler)
    app_web.router.add_get("/api/cover", _api_cover_handler)
    
    # Tasks & Watchers
    app_web.router.add_post("/api/task/add", _api_add_task)
    app_web.router.add_post("/api/task/cancel", _api_cancel_task)
    app_web.router.add_post("/api/watcher/add", _api_add_watcher)
    app_web.router.add_post("/api/watcher/cancel", _api_cancel_watcher)
    
    # Editor & Proxies
    app_web.router.add_post("/api/edit_media", _api_edit_media_handler)
    app_web.router.add_get("/api/editor_progress", _api_editor_progress)
    app_web.router.add_get("/api/editor_active", _api_editor_active_tasks)
    app_web.router.add_post("/api/editor_cancel", _api_editor_cancel)
    app_web.router.add_get("/api/bg", _api_bg_proxy)
    app_web.router.add_get("/api/proxy/country", _api_proxy_country)
    app_web.router.add_get("/api/proxy/wiki", _api_proxy_wiki)
    app_web.router.add_get("/api/chat_details", _api_chat_details_handler)
    
    # Admin Controls API (STRICT Owner/Admin ONLY — Sudo hard-blocked by middleware & checks)
    async def _api_admin_get_users(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)

        effective_admins, effective_sudos, approved, _ = await db.get_access_control()
        users_dict = {}
        for x in approved:
            users_dict[int(x)] = "User"
        for x in effective_sudos:
            users_dict[int(x)] = "Sudo"
        for x in effective_admins:
            users_dict[int(x)] = "Owner" if db.is_owner(x) else "Admin"

        user_data_list = []
        for a_id, role in users_dict.items():
            user_doc = await db.col.find_one({"id": a_id}) or {}
            perms = await db.get_user_permissions(a_id)
            st_cfg = await db.get_user_storage_config(a_id)
            bk_cfg = await db.get_user_backup_config(a_id)
            pools = st_cfg.get("pools") or {}
            all_shards = [sh for plist in pools.values() for sh in plist]
            w_count = await db.db.watchers.count_documents({"user_id": a_id})
            ed_count = sum(1 for t in EDITOR_ACTIVE_TASKS.values() if int(t.get("user_id", 0)) == a_id)

            user_data_list.append({
                "id": a_id,
                "name": user_doc.get("name", "Unknown User"),
                "role": role,
                "is_owner": db.is_owner(a_id),
                "suspended": bool(perms.get("suspended", False)),
                "permissions": perms,
                "tg_session_active": bool(user_doc.get("session")),
                "active_tasks": len(ACTIVE_PROCESSES.get(a_id, {})),
                "queued_tasks": len(TASK_QUEUE.get(a_id, [])),
                "editor_tasks": ed_count,
                "watchers_count": w_count,
                "storage": {
                    "shared_mode": bool(st_cfg.get("shared_mode", False)),
                    "shard_count": len(all_shards),
                    "used_mb": round(sum(float(s.get("used_mb", 0.0)) for s in all_shards), 1),
                    "full_shards": sum(1 for s in all_shards if s.get("status") == "full"),
                },
                "backup_enabled": bool(bk_cfg.get("enabled", False)),
                "backup_interval_hours": float(bk_cfg.get("interval_hours", 4.0)),
            })

        return web.json_response({"status": "success", "users": user_data_list, "caller_is_owner": db.is_owner(uid)})

    async def _api_admin_add_user(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        try:
            target = int(data.get("target_id", 0))
        except (TypeError, ValueError):
            return web.json_response({"status": "error", "message": "Invalid target user ID."}, status=400)
        if target <= 0:
            return web.json_response({"status": "error", "message": "Invalid target user ID."}, status=400)

        role = str(data.get("role", "User")).strip()
        if role not in ("User", "Sudo", "Admin"):
            return web.json_response({"status": "error", "message": "Role must be User, Sudo, or Admin."}, status=400)
        if db.is_owner(target):
            return web.json_response({"status": "error", "message": "Cannot modify the Primary Owner's role."}, status=403)
        if not db.is_owner(uid) and (role == "Admin" or await db.is_user_admin(target)):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can assign or change Admin roles."}, status=403)

        try:
            await db.add_approved_user(target, role)
        except PermissionError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=403)
        return web.json_response({"status": "success", "message": f"User {target} assigned as {role}."})

    async def _api_admin_remove_user(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        try:
            target = int(data.get("target_id", 0))
        except (TypeError, ValueError):
            return web.json_response({"status": "error", "message": "Invalid target user ID."}, status=400)

        if target == uid:
            return web.json_response({"status": "error", "message": "You cannot remove yourself."}, status=400)
        if db.is_owner(target):
            return web.json_response({"status": "error", "message": "Cannot remove the Primary Owner."}, status=403)
        if await db.is_user_admin(target) and not db.is_owner(uid):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can remove another Admin."}, status=403)

        try:
            await db.remove_user_access(target)
        except PermissionError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=403)

        purge_session = bool(data.get("purge_session", False))
        summary = await force_disconnect_user_runtime(target, stop_watchers=True, purge_sessions=purge_session)
        return web.json_response({
            "status": "success",
            "message": f"User {target} removed and disconnected.",
            "disconnected": summary,
        })

    async def _api_admin_set_user_permissions(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        try:
            target = int(data.get("target_id", 0))
        except (TypeError, ValueError):
            return web.json_response({"status": "error", "message": "Invalid target_id."}, status=400)
        if target <= 0 or db.is_owner(target):
            return web.json_response({"status": "error", "message": "Cannot restrict the Primary Owner."}, status=403)
        if await db.is_user_admin(target) and not db.is_owner(uid):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can restrict another Admin."}, status=403)

        updates = data.get("permissions") if isinstance(data.get("permissions"), dict) else data
        try:
            perms = await db.set_user_permissions(target, updates)
        except PermissionError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=403)

        # Enforce restrictions immediately on running jobs/sessions
        killed = {}
        if perms.get("suspended"):
            killed = await force_disconnect_user_runtime(target, stop_watchers=True, purge_sessions=False)
        else:
            if not perms.get("allow_dl", True):
                killed["tasks"] = await force_cancel_all_user_tasks(target)
            if not perms.get("allow_watch", True):
                killed["watchers_stopped"] = await force_stop_all_user_watchers(target)

        return web.json_response({
            "status": "success",
            "target_id": target,
            "permissions": perms,
            "enforced": killed,
        })

    async def _api_admin_kill_user(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        target = int(data.get("target_id", 0))
        if target <= 0:
            return web.json_response({"status": "error", "message": "Invalid target_id."}, status=400)
        if not db.is_owner(uid) and (db.is_owner(target) or (await db.is_user_admin(target) and target != uid)):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can kill the Owner or another Admin."}, status=403)
        summary = await force_disconnect_user_runtime(
            target,
            stop_watchers=bool(data.get("stop_watchers", True)),
            purge_sessions=bool(data.get("purge_session", False)),
        )
        return web.json_response({"status": "success", "target_id": target, "killed": summary})

    async def _api_admin_all_tasks(request):
        """Global Admin overview of ALL users' active DL, queued DL, Editor tasks, and Watchers."""
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)

        name_cache = {}
        async def _uname(u_id: int) -> str:
            if u_id not in name_cache:
                doc = await db.col.find_one({"id": u_id}, {"name": 1}) or {}
                name_cache[u_id] = doc.get("name") or str(u_id)
            return name_cache[u_id]

        active_tasks = []
        for u_id, tasks_map in list(ACTIVE_PROCESSES.items()):
            uname = await _uname(int(u_id))
            for tid, info in list(tasks_map.items()):
                tp = _resolve_task_progress(tid, info)
                active_tasks.append({
                    "task_id": tid,
                    "user_id": int(u_id),
                    "user_name": uname,
                    "name": info.get("source_title") or info.get("item") or "Task",
                    "dest": info.get("dest_title_name", "DM"),
                    "is_watcher": bool(info.get("is_watcher", False)),
                    "batch_current": info.get("current", 0),
                    "batch_total": info.get("total", 0),
                    "phase": tp["phase"],
                    "phase_detail": tp["phase_detail"],
                    "percent": tp["percent"],
                    "speed": tp["speed"],
                    "eta": tp["eta"],
                    "file_current": tp["file_current"],
                    "file_total": tp["file_total"],
                    "current_file": info.get("current_file", ""),
                    "fetcher": info.get("fetcher", ""),
                    "uploader": info.get("uploader", ""),
                })

        queued_tasks = []
        for u_id, qlist in list(TASK_QUEUE.items()):
            uname = await _uname(int(u_id))
            for idx, q in enumerate(list(qlist), start=1):
                queued_tasks.append({
                    "task_id": str(q.get("task_uuid", "")),
                    "user_id": int(u_id),
                    "user_name": uname,
                    "position": idx,
                    "name": str(q.get("source_title") or q.get("link") or "Queued Task")[:100],
                    "dest": str(q.get("dest_title") or "DM"),
                })

        editor_tasks = []
        for tid, tinfo in list(EDITOR_ACTIVE_TASKS.items()):
            u_id = int(tinfo.get("user_id", 0))
            st = EDITOR_UI_STATE.get(tid, {})
            editor_tasks.append({
                "task_id": tid,
                "user_id": u_id,
                "user_name": await _uname(u_id),
                "file_name": st.get("file_name", "Media Task"),
                "phase": st.get("phase", "Running"),
            })

        watchers = []
        async for w in db.db.watchers.find({}):
            u_id = int(w.get("user_id", 0))
            stats = w.get("stats") or {}
            watchers.append({
                "watcher_id": str(w["_id"]),
                "user_id": u_id,
                "user_name": await _uname(u_id),
                "source_id": w.get("source_id"),
                "source": w.get("source_title", str(w.get("source_id"))),
                "dest": w.get("dest_title", str(w.get("dest_id"))),
                "delay": w.get("delay", 3),
                "detected": stats.get("detected", 0),
                "success": stats.get("success", 0),
                "failed": stats.get("failed", 0),
            })

        return web.json_response({
            "status": "success",
            "active_tasks": active_tasks,
            "queued_tasks": queued_tasks,
            "editor_tasks": editor_tasks,
            "watchers": watchers,
        })

    async def _api_admin_cancel_task(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        target_uid = int(data.get("target_user_id", 0))
        task_id = str(data.get("task_id") or "").strip()
        kind = str(data.get("kind") or "dl").strip().lower()
        if not task_id:
            return web.json_response({"status": "error", "message": "Missing task_id."}, status=400)

        if kind == "editor":
            tinfo = EDITOR_ACTIVE_TASKS.get(task_id)
            if tinfo:
                ed_uid = int(tinfo.get("user_id", 0) or target_uid)
                if ed_uid > 0 and ed_uid != uid and not db.is_owner(uid) and (db.is_owner(ed_uid) or await db.is_user_admin(ed_uid)):
                    return web.json_response({"status": "error", "message": "Only the Primary Owner can cancel Owner or Admin jobs."}, status=403)
                t = tinfo.get("task")
                if t and not t.done():
                    t.cancel()
                return web.json_response({"status": "success", "message": f"Editor task {task_id} cancelled."})
            return web.json_response({"status": "error", "message": "Editor task not found."}, status=404)

        if target_uid <= 0:
            for cand_uid, tmap in list(ACTIVE_PROCESSES.items()):
                if task_id in tmap:
                    target_uid = int(cand_uid)
                    break
        if target_uid > 0 and target_uid != uid and not db.is_owner(uid) and (db.is_owner(target_uid) or await db.is_user_admin(target_uid)):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can cancel Owner or Admin jobs."}, status=403)
        if target_uid > 0 and await force_cancel_user_task(target_uid, task_id):
            return web.json_response({"status": "success", "message": f"Cancelled task {task_id} for user {target_uid}."})
        return web.json_response({"status": "error", "message": "Task not found."}, status=404)

    async def _api_admin_cancel_all_tasks(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        target_uid = int(data.get("target_user_id", 0))
        if target_uid <= 0:
            return web.json_response({"status": "error", "message": "Invalid target_user_id."}, status=400)
        if target_uid != uid and not db.is_owner(uid) and (db.is_owner(target_uid) or await db.is_user_admin(target_uid)):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can cancel Owner or Admin jobs."}, status=403)
        res = await force_cancel_all_user_tasks(target_uid)
        return web.json_response({"status": "success", "target_user_id": target_uid, **res})

    async def _api_admin_cancel_watcher(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        target_uid = int(data.get("target_user_id", 0))
        watcher_id = str(data.get("watcher_id") or "").strip()
        if not watcher_id:
            return web.json_response({"status": "error", "message": "Missing watcher_id."}, status=400)
        if target_uid <= 0:
            try:
                wdoc = await db.db.watchers.find_one({"_id": ObjectId(watcher_id)}, {"user_id": 1})
                if wdoc:
                    target_uid = int(wdoc["user_id"])
            except Exception:
                pass
        if target_uid > 0 and target_uid != uid and not db.is_owner(uid) and (db.is_owner(target_uid) or await db.is_user_admin(target_uid)):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can cancel Owner or Admin jobs."}, status=403)
        if target_uid > 0 and await force_stop_user_watcher(target_uid, watcher_id):
            return web.json_response({"status": "success", "message": f"Watcher {watcher_id} stopped for user {target_uid}."})
        return web.json_response({"status": "error", "message": "Watcher not found."}, status=404)

    async def _api_admin_cancel_all_watchers(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Administrator access required."}, status=403)
        data = request.get("json_payload") or await request.json()
        target_uid = int(data.get("target_user_id", 0))
        if target_uid <= 0:
            return web.json_response({"status": "error", "message": "Invalid target_user_id."}, status=400)
        if target_uid != uid and not db.is_owner(uid) and (db.is_owner(target_uid) or await db.is_user_admin(target_uid)):
            return web.json_response({"status": "error", "message": "Only the Primary Owner can cancel Owner or Admin jobs."}, status=403)
        stopped = await force_stop_all_user_watchers(target_uid)
        return web.json_response({"status": "success", "target_user_id": target_uid, "watchers_stopped": stopped})

    _update_lock = asyncio.Lock()

    async def _api_admin_update_status(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        from update import get_current_commit, get_pending_build_changes, _fetch_upstream_from_db

        def _read_status_sync():
            sha, msg = get_current_commit()
            db_repo, db_branch, _, db_webhook = _fetch_upstream_from_db()
            repo = db_repo or os.environ.get("UPSTREAM_REPO", "").strip() or ""
            branch = db_branch or os.environ.get("UPSTREAM_BRANCH", "").strip() or "main"
            webhook_set = bool(db_webhook or os.environ.get("DEPLOY_WEBHOOK_URL", "").strip())
            pending = get_pending_build_changes()
            return sha, msg, repo, branch, webhook_set, pending

        sha, msg, repo, branch, webhook_set, pending = await asyncio.to_thread(_read_status_sync)
        return web.json_response({
            "status": "success",
            "commit": sha,
            "commit_msg": msg,
            "upstream_repo": repo,
            "upstream_branch": branch,
            "deploy_webhook_set": webhook_set,
            "pending_build": pending,
            "updating": _update_lock.locked(),
            "boot_id": _boot_id,
        })

    async def _api_admin_update_branches(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        cfg = await db.db.config.find_one({"_id": "app_settings"}) or {}
        repo = str(data.get("upstream_repo") or cfg.get("upstream_repo") or "").strip()
        token = str(data.get("upstream_token") or cfg.get("upstream_token") or "").strip()
        if not repo:
            return web.json_response({"status": "error", "message": "Enter a repo URL first."}, status=400)

        auth_url = repo
        if token and repo.startswith("https://") and "@" not in repo.split("//", 1)[1]:
            auth_url = repo.replace("https://", f"https://{token}@", 1)

        proc = None
        try:
            git_env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
            proc = await asyncio.create_subprocess_exec(
                "git", "ls-remote", "--heads", auth_url,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=git_env,
                start_new_session=True,
            )
            out, err = await asyncio.wait_for(proc.communicate(), timeout=12)
            if proc.returncode != 0:
                msg = err.decode("utf-8", "ignore").replace(token, "***") if token else err.decode("utf-8", "ignore")
                return web.json_response({"status": "error", "message": msg.strip() or "Failed to list branches."}, status=400)

            branches = []
            for line in out.decode("utf-8", "ignore").splitlines():
                if "\trefs/heads/" in line:
                    branches.append(line.split("\trefs/heads/", 1)[1].strip())
            return web.json_response({"status": "success", "branches": branches})
        except asyncio.TimeoutError:
            if proc is not None and proc.returncode is None:
                try:
                    import signal as _sig
                    os.killpg(proc.pid, _sig.SIGKILL)
                except Exception:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except Exception:
                    pass
            return web.json_response({"status": "error", "message": "Timed out fetching branches."}, status=504)
        except Exception as e:
            if proc is not None and proc.returncode is None:
                try:
                    proc.kill()
                    await proc.wait()
                except Exception:
                    pass
            return web.json_response({"status": "error", "message": str(e)}, status=500)

    async def _api_admin_update_config(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        repo = str(data.get("upstream_repo", "")).strip()
        branch = str(data.get("upstream_branch", "main")).strip() or "main"
        token = str(data.get("upstream_token", "")).strip()
        webhook = str(data.get("deploy_webhook", "")).strip()
        update_fields = {"upstream_repo": repo, "upstream_branch": branch}
        unset_fields = {}
        if token:
            update_fields["upstream_token"] = token
        if data.get("clear_webhook"):
            unset_fields["deploy_webhook"] = ""
        elif webhook:
            if not webhook.startswith(("http://", "https://")):
                return web.json_response({"status": "error", "message": "Deploy webhook must start with http:// or https://."}, status=400)
            update_fields["deploy_webhook"] = webhook
        ops = {"$set": update_fields}
        if unset_fields:
            ops["$unset"] = unset_fields
        await db.db.config.update_one({"_id": "app_settings"}, ops, upsert=True)
        return web.json_response({"status": "success", "message": "Upstream repository settings saved to MongoDB."})

    async def _schedule_web_restart():
        await asyncio.sleep(1.2)
        try:
            if "stop_music_scan" in globals() and MUSIC_STATE.get("scanning"):
                await stop_music_scan(preserve_resume=True)
            if "stop_video_scan" in globals() and VIDEO_STATE.get("scanning"):
                await stop_video_scan(preserve_resume=True)
            if "stop_gdrive_sync" in globals() and GDRIVE_STATE.get("syncing"):
                await stop_gdrive_sync()
            wp = getattr(builtins, "WORKER_POOL", None)
            if wp is not None:
                await asyncio.wait_for(wp.stop(), timeout=3.0)
        except Exception:
            pass
        try:
            if WEB_RUNNER:
                await WEB_RUNNER.cleanup()
        except Exception:
            pass

        # Cleanly close Pyrogram clients so SQLite session files aren't corrupted on exec
        clients_to_stop = []
        if "app" in globals() and app:
            clients_to_stop.append(app)
        for c in list(USER_CLIENTS.values()):
            clients_to_stop.append(c)
        for ka_task in list(_MUSIC_KEEPALIVE_TASKS.values()):
            if ka_task and not ka_task.done():
                ka_task.cancel()
        _MUSIC_KEEPALIVE_TASKS.clear()
        for pw_task in list(_DC_PREWARM_TASKS.values()):
            if pw_task and not pw_task.done():
                pw_task.cancel()
        _DC_PREWARM_TASKS.clear()
        for pool in list(USER_STREAM_BOTS.values()) + list(USER_MUSIC_BOTS.values()) + list(USER_TASK_BOTS.values()):
            clients_to_stop.extend(pool)

        for c in clients_to_stop:
            try:
                if getattr(c, "is_connected", False):
                    await asyncio.wait_for(c.stop(), timeout=3)
            except Exception:
                pass

        # Cleanly close local SQLite catalog caches so WAL flushes before exec
        try:
            if "sqlite_cache" in globals() and sqlite_cache is not None:
                for uid_k in list(sqlite_cache._stores.keys()):
                    sqlite_cache.close_user(uid_k)
        except Exception:
            pass

        # Remove stale/corrupt SQLite session files (bot tokens & user sessions live in env/MongoDB)
        import glob, sys
        for sess_file in glob.glob("*.session*"):
            try:
                os.remove(sess_file)
            except Exception:
                pass

        os.execl(sys.executable, sys.executable, *sys.argv)

    async def _api_admin_update_run(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        if _update_lock.locked():
            return web.json_response({"status": "error", "message": "An update is already running. Please wait."}, status=409)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        auto_restart = bool(data.get("restart", True))
        with_build = bool(data.get("with_build", False))
        from update import run_git_update
        async with _update_lock:
            ok, up_to_date, summary, old_sha, new_sha, changelog = await asyncio.to_thread(
                run_git_update, None, None, with_build
            )
        if not ok:
            return web.json_response({"status": "error", "message": summary}, status=400)
        if up_to_date:
            return web.json_response({
                "status": "success",
                "up_to_date": True,
                "message": summary,
                "old_commit": old_sha,
                "new_commit": new_sha,
                "changelog": "",
                "restarting": False,
            })
        if auto_restart:
            with open(".restart_msg.json", "w", encoding="utf-8") as f:
                json.dump({
                    "broadcast_text": f"🚀 **Bot Updated & Restarted!**\n📦 **{summary}**\n\nThe bot is back online and ready to use."
                }, f)
            asyncio.create_task(_schedule_web_restart())
        return web.json_response({
            "status": "success",
            "up_to_date": False,
            "message": summary,
            "old_commit": old_sha,
            "new_commit": new_sha,
            "changelog": changelog,
            "restarting": auto_restart,
        })

    async def _api_admin_restart(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        from update import get_current_commit
        cur_sha, _ = await asyncio.to_thread(get_current_commit)
        with open(".restart_msg.json", "w", encoding="utf-8") as f:
            json.dump({
                "broadcast_text": f"🔄 **Bot Restarted & Back Online!**\n📌 **Version:** `{cur_sha}`\n\nAll active watchers and tasks have been resumed."
            }, f)
        asyncio.create_task(_schedule_web_restart())
        return web.json_response({"status": "success", "message": "Server restarting..."})

    app_web.router.add_get("/api/admin/users", _api_admin_get_users)
    app_web.router.add_post("/api/admin/users/add", _api_admin_add_user)
    app_web.router.add_post("/api/admin/users/remove", _api_admin_remove_user)
    app_web.router.add_post("/api/admin/users/permissions", _api_admin_set_user_permissions)
    app_web.router.add_post("/api/admin/users/kill", _api_admin_kill_user)
    app_web.router.add_get("/api/admin/tasks/all", _api_admin_all_tasks)
    app_web.router.add_post("/api/admin/tasks/cancel", _api_admin_cancel_task)
    app_web.router.add_post("/api/admin/tasks/cancel-all", _api_admin_cancel_all_tasks)
    app_web.router.add_post("/api/admin/watchers/cancel", _api_admin_cancel_watcher)
    app_web.router.add_post("/api/admin/watchers/cancel-all", _api_admin_cancel_all_watchers)

    # ==========================================================================
    # --- PER-USER MULTI-MONGODB STORAGE POOLS API ---
    # ==========================================================================
    def _public_storage_payload(cfg: dict, perms: dict) -> dict:
        out_pools = {}
        for ptype, shards in (cfg.get("pools") or {}).items():
            items = []
            for s in shards:
                lim = float(s.get("limit_mb") or 512.0)
                used = float(s.get("used_mb") or 0.0)
                items.append({
                    "shard_id": s.get("shard_id"),
                    "label": s.get("label"),
                    "uri_masked": mask_mongo_uri(str(s.get("uri_enc") or "")),
                    "db_name": s.get("db_name"),
                    "limit_mb": lim,
                    "buffer_mb": float(s.get("buffer_mb") or 440.0),
                    "used_mb": round(used, 2),
                    "pct": round(min(100.0, (used / max(1.0, lim)) * 100.0), 1),
                    "status": s.get("status", "active"),
                    "last_stats_ts": s.get("last_stats_ts", 0),
                })
            out_pools[ptype] = items
        return {
            "shared_mode": bool(cfg.get("shared_mode", False)),
            "max_db_shards": int(perms.get("max_db_shards", 10)),
            "allow_core_db_fallback": bool(perms.get("allow_core_db_fallback", False)),
            "pools": out_pools,
        }

    async def _api_storage_get_pools(request):
        uid = request["authenticated_user_id"]
        cfg = await db.get_user_storage_config(uid)
        perms = await db.get_user_permissions(uid)
        return web.json_response({"status": "success", **_public_storage_payload(cfg, perms)})

    async def _api_storage_test_uri(request):
        data = request.get("json_payload") or await request.json()
        uri = str(data.get("uri") or "").strip()
        db_name = str(data.get("db_name") or "").strip()
        res = await test_mongo_uri(uri, db_name=db_name)
        if not res.get("ok"):
            return web.json_response({"status": "error", "message": res.get("error", "Connection failed.")}, status=400)
        return web.json_response({"status": "success", **res})

    async def _api_storage_add_shard(request):
        uid = request["authenticated_user_id"]
        data = request.get("json_payload") or await request.json()
        pool_type = str(data.get("pool_type") or "stremio").strip().lower()
        uri = str(data.get("uri") or "").strip()
        db_name = str(data.get("db_name") or "").strip()
        label = str(data.get("label") or "").strip()
        limit_mb = float(data.get("limit_mb") or 512.0)
        buffer_mb = float(data.get("buffer_mb") or 440.0)

        if pool_type not in ("stremio", "music", "tasks", "shared"):
            return web.json_response({"status": "error", "message": "Invalid pool_type."}, status=400)

        perms = await db.get_user_permissions(uid)
        cfg = await db.get_user_storage_config(uid)
        total_shards = sum(len(v) for v in (cfg.get("pools") or {}).values())
        if not await db.is_user_admin(uid) and total_shards >= int(perms.get("max_db_shards", 10)):
            return web.json_response(
                {"status": "error", "message": f"Maximum MongoDB shard limit ({perms.get('max_db_shards', 10)}) reached."},
                status=400,
            )

        probe = await test_mongo_uri(uri, db_name=db_name or f"destiny_{pool_type}_{uid}")
        if not probe.get("ok"):
            return web.json_response({"status": "error", "message": f"MongoDB test failed: {probe.get('error')}"}, status=400)

        uri_enc = encrypt_mongo_uri(uri)
        shard = await db.add_user_mongo_shard(
            user_id=uid,
            pool_type=pool_type,
            uri_enc=uri_enc,
            db_name=probe["db_name"],
            label=label,
            limit_mb=limit_mb,
            buffer_mb=buffer_mb,
            used_mb=probe["used_mb"],
        )
        # Ensure indexes & trigger background SQLite sync for the new shard
        if pool_type in ("stremio", "shared"):
            asyncio.create_task(db.ensure_video_indexes(user_id=uid))
            asyncio.create_task(db.ensure_gdrive_indexes(user_id=uid))
            if callable(globals().get("reload_user_video_state")):
                asyncio.create_task(reload_user_video_state(uid))
        if pool_type in ("music", "shared"):
            asyncio.create_task(db.ensure_music_indexes(user_id=uid))
            if callable(globals().get("reload_user_music_state")):
                asyncio.create_task(reload_user_music_state(uid))

        new_cfg = await db.get_user_storage_config(uid)
        return web.json_response({
            "status": "success",
            "message": f"Added '{shard['label']}' ({probe['used_mb']} MB / {limit_mb:.0f} MB).",
            "shard_id": shard["shard_id"],
            **_public_storage_payload(new_cfg, perms),
        })

    async def _api_storage_remove_shard(request):
        uid = request["authenticated_user_id"]
        data = request.get("json_payload") or await request.json()
        pool_type = str(data.get("pool_type") or "").strip().lower()
        shard_id = str(data.get("shard_id") or "").strip()
        if not pool_type or not shard_id:
            return web.json_response({"status": "error", "message": "Missing pool_type or shard_id."}, status=400)
        ok = await db.remove_user_mongo_shard(uid, pool_type, shard_id)
        if not ok:
            return web.json_response({"status": "error", "message": "Shard not found."}, status=404)
        if pool_type in ("stremio", "shared") and callable(globals().get("reload_user_video_state")):
            asyncio.create_task(reload_user_video_state(uid))
        if pool_type in ("music", "shared") and callable(globals().get("reload_user_music_state")):
            asyncio.create_task(reload_user_music_state(uid))
        new_cfg = await db.get_user_storage_config(uid)
        perms = await db.get_user_permissions(uid)
        return web.json_response({"status": "success", "message": "Shard removed.", **_public_storage_payload(new_cfg, perms)})

    async def _api_storage_set_mode(request):
        uid = request["authenticated_user_id"]
        data = request.get("json_payload") or await request.json()
        await db.set_user_storage_shared_mode(uid, bool(data.get("shared_mode", False)))
        if callable(globals().get("reload_user_video_state")):
            asyncio.create_task(reload_user_video_state(uid))
        if callable(globals().get("reload_user_music_state")):
            asyncio.create_task(reload_user_music_state(uid))
        new_cfg = await db.get_user_storage_config(uid)
        perms = await db.get_user_permissions(uid)
        return web.json_response({"status": "success", **_public_storage_payload(new_cfg, perms)})

    async def _api_storage_refresh(request):
        uid = request["authenticated_user_id"]
        cfg = await db.get_user_storage_config(uid)
        for ptype, shards in (cfg.get("pools") or {}).items():
            if not shards:
                continue
            pool = await user_storage.get_pool(uid, ptype)
            if pool is not None:
                await pool.refresh_all_stats()
        new_cfg = await db.get_user_storage_config(uid)
        perms = await db.get_user_permissions(uid)
        return web.json_response({"status": "success", "message": "Storage stats refreshed.", **_public_storage_payload(new_cfg, perms)})

    app_web.router.add_get("/api/storage/pools", _api_storage_get_pools)
    app_web.router.add_post("/api/storage/test", _api_storage_test_uri)
    app_web.router.add_post("/api/storage/add", _api_storage_add_shard)
    app_web.router.add_post("/api/storage/remove", _api_storage_remove_shard)
    app_web.router.add_post("/api/storage/mode", _api_storage_set_mode)
    app_web.router.add_post("/api/storage/refresh", _api_storage_refresh)

    # ==========================================================================
    # --- PER-USER SAVED MESSAGES AUTO-BACKUP & RESTORE API ---
    # ==========================================================================
    async def _api_backup_get_config(request):
        uid = request["authenticated_user_id"]
        cfg = await db.get_user_backup_config(uid)
        live = get_user_backup_live_state(uid) if "get_user_backup_live_state" in globals() else {}
        return web.json_response({"status": "success", "backup": cfg, "live": live})

    async def _api_backup_set_config(request):
        uid = request["authenticated_user_id"]
        data = request.get("json_payload") or await request.json()
        cfg = await db.set_user_backup_config(uid, data)
        return web.json_response({"status": "success", "message": "Backup schedule saved.", "backup": cfg})

    async def _api_backup_run_now(request):
        uid = request["authenticated_user_id"]
        if not await db.has_permission(uid, "allow_auto_backup"):
            return web.json_response({"status": "error", "message": "Auto-Backup is disabled on your account."}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        scopes = data.get("scopes") if isinstance(data, dict) else None
        if "start_user_backup_background" in globals():
            started = start_user_backup_background(uid, scopes=scopes, trigger="manual")
            if not started:
                return web.json_response({"status": "success", "running": True, "message": "Backup is already running..."})
            return web.json_response({"status": "success", "running": True, "message": "Backup started in background..."})
        try:
            res = await run_user_backup_now(uid, scopes=scopes, trigger="manual")
            return web.json_response(res)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)

    async def _api_backup_download(request):
        uid = request["authenticated_user_id"]
        raw_scopes = (request.query.get("scopes") or "").strip()
        scopes = [s.strip() for s in raw_scopes.split(",") if s.strip()] or None
        tmp_path = None
        try:
            tmp_path, summary = await build_user_backup_file(uid, scopes=scopes)
            resp = web.StreamResponse(
                status=200,
                headers={
                    "Content-Type": "application/gzip",
                    "Content-Length": str(summary["size_bytes"]),
                    "Content-Disposition": f'attachment; filename="{summary["filename"]}"',
                },
            )
            await resp.prepare(request)
            with open(tmp_path, "rb") as fh:
                while True:
                    chunk = await asyncio.to_thread(fh.read, 128 * 1024)
                    if not chunk:
                        break
                    await resp.write(chunk)
            await resp.write_eof()
            return resp
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    async def _api_backup_telegram_list(request):
        uid = request["authenticated_user_id"]
        try:
            items = await list_user_telegram_backups(uid, limit=20)
            return web.json_response({"status": "success", "backups": items})
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)

    async def _api_backup_restore(request):
        uid = request["authenticated_user_id"]
        try:
            if request.content_type.startswith("multipart/"):
                form = await request.post()
                file_field = form.get("file")
                if not file_field:
                    return web.json_response({"status": "error", "message": "Missing backup .json.gz file."}, status=400)
                gz_bytes = await asyncio.to_thread(file_field.file.read)
                clear_existing = str(form.get("clear_existing", "false")).lower() == "true"
                raw_scopes = str(form.get("scopes") or "").strip()
                scopes = [s.strip() for s in raw_scopes.split(",") if s.strip()] or None
                res = await restore_user_backup_bytes(uid, gz_bytes, scopes=scopes, clear_existing=clear_existing)
                return web.json_response(res)

            data = request.get("json_payload") or await request.json()
            msg_id = data.get("msg_id")
            scopes = data.get("scopes")
            clear_existing = bool(data.get("clear_existing", False))
            res = await restore_user_backup_from_telegram(uid, msg_id=msg_id, scopes=scopes, clear_existing=clear_existing)
            return web.json_response(res)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)

    app_web.router.add_get("/api/backup/config", _api_backup_get_config)
    app_web.router.add_post("/api/backup/config", _api_backup_set_config)
    app_web.router.add_post("/api/backup/run", _api_backup_run_now)
    app_web.router.add_get("/api/backup/download", _api_backup_download)
    app_web.router.add_get("/api/backup/telegram/list", _api_backup_telegram_list)
    app_web.router.add_post("/api/backup/restore", _api_backup_restore)
    app_web.router.add_get("/api/admin/update/status", _api_admin_update_status)
    app_web.router.add_post("/api/admin/update/branches", _api_admin_update_branches)
    app_web.router.add_post("/api/admin/update/config", _api_admin_update_config)
    app_web.router.add_post("/api/admin/update", _api_admin_update_run)
    app_web.router.add_post("/api/admin/restart", _api_admin_restart)

    # ==========================================================================
    # --- MULTI-WORKER POOL & LIVE QUOTA API (ADMIN ONLY) ---
    # ==========================================================================
    from worker_pool import WORKER_POOL

    async def _api_admin_workers_status(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        return web.json_response({"status": "success", "pool": WORKER_POOL.get_status()})

    async def _api_admin_workers_toggle(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        try:
            pool = await WORKER_POOL.set_enabled(
                enabled=bool(data.get("enabled")),
                worker_id=data.get("worker_id"),
            )
            label = "Worker" if data.get("worker_id") else "Worker Pool"
            msg = f"{label} turned {'ON' if data.get('enabled') else 'OFF'}."
            return web.json_response({"status": "success", "message": msg, "pool": pool})
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_admin_workers_config(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        try:
            pool = await WORKER_POOL.update_pool_config(data)
            return web.json_response({"status": "success", "message": "Worker pool settings saved.", "pool": pool})
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_admin_workers_add(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        try:
            worker, pool = await WORKER_POOL.add_worker(data)
            return web.json_response({
                "status": "success",
                "message": f"Added worker '{worker['name']}'.",
                "worker_id": worker["id"],
                "signing_secret": worker["signing_secret"],
                "pool": pool,
            })
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_admin_workers_update(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        worker_id = str(data.get("worker_id") or "").strip()
        if not worker_id:
            return web.json_response({"status": "error", "message": "Missing worker_id."}, status=400)
        try:
            pool = await WORKER_POOL.update_worker(worker_id, data)
            return web.json_response({"status": "success", "message": "Worker updated.", "pool": pool})
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_admin_workers_remove(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        worker_id = str(data.get("worker_id") or "").strip()
        if not worker_id:
            return web.json_response({"status": "error", "message": "Missing worker_id."}, status=400)
        try:
            pool = await WORKER_POOL.remove_worker(worker_id)
            return web.json_response({"status": "success", "message": "Worker removed.", "pool": pool})
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_admin_workers_refresh(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        worker_id = str(data.get("worker_id") or "").strip() or None
        try:
            pool = await WORKER_POOL.refresh_all_telemetry(worker_id=worker_id)
            return web.json_response({"status": "success", "message": "Live worker health & quotas refreshed.", "pool": pool})
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    app_web.router.add_get("/api/admin/workers/status", _api_admin_workers_status)
    app_web.router.add_post("/api/admin/workers/toggle", _api_admin_workers_toggle)
    app_web.router.add_post("/api/admin/workers/config", _api_admin_workers_config)
    app_web.router.add_post("/api/admin/workers/add", _api_admin_workers_add)
    app_web.router.add_post("/api/admin/workers/update", _api_admin_workers_update)
    async def _api_admin_workers_select(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        try:
            pool = await WORKER_POOL.select_worker(
                worker_id=data.get("worker_id"),
                cycle=bool(data.get("cycle", False)),
            )
            pinned = pool.get("pinned_worker_id")
            msg = "Switched active Worker URL." if pinned else "Worker Pool set to Auto-Rotate."
            return web.json_response({"status": "success", "message": msg, "pool": pool})
        except ValueError as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_admin_workers_sync(request):
        uid = request["authenticated_user_id"]
        if not await db.is_user_admin(uid):
            return web.json_response({"status": "error", "message": "Unauthorized"}, status=403)
        data = request.get("json_payload") or (await request.json() if request.body_exists else {})
        worker_id = str(data.get("worker_id") or "").strip() or None
        try:
            synced, errors, pool = await WORKER_POOL.sync_workers(worker_id=worker_id)
            if errors and not synced:
                return web.json_response({"status": "error", "message": "; ".join(errors), "pool": pool}, status=400)
            msg = f"Synced bot config to {synced} worker(s)." + (f" Warnings: {'; '.join(errors)}" if errors else "")
            return web.json_response({"status": "success", "message": msg, "pool": pool})
        except Exception as exc:
            return web.json_response({"status": "error", "message": str(exc)}, status=500)

    async def _api_cf_worker_config(request):
        """HMAC-verified endpoint (like Telegram-Stremio /api/cf/config) so Workers pull dedicated bot tokens."""
        body = await request.read()
        ts = request.headers.get("X-CF-Time", "")
        sig = request.headers.get("X-CF-Sig", "")
        worker = WORKER_POOL.verify_worker_callback(request.method, request.path, body, ts, sig)
        if not worker:
            return web.json_response({"error": "Invalid signature"}, status=401)
        bots, stream_bots, music_bots = await WORKER_POOL.resolve_worker_bot_pools(worker)
        return web.json_response({
            "api_id": int(API_ID),
            "api_hash": str(API_HASH),
            "bots": bots,
            "stream_bot_count": max(1, len(stream_bots)),
            "music_bot_count": max(1, len(music_bots)),
            "portal_url": WORKER_POOL.get_portal_url(),
        })

    app_web.router.add_post("/api/admin/workers/remove", _api_admin_workers_remove)
    app_web.router.add_post("/api/admin/workers/refresh", _api_admin_workers_refresh)
    app_web.router.add_post("/api/admin/workers/select", _api_admin_workers_select)
    _CF_DC_KEY_LOCKS = defaultdict(asyncio.Lock)
    _CF_ISOLATED_DC_KEYS = {}  # (id(client), dc_id) -> base64 isolated 256-byte auth_key (never held open on VPS)
    _CF_LIVE_DC_IPS_CACHE = {"ts": 0.0, "ips": {}}
    _CF_LIVE_DC_IPS_LOCK = asyncio.Lock()
    _CF_IPV4_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}$")

    async def _cf_get_live_dc_ips(client, force: bool = False) -> dict:
        """Fetches live IPv4 MTProto DC IPs via Telegram help.GetConfig (cached 6h; never fails resolve)."""
        now_m = time.monotonic()
        age = now_m - float(_CF_LIVE_DC_IPS_CACHE["ts"] or 0.0)
        if _CF_LIVE_DC_IPS_CACHE["ips"] and age < (60.0 if force else 21600.0):
            return _CF_LIVE_DC_IPS_CACHE["ips"]
        if client is None:
            return _CF_LIVE_DC_IPS_CACHE["ips"]
        async with _CF_LIVE_DC_IPS_LOCK:
            now_m = time.monotonic()
            age = now_m - float(_CF_LIVE_DC_IPS_CACHE["ts"] or 0.0)
            if _CF_LIVE_DC_IPS_CACHE["ips"] and age < (60.0 if force else 21600.0):
                return _CF_LIVE_DC_IPS_CACHE["ips"]
            try:
                cfg = await asyncio.wait_for(client.invoke(raw.functions.help.GetConfig()), timeout=5.0)
                std_by_dc, media_by_dc = {}, {}
                for opt in (getattr(cfg, "dc_options", None) or []):
                    dc_id = int(getattr(opt, "id", 0) or 0)
                    if dc_id < 1 or dc_id > 5:
                        continue
                    if (
                        getattr(opt, "ipv6", False)
                        or getattr(opt, "cdn", False)
                        or getattr(opt, "tcpo_only", False)
                    ):
                        continue
                    if int(getattr(opt, "port", 443) or 443) not in (443, 80):
                        continue
                    ip = str(getattr(opt, "ip_address", "") or "").strip()
                    if not _CF_IPV4_RE.match(ip):
                        continue
                    bucket = media_by_dc if getattr(opt, "media_only", False) else std_by_dc
                    arr = bucket.setdefault(str(dc_id), [])
                    if ip not in arr:
                        arr.append(ip)
                merged = {}
                for dc_s in ("1", "2", "3", "4", "5"):
                    combined = list(dict.fromkeys(media_by_dc.get(dc_s, []) + std_by_dc.get(dc_s, [])))[:4]
                    if combined:
                        merged[dc_s] = combined
                if merged:
                    _CF_LIVE_DC_IPS_CACHE["ips"] = merged
                    _CF_LIVE_DC_IPS_CACHE["ts"] = time.monotonic()
                    logger.info(f"🌐 [CFResolve] Synced live Telegram DC IPs: {merged}")
                    return merged
            except Exception as exc:
                logger.debug(f"[CFResolve] Live help.GetConfig skipped: {exc}")
            return _CF_LIVE_DC_IPS_CACHE["ips"]

    async def _cf_get_dc_auth_key_b64(client, dc_id: int, force: bool = False) -> str:
        import base64
        from pyrogram.session import Auth, Session

        dc_id = int(dc_id)
        me_obj = getattr(client, "me", None)
        client_tag = str(getattr(me_obj, "id", None) or id(client))
        cache_key = (client_tag, dc_id)
        if force:
            _CF_ISOLATED_DC_KEYS.pop(cache_key, None)
        else:
            cached = _CF_ISOLATED_DC_KEYS.get(cache_key)
            if cached:
                return cached

        async with _CF_DC_KEY_LOCKS[cache_key]:
            if not force:
                cached = _CF_ISOLATED_DC_KEYS.get(cache_key)
                if cached:
                    return cached

            main_dc = int(await client.storage.dc_id())
            test_mode = await client.storage.test_mode()
            bot_token = getattr(client, "bot_token", None)

            # Mint a dedicated Cloudflare-only auth_key and immediately close the VPS socket
            # so Cloudflare Edge and the VPS never share an auth_key (eliminates AUTH_KEY_DUPLICATED / -404).
            if bot_token or dc_id != main_dc:
                temp_sess = None
                try:
                    auth_key = await asyncio.wait_for(Auth(client, dc_id, test_mode).create(), timeout=15.0)
                    temp_sess = Session(client, dc_id, auth_key, test_mode, is_media=True)
                    temp_sess.no_updates = True
                    temp_sess.timeout = 20
                    temp_sess.sleep_threshold = 0
                    await asyncio.wait_for(temp_sess.start(), timeout=15.0)
                    rpc_fn = getattr(temp_sess, "invoke", None) or temp_sess.send

                    if dc_id == main_dc and bot_token:
                        await asyncio.wait_for(
                            rpc_fn(
                                raw.functions.auth.ImportBotAuthorization(
                                    flags=0,
                                    api_id=int(API_ID),
                                    api_hash=str(API_HASH),
                                    bot_auth_token=str(bot_token),
                                )
                            ),
                            timeout=12.0,
                        )
                    else:
                        for _imp_try in range(3):
                            try:
                                exported = await asyncio.wait_for(
                                    client.invoke(raw.functions.auth.ExportAuthorization(dc_id=dc_id)),
                                    timeout=12.0,
                                )
                                await asyncio.wait_for(
                                    rpc_fn(
                                        raw.functions.auth.ImportAuthorization(
                                            id=exported.id,
                                            bytes=exported.bytes,
                                        )
                                    ),
                                    timeout=12.0,
                                )
                                break
                            except Exception as imp_exc:
                                if "AUTH_BYTES_INVALID" in str(imp_exc).upper() and _imp_try < 2:
                                    await asyncio.sleep(0.5)
                                    continue
                                raise

                    ak_b64 = base64.b64encode(auth_key).decode("ascii")
                    _CF_ISOLATED_DC_KEYS[cache_key] = ak_b64
                    return ak_b64
                except Exception as mint_err:
                    logger.warning(f"[CFResolve] Isolated auth_key mint fallback on DC {dc_id}: {mint_err}")
                finally:
                    if temp_sess is not None:
                        await _safe_stop_session(temp_sess)

            # Fallback (userbot on main_dc or transient mint failure)
            if dc_id == main_dc:
                return base64.b64encode(await client.storage.auth_key()).decode("ascii")

            def _extract_ak(s_val):
                items = s_val if isinstance(s_val, (list, tuple, set)) else ([s_val] if s_val is not None else [])
                for item in items:
                    ak_b = getattr(item, "auth_key", None)
                    if ak_b and _is_media_session_alive(item):
                        return ak_b
                return None

            media_sessions = getattr(client, "media_sessions", None)
            ak = _extract_ak(media_sessions.get(dc_id)) if isinstance(media_sessions, dict) else None
            if not ak:
                await prewarm_client_dcs(
                    client,
                    dcs=(dc_id,),
                    per_dc_timeout=15.0,
                    max_dc_attempts=2,
                    quiet=True,
                )
                media_sessions = getattr(client, "media_sessions", None)
                ak = _extract_ak(media_sessions.get(dc_id)) if isinstance(media_sessions, dict) else None

            if not ak:
                raise RuntimeError(f"CF DC {dc_id} auth key unavailable")
            return base64.b64encode(ak).decode("ascii")

    async def _api_cf_worker_resolve(request):
        """HMAC-verified resolver: returns isolated per-DC auth_key + InputDocumentFileLocation (0 media egress)."""
        import base64
        from pyrogram.file_id import FileId

        body = await request.read()
        ts = request.headers.get("X-CF-Time", "")
        sig = request.headers.get("X-CF-Sig", "")
        worker = WORKER_POOL.verify_worker_callback(request.method, request.path, body, ts, sig)
        if not worker:
            return web.json_response({"ok": False, "error": "Invalid signature"}, status=401)

        raw_cid = (request.query.get("cid") or "").strip()
        raw_mids = (request.query.get("mids") or "").strip()
        raw_pool = (request.query.get("pool") or "stream").strip().lower()
        raw_slot = (request.query.get("slot") or "").strip()
        force = request.query.get("force") == "1"
        excluded = {x.strip() for x in (request.query.get("exclude") or "").split(",") if x.strip()}

        if not raw_cid or not raw_mids:
            return web.json_response({"ok": False, "error": "Missing cid or mids"}, status=400)

        chat_id = int(raw_cid) if raw_cid.lstrip("-").isdigit() else raw_cid
        mids = [int(x) for x in raw_mids.split(",") if x.strip().isdigit()][:100]
        if not mids:
            return web.json_response({"ok": False, "error": "Invalid mids"}, status=400)

        # Strictly isolate Stream vs Music bot pools (NEVER expose USER_CLIENTS to Cloudflare DOs)
        primary_cands = []
        fallback_cands = []
        seen_c = set()

        def _add_to(bucket, c):
            if c is not None and getattr(c, "is_connected", False) and id(c) not in seen_c:
                seen_c.add(id(c))
                bucket.append(c)

        primary_map = USER_MUSIC_BOTS if raw_pool == "music" else USER_STREAM_BOTS

        for bots in list(primary_map.values()):
            for b in (bots or []):
                _add_to(primary_cands, b)
        _add_to(fallback_cands, app)

        # Pin 1 unique bot per DO slot inside the requested pool so sibling DOs never collide on auth_key
        if len(primary_cands) > 1:
            rot = (int(raw_slot) if raw_slot.isdigit() else mids[0]) % len(primary_cands)
            primary_cands = primary_cands[rot:] + primary_cands[:rot]
        elif not primary_cands and len(fallback_cands) > 1:
            rot = (int(raw_slot) if raw_slot.isdigit() else mids[0]) % len(fallback_cands)
            fallback_cands = fallback_cands[rot:] + fallback_cands[:rot]

        candidates = primary_cands + fallback_cands

        last_err = "No connected Telegram clients available"
        for client in candidates:
            me = getattr(client, "me", None)
            bot_id = str(getattr(me, "id", None) or id(client))
            if bot_id in excluded and len(candidates) > len(excluded):
                continue
            try:
                if force:
                    for mid in mids:
                        CLIENT_MSG_CACHE.pop((id(client), chat_id, int(mid)), None)

                # Batch-fetch multi-part split messages in 1 Telegram RPC call instead of N sequential calls
                msg_by_id = {}
                if len(mids) > 1:
                    try:
                        fetched = await asyncio.wait_for(client.get_messages(chat_id, mids), timeout=15.0)
                        if not isinstance(fetched, list):
                            fetched = [fetched]
                        for fm in fetched:
                            if fm is not None and not getattr(fm, "empty", False) and getattr(fm, "id", None):
                                msg_by_id[int(fm.id)] = fm
                    except Exception:
                        pass

                parts_out = {}
                dc_keys = {}
                for mid in mids:
                    msg = msg_by_id.get(mid)
                    if msg is None:
                        msg = await get_client_msg(client, chat_id, mid)
                    media = msg.document or msg.video or msg.audio or msg.voice or msg.animation
                    if not media or not getattr(media, "file_id", None):
                        raise ValueError(f"Message {mid} has no document/video/audio media")
                    decoded = FileId.decode(media.file_id)
                    dc = int(decoded.dc_id)
                    if str(dc) not in dc_keys:
                        dc_keys[str(dc)] = await _cf_get_dc_auth_key_b64(client, dc, force=force)
                    parts_out[str(mid)] = {
                        "mid": int(mid),
                        "dc": dc,
                        "id": str(int(decoded.media_id)),
                        "ah": str(int(decoded.access_hash)),
                        "ref": base64.b64encode(decoded.file_reference or b"").decode("ascii"),
                        "size": int(getattr(media, "file_size", 0) or 0),
                        "mime": str(getattr(media, "mime_type", "") or "application/octet-stream"),
                    }
                dc_ips = await _cf_get_live_dc_ips(client, force=force)
                return web.json_response({
                    "ok": True,
                    "bot_id": bot_id,
                    "api_id": int(API_ID),
                    "dc_keys": dc_keys,
                    "dc_ips": dc_ips,
                    "parts": parts_out,
                })
            except Exception as exc:
                last_err = f"{type(exc).__name__}: {exc}"
                continue

        return web.json_response({"ok": False, "error": last_err}, status=502)

    app_web.router.add_post("/api/admin/workers/sync", _api_admin_workers_sync)
    app_web.router.add_get("/api/cf/config", _api_cf_worker_config)
    app_web.router.add_get("/api/cf/resolve", _api_cf_worker_resolve)

    # Stop Media Task API
    async def _api_kill_stream(request):
        try:
            data = await request.json()
            uid = str(data.get("user_id", ""))
            
            if "GLOBAL_STREAM_TASKS" in globals() and uid:
                keys_to_delete = []
                for key, task in list(GLOBAL_STREAM_TASKS.items()):
                    if key.startswith(f"{uid}_"):
                        if not task.done():
                            task.cancel()
                        keys_to_delete.append(key)
                
                for k in keys_to_delete:
                    GLOBAL_STREAM_TASKS.pop(k, None)
                    
            return web.json_response({"status": "success", "message": "User streams killed cleanly."})
        except Exception as e:
            return web.json_response({"status": "error", "message": str(e)})

    app_web.router.add_post("/api/stream/kill", _api_kill_stream)

    if "register_music_addon_routes" in globals():
        register_music_addon_routes(app_web)
    if "register_video_addon_routes" in globals():
        register_video_addon_routes(app_web)
        
    global WEB_RUNNER
    # 🟢 FIX: 'access_log=None' officially kills the terminal web spam!
    runner = web.AppRunner(app_web, access_log=None) 
    WEB_RUNNER = runner
    await runner.setup()
    
    # 👇 CHANGE EXACTLY THIS LINE: Replace 'host' with '"0.0.0.0"'
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    
    await site.start()
    logger.info(f"🌐 Full-Stack Destiny TG Portal started on port {PORT}...")

    # Auto-restore saved Multi-Worker pool & Google Drive addon in background (never blocks web boot)
    async def _boot_saved_network_managers():
        if not await db.ensure_connected():
            return
        try:
            await WORKER_POOL.init_and_boot(db=db)
        except Exception as exc:
            logger.warning(f"[WorkerPool] Boot warning: {exc}")
        try:
            if "init_gdrive_addon_service" in globals():
                await init_gdrive_addon_service()
        except Exception as exc:
            logger.warning(f"[GDrive] Boot warning: {exc}")
        try:
            if "init_http_index_service" in globals():
                await init_http_index_service()
        except Exception as exc:
            logger.warning(f"[HttpIndex] Boot warning: {exc}")

    asyncio.create_task(_boot_saved_network_managers())

    # Universal Keep-Alive Self-Pinger (Orkestr 15m / Render 15m / Koyeb 60m)
    async def _keep_alive_self_ping():
        if os.environ.get("DISABLE_SELF_PING", "").lower() in {"1", "true", "yes"}:
            return
        import aiohttp
        try:
            interval = max(120, int(os.environ.get("PING_INTERVAL") or 480))
        except ValueError:
            interval = 480

        while True:
            await asyncio.sleep(interval)
            raw_url = (
                os.environ.get("PORTAL_URL")
                or os.environ.get("WEB_URL")
                or os.environ.get("PUBLIC_URL")
                or os.environ.get("APP_URL")
                or os.environ.get("RENDER_EXTERNAL_URL")
                or os.environ.get("KOYEB_PUBLIC_DOMAIN")
                or os.environ.get("SPACE_HOST")
                or ""
            ).strip().rstrip("/")
            if not raw_url or "127.0.0.1" in raw_url or "localhost" in raw_url:
                continue
            if not raw_url.startswith(("http://", "https://")):
                raw_url = f"https://{raw_url}"
            ping_url = f"{raw_url}/health"
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
                    async with session.get(ping_url, allow_redirects=True) as resp:
                        if resp.status >= 400:
                            logger.warning(f"[KeepAlive] {ping_url} returned HTTP {resp.status}")
            except Exception as exc:
                logger.warning(f"[KeepAlive] Ping failed ({ping_url}): {exc}")

    asyncio.create_task(_keep_alive_self_ping())

# ==============================================================================

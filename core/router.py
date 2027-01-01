# ==============================================================================
# --- 2. MESSAGE FETCHER & VALIDATOR ---
# ==============================================================================
import ctypes
import os
import time
from pyrogram.errors import FloodWait

_ROUTER_WARMED_PEERS = {}   # (id(client), str(chat_id)) -> monotonic expiry
_ROUTER_WARM_TTL = 600.0
try:
    _ROUTER_LIBC = ctypes.CDLL("libc.so.6")
except Exception:
    _ROUTER_LIBC = None


def _router_low_prio():
    try:
        os.nice(10)
    except Exception:
        pass


def _router_trim_heap():
    try:
        gc.collect()
        if _ROUTER_LIBC is not None:
            _ROUTER_LIBC.malloc_trim(0)
    except Exception:
        pass


async def _warm_peer_once(client, chat_id):
    if not client or chat_id is None:
        return
    key = (id(client), str(chat_id))
    now = time.monotonic()
    if _ROUTER_WARMED_PEERS.get(key, 0.0) > now:
        return
    from bot.utils import resolve_and_cache_peer
    try:
        await resolve_and_cache_peer(client, chat_id)
        try:
            await client.resolve_peer(chat_id)
        except Exception:
            await client.get_chat(chat_id)
        if len(_ROUTER_WARMED_PEERS) > 2048:
            for k in [k for k, exp in list(_ROUTER_WARMED_PEERS.items()) if now >= exp]:
                _ROUTER_WARMED_PEERS.pop(k, None)
            if len(_ROUTER_WARMED_PEERS) > 2048:
                _ROUTER_WARMED_PEERS.clear()
        _ROUTER_WARMED_PEERS[key] = now + _ROUTER_WARM_TTL
    except Exception:
        pass

def _set_task_result_reason(user_id, task_uuid, reason):
    task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid)
    if task_info is not None:
        task_info["last_result_reason"] = reason

_FAILED_LOG_SENT = set()

def _build_tg_msg_link(chatid, msgid, source_username=None):
    mid = int(msgid)
    if source_username:
        uname = str(source_username).lstrip("@")
        return f"https://t.me/{uname}/{mid}"
    s = str(chatid)
    if s.startswith("-100"):
        return f"https://t.me/c/{s[4:]}/{mid}"
    return None

async def _notify_failed_msg_to_log_channel(user_id, task_uuid, chatid, msgid, safe_filename, reason, source_username=None):
    dedupe_key = (str(task_uuid or "-"), str(chatid), int(msgid))
    if dedupe_key in _FAILED_LOG_SENT:
        return
    _FAILED_LOG_SENT.add(dedupe_key)
    if len(_FAILED_LOG_SENT) > 5000:
        _FAILED_LOG_SENT.clear()

    task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid, {})
    src_title = task_info.get("source_title") or str(chatid)
    dest_title = task_info.get("dest_title_name") or "Dest"
    link = _build_tg_msg_link(chatid, msgid, source_username=source_username)
    link_line = f"🔗 **Link:** {link}\n" if link else f"🆔 **Source/Msg:** `{chatid}` / `{msgid}`\n"

    text = (
        f"⚠️ **Failed Message (Retry Later)**\n"
        f"📌 **Task:** `{task_uuid or '-'}`\n"
        f"👤 **User:** `{user_id}`\n"
        f"📥 **Source:** `{src_title}`\n"
        f"📤 **Dest:** `{dest_title}`\n"
        f"📄 **File:** `{safe_filename}`\n"
        f"{link_line}"
        f"❌ **Reason:** `{str(reason)[:240]}`"
    )
    try:
        if "send_log" in globals():
            await send_log(text)
    except Exception:
        pass

async def _fetch_and_validate_msg(client, acc, chatid, msgid, user_id, filter_thread_id, allowed_types, task_uuid, pre_fetched_msg=None):
    fetcher = acc if acc else client
    
    # Assign default UI labels early to prevent "Unknown"
    if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
        if "fetcher" not in ACTIVE_PROCESSES[user_id][task_uuid]:
            ACTIVE_PROCESSES[user_id][task_uuid]["fetcher"] = _get_client_label(fetcher)
        if "uploader" not in ACTIVE_PROCESSES[user_id][task_uuid]:
            ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = "🤖 Pending..."

    # Use the chunked message if available, otherwise fetch it manually
    msg = pre_fetched_msg
    if not msg:
        try:
            msg = await fetcher.get_messages(chatid, msgid)
        except FloodWait as e:
            raise e # Pass rate limits back up to the batch engine
        except Exception as exc:
            _set_task_result_reason(user_id, task_uuid, f"source message fetch failed: {type(exc).__name__}: {exc}")
            return None, None

    if not msg or msg.empty:
        _set_task_result_reason(user_id, task_uuid, "source message missing or inaccessible")
        return None, None

    if filter_thread_id is not None:
        # 🟢 FIX: Bot DMs and Chat DMs do not have topics. 
        # Ignore thread filters for DMs so live watchers detect them!
        chat_type = str(getattr(getattr(msg, "chat", None), "type", ""))
        is_private_dm = "PRIVATE" in chat_type or "BOT" in chat_type or (isinstance(chatid, int) and chatid > 0)
        
        if not is_private_dm:
            actual_thread = getattr(msg, "message_thread_id", None)
            if actual_thread is None:
                # 🟢 FIX: If targeting General Topic (1), a missing thread ID is a valid match!
                if filter_thread_id != 1 and getattr(msg, "reply_to_top_message_id", None) != filter_thread_id and getattr(msg, "reply_to_message_id", None) != filter_thread_id and msg.id != filter_thread_id:
                    _set_task_result_reason(user_id, task_uuid, f"topic filter mismatch: expected {filter_thread_id}, no topic ID found")
                    return None, None
            elif actual_thread != filter_thread_id:
                _set_task_result_reason(user_id, task_uuid, f"topic filter mismatch: expected {filter_thread_id}, got {actual_thread}")
                return None, None

    msg_type = get_message_type(msg)
    if not msg_type:
        _set_task_result_reason(user_id, task_uuid, "unsupported or non-media message type")
        return None, None
    if allowed_types is not None and msg_type not in allowed_types:
        _set_task_result_reason(user_id, task_uuid, f"media type excluded by task filter: {msg_type}")
        return None, None

    task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid, {})
    if not filename_matches_filters(
        msg,
        task_info.get("include_keywords"),
        task_info.get("exclude_keywords"),
    ):
        _set_task_result_reason(user_id, task_uuid, "filename rejected by include/exclude keyword filters")
        return None, None
    
    # 🟢 FIX: Shield Watchers from Global Cancels
    is_w_task = False
    if user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
        is_w_task = ACTIVE_PROCESSES[user_id][task_uuid].get("is_watcher", False)
        
    if (batch_temp.IS_BATCH.get(user_id) and not is_w_task) or (task_uuid and CANCEL_FLAGS.get(task_uuid)):
        _set_task_result_reason(user_id, task_uuid, "task cancelled")
        return None, None

    return msg, msg_type

# ==============================================================================
# --- 3. THE ROUTER (Replaces handle_private) ---
# ==============================================================================

async def handle_private(client: Client, acc, message: Message, chatid, msgid: int, index: int, total_count: int, status_message: Message, dest_chat_id, dest_thread_id, delay, user_id, task_uuid=None, is_restricted=False, header_text="", filter_thread_id=None, allowed_types=None, pre_fetched_msg=None, is_public=False, source_username=None):
    fetcher = acc if acc else client

    # 1. Determine link type
    is_live_watch = (delay == 0 and status_message and "Watcher" in getattr(status_message, "text", ""))

    # 2. Pre-fetch and validate message natively
    msg, msg_type = await _fetch_and_validate_msg(client, acc, chatid, msgid, user_id, filter_thread_id, allowed_types, task_uuid, pre_fetched_msg)
    if not msg:
        return "SKIPPED" 

    kwargs = {
        "msg": msg, "msg_type": msg_type, "index": index, "total_count": total_count, 
        "status_message": status_message, "dest_chat_id": dest_chat_id, "dest_thread_id": dest_thread_id,
        "delay": delay, "user_id": user_id, "task_uuid": task_uuid, "header_text": header_text,
        "source_username": source_username
    }

    # 3. Route the task
    is_content_protected = is_restricted or getattr(msg, "has_protected_content", False) or getattr(msg.chat, "has_protected_content", False)
    task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid, {})
    has_custom_thumb = bool(task_info.get("thumb_file_id") or task_info.get("thumb_b64"))
    has_cleanup_tags = bool(task_info.get("cleanup_keywords"))

    if (has_custom_thumb or has_cleanup_tags) and msg_type != "Text":
        return await _execute_restricted_download_upload(client, acc, chatid, msgid, **kwargs)
    
    if not is_content_protected:
        if is_live_watch:
            return await handle_unrestricted_live(client, acc, chatid, msgid, **kwargs)
        elif is_public:
            return await handle_unrestricted_public(client, acc, chatid, msgid, **kwargs)
        else:
            return await handle_unrestricted_private(client, acc, chatid, msgid, **kwargs)
    else:
        if is_live_watch:
            return await handle_restricted_live(client, acc, chatid, msgid, **kwargs)
        elif is_public:
            return await handle_restricted_public(client, acc, chatid, msgid, **kwargs)
        else:
            return await handle_restricted_private(client, acc, chatid, msgid, **kwargs)

# ==============================================================================
# --- 🟢 UNRESTRICTED ROUTES (WITH ALBUM SUPPORT) ---
# ==============================================================================

def _get_client_label(c):
    if not c:
        return "Unknown"
    name = str(getattr(c, "name", "") or "")
    me = getattr(c, "me", None)
    is_user = name.startswith(("User_", "temp_acc_")) or (me is not None and getattr(me, "is_bot", True) is False)
    icon = "👤" if is_user else "🤖"
    if me is not None:
        fn = " ".join(x for x in (getattr(me, "first_name", None), getattr(me, "last_name", None)) if x).strip()
        uname = getattr(me, "username", None)
        if fn and uname:
            return f"{icon} {fn} (@{uname})"
        if uname:
            return f"{icon} @{uname}"
        if fn:
            return f"{icon} {fn}"
    if is_user:
        return "👤 User Session"
    if name == "RestrictedBot":
        return "🤖 Main Bot"
    return f"🤖 {name or 'Bot'}"

def get_dynamic_upload_client(client, acc, user_id, task_uuid, msg_index):
    """Dynamically slices Task Bots across concurrent tasks and picks the least-loaded bot (HyperUL)."""
    worker_bots = USER_TASK_BOTS.get(user_id, [])
    connected = [wb for wb in worker_bots if getattr(wb, "is_connected", False)]

    if not connected:
        return client

    loads = globals().get("_HYPER_WORK_LOADS") or {}
    wz_map = globals().get("_TG_WZ_ACTIVE") or {}

    def _pick_least_loaded(pool):
        rr = msg_index % len(pool)
        best_i = min(
            range(len(pool)),
            key=lambda i: (loads.get(id(pool[i]), 0) + wz_map.get(id(pool[i]), 0), loads.get(id(pool[i]), 0), (i - rr) % len(pool)),
        )
        return pool[best_i]

    # 1. Count active batch tasks (Ignore Watchers)
    user_tasks = [
        tid for tid, info in ACTIVE_PROCESSES.get(user_id, {}).items()
        if not info.get("is_watcher", False)
    ]

    if not user_tasks or task_uuid not in user_tasks:
        return _pick_least_loaded(connected)

    total_tasks = len(user_tasks)
    my_rank = user_tasks.index(task_uuid)
    total_bots = len(connected)

    # 2. Slice logic
    if total_tasks == 1:
        return _pick_least_loaded(connected)

    bots_per_task = max(1, total_bots // total_tasks)
    start_idx = my_rank * bots_per_task

    # 3. Overflow logic (if more tasks than bots, overflow uses User Session or Main Bot)
    if start_idx >= total_bots:
        return acc if acc else client

    # 4. Grab dedicated slice for this specific task
    my_slice = connected[start_idx : start_idx + bots_per_task]
    if not my_slice:
        return acc if acc else client

    return _pick_least_loaded(my_slice)

async def _execute_unrestricted_copy(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, user_id, task_uuid, delay, index=1, source_username=None):
    # 🟢 Comprehensive DM check: If either Source OR Destination is a Bot DM / User DM, force the User Session
    is_source_dm = (isinstance(chat_id, int) and chat_id > 0) or str(getattr(getattr(msg, "chat", None), "type", "")).upper() in ["BOT", "PRIVATE"]
    is_dest_dm = isinstance(dest_chat_id, int) and dest_chat_id > 0
    
    if (is_source_dm or is_dest_dm) and acc:
        upload_client = acc
    else:
        upload_client = get_dynamic_upload_client(client, acc, user_id, task_uuid, index)

    # 🟢 THE SPEED UPGRADE: Only make network calls if the bot hasn't cached the ID yet!
    if source_username and upload_client not in (client, acc):
        try:
            # Instantly succeeds in 0.001s if the bot already knows the channel
            await upload_client.resolve_peer(chat_id)
        except Exception:
            from pyrogram.raw.functions.contacts import ResolveUsername
            clean_user = source_username.replace("@", "")
            try: await upload_client.invoke(ResolveUsername(username=clean_user))
            except Exception: pass
            try: await upload_client.get_chat(source_username)
            except Exception: pass

    if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
        ACTIVE_PROCESSES[user_id][task_uuid]["fetcher"] = _get_client_label(acc if acc else client)
        ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(upload_client)
        PROGRESS.pop(f"{task_uuid}:down", None)
        PROGRESS.pop(f"{task_uuid}:up", None)
        set_task_phase(
            user_id, task_uuid, "Copying",
            "Fast-copying album..." if getattr(msg, "media_group_id", None) else f"Fast-copying {msg_type}...",
            current_file=media_filename(msg, msgid), part_total=0,
        )

    warm_clients = [upload_client, acc] if (acc and acc is not upload_client) else [upload_client]
    await asyncio.gather(
        *(_warm_peer_once(c, cid) for c in warm_clients for cid in (chat_id, dest_chat_id)),
        return_exceptions=True,
    )

    if msg_type == "Text":
        try:
            await safe_send(upload_client, user_id, dest_chat_id, task_uuid, True, upload_client.send_message, chat_id=dest_chat_id, text=msg.text, entities=msg.entities, message_thread_id=dest_thread_id)
            return True
        except Exception:
            if acc:
                try:
                    await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_message, chat_id=dest_chat_id, text=msg.text, entities=msg.entities, message_thread_id=dest_thread_id)
                    return True
                except: return False
            return False
            
    try:
        await USER_FLOOD_LOCKS[user_id].wait_if_locked()
        
        if msg.media_group_id:
            fetcher = acc if acc else upload_client
            try:
                m_group = await fetcher.get_media_group(chat_id, msgid)
                group_size = len(m_group)
                if task_uuid:
                    for m in m_group: batch_temp.SKIP_IDS[task_uuid].add(m.id)
            except: group_size = 1

            try:
                copy_res = await safe_send(upload_client, user_id, dest_chat_id, task_uuid, True, upload_client.copy_media_group, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
            except Exception:
                if acc:
                    copy_res = await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_media_group, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
                else: copy_res = False
            
            if copy_res:
                if delay > 0 and group_size > 1: await asyncio.sleep(delay * (group_size - 1))
                return True
            return False

        try:
            task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid, {})
            cleanup_tags = task_info.get("cleanup_keywords", [])
            copy_kwargs = {
                "chat_id": dest_chat_id,
                "from_chat_id": chat_id,
                "message_id": msgid,
                "message_thread_id": dest_thread_id
            }
            if msg.caption:
                clean_cap, clean_ent = clean_caption(msg.caption, msg.caption_entities, custom_tags=cleanup_tags)
                copy_kwargs["caption"] = clean_cap
                if clean_ent:
                    copy_kwargs["caption_entities"] = clean_ent

            await safe_send(upload_client, user_id, dest_chat_id, task_uuid, True, upload_client.copy_message, **copy_kwargs)
            return True
        except Exception:
            if acc:
                # 🟢 UPDATE UI: Show User Session taking over!
                if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
                    ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(acc)
                    
                owner_copy = await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_message, **copy_kwargs)
                return bool(owner_copy)
            return False
    except FloodWait as e:
        set_task_phase(user_id, task_uuid, "FloodWait", f"Rate limit: waiting {e.value + 5}s...")
        USER_FLOOD_LOCKS[user_id].set_lock(e.value + 5)
        await asyncio.sleep(e.value + 5)
        if acc:
            try:
                await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_message, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
                return True
            except: return False
        return False
    except Exception: return False

async def _execute_public_live_unrestricted_copy(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, user_id, task_uuid, delay, index=1):
    # 🟢 FIX: Force User Session for Bot DMs and Chat DMs
    is_source_dm = isinstance(chat_id, int) and chat_id > 0
    is_dest_dm = isinstance(dest_chat_id, int) and dest_chat_id > 0
    
    if (is_source_dm or is_dest_dm) and acc:
        upload_client = acc
    else:
        upload_client = get_dynamic_upload_client(client, acc, user_id, task_uuid, index)

    if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
        ACTIVE_PROCESSES[user_id][task_uuid]["fetcher"] = _get_client_label(acc if acc else client)
        ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(upload_client)
        PROGRESS.pop(f"{task_uuid}:down", None)
        PROGRESS.pop(f"{task_uuid}:up", None)
        set_task_phase(
            user_id, task_uuid, "Copying",
            "Fast-copying album..." if getattr(msg, "media_group_id", None) else f"Fast-copying {msg_type}...",
            current_file=media_filename(msg, msgid), part_total=0,
        )

    warm_clients = [upload_client, acc] if (acc and acc is not upload_client) else [upload_client]
    await asyncio.gather(
        *(_warm_peer_once(c, cid) for c in warm_clients for cid in (chat_id, dest_chat_id)),
        return_exceptions=True,
    )

    if msg_type == "Text":
        try:
            await safe_send(upload_client, user_id, dest_chat_id, task_uuid, True, upload_client.send_message, chat_id=dest_chat_id, text=msg.text, entities=msg.entities, message_thread_id=dest_thread_id)
            return True
        except Exception:
            if acc:
                try:
                    await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_message, chat_id=dest_chat_id, text=msg.text, entities=msg.entities, message_thread_id=dest_thread_id)
                    return True
                except: return False
            return False
            
    try:
        await USER_FLOOD_LOCKS[user_id].wait_if_locked()
        
        if msg.media_group_id:
            try: m_group = await upload_client.get_media_group(chat_id, msgid)
            except:
                if acc:
                    try: m_group = await acc.get_media_group(chat_id, msgid)
                    except: m_group = [msg]
                else: m_group = [msg]
            group_size = len(m_group)
            
            if task_uuid:
                for m in m_group: batch_temp.SKIP_IDS[task_uuid].add(m.id)

            try:
                copy_res = await safe_send(upload_client, user_id, dest_chat_id, task_uuid, True, upload_client.copy_media_group, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
                if not copy_res: raise ValueError("Bot copy None")
            except Exception:
                if acc:
                    copy_res = await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_media_group, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
                else: copy_res = False
            
            if copy_res:
                if delay > 0 and group_size > 1: await asyncio.sleep(delay * (group_size - 1))
                return True
            return False

        try:
            copy_res = await safe_send(upload_client, user_id, dest_chat_id, task_uuid, True, upload_client.copy_message, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
            if not copy_res: raise ValueError("Bot copy returned None")
            return True
        except Exception:
            if acc:
                # 🟢 UPDATE UI: Show User Session taking over!
                if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
                    ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(acc)
                    
                owner_copy = await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_message, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
                return bool(owner_copy)
            return False
    except FloodWait as e:
        set_task_phase(user_id, task_uuid, "FloodWait", f"Rate limit: waiting {e.value + 5}s...")
        USER_FLOOD_LOCKS[user_id].set_lock(e.value + 5)
        await asyncio.sleep(e.value + 5)
        if acc:
            try:
                owner_copy = await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_message, chat_id=dest_chat_id, from_chat_id=chat_id, message_id=msgid, message_thread_id=dest_thread_id)
                return bool(owner_copy)
            except: return False
        return False
    except Exception: return False

# 1 Public Link
async def handle_unrestricted_public(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, **kwargs):
    return await _execute_public_live_unrestricted_copy(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, kwargs.get("user_id"), kwargs.get("task_uuid"), kwargs.get("delay", 3), kwargs.get("index", 1))

# 2 Pvt link
async def handle_unrestricted_private(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, **kwargs):
    return await _execute_unrestricted_copy(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, kwargs.get("user_id"), kwargs.get("task_uuid"), kwargs.get("delay", 3), kwargs.get("index", 1))

# 3 Live watch
async def handle_unrestricted_live(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, **kwargs):
    return await _execute_public_live_unrestricted_copy(client, acc, chat_id, msgid, dest_chat_id, dest_thread_id, msg, msg_type, kwargs.get("user_id"), kwargs.get("task_uuid"), kwargs.get("delay", 3), kwargs.get("index", 1))

# ==============================================================================
# --- 🔴 RESTRICTED ROUTES ---
# ==============================================================================

# 1 Public Link
async def handle_restricted_public(client, acc, chat_id, msgid, **kwargs):
    return await _execute_restricted_download_upload(client, acc, chat_id, msgid, **kwargs)

# 2 Pvt link
async def handle_restricted_private(client, acc, chat_id, msgid, **kwargs):
    return await _execute_restricted_download_upload(client, acc, chat_id, msgid, **kwargs)

# 3 Live watch
async def handle_restricted_live(client, acc, chat_id, msgid, **kwargs):
    return await _execute_restricted_download_upload(client, acc, chat_id, msgid, **kwargs)

async def build_rich_caption(file_path, msg_type, msg, override_name=None, override_size=None):
    try:
        import math, re
        file_name = override_name
        if not file_name:
            file_name = "Unknown"
            if msg_type == "Audio" and getattr(msg, "audio", None): file_name = getattr(msg.audio, "file_name", "Audio.m4a")
            elif msg_type == "Video" and getattr(msg, "video", None): file_name = getattr(msg.video, "file_name", "Video.mp4")
            elif getattr(msg, "document", None): file_name = getattr(msg.document, "file_name", "File.dat")
        file_name = clean_media_text(file_name)
        
        if not file_path or not os.path.exists(file_path):
            return None
            
        size_bytes = override_size if override_size is not None else os.path.getsize(file_path)
        size_str = _pretty_bytes(size_bytes)
        
        meta_str = ""
        
        if msg_type == "Audio":
            bitrate_str = "Unknown Quality"
            try:
                cmd = ["mediainfo", "--Inform=Audio;%Format%|%BitDepth%|%BitRate/String%|%SamplingRate/String%", str(file_path)]
                proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
                try:
                    stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=20.0)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
                    stdout = b""
                out = stdout.decode('utf-8', errors='ignore').strip().split('\n')[0] 
                if out:
                    parts = out.split('|')
                    if len(parts) >= 4:
                        fmt = parts[0].strip()
                        depth = parts[1].strip()
                        bitrate = parts[2].strip().replace(" ", "")
                        sample_rate = parts[3].strip().replace(" ", "")
                        
                        if "MPEG Audio" in fmt: fmt = "MP3"
                        elif "AAC" in fmt: fmt = "AAC"
                        elif "FLAC" in fmt: fmt = "FLAC"
                        elif "ALAC" in fmt: fmt = "ALAC"
                        elif "Wave" in fmt: fmt = "WAV"
                        elif "Opus" in fmt: fmt = "OPUS"
                        elif "Vorbis" in fmt: fmt = "OGG"
                        
                        if depth: bitrate_str = f"{fmt} • {depth}Bit - {sample_rate}"
                        elif bitrate: bitrate_str = f"{fmt} • {bitrate} - {sample_rate}"
                        else: bitrate_str = f"{fmt} • {sample_rate}"
            except: pass
            meta_str = f"\n🎧 <code>{bitrate_str}</code>"
            
        elif msg_type == "Video":
            w = getattr(msg.video, "width", 0) if getattr(msg, "video", None) else 0
            h = getattr(msg.video, "height", 0) if getattr(msg, "video", None) else 0
            dur = getattr(msg.video, "duration", 0) if getattr(msg, "video", None) else 0
            
            if dur:
                d = math.floor(dur / 86400)
                hr = math.floor((dur % 86400) / 3600)
                m = math.floor((dur % 3600) / 60)
                s = math.floor(dur % 60)
                
                if d > 0: dur_str = f"{d}d {hr}h {m}m {s}s"
                elif hr > 0: dur_str = f"{hr}h {m}m {s}s"
                elif m > 0: dur_str = f"{m}m {s}s"
                else: dur_str = f"{s}s"
            else:
                dur_str = "Unknown"
            
            audio_lng = "Unknown"
            sub_lng = "None"
            try:
                cmd = ["mediainfo", "--Inform=General;%Audio_Language_List%|%Text_Language_List%", str(file_path)]
                proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
                try:
                    stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=20.0)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
                    stdout = b""
                out = stdout.decode().strip().split('|')
                if len(out) == 2:
                    a_list, s_list = out[0].strip(), out[1].strip()
                    if a_list: audio_lng = a_list.replace(" / ", ", ")
                    if s_list: sub_lng = s_list.replace(" / ", ", ")
                elif len(out) == 1 and out[0].strip():
                    audio_lng = out[0].strip().replace(" / ", ", ")
            except: pass
            
            meta_str = f" 💎 <code>{w}x{h}</code>\n⏳ <code>{dur_str}</code> 💬 <code>{sub_lng}</code>\n🔊 <code>{audio_lng}</code>"
            
        return f"<b>{html.escape(file_name)}</b>\n\n🗂 <code>{size_str}</code>{meta_str}"
    except Exception as e:
        logger.debug(f"Rich caption generation failed: {e}")
    return None


async def _prepare_task_thumbnail(client, task_folder_path, user_id, task_uuid):
    task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid, {})
    file_id = task_info.get("thumb_file_id")
    thumb_b64 = task_info.get("thumb_b64")
    
    if thumb_b64 == "REMOVE":
        return "REMOVE"
        
    if not file_id and not thumb_b64:
        return None

    thumb_path = task_folder_path / "task_thumbnail.jpg"
    if thumb_path.exists():
        return str(thumb_path)

    source_path = task_folder_path / "task_thumbnail_source"
    try:
        if file_id:
            downloaded = await client.download_media(file_id, file_name=str(source_path))
        else:
            import base64
            encoded = thumb_b64.split(",", 1)[-1]
            await asyncio.to_thread(source_path.write_bytes, base64.b64decode(encoded, validate=True))
            downloaded = str(source_path)
        if not downloaded:
            return None

        def _render_thumb_sync(src_p, dst_p):
            from PIL import Image
            with Image.open(src_p) as image:
                image = image.convert("RGB")
                for dimensions in ((320, 320), (256, 256), (160, 160)):
                    image.thumbnail(dimensions)
                    for quality in (80, 65, 50):
                        image.save(dst_p, format="JPEG", quality=quality, optimize=True)
                        if dst_p.stat().st_size <= 200_000:
                            break
                    if dst_p.stat().st_size <= 200_000:
                        break
            ok = dst_p.exists() and dst_p.stat().st_size <= 200_000
            if not ok:
                dst_p.unlink(missing_ok=True)
            try:
                os.remove(src_p)
            except OSError:
                pass
            return str(dst_p) if ok else None

        return await asyncio.to_thread(_render_thumb_sync, downloaded, thumb_path)
    except Exception as exc:
        logger.warning(f"Custom task thumbnail could not be prepared: {exc}")
        return None

# ==============================================================================
# --- CORE RESTRICTED DOWNLOAD / UPLOAD ENGINE ---
# ==============================================================================

async def process_internal_metadata(file_path, cleanup_tags):
    """
    Scans MKV/MP4 files and strips specified tags from internal streams (audio, subs, etc).
    Uses ultra-fast MKVPropEdit for MKVs with a reliable FFmpeg fallback.
    """
    import os, json
    from pathlib import Path
    
    if not cleanup_tags or not file_path or not os.path.exists(file_path):
        return
        
    ext = str(file_path).lower()
    if not ext.endswith(('.mkv', '.mp4', '.m4a', '.mp3', '.flac', '.webm')):
        return

    try:
        # 1. Probe the file for existing tags
        cmd = ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", str(file_path)]
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=30.0)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return
        if not stdout: return
        
        info = json.loads(stdout)
        from bot.utils import clean_media_text

        needs_change = False
        
        # --- PREPARE COMMANDS FOR BOTH ENGINES ---
        ffmpeg_args = ["ffmpeg", "-y", "-threads", "1", "-i", str(file_path), "-map", "0", "-c", "copy", "-map_metadata", "0"]
        mkvprop_args = ["mkvpropedit", str(file_path)]

        mkv_global_edits = []
        mkv_track_edits = {} 

        # 2. Clean Global File Tags (Unrestricted)
        format_tags = info.get("format", {}).get("tags", {})
        for k, v in format_tags.items():
            cleaned_val = clean_media_text(v, custom_tags=cleanup_tags)
            if cleaned_val != v:
                needs_change = True
                ffmpeg_args.extend(["-metadata", f"{k}={cleaned_val}"])
                if k.lower() == "title":
                    if cleaned_val:
                        mkv_global_edits.extend(["--set", f"title={cleaned_val}"])
                    else:
                        mkv_global_edits.extend(["--delete", "title"])

        # 3. Clean Individual Track Tags (Unrestricted)
        v_idx, a_idx, s_idx = 1, 1, 1
        for s in info.get("streams", []):
            idx = s.get("index")
            codec_type = s.get("codec_type")

            if codec_type == "video":
                mkv_tid = f"v{v_idx}"
                v_idx += 1
            elif codec_type == "audio":
                mkv_tid = f"a{a_idx}"
                a_idx += 1
            elif codec_type == "subtitle":
                mkv_tid = f"s{s_idx}"
                s_idx += 1
            else:
                mkv_tid = None

            stream_tags = s.get("tags", {})
            
            for k, v in stream_tags.items():
                k_lower = k.lower()
                cleaned_val = clean_media_text(v, custom_tags=cleanup_tags)
                
                if cleaned_val != v:
                    needs_change = True
                    ffmpeg_args.extend([f"-metadata:s:{idx}", f"{k}={cleaned_val}"])
                    
                    if mkv_tid:
                        if mkv_tid not in mkv_track_edits:
                            mkv_track_edits[mkv_tid] = []
                            
                        if k_lower in ["title", "handler_name"]:
                            if cleaned_val:
                                mkv_track_edits[mkv_tid].extend(["--set", f"name={cleaned_val}"])
                            else:
                                mkv_track_edits[mkv_tid].extend(["--delete", "name"])
                        elif k_lower == "language":
                            if cleaned_val:
                                mkv_track_edits[mkv_tid].extend(["--set", f"language={cleaned_val}"])
                            else:
                                mkv_track_edits[mkv_tid].extend(["--delete", "language"])

        if not needs_change:
            return

        # Assemble final MKVPropEdit Command cleanly
        if mkv_global_edits:
            mkvprop_args.extend(["--edit", "info"])
            mkvprop_args.extend(mkv_global_edits)
            
        for tid, edits in mkv_track_edits.items():
            mkvprop_args.extend(["--edit", f"track:{tid}"])
            mkvprop_args.extend(edits)

        # 4. EXECUTION WITH FALLBACK ENGINE
        is_mkv = ext.endswith(('.mkv', '.webm'))
        mkvprop_success = False

        if is_mkv:
            try:
                proc_mkv = await asyncio.create_subprocess_exec(
                    *mkvprop_args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
                    preexec_fn=_router_low_prio,
                )
                await proc_mkv.communicate()
                if proc_mkv.returncode == 0:
                    mkvprop_success = True
            except Exception:
                pass

        if not mkvprop_success:
            temp_out = str(file_path) + ".tmp" + Path(file_path).suffix
            ffmpeg_args.append(str(temp_out))
            
            proc_ff = await asyncio.create_subprocess_exec(
                *ffmpeg_args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
                preexec_fn=_router_low_prio,
            )
            await proc_ff.communicate()
            
            if proc_ff.returncode == 0 and os.path.exists(temp_out):
                os.replace(temp_out, str(file_path))
            else:
                if os.path.exists(temp_out):
                    os.remove(temp_out)

    except Exception as e:
        pass # Silently proceed so the upload doesn't crash if metadata engines fail

async def _execute_restricted_download_upload(client, acc, chatid, msgid, dest_chat_id, dest_thread_id, msg, msg_type, index, total_count, status_message, delay, user_id, task_uuid, header_text, source_username=None):
    
    if msg_type == "Text":
        set_task_phase(user_id, task_uuid, "Copying", "Sending text message...", current_file=f"Text #{msgid}", part_total=0)
        try:
            await safe_send(client, user_id, dest_chat_id, task_uuid, True, client.send_message, chat_id=dest_chat_id, text=msg.text, entities=msg.entities, message_thread_id=dest_thread_id)
            return True
        except Exception:
            if acc:
                try:
                    await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_message, chat_id=dest_chat_id, text=msg.text, entities=msg.entities, message_thread_id=dest_thread_id)
                    return True
                except: return False
            return False

    folder_name = task_uuid if task_uuid else str(getattr(status_message, "id", "dummy"))
    task_folder_path = Path(f"./downloads_{INSTANCE_ID}/{user_id}/{folder_name}/")
    task_folder_path.mkdir(parents=True, exist_ok=True)

    task_info = ACTIVE_PROCESSES.get(user_id, {}).get(task_uuid, {})
    cleanup_tags = task_info.get("cleanup_keywords", [])
    original_filename = None
    if msg.document and msg.document.file_name:
        original_filename = msg.document.file_name
    elif msg.video and msg.video.file_name:
        original_filename = msg.video.file_name
    elif msg.audio and msg.audio.file_name:
        original_filename = msg.audio.file_name
    elif msg_type == "Photo":
        original_filename = f"{msgid}.jpg"
    elif msg_type == "Voice":
        original_filename = f"{msgid}.ogg"

    if not original_filename:
        import re
        ext = ".mp4" if msg_type == "Video" else ".mp3" if msg_type == "Audio" else ".dat"
        first_line = (msg.caption or "").split("\n")[0].strip()
        is_promo_or_url = bool(re.search(r"(https?://|t\.me/|telegram\.me/|@\w+)", first_line, re.I))
        if first_line and not is_promo_or_url:
            original_filename = first_line if first_line.lower().endswith(ext) else first_line + ext
        else:
            original_filename = f"{msgid}{ext}"

    # Clean the filename using global CLEANUP_TAGS + per-task cleanup_keywords
    clean_orig_name = clean_media_text(original_filename, custom_tags=cleanup_tags)
    safe_filename = build_media_filename(clean_orig_name, msg, index)
    safe_filename = clean_media_text(safe_filename, custom_tags=cleanup_tags)

    if not safe_filename.strip(): safe_filename = f"{msgid}.dat"
    file_path_to_save = task_folder_path / safe_filename
    ph_path = await _prepare_task_thumbnail(client, task_folder_path, user_id, task_uuid)

    # 🟢 DEFINED EARLY: Define fetcher first before we use it in the UI label!
    fetcher = acc if acc else client

    # 🟢 [NEW] Save current file name to active processes for Web UI
    if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
        ACTIVE_PROCESSES[user_id][task_uuid]["current_file"] = safe_filename
        ACTIVE_PROCESSES[user_id][task_uuid]["fetcher"] = _get_client_label(fetcher)
        
        predicted_uploader = get_dynamic_upload_client(client, acc, user_id, task_uuid, index)
        ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(predicted_uploader)

    # 🟢 [FIX] Wipe previous file's progress and set initial phase so UI never shows stale numbers
    if task_uuid:
        PROGRESS.pop(f"{task_uuid}:down", None)
        PROGRESS.pop(f"{task_uuid}:up", None)
        set_task_phase(user_id, task_uuid, "Preparing", "Initializing transfer...", current_file=safe_filename, part_total=0)
        
    file_path = None
    download_success = False

    is_premium = False
    try:
        if acc:
            me = acc.me if acc.me else await acc.get_me()
            if me.is_premium: is_premium = True
    except Exception: pass
    
    # 🟢 DYNAMIC SPLIT LIMIT: Calculates 4GB vs 2GB buffers cleanly
    split_limit = (3980 * 1024 * 1024) if is_premium else (1980 * 1024 * 1024)

    # 🟢 Define the watcher shield variable
    is_w_task = False
    if user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
        is_w_task = ACTIVE_PROCESSES[user_id][task_uuid].get("is_watcher", False)

    def _is_cancelled():
        return bool((batch_temp.IS_BATCH.get(user_id) and not is_w_task) or (task_uuid and CANCEL_FLAGS.get(task_uuid)))

    last_error_reason = None
    file_size = 0
    try: 
        for attempt in range(3):
            if _is_cancelled():
                _set_task_result_reason(user_id, task_uuid, "task cancelled before file processing")
                return False
            try:
                msg_fresh = msg if (attempt == 0 and msg and not getattr(msg, "empty", False)) else await fetcher.get_messages(chatid, msgid)
                if not msg_fresh or msg_fresh.empty:
                    _set_task_result_reason(user_id, task_uuid, "source message missing or deleted")
                    return False
                
                file_size = 0
                if msg_fresh.document: file_size = int(msg_fresh.document.file_size or 0)
                elif msg_fresh.video: file_size = int(msg_fresh.video.file_size or 0)
                elif msg_fresh.audio: file_size = int(msg_fresh.audio.file_size or 0)
                elif getattr(msg_fresh, "animation", None): file_size = int(msg_fresh.animation.file_size or 0)
                elif getattr(msg_fresh, "voice", None): file_size = int(msg_fresh.voice.file_size or 0)
                elif getattr(msg_fresh, "photo", None): file_size = int(getattr(msg_fresh.photo, "file_size", 0) or 0)

                if file_size > split_limit:
                    if is_premium and acc:
                        if USER_DOWNLOAD_SEMAPHORES[user_id].locked():
                            set_task_phase(user_id, task_uuid, "Queued", "Waiting for download slot...")
                            try:
                                if status_message: await status_message.edit_text(f"🚀 **Large File ({_pretty_bytes(file_size)})**\n⏳ Waiting in Download Queue...")
                            except FloodWait: pass
                        async with USER_DOWNLOAD_SEMAPHORES[user_id]:
                            init_task_transfer(task_uuid, "down", file_size)
                            set_task_phase(user_id, task_uuid, "Downloading", f"Downloading ({_pretty_bytes(file_size)})...")
                            file_path = await hyper_download_media(
                                fetcher, msg_fresh, file_name=str(file_path_to_save),
                                user_id=user_id, dump_chat=dest_chat_id, dump_thread_id=dest_thread_id,
                                progress=progress, progress_args=["down", task_uuid],
                                cancel_check=_is_cancelled,
                            )
                        
                        if not file_path or not os.path.exists(file_path) or os.path.getsize(file_path) == 0:
                            raise RuntimeError("HyperDL/Pyrogram download returned empty/missing file")

                        if cleanup_tags:
                            set_task_phase(user_id, task_uuid, "Cleaning Metadata", "Stripping tags from media streams...")
                        await process_internal_metadata(file_path, cleanup_tags) # 🟢 NEW
                        
                        set_task_phase(user_id, task_uuid, "Preparing Upload", "Opening Premium upload session...")
                        if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
                            ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(acc)
                        try:
                            if status_message: await status_message.edit_text(f"☁️ **Uploading via Premium Session...**")
                        except FloodWait: pass
                        
                        bot_id = client.me.id if getattr(client, "me", None) else int(BOT_TOKEN.split(":")[0])
                        log_chat_id, log_topic_id = await get_fallback_log_chat(acc, user_id, bot_id=bot_id)
                        
                        # --- 🟢 PRESERVE SOURCE CAPTION & CLEAN TAGS ---
                        if msg_fresh.caption:
                            caption, caption_entities = clean_caption(
                                msg_fresh.caption,
                                msg_fresh.caption_entities,
                                custom_tags=cleanup_tags
                            )
                            p_mode = None
                        else:
                            custom_cap = await build_rich_caption(file_path, msg_type, msg_fresh, override_name=safe_filename)
                            if custom_cap:
                                caption = custom_cap
                                caption_entities = None
                                p_mode = enums.ParseMode.HTML
                            else:
                                caption, caption_entities = None, None
                                p_mode = None

                        a_dur = getattr(msg_fresh.audio, "duration", 0) if getattr(msg_fresh, "audio", None) else 0
                        a_perf = getattr(msg_fresh.audio, "performer", None) if getattr(msg_fresh, "audio", None) else None
                        a_tit = getattr(msg_fresh.audio, "title", None) if getattr(msg_fresh, "audio", None) else None
                        a_perf = clean_media_text(a_perf) if a_perf else a_perf
                        a_tit = clean_media_text(a_tit) if a_tit else a_tit

                        # 🟢 SMART AUDIO TAG EXTRACTOR: Fixes <unknown> artists!
                        if msg_type == "Audio":
                            if not a_perf or a_perf.lower() in ["unknown", "<unknown>"]:
                                clean_name = os.path.splitext(safe_filename)[0]
                                if " - " in clean_name:
                                    parts = clean_name.split(" - ", 1)
                                    a_perf = parts[0].strip() # Artist is before the dash
                                    if not a_tit or a_tit.lower() in ["unknown", "<unknown>", clean_name.lower()]:
                                        a_tit = parts[1].strip() # Title is after the dash
                                else:
                                    a_perf = "Unknown Artist"
                            if not a_tit or a_tit.lower() in ["unknown", "<unknown>"]:
                                a_tit = os.path.splitext(safe_filename)[0]

                        v_dur = getattr(msg_fresh.video, "duration", 0) if getattr(msg_fresh, "video", None) else 0
                        v_w = getattr(msg_fresh.video, "width", 0) if getattr(msg_fresh, "video", None) else 0
                        v_h = getattr(msg_fresh.video, "height", 0) if getattr(msg_fresh, "video", None) else 0

                        sent_msg = None
                        
                        try:
                            kwargs = {"chat_id": log_chat_id, "caption": caption}
                            if log_topic_id: kwargs["message_thread_id"] = log_topic_id
                            if caption_entities: kwargs["caption_entities"] = caption_entities
                            if p_mode: kwargs["parse_mode"] = p_mode
                            if ph_path and os.path.exists(ph_path): kwargs["thumb"] = ph_path
                            p_args = ["up", task_uuid]
                            prem_sz = os.path.getsize(file_path) if os.path.exists(file_path) else file_size
                            init_task_transfer(task_uuid, "up", prem_sz)
                            set_task_phase(user_id, task_uuid, "Uploading", f"Uploading via Premium ({_pretty_bytes(prem_sz)})...")
                            
                            async with hyper_upload_lease(acc):
                                if "Document" == msg_type: sent_msg = await safe_send(acc, user_id, log_chat_id, task_uuid, False, acc.send_document, document=file_path, progress=progress, progress_args=p_args, **kwargs)
                                elif "Video" == msg_type: sent_msg = await safe_send(acc, user_id, log_chat_id, task_uuid, False, acc.send_video, video=file_path, duration=v_dur, width=v_w, height=v_h, progress=progress, progress_args=p_args, **kwargs)
                                elif "Audio" == msg_type: sent_msg = await safe_send(acc, user_id, log_chat_id, task_uuid, False, acc.send_audio, audio=file_path, duration=a_dur, performer=a_perf, title=a_tit, progress=progress, progress_args=p_args, **kwargs)
                                else: sent_msg = await safe_send(acc, user_id, log_chat_id, task_uuid, False, acc.send_document, document=file_path, progress=progress, progress_args=p_args, **kwargs)
                            
                            if sent_msg:
                                set_task_phase(user_id, task_uuid, "Finalizing", "Delivering to destination...")
                                try:
                                    bot_read_chat_id = user_id if log_chat_id == bot_id else log_chat_id
                                    await safe_send(client, user_id, dest_chat_id, task_uuid, True, client.copy_message, chat_id=dest_chat_id, from_chat_id=bot_read_chat_id, message_id=sent_msg.id, message_thread_id=dest_thread_id)
                                except Exception:
                                    await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.copy_message, chat_id=dest_chat_id, from_chat_id=log_chat_id, message_id=sent_msg.id, message_thread_id=dest_thread_id)
                        except Exception as up_err:
                            raise up_err
                        finally:
                            try:
                                if file_path and os.path.exists(file_path): os.remove(file_path)
                            except Exception: pass
                        return True
                    else:
                        if USER_DOWNLOAD_SEMAPHORES[user_id].locked():
                            set_task_phase(user_id, task_uuid, "Queued", "Waiting for download slot...")
                            try:
                                if status_message: await status_message.edit_text(f"✂️ **Large File ({_pretty_bytes(file_size)})**\n⏳ Waiting in Download Queue...")
                            except FloodWait: pass
                        async with USER_DOWNLOAD_SEMAPHORES[user_id]:
                            init_task_transfer(task_uuid, "down", file_size)
                            set_task_phase(user_id, task_uuid, "Downloading", f"Downloading ({_pretty_bytes(file_size)})...")
                            file_path = await hyper_download_media(
                                fetcher, msg_fresh, file_name=str(file_path_to_save),
                                user_id=user_id, dump_chat=dest_chat_id, dump_thread_id=dest_thread_id,
                                progress=progress, progress_args=["down", task_uuid],
                                cancel_check=_is_cancelled,
                            )
                        
                        if not file_path or not os.path.exists(file_path) or os.path.getsize(file_path) == 0:
                            raise RuntimeError("HyperDL/Pyrogram download returned empty/missing file")

                        if cleanup_tags:
                            set_task_phase(user_id, task_uuid, "Cleaning Metadata", "Stripping tags from media streams...")
                        await process_internal_metadata(file_path, cleanup_tags) # 🟢 NEW
                        
                        set_task_phase(user_id, task_uuid, "Splitting", f"Splitting {_pretty_bytes(file_size)} into parts...")
                        try:
                            if status_message: await status_message.edit_text(f"✂️ **Splitting large file ({_pretty_bytes(file_size)})...**")
                        except FloodWait: pass

                        # --- 🟢 PRESERVE SOURCE CAPTION & CLEAN TAGS FOR SPLIT PARTS ---
                        if msg_fresh.caption:
                            caption, caption_entities = clean_caption(
                                msg_fresh.caption,
                                msg_fresh.caption_entities,
                                custom_tags=cleanup_tags
                            )
                            p_mode = None
                        else:
                            custom_cap = await build_rich_caption(file_path, msg_type, msg_fresh, override_name=safe_filename)
                            if custom_cap:
                                caption = custom_cap
                                caption_entities = None
                                p_mode = enums.ParseMode.HTML
                            else:
                                caption, caption_entities = None, None
                                p_mode = None

                        # 🟢 USE DYNAMIC CHUNK SIZE (Based on Premium)
                        parts = await split_file_python(file_path, chunk_size=split_limit)
                        # Remove full source file immediately after split to reclaim gigabytes before upload
                        try:
                            if file_path and os.path.exists(file_path):
                                await asyncio.to_thread(os.remove, file_path)
                        except Exception:
                            pass

                    is_dest_dm_split = isinstance(dest_chat_id, int) and dest_chat_id > 0
                    total_parts = len(parts)
                    async with USER_SEMAPHORES[user_id]:
                        async with SERVER_UPLOAD_LIMIT:
                            for p_idx, part in enumerate(parts):
                                if _is_cancelled(): raise Exception("CANCELLED")
                                upload_client = acc if (is_dest_dm_split and acc) else get_dynamic_upload_client(client, acc, user_id, task_uuid, index + p_idx)
                                is_bot_part = (upload_client is not acc)
                                part_size = os.path.getsize(part) if os.path.exists(part) else 0
                                part_name = Path(part).name
                                if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
                                    ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(upload_client)
                                
                                # 🟢 DYNAMIC CAPTION (no repeated mediainfo on every split part)
                                if msg_fresh.caption:
                                    final_cap = caption
                                else:
                                    if caption and "\n\n" in caption:
                                        meta_tail = caption.split("\n\n", 1)[1]
                                        final_cap = f"<b>{html.escape(part_name)}</b>\n\n🗂 <code>{_pretty_bytes(part_size)}</code>" + (
                                            meta_tail.split("</code>", 1)[1] if "</code>" in meta_tail else ""
                                        )
                                    else:
                                        final_cap = f"<b>{html.escape(part_name)}</b>\n\n🗂 <code>{_pretty_bytes(part_size)}</code>"

                                while True:
                                    await USER_FLOOD_LOCKS[user_id].wait_if_locked() 
                                    try:
                                        init_task_transfer(task_uuid, "up", part_size)
                                        set_task_phase(
                                            user_id, task_uuid, "Uploading",
                                            f"Part {p_idx + 1}/{total_parts} ({_pretty_bytes(part_size)})",
                                            current_file=part_name, part_index=p_idx + 1, part_total=total_parts,
                                        )
                                        kwargs = {
                                            "chat_id": dest_chat_id,
                                            "document": str(part),
                                            "caption": final_cap,
                                            "progress": progress,
                                            "progress_args": ["up", task_uuid],
                                        }
                                        if caption_entities: kwargs["caption_entities"] = caption_entities
                                        if p_mode: kwargs["parse_mode"] = p_mode
                                        if dest_thread_id: kwargs["message_thread_id"] = dest_thread_id
                                        if ph_path and os.path.exists(ph_path): kwargs["thumb"] = ph_path
                                        
                                        try:
                                            async with hyper_upload_lease(upload_client):
                                                await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_part, upload_client.send_document, **kwargs)
                                        except Exception as part_up_err:
                                            if isinstance(part_up_err, FloodWait) or "CANCELLED" in str(part_up_err).upper():
                                                raise part_up_err
                                            if acc and is_bot_part:
                                                if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
                                                    ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(acc)
                                                init_task_transfer(task_uuid, "up", part_size)
                                                set_task_phase(
                                                    user_id, task_uuid, "Uploading",
                                                    f"Part {p_idx + 1}/{total_parts} (User Session)",
                                                    current_file=part_name, part_index=p_idx + 1, part_total=total_parts,
                                                )
                                                async with hyper_upload_lease(acc):
                                                    await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_document, **kwargs)
                                            else:
                                                raise
                                        break
                                    except FloodWait as e: 
                                        if e.value > 300: raise e
                                        set_task_phase(user_id, task_uuid, "FloodWait", f"Rate limit: waiting {e.value + 5}s...")
                                        USER_FLOOD_LOCKS[user_id].set_lock(e.value + 5) 
                                        await asyncio.sleep(e.value + 5)
                                    except Exception as part_err:
                                        last_error_reason = f"part upload failed ({Path(part).name}): {type(part_err).__name__}: {part_err}"
                                        _set_task_result_reason(user_id, task_uuid, last_error_reason)
                                        asyncio.create_task(
                                            _notify_failed_msg_to_log_channel(
                                                user_id, task_uuid, chatid, msgid, Path(part).name, last_error_reason,
                                                source_username=source_username,
                                            )
                                        )
                                        break
                                try: 
                                    if os.path.exists(part): os.remove(part)
                                except Exception: pass
                    
                    try:
                        if file_path and os.path.exists(file_path): os.remove(file_path)
                    except Exception: pass
                    return True 
                else:
                    if USER_DOWNLOAD_SEMAPHORES[user_id].locked():
                        set_task_phase(user_id, task_uuid, "Queued", "Waiting for download slot...")
                        try:
                            if status_message: await status_message.edit_text(f"⏳ **Queued...**\nWaiting for active download to finish...")
                        except FloodWait: pass
                    async with USER_DOWNLOAD_SEMAPHORES[user_id]:
                        init_task_transfer(task_uuid, "down", file_size)
                        set_task_phase(
                            user_id, task_uuid, "Downloading",
                            f"Downloading ({_pretty_bytes(file_size)})..." if file_size else "Downloading...",
                        )
                        file_path = await asyncio.wait_for(
                            hyper_download_media(
                                fetcher, msg_fresh, file_name=str(file_path_to_save),
                                user_id=user_id, dump_chat=dest_chat_id, dump_thread_id=dest_thread_id,
                                progress=progress, progress_args=["down", task_uuid],
                                cancel_check=_is_cancelled,
                            ),
                            timeout=1200
                        )

                    if not file_path or not os.path.exists(file_path) or os.path.getsize(file_path) == 0:
                        raise RuntimeError("HyperDL/Pyrogram download returned empty/missing file")

                    if cleanup_tags:
                        set_task_phase(user_id, task_uuid, "Cleaning Metadata", "Stripping tags from media streams...")
                    await process_internal_metadata(file_path, cleanup_tags) # 🟢 NEW
                
                try:
                    if ph_path == "REMOVE":
                        ph_path = None
                    else:
                        thumb = None
                        if msg_fresh.document and msg_fresh.document.thumbs: thumb = msg_fresh.document.thumbs[0]
                        elif msg_fresh.video and msg_fresh.video.thumbs: thumb = msg_fresh.video.thumbs[0]
                        elif msg_fresh.audio and msg_fresh.audio.thumbs: thumb = msg_fresh.audio.thumbs[0]
                        if thumb and not ph_path:
                            set_task_phase(user_id, task_uuid, "Preparing Upload", "Fetching thumbnail...")
                            ph_path = await fetcher.download_media(thumb.file_id, file_name=str(task_folder_path / "thumb.jpg"))
                except Exception: pass

                download_success = True
                break
            except FloodWait as e: 
                if e.value > 300: raise e
                set_task_phase(user_id, task_uuid, "FloodWait", f"Rate limit: waiting {e.value + 5}s...")
                USER_FLOOD_LOCKS[user_id].set_lock(e.value + 5) 
                await asyncio.sleep(e.value + 5)
            except Exception as e:
                if _is_cancelled() or "CANCELLED" in str(e) or type(e).__name__ == "StopTransmission":
                    return False
                last_error_reason = f"{type(e).__name__}: {e}"
                _set_task_result_reason(user_id, task_uuid, f"download attempt {attempt + 1}/3 failed: {last_error_reason}")
                logger.warning(
                    "FILE_ATTEMPT scope=restricted user_id=%s task_id=%s source_id=%s message_id=%s file=%r attempt=%s/3 reason=%r",
                    user_id, task_uuid or "-", chatid, msgid, safe_filename, attempt + 1, last_error_reason,
                )
                if _is_tg_conn_error(e):
                    await _reset_tg_client_session(fetcher)
                await asyncio.sleep(5)

        if not download_success:
            _set_task_result_reason(user_id, task_uuid, last_error_reason or "download failed without an exception")
            return False
        if (batch_temp.IS_BATCH.get(user_id) and not is_w_task) or (task_uuid and CANCEL_FLAGS.get(task_uuid)):
            _set_task_result_reason(user_id, task_uuid, "task cancelled after download")
            return False

        set_task_phase(user_id, task_uuid, "Preparing Upload", "Reading media info...")

        # --- 🟢 PRESERVE SOURCE CAPTION & CLEAN TAGS ---
        if msg_fresh.caption:
            caption, caption_entities = clean_caption(
                msg_fresh.caption,
                msg_fresh.caption_entities,
                custom_tags=cleanup_tags
            )
            p_mode = None
        else:
            # Fallback to MediaInfo metadata box only if the source post had no caption
            custom_cap = await build_rich_caption(file_path, msg_type, msg_fresh, override_name=safe_filename)
            if custom_cap:
                caption = custom_cap
                caption_entities = None
                p_mode = enums.ParseMode.HTML
            else:
                caption, caption_entities = None, None
                p_mode = None
        
        upload_success = False

        # 🟢 NEW: Select an Upload Client (Worker Bot > Main Bot)
        file_size_final = os.path.getsize(file_path) if file_path and os.path.exists(file_path) else 0
        
        # 🟢 FORCE USER SESSION: Standard bots crash if handed files > 2GB, AND Worker bots can't upload to DMs!
        is_dest_dm = isinstance(dest_chat_id, int) and dest_chat_id > 0
        if (file_size_final > (1980 * 1024 * 1024) and is_premium and acc) or (is_dest_dm and acc):
            upload_client = acc
        else:
            upload_client = get_dynamic_upload_client(client, acc, user_id, task_uuid, index)

        if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
            ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(upload_client)
        if SERVER_UPLOAD_LIMIT.locked() or USER_SEMAPHORES[user_id].locked():
            set_task_phase(user_id, task_uuid, "Queued", "Waiting for upload slot...")

        async with SERVER_UPLOAD_LIMIT:
            async with USER_SEMAPHORES[user_id]:
                while True:
                    if (batch_temp.IS_BATCH.get(user_id) and not is_w_task) or (task_uuid and CANCEL_FLAGS.get(task_uuid)): break
                    
                    await USER_FLOOD_LOCKS[user_id].wait_if_locked() 
                    try:
                        kwargs = {"chat_id": dest_chat_id, "message_thread_id": dest_thread_id, "caption": caption}
                        if caption_entities: kwargs["caption_entities"] = caption_entities
                        if p_mode: kwargs["parse_mode"] = p_mode
                        if ph_path and os.path.exists(ph_path): kwargs["thumb"] = ph_path
                            
                        p_args = ["up", task_uuid]
                        p_func = progress

                        a_dur = getattr(msg_fresh.audio, "duration", 0) if getattr(msg_fresh, "audio", None) else 0
                        a_perf = getattr(msg_fresh.audio, "performer", None) if getattr(msg_fresh, "audio", None) else None
                        a_tit = getattr(msg_fresh.audio, "title", None) if getattr(msg_fresh, "audio", None) else None
                        a_perf = clean_media_text(a_perf) if a_perf else a_perf
                        a_tit = clean_media_text(a_tit) if a_tit else a_tit

                        if msg_type == "Audio":
                            if not a_perf or a_perf.lower() in ["unknown", "<unknown>"]:
                                clean_name = os.path.splitext(safe_filename)[0]
                                if " - " in clean_name:
                                    parts = clean_name.split(" - ", 1)
                                    a_perf = parts[0].strip() 
                                    if not a_tit or a_tit.lower() in ["unknown", "<unknown>", clean_name.lower()]:
                                        a_tit = parts[1].strip()
                                else:
                                    a_perf = "Unknown Artist"
                            if not a_tit or a_tit.lower() in ["unknown", "<unknown>"]:
                                a_tit = os.path.splitext(safe_filename)[0]

                        v_dur = getattr(msg_fresh.video, "duration", 0) if getattr(msg_fresh, "video", None) else 0
                        v_w = getattr(msg_fresh.video, "width", 0) if getattr(msg_fresh, "video", None) else 0
                        v_h = getattr(msg_fresh.video, "height", 0) if getattr(msg_fresh, "video", None) else 0

                        sent = False
                        # Safe copy of kwargs that strips unsupported parameters for Photos/Voices/Stickers
                        upload_kwargs = dict(kwargs)
                        if msg_type in ("Photo", "Voice", "Sticker"):
                            upload_kwargs.pop("thumb", None)
                        if msg_type == "Sticker":
                            upload_kwargs.pop("caption", None)
                            upload_kwargs.pop("caption_entities", None)
                            upload_kwargs.pop("parse_mode", None)

                        is_bot_uploader = (upload_client is not acc)
                        init_task_transfer(task_uuid, "up", file_size_final)
                        set_task_phase(
                            user_id, task_uuid, "Uploading",
                            f"Uploading ({_pretty_bytes(file_size_final)})..." if file_size_final else "Uploading...",
                        )
                        try:
                            async with hyper_upload_lease(upload_client):
                                if msg_type == "Document": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_document, document=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                elif msg_type == "Video": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_video, video=file_path, duration=v_dur, width=v_w, height=v_h, progress=p_func, progress_args=p_args, **upload_kwargs)
                                elif msg_type == "Audio": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_audio, audio=file_path, duration=a_dur, performer=a_perf, title=a_tit, progress=p_func, progress_args=p_args, **upload_kwargs)
                                elif msg_type == "Photo": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_photo, photo=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                elif msg_type == "Voice": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_voice, voice=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                elif msg_type == "Animation": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_animation, animation=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                elif msg_type == "Sticker": await safe_send(upload_client, user_id, dest_chat_id, task_uuid, is_bot_uploader, upload_client.send_sticker, chat_id=dest_chat_id, sticker=file_path, message_thread_id=dest_thread_id)
                                else:
                                    raise ValueError(f"Unsupported upload type: {msg_type}")
                            sent = True
                        except Exception as up_err:
                            if isinstance(up_err, FloodWait) or "CANCELLED" in str(up_err).upper():
                                raise up_err
                            if acc and upload_client is not acc:
                                if task_uuid and user_id in ACTIVE_PROCESSES and task_uuid in ACTIVE_PROCESSES[user_id]:
                                    ACTIVE_PROCESSES[user_id][task_uuid]["uploader"] = _get_client_label(acc)
                                init_task_transfer(task_uuid, "up", file_size_final)
                                set_task_phase(user_id, task_uuid, "Uploading", "Retrying via User Session...")
                                async with hyper_upload_lease(acc):
                                    if msg_type == "Document": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_document, document=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                    elif msg_type == "Video": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_video, video=file_path, duration=v_dur, width=v_w, height=v_h, progress=p_func, progress_args=p_args, **upload_kwargs)
                                    elif msg_type == "Audio": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_audio, audio=file_path, duration=a_dur, performer=a_perf, title=a_tit, progress=p_func, progress_args=p_args, **upload_kwargs)
                                    elif msg_type == "Photo": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_photo, photo=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                    elif msg_type == "Voice": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_voice, voice=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                    elif msg_type == "Animation": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_animation, animation=file_path, progress=p_func, progress_args=p_args, **upload_kwargs)
                                    elif msg_type == "Sticker": await safe_send(acc, user_id, dest_chat_id, task_uuid, False, acc.send_sticker, chat_id=dest_chat_id, sticker=file_path, message_thread_id=dest_thread_id)
                                    else:
                                        raise ValueError(f"Unsupported upload type: {msg_type}")
                                sent = True
                            else:
                                raise up_err

                        if sent:
                            upload_success = True
                            break
                    except FloodWait as e:
                        if e.value > 300: raise e
                        set_task_phase(user_id, task_uuid, "FloodWait", f"Rate limit: waiting {e.value + 5}s...")
                        USER_FLOOD_LOCKS[user_id].set_lock(e.value + 5) 
                        await asyncio.sleep(e.value + 5)
                    except Exception as e:
                        if "CANCELLED" in str(e): break
                        last_error_reason = f"{type(e).__name__}: {e}"
                        _set_task_result_reason(user_id, task_uuid, f"upload failed: {last_error_reason}")
                        logger.error(
                            "FILE_UPLOAD_FAILED user_id=%s task_id=%s source_id=%s message_id=%s file=%r reason=%r",
                            user_id, task_uuid or "-", chatid, msgid, safe_filename, last_error_reason,
                            exc_info=True,
                        )
                        asyncio.create_task(
                            _notify_failed_msg_to_log_channel(
                                user_id, task_uuid, chatid, msgid, safe_filename, last_error_reason,
                                source_username=source_username,
                            )
                        )
                        break
        
        if not upload_success and not last_error_reason:
            _set_task_result_reason(user_id, task_uuid, "upload did not complete; task was cancelled or sender returned no result")
        return upload_success

    finally:
        if task_uuid:
            PROGRESS.pop(f"{task_uuid}:down", None)
            PROGRESS.pop(f"{task_uuid}:up", None)
            set_task_phase(user_id, task_uuid, "Waiting", "Moving to next item...", part_total=0)
        try:
            if 'task_folder_path' in locals() and task_folder_path.exists():
                await asyncio.to_thread(shutil.rmtree, task_folder_path, True)
        except Exception:
            pass
        if file_size >= 50 * 1024 * 1024:
            _router_trim_heap()

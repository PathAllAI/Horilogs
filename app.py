import os, asyncio, time, base64, io
from fastapi import FastAPI, HTTPException, Request, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import (
    User, Channel, MessageMediaPhoto, MessageMediaDocument,
    InputPeerUser, InputPeerChannel, InputPeerChat,
    UserProfilePhoto, ChatPhoto
)
from telethon.tl.functions.photos import GetUserPhotosRequest
from telethon.errors import (
    SessionPasswordNeededError, FloodWaitError,
    MessageIdInvalidError, MessageNotModifiedError,
    ForbiddenError, ChatAdminRequiredError,
)
import uvicorn
import psycopg2
from psycopg2.extras import RealDictCursor

app = FastAPI(docs_url="/docs", redoc_url="/redoc")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

API_ID   = int(os.environ.get("TG_API_ID", "0"))
API_HASH = os.environ.get("TG_API_HASH", "")
DB_URL   = os.environ.get("DATABASE_URL", "")

# ── Global error handlers ──────────────────────────────────────

@app.exception_handler(Exception)
async def global_exc(request: Request, exc: Exception):
    return JSONResponse(status_code=500, content={"detail": str(exc) or "Internal server error"})

@app.exception_handler(HTTPException)
async def http_exc(request: Request, exc: HTTPException):
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

# ── DB ─────────────────────────────────────────────────────────

def get_db():
    if not DB_URL:
        raise HTTPException(500, "DATABASE_URL not configured")
    return psycopg2.connect(DB_URL, cursor_factory=RealDictCursor)

def init_db():
    if not DB_URL:
        print("WARNING: DATABASE_URL not set")
        return
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    phone TEXT PRIMARY KEY,
                    session_string TEXT,
                    name TEXT,
                    username TEXT,
                    tg_id BIGINT,
                    created_at BIGINT,
                    last_seen BIGINT
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS pending_codes (
                    phone TEXT PRIMARY KEY,
                    phone_code_hash TEXT,
                    pending_session TEXT,
                    created_at BIGINT
                )
            """)
            cur.execute("ALTER TABLE pending_codes ADD COLUMN IF NOT EXISTS pending_session TEXT")
        conn.commit()

try:
    init_db()
except Exception as e:
    print(f"DB init warning: {e}")

def save_session(phone, session_string, name, username, tg_id):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users (phone, session_string, name, username, tg_id, created_at, last_seen)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (phone) DO UPDATE SET
                    session_string=EXCLUDED.session_string,
                    name=EXCLUDED.name, username=EXCLUDED.username,
                    tg_id=EXCLUDED.tg_id, last_seen=EXCLUDED.last_seen
            """, (phone, session_string, name, username, tg_id, int(time.time()), int(time.time())))
        conn.commit()

def load_session(phone):
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM users WHERE phone=%s", (phone,))
                return cur.fetchone()
    except Exception as e:
        print(f"load_session error: {e}")
        return None

def save_pending(phone, phone_code_hash, pending_session):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pending_codes (phone, phone_code_hash, pending_session, created_at)
                VALUES (%s,%s,%s,%s)
                ON CONFLICT (phone) DO UPDATE SET
                    phone_code_hash=EXCLUDED.phone_code_hash,
                    pending_session=EXCLUDED.pending_session,
                    created_at=EXCLUDED.created_at
            """, (phone, phone_code_hash, pending_session, int(time.time())))
        conn.commit()

def load_pending(phone):
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT phone_code_hash, pending_session FROM pending_codes WHERE phone=%s", (phone,))
                row = cur.fetchone()
                return (row["phone_code_hash"], row["pending_session"]) if row else (None, None)
    except:
        return None, None

def delete_pending(phone):
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM pending_codes WHERE phone=%s", (phone,))
            conn.commit()
    except: pass

def update_last_seen(phone):
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE users SET last_seen=%s WHERE phone=%s", (int(time.time()), phone))
            conn.commit()
    except: pass

# ── Telegram helpers ───────────────────────────────────────────

def media_info(msg):
    if not msg.media: return None, None
    if isinstance(msg.media, MessageMediaPhoto):
        return "photo", "Photo"
    if isinstance(msg.media, MessageMediaDocument):
        mime = getattr(msg.media.document, "mime_type", "")
        if "video" in mime: return "video", "Video"
        if "audio" in mime or "ogg" in mime: return "audio", "Voice/Audio"
        for attr in getattr(msg.media.document, "attributes", []):
            fn = getattr(attr, "file_name", None)
            if fn: return "document", fn
        return "document", "Document"
    return None, None

def peer_name(entity):
    if isinstance(entity, User):
        return ((entity.first_name or "") + " " + (entity.last_name or "")).strip() or entity.phone or str(entity.id)
    return getattr(entity, "title", None) or str(entity.id)

def make_client(session_str=""):
    return TelegramClient(StringSession(session_str), API_ID, API_HASH)

async def resolve_entity(client, dialog_id, phone):
    """
    Resolve a Telegram entity from dialog_id.
    StringSession doesn't persist entity cache between requests, so
    get_entity(raw_int) fails unless the access hash was seen before.
    Fallback: call get_dialogs() which repopulates the cache, then retry.
    Also saves the refreshed session back to DB so future calls work instantly.
    """
    try:
        return await client.get_entity(dialog_id)
    except Exception:
        pass
    # Fallback — repopulate entity cache via get_dialogs
    await client.get_dialogs(limit=200)
    # Save enriched session so future requests skip this fallback
    try:
        user = load_session(phone)
        if user:
            updated = client.session.save()
            save_session(phone, updated, user["name"], user["username"], user["tg_id"])
    except Exception as se:
        print(f"session re-save warning: {se}")
    return await client.get_entity(dialog_id)

def serialize_msg(m, me_id):
    mtype, mlabel = media_info(m)
    reply_to = None
    if m.reply_to and hasattr(m.reply_to, 'reply_to_msg_id'):
        reply_to = m.reply_to.reply_to_msg_id
    return {
        "id": m.id,
        "from_me": m.sender_id == me_id,
        "text": m.message or "",
        "date": int(m.date.timestamp()) if m.date else 0,
        "media_type": mtype,
        "media_label": mlabel,
        "reply_to_id": reply_to,
        "edited": bool(m.edit_date),
    }

# ── Models ─────────────────────────────────────────────────────

class PhoneReq(BaseModel):
    phone: str

class SignInReq(BaseModel):
    phone: str
    code: str
    phone_code_hash: str = ""
    password: str = ""

class SessionReq(BaseModel):
    phone: str

class SendMsgReq(BaseModel):
    phone: str
    dialog_id: int
    text: str
    reply_to_id: int = 0

class EditMsgReq(BaseModel):
    phone: str
    dialog_id: int
    message_id: int
    text: str

class DeleteMsgReq(BaseModel):
    phone: str
    dialog_id: int
    message_ids: list[int]

class MessagesReq(BaseModel):
    phone: str
    dialog_id: int
    limit: int = 80
    offset_id: int = 0

class PollReq(BaseModel):
    phone: str
    dialog_id: int
    last_id: int

class MediaReq(BaseModel):
    phone: str
    dialog_id: int
    message_id: int

class AvatarReq(BaseModel):
    phone: str
    dialog_id: int

class StatusReq(BaseModel):
    phone: str
    dialog_id: int

# ── Auth routes ────────────────────────────────────────────────

@app.get("/")
async def root():
    return {"status": "ok", "service": "Telegram CRM v2", "api_ready": API_ID != 0}

@app.get("/ping")
async def ping():
    return {"pong": True, "ts": int(time.time())}

@app.get("/healthz")
async def healthz():
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS ok")
        return {"db": "connected"}
    except Exception as e:
        return {"db": "error", "detail": str(e)}

@app.post("/send_code")
async def send_code(req: PhoneReq):
    try:
        existing = load_session(req.phone)
        if existing and existing["session_string"]:
            try:
                async with make_client(existing["session_string"]) as client:
                    me = await client.get_me()
                    if me:
                        update_last_seen(req.phone)
                        return {"already_authed": True, "name": peer_name(me)}
            except: pass
    except: pass

    client = make_client()
    try:
        await client.connect()
        try:
            result = await client.send_code_request(req.phone)
        except FloodWaitError as e:
            raise HTTPException(429, f"Flood wait: {e.seconds}s")
        except Exception as e:
            raise HTTPException(400, f"Failed to send code: {e}")
        partial = client.session.save()
        save_pending(req.phone, result.phone_code_hash, partial)
        return {"phone_code_hash": result.phone_code_hash, "already_authed": False}
    finally:
        try: await client.disconnect()
        except: pass

@app.post("/sign_in")
async def sign_in(req: SignInReq):
    if not API_ID or not API_HASH:
        raise HTTPException(500, "Telegram API credentials not configured")
    phone_code_hash, pending_session = load_pending(req.phone)
    if not phone_code_hash:
        phone_code_hash = req.phone_code_hash
    if not phone_code_hash:
        raise HTTPException(400, "No pending code. Request a new code.")

    client = make_client(pending_session or "")
    try:
        await client.connect()
        try:
            await client.sign_in(req.phone, req.code, phone_code_hash=phone_code_hash)
        except SessionPasswordNeededError:
            if not req.password:
                raise HTTPException(401, "2FA_REQUIRED")
            await client.sign_in(password=req.password)
        except Exception as e:
            raise HTTPException(400, f"Sign in failed: {e}")
        me = await client.get_me()
        full_session = client.session.save()
        name = peer_name(me)
        save_session(req.phone, full_session, name, me.username, me.id)
        delete_pending(req.phone)
        return {"ok": True, "name": name, "username": me.username, "tg_id": me.id}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, f"Unexpected: {e}")
    finally:
        try: await client.disconnect()
        except: pass

@app.post("/logout")
async def logout(req: SessionReq):
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE users SET session_string=NULL WHERE phone=%s", (req.phone,))
            conn.commit()
    except Exception as e:
        raise HTTPException(500, str(e))
    return {"ok": True}

# ── Dialog / message routes ────────────────────────────────────

@app.post("/dialogs")
async def get_dialogs(req: SessionReq):
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    update_last_seen(req.phone)
    try:
        async with make_client(user["session_string"]) as client:
            dialogs = await client.get_dialogs(limit=150)

            # ── Save updated session string back to DB ──────────────
            # get_dialogs() populates Telethon's entity cache (access hashes
            # for every contact). Saving the session here means subsequent
            # calls like get_entity(user_id) will resolve correctly instead
            # of throwing "Could not find input entity for PeerUser(...)".
            try:
                updated_session = client.session.save()
                save_session(req.phone, updated_session,
                             user["name"], user["username"], user["tg_id"])
            except Exception as se:
                print(f"session re-save warning: {se}")

            result = []
            for d in dialogs:
                try:
                    e = d.entity
                    last = d.message
                    result.append({
                        "id": d.id,
                        "name": peer_name(e),
                        "username": getattr(e, "username", None),
                        "phone": getattr(e, "phone", None),
                        "unread": d.unread_count,
                        "last_message": (last.message or "") if last else "",
                        "last_date": int(last.date.timestamp()) if last and last.date else 0,
                        "type": "user" if isinstance(e, User) else ("channel" if isinstance(e, Channel) else "group"),
                        "has_photo": bool(getattr(e, "photo", None))
                    })
                except Exception as row_err:
                    print(f"Dialog parse error: {row_err}")
            return result
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/messages")
async def get_messages(req: MessagesReq):
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            me = await client.get_me()
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            kwargs = {"limit": req.limit}
            if req.offset_id:
                kwargs["offset_id"] = req.offset_id
                kwargs["reverse"] = False
            msgs = await client.get_messages(entity, **kwargs)
            return [serialize_msg(m, me.id) for m in reversed(msgs)]
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/poll")
async def poll_new(req: PollReq):
    """Return only messages newer than last_id — used for live updates."""
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            me = await client.get_me()
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            msgs = await client.get_messages(entity, limit=20, min_id=req.last_id)
            return [serialize_msg(m, me.id) for m in reversed(msgs)]
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/send")
async def send_message(req: SendMsgReq):
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            kwargs = {}
            if req.reply_to_id:
                kwargs["reply_to"] = req.reply_to_id
            msg = await client.send_message(entity, req.text, **kwargs)
        return {"id": msg.id, "date": int(msg.date.timestamp())}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/edit")
async def edit_message(req: EditMsgReq):
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            await client.edit_message(entity, req.message_id, req.text)
        return {"ok": True}
    except MessageNotModifiedError:
        # Telegram rejects edits where text is identical — treat as success
        return {"ok": True, "note": "Message text unchanged"}
    except MessageIdInvalidError:
        raise HTTPException(400, "Message cannot be edited: it may be too old, a service message, or have a reply markup")
    except (ForbiddenError, ChatAdminRequiredError) as e:
        raise HTTPException(403, f"No permission to edit this message: {e}")
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/delete")
async def delete_messages(req: DeleteMsgReq):
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            await client.delete_messages(entity, req.message_ids)
        return {"ok": True}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/upload")
async def upload_file(
    phone: str = Form(...),
    dialog_id: int = Form(...),
    reply_to_id: int = Form(0),
    caption: str = Form(""),
    file: UploadFile = File(...)
):
    user = load_session(phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        data = await file.read()
        buf = io.BytesIO(data)
        buf.name = file.filename or "file"
        async with make_client(user["session_string"]) as client:
            entity = await resolve_entity(client, dialog_id, phone)
            kwargs = {"caption": caption or None}
            if reply_to_id:
                kwargs["reply_to"] = reply_to_id
            msg = await client.send_file(entity, buf, **{k:v for k,v in kwargs.items() if v is not None})
        return {"id": msg.id, "date": int(msg.date.timestamp())}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/media")
async def get_media(req: MediaReq):
    """Download a media file and return it as base64."""
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            msgs = await client.get_messages(entity, ids=req.message_id)
            if not msgs or not msgs.media:
                raise HTTPException(404, "Media not found")
            buf = io.BytesIO()
            await client.download_media(msgs, file=buf)
            buf.seek(0)
            data = buf.read()
            # Detect mime type
            mime = "application/octet-stream"
            if isinstance(msgs.media, MessageMediaPhoto):
                mime = "image/jpeg"
            elif isinstance(msgs.media, MessageMediaDocument):
                mime = getattr(msgs.media.document, "mime_type", "application/octet-stream")
            b64 = base64.b64encode(data).decode()
            return {"data": b64, "mime": mime, "filename": getattr(req, "filename", "file")}
    except HTTPException: raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/avatar")
async def get_avatar(req: AvatarReq):
    """Return contact's profile photo as base64 jpeg."""
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            entity = await resolve_entity(client, req.dialog_id, req.phone)
            buf = io.BytesIO()
            result = await client.download_profile_photo(entity, file=buf, download_big=False)
            if result is None:
                return {"data": None}
            buf.seek(0)
            b64 = base64.b64encode(buf.read()).decode()
            return {"data": b64, "mime": "image/jpeg"}
    except HTTPException: raise
    except Exception as e:
        print(f"avatar error: {e}")
        return {"data": None}

@app.post("/status")
async def get_status(req: StatusReq):
    """Return online status for a user (not applicable to groups/channels)."""
    user = load_session(req.phone)
    if not user or not user["session_string"]:
        raise HTTPException(401, "Not authenticated")
    try:
        async with make_client(user["session_string"]) as client:
            try:
                entity = await resolve_entity(client, req.dialog_id, req.phone)
            except Exception as e:
                return {"status": "unknown", "error": str(e)}

            if not isinstance(entity, User):
                return {"status": "n/a"}

            s = entity.status
            if isinstance(s, UserStatusOnline):
                return {"status": "online"}
            elif isinstance(s, UserStatusOffline):
                return {
                    "status": "offline",
                    "last_seen": int(s.was_online.timestamp()) if s.was_online else None
                }
            elif isinstance(s, UserStatusRecently):
                return {"status": "recently"}
            elif isinstance(s, UserStatusLastWeek):
                return {"status": "last_week"}
            elif isinstance(s, UserStatusLastMonth):
                return {"status": "last_month"}
            else:
                return {"status": "unknown"}
    except HTTPException: raise
    except Exception as e:
        return {"status": "unknown", "error": str(e)}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=7860)

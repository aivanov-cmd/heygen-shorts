"""Custom YouTube covers (thumbnails) stored on the Railway volume.

Files live at /videos/thumbnails/short_<id>.jpg (or .png). Claude uploads a
cover with begin_thumbnail_upload + one HTTPS PUT /thumbnail/<id> carrying the
scoped Bearer token. The n8n YouTube workflow reads it with GET /thumbnail/<id>
and the same x-api-key as GET /video/<id>, then calls YouTube thumbnails.set.
Nothing here publishes or schedules anything.
"""
import hashlib
import hmac
import json
import os
import time
from pathlib import Path

MAX_THUMB_BYTES = 2 * 1024 * 1024  # YouTube limit for custom thumbnails
TOKEN_TTL = 3600
_TYPES = {".jpg": b"image/jpeg", ".png": b"image/png"}


def sniff(raw: bytes):
    if raw[:3] == b"\xff\xd8\xff":
        return ".jpg"
    if raw[:8] == b"\x89PNG\r\n\x1a\n":
        return ".png"
    return None


class ThumbnailStore:
    def __init__(self, secret: str, base_url: str = "", root="/videos/thumbnails"):
        self.root = Path(root)
        self.secret = (secret or "").encode()
        self.base_url = (base_url or "").rstrip("/")

    def find(self, short_id: int):
        for ext in _TYPES:
            p = self.root / f"short_{int(short_id)}{ext}"
            if p.is_file():
                return p
        return None

    def paths(self, short_id: int):
        return [self.root / f"short_{int(short_id)}{ext}" for ext in _TYPES]

    def save(self, short_id: int, raw: bytes, ext: str) -> Path:
        self.root.mkdir(parents=True, exist_ok=True)
        for p in self.paths(short_id):
            if p.is_file():
                p.unlink()
        dest = self.root / f"short_{int(short_id)}{ext}"
        tmp = dest.with_suffix(ext + ".tmp")
        tmp.write_bytes(raw)
        os.replace(tmp, dest)
        return dest

    def delete(self, short_id: int) -> bool:
        gone = False
        for p in self.paths(short_id):
            if p.is_file():
                p.unlink()
                gone = True
        return gone

    def _sig(self, sid: int, exp: int, size: int, sha: str) -> str:
        msg = f"thumb:{sid}:{exp}:{size}:{sha}".encode()
        return hmac.new(self.secret, msg, hashlib.sha256).hexdigest()

    def make_token(self, sid: int, size: int, sha: str) -> str:
        exp = int(time.time()) + TOKEN_TTL
        return f"{exp}.{size}.{sha}.{self._sig(sid, exp, size, sha)}"

    def check_token(self, sid: int, token: str):
        try:
            exp_s, size_s, sha, sig = token.split(".")
            exp, size = int(exp_s), int(size_s)
        except ValueError:
            return None
        if not self.secret or exp < time.time():
            return None
        if not hmac.compare_digest(sig, self._sig(sid, exp, size, sha)):
            return None
        return size, sha


def register_thumbnail_tools(mcp, get_db, store: ThumbnailStore):
    def _project_of(short_id: int):
        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT project_id FROM shorts WHERE id = %s", (short_id,))
                row = cur.fetchone()
                return row[0] if row else None
        finally:
            conn.close()

    @mcp.tool()
    def begin_thumbnail_upload(project_id: int, short_id: int, size_bytes: int, sha256: str) -> dict:
        """Get a one-hour scoped token to upload a custom YouTube cover (JPEG or PNG, max 2 MB).

        Then send the image bytes in ONE HTTPS PUT to upload_url with header
        'Authorization: Bearer <upload_token>'. The cover replaces any earlier one.
        The n8n YouTube workflow sets it with thumbnails.set after the video upload.
        Does NOT publish or schedule anything.
        """
        sha = (sha256 or "").strip().lower()
        if len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
            return {"success": False, "error": "invalid_sha256"}
        if not (0 < int(size_bytes) <= MAX_THUMB_BYTES):
            return {"success": False, "error": "invalid_size", "message": "Cover must be 1 byte to 2 MB"}
        if not store.secret:
            return {"success": False, "error": "not_configured", "message": "VIDEO_DOWNLOAD_API_KEY is not set"}
        owner = _project_of(int(short_id))
        if owner is None:
            return {"success": False, "error": "not_found", "message": "Short not found"}
        if int(owner) != int(project_id):
            return {"success": False, "error": "project_mismatch", "message": "Short belongs to another project"}
        token = store.make_token(int(short_id), int(size_bytes), sha)
        return {"success": True, "short_id": int(short_id),
                "upload_url": f"{store.base_url}/thumbnail/{int(short_id)}",
                "upload_token": token, "expires_in_seconds": TOKEN_TTL,
                "instructions": "PUT the raw JPEG/PNG bytes in one request with Authorization: Bearer <upload_token>."}

    @mcp.tool()
    def get_thumbnail_status(short_id: int) -> dict:
        """Show whether a custom cover is stored for a Short. Read-only."""
        p = store.find(int(short_id))
        if not p:
            return {"short_id": int(short_id), "stored": False}
        return {"short_id": int(short_id), "stored": True, "bytes": p.stat().st_size,
                "format": p.suffix.lstrip("."), "fetch_path": f"/thumbnail/{int(short_id)}"}

    @mcp.tool()
    def delete_thumbnail(short_id: int) -> dict:
        """Delete the stored cover of a Short. Video, subtitles and schedule are untouched."""
        return {"short_id": int(short_id), "deleted": store.delete(int(short_id))}


class ThumbnailMiddleware:
    """GET/HEAD /thumbnail/<id> with x-api-key; PUT /thumbnail/<id> with scoped Bearer token."""

    def __init__(self, app, store: ThumbnailStore, api_key: str):
        self.app, self.store, self.api_key = app, store, api_key or ""

    async def _json(self, send, status, payload):
        body = json.dumps(payload).encode()
        await send({"type": "http.response.start", "status": status,
                    "headers": [(b"content-type", b"application/json; charset=utf-8"),
                                (b"content-length", str(len(body)).encode())]})
        await send({"type": "http.response.body", "body": body})

    async def __call__(self, scope, receive, send):
        path = scope.get("path", "")
        if scope.get("type") != "http" or not path.startswith("/thumbnail/"):
            await self.app(scope, receive, send)
            return
        method = scope.get("method", "GET").upper()
        sid = path[len("/thumbnail/"):].strip("/")
        if not sid.isdigit():
            await self._json(send, 400, {"error": "Invalid short_id"})
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        if method == "PUT":
            await self._put(int(sid), headers, receive, send)
            return
        if method not in ("GET", "HEAD"):
            await self._json(send, 405, {"error": "Method not allowed"})
            return
        if not self.api_key or not hmac.compare_digest(headers.get("x-api-key", ""), self.api_key):
            await self._json(send, 401, {"error": "Unauthorized"})
            return
        p = self.store.find(int(sid))
        if not p:
            await self._json(send, 404, {"error": "Thumbnail not found"})
            return
        body = p.read_bytes()
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-type", _TYPES[p.suffix]),
                                (b"content-length", str(len(body)).encode()),
                                (b"cache-control", b"no-store")]})
        await send({"type": "http.response.body", "body": b"" if method == "HEAD" else body})

    async def _put(self, sid, headers, receive, send):
        auth = headers.get("authorization", "")
        claim = self.store.check_token(sid, auth[7:].strip()) if auth.startswith("Bearer ") else None
        if not claim:
            await self._json(send, 401, {"error": "Invalid or expired upload token"})
            return
        size, sha = claim
        chunks, total = [], 0
        while True:
            msg = await receive()
            if msg.get("type") == "http.disconnect":
                return
            part = msg.get("body", b"")
            total += len(part)
            if total > size or total > MAX_THUMB_BYTES:
                await self._json(send, 413, {"error": "Body larger than declared size"})
                return
            chunks.append(part)
            if not msg.get("more_body"):
                break
        raw = b"".join(chunks)
        if len(raw) != size:
            await self._json(send, 400, {"error": "Size mismatch", "received": len(raw)})
            return
        if hashlib.sha256(raw).hexdigest() != sha:
            await self._json(send, 400, {"error": "sha256 mismatch"})
            return
        ext = sniff(raw)
        if not ext:
            await self._json(send, 415, {"error": "Only JPEG or PNG"})
            return
        self.store.save(sid, raw, ext)
        await self._json(send, 200, {"success": True, "short_id": sid, "bytes": len(raw),
                                     "format": ext.lstrip("."), "fetch_path": f"/thumbnail/{sid}"})

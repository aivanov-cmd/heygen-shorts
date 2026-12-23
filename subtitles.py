"""SRT subtitles stored on the Railway volume next to the videos.

Files live at /videos/subtitles/short_<id>.srt. The n8n YouTube workflow reads
them with GET /subtitle/<id> and the same x-api-key as GET /video/<id>, then
uploads them to YouTube as a caption track. Nothing here publishes anything.
"""
import hmac
import json
import os
import re
from pathlib import Path

MAX_SRT_BYTES = 256 * 1024
_TIMING = re.compile(
    r"^\d{2}:\d{2}:\d{2}[,.]\d{3} --> \d{2}:\d{2}:\d{2}[,.]\d{3}",
    re.MULTILINE,
)


class SubtitleStore:
    def __init__(self, root="/videos/subtitles"):
        self.root = Path(root)

    def path(self, short_id: int) -> Path:
        return self.root / f"short_{int(short_id)}.srt"

    def save(self, short_id: int, text: str) -> int:
        self.root.mkdir(parents=True, exist_ok=True)
        data = text.replace("\r\n", "\n").strip() + "\n"
        raw = data.encode("utf-8")
        tmp = self.path(short_id).with_suffix(".srt.tmp")
        tmp.write_bytes(raw)
        os.replace(tmp, self.path(short_id))
        return len(raw)

    def delete(self, short_id: int) -> bool:
        p = self.path(short_id)
        if p.is_file():
            p.unlink()
            return True
        return False


def validate_srt(text) -> str:
    if not isinstance(text, str) or not text.strip():
        raise ValueError("srt_text is empty")
    if len(text.encode("utf-8")) > MAX_SRT_BYTES:
        raise ValueError("srt_text is larger than 256 KB")
    cues = len(_TIMING.findall(text.replace("\r\n", "\n")))
    if cues == 0:
        raise ValueError("srt_text has no SRT timing lines (00:00:00,000 --> 00:00:01,000)")
    return text


def register_subtitle_tools(mcp, get_db, store: SubtitleStore):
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
    def set_subtitles(project_id: int, short_id: int, srt_text: str) -> dict:
        """Store SRT subtitles for one Short (replaces earlier ones).

        The n8n YouTube workflow fetches them from GET /subtitle/<short_id>
        while publishing and uploads them as captions. Allowed for scheduled
        Shorts. Does NOT publish or schedule anything.
        """
        try:
            validate_srt(srt_text)
            owner = _project_of(int(short_id))
            if owner is None:
                return {"success": False, "error": "not_found", "message": "Short not found"}
            if int(owner) != int(project_id):
                return {"success": False, "error": "project_mismatch", "message": "Short belongs to another project"}
            size = store.save(int(short_id), srt_text)
            cues = len(_TIMING.findall(srt_text.replace("\r\n", "\n")))
            return {"success": True, "short_id": int(short_id), "bytes": size, "cues": cues,
                    "fetch_path": f"/subtitle/{int(short_id)}"}
        except ValueError as exc:
            return {"success": False, "error": "invalid_srt", "message": str(exc)}
        except Exception as exc:  # storage problems
            print("Subtitle storage error:", type(exc).__name__, flush=True)
            return {"success": False, "error": "subtitle_storage_unavailable",
                    "message": "Could not store subtitles on the volume"}

    @mcp.tool()
    def get_subtitles_status(short_id: int) -> dict:
        """Show whether SRT subtitles are stored for a Short. Read-only."""
        p = store.path(int(short_id))
        if not p.is_file():
            return {"short_id": int(short_id), "stored": False}
        text = p.read_text("utf-8", errors="replace")
        return {"short_id": int(short_id), "stored": True, "bytes": p.stat().st_size,
                "cues": len(_TIMING.findall(text)), "preview": text[:200]}

    @mcp.tool()
    def delete_subtitles(short_id: int) -> dict:
        """Delete stored SRT subtitles of a Short. Video and schedule are untouched."""
        return {"short_id": int(short_id), "deleted": store.delete(int(short_id))}


class SubtitleMiddleware:
    """GET/HEAD /subtitle/<id> with x-api-key = VIDEO_DOWNLOAD_API_KEY."""

    def __init__(self, app, store: SubtitleStore, api_key: str):
        self.app, self.store, self.api_key = app, store, api_key or ""

    async def _json(self, send, status, payload):
        body = json.dumps(payload).encode()
        await send({"type": "http.response.start", "status": status,
                    "headers": [(b"content-type", b"application/json; charset=utf-8"),
                                (b"content-length", str(len(body)).encode())]})
        await send({"type": "http.response.body", "body": body})

    async def __call__(self, scope, receive, send):
        path = scope.get("path", "")
        if scope.get("type") != "http" or not path.startswith("/subtitle/"):
            await self.app(scope, receive, send)
            return
        method = scope.get("method", "GET").upper()
        if method not in ("GET", "HEAD"):
            await self._json(send, 405, {"error": "Method not allowed"})
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        if not self.api_key or not hmac.compare_digest(headers.get("x-api-key", ""), self.api_key):
            await self._json(send, 401, {"error": "Unauthorized"})
            return
        sid = path[len("/subtitle/"):].strip("/")
        if not sid.isdigit():
            await self._json(send, 400, {"error": "Invalid short_id"})
            return
        p = self.store.path(int(sid))
        if not p.is_file():
            await self._json(send, 404, {"error": "Subtitles not found"})
            return
        body = p.read_bytes()
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-type", b"application/x-subrip; charset=utf-8"),
                                (b"content-length", str(len(body)).encode()),
                                (b"cache-control", b"no-store")]})
        await send({"type": "http.response.body", "body": b"" if method == "HEAD" else body})

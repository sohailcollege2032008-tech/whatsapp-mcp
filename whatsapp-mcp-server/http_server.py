"""Private HTTP transport for the WhatsApp MCP; same tools as main.py with file-path guards."""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import uuid
from pathlib import Path
from typing import Optional

from fastmcp import FastMCP
from fastmcp.tools import ToolResult
from fastmcp.server.dependencies import get_http_request
from fastmcp.utilities.types import Image
import whatsapp
import wa_tools
from mcp.types import TextContent, ToolAnnotations

MEDIA_ROOT = Path(whatsapp.MESSAGES_DB_PATH).resolve().parent
LOCAL_ROOTS = (Path.home() / "workspace", Path("/tmp"))


def local_agent() -> bool:
    """True for agents on this box hitting loopback; Caddy always adds X-Forwarded-For."""
    try:
        headers = get_http_request().headers
    except RuntimeError:
        return False
    return "x-forwarded-for" not in headers and headers.get("host", "").split(":")[0] == "127.0.0.1"


def media_file(media_path: str) -> str:
    """Remote callers may send downloaded media, never arbitrary server files."""
    path = Path(media_path).resolve()
    if local_agent() and path.is_file() and any(path.is_relative_to(root) for root in LOCAL_ROOTS):
        return str(path)
    try:
        relative = path.relative_to(MEDIA_ROOT)
    except ValueError:
        raise ValueError("Only downloaded WhatsApp media files may be sent") from None
    if len(relative.parts) < 2 or not path.is_file():
        raise ValueError("A downloaded WhatsApp media file is required")
    return str(path)


def build_server() -> FastMCP:
    server = FastMCP("WhatsApp personal account")
    wa_tools.PATH_GUARD = media_file
    wa_tools.DOWNLOAD_GUARD = download_target
    # download_media is registered by hand below so a remote model gets the picture itself,
    # not a server path it can never open.
    saved = {b: getattr(wa_tools, b) for b in ("READ", "WRITE", "DESTRUCTIVE")}
    was_listed = any(f.__name__ == "download_media" for fns in saved.values() for f in fns)
    for bucket, fns in saved.items():
        setattr(wa_tools, bucket, [f for f in fns if f.__name__ != "download_media"])
    try:
        wa_tools.register(server, lambda kind: ToolAnnotations(
            readOnlyHint=kind == "read", destructiveHint=kind == "destructive", openWorldHint=True))
    finally:
        for bucket, fns in saved.items():
            setattr(wa_tools, bucket, fns)
    if was_listed:
        server.tool(name="download_media", annotations=ToolAnnotations(
            readOnlyHint=True, destructiveHint=False, openWorldHint=True))(download_media)
    return server


IMAGE_INLINE_LIMIT = 5_000_000  # bytes of the source file before downscaling
PUBLIC_DIR = Path("/srv/wa-media")
PUBLIC_BASE = "https://tgu.sohail-remote.top/wa-media"
PUBLIC_KEEP = 100


def _publish(path: Path) -> Optional[str]:
    """Copy a downloaded file to the token-guarded public folder and return its link.

    ChatGPT can see an image returned as content but cannot attach it to the reply, so the link is
    the only way Sohail can actually open or save the picture from the chat."""
    try:
        token = Path(os.environ["WHATSAPP_MCP_TOKEN_FILE"]).read_text().strip()
        PUBLIC_DIR.mkdir(parents=True, exist_ok=True)
        safe = re.sub(r"[^A-Za-z0-9._-]", "_", path.name)
        name = f"{uuid.uuid4().hex[:16]}-{safe}"
        shutil.copyfile(path, PUBLIC_DIR / name)
        os.chmod(PUBLIC_DIR / name, 0o640)
        for old in sorted(PUBLIC_DIR.iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)[PUBLIC_KEEP:]:
            old.unlink(missing_ok=True)
        return f"{PUBLIC_BASE}/{token}/{name}"
    except (OSError, KeyError):
        return None


def download_media(message_id: str, chat_jid: str):
    """Download a message's media. A picture is returned as the image itself (so a remote model can see it)
    plus a public link you can open; other media returns the local path and a link when available."""
    info = wa_tools.download_media(message_id, chat_jid)
    if not isinstance(info, dict) or not info.get("path"):
        return info
    path = Path(info["path"])
    if not path.is_file():
        return info
    url = _publish(path)
    meta = {"filename": info.get("filename"), "media_type": info.get("media_type"), "path": str(path)}
    if url:
        meta["link"] = url
    if info.get("media_type") != "image":
        return meta | {"note": "stored on the server at this path; only a picture can be shown inline"}
    shown = path
    if path.stat().st_size > IMAGE_INLINE_LIMIT:
        reduced = Path(tempfile.gettempdir()) / f"wa-inline-{message_id}.jpg"
        try:
            subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", str(path),
                            "-vf", "scale='min(1600,iw)':-2", "-q:v", "3", str(reduced)],
                           check=True, timeout=60)
            shown = reduced
        except (OSError, subprocess.SubprocessError):
            shown = path
    return ToolResult(content=[
        TextContent(type="text", text=json.dumps(meta | {"note": "image attached below"}, ensure_ascii=False)),
        Image(path=shown),
    ])


def download_target(message_id: str, chat_jid: str) -> Path:
    """Validate stored WhatsApp filenames before the bridge can write them."""
    if not re.fullmatch(r"[A-Za-z0-9_:@.-]+", chat_jid) or chat_jid in (".", ".."):
        raise ValueError("Invalid chat identifier")
    with sqlite3.connect(Path(whatsapp.MESSAGES_DB_PATH).resolve().as_uri() + "?mode=ro", uri=True) as db:
        row = db.execute(
            "SELECT filename FROM messages WHERE id = ? AND chat_jid = ?",
            (message_id, chat_jid),
        ).fetchone()
    if not row or not row[0] or row[0] in (".", "..") or any(c in row[0] for c in ("/", "\\", "\x00")):
        raise ValueError("Missing or unsafe media filename")
    chat = (MEDIA_ROOT / chat_jid.replace(":", "_")).resolve()
    target = (chat / row[0]).resolve()
    if chat.parent != MEDIA_ROOT or target.parent != chat:
        raise ValueError("Media download must stay inside its chat directory")
    return target


def main() -> None:
    token = Path(os.environ["WHATSAPP_MCP_TOKEN_FILE"]).read_text().strip()
    if not re.fullmatch(r"[a-f0-9]{64}", token):
        raise SystemExit("Invalid WhatsApp MCP token file")
    build_server().run(
        transport="http", host="127.0.0.1", port=9450,
        path=f"/whatsapp/{token}", stateless_http=True, json_response=True,
        allowed_hosts=["tgu.sohail-remote.top", "127.0.0.1:*"],
        show_banner=False, log_level="warning",
        uvicorn_config={"access_log": False},
    )


if __name__ == "__main__":
    main()

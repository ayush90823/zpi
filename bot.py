import asyncio
import math
import os
import re
import shutil
import time
import zipfile
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import quote

import aiohttp
from dotenv import load_dotenv
from pyrogram import Client, filters
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import Message

load_dotenv()

API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")

# Optional: Pixeldrain API key (Account -> API Keys).
# Agar blank chhod doge to anonymous upload try karega.
PIXELDRAIN_API_KEY = os.getenv("PIXELDRAIN_API_KEY", "").strip()
PIXELDRAIN_UPLOAD_BASE = "https://pixeldrain.com/api/file"

# Default max ZIP part size in MB (3 GB = 3072 MB)
DEFAULT_SPLIT_MB = int(os.getenv("MAX_PART_SIZE_MB", "3072"))

# 0 = store only (fastest, no CPU lag for videos/already-compressed files)
# 1 = fast compression (good balance)
# 6 = default deflate compression
COMPRESS_LEVEL = int(os.getenv("COMPRESS_LEVEL", "1"))

WORK_DIR = Path(os.getenv("WORK_DIR", "./temp_files"))
WORK_DIR.mkdir(parents=True, exist_ok=True)

if not API_ID or not API_HASH or not BOT_TOKEN:
    raise ValueError(
        "Please set API_ID, API_HASH, and BOT_TOKEN in your .env file."
    )

app = Client(
    "zip_pixeldrain_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    workers=8,
    in_memory=True,
)

# Per-user queue of received Telegram Message objects containing media
user_files: Dict[int, List[Message]] = {}
# Prevent overlapping /zip jobs for the same user
user_busy: Dict[int, bool] = {}


def human_size(num_bytes: int) -> str:
    if num_bytes <= 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    idx = min(int(math.log(num_bytes, 1024)), len(units) - 1)
    return f"{num_bytes / (1024 ** idx):.2f} {units[idx]}"


def safe_filename(name: str) -> str:
    name = name.strip().replace("\x00", "")
    name = re.sub(r'[\\/*?:"<>|]+', "_", name)
    return name or "file"


def get_unique_path(folder: Path, filename: str) -> Path:
    filename = safe_filename(filename)
    candidate = folder / filename
    if not candidate.exists():
        return candidate
    stem = candidate.stem
    suffix = candidate.suffix
    counter = 1
    while True:
        new_candidate = folder / f"{stem}_{counter}{suffix}"
        if not new_candidate.exists():
            return new_candidate
        counter += 1


def extract_media_info(message: Message):
    """Returns (filename, size_bytes) for supported media messages."""
    if message.document:
        return (
            message.document.file_name or f"document_{message.id}",
            message.document.file_size or 0,
        )
    if message.video:
        return (
            message.video.file_name or f"video_{message.id}.mp4",
            message.video.file_size or 0,
        )
    if message.audio:
        return (
            message.audio.file_name or f"audio_{message.id}.mp3",
            message.audio.file_size or 0,
        )
    if message.voice:
        return (f"voice_{message.id}.ogg", message.voice.file_size or 0)
    if message.animation:
        return (
            message.animation.file_name or f"animation_{message.id}.mp4",
            message.animation.file_size or 0,
        )
    if message.photo:
        return (f"photo_{message.id}.jpg", message.photo.file_size or 0)
    return (None, 0)


async def progress_callback(
    current: int,
    total: int,
    status_msg: Message,
    action: str,
    label: str,
    state: dict,
):
    """Updates Telegram progress message at most once every 4 seconds."""
    now = time.time()
    if now - state.get("last_update", 0) < 4 and current != total:
        return
    state["last_update"] = now

    elapsed = max(now - state["start_time"], 0.1)
    speed = current / elapsed
    pct = (current / total * 100) if total else 0
    eta = ((total - current) / speed) if speed > 0 and total else 0

    text = (
        f"**{action}**\n"
        f"File: `{label}`\n"
        f"Progress: `{pct:.1f}%` ({human_size(current)} / {human_size(total)})\n"
        f"Speed: `{human_size(int(speed))}/s` | ETA: `{int(eta)}s`"
    )
    try:
        await status_msg.edit_text(text)
    except FloodWait as e:
        await asyncio.sleep(e.value)
    except MessageNotModified:
        pass
    except Exception:
        pass


def create_zip_sync(files: List[Path], zip_path: Path, compress_level: int):
    """Runs blocking ZIP creation in a thread pool."""
    compression = zipfile.ZIP_STORED if compress_level <= 0 else zipfile.ZIP_DEFLATED
    kwargs = {"compression": compression, "allowZip64": True}
    if compression == zipfile.ZIP_DEFLATED:
        kwargs["compresslevel"] = max(1, min(9, compress_level))

    with zipfile.ZipFile(zip_path, mode="w", **kwargs) as zf:
        for file_path in files:
            zf.write(file_path, arcname=file_path.name)


def split_file_sync(
    file_path: Path, max_bytes: int, chunk_size: int = 8 * 1024 * 1024
) -> List[Path]:
    """Splits a large file into .001, .002, ... parts (7-Zip / ZArchiver compatible)."""
    total_size = file_path.stat().st_size
    if total_size <= max_bytes:
        return [file_path]

    parts: List[Path] = []
    part_num = 1
    with open(file_path, "rb") as src:
        while True:
            part_path = file_path.with_name(f"{file_path.name}.{part_num:03d}")
            written = 0
            with open(part_path, "wb") as dst:
                while written < max_bytes:
                    to_read = min(chunk_size, max_bytes - written)
                    data = src.read(to_read)
                    if not data:
                        break
                    dst.write(data)
                    written += len(data)
            if written == 0:
                part_path.unlink(missing_ok=True)
                break
            parts.append(part_path)
            part_num += 1
    return parts


async def upload_to_pixeldrain(
    file_path: Path,
    status_msg: Message,
    action: str,
    api_key: Optional[str] = None,
) -> dict:
    """
    Streams a file from disk to Pixeldrain using PUT /api/file/<name>.
    Uses HTTP Basic Auth with empty username and API key as password when provided.
    Returns dict with id, share_url, direct_url.
    """
    file_size = file_path.stat().st_size
    encoded_name = quote(file_path.name, safe="")
    url = f"{PIXELDRAIN_UPLOAD_BASE}/{encoded_name}"

    auth = aiohttp.BasicAuth("", api_key) if api_key else None
    headers = {
        "Content-Length": str(file_size),
        "Content-Type": "application/octet-stream",
    }
    state = {"start_time": time.time(), "last_update": 0}
    chunk_size = 4 * 1024 * 1024  # 4 MB streaming chunks (low RAM usage)

    async def file_sender():
        sent = 0
        with open(file_path, "rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                yield chunk
                sent += len(chunk)
                await progress_callback(
                    sent, file_size, status_msg, action, file_path.name, state
                )

    # No total timeout for multi-GB uploads; socket read timeout kept generous
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=60, sock_read=300)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.put(url, data=file_sender(), headers=headers, auth=auth) as resp:
            raw_text = await resp.text()
            if resp.status not in (200, 201):
                raise RuntimeError(
                    f"Pixeldrain upload failed (HTTP {resp.status}): {raw_text[:300]}"
                )
            data = await resp.json(content_type=None)

    file_id = data.get("id")
    if not file_id:
        raise RuntimeError(f"Pixeldrain response mein file ID nahi mila: {data}")

    return {
        "id": file_id,
        "name": file_path.name,
        "size": file_size,
        "share_url": f"https://pixeldrain.com/u/{file_id}",
        "direct_url": f"https://pixeldrain.com/api/file/{file_id}?download",
    }


@app.on_message(filters.command("start") & filters.private)
async def start_cmd(client: Client, message: Message):
    await message.reply_text(
        "**Large File Zip -> Pixeldrain Bot ready hai!**\n\n"
        "Yeh bot MTProto (Pyrogram) use karta hai, isliye **20 MB ka limit nahi hai** — "
        "aap ek file **2 GB tak** bhej sakte ho.\n"
        "ZIP banne ke baad bot file(s) **Pixeldrain** par upload karke download link dega.\n"
        f"Default auto-split limit: **{DEFAULT_SPLIT_MB} MB** (~3 GB).\n\n"
        "**Kaise use karein:**\n"
        "1. Jitni bhi files (documents, videos, photos, audio) zip karni hain, bhej do.\n"
        "2. Jab sab bhej do, to `/zip` command bhejo.\n"
        "   - Custom naam + split size (MB) bhi de sakte ho:\n"
        "     `/zip my_backup` (default 3 GB split)\n"
        "     `/zip my_backup 1000` (1000 MB ke parts mein split)\n\n"
        "**Commands:**\n"
        "• `/status` — Queue mein kitni files hain aur total size dekho\n"
        "• `/zip [name] [split_mb]` — Zip, split & Pixeldrain par upload karo\n"
        "• `/clear` — Queue clear karo"
    )


@app.on_message(filters.command("status") & filters.private)
async def status_cmd(client: Client, message: Message):
    uid = message.from_user.id
    queue = user_files.get(uid, [])
    if not queue:
        await message.reply_text("Queue khali hai. Pehle files bhejo.")
        return
    total_size = sum(extract_media_info(m)[1] for m in queue)
    await message.reply_text(
        f"**Queue Status:**\n"
        f"• Files: `{len(queue)}`\n"
        f"• Approx Total Size: `{human_size(total_size)}`\n"
        f"• Split Limit: `{DEFAULT_SPLIT_MB} MB`\n\n"
        "Compress karke Pixeldrain par upload karne ke liye `/zip` bhejo ya `/clear`."
    )


@app.on_message(filters.command("clear") & filters.private)
async def clear_cmd(client: Client, message: Message):
    uid = message.from_user.id
    if user_busy.get(uid):
        await message.reply_text("Abhi ek zip/upload job chal raha hai, thoda ruk jao.")
        return
    user_files.pop(uid, None)
    await message.reply_text("Queue clear kar diya gaya.")


@app.on_message(
    filters.private
    & (
        filters.document
        | filters.video
        | filters.audio
        | filters.voice
        | filters.animation
        | filters.photo
    )
)
async def collect_file(client: Client, message: Message):
    uid = message.from_user.id
    if user_busy.get(uid):
        await message.reply_text(
            "Pichhla `/zip` process abhi chal raha hai. Uske complete hone ke baad file bhejna."
        )
        return

    fname, fsize = extract_media_info(message)
    if not fname:
        return

    queue = user_files.setdefault(uid, [])
    queue.append(message)
    total_size = sum(extract_media_info(m)[1] for m in queue)

    await message.reply_text(
        f"Added: `{fname}` ({human_size(fsize)})\n"
        f"Total files: `{len(queue)}` | Total: `{human_size(total_size)}`\n"
        "Aur files bhejo ya `/zip` type karo."
    )


@app.on_message(filters.command("zip") & filters.private)
async def zip_cmd(client: Client, message: Message):
    uid = message.from_user.id
    if user_busy.get(uid):
        await message.reply_text("Pehle se ek job chal raha hai, wait karo.")
        return

    queue = user_files.get(uid, [])
    if not queue:
        await message.reply_text("Queue mein koi file nahi hai. Pehle files bhejo!")
        return

    # Parse optional args: /zip [archive_name] [split_mb]
    args = message.command[1:]
    archive_name = f"archive_{int(time.time())}"
    split_mb = DEFAULT_SPLIT_MB

    if len(args) >= 1:
        if args[0].isdigit():
            split_mb = int(args[0])
        else:
            archive_name = safe_filename(args[0])
            if archive_name.lower().endswith(".zip"):
                archive_name = archive_name[:-4]
    if len(args) >= 2 and args[1].isdigit():
        split_mb = int(args[1])

    # Clamp split size between 10 MB and 3072 MB (3 GB)
    split_mb = max(10, min(3072, split_mb))
    max_part_bytes = split_mb * 1024 * 1024

    user_busy[uid] = True
    job_dir = WORK_DIR / f"{uid}_{int(time.time())}"
    dl_dir = job_dir / "downloads"
    dl_dir.mkdir(parents=True, exist_ok=True)

    status_msg = await message.reply_text(
        f"Processing started for `{len(queue)}` file(s)...\n"
        f"Split limit: `{split_mb} MB` | Upload: **Pixeldrain**"
    )

    try:
        downloaded_files: List[Path] = []
        total_files = len(queue)

        # 1. Download all files using MTProto (no 20 MB limit)
        for idx, media_msg in enumerate(queue, start=1):
            orig_name, _ = extract_media_info(media_msg)
            dest_path = get_unique_path(dl_dir, orig_name or f"file_{idx}")

            state = {"start_time": time.time(), "last_update": 0}
            saved_path = await client.download_media(
                media_msg,
                file_name=str(dest_path),
                progress=progress_callback,
                progress_args=(
                    status_msg,
                    f"Downloading ({idx}/{total_files})",
                    dest_path.name,
                    state,
                ),
            )
            if saved_path:
                downloaded_files.append(Path(saved_path))

        if not downloaded_files:
            await status_msg.edit_text("Koi bhi file download nahi ho saki.")
            return

        # 2. Compress into ZIP (runs in thread so bot stays responsive)
        zip_path = job_dir / f"{archive_name}.zip"
        await status_msg.edit_text(
            f"Compressing `{len(downloaded_files)}` file(s) into `{zip_path.name}`..."
        )
        await asyncio.to_thread(
            create_zip_sync, downloaded_files, zip_path, COMPRESS_LEVEL
        )

        # Free disk space immediately by removing raw downloaded files
        shutil.rmtree(dl_dir, ignore_errors=True)

        zip_size = zip_path.stat().st_size

        # 3. Split ZIP if larger than split_mb (default 3 GB)
        if zip_size > max_part_bytes:
            await status_msg.edit_text(
                f"ZIP size `{human_size(zip_size)}` hai (limit `{split_mb} MB`).\n"
                "Parts mein split kar raha hoon..."
            )
            parts = await asyncio.to_thread(split_file_sync, zip_path, max_part_bytes)
            zip_path.unlink(missing_ok=True)
        else:
            parts = [zip_path]

        # 4. Stream-upload ZIP / split parts to Pixeldrain
        total_parts = len(parts)
        uploaded_results: List[dict] = []

        for p_idx, part in enumerate(parts, start=1):
            result = await upload_to_pixeldrain(
                file_path=part,
                status_msg=status_msg,
                action=f"Uploading to Pixeldrain ({p_idx}/{total_parts})",
                api_key=PIXELDRAIN_API_KEY or None,
            )
            uploaded_results.append(result)
            part.unlink(missing_ok=True)

        # 5. Send final download links
        lines = [
            f"**Upload Complete!**",
            f"• Files zipped: `{total_files}`",
            f"• Total ZIP size: `{human_size(zip_size)}`",
            f"• Parts uploaded: `{total_parts}`",
            "",
            "**Pixeldrain Links:**",
        ]
        for idx, info in enumerate(uploaded_results, start=1):
            label = f"Part {idx}/{total_parts}" if total_parts > 1 else "ZIP"
            lines.append(
                f"{idx}. **{label}** — `{info['name']}` ({human_size(info['size'])})\n"
                f"   • View/Download: {info['share_url']}\n"
                f"   • Direct Link: {info['direct_url']}"
            )

        if total_parts > 1:
            lines.append(
                "\nSab parts download karke **7-Zip / ZArchiver** se `.001` file extract karo."
            )

        final_text = "\n".join(lines)
        await status_msg.edit_text(final_text, disable_web_page_preview=True)
        user_files.pop(uid, None)

    except Exception as e:
        await status_msg.edit_text(f"Error aaya: `{e}`")
    finally:
        user_busy[uid] = False
        shutil.rmtree(job_dir, ignore_errors=True)


if __name__ == "__main__":
    print("Starting Large File Zip -> Pixeldrain Bot...")
    app.run()

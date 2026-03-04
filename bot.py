"""
🎬 Advanced Telegram YouTube/Instagram/TikTok Downloader Bot
============================================================
Production-ready async Telegram bot using python-telegram-bot v20+
Supports: YouTube, Instagram, TikTok downloads with yt-dlp
Features: Settings system, quality selection, progress tracking,
          user database, cleanup timer, search, and more.
"""

import os
import re
import json
import time
import asyncio
import logging
import tempfile
import hashlib
from pathlib import Path
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List, Tuple
from functools import wraps

from telegram import (
    Update, InlineKeyboardButton, InlineKeyboardMarkup,
    BotCommand, InputFile
)
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, ContextTypes, filters
)
from telegram.constants import ParseMode, ChatAction

from yt_dlp import YoutubeDL

# ─────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────

BOT_TOKEN = os.environ.get("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")
DOWNLOAD_DIR = Path(tempfile.gettempdir()) / "tg_dl_bot"
USER_DB_FILE = Path("user_database.json")
MAX_FILE_SIZE = 2 * 1024 * 1024 * 1024  # 2GB Telegram limit
MAX_CLEANUP_MINUTES = 30

# Promo text appended to every output message
PROMO_TEXT = (
    "\n\n─────────────────────\n"
    "🤖 <b>Powered by Media Downloader Bot</b>\n"
    "📢 Share with friends: @YourBotUsername\n"
    "⭐ Rate us and spread the word!"
)

# Logging setup
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# Ensure download directory exists
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)


# ─────────────────────────────────────────────────────────────
# USER DATABASE MANAGER
# ─────────────────────────────────────────────────────────────

class UserDatabase:
    """Persistent JSON-based user database with settings and analytics."""

    DEFAULT_SETTINGS = {
        "default_quality": "720p",
        "download_mode": "manual",       # "fixed" or "manual"
        "cleanup_timer": 10,             # minutes
    }

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.data: Dict[str, Any] = {}
        self._load()

    def _load(self):
        """Load database from disk."""
        if self.db_path.exists():
            try:
                with open(self.db_path, "r", encoding="utf-8") as f:
                    self.data = json.load(f)
                logger.info(f"Loaded {len(self.data)} users from database.")
            except (json.JSONDecodeError, IOError) as e:
                logger.error(f"DB load error: {e}. Starting fresh.")
                self.data = {}
        else:
            self.data = {}

    def _save(self):
        """Persist database to disk."""
        try:
            with open(self.db_path, "w", encoding="utf-8") as f:
                json.dump(self.data, f, indent=2, ensure_ascii=False, default=str)
        except IOError as e:
            logger.error(f"DB save error: {e}")

    def get_user(self, user_id: int) -> Dict[str, Any]:
        """Get or create user record."""
        uid = str(user_id)
        if uid not in self.data:
            self.data[uid] = {
                "settings": dict(self.DEFAULT_SETTINGS),
                "profile": {},
                "stats": {
                    "total_downloads": 0,
                    "videos_downloaded": 0,
                    "audios_downloaded": 0,
                    "thumbnails_downloaded": 0,
                    "searches_performed": 0,
                    "first_seen": datetime.now().isoformat(),
                    "last_active": datetime.now().isoformat(),
                },
            }
            self._save()
        return self.data[uid]

    def update_profile(self, user_id: int, user_obj) -> None:
        """Store all available Telegram user information."""
        record = self.get_user(user_id)
        record["profile"] = {
            "user_id": user_obj.id,
            "first_name": user_obj.first_name,
            "last_name": user_obj.last_name or "",
            "username": user_obj.username or "",
            "language_code": user_obj.language_code or "",
            "is_bot": user_obj.is_bot,
            "is_premium": getattr(user_obj, "is_premium", None),
        }
        record["stats"]["last_active"] = datetime.now().isoformat()
        self._save()

    def get_settings(self, user_id: int) -> Dict[str, Any]:
        """Get user settings."""
        return self.get_user(user_id)["settings"]

    def update_setting(self, user_id: int, key: str, value: Any) -> None:
        """Update a single setting."""
        record = self.get_user(user_id)
        record["settings"][key] = value
        self._save()

    def increment_stat(self, user_id: int, stat_key: str, amount: int = 1) -> None:
        """Increment a user statistic."""
        record = self.get_user(user_id)
        record["stats"][stat_key] = record["stats"].get(stat_key, 0) + amount
        record["stats"]["last_active"] = datetime.now().isoformat()
        self._save()

    def get_all_users_count(self) -> int:
        return len(self.data)


# Global database instance
db = UserDatabase(USER_DB_FILE)


# ─────────────────────────────────────────────────────────────
# FILE CLEANUP MANAGER
# ─────────────────────────────────────────────────────────────

class CleanupManager:
    """Manages scheduled file deletion after user-configured timer."""

    def __init__(self):
        self.scheduled: Dict[str, datetime] = {}  # filepath -> expiry time
        self._task: Optional[asyncio.Task] = None

    def schedule(self, filepath: str, minutes: int) -> None:
        """Schedule a file for deletion after `minutes`."""
        capped = min(minutes, MAX_CLEANUP_MINUTES)
        expiry = datetime.now() + timedelta(minutes=capped)
        self.scheduled[filepath] = expiry
        logger.info(f"Scheduled cleanup: {filepath} at {expiry}")

    async def start_loop(self) -> None:
        """Background loop that removes expired files every 30 seconds."""
        while True:
            await asyncio.sleep(30)
            now = datetime.now()
            expired = [fp for fp, exp in self.scheduled.items() if now >= exp]
            for fp in expired:
                try:
                    if os.path.exists(fp):
                        os.remove(fp)
                        logger.info(f"Cleaned up: {fp}")
                except OSError as e:
                    logger.error(f"Cleanup error for {fp}: {e}")
                self.scheduled.pop(fp, None)

    def start(self, loop=None) -> None:
        """Start the background cleanup task."""
        if self._task is None or self._task.done():
            self._task = asyncio.ensure_future(self.start_loop())
            logger.info("Cleanup manager started.")


cleanup_mgr = CleanupManager()


# ─────────────────────────────────────────────────────────────
# URL VALIDATION HELPERS
# ─────────────────────────────────────────────────────────────

YOUTUBE_REGEX = re.compile(
    r"(https?://)?(www\.)?"
    r"(youtube\.com/(watch\?v=|shorts/|embed/|v/)|youtu\.be/)"
    r"[\w\-]{11}"
)

INSTAGRAM_REGEX = re.compile(
    r"(https?://)?(www\.)?instagram\.com/(p|reel|tv|stories)/[\w\-/]+"
)

TIKTOK_REGEX = re.compile(
    r"(https?://)?(www\.|vm\.|vt\.)?tiktok\.com/[\w\-@./]+"
)


def is_supported_url(text: str) -> bool:
    """Check if text contains a supported platform URL."""
    return bool(
        YOUTUBE_REGEX.search(text)
        or INSTAGRAM_REGEX.search(text)
        or TIKTOK_REGEX.search(text)
    )


def get_platform(url: str) -> str:
    """Identify the platform from URL."""
    if YOUTUBE_REGEX.search(url):
        return "YouTube"
    elif INSTAGRAM_REGEX.search(url):
        return "Instagram"
    elif TIKTOK_REGEX.search(url):
        return "TikTok"
    return "Unknown"


# ─────────────────────────────────────────────────────────────
# YT-DLP HELPERS
# ─────────────────────────────────────────────────────────────

async def extract_info(url: str) -> Optional[Dict[str, Any]]:
    """Extract video metadata without downloading (runs in executor)."""
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
        "skip_download": True,
        "ignoreerrors": False,
        "nocheckcertificate": True,
        "geo_bypass": True,
    }
    loop = asyncio.get_event_loop()
    try:
        def _extract():
            with YoutubeDL(ydl_opts) as ydl:
                return ydl.extract_info(url, download=False)
        return await loop.run_in_executor(None, _extract)
    except Exception as e:
        logger.error(f"Extract info error: {e}")
        raise


def parse_available_qualities(info: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Parse available video qualities from yt-dlp format list. Returns sorted unique resolutions."""
    formats = info.get("formats", [])
    quality_map: Dict[int, Dict[str, Any]] = {}

    for f in formats:
        height = f.get("height")
        vcodec = f.get("vcodec", "none")
        if not height or vcodec == "none":
            continue

        # Prefer mp4
        ext = f.get("ext", "")
        existing = quality_map.get(height)
        if existing is None or (ext == "mp4" and existing.get("ext") != "mp4"):
            quality_map[height] = {
                "height": height,
                "format_id": f.get("format_id", ""),
                "ext": ext,
                "filesize": f.get("filesize") or f.get("filesize_approx") or 0,
                "fps": f.get("fps", 0),
                "vcodec": vcodec,
                "label": f"{height}p",
            }

    # Sort by height ascending
    sorted_qualities = sorted(quality_map.values(), key=lambda x: x["height"])
    return sorted_qualities


def parse_available_audio_qualities(info: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Parse available audio bitrates from yt-dlp format list."""
    formats = info.get("formats", [])
    audio_map: Dict[int, Dict[str, Any]] = {}

    for f in formats:
        abr = f.get("abr")
        acodec = f.get("acodec", "none")
        vcodec = f.get("vcodec", "none")
        if not abr or acodec == "none":
            continue
        # Audio-only formats
        abr_int = int(abr)
        if abr_int not in audio_map or (vcodec == "none"):
            audio_map[abr_int] = {
                "abr": abr_int,
                "format_id": f.get("format_id", ""),
                "ext": f.get("ext", ""),
                "label": f"{abr_int}kbps",
            }

    return sorted(audio_map.values(), key=lambda x: x["abr"])


def find_closest_quality(available: List[Dict[str, Any]], target_label: str) -> Optional[Dict[str, Any]]:
    """Find the closest resolution to the target. Falls back to nearest match."""
    if not available:
        return None

    # Parse target height
    target_match = re.search(r"(\d+)", target_label)
    if not target_match:
        return available[-1]  # best available
    target_height = int(target_match.group(1))

    # Exact match
    for q in available:
        if q["height"] == target_height:
            return q

    # Closest match (prefer lower, then higher)
    sorted_by_diff = sorted(available, key=lambda x: abs(x["height"] - target_height))
    return sorted_by_diff[0] if sorted_by_diff else available[-1]


class ProgressTracker:
    """Tracks download progress and updates Telegram message."""

    def __init__(self, bot, chat_id: int, message_id: int):
        self.bot = bot
        self.chat_id = chat_id
        self.message_id = message_id
        self.last_update = 0
        self.last_text = ""

    def hook(self, d: Dict[str, Any]) -> None:
        """yt-dlp progress hook (synchronous — queues async update)."""
        if d["status"] == "downloading":
            now = time.time()
            if now - self.last_update < 2:  # Throttle: update every 2s
                return
            self.last_update = now

            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            downloaded = d.get("downloaded_bytes", 0)
            speed = d.get("speed") or 0
            eta = d.get("eta") or 0

            if total > 0:
                pct = downloaded / total * 100
                bar_filled = int(pct // 5)
                bar = "█" * bar_filled + "░" * (20 - bar_filled)
                size_dl = downloaded / (1024 * 1024)
                size_total = total / (1024 * 1024)
                speed_mb = speed / (1024 * 1024) if speed else 0

                text = (
                    f"⬇️ <b>Downloading...</b>\n\n"
                    f"<code>[{bar}]</code> {pct:.1f}%\n"
                    f"📦 {size_dl:.1f} MB / {size_total:.1f} MB\n"
                    f"🚀 Speed: {speed_mb:.2f} MB/s\n"
                    f"⏱ ETA: {eta}s"
                )
            else:
                size_dl = downloaded / (1024 * 1024)
                speed_mb = speed / (1024 * 1024) if speed else 0
                text = (
                    f"⬇️ <b>Downloading...</b>\n\n"
                    f"📦 {size_dl:.1f} MB downloaded\n"
                    f"🚀 Speed: {speed_mb:.2f} MB/s"
                )

            if text != self.last_text:
                self.last_text = text
                try:
                    loop = asyncio.get_event_loop()
                    if loop.is_running():
                        asyncio.ensure_future(self._edit(text))
                except Exception:
                    pass

        elif d["status"] == "finished":
            try:
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    asyncio.ensure_future(
                        self._edit("✅ <b>Download complete!</b> Processing...")
                    )
            except Exception:
                pass

    async def _edit(self, text: str) -> None:
        """Edit the progress message."""
        try:
            await self.bot.edit_message_text(
                chat_id=self.chat_id,
                message_id=self.message_id,
                text=text,
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            pass  # Ignore edit errors (message unchanged, rate limit, etc.)


async def download_video(
    url: str,
    quality: Dict[str, Any],
    output_dir: Path,
    progress_tracker: Optional[ProgressTracker] = None,
) -> str:
    """Download video with specified quality. Returns file path."""
    height = quality.get("height", 720)

    ydl_opts = {
        "format": (
            f"bestvideo[height<={height}][ext=mp4]+bestaudio[ext=m4a]/"
            f"bestvideo[height<={height}]+bestaudio/"
            f"best[height<={height}]/best"
        ),
        "outtmpl": str(output_dir / "%(title).80s_%(height)sp.%(ext)s"),
        "merge_output_format": "mp4",
        "quiet": True,
        "no_warnings": True,
        "nocheckcertificate": True,
        "geo_bypass": True,
        "postprocessors": [{
            "key": "FFmpegVideoConvertor",
            "preferedformat": "mp4",
        }],
    }

    if progress_tracker:
        ydl_opts["progress_hooks"] = [progress_tracker.hook]

    loop = asyncio.get_event_loop()

    def _download():
        with YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)
            return ydl.prepare_filename(info)

    filepath = await loop.run_in_executor(None, _download)

    # yt-dlp may change extension after merge
    if not os.path.exists(filepath):
        base = os.path.splitext(filepath)[0]
        for ext in [".mp4", ".mkv", ".webm"]:
            candidate = base + ext
            if os.path.exists(candidate):
                return candidate
        # Search directory for recent file
        files = sorted(output_dir.glob("*"), key=os.path.getmtime, reverse=True)
        if files:
            return str(files[0])

    return filepath


async def download_audio(
    url: str,
    output_dir: Path,
    bitrate: str = "192",
    progress_tracker: Optional[ProgressTracker] = None,
) -> str:
    """Download audio as MP3. Returns file path."""
    ydl_opts = {
        "format": "bestaudio/best",
        "outtmpl": str(output_dir / "%(title).80s.%(ext)s"),
        "quiet": True,
        "no_warnings": True,
        "nocheckcertificate": True,
        "geo_bypass": True,
        "postprocessors": [{
            "key": "FFmpegExtractAudio",
            "preferredcodec": "mp3",
            "preferredquality": bitrate,
        }],
    }

    if progress_tracker:
        ydl_opts["progress_hooks"] = [progress_tracker.hook]

    loop = asyncio.get_event_loop()

    def _download():
        with YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)
            # After postprocessing, extension changes to mp3
            base = os.path.splitext(ydl.prepare_filename(info))[0]
            return base + ".mp3"

    filepath = await loop.run_in_executor(None, _download)

    if not os.path.exists(filepath):
        files = sorted(output_dir.glob("*.mp3"), key=os.path.getmtime, reverse=True)
        if files:
            return str(files[0])
        # Try any audio file
        files = sorted(output_dir.glob("*"), key=os.path.getmtime, reverse=True)
        if files:
            return str(files[0])

    return filepath


async def download_thumbnail(url: str, output_dir: Path) -> str:
    """Download video thumbnail. Returns file path."""
    loop = asyncio.get_event_loop()

    def _download():
        with YoutubeDL({"quiet": True, "skip_download": True}) as ydl:
            info = ydl.extract_info(url, download=False)
        thumb_url = info.get("thumbnail", "")
        title = info.get("title", "thumbnail")
        if not thumb_url:
            raise ValueError("No thumbnail available for this video.")

        import urllib.request
        safe_title = re.sub(r'[^\w\s-]', '', title)[:60].strip()
        thumb_path = str(output_dir / f"{safe_title}_thumb.jpg")
        urllib.request.urlretrieve(thumb_url, thumb_path)
        return thumb_path

    return await loop.run_in_executor(None, _download)


async def search_youtube(query: str, max_results: int = 5) -> List[Dict[str, Any]]:
    """Search YouTube by name using yt-dlp ytsearch."""
    loop = asyncio.get_event_loop()

    def _search():
        ydl_opts = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            "default_search": "ytsearch",
            "extract_flat": True,
        }
        with YoutubeDL(ydl_opts) as ydl:
            result = ydl.extract_info(f"ytsearch{max_results}:{query}", download=False)
        entries = result.get("entries", [])
        results = []
        for e in entries:
            if e:
                results.append({
                    "title": e.get("title", "Unknown"),
                    "url": e.get("url") or f"https://www.youtube.com/watch?v={e.get('id', '')}",
                    "duration": e.get("duration"),
                    "channel": e.get("channel") or e.get("uploader", "Unknown"),
                    "id": e.get("id", ""),
                })
        return results

    return await loop.run_in_executor(None, _search)


# ─────────────────────────────────────────────────────────────
# INLINE KEYBOARD BUILDERS
# ─────────────────────────────────────────────────────────────

def build_main_menu_keyboard(url: str) -> InlineKeyboardMarkup:
    """Main action menu after URL is received."""
    url_hash = hashlib.md5(url.encode()).hexdigest()[:8]
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🎬 Video", callback_data=f"action:video:{url_hash}"),
            InlineKeyboardButton("🎵 Audio (MP3)", callback_data=f"action:audio:{url_hash}"),
        ],
        [
            InlineKeyboardButton("🖼 Thumbnail", callback_data=f"action:thumb:{url_hash}"),
            InlineKeyboardButton("❌ Cancel", callback_data="action:cancel"),
        ],
    ])


def build_quality_keyboard(qualities: List[Dict[str, Any]], url_hash: str) -> InlineKeyboardMarkup:
    """Dynamic quality selection buttons."""
    buttons = []
    row = []
    for i, q in enumerate(qualities):
        label = f"{q['label']}"
        if q.get("fps") and q["fps"] > 30:
            label += f" {q['fps']}fps"
        row.append(InlineKeyboardButton(label, callback_data=f"quality:{q['height']}:{url_hash}"))
        if len(row) == 3:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([InlineKeyboardButton("🏆 Best Available", callback_data=f"quality:best:{url_hash}")])
    buttons.append([InlineKeyboardButton("❌ Cancel", callback_data="action:cancel")])
    return InlineKeyboardMarkup(buttons)


def build_audio_quality_keyboard(audio_qualities: List[Dict[str, Any]], url_hash: str) -> InlineKeyboardMarkup:
    """Dynamic audio bitrate selection."""
    buttons = []
    row = []
    for q in audio_qualities:
        row.append(InlineKeyboardButton(q["label"], callback_data=f"audioquality:{q['abr']}:{url_hash}"))
        if len(row) == 3:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([InlineKeyboardButton("🏆 Best Available", callback_data=f"audioquality:best:{url_hash}")])
    buttons.append([InlineKeyboardButton("❌ Cancel", callback_data="action:cancel")])
    return InlineKeyboardMarkup(buttons)


def build_settings_keyboard(user_id: int) -> InlineKeyboardMarkup:
    """Settings main menu."""
    settings = db.get_settings(user_id)
    quality = settings.get("default_quality", "720p")
    mode = settings.get("download_mode", "manual")
    timer = settings.get("cleanup_timer", 10)
    mode_label = "Fixed" if mode == "fixed" else "Manual"

    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"🎬 Default Quality: {quality}", callback_data="settings:quality")],
        [InlineKeyboardButton(f"🔁 Download Mode: {mode_label}", callback_data="settings:mode")],
        [InlineKeyboardButton(f"🧹 Cleanup Timer: {timer}min", callback_data="settings:cleanup")],
        [InlineKeyboardButton("❌ Close", callback_data="settings:close")],
    ])


def build_quality_settings_keyboard() -> InlineKeyboardMarkup:
    """Quality selection for settings."""
    options = ["360p", "480p", "720p", "1080p", "Best Available"]
    buttons = []
    for opt in options:
        cb = opt.replace(" ", "_").lower()
        buttons.append([InlineKeyboardButton(opt, callback_data=f"setquality:{cb}")])
    buttons.append([InlineKeyboardButton("🔙 Back", callback_data="settings:back")])
    return InlineKeyboardMarkup(buttons)


def build_mode_settings_keyboard() -> InlineKeyboardMarkup:
    """Download mode selection."""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Fixed Quality (use default)", callback_data="setmode:fixed")],
        [InlineKeyboardButton("🎛 Manual Selection", callback_data="setmode:manual")],
        [InlineKeyboardButton("🔙 Back", callback_data="settings:back")],
    ])


def build_cleanup_settings_keyboard() -> InlineKeyboardMarkup:
    """Cleanup timer selection."""
    options = [5, 10, 15, 30]
    buttons = []
    row = []
    for mins in options:
        row.append(InlineKeyboardButton(f"{mins} Minutes", callback_data=f"setcleanup:{mins}"))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([InlineKeyboardButton("🔙 Back", callback_data="settings:back")])
    return InlineKeyboardMarkup(buttons)


def build_search_results_keyboard(results: List[Dict[str, Any]]) -> InlineKeyboardMarkup:
    """Search results as clickable buttons."""
    buttons = []
    for i, r in enumerate(results):
        title = r["title"][:45]
        dur = ""
        if r.get("duration"):
            m, s = divmod(int(r["duration"]), 60)
            dur = f" [{m}:{s:02d}]"
        buttons.append([
            InlineKeyboardButton(
                f"{i+1}. {title}{dur}",
                callback_data=f"search:{i}"
            )
        ])
    buttons.append([InlineKeyboardButton("❌ Cancel", callback_data="action:cancel")])
    return InlineKeyboardMarkup(buttons)


# ─────────────────────────────────────────────────────────────
# ERROR MESSAGE HELPER
# ─────────────────────────────────────────────────────────────

def friendly_error(e: Exception) -> str:
    """Convert exception to user-friendly error message."""
    msg = str(e).lower()

    if "private" in msg or "sign in" in msg:
        return "🔒 This video is private or requires authentication."
    elif "unavailable" in msg or "removed" in msg or "deleted" in msg:
        return "❌ This video has been removed or is unavailable."
    elif "geo" in msg or "country" in msg:
        return "🌍 This video is geo-restricted in your region."
    elif "age" in msg:
        return "🔞 This video is age-restricted and cannot be downloaded."
    elif "copyright" in msg:
        return "©️ This video is blocked due to copyright."
    elif "format" in msg or "no video" in msg:
        return "⚠️ No compatible formats found for this video."
    elif "ffmpeg" in msg:
        return "🔧 FFmpeg processing error. Please try a different quality."
    elif "url" in msg or "unsupported" in msg:
        return "🔗 Invalid or unsupported URL. Please check and try again."
    elif "too many" in msg or "rate" in msg:
        return "⏳ Too many requests. Please wait a moment and try again."
    else:
        return f"❌ Download failed: {str(e)[:200]}"


# ─────────────────────────────────────────────────────────────
# BOT COMMAND HANDLERS
# ─────────────────────────────────────────────────────────────

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /start command."""
    user = update.effective_user
    db.update_profile(user.id, user)

    welcome = (
        f"👋 <b>Welcome, {user.first_name}!</b>\n\n"
        "🎬 I can download videos, audio, and thumbnails from:\n"
        "  • YouTube\n"
        "  • Instagram\n"
        "  • TikTok\n\n"
        "📌 <b>How to use:</b>\n"
        "  1️⃣ Send me a video link\n"
        "  2️⃣ Choose: Video / Audio / Thumbnail\n"
        "  3️⃣ Select quality and wait for download\n\n"
        "🔍 Or just type a <b>song name</b> to search!\n\n"
        "⚙ Use /settings to configure preferences\n"
        "📊 Use /stats to see your stats\n"
        "❓ Use /help for more info"
    )
    await update.message.reply_text(welcome, parse_mode=ParseMode.HTML)


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /help command."""
    db.update_profile(update.effective_user.id, update.effective_user)

    help_text = (
        "📖 <b>Bot Help & Commands</b>\n\n"
        "<b>Commands:</b>\n"
        "/start — Welcome message\n"
        "/help — This help page\n"
        "/settings — Configure preferences\n"
        "/stats — Your download statistics\n\n"
        "<b>Download:</b>\n"
        "• Send any YouTube / Instagram / TikTok link\n"
        "• Choose action: Video, Audio, or Thumbnail\n"
        "• All files sent as documents (no compression)\n\n"
        "<b>Search:</b>\n"
        "• Type any song or video name\n"
        "• Bot searches YouTube and shows top 5 results\n"
        "• Tap a result to download\n\n"
        "<b>Settings:</b>\n"
        "• <b>Default Quality</b> — Set preferred resolution\n"
        "• <b>Download Mode</b> — Fixed (auto) or Manual (choose each time)\n"
        "• <b>Cleanup Timer</b> — Auto-delete files from server\n\n"
        "<b>Supported Platforms:</b>\n"
        "YouTube, Instagram (posts/reels), TikTok"
    )
    await update.message.reply_text(help_text, parse_mode=ParseMode.HTML)


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /settings command — show settings menu."""
    user = update.effective_user
    db.update_profile(user.id, user)

    text = "⚙️ <b>Settings</b>\n\nConfigure your download preferences:"
    keyboard = build_settings_keyboard(user.id)
    await update.message.reply_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /stats command."""
    user = update.effective_user
    db.update_profile(user.id, user)
    record = db.get_user(user.id)
    stats = record["stats"]
    settings = record["settings"]

    text = (
        f"📊 <b>Your Statistics</b>\n\n"
        f"👤 <b>{user.first_name}</b> (@{user.username or 'N/A'})\n"
        f"🆔 User ID: <code>{user.id}</code>\n\n"
        f"📥 Total Downloads: <b>{stats.get('total_downloads', 0)}</b>\n"
        f"  🎬 Videos: {stats.get('videos_downloaded', 0)}\n"
        f"  🎵 Audios: {stats.get('audios_downloaded', 0)}\n"
        f"  🖼 Thumbnails: {stats.get('thumbnails_downloaded', 0)}\n"
        f"  🔍 Searches: {stats.get('searches_performed', 0)}\n\n"
        f"⚙️ <b>Current Settings:</b>\n"
        f"  🎬 Quality: {settings.get('default_quality', '720p')}\n"
        f"  🔁 Mode: {'Fixed' if settings.get('download_mode') == 'fixed' else 'Manual'}\n"
        f"  🧹 Cleanup: {settings.get('cleanup_timer', 10)} min\n\n"
        f"📅 First seen: {stats.get('first_seen', 'N/A')[:10]}\n"
        f"📅 Last active: {stats.get('last_active', 'N/A')[:10]}"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


# ─────────────────────────────────────────────────────────────
# MESSAGE HANDLER — URL or SEARCH
# ─────────────────────────────────────────────────────────────

async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle incoming text messages — URL detection or search."""
    user = update.effective_user
    text = update.message.text.strip()
    db.update_profile(user.id, user)

    if is_supported_url(text):
        await handle_url(update, context, text)
    else:
        await handle_search(update, context, text)


async def handle_url(update: Update, context: ContextTypes.DEFAULT_TYPE, url: str) -> None:
    """Process a supported URL — extract info and show action menu."""
    user = update.effective_user
    status_msg = await update.message.reply_text(
        "🔍 <b>Analyzing link...</b> Please wait.",
        parse_mode=ParseMode.HTML
    )

    try:
        info = await extract_info(url)
        if not info:
            await status_msg.edit_text("❌ Could not extract info from this URL.")
            return

        title = info.get("title", "Unknown")
        duration = info.get("duration")
        uploader = info.get("uploader", "Unknown")
        platform = get_platform(url)

        dur_str = ""
        if duration:
            m, s = divmod(int(duration), 60)
            h, m = divmod(m, 60)
            dur_str = f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"

        # Store URL and info in context for callback use
        url_hash = hashlib.md5(url.encode()).hexdigest()[:8]
        if "urls" not in context.user_data:
            context.user_data["urls"] = {}
        context.user_data["urls"][url_hash] = {"url": url, "info": info}

        caption = (
            f"📹 <b>{title}</b>\n\n"
            f"📺 Platform: {platform}\n"
            f"👤 Uploader: {uploader}\n"
        )
        if dur_str:
            caption += f"⏱ Duration: {dur_str}\n"
        caption += "\n<b>Choose an action:</b>"

        keyboard = build_main_menu_keyboard(url)
        await status_msg.edit_text(caption, reply_markup=keyboard, parse_mode=ParseMode.HTML)

    except Exception as e:
        logger.error(f"URL handling error: {e}")
        await status_msg.edit_text(friendly_error(e), parse_mode=ParseMode.HTML)


async def handle_search(update: Update, context: ContextTypes.DEFAULT_TYPE, query: str) -> None:
    """Search YouTube for the given query."""
    user = update.effective_user
    db.increment_stat(user.id, "searches_performed")

    status_msg = await update.message.reply_text(
        f"🔍 <b>Searching for:</b> <i>{query}</i>...",
        parse_mode=ParseMode.HTML
    )

    try:
        results = await search_youtube(query, max_results=5)
        if not results:
            await status_msg.edit_text("😕 No results found. Try a different query.")
            return

        # Store results in context
        context.user_data["search_results"] = results

        text = f"🔎 <b>Search Results for:</b> <i>{query}</i>\n\n"
        for i, r in enumerate(results):
            dur = ""
            if r.get("duration"):
                m, s = divmod(int(r["duration"]), 60)
                dur = f" [{m}:{s:02d}]"
            text += f"  {i+1}. <b>{r['title'][:50]}</b>{dur}\n     👤 {r['channel']}\n\n"

        text += "👇 <b>Tap a result to download:</b>"
        keyboard = build_search_results_keyboard(results)
        await status_msg.edit_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)

    except Exception as e:
        logger.error(f"Search error: {e}")
        await status_msg.edit_text(f"❌ Search failed: {str(e)[:200]}")


# ─────────────────────────────────────────────────────────────
# CALLBACK QUERY HANDLER
# ─────────────────────────────────────────────────────────────

async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Route all callback queries."""
    query = update.callback_query
    await query.answer()
    data = query.data
    user = update.effective_user

    # ── Settings callbacks ──
    if data.startswith("settings:"):
        await handle_settings_callback(query, context, user)
    elif data.startswith("setquality:"):
        await handle_set_quality(query, context, user)
    elif data.startswith("setmode:"):
        await handle_set_mode(query, context, user)
    elif data.startswith("setcleanup:"):
        await handle_set_cleanup(query, context, user)

    # ── Action callbacks (video/audio/thumb/cancel) ──
    elif data.startswith("action:"):
        await handle_action_callback(query, context, user)

    # ── Quality selection ──
    elif data.startswith("quality:"):
        await handle_quality_selection(query, context, user)

    # ── Audio quality selection ──
    elif data.startswith("audioquality:"):
        await handle_audio_quality_selection(query, context, user)

    # ── Search result selection ──
    elif data.startswith("search:"):
        await handle_search_selection(query, context, user)


# ─── Settings Handlers ───

async def handle_settings_callback(query, context, user) -> None:
    """Handle settings menu navigation."""
    action = query.data.split(":")[1]

    if action == "quality":
        text = "🎬 <b>Select Default Video Quality:</b>\n\nThis will be used when Fixed Quality mode is active."
        await query.edit_message_text(text, reply_markup=build_quality_settings_keyboard(), parse_mode=ParseMode.HTML)

    elif action == "mode":
        settings = db.get_settings(user.id)
        current = "Fixed" if settings["download_mode"] == "fixed" else "Manual"
        text = (
            f"🔁 <b>Download Mode</b>\n\n"
            f"Current: <b>{current}</b>\n\n"
            f"• <b>Fixed Quality</b> — Automatically uses your default quality\n"
            f"• <b>Manual Selection</b> — Shows all available qualities each time"
        )
        await query.edit_message_text(text, reply_markup=build_mode_settings_keyboard(), parse_mode=ParseMode.HTML)

    elif action == "cleanup":
        settings = db.get_settings(user.id)
        text = (
            f"🧹 <b>Cleanup Timer</b>\n\n"
            f"Current: <b>{settings['cleanup_timer']} minutes</b>\n\n"
            f"Files are automatically deleted from the server after this time.\n"
            f"Maximum: 30 minutes."
        )
        await query.edit_message_text(text, reply_markup=build_cleanup_settings_keyboard(), parse_mode=ParseMode.HTML)

    elif action == "close":
        await query.edit_message_text("⚙️ Settings closed.", parse_mode=ParseMode.HTML)

    elif action == "back":
        text = "⚙️ <b>Settings</b>\n\nConfigure your download preferences:"
        await query.edit_message_text(text, reply_markup=build_settings_keyboard(user.id), parse_mode=ParseMode.HTML)


async def handle_set_quality(query, context, user) -> None:
    """Save quality preference."""
    raw = query.data.split(":")[1]
    quality_map = {
        "360p": "360p",
        "480p": "480p",
        "720p": "720p",
        "1080p": "1080p",
        "best_available": "Best Available",
    }
    quality = quality_map.get(raw, "720p")
    db.update_setting(user.id, "default_quality", quality)

    text = f"✅ Default quality set to <b>{quality}</b>"
    await query.edit_message_text(text, reply_markup=build_settings_keyboard(user.id), parse_mode=ParseMode.HTML)


async def handle_set_mode(query, context, user) -> None:
    """Save download mode preference."""
    mode = query.data.split(":")[1]
    db.update_setting(user.id, "download_mode", mode)
    label = "Fixed Quality" if mode == "fixed" else "Manual Selection"

    text = f"✅ Download mode set to <b>{label}</b>"
    await query.edit_message_text(text, reply_markup=build_settings_keyboard(user.id), parse_mode=ParseMode.HTML)


async def handle_set_cleanup(query, context, user) -> None:
    """Save cleanup timer preference."""
    minutes = int(query.data.split(":")[1])
    db.update_setting(user.id, "cleanup_timer", minutes)

    text = f"✅ Cleanup timer set to <b>{minutes} minutes</b>"
    await query.edit_message_text(text, reply_markup=build_settings_keyboard(user.id), parse_mode=ParseMode.HTML)


# ─── Action Handlers ───

async def handle_action_callback(query, context, user) -> None:
    """Handle main action selection (video/audio/thumb/cancel)."""
    parts = query.data.split(":")
    action = parts[1]

    if action == "cancel":
        await query.edit_message_text("❌ Cancelled.")
        return

    url_hash = parts[2] if len(parts) > 2 else ""
    urls = context.user_data.get("urls", {})
    url_data = urls.get(url_hash)

    if not url_data:
        await query.edit_message_text("⚠️ Session expired. Please send the link again.")
        return

    url = url_data["url"]
    info = url_data["info"]

    if action == "video":
        await process_video_action(query, context, user, url, info, url_hash)
    elif action == "audio":
        await process_audio_action(query, context, user, url, info, url_hash)
    elif action == "thumb":
        await process_thumbnail_action(query, context, user, url, info)


async def process_video_action(query, context, user, url: str, info: dict, url_hash: str) -> None:
    """Handle video download — fixed or manual mode."""
    settings = db.get_settings(user.id)
    mode = settings.get("download_mode", "manual")
    default_quality = settings.get("default_quality", "720p")

    if mode == "fixed":
        # Fixed mode: download directly with default quality
        qualities = parse_available_qualities(info)
        if not qualities:
            await query.edit_message_text("⚠️ No video formats found for this URL.")
            return

        if default_quality == "Best Available":
            chosen = qualities[-1]  # highest
        else:
            chosen = find_closest_quality(qualities, default_quality)
            if not chosen:
                chosen = qualities[-1]

        await execute_video_download(query, context, user, url, chosen, info)

    else:
        # Manual mode: show quality options
        qualities = parse_available_qualities(info)
        if not qualities:
            await query.edit_message_text("⚠️ No video formats found. Try audio instead.")
            return

        # Store qualities in context
        context.user_data["qualities"] = {url_hash: qualities}

        text = "🎬 <b>Select Video Quality:</b>\n\n"
        for q in qualities:
            size_str = ""
            if q["filesize"]:
                size_mb = q["filesize"] / (1024 * 1024)
                size_str = f" (~{size_mb:.0f}MB)"
            text += f"  • {q['label']}{size_str}\n"

        keyboard = build_quality_keyboard(qualities, url_hash)
        await query.edit_message_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)


async def process_audio_action(query, context, user, url: str, info: dict, url_hash: str) -> None:
    """Handle audio download — show bitrate options or download best."""
    audio_qualities = parse_available_audio_qualities(info)

    if audio_qualities and len(audio_qualities) > 1:
        context.user_data.setdefault("audio_qualities", {})[url_hash] = audio_qualities

        text = "🎵 <b>Select Audio Quality:</b>\n\n"
        for q in audio_qualities:
            text += f"  • {q['label']}\n"

        keyboard = build_audio_quality_keyboard(audio_qualities, url_hash)
        await query.edit_message_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)
    else:
        # Download best available directly
        await execute_audio_download(query, context, user, url, "192", info)


async def process_thumbnail_action(query, context, user, url: str, info: dict) -> None:
    """Handle thumbnail download."""
    title = info.get("title", "Unknown")
    await query.edit_message_text("🖼 <b>Downloading thumbnail...</b>", parse_mode=ParseMode.HTML)

    try:
        # Create user-specific temp directory
        user_dir = DOWNLOAD_DIR / str(user.id)
        user_dir.mkdir(parents=True, exist_ok=True)

        filepath = await download_thumbnail(url, user_dir)

        if not os.path.exists(filepath):
            await query.edit_message_text("❌ Thumbnail download failed.")
            return

        caption = (
            f"🖼 <b>Thumbnail</b>\n\n"
            f"📹 {title}"
            f"{PROMO_TEXT}"
        )

        await query.message.reply_document(
            document=open(filepath, "rb"),
            caption=caption,
            parse_mode=ParseMode.HTML,
        )
        await query.edit_message_text("✅ Thumbnail sent!")

        db.increment_stat(user.id, "thumbnails_downloaded")
        db.increment_stat(user.id, "total_downloads")

        # Schedule cleanup
        timer = db.get_settings(user.id).get("cleanup_timer", 10)
        cleanup_mgr.schedule(filepath, timer)

    except Exception as e:
        logger.error(f"Thumbnail error: {e}")
        await query.edit_message_text(friendly_error(e))


# ─── Quality Selection Handlers ───

async def handle_quality_selection(query, context, user) -> None:
    """Handle video quality button press."""
    parts = query.data.split(":")
    quality_value = parts[1]
    url_hash = parts[2] if len(parts) > 2 else ""

    urls = context.user_data.get("urls", {})
    url_data = urls.get(url_hash)
    if not url_data:
        await query.edit_message_text("⚠️ Session expired. Please send the link again.")
        return

    url = url_data["url"]
    info = url_data["info"]

    qualities = context.user_data.get("qualities", {}).get(url_hash, [])

    if quality_value == "best":
        chosen = qualities[-1] if qualities else {"height": 9999, "label": "best"}
    else:
        target_height = int(quality_value)
        chosen = None
        for q in qualities:
            if q["height"] == target_height:
                chosen = q
                break
        if not chosen:
            chosen = find_closest_quality(qualities, f"{target_height}p")
        if not chosen:
            chosen = qualities[-1] if qualities else {"height": 9999, "label": "best"}

    await execute_video_download(query, context, user, url, chosen, info)


async def handle_audio_quality_selection(query, context, user) -> None:
    """Handle audio bitrate button press."""
    parts = query.data.split(":")
    bitrate_value = parts[1]
    url_hash = parts[2] if len(parts) > 2 else ""

    urls = context.user_data.get("urls", {})
    url_data = urls.get(url_hash)
    if not url_data:
        await query.edit_message_text("⚠️ Session expired. Please send the link again.")
        return

    url = url_data["url"]
    info = url_data["info"]

    bitrate = bitrate_value if bitrate_value != "best" else "320"
    await execute_audio_download(query, context, user, url, bitrate, info)


async def handle_search_selection(query, context, user) -> None:
    """Handle search result selection."""
    index = int(query.data.split(":")[1])
    results = context.user_data.get("search_results", [])

    if index >= len(results):
        await query.edit_message_text("⚠️ Invalid selection.")
        return

    selected = results[index]
    url = selected["url"]

    # Process as URL
    await query.edit_message_text(
        f"🔍 <b>Selected:</b> {selected['title']}\n\n⏳ Analyzing...",
        parse_mode=ParseMode.HTML
    )

    try:
        info = await extract_info(url)
        if not info:
            await query.edit_message_text("❌ Could not extract info from this URL.")
            return

        title = info.get("title", "Unknown")
        duration = info.get("duration")
        uploader = info.get("uploader", "Unknown")

        dur_str = ""
        if duration:
            m, s = divmod(int(duration), 60)
            h, m = divmod(m, 60)
            dur_str = f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"

        url_hash = hashlib.md5(url.encode()).hexdigest()[:8]
        if "urls" not in context.user_data:
            context.user_data["urls"] = {}
        context.user_data["urls"][url_hash] = {"url": url, "info": info}

        caption = (
            f"📹 <b>{title}</b>\n\n"
            f"📺 Platform: YouTube\n"
            f"👤 Uploader: {uploader}\n"
        )
        if dur_str:
            caption += f"⏱ Duration: {dur_str}\n"
        caption += "\n<b>Choose an action:</b>"

        keyboard = build_main_menu_keyboard(url)
        await query.edit_message_text(caption, reply_markup=keyboard, parse_mode=ParseMode.HTML)

    except Exception as e:
        logger.error(f"Search selection error: {e}")
        await query.edit_message_text(friendly_error(e))


# ─────────────────────────────────────────────────────────────
# DOWNLOAD EXECUTION
# ─────────────────────────────────────────────────────────────

async def execute_video_download(query, context, user, url: str, quality: dict, info: dict) -> None:
    """Execute video download with progress tracking."""
    title = info.get("title", "Unknown")
    label = quality.get("label", f"{quality.get('height', '?')}p")

    progress_msg = await query.edit_message_text(
        f"⬇️ <b>Downloading video in {label}...</b>\n\n"
        f"📹 {title}\n\n"
        f"<code>[░░░░░░░░░░░░░░░░░░░░]</code> 0%",
        parse_mode=ParseMode.HTML
    )

    try:
        user_dir = DOWNLOAD_DIR / str(user.id)
        user_dir.mkdir(parents=True, exist_ok=True)

        tracker = ProgressTracker(
            bot=context.bot,
            chat_id=query.message.chat_id,
            message_id=progress_msg.message_id
        )

        filepath = await download_video(url, quality, user_dir, tracker)

        if not filepath or not os.path.exists(filepath):
            await context.bot.edit_message_text(
                chat_id=query.message.chat_id,
                message_id=progress_msg.message_id,
                text="❌ Download failed. File not found."
            )
            return

        file_size = os.path.getsize(filepath)
        if file_size > MAX_FILE_SIZE:
            await context.bot.edit_message_text(
                chat_id=query.message.chat_id,
                message_id=progress_msg.message_id,
                text=f"❌ File too large ({file_size/(1024**3):.1f}GB). Telegram limit is 2GB."
            )
            os.remove(filepath)
            return

        await context.bot.edit_message_text(
            chat_id=query.message.chat_id,
            message_id=progress_msg.message_id,
            text="📤 <b>Uploading to Telegram...</b>",
            parse_mode=ParseMode.HTML
        )

        size_mb = file_size / (1024 * 1024)
        caption = (
            f"🎬 <b>{title}</b>\n\n"
            f"📊 Quality: {label}\n"
            f"📦 Size: {size_mb:.1f} MB\n"
            f"📺 Platform: {get_platform(url)}"
            f"{PROMO_TEXT}"
        )

        await context.bot.send_chat_action(chat_id=query.message.chat_id, action=ChatAction.UPLOAD_DOCUMENT)

        await query.message.reply_document(
            document=open(filepath, "rb"),
            caption=caption,
            parse_mode=ParseMode.HTML,
            filename=os.path.basename(filepath),
        )

        await context.bot.edit_message_text(
            chat_id=query.message.chat_id,
            message_id=progress_msg.message_id,
            text=f"✅ <b>Video downloaded successfully!</b>\n📹 {title} [{label}]",
            parse_mode=ParseMode.HTML
        )

        db.increment_stat(user.id, "videos_downloaded")
        db.increment_stat(user.id, "total_downloads")

        timer = db.get_settings(user.id).get("cleanup_timer", 10)
        cleanup_mgr.schedule(filepath, timer)

    except Exception as e:
        logger.error(f"Video download error: {e}")
        try:
            await context.bot.edit_message_text(
                chat_id=query.message.chat_id,
                message_id=progress_msg.message_id,
                text=friendly_error(e)
            )
        except Exception:
            pass


async def execute_audio_download(query, context, user, url: str, bitrate: str, info: dict) -> None:
    """Execute audio download with progress tracking."""
    title = info.get("title", "Unknown")

    progress_msg = await query.edit_message_text(
        f"⬇️ <b>Downloading audio ({bitrate}kbps)...</b>\n\n"
        f"🎵 {title}\n\n"
        f"<code>[░░░░░░░░░░░░░░░░░░░░]</code> 0%",
        parse_mode=ParseMode.HTML
    )

    try:
        user_dir = DOWNLOAD_DIR / str(user.id)
        user_dir.mkdir(parents=True, exist_ok=True)

        tracker = ProgressTracker(
            bot=context.bot,
            chat_id=query.message.chat_id,
            message_id=progress_msg.message_id
        )

        filepath = await download_audio(url, user_dir, bitrate, tracker)

        if not filepath or not os.path.exists(filepath):
            await context.bot.edit_message_text(
                chat_id=query.message.chat_id,
                message_id=progress_msg.message_id,
                text="❌ Audio download failed. File not found."
            )
            return

        file_size = os.path.getsize(filepath)

        await context.bot.edit_message_text(
            chat_id=query.message.chat_id,
            message_id=progress_msg.message_id,
            text="📤 <b>Uploading to Telegram...</b>",
            parse_mode=ParseMode.HTML
        )

        size_mb = file_size / (1024 * 1024)
        caption = (
            f"🎵 <b>{title}</b>\n\n"
            f"🎧 Format: MP3 ({bitrate}kbps)\n"
            f"📦 Size: {size_mb:.1f} MB\n"
            f"📺 Platform: {get_platform(url)}"
            f"{PROMO_TEXT}"
        )

        await context.bot.send_chat_action(chat_id=query.message.chat_id, action=ChatAction.UPLOAD_DOCUMENT)

        await query.message.reply_document(
            document=open(filepath, "rb"),
            caption=caption,
            parse_mode=ParseMode.HTML,
            filename=os.path.basename(filepath),
        )

        await context.bot.edit_message_text(
            chat_id=query.message.chat_id,
            message_id=progress_msg.message_id,
            text=f"✅ <b>Audio downloaded successfully!</b>\n🎵 {title}",
            parse_mode=ParseMode.HTML
        )

        db.increment_stat(user.id, "audios_downloaded")
        db.increment_stat(user.id, "total_downloads")

        timer = db.get_settings(user.id).get("cleanup_timer", 10)
        cleanup_mgr.schedule(filepath, timer)

    except Exception as e:
        logger.error(f"Audio download error: {e}")
        try:
            await context.bot.edit_message_text(
                chat_id=query.message.chat_id,
                message_id=progress_msg.message_id,
                text=friendly_error(e)
            )
        except Exception:
            pass


# ─────────────────────────────────────────────────────────────
# ERROR HANDLER (global)
# ─────────────────────────────────────────────────────────────

async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Global error handler for the bot."""
    logger.error(f"Exception while handling update: {context.error}")

    if update and isinstance(update, Update) and update.effective_message:
        try:
            await update.effective_message.reply_text(
                "⚠️ An unexpected error occurred. Please try again.",
                parse_mode=ParseMode.HTML
            )
        except Exception:
            pass


# ─────────────────────────────────────────────────────────────
# POST-INIT: Setup commands & cleanup
# ─────────────────────────────────────────────────────────────

async def post_init(application: Application) -> None:
    """Set up bot commands and start background tasks."""
    commands = [
        BotCommand("start", "Start the bot"),
        BotCommand("help", "Show help information"),
        BotCommand("settings", "Configure preferences"),
        BotCommand("stats", "View your statistics"),
    ]
    await application.bot.set_my_commands(commands)

    # Start cleanup manager
    cleanup_mgr.start()

    logger.info("Bot initialized successfully!")


# ─────────────────────────────────────────────────────────────
# MAIN — Build and run the bot
# ─────────────────────────────────────────────────────────────

def main():
    """Build and start the Telegram bot."""
    if BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
        print("=" * 60)
        print("ERROR: Please set the BOT_TOKEN environment variable!")
        print("  export BOT_TOKEN='your-telegram-bot-token'")
        print("=" * 60)
        return

    print("🚀 Starting Advanced Media Downloader Bot...")
    print(f"📁 Download directory: {DOWNLOAD_DIR}")
    print(f"💾 User database: {USER_DB_FILE}")

    # Build application
    application = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )

    # Register handlers
    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("help", cmd_help))
    application.add_handler(CommandHandler("settings", cmd_settings))
    application.add_handler(CommandHandler("stats", cmd_stats))

    # Callback query handler (inline buttons)
    application.add_handler(CallbackQueryHandler(handle_callback))

    # Message handler (URLs and search queries)
    application.add_handler(MessageHandler(
        filters.TEXT & ~filters.COMMAND,
        handle_message
    ))

    # Global error handler
    application.add_error_handler(error_handler)

    # Run the bot
    print("✅ Bot is running! Press Ctrl+C to stop.")
    application.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    main()

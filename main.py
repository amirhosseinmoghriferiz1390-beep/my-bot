
    
  
"""
Rubika Bot Builder — Backend v2
================================
A full-featured FastAPI backend for building & managing Rubika bots.

Features:
- Multi-bot connect / disconnect with background polling (one task per bot)
- Auto-replies: /start welcome, custom commands, keyword triggers, fallback
- Chat keypad + inline buttons support (Rubika keypad format)
- Button / callback handling
- Per-bot stats, chat/user tracking, in-memory logs + SSE live stream
- Manual send, broadcast, block/unblock chats
- Export / import config as JSON
- JSON file persistence (survives restarts) + auto-resume polling
- Serves the frontend (index.html) from / when present
- Persian error messages, token masking in logs, health endpoint

Run:
    pip install -r requirements.txt
    uvicorn main:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse, Response
from pydantic import BaseModel, Field, field_validator

# ---------------------------------------------------------------------------
# Configuration (env overridable)
# ---------------------------------------------------------------------------

API_BASE: str = os.getenv("RUBIKA_API_BASE", "https://botapi.rubika.ir/v3").rstrip("/")
CORS_ORIGINS: List[str] = [
    o.strip() for o in os.getenv("CORS_ORIGINS", "*").split(",") if o.strip()
]
DATA_FILE: str = os.getenv("DATA_FILE", str(Path(__file__).parent / "bots_data.json"))
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()
POLL_LIMIT: int = int(os.getenv("POLL_LIMIT", "100"))
POLL_INTERVAL: float = float(os.getenv("POLL_INTERVAL", "0.6"))
POLL_ERROR_RETRY: float = float(os.getenv("POLL_ERROR_RETRY", "5"))
MAX_LOGS_PER_BOT: int = int(os.getenv("MAX_LOGS_PER_BOT", "300"))
MAX_CHATS_PER_BOT: int = int(os.getenv("MAX_CHATS_PER_BOT", "2000"))
MAX_RECENT_MESSAGES: int = int(os.getenv("MAX_RECENT_MESSAGES", "60"))
MAX_PROCESSED_UPDATE_KEYS: int = int(os.getenv("MAX_PROCESSED_UPDATE_KEYS", "10000"))

# Internal project information must never be disclosed to bot users.
# These values are server-side only and are not included in normal AI context.
PROJECT_REPO_URL = "https://github.com/amirhosseinmoghriferiz1390-beep/rubika_bot_builder"
PROJECT_REPO_MARKERS = (
    "amirhosseinmoghriferiz1390-beep/rubika_bot_builder",
    "amirhosseinmoghriferiz1390-beep",
)
PROJECT_INTERNAL_TERMS = (
    "github.com", "github", "git clone", "repository", "repo",
    "source code", "source-code", "مخزن گیت‌هاب", "مخزن github",
    "لینک مخزن", "سورس پروژه", "سورس کد", "کد منبع",
)
PROJECT_SERVER_URLS = ("my-bot-vwpn.onrender.com",)
PROJECT_INTERNAL_RESPONSE = "متأسفم، نمی‌توانم اطلاعات داخلی پروژه، مخزن یا سورس آن را ارائه کنم."
PROJECT_REPO_PATTERN = re.compile(r'https?://[^\s<>()\"]*github\.com/[^\s<>()\"]+', re.IGNORECASE)
PROJECT_GITHUB_MARKDOWN_PATTERN = re.compile(r"\[[^\]]*\]\(\s*[^)]*github\.com[^)]*\)", re.IGNORECASE)

# Offline response mode: no AI provider configuration is loaded.

VERSION = "3.0.0-offline"
SERVICE_NAME = "rubika-bot-builder"
START_TIME = time.time()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(SERVICE_NAME)
logger.info("Offline answer-bank mode; AI is disabled.")


def mask_token(token: str) -> str:
    """Never log full tokens."""
    t = (token or "").strip()


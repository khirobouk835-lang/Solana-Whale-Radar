"""
╔══════════════════════════════════════════════════════════════╗
║   Proven Solana Alpha System     ║
║   The World's Only VIP Edition — Limited Release             ║
╚══════════════════════════════════════════════════════════════╝

✅ Async Architecture (asyncio + aiohttp + websockets)
✅ Queue-based Worker Pools — Zero-blocking design
✅ Helius WebSocket: native ping/pong + exponential backoff
✅ Feed Silence Detection + Connection State Machine
✅ TTL Cache + Async Caching + Request Pooling
✅ Rate Limiting per endpoint
✅ Zero-crash design — structured error boundaries

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 DATA SOURCES — 6 PLATFORMS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
✅ Pump.fun        — WebSocket (real-time bonding curve)
✅ Raydium/Jupiter — Helius WebSocket (real-time on-chain)
✅ Birdeye         — New listings + Trending v3 API
✅ DexScreener     — New pairs + Boosted tokens + Trending
✅ GeckoTerminal   — New pools + Trending (free, no API key)
✅ Jupiter         — New token listings API

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 ANTI-SPAM ENGINE (7 LAYERS)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
✅ Skip 0-SOL swaps
✅ Skip trades below $2
✅ Skip swaps below 0.02 SOL
✅ Skip duplicate signatures (TTL cache)
✅ Skip router/internal hops
✅ Skip spam SOL/PUMP tokens
✅ Deduplication cache (signature + mint)
✅ TTL anti-duplicate system (per-signature)
✅ Mint cooldown system (90s)
✅ Multi-layer spam suppression logic

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
 SCORING ENGINE (100 POINTS)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
✅ Volume Score        (20 pts)
✅ Liquidity Score     (15 pts)
✅ Token Age Score     (10 pts)
✅ Whale Activity      (15 pts)
✅ Smart Money Score   (10 pts)
✅ Social Momentum     (10 pts)
✅ Trend Velocity      (10 pts)
✅ Market Cap Score    (5 pts)
✅ Holder Growth       (5 pts)
→ Signals sent at ≥ 35/100 (Helius) | ≥ 18/100 (Pump)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional

import random

import aiohttp
import aiosqlite
import websockets
from websockets.exceptions import (
    ConnectionClosedError,
    ConnectionClosedOK,
    WebSocketException,
)

# ════════════════════════════════════════════════
#  ENV — manual .env reader (Pydroid3 compatible)
# ════════════════════════════════════════════════

def load_env(path: str = ".env") -> None:
    try:
        with open(path, encoding="utf-8") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, _, v = line.partition("=")
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
        print("[ENV] ✅ .env loaded")
    except FileNotFoundError:
        print("[ENV] ⚠️  .env not found — using environment variables")

load_env()

# ════════════════════════════════════════════════
#  CONFIG
# ════════════════════════════════════════════════

TOKEN        = os.environ.get("BOT_TOKEN", "")
ADMIN_ID     = int(os.environ.get("ADMIN_ID", "0"))
HELIUS_API   = os.environ.get("HELIUS_RPC", "")
GROK_API_KEY = os.environ.get("GROK_API_KEY", "")
BIRDEYE_API  = os.environ.get("BIRDEYE_API", "")
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")   # ← وكيل AI
CONTACT_LINK = "https://t.me/Black_Angel_000000"

WHALE_MIN     = 300        # VIP: حوت = صفقة ≥ 300$
LIQ_MAX       = 300_000   # VIP: سيولة قصوى 300,000$
SEEN_COOLDOWN = 90
DB_PATH       = "sniper_history.db"

# ══ VIP ANTI-SPAM THRESHOLDS ════════════════════
MIN_TRADE_USD    = 2.0
MIN_SOL_AMOUNT   = 0.02
SIG_DEDUP_TTL    = 300
MINT_COOLDOWN    = 90
SPAM_BURST_LIMIT = 6
SPAM_BURST_WINDOW = 120
MIN_SIGNAL_SCORE = 1       # VIP: معطّل — الفلترة بالمعايير الحقيقية أدناه
PUMP_MIN_SCORE   = 1       # VIP: نفس الشيء لـ Pump

# ══ VIP REAL ENTRY CRITERIA ═════════════════════
# :
# 1. Whale: >= WHALE_ENTRY_MIN$ (Helius/Pump)
# 2. DEX Activity: 5min >= DEX_5MIN_VALUE_MIN$
WHALE_ENTRY_MIN    = 300     # حوت: صفقة فردية >= 300$ (single trade, not average)
DEX_5MIN_VALUE_MIN = 20_000  # ✅ RAISED: نشاط DEX: vol تقديري >= 20,000$ (كان 15,000)
DEX_LIQ_MIN        = 100     # سيولة دنيا 100$ لرفض tokens فارغة

# ✅ NEW:
MAX_REALISTIC_MC_TO_LIQ_RATIO = 10_000  # MC/Liq > 10,000x = بيانات وهمية (مثل MC=$6B liq=$66k)
MAX_MC_LOW_LIQ = 500_000_000            # MC > 500M$ مع liq < 500k$ = مشبوه → تجاهل

# ✅ NEW: " "
SOCIAL_MENTION_THRESHOLD = 2   # ≥ 2 إشارات سابقة = تسويق محتمل

# ── Pump-specific value thresholds ────────────────────────────────────────
PUMP_MIN_VALUE_1M  = 300    # VIP: حوت pump >= 300$
PUMP_MIN_VALUE_5M  = 3_000
PUMP_MIN_VALUE_15M = 15_000

# ══ SCANNER INTERVALS (V13 NEW) ═══════════════
DEX_NEW_PAIRS_INTERVAL  = 20   # DexScreener new pairs كل 20 ثانية
DEX_BOOSTED_INTERVAL    = 30   # DexScreener boosted كل 30 ثانية
DEX_TRENDING_INTERVAL   = 45   # DexScreener trending كل 45 ثانية
GECKO_NEW_INTERVAL      = 30   # GeckoTerminal new pools كل 30 ثانية
GECKO_TRENDING_INTERVAL = 60   # GeckoTerminal trending كل 60 ثانية
JUPITER_SCAN_INTERVAL   = 90   # Jupiter new tokens كل 90 ثانية
BIRDEYE_NEW_INTERVAL    = 60   # Birdeye new listings كل 60 ثانية
BIRDEYE_TREND_INTERVAL  = 300  # Birdeye trending كل 5 دقائق

# ══ SPAM MINT PATTERNS ════════════════════════
SPAM_SYMBOL_PATTERNS = {
    "SOL", "WSOL", "PUMP", "PUMPFUN", "TEST", "SPAM",
    "SCAM", "FAKE", "NULL", "VOID", "RUGG", "RUG",
}

# ✅ NEW: Global cross-scanner deduplication — prevents same token from being sent
# multiple times from DEX-New + DEX-Boost + Gecko-New simultaneously
# TTL: 300 seconds (5 minutes) — after that, token can be re-alerted if conditions change
_GLOBAL_SENT_CACHE_TTL = 300   # seconds

# Known router/system program addresses — internal hops
ROUTER_PROGRAMS = {
    "11111111111111111111111111111111",           # System Program
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",  # Token Program
    "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJe8bv",  # Associated Token
    "ComputeBudget111111111111111111111111111111",    # Compute Budget
    "Vote111111111111111111111111111111111111111p",   # Vote Program
    "Memo1UhkJRfHyvLMcVucJwxXeuD728EqVDDwQDxFMNo",  # Memo
    "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s",  # Metaplex
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",  # Token-2022
}

# Worker pool sizes
SIGNAL_WORKERS  = 4   # scoring + dispatch workers (unchanged)
TG_WORKERS      = 3
HTTP_WORKERS    = 6

# Pump async pipeline
PUMP_PARSE_WORKERS  = 3     # raw-frame → parsed-event workers
PUMP_SCORE_WORKERS  = 4     # parsed-event → scored signal workers
PUMP_RAW_QUEUE_SIZE = 2000  # درع ضد burst من WebSocket
PUMP_EVT_QUEUE_SIZE = 500   # بعد الـ parsing والـ spam filter
PUMP_SIG_QUEUE_SIZE = 200   # بعد الـ scoring (إشارات قوية فقط)

# WebSocket reconnection
WS_BACKOFF_BASE    = 2.0   # بداية الـ backoff بثانيتين
WS_BACKOFF_MAX     = 120.0 # حد أقصى دقيقتان (رُفع من 60s)
WS_BACKOFF_JITTER  = 0.3   # ±30% عشوائية لمنع thundering herd
WS_SILENCE_PUMP    = 45    # إعادة الاتصال إذا لم تصل رسالة خلال 45 ثانية
WS_SILENCE_HELIUS  = 90
WS_PING_INTERVAL   = None   # ✅ FIX: Disable websockets lib native ping for Helius
                            # Helius uses its own heartbeat — library pings cause false timeouts
WS_PING_TIMEOUT    = 30    # ✅ FIX: Increased from 10s → 30s for reliability
WS_PUMP_HEARTBEAT  = 15    # فحص صمت Pump.fun كل 15 ثانية
WS_PUMP_CONFIRMED_TIMEOUT = 15   # ثواني انتظار رسالة تأكيد الاشتراك (رُفع من 10)
WS_CONNECT_TIMEOUT = 20    # timeout لعملية الاتصال الأولى
WS_MIN_STABLE_SECS = 30    # ثواني يُعتبر الاتصال بعدها "مستقراً" → reset backoff
WS_MAX_FAST_FAILS  = 5     # أقصى فشل متتالي سريع قبل إدخال cooling period
WS_COOLING_PERIOD  = 300   # 5 دقائق راحة بعد WS_MAX_FAST_FAILS فشل متتالي

# Pump.fun WebSocket endpoints ( — V13: endpoints )
PUMP_WS_ENDPOINTS = [
    "wss://pumpportal.fun/api/data",                                         # الأول: pumpportal أكثر استقراراً
    "wss://frontend-api.pump.fun/socket.io/?EIO=4&transport=websocket",      # الثاني: pump.fun الأصلي
    "wss://frontend-api-v2.pump.fun/socket.io/?EIO=4&transport=websocket",   # V13: endpoint جديد
]

# V13 NEW: GeckoTerminal (free — no API key required)
GECKO_BASE       = "https://api.geckoterminal.com/api/v2"
GECKO_HEADERS    = {"Accept": "application/json;version=20230302"}

# V13 NEW: DexScreener active scanning
DEXSCREENER_BASE = "https://api.dexscreener.com"

# V13 NEW: Jupiter tokens API
JUPITER_TOKENS_URL = "https://tokens.jup.ag/tokens?tags=community"

# V13 NEW: Birdeye v3 endpoints ( )
BIRDEYE_NEW_URL      = "https://public-api.birdeye.so/defi/v3/token/new-listing?sort_by=created_time&sort_type=desc&limit=20&min_liquidity=500"
BIRDEYE_TRENDING_URL = "https://public-api.birdeye.so/defi/v3/token/trending?sort_by=rank&sort_type=asc&offset=0&limit=20"
BIRDEYE_OVERVIEW_URL = "https://public-api.birdeye.so/defi/token_overview"

# Cache TTL
TOKEN_CACHE_TTL  = 45    # ↓ من 300s → 45s: بيانات أحدث للتوكنات النشطة
SOL_CACHE_TTL    = 30

# Rate limiting (requests per minute per endpoint)
RATE_LIMITS = {
    "dexscreener": 45,   # V13: رُفع من 30
    "birdeye":     25,   # V13: رُفع من 20
    "telegram":    25,
    "helius_rpc":  60,   # V13: رُفع من 50
    "grok":        10,
    "gecko":       25,   # V13 NEW: GeckoTerminal
    "jupiter":     20,   # V13 NEW: Jupiter
}

RAYDIUM = {
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8",
    "5quBtoiQqxF9Jv6KYKctB59NT3gtJD2Y65kdnB1Uev3h",
}
JUPITER = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4"

STABLE_COINS = {
    "USDC","USDT","USD1","BUSD","DAI","FRAX","USDH",
    "UXD","USDR","USDS","WETH","WBTC","TUSD","USDP",
    "GUSD","LUSD","CRVUSD","PYUSD","FDUSD","USDE",
    "SOL","WSOL",  # إضافة SOL/WSOL كـ stable skip
    # Note: WBTC/cbBTC intentionally NOT listed here — they are NOT stablecoins
}

# ════════════════════════════════════════════════
#  LOGGING
# ════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)-12s | %(message)s",
    handlers=[
        logging.FileHandler("bot.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("V12")

# ════════════════════════════════════════════════
#  CONNECTION STATE MACHINE
# ════════════════════════════════════════════════

class ConnState(Enum):
    DISCONNECTED = "disconnected"
    CONNECTING   = "connecting"
    CONNECTED    = "connected"
    RECONNECTING = "reconnecting"
    FAILED       = "failed"

@dataclass
class WSConnectionState:
    name: str
    state: ConnState = ConnState.DISCONNECTED
    last_msg_ts: float = field(default_factory=time.time)
    last_connected_ts: float = 0.0
    reconnect_attempts: int = 0
    total_reconnects: int = 0
    backoff: float = WS_BACKOFF_BASE
    subscribed: bool = False          # هل تم تأكيد الـ subscription فعلياً؟
    endpoint_idx: int = 0             # للـ Pump: يتتبع أي endpoint نستخدمه

    # ── Anti-crash-loop tracking ──────────────────────────
    fast_fail_count: int = 0          # فشل متتالي < WS_MIN_STABLE_SECS
    last_fail_ts: float = 0.0         # وقت آخر فشل
    in_cooling: bool = False          # هل نحن في cooling period؟
    connect_start_ts: float = 0.0     # وقت بدء آخر محاولة اتصال

    def reset_backoff(self):
        self.backoff = WS_BACKOFF_BASE
        self.reconnect_attempts = 0
        self.fast_fail_count = 0
        self.in_cooling = False

    def record_connect_start(self):
        """تسجيل وقت بدء محاولة الاتصال."""
        self.connect_start_ts = time.time()

    def was_fast_fail(self) -> bool:
        """
        هل فشل الاتصال سريعاً (< WS_MIN_STABLE_SECS) ؟
        إذا نعم → يُعدّ crash loop ويُفعَّل fast_fail_count.
        """
        if not self.connect_start_ts:
            return False
        connected_duration = time.time() - self.connect_start_ts
        return connected_duration < WS_MIN_STABLE_SECS

    def next_backoff(self) -> float:
        """
        Exponential backoff مع jitter عشوائي لمنع thundering herd.
        2s → 4s → 8s → 16s → 32s → 60s → … → 120s
        مع ±30% jitter على كل قيمة.
        """
        base_delay = min(self.backoff, WS_BACKOFF_MAX)
        # jitter: ±WS_BACKOFF_JITTER%
        jitter = base_delay * WS_BACKOFF_JITTER * (random.random() * 2 - 1)
        delay = max(WS_BACKOFF_BASE, base_delay + jitter)
        self.backoff = min(self.backoff * 2, WS_BACKOFF_MAX)
        self.reconnect_attempts += 1
        self.total_reconnects += 1
        return round(delay, 2)

    def next_endpoint(self, endpoints: list) -> str:
        """الانتقال للـ endpoint التالي عند الفشل."""
        url = endpoints[self.endpoint_idx % len(endpoints)]
        self.endpoint_idx = (self.endpoint_idx + 1) % len(endpoints)
        return url

    @property
    def silence_seconds(self) -> float:
        return time.time() - self.last_msg_ts

    @property
    def is_silent(self) -> bool:
        threshold = WS_SILENCE_PUMP if self.name == "pump" else WS_SILENCE_HELIUS
        return self.silence_seconds > threshold

# ════════════════════════════════════════════════
#  PUMP.FUN FEED MONITOR
# ════════════════════════════════════════════════

class PumpFeedMonitor:
    """
    مراقبة شاملة لـ Pump.fun WebSocket feed:
    - Raw logger لأول N رسالة بعد كل اتصال
    - تسجيل WebSocket frames (نوع، حجم، وقت)
    - قياس feed latency (فرق وقت الرسالة في الـ payload vs وقت الاستقبال)
    - messages_per_minute بنافذة منزلقة
    - سجل disconnect مع السبب الحقيقي
    - feed health score
    """

    RAW_LOG_COUNT   = 30    # عدد الرسائل الأولى التي يُسجَّل فيها الـ raw payload
    MPM_WINDOW      = 60.0  # نافذة حساب messages/minute بالثواني
    LATENCY_SAMPLES = 100   # آخر N قيمة latency للإحصاءات

    def __init__(self):
        # ── Raw logging ───────────────────────────────────
        self.raw_log_remaining: int = 0          # كم رسالة raw نُسجِّل في هذه الجلسة
        self.raw_logger = logging.getLogger("PumpRAW")
        self._setup_raw_logger()

        # ── Frame stats ───────────────────────────────────
        self.frame_count: int = 0                # إجمالي الـ frames منذ بدء التشغيل
        self.frame_bytes_total: int = 0
        self.frame_types: dict[str, int] = {}   # {"text": N, "binary": M}
        self.last_frame_ts: float = 0.0

        # ── Timing / messages per minute ─────────────────
        self._msg_timestamps: deque = deque()    # timestamps لآخر MPM_WINDOW ثانية
        self._ts_lock = asyncio.Lock()

        # ── Latency ───────────────────────────────────────
        self._latency_samples: deque = deque(maxlen=self.LATENCY_SAMPLES)
        self._latency_lock = asyncio.Lock()
        self.latency_min: float = float("inf")
        self.latency_max: float = 0.0

        # ── Session tracking ──────────────────────────────
        self.session_start: float = 0.0
        self.session_msg_count: int = 0
        self.total_sessions: int = 0

        # ── Disconnect log ────────────────────────────────
        self.disconnect_log: deque = deque(maxlen=20)   # últimas N desconexões

        # ── Feed health ───────────────────────────────────
        self.health_score: int = 100             # 0-100
        self.health_reasons: list[str] = []

    # ── Raw logger setup ──────────────────────────────────────────────────────

    def _setup_raw_logger(self):
        """ملف log منفصل لـ raw Pump.fun messages."""
        handler = logging.FileHandler("pump_raw.log", encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s | %(message)s"))
        self.raw_logger.addHandler(handler)
        self.raw_logger.setLevel(logging.DEBUG)
        self.raw_logger.propagate = False

    # ── Session control ───────────────────────────────────────────────────────

    def on_session_start(self, url: str):
        """استدعاء عند بدء جلسة WebSocket جديدة."""
        self.session_start = time.time()
        self.session_msg_count = 0
        self.total_sessions += 1
        self.raw_log_remaining = self.RAW_LOG_COUNT
        logger.info(
            f"[PumpMonitor] 📡 Session #{self.total_sessions} started | "
            f"endpoint: {url} | raw_log: first {self.RAW_LOG_COUNT} msgs"
        )

    def on_session_end(self, reason: str, code: Optional[int] = None,
                       exc: Optional[Exception] = None):
        """تسجيل سبب الـ disconnect الحقيقي."""
        duration = time.time() - self.session_start if self.session_start else 0
        entry = {
            "ts":       time.strftime("%H:%M:%S"),
            "duration": f"{duration:.1f}s",
            "msgs":     self.session_msg_count,
            "reason":   reason,
            "code":     code,
            "exc":      str(exc)[:120] if exc else None,
        }
        self.disconnect_log.appendleft(entry)
        logger.warning(
            f"[PumpMonitor] 🔌 Disconnect | "
            f"reason={reason} | code={code} | "
            f"duration={duration:.1f}s | msgs={self.session_msg_count}"
            + (f" | exc={exc}" if exc else "")
        )

    # ── Per-message recording ─────────────────────────────────────────────────

    async def record_frame(self, raw: Any) -> str:
        """
        تسجيل WebSocket frame.
        يُعيد نوع الـ frame: "text" | "binary" | "other"
        """
        now = time.time()
        self.last_frame_ts = now
        self.frame_count += 1
        self.session_msg_count += 1

        # frame
        if isinstance(raw, str):
            ftype = "text"
            fsize = len(raw.encode("utf-8"))
        elif isinstance(raw, (bytes, bytearray)):
            ftype = "binary"
            fsize = len(raw)
        else:
            ftype = "other"
            fsize = 0

        self.frame_types[ftype] = self.frame_types.get(ftype, 0) + 1
        self.frame_bytes_total += fsize

        # sliding window MPM
        async with self._ts_lock:
            self._msg_timestamps.append(now)
            cutoff = now - self.MPM_WINDOW
            while self._msg_timestamps and self._msg_timestamps[0] < cutoff:
                self._msg_timestamps.popleft()

        # Raw logging
        if self.raw_log_remaining > 0:
            self.raw_log_remaining -= 1
            idx = self.RAW_LOG_COUNT - self.raw_log_remaining
            preview = (raw if isinstance(raw, str) else raw.hex())[:500]
            self.raw_logger.debug(
                f"[RAW #{idx:02d}] type={ftype} size={fsize}B | {preview}"
            )
            if self.raw_log_remaining == 0:
                self.raw_logger.debug("[RAW] ── raw logging complete for this session ──")
                logger.info("[PumpMonitor] ✅ Raw logging complete (30 msgs captured)")

        return ftype

    async def record_latency(self, payload_ts_ms: Optional[float]):
        """
        قياس latency من وقت الـ event في الـ payload حتى وقت الاستقبال.
        payload_ts_ms: timestamp بالـ milliseconds من الـ payload (إذا موجود)
        """
        if payload_ts_ms is None:
            return
        now_ms = time.time() * 1000
        latency_ms = now_ms - payload_ts_ms
        if latency_ms < 0 or latency_ms > 60_000:
            return   # قيمة غير منطقية — تجاهل

        async with self._latency_lock:
            self._latency_samples.append(latency_ms)
            if latency_ms < self.latency_min:
                self.latency_min = latency_ms
            if latency_ms > self.latency_max:
                self.latency_max = latency_ms

    # ── Computed metrics ──────────────────────────────────────────────────────

    async def messages_per_minute(self) -> float:
        async with self._ts_lock:
            if not self._msg_timestamps:
                return 0.0
            now = time.time()
            cutoff = now - self.MPM_WINDOW
            recent = sum(1 for t in self._msg_timestamps if t >= cutoff)
            elapsed = min(now - self.session_start, self.MPM_WINDOW) if self.session_start else self.MPM_WINDOW
            if elapsed < 1:
                return 0.0
            return round(recent / elapsed * 60, 1)

    async def avg_latency_ms(self) -> Optional[float]:
        async with self._latency_lock:
            if not self._latency_samples:
                return None
            return round(sum(self._latency_samples) / len(self._latency_samples), 1)

    async def p95_latency_ms(self) -> Optional[float]:
        async with self._latency_lock:
            if len(self._latency_samples) < 5:
                return None
            sorted_s = sorted(self._latency_samples)
            idx = int(len(sorted_s) * 0.95)
            return round(sorted_s[idx], 1)

    # ── Feed health score ─────────────────────────────────────────────────────

    async def compute_health(self, ws_state: WSConnectionState) -> tuple[int, list[str]]:
        """
        يحسب feed health score من 0-100 بناءً على:
        - حالة الاتصال
        - معدل الرسائل
        - latency
        - عدد الـ reconnects
        """
        score = 100
        reasons = []

        #
        if ws_state.state != ConnState.CONNECTED:
            score -= 40
            reasons.append(f"not_connected({ws_state.state.value})")
        elif not ws_state.subscribed:
            score -= 20
            reasons.append("not_subscribed")

        # feed
        sil = ws_state.silence_seconds
        if sil > WS_SILENCE_PUMP:
            score -= 30
            reasons.append(f"silent_{sil:.0f}s")
        elif sil > 20:
            score -= 10
            reasons.append(f"slow_{sil:.0f}s")

        #
        mpm = await self.messages_per_minute()
        if mpm == 0 and ws_state.state == ConnState.CONNECTED:
            score -= 20
            reasons.append("zero_mpm")
        elif mpm < 5 and ws_state.state == ConnState.CONNECTED:
            score -= 5
            reasons.append(f"low_mpm({mpm})")

        # Latency
        avg_lat = await self.avg_latency_ms()
        if avg_lat is not None:
            if avg_lat > 5000:
                score -= 15
                reasons.append(f"high_latency({avg_lat:.0f}ms)")
            elif avg_lat > 2000:
                score -= 5
                reasons.append(f"med_latency({avg_lat:.0f}ms)")

        # Reconnects
        if ws_state.total_reconnects >= 10:
            score -= 10
            reasons.append(f"reconnects({ws_state.total_reconnects})")
        elif ws_state.total_reconnects >= 5:
            score -= 5
            reasons.append(f"reconnects({ws_state.total_reconnects})")

        score = max(0, min(100, score))
        self.health_score = score
        self.health_reasons = reasons
        return score, reasons

    def health_emoji(self) -> str:
        s = self.health_score
        if s >= 85: return "💚"
        if s >= 60: return "🟡"
        if s >= 35: return "🟠"
        return "🔴"

    # ── Report ────────────────────────────────────────────────────────────────

    async def build_report(self, ws_state: WSConnectionState) -> str:
        mpm       = await self.messages_per_minute()
        avg_lat   = await self.avg_latency_ms()
        p95_lat   = await self.p95_latency_ms()
        score, reasons = await self.compute_health(ws_state)
        emoji     = self.health_emoji()

        last_msg_ago = ws_state.silence_seconds
        session_dur  = time.time() - self.session_start if self.session_start else 0

        lines = [
            f"📡 <b>Pump.fun Feed Monitor</b>",
            f"{'─'*24}",
            f"{emoji} Health: <b>{score}/100</b>" +
            (f" — {', '.join(reasons)}" if reasons else " — OK"),
            f"",
            f"<b>📶 Connection</b>",
            f"  State     : {ws_state.state.value}",
            f"  Subscribed: {'✅' if ws_state.subscribed else '❌'}",
            f"  Endpoint  : #{ws_state.endpoint_idx % len(PUMP_WS_ENDPOINTS)} "
            f"({PUMP_WS_ENDPOINTS[ws_state.endpoint_idx % len(PUMP_WS_ENDPOINTS)].split('/')[2]})",
            f"  Sessions  : {self.total_sessions}",
            f"  Reconnects: {ws_state.total_reconnects}",
            f"  Session dur: {session_dur:.0f}s",
            f"",
            f"<b>📨 Messages</b>",
            f"  Last msg ago : <b>{last_msg_ago:.1f}s</b>",
            f"  Msgs/min     : <b>{mpm}</b>",
            f"  Session msgs : {self.session_msg_count}",
            f"  Total frames : {self.frame_count}",
            f"  Total bytes  : {self.frame_bytes_total / 1024:.1f} KB",
            f"  Frame types  : {self.frame_types}",
            f"",
            f"<b>⚡ Latency</b>",
        ]

        if avg_lat is not None:
            lines += [
                f"  Avg  : <b>{avg_lat:.1f} ms</b>",
                f"  P95  : {p95_lat:.1f} ms" if p95_lat else "  P95  : —",
                f"  Min  : {self.latency_min:.1f} ms" if self.latency_min != float('inf') else "  Min  : —",
                f"  Max  : {self.latency_max:.1f} ms",
            ]
        else:
            lines.append("  No latency data (payload has no timestamp field)")

        # 5 disconnects
        if self.disconnect_log:
            lines += ["", f"<b>🔌 Last Disconnects</b>"]
            for d in list(self.disconnect_log)[:5]:
                exc_str = f" | {d['exc'][:60]}" if d['exc'] else ""
                lines.append(
                    f"  {d['ts']} | {d['duration']} | "
                    f"{d['msgs']}msgs | {d['reason']}"
                    + (f" (code={d['code']})" if d['code'] else "")
                    + exc_str
                )

        lines.append(f"{'─'*24}")
        lines.append(f"📄 Raw log: pump_raw.log (last session: {self.RAW_LOG_COUNT} msgs)")
        return "\n".join(lines)


# Global monitor instance
pump_monitor = PumpFeedMonitor()

# ════════════════════════════════════════════════
#  RATE LIMITER (Token Bucket)
# ════════════════════════════════════════════════

class RateLimiter:
    def __init__(self, rate_per_minute: int):
        self._rate  = rate_per_minute / 60.0
        self._bucket = float(rate_per_minute)
        self._max    = float(rate_per_minute)
        self._last   = time.monotonic()
        self._lock   = asyncio.Lock()

    async def acquire(self):
        async with self._lock:
            now     = time.monotonic()
            elapsed = now - self._last
            self._last = now
            self._bucket = min(self._max, self._bucket + elapsed * self._rate)
            if self._bucket < 1.0:
                wait = (1.0 - self._bucket) / self._rate
                await asyncio.sleep(wait)
                self._bucket = 0.0
            else:
                self._bucket -= 1.0

# ════════════════════════════════════════════════
#  TTL CACHE — async safe
# ════════════════════════════════════════════════

class TTLCache:
    def __init__(self, ttl: float = 300, maxsize: int = 2000):
        self._store: dict[str, tuple[Any, float]] = {}
        self._ttl   = ttl
        self._max   = maxsize
        self._lock  = asyncio.Lock()

    async def get(self, key: str) -> Optional[Any]:
        async with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            value, exp = entry
            if time.monotonic() > exp:
                del self._store[key]
                return None
            return value

    async def set(self, key: str, value: Any):
        async with self._lock:
            if len(self._store) >= self._max:
                now = time.monotonic()
                # First evict expired entries
                to_del = [k for k, (_, exp) in self._store.items() if exp <= now]
                if not to_del:
                    # No expired entries: evict oldest 10% by expiry time (LRU-ish)
                    items = sorted(self._store.items(), key=lambda x: x[1][1])
                    to_del = [k for k, _ in items[:max(1, self._max // 10)]]
                for k in to_del:
                    self._store.pop(k, None)
            self._store[key] = (value, time.monotonic() + self._ttl)

    async def exists(self, key: str) -> bool:
        return await self.get(key) is not None

    async def delete(self, key: str):
        async with self._lock:
            self._store.pop(key, None)

# ════════════════════════════════════════════════
#  V12 SPAM FILTER ENGINE
# ════════════════════════════════════════════════

class SpamFilter:
    """
    طبقات متعددة لمكافحة الـ spam:
    1. Signature deduplication (TTL)
    2. Mint cooldown system
    3. Spam burst detection
    4. Zero/micro value filter
    5. Router/internal hop detection
    6. Symbol pattern spam filter
    """

    def __init__(self):
        # Signature deduplication cache
        self._sig_cache = TTLCache(ttl=SIG_DEDUP_TTL, maxsize=50_000)

        # Mint cooldown: mint -> last_signal_ts
        self._mint_cooldown: dict[str, float] = {}
        self._cooldown_lock = asyncio.Lock()

        # Burst detection: mint -> deque of timestamps
        self._burst_tracker: dict[str, deque] = defaultdict(lambda: deque(maxlen=20))
        self._burst_lock = asyncio.Lock()

        # Stats
        self.stats = {
            "filtered_zero_sol":     0,
            "filtered_micro_trade":  0,
            "filtered_duplicate_sig":0,
            "filtered_router":       0,
            "filtered_spam_symbol":  0,
            "filtered_cooldown":     0,
            "filtered_burst":        0,
            "passed":                0,
        }
        self._stats_lock = asyncio.Lock()

    async def _inc(self, key: str):
        async with self._stats_lock:
            self.stats[key] = self.stats.get(key, 0) + 1

    async def check_signature(self, sig: str) -> bool:
        """True = يمر (جديد) | False = مكرر"""
        if not sig:
            return True
        if await self._sig_cache.exists(sig):
            await self._inc("filtered_duplicate_sig")
            logger.debug(f"[SpamFilter] dup sig: {sig[:16]}…")
            return False
        await self._sig_cache.set(sig, 1)
        return True

    async def check_sol_amount(self, sol_amount: float) -> bool:
        """True = يمر | False = يُرفض"""
        if sol_amount == 0.0:
            await self._inc("filtered_zero_sol")
            logger.debug(f"[SpamFilter] zero SOL swap")
            return False
        if sol_amount < MIN_SOL_AMOUNT:
            await self._inc("filtered_micro_trade")
            logger.debug(f"[SpamFilter] micro SOL: {sol_amount:.4f}")
            return False
        return True

    async def check_value_usd(self, value_usd: float) -> bool:
        if value_usd < MIN_TRADE_USD:
            await self._inc("filtered_micro_trade")
            logger.debug(f"[SpamFilter] micro USD: {value_usd:.2f}")
            return False
        return True

    def is_router_hop(self, accounts: list[str]) -> bool:
        """True = router/internal hop يجب تجاهله"""
        non_router = [a for a in accounts if a not in ROUTER_PROGRAMS]
        # accounts router programs = internal hop
        return len(non_router) == 0

    async def check_symbol_spam(self, symbol: str) -> bool:
        """True = يمر | False = spam symbol"""
        sym = symbol.upper().strip()
        if sym in SPAM_SYMBOL_PATTERNS:
            await self._inc("filtered_spam_symbol")
            logger.debug(f"[SpamFilter] spam symbol: {sym}")
            return False
        # PUMP
        if "PUMP" in sym and len(sym) <= 6:
            await self._inc("filtered_spam_symbol")
            logger.debug(f"[SpamFilter] pump-name spam: {sym}")
            return False
        return True

    async def check_mint_cooldown(self, mint: str) -> bool:
        """True = يمر | False = في cooldown"""
        now = time.time()
        async with self._cooldown_lock:
            last = self._mint_cooldown.get(mint, 0.0)
            if now - last < MINT_COOLDOWN:
                await self._inc("filtered_cooldown")
                logger.debug(f"[SpamFilter] cooldown: {mint[:8]}… ({now-last:.0f}s ago)")
                return False
            self._mint_cooldown[mint] = now
        return True

    async def check_burst(self, mint: str) -> bool:
        """True = يمر | False = burst spam"""
        now = time.time()
        async with self._burst_lock:
            q = self._burst_tracker[mint]
            # timestamps
            while q and now - q[0] > SPAM_BURST_WINDOW:
                q.popleft()
            if len(q) >= SPAM_BURST_LIMIT:
                await self._inc("filtered_burst")
                logger.debug(f"[SpamFilter] burst: {mint[:8]}… ({len(q)} in {SPAM_BURST_WINDOW}s)")
                return False
            q.append(now)
        return True

    async def full_check(
        self,
        mint: str,
        symbol: str,
        sol_amount: float,
        value_usd: float,
        sig: Optional[str] = None,
        accounts: Optional[list[str]] = None,
    ) -> tuple[bool, str]:
        """
        فحص شامل لجميع طبقات الـ spam.
        Returns: (passed: bool, reason: str)
        """
        # 1. Duplicate signature
        if sig and not await self.check_signature(sig):
            return False, f"dup_sig:{sig[:12]}"

        # 2. Zero / micro SOL
        if not await self.check_sol_amount(sol_amount):
            return False, f"sol_amount:{sol_amount:.4f}"

        # 3. Micro USD value
        if not await self.check_value_usd(value_usd):
            return False, f"value_usd:{value_usd:.2f}"

        # 4. Router / internal hop
        if accounts and self.is_router_hop(accounts):
            await self._inc("filtered_router")
            return False, "router_hop"

        # 5. Spam symbol
        if not await self.check_symbol_spam(symbol):
            return False, f"spam_sym:{symbol}"

        # 6. Mint cooldown
        if not await self.check_mint_cooldown(mint):
            return False, f"cooldown:{mint[:8]}"

        # 7. Burst detection
        if not await self.check_burst(mint):
            return False, f"burst:{mint[:8]}"

        await self._inc("passed")
        return True, ""

    async def get_stats(self) -> dict:
        async with self._stats_lock:
            return dict(self.stats)

# ════════════════════════════════════════════════
# V12 SCORING ENGINE (100 )
# ════════════════════════════════════════════════

@dataclass
class ScoreBreakdown:
    volume:        int = 0   # 20 pts
    liquidity:     int = 0   # 15 pts
    token_age:     int = 0   # 10 pts
    whale_activity:int = 0   # 15 pts
    smart_money:   int = 0   # 10 pts
    social:        int = 0   # 10 pts
    trend_velocity:int = 0   # 10 pts
    market_cap:    int = 0   # 5 pts
    holder_growth: int = 0   # 5 pts
    # ✅ FIX: Grok confidence bonus (0-10 bonus points on top of 100)
    grok_bonus:    int = 0   # bonus from Grok AI verification confidence
    grok_verdict:  str = ""  # Grok's verdict text for display

    @property
    def total(self) -> int:
        base = (
            self.volume + self.liquidity + self.token_age +
            self.whale_activity + self.smart_money + self.social +
            self.trend_velocity + self.market_cap + self.holder_growth
        )
        return min(100, base + self.grok_bonus)  # cap at 100

    @property
    def grade(self) -> str:
        t = self.total
        if t >= 85: return "💎 ELITE"
        if t >= 75: return "🔥 STRONG"
        if t >= 65: return "✅ GOOD"
        if t >= 60: return "🟡 OK"
        if t >= 40: return "🟠 FAIR"
        if t >= 25: return "🔴 WEAK"
        return "⛔ BLOCKED"

    def to_str(self) -> str:
        grok_line = f"├ AI Grok       : +{self.grok_bonus} pts ✅\n" if self.grok_bonus > 0 else ""
        return (
            f"📊 <b>Signal Score: {self.total}/100</b> — {self.grade}\n"
            f"├ Volume        : {self.volume}/20\n"
            f"├ Liquidity     : {self.liquidity}/15\n"
            f"├ Token Age     : {self.token_age}/10\n"
            f"├ Whale Activity: {self.whale_activity}/15\n"
            f"├ Smart Money   : {self.smart_money}/10\n"
            f"├ Social        : {self.social}/10\n"
            f"├ Trend Velocity: {self.trend_velocity}/10\n"
            f"├ Market Cap    : {self.market_cap}/5\n"
            f"{grok_line}"
            f"└ Holder Growth : {self.holder_growth}/5"
        )


def compute_score(
    value_usd:    float,
    liq:          float,
    age_hours:    Optional[float],
    volume_24h:   float,
    price_change: float,
    cluster:      Optional[dict],
    social_score: int,
    market_cap:   float = 0.0,
    holder_count: int = 0,
    boosts:       int = 0,
) -> ScoreBreakdown:
    s = ScoreBreakdown()

    # ── 1. Volume Score (20 pts) ─────────────────
    # 24h +
    vol_score = 0
    if volume_24h >= 500_000: vol_score += 10
    elif volume_24h >= 100_000: vol_score += 7
    elif volume_24h >= 50_000: vol_score += 5
    elif volume_24h >= 10_000: vol_score += 3
    elif volume_24h >= 1_000: vol_score += 1

    if value_usd >= 50_000: vol_score += 10
    elif value_usd >= 20_000: vol_score += 8
    elif value_usd >= 10_000: vol_score += 6
    elif value_usd >= 5_000: vol_score += 4
    elif value_usd >= 2_000: vol_score += 2
    elif value_usd >= 500: vol_score += 1
    s.volume = min(vol_score, 20)

    # ── 2. Liquidity Score (15 pts) ──────────────
    # : 5k-50k ( )
    liq_score = 0
    if liq > 0:
        if 10_000 <= liq <= 50_000:    liq_score = 15
        elif 5_000 <= liq < 10_000:    liq_score = 12
        elif 50_000 < liq <= 150_000:  liq_score = 11
        elif 150_000 < liq <= 500_000: liq_score = 9
        elif 500_000 < liq:            liq_score = 7
        elif 1_000 <= liq < 5_000:     liq_score = 6
        elif liq < 1_000:              liq_score = 2

        # bonus: value/liq ratio ( )
        if liq > 0 and value_usd > 0:
            ratio = value_usd / liq
            if ratio > 0.5: liq_score = min(liq_score + 3, 15)
            elif ratio > 0.2: liq_score = min(liq_score + 1, 15)
    s.liquidity = min(liq_score, 15)

    # ── 3. Token Age Score (10 pts) ──────────────
    # =
    age_score = 0
    if age_hours is not None:
        if age_hours <= 0.5:   age_score = 10   # أقل من 30 دقيقة = ultra fresh
        elif age_hours <= 2:   age_score = 8
        elif age_hours <= 6:   age_score = 6
        elif age_hours <= 24:  age_score = 4
        elif age_hours <= 72:  age_score = 2
        else:                  age_score = 1
    else:
        age_score = 3  # unknown age = neutral
    s.token_age = min(age_score, 10)

    # ── 4. Whale Activity Score (15 pts) ─────────
    whale_score = 0
    if value_usd >= 50_000:  whale_score = 15   # MEGA whale
    elif value_usd >= 20_000: whale_score = 12  # BIG whale
    elif value_usd >= 10_000: whale_score = 9
    elif value_usd >= 5_000:  whale_score = 7
    elif value_usd >= 2_000:  whale_score = 4
    elif value_usd >= 500:    whale_score = 2
    s.whale_activity = min(whale_score, 15)

    # ── 5. Smart Money Score (10 pts) ────────────
    sm_score = 0
    if cluster:
        wc = cluster.get("wallet_count", 0)
        cx = cluster.get("cross_mints", 0)
        strength = cluster.get("strength", 0)
        if wc >= 10:  sm_score += 5
        elif wc >= 5: sm_score += 3
        elif wc >= 3: sm_score += 2
        if cx >= 3:  sm_score += 3
        elif cx >= 1: sm_score += 1
        sm_score += min(strength // 3, 2)
    s.smart_money = min(sm_score, 10)

    # ── 6. Social Momentum Score (10 pts) ────────
    s.social = min(social_score, 10)

    # ── 7. Trend Velocity Score (10 pts) ─────────
    trend_score = 0
    if price_change >= 100:   trend_score = 10
    elif price_change >= 50:  trend_score = 8
    elif price_change >= 30:  trend_score = 6
    elif price_change >= 20:  trend_score = 5
    elif price_change >= 10:  trend_score = 3
    elif price_change >= 5:   trend_score = 2
    elif price_change >= 0:   trend_score = 1
    elif price_change < -30:  trend_score = 0
    elif price_change < -10:  trend_score = 1
    # DexScreener boosts
    if boosts >= 20: trend_score = min(trend_score + 3, 10)
    elif boosts >= 5: trend_score = min(trend_score + 1, 10)
    s.trend_velocity = min(trend_score, 10)

    # ── 8. Market Cap Score (5 pts) ──────────────
    mc_score = 0
    if market_cap > 0:
        if market_cap <= 50_000:    mc_score = 5   # micro cap = أعلى إمكانية
        elif market_cap <= 200_000: mc_score = 4
        elif market_cap <= 500_000: mc_score = 3
        elif market_cap <= 2_000_000: mc_score = 2
        else:                        mc_score = 1
    else:
        mc_score = 2  # unknown = neutral
    s.market_cap = min(mc_score, 5)

    # ── 9. Holder Growth Score (5 pts) ───────────
    # wallet_count holders
    h_score = 0
    if cluster and cluster.get("wallet_count", 0) >= 5:
        h_score = 3
    elif holder_count >= 100: h_score = 5
    elif holder_count >= 50:  h_score = 4
    elif holder_count >= 20:  h_score = 3
    elif holder_count >= 10:  h_score = 2
    elif holder_count >= 5:   h_score = 1
    s.holder_growth = min(h_score, 5)

    return s

# ════════════════════════════════════════════════
#  PUMP.FUN CUSTOM SCORING ENGINE
# ════════════════════════════════════════════════

def compute_pump_score(
    value_usd:      float,
    liq_usd:        float,         # vSolInBondingCurve × SOL price
    market_cap_usd: float,
    liq_sol:        float,         # vSolInBondingCurve (raw SOL)
    cluster:        Optional[dict],
    social_score:   int,
    boosts:         int = 0,
    # DexScreener ( )
    volume_24h:     float = 0.0,
    price_change:   float = 0.0,
    age_hours:      Optional[float] = None,
) -> ScoreBreakdown:
    """
    Scoring مخصص لـ Pump.fun يعتمد على بيانات الـ bonding curve
    بدلاً من DexScreener الذي لا يحتوي على بيانات التوكنات الجديدة.

    المحاور المُعدَّلة:
    - Volume (20):   value_usd الحالية كمؤشر رئيسي (لا volume_24h)
    - Liquidity (15): vSolInBondingCurve مباشرة — مؤشر أدق على الـ bonding curve
    - Token Age (10): neutral=5 لأن كل pump tokens جديدة، تُحسَّن إذا توفر age
    - Whale (15):    value_usd كما في compute_score
    - Smart Money (10): cluster إذا توفر
    - Social (10):   social_score + boosts
    - Trend (10):    graduation progress كمؤشر تريند
    - Market Cap (5): market_cap_usd
    - Holder (5):    cluster wallet_count
    """
    s = ScoreBreakdown()

    # ── 1. Volume Score (20 pts) — ─────────────
    vol_score = 0
    # volume_24h DexScreener
    if volume_24h >= 500_000: vol_score += 8
    elif volume_24h >= 100_000: vol_score += 6
    elif volume_24h >= 50_000: vol_score += 4
    elif volume_24h >= 10_000: vol_score += 2
    elif volume_24h >= 1_000: vol_score += 1

    # value_usd
    if value_usd >= 50_000: vol_score += 12
    elif value_usd >= 20_000: vol_score += 10
    elif value_usd >= 10_000: vol_score += 8
    elif value_usd >= 5_000:  vol_score += 6
    elif value_usd >= 2_000:  vol_score += 4
    elif value_usd >= 1_000:  vol_score += 3
    elif value_usd >= 500:    vol_score += 2
    elif value_usd >= 100:    vol_score += 1
    s.volume = min(vol_score, 20)

    # ── 2. Liquidity Score (15 pts) — bonding curve SOL ──────────────────────
    liq_score = 0
    if liq_sol > 0:
        # bonding curve 0 85 SOL
        if liq_sol >= 60:   liq_score = 15  # قريب من التخرج = نشاط عالٍ
        elif liq_sol >= 40: liq_score = 13
        elif liq_sol >= 20: liq_score = 11
        elif liq_sol >= 10: liq_score = 9
        elif liq_sol >= 5:  liq_score = 7
        elif liq_sol >= 2:  liq_score = 5
        elif liq_sol >= 1:  liq_score = 3
        else:               liq_score = 1
        # bonus: (value/liq)
        if liq_usd > 0 and value_usd > 0:
            ratio = value_usd / liq_usd
            if ratio > 0.3:   liq_score = min(liq_score + 2, 15)
            elif ratio > 0.1: liq_score = min(liq_score + 1, 15)
    elif liq_usd > 0:
        # fallback USD liq_sol
        if liq_usd >= 5_000: liq_score = 8
        elif liq_usd >= 1_000: liq_score = 5
        else: liq_score = 2
    s.liquidity = min(liq_score, 15)

    # ── 3. Token Age Score (10 pts) — pump tokens ─────────────────
    if age_hours is not None:
        if age_hours <= 0.5:   s.token_age = 10
        elif age_hours <= 2:   s.token_age = 8
        elif age_hours <= 6:   s.token_age = 6
        elif age_hours <= 24:  s.token_age = 4
        else:                  s.token_age = 2
    else:
        s.token_age = 5  # pump tokens جديدة بطبيعتها → neutral أعلى من compute_score

    # ── 4. Whale Activity Score (15 pts) ──────────────────────────────────────
    if value_usd >= 50_000:  s.whale_activity = 15
    elif value_usd >= 20_000: s.whale_activity = 12
    elif value_usd >= 10_000: s.whale_activity = 9
    elif value_usd >= 5_000:  s.whale_activity = 7
    elif value_usd >= 2_000:  s.whale_activity = 5
    elif value_usd >= 1_000:  s.whale_activity = 3
    elif value_usd >= 500:    s.whale_activity = 2
    s.whale_activity = min(s.whale_activity, 15)

    # ── 5. Smart Money Score (10 pts) ─────────────────────────────────────────
    sm_score = 0
    if cluster:
        wc = cluster.get("wallet_count", 0)
        cx = cluster.get("cross_mints", 0)
        strength = cluster.get("strength", 0)
        if wc >= 10:  sm_score += 5
        elif wc >= 5: sm_score += 3
        elif wc >= 3: sm_score += 2
        if cx >= 3:   sm_score += 3
        elif cx >= 1: sm_score += 1
        sm_score += min(strength // 3, 2)
    s.smart_money = min(sm_score, 10)

    # ── 6. Social Score (10 pts) ──────────────────────────────────────────────
    social_pts = social_score
    if boosts >= 20: social_pts = min(social_pts + 3, 10)
    elif boosts >= 5: social_pts = min(social_pts + 1, 10)
    s.social = min(social_pts, 10)

    # ── 7. Trend Velocity (10 pts) — graduation progress ──────────
    trend_score = 0
    # graduation progress: bonding curve 69k$ → Raydium
    graduation_target = 69_000.0
    if liq_usd > 0:
        grad_pct = min(liq_usd / graduation_target * 100, 100)
        if grad_pct >= 90:   trend_score = 10  # على وشك التخرج!
        elif grad_pct >= 70: trend_score = 8
        elif grad_pct >= 50: trend_score = 6
        elif grad_pct >= 30: trend_score = 4
        elif grad_pct >= 10: trend_score = 2
        else:                trend_score = 1
    # price_change DexScreener
    if price_change >= 50:  trend_score = min(trend_score + 3, 10)
    elif price_change >= 20: trend_score = min(trend_score + 2, 10)
    elif price_change >= 10: trend_score = min(trend_score + 1, 10)
    s.trend_velocity = min(trend_score, 10)

    # ── 8. Market Cap Score (5 pts) ───────────────────────────────────────────
    if market_cap_usd > 0:
        if market_cap_usd <= 50_000:     s.market_cap = 5
        elif market_cap_usd <= 200_000:  s.market_cap = 4
        elif market_cap_usd <= 500_000:  s.market_cap = 3
        elif market_cap_usd <= 2_000_000: s.market_cap = 2
        else:                             s.market_cap = 1
    else:
        s.market_cap = 3  # pump tokens عادةً micro cap → neutral مرتفع

    # ── 9. Holder Growth Score (5 pts) — wallet cluster ─────────
    if cluster:
        wc = cluster.get("wallet_count", 0)
        if wc >= 10:  s.holder_growth = 5
        elif wc >= 7: s.holder_growth = 4
        elif wc >= 5: s.holder_growth = 3
        elif wc >= 3: s.holder_growth = 2
        else:         s.holder_growth = 1
    else:
        s.holder_growth = 2  # لا cluster = neutral (pump tokens عادةً لها holders)

    return s

# ════════════════════════════════════════════════
#  HTTP CLIENT POOL
# ════════════════════════════════════════════════

class HttpPool:
    def __init__(self):
        self._session: Optional[aiohttp.ClientSession] = None
        self._limiters: dict[str, RateLimiter] = {
            k: RateLimiter(v) for k, v in RATE_LIMITS.items()
        }

    async def start(self):
        connector = aiohttp.TCPConnector(
            limit=100,
            ttl_dns_cache=300,
            keepalive_timeout=30,
            enable_cleanup_closed=True,
        )
        timeout = aiohttp.ClientTimeout(total=10, connect=5)
        self._session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers={"User-Agent": "EliteSniper/12"},
        )
        logger.info("[HTTP] ✅ Session pool started")

    async def close(self):
        if self._session:
            await self._session.close()

    async def get(self, url: str, limiter_key: str = "", **kwargs) -> Optional[dict]:
        if limiter_key and limiter_key in self._limiters:
            await self._limiters[limiter_key].acquire()
        try:
            async with self._session.get(url, **kwargs) as r:
                if r.status == 200:
                    return await r.json(content_type=None)
                else:
                    logger.debug(f"[HTTP] GET {url[:60]} → status {r.status}")
                    return None
        except asyncio.TimeoutError:
            logger.debug(f"[HTTP] Timeout: {url[:60]}")
        except Exception as e:
            logger.debug(f"[HTTP] GET {url[:60]}: {e}")
        return None

    async def post(self, url: str, limiter_key: str = "", **kwargs) -> Optional[dict]:
        if limiter_key and limiter_key in self._limiters:
            await self._limiters[limiter_key].acquire()
        try:
            async with self._session.post(url, **kwargs) as r:
                if r.status == 200:
                    return await r.json(content_type=None)
                else:
                    logger.debug(f"[HTTP] POST {url[:60]} → status {r.status}")
                    return None
        except asyncio.TimeoutError:
            logger.debug(f"[HTTP] Timeout POST: {url[:60]}")
        except Exception as e:
            logger.debug(f"[HTTP] POST {url[:60]}: {e}")
        return None

# ════════════════════════════════════════════════
# AI AGENT —
# :
# 1.
# 2.
# 3.
# ════════════════════════════════════════════════

_ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
_ANTHROPIC_HDR = lambda: {
    "Content-Type": "application/json",
    "x-api-key": ANTHROPIC_API_KEY,
    "anthropic-version": "2023-06-01",
}

async def _ai_call(prompt_system: str, prompt_user: str, http: HttpPool,
                   max_tokens: int = 400) -> Optional[str]:
    """استدعاء Claude API — يُعيد النص أو None عند الفشل."""
    if not ANTHROPIC_API_KEY:
        return None
    payload = {
        "model": "claude-sonnet-4-20250514",
        "max_tokens": max_tokens,
        "system": prompt_system,
        "messages": [{"role": "user", "content": prompt_user}],
    }
    try:
        resp = await http.post(_ANTHROPIC_URL, headers=_ANTHROPIC_HDR(), json=payload)
        if resp:
            blocks = resp.get("content", [])
            return "".join(b.get("text", "") for b in blocks if b.get("type") == "text").strip()
    except Exception as e:
        logger.debug(f"[AI-Agent] _ai_call error: {e}")
    return None


async def ai_verify_signal(signal: dict, http: HttpPool) -> tuple[bool, str]:
    """
    يتحقق من تناسق بيانات الإشارة قبل إرسالها.
    يُعيد (valid: bool, verdict: str).
    """
    sys_prompt = (
        "أنت وكيل تحقق من إشارات تداول العملات الرقمية على Solana. "
        "مهمتك: فحص البيانات وتحديد إن كانت منطقية ومتسقة.\n\n"
        "تحقق من:\n"
        "- هل vol_5min <= vol_24h؟ (إذا vol_5min > vol_24h فهذا خطأ)\n"
        "- هل market_cap منطقي مقارنة بالسعر والـ supply؟\n"
        "- هل السيولة = 0$ بينما vol_24h عالي؟ (مشبوه)\n"
        "- هل 5min_pc < -30%؟ (العملة في dump)\n"
        "- هل عمر التوكن < 10 دقائق مع vol_24h عالي جداً؟ (مزيّف)\n\n"
        "أجب بـ JSON فقط بدون أي نص إضافي:\n"
        '{"valid": true, "confidence": 85, "issues": [], "verdict": "البيانات منطقية"}'
    )
    user_prompt = f"راجع هذه الإشارة:\n{json.dumps(signal, ensure_ascii=False, indent=2)}"

    raw = await _ai_call(sys_prompt, user_prompt, http, max_tokens=300)
    if not raw:
        return True, "AI غير متاح — تم الإرسال"

    try:
        raw = raw.replace("```json", "").replace("```", "").strip()
        result = json.loads(raw)
        valid   = bool(result.get("valid", True))
        verdict = result.get("verdict", "")
        issues  = result.get("issues", [])
        conf    = result.get("confidence", 100)
        if issues:
            logger.warning(f"[AI-Agent] ⚠️ Signal issues: {issues}")
        logger.info(f"[AI-Agent] {'✅' if valid else '❌'} valid={valid} conf={conf}% | {verdict}")
        return valid, verdict
    except Exception:
        return True, "فشل تحليل رد AI"


async def ai_analyze_whale_wallet(
    wallet: str, symbol: str, value_usd: float,
    mint: str, http: HttpPool
) -> str:
    """
    يحلل محفظة حوت ويُعيد ملاحظة مختصرة للمتداول.
    يُستدعى فقط عند اكتشاف صفقة حوت >= WHALE_ENTRY_MIN.
    """
    sys_prompt = (
        "أنت محلل محافظ ذكي لعملات Solana. "
        "بُعطيت بيانات صفقة حوت. "
        "لخّص في سطر واحد بالعربية: هل هذه صفقة شراء كبيرة موثوقة؟ "
        "وما الذي يجب على المتداول مراقبته؟ "
        "أجب في 15 كلمة كحد أقصى."
    )
    user_prompt = (
        f"حوت اشترى {value_usd:,.0f}$ من {symbol} "
        f"(mint: {mint[:8]}...) "
        f"من محفظة {wallet[:8]}..."
    )
    result = await _ai_call(sys_prompt, user_prompt, http, max_tokens=80)
    return result or ""


async def _ai_whale_notify(
    wallet: str, symbol: str, value_usd: float,
    mint: str, http: HttpPool, tg: "TelegramClient"
):
    """مهمة خلفية: تحلل محفظة الحوت وتُرسل ملاحظة للأدمن."""
    note = await ai_analyze_whale_wallet(wallet, symbol, value_usd, mint, http)
    if note:
        logger.info(f"[AI-Agent] 🐋 Wallet note for {symbol}: {note}")
        await tg.send_admin(
            f"🤖 <b>AI — تحليل محفظة حوت:</b>\n"
            f"💰 {symbol} | <code>{wallet[:16]}...</code>\n"
            f"💡 {note}"
        )


async def ai_watchdog_task(
    state: "BotState", db: "Database",
    http: HttpPool, tg: "TelegramClient"
):
    """
    وكيل مراقبة دوري — يعمل كل 10 دقائق.
    يراقب: الإشارات المُرسلة، الأخطاء، حالة الاتصالات، الحيتان.
    """
    logger.info("[AI-WD] 🤖 AI Watchdog started")
    await asyncio.sleep(120)   # انتظر دقيقتين قبل أول تقرير

    while True:
        try:
            # ── ─────────────────────────────────────
            wd = state.watchdog_stats if hasattr(state, "watchdog_stats") else {}
            signals_sent   = wd.get("signals_sent", 0)
            errors_count   = wd.get("errors", 0)
            whale_count    = len(state.whale_data)

            # 20 DB
            recent_signals = []
            try:
                async with db._lock:
                    async with db._db.execute(
                        "SELECT platform,symbol,value_usd,score,ts FROM signals "
                        "ORDER BY ts DESC LIMIT 20"
                    ) as cur:
                        recent_signals = await cur.fetchall()
            except Exception:
                pass

            sys_prompt = (
                "أنت وكيل مراقبة ذكي لبوت تداول على Solana. "
                "مهمتك: تحليل حالة النظام والإشارات الأخيرة وإعطاء تقرير مختصر. "
                "ابحث عن: أنماط غير طبيعية، إشارات ضعيفة Score<30، منصات تعطي نتائج سيئة، "
                "ارتفاع الأخطاء، غياب الإشارات لفترة طويلة. "
                "أجب بتقرير مختصر بالعربية في 3-5 أسطر، مع ✅ أو ⚠️ أو ❌ في البداية."
            )

            signals_summary = [
                {"platform": r[0], "symbol": r[1], "value": r[2], "score": r[3]}
                for r in recent_signals
            ]
            user_prompt = (
                f"حالة النظام:\n"
                f"- إشارات مُرسلة: {signals_sent}\n"
                f"- أخطاء: {errors_count}\n"
                f"- حيتان نشطة: {whale_count}\n"
                f"- آخر إشارات: {json.dumps(signals_summary, ensure_ascii=False)}"
            )

            report = await _ai_call(sys_prompt, user_prompt, http, max_tokens=300)
            if report:
                logger.info(f"[AI-WD] 📊 Report:\n{report}")
                #
                if "⚠️" in report or "❌" in report:
                    await tg.send_admin(f"🤖 <b>AI Watchdog Report:</b>\n{report}")

        except asyncio.CancelledError:
            logger.info("[AI-WD] Cancelled")
            break
        except Exception as e:
            logger.warning(f"[AI-WD] Error: {e}")

        await asyncio.sleep(600)   # كل 10 دقائق


# ════════════════════════════════════════════════
#  DATABASE
# ════════════════════════════════════════════════

class Database:
    def __init__(self, path: str = DB_PATH):
        self._path = path
        self._db: Optional[aiosqlite.Connection] = None
        self._lock = asyncio.Lock()

    async def start(self):
        self._db = await aiosqlite.connect(self._path)
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.executescript("""
            CREATE TABLE IF NOT EXISTS signals (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                ts        INTEGER,
                platform  TEXT,
                mint      TEXT,
                symbol    TEXT,
                name      TEXT,
                value_usd REAL,
                liq_usd   REAL,
                price     REAL,
                risk      INTEGER,
                celeb     TEXT,
                score     INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS price_history (
                id    INTEGER PRIMARY KEY AUTOINCREMENT,
                ts    INTEGER,
                mint  TEXT,
                price REAL,
                liq   REAL
            );
            CREATE TABLE IF NOT EXISTS wallet_clusters (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                ts      INTEGER,
                mint    TEXT,
                wallets TEXT,
                count   INTEGER
            );
            CREATE TABLE IF NOT EXISTS smart_wallets (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                wallet     TEXT UNIQUE,
                first_seen INTEGER,
                last_seen  INTEGER,
                wins       INTEGER DEFAULT 0,
                total_gain REAL    DEFAULT 0,
                best_mult  REAL    DEFAULT 0,
                tags       TEXT    DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS wallet_entries (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                ts         INTEGER,
                wallet     TEXT,
                mint       TEXT,
                symbol     TEXT,
                entry_price REAL,
                entry_value REAL
            );
            CREATE INDEX IF NOT EXISTS idx_signals_mint    ON signals(mint);
            CREATE INDEX IF NOT EXISTS idx_signals_ts      ON signals(ts);
            CREATE INDEX IF NOT EXISTS idx_ph_mint         ON price_history(mint);
            CREATE INDEX IF NOT EXISTS idx_sw_wallet       ON smart_wallets(wallet);
            CREATE INDEX IF NOT EXISTS idx_we_wallet       ON wallet_entries(wallet);
            CREATE INDEX IF NOT EXISTS idx_we_mint         ON wallet_entries(mint);
        """)
        await self._db.commit()
        logger.info("[DB] ✅ Database initialized (WAL mode)")

    async def close(self):
        if self._db:
            await self._db.close()

    async def save_signal(self, platform, mint, symbol, name, value_usd, liq_usd, price, risk, celeb, score=0):
        async with self._lock:
            await self._db.execute(
                "INSERT INTO signals (ts,platform,mint,symbol,name,value_usd,liq_usd,price,risk,celeb,score) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (int(time.time()), platform, mint, symbol, name, value_usd, liq_usd, price, risk, celeb or "", score)
            )
            await self._db.commit()

    async def save_price(self, mint, price, liq):
        async with self._lock:
            await self._db.execute(
                "INSERT INTO price_history (ts,mint,price,liq) VALUES (?,?,?,?)",
                (int(time.time()), mint, price, liq)
            )
            await self._db.commit()

    async def save_cluster(self, mint, cluster):
        async with self._lock:
            await self._db.execute(
                "INSERT INTO wallet_clusters (ts,mint,wallets,count) VALUES (?,?,?,?)",
                (int(time.time()), mint, json.dumps(cluster["wallets"]), cluster["wallet_count"])
            )
            await self._db.commit()

    async def get_history(self, mint: str) -> dict:
        try:
            async with self._lock:
                async with self._db.execute(
                    "SELECT COUNT(*), MAX(value_usd), AVG(value_usd) FROM signals WHERE mint=?", (mint,)
                ) as cur:
                    row = await cur.fetchone()
                count   = row[0] or 0
                max_val = row[1] or 0
                avg_val = row[2] or 0
                async with self._db.execute(
                    "SELECT price, liq FROM price_history WHERE mint=? ORDER BY ts DESC LIMIT 1", (mint,)
                ) as cur:
                    ph = await cur.fetchone()
                return {
                    "prev_signals": count, "max_value": max_val,
                    "avg_value": avg_val,
                    "last_price": ph[0] if ph else 0, "last_liq": ph[1] if ph else 0,
                }
        except Exception as e:
            logger.debug(f"[DB] get_history: {e}")
            return {"prev_signals": 0, "max_value": 0, "avg_value": 0, "last_price": 0, "last_liq": 0}

    async def top_tokens(self, limit: int = 5) -> list[dict]:
        try:
            async with self._lock:
                async with self._db.execute("""
                    SELECT symbol, mint, COUNT(*) as cnt, MAX(value_usd), AVG(value_usd), MAX(score)
                    FROM signals WHERE ts > ?
                    GROUP BY mint ORDER BY cnt DESC LIMIT ?
                """, (int(time.time()) - 86400, limit)) as cur:
                    rows = await cur.fetchall()
            return [{"symbol": r[0], "mint": r[1], "count": r[2],
                     "max_val": r[3], "avg_val": r[4], "max_score": r[5]} for r in rows]
        except Exception as e:
            logger.debug(f"[DB] top_tokens: {e}")
            return []

    # ── Smart Wallet methods ──────────────────────────────────────────────────

    async def save_wallet_entry(self, wallet: str, mint: str, symbol: str,
                                 entry_price: float, entry_value: float):
        """Record wallet buying a token (for smart wallet detection later)."""
        try:
            async with self._lock:
                await self._db.execute(
                    "INSERT OR IGNORE INTO wallet_entries "
                    "(ts, wallet, mint, symbol, entry_price, entry_value) VALUES (?,?,?,?,?,?)",
                    (int(time.time()), wallet, mint, symbol, entry_price, entry_value)
                )
                await self._db.commit()
        except Exception as e:
            logger.debug(f"[DB] save_wallet_entry: {e}")

    async def promote_smart_wallet(self, wallet: str, multiplier: float, symbol: str):
        """Mark wallet as smart money after it achieved multiplier gain."""
        try:
            async with self._lock:
                now = int(time.time())
                await self._db.execute("""
                    INSERT INTO smart_wallets (wallet, first_seen, last_seen, wins, total_gain, best_mult)
                    VALUES (?, ?, ?, 1, ?, ?)
                    ON CONFLICT(wallet) DO UPDATE SET
                        last_seen  = excluded.last_seen,
                        wins       = wins + 1,
                        total_gain = total_gain + excluded.total_gain,
                        best_mult  = MAX(best_mult, excluded.best_mult)
                """, (wallet, now, now, multiplier, multiplier))
                await self._db.commit()
            logger.info(f"[SmartWallet] 🧠 {wallet[:12]}… promoted | {multiplier:.1f}x on {symbol}")
        except Exception as e:
            logger.debug(f"[DB] promote_smart_wallet: {e}")

    async def is_smart_wallet(self, wallet: str) -> Optional[dict]:
        """Return smart wallet info if wallet is known smart money, else None."""
        try:
            async with self._lock:
                async with self._db.execute(
                    "SELECT wins, best_mult, total_gain FROM smart_wallets WHERE wallet=?",
                    (wallet,)
                ) as cur:
                    row = await cur.fetchone()
            if row:
                return {"wins": row[0], "best_mult": row[1], "total_gain": row[2]}
        except Exception as e:
            logger.debug(f"[DB] is_smart_wallet: {e}")
        return None

    async def get_smart_wallets(self, limit: int = 50) -> list[str]:
        """Return list of known smart wallet addresses."""
        try:
            async with self._lock:
                async with self._db.execute(
                    "SELECT wallet FROM smart_wallets ORDER BY best_mult DESC LIMIT ?",
                    (limit,)
                ) as cur:
                    rows = await cur.fetchall()
            return [r[0] for r in rows]
        except Exception as e:
            logger.debug(f"[DB] get_smart_wallets: {e}")
            return []

# ════════════════════════════════════════════════
#  GLOBAL STATE
# ════════════════════════════════════════════════

class BotState:
    def __init__(self):
        self.sol_price: float = 85.0
        self._sol_lock = asyncio.Lock()
        self.subs: set[int] = set()

        # Legacy seen cooldown (replaced by SpamFilter, kept for compat)
        self._seen: dict[str, float] = {}
        self._seen_lock = asyncio.Lock()

        self.last_uid: int = 0
        self.whale_data: dict[str, dict] = {}
        self._whale_lock = asyncio.Lock()

        self.wallet_activity: dict[str, list] = defaultdict(list)
        self.mint_wallets: dict[str, dict] = {}
        self._wallet_lock = asyncio.Lock()

        self.birdeye_seen: set[str] = set()
        self._birdeye_lock = asyncio.Lock()

        self.ws_pump   = WSConnectionState("pump")
        self.ws_helius = WSConnectionState("helius")

        self.watchdog: dict = {
            "pump_connected":    False,
            "helius_connected":  False,
            "sol_ok":            False,
            "telegram_ok":       False,
            "helius_rpc_ok":     False,
            "dexscreener_ok":    False,
            "birdeye_ok":        False,
            "errors":            deque(maxlen=30),
            "signals_sent":      0,
            "signals_rejected":  0,   # V12: rejected by score
            "filtered_value":    0,
            "filtered_liq":      0,
            "filtered_cooldown": 0,
            "filtered_stable":   0,
            # ── Pump feed health metrics ──────────────────
            "pump_health_score":      100,    # 0-100
            "pump_msgs_per_min":      0.0,
            "pump_last_msg_ago":      0.0,    # ثواني
            "pump_avg_latency_ms":    None,
            "pump_total_frames":      0,
            "pump_frame_bytes_kb":    0.0,
            "pump_disconnect_reason": "",     # آخر سبب disconnect
            # ─────────────────────────────────────────────
            "start_time":        time.time(),
        }
        self._wd_lock = asyncio.Lock()

        self.whale_min      = WHALE_ENTRY_MIN     # حوت: صفقة >= WHALE_ENTRY_MIN$
        self.liq_max        = LIQ_MAX             # سيولة قصوى 300k$
        self.min_score      = MIN_SIGNAL_SCORE    # معطّل (=1) — الفلترة بالمعايير الحقيقية
        self.pump_min_score = PUMP_MIN_SCORE      # معطّل (=1)

    async def get_sol(self) -> float:
        async with self._sol_lock:
            return self.sol_price

    async def set_sol(self, price: float):
        async with self._sol_lock:
            self.sol_price = price

    async def wd_set(self, key: str, val):
        async with self._wd_lock:
            self.watchdog[key] = val

    async def wd_get(self, key: str):
        async with self._wd_lock:
            return self.watchdog.get(key)

    async def wd_inc(self, key: str):
        async with self._wd_lock:
            self.watchdog[key] = self.watchdog.get(key, 0) + 1

    async def wd_error(self, msg: str):
        async with self._wd_lock:
            self.watchdog["errors"].append(f"{time.strftime('%H:%M:%S')} {msg}")
        logger.error(f"[WD] {msg}")

    async def allow_signal(self, mint: str) -> bool:
        """Legacy cooldown — SpamFilter is primary."""
        now = time.time()
        rejected = False
        async with self._seen_lock:
            if now - self._seen.get(mint, 0) < SEEN_COOLDOWN:
                rejected = True
            else:
                self._seen[mint] = now
        if rejected:
            await self.wd_inc("filtered_cooldown")
            return False
        return True

    async def record_wallet_activity(self, wallet: str, mint: str):
        now = time.time()
        async with self._wallet_lock:
            self.wallet_activity[wallet].append({"mint": mint, "ts": now})
            self.wallet_activity[wallet] = [
                x for x in self.wallet_activity[wallet] if now - x["ts"] < 300
            ]
            if mint not in self.mint_wallets:
                self.mint_wallets[mint] = {}
            self.mint_wallets[mint][wallet] = now
            self.mint_wallets[mint] = {
                w: t for w, t in self.mint_wallets[mint].items()
                if now - t < 60
            }

    async def detect_cluster(self, mint: str) -> Optional[dict]:
        now = time.time()
        async with self._wallet_lock:
            wallets = {
                w: t for w, t in self.mint_wallets.get(mint, {}).items()
                if now - t < 60
            }
            if len(wallets) < 3:
                return None
            cross_mints = set()
            for wallet in wallets:
                for activity in self.wallet_activity.get(wallet, []):
                    if activity["mint"] != mint and now - activity["ts"] < 300:
                        cross_mints.add(activity["mint"])
        return {
            "wallet_count": len(wallets),
            "wallets":      list(wallets.keys())[:5],
            "cross_mints":  len(cross_mints),
            "strength":     min(len(wallets) * 2 + len(cross_mints), 10),
        }

# ════════════════════════════════════════════════
#  QUEUES
# ════════════════════════════════════════════════

class Queues:
    def __init__(self):
        # ── Existing queues (Helius + Birdeye + legacy) ──────────────────────
        self.signals: asyncio.Queue    = asyncio.Queue(maxsize=500)
        self.telegram: asyncio.Queue   = asyncio.Queue(maxsize=1000)
        self.http_tasks: asyncio.Queue = asyncio.Queue(maxsize=200)

        # ── Pump async pipeline (3 stages) ───────────────────────────────────
        # Stage 1: WebSocket → raw frames (put_nowait, never blocks WS loop)
        self.pump_raw: asyncio.Queue     = asyncio.Queue(maxsize=PUMP_RAW_QUEUE_SIZE)
        # Stage 2: parsed + spam-filtered events ready for scoring
        self.pump_events: asyncio.Queue  = asyncio.Queue(maxsize=PUMP_EVT_QUEUE_SIZE)
        # Stage 3: scored signals → Telegram dispatcher
        self.pump_signals: asyncio.Queue = asyncio.Queue(maxsize=PUMP_SIG_QUEUE_SIZE)

# ════════════════════════════════════════════════
#  TELEGRAM CLIENT
# ════════════════════════════════════════════════

class TelegramClient:
    def __init__(self, token: str, http: HttpPool, state: BotState, queues: Queues):
        self._token  = token
        self._http   = http
        self._state  = state
        self._queues = queues
        self._base   = f"https://api.telegram.org/bot{token}"

    async def send(self, chat_id: int, text: str, kb=None) -> bool:
        data: dict = {
            "chat_id": chat_id, "text": text,
            "parse_mode": "HTML", "disable_web_page_preview": True
        }
        if kb:
            data["reply_markup"] = kb
        r = await self._http.post(f"{self._base}/sendMessage", "telegram", json=data)
        ok = r is not None
        await self._state.wd_set("telegram_ok", ok)
        return ok

    async def broadcast(self, text: str, kb=None):
        targets = self._state.subs | {ADMIN_ID}
        for uid in targets:
            await self._queues.telegram.put(("send", uid, text, kb))
            await asyncio.sleep(0.04)

    async def answer_cb(self, cid: str):
        await self._http.post(
            f"{self._base}/answerCallbackQuery", "telegram",
            json={"callback_query_id": cid}
        )

    async def get_updates(self, offset: int) -> list:
        r = await self._http.get(
            f"{self._base}/getUpdates", "telegram",
            params={"offset": offset, "timeout": 20},
            timeout=aiohttp.ClientTimeout(total=25),
        )
        return (r or {}).get("result", [])

    async def worker(self):
        while True:
            try:
                item = await self._queues.telegram.get()
                kind = item[0]
                if kind == "send":
                    _, chat_id, text, kb = item
                    await self.send(chat_id, text, kb)
                self._queues.telegram.task_done()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[TG Worker] {e}")

# ════════════════════════════════════════════════
#  SOL PRICE
# ════════════════════════════════════════════════

async def update_sol_loop(http: HttpPool, state: BotState):
    sources = [
        ("Binance",   "https://api.binance.com/api/v3/ticker/price?symbol=SOLUSDT",
         lambda r: float(r["price"])),
        ("OKX",       "https://www.okx.com/api/v5/market/ticker?instId=SOL-USDT",
         lambda r: float(r["data"][0]["last"])),
        ("CoinGecko", "https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd",
         lambda r: float(r["solana"]["usd"])),
    ]
    while True:
        for name, url, parser in sources:
            try:
                r = await http.get(url)
                if r:
                    price = parser(r)
                    if price > 10:
                        await state.set_sol(price)
                        await state.wd_set("sol_ok", True)
                        logger.info(f"[SOL] {name}: {price:.2f}$")
                        break
            except Exception:
                pass
        else:
            await state.wd_error("SOL price: all sources failed")
        await asyncio.sleep(SOL_CACHE_TTL)

# ════════════════════════════════════════════════
#  GROK AI
# ════════════════════════════════════════════════

async def grok_check(symbol: str, name: str, http: HttpPool) -> Optional[str]:
    """
    Check if token is related to a celebrity, viral trend, or breaking news.
    Returns celebrity/trend name or None.
    """
    if not GROK_API_KEY:
        return None
    try:
        current_month = __import__('datetime').datetime.now().strftime("%B %Y")
        r = await http.post(
            "https://api.x.ai/v1/chat/completions", "grok",
            headers={"Authorization": f"Bearer {GROK_API_KEY}"},
            json={
                "model": "grok-2-1212",
                "messages": [{"role": "user", "content":
                    f'Token name="{name}" symbol="{symbol}". '
                    f'Check if this is related to: (1) any celebrity, politician, athlete, '
                    f'(2) viral meme or trend in {current_month}, '
                    f'(3) breaking news event, (4) famous brand or character. '
                    f'Be aggressive — TRUMP, PEPE, DOGE, ELON, etc. count. '
                    f'JSON only, no extra text: '
                    f'{{"celeb": "name or null", "viral_score": 0-10, "reason": "brief reason or null"}}'}],
                "temperature": 0.1, "max_tokens": 100,
            },
        )
        if r:
            raw = r["choices"][0]["message"]["content"].strip()
            raw = raw.replace("```json", "").replace("```", "").strip()
            parsed = json.loads(raw)
            val          = parsed.get("celeb")
            viral_score  = int(parsed.get("viral_score", 0) or 0)
            reason       = parsed.get("reason", "")
            if val and val.lower() not in ("null", "none", ""):
                if reason:
                    logger.info(f"[Grok] 🌟 {symbol} → celeb={val} viral={viral_score}/10 | {reason}")
                return val
            if viral_score >= 7 and reason:
                # High viral score even without named celeb
                logger.info(f"[Grok] 🔥 {symbol} viral_score={viral_score}/10 | {reason}")
                return reason[:40]
    except Exception:
        pass
    return None

# ════════════════════════════════════════════════
#  TOKEN INFO — TTL cache
# ════════════════════════════════════════════════

token_cache = TTLCache(ttl=TOKEN_CACHE_TTL, maxsize=2000)

async def get_token_info(mint: str, http: HttpPool, state: BotState) -> dict:
    cached = await token_cache.get(mint)
    if cached:
        return cached

    info: dict = {
        "symbol": mint[:6].upper(), "name": "Unknown",
        "liquidity": 0.0, "price": 0.0, "age_hours": None,
        "volume_24h": 0.0, "volume_m5": 0.0, "volume_h1": 0.0,
        "price_change_24h": 0.0, "price_change_m5": 0.0, "price_change_h1": 0.0,
        "tg_members": 0, "twitter": "", "website": "",
        "market_cap": 0.0,
    }

    r = await http.get(
        f"https://api.dexscreener.com/latest/dex/tokens/{mint}", "dexscreener",
    )
    if r:
        pairs = r.get("pairs") or []
        if pairs:
            pairs.sort(
                key=lambda p: float((p.get("liquidity") or {}).get("usd", 0)),
                reverse=True,
            )
            p    = pairs[0]
            base = p.get("baseToken", {})
            info["symbol"]            = base.get("symbol", info["symbol"])
            info["name"]              = base.get("name",   info["name"])
            info["liquidity"]         = float((p.get("liquidity") or {}).get("usd", 0))
            info["price"]             = float(p.get("priceUsd") or 0)
            info["volume_24h"]        = float((p.get("volume") or {}).get("h24", 0))
            info["volume_m5"]         = float((p.get("volume") or {}).get("m5",  0))   # ← حجم 5 دقائق الفعلي
            info["volume_h1"]         = float((p.get("volume") or {}).get("h1",  0))   # ← حجم ساعة
            info["price_change_24h"]  = float((p.get("priceChange") or {}).get("h24", 0))
            info["price_change_m5"]   = float((p.get("priceChange") or {}).get("m5",  0))   # ← تغيير السعر 5 دقائق
            info["price_change_h1"]   = float((p.get("priceChange") or {}).get("h1",  0))   # ← تغيير السعر ساعة
            info["market_cap"]        = float(p.get("marketCap") or 0)
            created = p.get("pairCreatedAt")
            if created:
                info["age_hours"] = round((time.time() * 1000 - created) / 3_600_000, 1)
            info_d = p.get("info", {})
            for s in info_d.get("socials", []):
                if s.get("type") == "twitter":
                    info["twitter"] = s.get("url", "")
            info["website"] = (info_d.get("websites") or [{}])[0].get("url", "") if info_d.get("websites") else ""
        await state.wd_set("dexscreener_ok", True)

    if BIRDEYE_API:
        r = await http.get(
            f"https://public-api.birdeye.so/defi/token_overview?address={mint}",
            "birdeye",
            headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
        )
        if r:
            d = r.get("data", {}) or {}
            if d:
                if info["liquidity"] == 0: info["liquidity"] = float(d.get("liquidity", 0) or 0)
                if info["price"] == 0:     info["price"]     = float(d.get("price", 0) or 0)
                if info["symbol"] == mint[:6].upper(): info["symbol"] = d.get("symbol", info["symbol"])
                if info["name"] == "Unknown":          info["name"]   = d.get("name", info["name"])
                if info["volume_24h"] == 0:            info["volume_24h"] = float(d.get("v24hUSD", 0) or 0)
                if info["market_cap"] == 0:            info["market_cap"] = float(d.get("mc", 0) or 0)
            await state.wd_set("birdeye_ok", True)

    await token_cache.set(mint, info)
    return info

# ════════════════════════════════════════════════
#  SOCIAL TRACKING
# ════════════════════════════════════════════════

async def get_dex_boosts(mint: str, http: HttpPool) -> int:
    r = await http.get("https://api.dexscreener.com/token-boosts/top/v1", "dexscreener")
    if r:
        for item in (r if isinstance(r, list) else []):
            if item.get("tokenAddress", "") == mint:
                return int(item.get("amount", 0))
    return 0

async def get_social_score(mint: str, info: dict, http: HttpPool) -> tuple[int, list[str], int]:
    """Returns (score 0-10, notes, boosts)"""
    score = 0
    notes = []

    boosts = await get_dex_boosts(mint, http)
    if boosts > 0:
        score += min(boosts // 5, 3)
        notes.append(f"🚀 {boosts} DexScreener boosts")
    if info.get("twitter"):
        score += 2
        notes.append(f"🐦 Twitter")
    if info.get("website"):
        score += 1
        notes.append("🌐 Website")
    pc = info.get("price_change_24h", 0)
    if pc > 20:
        score += 2
        notes.append(f"📈 +{pc:.1f}%")
    elif pc > 5:
        score += 1
        notes.append(f"📈 +{pc:.1f}%")
    elif pc < -20:
        score -= 1
        notes.append(f"📉 {pc:.1f}%")

    return max(0, min(score, 10)), notes, boosts

# ════════════════════════════════════════════════
#  HELIUS RPC
# ════════════════════════════════════════════════

def get_helius_url() -> str:
    if not HELIUS_API:
        return ""
    if HELIUS_API.startswith("http"):
        return HELIUS_API
    return f"https://mainnet.helius-rpc.com/?api-key={HELIUS_API}"

async def get_tx(sig: str, http: HttpPool, state: BotState) -> Optional[dict]:
    url = get_helius_url()
    if not url:
        return None
    r = await http.post(url, "helius_rpc", json={
        "jsonrpc": "2.0", "id": 1,
        "method":  "getTransaction",
        "params":  [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}],
    })
    if r:
        await state.wd_set("helius_rpc_ok", True)
        return r.get("result")
    return None

def extract_sol_value(tx) -> float:
    if not tx:
        return 0.0
    try:
        meta = tx.get("meta", {})
        pre  = meta.get("preBalances", [])
        post = meta.get("postBalances", [])
        if pre and post:
            diff = abs(pre[0] - post[0]) / 1e9
            if diff > 0.01:
                return diff
            max_diff = max((abs(a - b) / 1e9 for a, b in zip(pre, post) if abs(a - b) > 0), default=0)
            if max_diff > 0.01:
                return max_diff
        for ix in meta.get("innerInstructions", []):
            for inst in ix.get("instructions", []):
                parsed = inst.get("parsed", {})
                if isinstance(parsed, dict):
                    lam = parsed.get("info", {}).get("lamports", 0)
                    if lam > 1_000_000:
                        return lam / 1e9
    except Exception as e:
        logger.debug(f"extract_sol_value: {e}")
    return 0.0

def extract_mint_from_tx(tx, exclude: set) -> Optional[str]:
    if not tx:
        return None
    try:
        meta = tx.get("meta", {})
        for tb in meta.get("postTokenBalances", []):
            m = tb.get("mint")
            if m and m not in exclude:
                return m
        for tb in meta.get("preTokenBalances", []):
            m = tb.get("mint")
            if m and m not in exclude:
                return m
        accounts = tx.get("transaction", {}).get("message", {}).get("accountKeys", [])
        for acc in accounts:
            key = acc.get("pubkey", "") if isinstance(acc, dict) else str(acc)
            if len(key) > 30 and key not in exclude:
                return key
    except Exception as e:
        logger.debug(f"extract_mint: {e}")
    return None

def extract_wallets_from_tx(tx) -> list[str]:
    wallets = []
    try:
        accounts = tx.get("transaction", {}).get("message", {}).get("accountKeys", [])
        for acc in accounts:
            if isinstance(acc, dict) and acc.get("signer"):
                key = acc.get("pubkey", "")
                if len(key) == 44:
                    wallets.append(key)
    except Exception:
        pass
    return wallets

def extract_all_accounts_from_tx(tx) -> list[str]:
    """Extract all account addresses for router detection."""
    accounts = []
    try:
        keys = tx.get("transaction", {}).get("message", {}).get("accountKeys", [])
        for acc in keys:
            k = acc.get("pubkey", "") if isinstance(acc, dict) else str(acc)
            if k:
                accounts.append(k)
    except Exception:
        pass
    return accounts

# ════════════════════════════════════════════════
#  RISK SCORING (legacy — used alongside new score)
# ════════════════════════════════════════════════

def calc_risk(value: float, liq: float, age_hours, prev_signals: int,
              social_score: int, cluster: Optional[dict]) -> tuple[int, str]:
    score = 1
    if value >= 20_000:  score += 3
    elif value >= 5_000: score += 2
    elif value >= 2_000: score += 1
    if liq > 0:
        ratio = value / liq
        if ratio > 0.5:   score += 2
        elif ratio > 0.2: score += 1
        if liq < 10_000:  score += 1
    if age_hours is not None:
        if age_hours < 1:   score += 2
        elif age_hours < 6: score += 1
    if prev_signals >= 3:  score += 1
    if social_score >= 8:  score += 2
    elif social_score >= 5: score += 1
    if cluster:
        score += min(cluster["strength"] // 3, 2)
    score = min(score, 5)
    labels = {1: "🟢 Low", 2: "🟡 Medium", 3: "🟠 High", 4: "🔴 Very High", 5: "🔥 EXTREME"}
    return score, labels[score]

# ════════════════════════════════════════════════
#  SIGNAL BUILDER
# ════════════════════════════════════════════════

_ICONS = {
    "pump":    "🟣",
    "raydium": "🔵",
    "jupiter": "🟢",
    "birdeye": "🦅",
}

_PLATFORM_NAMES = {
    "pump":    "Pump.fun",
    "raydium": "Raydium",
    "jupiter": "Jupiter",
    "birdeye": "Birdeye",
}

def multiplier_targets(entry_price: float) -> str:
    if not entry_price or entry_price <= 0:
        return ""
    return "\n".join(f"  x{t:<3} → {entry_price*t:.8f}$" for t in [2, 3, 5, 10, 25])

def build_buy_msg(platform, symbol, name, mint, value, liq, entry_price, age_hours,
                  celeb, risk_score, risk_label, social_score, social_notes,
                  cluster, history, score_breakdown: ScoreBreakdown,
                  liq_sol: float = 0.0,
                  is_graduation: bool = False,
                  smart_wallet: Optional[dict] = None) -> str:

    icon      = _ICONS.get(platform, "🔵")
    plat_name = _PLATFORM_NAMES.get(platform, platform.title())

    # ── Trigger line (shown FIRST) ────────────────────────────────────────────
    if is_graduation:
        grad_pct    = round(liq_sol / GRADUATION_SOL_TARGET * 100, 1) if liq_sol > 0 else 0
        trigger_hdr = f"🎓 <b>GRADUATION ALERT — Raydium Listing Soon!</b>\n📊 Curve: {grad_pct}% complete"
    elif smart_wallet:
        trigger_hdr = (
            f"🧠 <b>SMART MONEY ALERT!</b>\n"
            f"   Wallet: {smart_wallet['wins']} wins | best {smart_wallet['best_mult']:.1f}x"
        )
    elif value >= 20_000:
        trigger_hdr = f"🔱 <b>TRIGGER: MEGA WHALE ${value:,.0f}</b>"
    elif value >= 5_000:
        trigger_hdr = f"🐳 <b>TRIGGER: BIG WHALE ${value:,.0f}</b>"
    elif value >= WHALE_ENTRY_MIN:
        trigger_hdr = f"🐋 <b>TRIGGER: Whale Buy ${value:,.0f}</b>"
    else:
        trigger_hdr = f"💰 <b>TRIGGER: Buy ${value:,.0f}</b>"

    # ── Token data ────────────────────────────────────────────────────────────
    liq_str   = f"{liq:,.0f}$" if liq > 0 else "⚠️ Unknown"
    price_str = f"{entry_price:.8f}$" if entry_price > 0 else "N/A"
    targets   = f"\n\n📍 Targets:\n{multiplier_targets(entry_price)}" if entry_price > 0 else ""

    # ── Bonding Curve Progress bar ─────────────────────────────────────────────
    grad_bar = ""
    if platform == "pump":
        GRAD_TARGET_SOL = 85.0
        graduation_pct = min(liq_sol / GRAD_TARGET_SOL * 100, 100) if liq_sol > 0 else (
            min(liq / 69_000 * 100, 100) if liq > 0 else 0
        )
        filled     = int(graduation_pct / 10)
        bar        = "█" * filled + "░" * (10 - filled)
        grad_emoji = "🎓" if graduation_pct >= 90 else ("🔥" if graduation_pct >= 50 else "📈")
        grad_bar   = f"{grad_emoji} Bonding Curve: [{bar}] {graduation_pct:.0f}%\n"

    # ── Social / marketing section ────────────────────────────────────────────
    social_l = f"📣 Social ({social_score}/10): {' | '.join(social_notes[:3])}\n" if social_notes else ""
    cluster_l = ""
    if cluster:
        cluster_l = (
            f"🧠 <b>Smart Money: {cluster['wallet_count']} wallets</b>"
            + (f" | cross={cluster['cross_mints']}" if cluster.get('cross_mints') else "")
            + "\n"
        )
    mkt_l = ""
    if history.get("prev_signals", 0) >= SOCIAL_MENTION_THRESHOLD:
        mkt_l = f"🔁 <b>Mentioned {history['prev_signals']}x</b> | max=${history['max_value']:,.0f}\n"
    elif history.get("prev_signals", 0) > 0:
        mkt_l = f"📊 Seen: {history['prev_signals']}x | max=${history['max_value']:,.0f}\n"

    celeb_l = f"🎖️ Celebrity: <b>{celeb}</b>\n" if celeb else ""
    age_l   = f"⏱️ Age: <b>{age_hours:.1f}h</b>\n" if age_hours is not None else ""

    links = (
        f"<a href='https://dexscreener.com/solana/{mint}'>DexScreener</a> | "
        f"<a href='https://birdeye.so/token/{mint}?chain=solana'>Birdeye</a> | "
        f"<a href='https://solscan.io/token/{mint}'>Solscan</a>"
    )
    if platform == "pump":
        links += f" | <a href='https://pump.fun/{mint}'>Pump.fun</a>"

    return (
        f"{icon} <b>Proven Solana Alpha System</b>\n"
        f"{'─'*22}\n"
        f"{trigger_hdr}\n"          # ← TRIGGER FIRST
        f"{'─'*22}\n"
        f"🪙 <b>{symbol}</b>  ({name})\n"
        f"🏪 Platform: <b>{plat_name}</b>\n"
        f"{celeb_l}{age_l}"
        f"💰 Buy   : <b>{value:,.0f}$</b>\n"
        f"💧 Liq   : <b>{liq_str}</b>\n"
        f"💵 Price : <b>{price_str}</b>\n"
        f"⚠️ Risk  : <b>{risk_label}</b>\n"
        f"{grad_bar}"
        f"{'─'*22}\n"
        f"{score_breakdown.to_str()}\n"   # ← SCORE SECOND
        f"{'─'*22}\n"
        f"{social_l}{cluster_l}{mkt_l}"  # ← SOCIAL THIRD
        f"{'─'*22}"
        f"{targets}\n{'─'*22}\n"
        f"{links}"
    )

def build_sell_msg(platform, symbol, name, mint, sell_value, entry_value, entry_price, current_price) -> str:
    icon     = _ICONS.get(platform, "🔵")
    pct      = f"{sell_value/entry_value*100:.1f}%" if entry_value > 0 else "N/A"
    mult     = (current_price / entry_price) if entry_price > 0 and current_price > 0 else None
    mult_str = f"x{mult:.2f}" if mult else "N/A"
    emoji    = "🔥" if mult and mult >= 2 else "📉"
    return (
        f"{icon} <b>WHALE SELL</b>\n{'─'*22}\n"
        f"🪙 <b>{symbol}</b>  ({name})\n"
        f"💸 Sold        : <b>{sell_value:,.0f}$</b>\n"
        f"📊 Of original : <b>{pct}</b>\n{'─'*22}\n"
        f"Entry : <b>{entry_price:.8f}$</b>\n"
        f"Now   : <b>{current_price:.8f}$</b>\n"
        f"x Mult: {emoji} <b>{mult_str}</b>\n{'─'*22}\n"
        f"<a href='https://dexscreener.com/solana/{mint}'>DexScreener</a>"
    )

# ════════════════════════════════════════════════
#  SIGNAL PROCESSOR — Queue Worker (V12)
# ════════════════════════════════════════════════

# Global spam filter instance
spam_filter = SpamFilter()

# ✅ Global cross-scanner deduplication cache
# Shared between ALL scanners — mint sent here won't be re-sent for 5 minutes
_global_sent: TTLCache = TTLCache(ttl=_GLOBAL_SENT_CACHE_TTL, maxsize=10_000)

# ✅ NEW: Volume Velocity tracker — stores last vol_5min reading per mint
# Key: mint → (timestamp, vol_5min_value)
# Used to detect BREAKOUT: current_vol > prev_vol * VELOCITY_MULTIPLIER
_vol_velocity: dict[str, tuple[float, float]] = {}
VELOCITY_MULTIPLIER  = 3.0    # vol_5min tripled from last reading = breakout
VELOCITY_WINDOW_SECS = 60.0   # compare against reading within last 60s

# ✅ NEW: Ultra-Fresh token settings
# Tokens < ULTRA_FRESH_MINUTES old get lower whale threshold
ULTRA_FRESH_MINUTES   = 10    # minutes — token is considered "ultra fresh"
ULTRA_FRESH_WHALE_MIN = 150   # $150 minimum whale for ultra-fresh tokens (vs $300 normal)
ULTRA_FRESH_VOL_MIN   = 15_000  # lower vol threshold too ($15k vs $20k)

# ✅ NEW: Pump.fun Graduation Alert
# When bonding curve reaches this SOL level → URGENT alert before Raydium listing
GRADUATION_SOL_ALERT  = 78.0  # alert at 78 SOL (graduation happens at ~85 SOL)
GRADUATION_SOL_TARGET = 85.0  # full graduation threshold

# ✅ NEW: Smart Wallet tracking
# Wallets that bought tokens that later 5x+ are flagged as "smart money"
SMART_WALLET_MIN_MULTIPLIER = 5.0   # 5x gain = smart wallet
SMART_WALLET_LOOKBACK_HOURS = 48    # look back 48h for profitable exits

def is_valid(symbol: str, liq: float, value: float, state: BotState) -> tuple[bool, str]:
    if symbol.upper() in STABLE_COINS:
        return False, f"stablecoin: {symbol}"
    if value < state.whale_min:
        return False, f"value {value:.0f}$ < {state.whale_min}$"
    if liq > state.liq_max and liq > 0:
        return False, f"liq {liq:.0f}$ > {state.liq_max}$"
    return True, ""

async def process_buy_worker(queues: Queues, http: HttpPool, db: Database,
                              state: BotState, tg: TelegramClient):
    while True:
        try:
            item = await queues.signals.get()
            kind, *args = item

            if kind == "buy":
                platform, mint, symbol, name, value, liq, entry_price, age_hours = args

                #
                celeb_task   = asyncio.create_task(grok_check(symbol, name, http))
                info_task    = asyncio.create_task(get_token_info(mint, http, state))
                history_task = asyncio.create_task(db.get_history(mint))

                celeb, info, history = await asyncio.gather(
                    celeb_task, info_task, history_task, return_exceptions=True
                )
                celeb   = celeb if not isinstance(celeb, Exception) else None
                info    = info if not isinstance(info, Exception) else {}
                history = history if not isinstance(history, Exception) else {
                    "prev_signals": 0, "max_value": 0, "avg_value": 0,
                    "last_price": 0, "last_liq": 0
                }

                social_score, social_notes, boosts = await get_social_score(mint, info, http)
                cluster = await state.detect_cluster(mint)
                if cluster:
                    await db.save_cluster(mint, cluster)
                    logger.info(f"[Cluster] 🧠 {mint[:8]}… | {cluster['wallet_count']} wallets")

                if liq == 0:         liq = info.get("liquidity", 0.0)
                if entry_price == 0: entry_price = info.get("price", 0.0)

                market_cap   = info.get("market_cap", 0.0)
                volume_24h   = info.get("volume_24h", 0.0)
                price_change = info.get("price_change_24h", 0.0)

                # ── V12 SCORING ──────────────────────────────
                effective_age = age_hours if age_hours is not None else info.get("age_hours")
                score_breakdown = compute_score(
                    value_usd    = value,
                    liq          = liq,
                    age_hours    = effective_age,
                    volume_24h   = volume_24h,
                    price_change = price_change,
                    cluster      = cluster,
                    social_score = social_score,
                    market_cap   = market_cap,
                    boosts       = boosts,
                )

                total_score = score_breakdown.total
                # ✅ — whale entry / vol_5min
                #

                # ── BUILD & SEND ──────────────────────────────
                risk, risk_label = calc_risk(
                    value, liq, effective_age,
                    history["prev_signals"], social_score, cluster
                )
                msg = build_buy_msg(
                    platform, symbol, name, mint, value, liq, entry_price,
                    effective_age, celeb, risk, risk_label,
                    social_score, social_notes, cluster, history, score_breakdown
                )
                await tg.broadcast(msg)
                await state.wd_inc("signals_sent")
                await db.save_signal(platform, mint, symbol, name, value, liq,
                                     entry_price, risk, celeb, total_score)

                async with state._whale_lock:
                    state.whale_data[mint] = {
                        "entry_price": entry_price, "entry_value": value,
                        "symbol": symbol, "name": name, "platform": platform,
                    }

                # ── AI AGENT: ─────────────
                wallet_addr = getattr(sig, "wallet", "") or ""
                if wallet_addr and ANTHROPIC_API_KEY:
                    asyncio.create_task(
                        _ai_whale_notify(wallet_addr, symbol, value, mint, http, tg)
                    )
                logger.info(
                    f"✅ SIGNAL | {platform.upper():<8} | {symbol:<10} | "
                    f"${value:,.0f} | {risk_label} | Score={total_score}/100 {score_breakdown.grade}"
                )

                if info.get("price", 0) > 0:
                    asyncio.create_task(db.save_price(mint, info["price"], info.get("liquidity", 0)))

            queues.signals.task_done()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"[Signal Worker] {e}", exc_info=True)

# ════════════════════════════════════════════════
#  PUMP.FUN WebSocket
# ════════════════════════════════════════════════

async def _pump_subscribe(ws, url: str = "") -> bool:
    """إرسال طلب الاشتراك والتحقق من وصول تأكيد."""
    try:
        await ws.send(json.dumps({"method": "subscribeAllTrades"}))
        logger.info("[Pump] 📤 Subscription request sent")
        # outgoing frame
        pump_monitor.raw_logger.debug(
            f"[FRAME OUT] subscribeAllTrades → {url}"
        )
        return True
    except Exception as e:
        logger.warning(f"[Pump] ⚠️ Subscription send failed: {e}")
        return False


async def _pump_heartbeat(ws, ws_state: WSConnectionState, state: BotState):
    """
    Heartbeat loop للـ Pump.fun:
    - يفحص صمت الـ feed كل WS_PUMP_HEARTBEAT ثانية
    - يُحدِّث feed health metrics في الـ watchdog
    - إذا مرّت 45 ثانية بدون رسائل → يُغلق الاتصال لإجبار reconnect
    - يُعيد الـ subscription كل 30 ثانية للتأكد
    """
    resubscribe_interval = 30
    last_resub = time.time()

    while True:
        await asyncio.sleep(WS_PUMP_HEARTBEAT)
        try:
            now = time.time()

            # ── feed health metrics watchdog ──
            mpm     = await pump_monitor.messages_per_minute()
            avg_lat = await pump_monitor.avg_latency_ms()
            h_score, _ = await pump_monitor.compute_health(ws_state)
            async with state._wd_lock:
                state.watchdog["pump_health_score"]   = h_score
                state.watchdog["pump_msgs_per_min"]   = mpm
                state.watchdog["pump_last_msg_ago"]   = ws_state.silence_seconds
                state.watchdog["pump_avg_latency_ms"] = avg_lat
                state.watchdog["pump_total_frames"]   = pump_monitor.frame_count
                state.watchdog["pump_frame_bytes_kb"] = round(
                    pump_monitor.frame_bytes_total / 1024, 1
                )

            logger.debug(
                f"[PumpHB] health={h_score}/100 | "
                f"mpm={mpm} | silence={ws_state.silence_seconds:.1f}s | "
                f"lat={avg_lat}ms"
            )

            # ── feed ──────────────────────────
            if ws_state.is_silent:
                reason = f"feed_silence_{ws_state.silence_seconds:.0f}s"
                logger.warning(
                    f"[Pump] 🔇 Feed silent {ws_state.silence_seconds:.0f}s "
                    f"(threshold={WS_SILENCE_PUMP}s) — forcing reconnect"
                )
                await state.wd_error(
                    f"Pump feed silent {ws_state.silence_seconds:.0f}s — reconnecting"
                )
                async with state._wd_lock:
                    state.watchdog["pump_disconnect_reason"] = reason
                pump_monitor.on_session_end(reason=reason, code=1001)
                await ws.close(code=1001, reason="feed_silence")
                break

            # ── subscription ──────────────────
            if now - last_resub >= resubscribe_interval:
                try:
                    await ws.send(json.dumps({"method": "subscribeAllTrades"}))
                    last_resub = now
                    logger.debug("[Pump] 🔄 Re-subscribed (periodic heartbeat)")
                except Exception as e:
                    logger.warning(f"[Pump] Re-subscribe failed: {e}")
                    break

        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"[Pump] Heartbeat error: {e}")
            break


async def pump_ws_loop(state: BotState, queues: Queues, http: HttpPool):
    """
    Pump.fun WebSocket loop — مُحصَّن ضد crash loops.

    مميزات الإصدار المُحسَّن:
    ✅ Exponential backoff مع jitter (2s→4s→8s→16s→32s→120s)
    ✅ Fast-fail detector: إذا فشل N مرات < 30s → cooling period 5 دقائق
    ✅ Cooling period: راحة كاملة بدون reconnect spam
    ✅ connect_start_ts: تتبع مدة الجلسة لكشف crash loops
    ✅ asyncio.shield على _pump_heartbeat لمنع تجميد event loop
    ✅ open_timeout منفصل لمنع تعليق connect() إلى الأبد
    ✅ تناوب ذكي بين endpoints عند الفشل المتكرر
    ✅ reset_backoff فقط عند استقرار حقيقي (≥ WS_MIN_STABLE_SECS)
    """
    ws_state = state.ws_pump

    while True:
        # ── Cooling period guard ───────────────────────────────────────────────
        if ws_state.in_cooling:
            cooling_remaining = WS_COOLING_PERIOD - (time.time() - ws_state.last_fail_ts)
            if cooling_remaining > 0:
                logger.warning(
                    f"[Pump] 🧊 Cooling period active — "
                    f"waiting {cooling_remaining:.0f}s before next attempt "
                    f"(fast_fail_count={ws_state.fast_fail_count})"
                )
                await state.wd_error(
                    f"Pump in cooling ({cooling_remaining:.0f}s remaining after "
                    f"{ws_state.fast_fail_count} fast fails)"
                )
                # chunks event loop
                chunk = min(30.0, cooling_remaining)
                while chunk > 0:
                    await asyncio.sleep(min(chunk, 10.0))
                    chunk -= 10.0
                continue
            else:
                # cooling
                ws_state.in_cooling = False
                ws_state.fast_fail_count = 0
                ws_state.backoff = WS_BACKOFF_BASE
                logger.info("[Pump] ✅ Cooling period ended — resuming connection attempts")

        # ── Prepare connection attempt ─────────────────────────────────────────
        ws_state.state = ConnState.CONNECTING
        ws_state.subscribed = False
        ws_state.record_connect_start()
        await state.wd_set("pump_connected", False)

        url = PUMP_WS_ENDPOINTS[ws_state.endpoint_idx % len(PUMP_WS_ENDPOINTS)]
        logger.info(
            f"[Pump] 🔌 Connecting → {url} "
            f"(attempt #{ws_state.reconnect_attempts + 1} | "
            f"backoff={ws_state.backoff:.1f}s | "
            f"fast_fails={ws_state.fast_fail_count})"
        )
        pump_monitor.on_session_start(url)

        _disconnect_reason = "unknown"
        _disconnect_code   = None
        _disconnect_exc    = None
        _session_stable    = False   # الاتصال استمر ≥ WS_MIN_STABLE_SECS

        try:
            async with websockets.connect(
                url,
                ping_interval=WS_PING_INTERVAL,
                ping_timeout=WS_PING_TIMEOUT,
                close_timeout=10,
                max_size=10 * 1024 * 1024,
                open_timeout=WS_CONNECT_TIMEOUT,
                extra_headers={
                    "User-Agent": "Mozilla/5.0 (compatible; EliteSniper/12)",
                    "Origin": "https://pump.fun",
                },
            ) as ws:

                # ── Subscribe ──────────────────────────────────────────────────
                sub_ok = await _pump_subscribe(ws, url)
                if not sub_ok:
                    _disconnect_reason = "subscribe_failed"
                    logger.warning("[Pump] ⚠️ Could not subscribe — switching endpoint")
                    ws_state.endpoint_idx += 1
                    pump_monitor.on_session_end(reason=_disconnect_reason)
                    # : backoff loop
                    raise RuntimeError("subscribe_failed")

                logger.info("[Pump] ⏳ Waiting for first message to confirm connection…")
                first_msg_received = False

                # ── Heartbeat task ──────────────────────────────────────────────
                heartbeat_task = asyncio.create_task(
                    _pump_heartbeat(ws, ws_state, state),
                    name="Pump-Heartbeat",
                )

                try:
                    async for raw in ws:
                        recv_ts = time.time()

                        # ── frame ───────────────────────────────────
                        await pump_monitor.record_frame(raw)

                        # ── : ────────────────
                        if not first_msg_received:
                            first_msg_received = True
                            ws_state.state = ConnState.CONNECTED
                            ws_state.subscribed = True
                            ws_state.last_connected_ts = recv_ts
                            ws_state.last_msg_ts = recv_ts
                            await state.wd_set("pump_connected", True)
                            logger.info(
                                f"[Pump] ✅ CONNECTED & confirmed via {url} "
                                f"(first message received)"
                            )

                        ws_state.last_msg_ts = recv_ts

                        # ── → reset backoff ───────────────
                        if not _session_stable:
                            session_age = recv_ts - ws_state.connect_start_ts
                            if session_age >= WS_MIN_STABLE_SECS:
                                _session_stable = True
                                ws_state.reset_backoff()
                                logger.info(
                                    f"[Pump] 🟢 Session stable ({session_age:.0f}s) — "
                                    f"backoff reset"
                                )

                        # ── Latency payload ────────────────────────────
                        try:
                            if isinstance(raw, str) and raw.startswith("{"):
                                d_peek = json.loads(raw)
                                ts_field = (
                                    d_peek.get("timestamp") or
                                    d_peek.get("blockTime") or
                                    d_peek.get("ts")
                                )
                                if ts_field and isinstance(ts_field, (int, float)):
                                    ts_ms = ts_field if ts_field > 1e10 else ts_field * 1000
                                    await pump_monitor.record_latency(ts_ms)
                        except Exception:
                            pass

                        # ── Stage 0: enqueue raw frame (non-blocking) ─────────
                        # parsing filtering pump_parse_worker
                        _pump_enqueue_raw(raw, queues)

                    # loop (connection )
                    _disconnect_reason = "remote_close_clean"

                finally:
                    # heartbeat event loop
                    heartbeat_task.cancel()
                    try:
                        await asyncio.wait_for(
                            asyncio.shield(heartbeat_task), timeout=3.0
                        )
                    except (asyncio.CancelledError, asyncio.TimeoutError):
                        pass

                if not first_msg_received:
                    _disconnect_reason = "no_messages_received"
                    logger.warning(
                        f"[Pump] ⚠️ No messages from {url} — switching endpoint"
                    )
                    ws_state.endpoint_idx += 1

        except ConnectionClosedOK as e:
            _disconnect_reason = f"closed_ok(code={e.code})"
            _disconnect_code   = e.code
            logger.warning(
                f"[Pump] 🔌 Closed OK: code={e.code} reason={e.reason!r}"
            )

        except ConnectionClosedError as e:
            _disconnect_reason = f"closed_error(code={e.code})"
            _disconnect_code   = e.code
            _disconnect_exc    = e
            logger.warning(
                f"[Pump] ❌ Closed ERROR: code={e.code} reason={e.reason!r}"
            )
            await state.wd_error(f"Pump closed error code={e.code}: {e.reason}")
            # 4xxx codes = server → switch endpoint
            if e.code and 4000 <= e.code < 5000:
                ws_state.endpoint_idx += 1

        except WebSocketException as e:
            _disconnect_reason = f"ws_exception({type(e).__name__})"
            _disconnect_exc    = e
            logger.warning(f"[Pump] ⚠️ WS exception: {type(e).__name__}: {e}")
            await state.wd_error(f"Pump WS: {e}")
            ws_state.endpoint_idx += 1

        except asyncio.TimeoutError:
            _disconnect_reason = "timeout(open_or_ping)"
            logger.warning("[Pump] ⏱️ Connection/ping timeout")
            await state.wd_error("Pump WS: connection/ping timeout")
            ws_state.endpoint_idx += 1

        except OSError as e:
            _disconnect_reason = f"os_error({e.errno}:{e.strerror})"
            _disconnect_exc    = e
            logger.warning(f"[Pump] 🖧 OS error: {e}")
            await state.wd_error(f"Pump WS OS error: {e}")
            ws_state.endpoint_idx += 1

        except RuntimeError as e:
            # subscribe_failed
            _disconnect_reason = f"runtime({e})"
            _disconnect_exc    = e

        except Exception as e:
            _disconnect_reason = f"fatal({type(e).__name__}:{e})"
            _disconnect_exc    = e
            logger.error(f"[Pump] 💥 Fatal: {type(e).__name__}: {e}", exc_info=True)
            await state.wd_error(f"Pump fatal: {type(e).__name__}: {e}")

        # ── Post-disconnect: watchdog ──────────────────
        pump_monitor.on_session_end(
            reason=_disconnect_reason,
            code=_disconnect_code,
            exc=_disconnect_exc,
        )
        async with state._wd_lock:
            state.watchdog["pump_disconnect_reason"] = _disconnect_reason

        ws_state.state = ConnState.RECONNECTING
        ws_state.subscribed = False
        await state.wd_set("pump_connected", False)

        # ── Fast-fail detection → cooling period ────────────────────────────
        ws_state.last_fail_ts = time.time()
        if ws_state.was_fast_fail():
            ws_state.fast_fail_count += 1
            if ws_state.fast_fail_count >= WS_MAX_FAST_FAILS:
                ws_state.in_cooling = True
                logger.error(
                    f"[Pump] 🛑 {ws_state.fast_fail_count} fast fails detected — "
                    f"entering cooling period ({WS_COOLING_PERIOD}s). "
                    f"Last reason: {_disconnect_reason}"
                )
                await state.wd_error(
                    f"Pump: {ws_state.fast_fail_count} fast fails — cooling {WS_COOLING_PERIOD}s"
                )
                # cooling loop
                continue
        else:
            # →
            if _session_stable:
                ws_state.fast_fail_count = 0

        # ── Exponential backoff jitter ────────────────────────────────────
        delay = ws_state.next_backoff()
        next_url = PUMP_WS_ENDPOINTS[ws_state.endpoint_idx % len(PUMP_WS_ENDPOINTS)]
        logger.info(
            f"[Pump] 🔄 Reconnecting in {delay:.1f}s "
            f"(attempt #{ws_state.reconnect_attempts} | "
            f"reason={_disconnect_reason} | "
            f"fast_fails={ws_state.fast_fail_count}) "
            f"→ {next_url}"
        )

        # sleep chunks event loop
        remaining = delay
        while remaining > 0:
            await asyncio.sleep(min(remaining, 5.0))
            remaining -= 5.0



# ════════════════════════════════════════════════════════════════════════════
#  PUMP ASYNC PIPELINE  (WebSocket → Queue → Parser → Scorer → Dispatcher)
# ════════════════════════════════════════════════════════════════════════════
#
#  Stage 0 — WebSocket producer (inside pump_ws_loop)
#            raw bytes/str  →  queues.pump_raw   (put_nowait, never blocks)
#
#  Stage 1 — pump_parse_worker  ×PUMP_PARSE_WORKERS
#            raw frame  →  decode JSON  →  spam filter  →  queues.pump_events
#            Handles both "buy" pre-check and "sell" routing.
#
#  Stage 2 — pump_score_worker  ×PUMP_SCORE_WORKERS
#            parsed event  →  enrichment (token info, grok, cluster)
#            →  V12 scoring  →  queues.pump_signals
#
#  Stage 3 — pump_dispatch_worker  ×1  (single writer keeps ordering)
#            scored signal  →  build message  →  tg.broadcast / DB save
#
# ════════════════════════════════════════════════════════════════════════════

# ── Stage 0 helper: WebSocket puts raw frames here (non-blocking) ─────────

def _pump_enqueue_raw(raw, queues: Queues) -> bool:
    """
    يضع frame خام في pump_raw Queue بدون انتظار (put_nowait).
    يُعيد False إذا كانت القائمة ممتلئة (back-pressure) ويتجاهل الـ frame.
    هذا يحمي WebSocket loop من أي blocking.
    """
    try:
        queues.pump_raw.put_nowait(raw)
        return True
    except asyncio.QueueFull:
        logger.warning(
            f"[Pump|Stage0] ⚠️ pump_raw full ({queues.pump_raw.qsize()}) — "
            "frame dropped (back-pressure)"
        )
        return False


# ════════════════════════════════════════════════════════════════════════════
#  PUMP PAYLOAD SCHEMA  (structured parsing — no regex)
# ════════════════════════════════════════════════════════════════════════════
#
#  Pump.fun WebSocket payload example (pumpportal.fun/api/data):
#  {
#    "txType":              "buy" | "sell" | "create",
#    "mint":                "So11...xyz",          ← token mint address
#    "traderPublicKey":     "Abc...123",            ← buyer/seller wallet
#    "initialBuy":         0.0,                    ← SOL at creation
#    "solAmount":           1.23,                   ← SOL spent this tx
#    "tokenAmount":         1000000,                ← tokens bought/sold
#    "newTokenBalance":     5000000,
#    "bondingCurveKey":    "...",
#    "vTokensInBondingCurve": 800000000,
#    "vSolInBondingCurve":  45.3,                  ← virtual SOL (liquidity proxy)
#    "marketCapSol":        50.1,                   ← market cap in SOL
#    "name":                "TokenName",
#    "symbol":              "TKN",
#    "uri":                 "https://...",
#    "signature":           "5abc...xyz",           ← tx signature
#    "timestamp":           1700000000000           ← ms epoch (optional)
#  }
#
#  Some fields appear only on "create" events:
#    "creator":  "wallet"  (alias for traderPublicKey on create)
#
# ════════════════════════════════════════════════════════════════════════════

# ── Typed payload dataclass (output of the validation layer) ──────────────

@dataclass
class PumpPayload:
    """
    الـ payload المُنظَّم بعد التحقق من الصحة.
    جميع الحقول مضمونة النوع — لا قيم None مفاجئة.
    """
    tx_type:        str           # "buy" | "sell" | "create"
    mint:           str           # base58 mint address (43-44 chars)
    symbol:         str           # رمز التوكن (مُنظَّف)
    name:           str           # اسم التوكن (مُنظَّف)
    sol_amount:     float         # SOL spent/received in this tx
    token_amount:   float         # عدد التوكنات في هذا الـ tx
    liq_sol:        float         # vSolInBondingCurve (أدق تقدير للسيولة)
    market_cap_sol: float         # marketCapSol
    creator:        str           # محفظة المنشئ (traderPublicKey على create)
    trader:         str           # محفظة المتداول
    signature:      str           # tx signature
    timestamp_ms:   Optional[float]  # وقت الـ tx بالـ ms (إذا موجود)

    # ── ( ) ──────────────────────────────────
    value_usd:      float = 0.0   # sol_amount × SOL price
    liq_usd:        float = 0.0   # liq_sol × SOL price
    market_cap_usd: float = 0.0   # market_cap_sol × SOL price


# ── Validation helpers ────────────────────────────────────────────────────

class PayloadError(ValueError):
    """رُمي عند فشل التحقق من الـ payload — يُتجاهل بصمت."""

def _require_str(d: dict, key: str, min_len: int = 1, max_len: int = 200) -> str:
    """يستخرج string مطلوب ويتحقق من طوله."""
    val = d.get(key)
    if not isinstance(val, str):
        raise PayloadError(f"field '{key}' missing or not str (got {type(val).__name__})")
    val = val.strip()
    if len(val) < min_len:
        raise PayloadError(f"field '{key}' empty (min_len={min_len})")
    if len(val) > max_len:
        raise PayloadError(f"field '{key}' too long ({len(val)} > {max_len})")
    return val

def _optional_str(d: dict, *keys: str, default: str = "", max_len: int = 200) -> str:
    """يستخرج أول قيمة string صالحة من قائمة مفاتيح بديلة."""
    for key in keys:
        val = d.get(key)
        if isinstance(val, str):
            val = val.strip()
            if val and len(val) <= max_len:
                return val
    return default

def _require_float(d: dict, *keys: str, min_val: float = 0.0) -> float:
    """
    يستخرج أول قيمة عددية صالحة من قائمة مفاتيح بديلة.
    يقبل int وfloat، يرفض None وstr.
    """
    for key in keys:
        val = d.get(key)
        if val is None:
            continue
        try:
            f = float(val)
        except (TypeError, ValueError):
            continue
        if f < min_val or not (f == f):  # NaN check
            continue
        return f
    return 0.0

def _optional_float(d: dict, *keys: str, default: float = 0.0) -> float:
    """نفس _require_float لكن يُعيد default بدلاً من رفع خطأ."""
    for key in keys:
        val = d.get(key)
        if val is None:
            continue
        try:
            f = float(val)
            if f == f and f >= 0:  # valid + non-NaN
                return f
        except (TypeError, ValueError):
            continue
    return default

def _validate_mint(mint: str) -> str:
    """
    التحقق من أن الـ mint هو عنوان Solana base58 صالح.
    الطول الصحيح: 32-44 حرف، أحرف وأرقام base58 فقط.
    """
    BASE58_CHARS = frozenset("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")
    if not (32 <= len(mint) <= 44):
        raise PayloadError(f"mint length invalid ({len(mint)}): {mint[:20]}")
    invalid = set(mint) - BASE58_CHARS
    if invalid:
        raise PayloadError(f"mint contains invalid chars {invalid}: {mint[:20]}")
    return mint

def _clean_symbol(raw: str) -> str:
    """
    ينظف رمز التوكن:
    - يُزيل whitespace
    - يُحوّل لـ UPPER
    - يقطع عند 20 حرف
    - يُزيل أحرف غير ASCII (لمنع unicode spam)
    """
    cleaned = raw.strip().upper()[:20]
    # ASCII (32-126)
    cleaned = "".join(c for c in cleaned if 32 <= ord(c) <= 126)
    return cleaned or "???"

def _clean_name(raw: str) -> str:
    """
    ينظف اسم التوكن:
    - يُزيل leading/trailing whitespace
    - يقطع عند 60 حرف
    - يُزيل control characters (0-31 و 127)
    """
    cleaned = raw.strip()[:60]
    cleaned = "".join(c for c in cleaned if ord(c) >= 32 and ord(c) != 127)
    return cleaned or "Unknown"


# ── Main payload parser ───────────────────────────────────────────────────

def parse_pump_payload(d: dict) -> PumpPayload:
    """
    يُحوِّل dict خام من WebSocket إلى PumpPayload مُتحقَّق منه.

    يرمي PayloadError عند:
    - txType غير معروف
    - mint غير صالح
    - حقول مطلوبة مفقودة أو بنوع خاطئ
    - قيم عددية خارج النطاق المنطقي

    لا يستخدم regex — dict key access فقط.
    """
    if not isinstance(d, dict):
        raise PayloadError(f"payload is not a dict (got {type(d).__name__})")

    # ── txType ────────────────────────────────────────────────────────────
    tx_type_raw = d.get("txType")
    if not isinstance(tx_type_raw, str):
        raise PayloadError("txType missing or not str")
    tx_type = tx_type_raw.strip().lower()
    if tx_type not in ("buy", "sell", "create"):
        raise PayloadError(f"unknown txType: {tx_type_raw!r}")

    # ── mint ──────────────────────────────────────────────────────────────
    mint_raw = _require_str(d, "mint", min_len=32, max_len=44)
    mint     = _validate_mint(mint_raw)

    # ── symbol & name ─────────────────────────────────────────────────────
    symbol = _clean_symbol(_optional_str(d, "symbol", default="???"))
    name   = _clean_name(_optional_str(d, "name", default="Unknown"))

    # ── SOL amounts ───────────────────────────────────────────────────────
    sol_amount   = _require_float(d, "solAmount", "initialBuy")
    token_amount = _optional_float(d, "tokenAmount", "newTokenBalance")

    # ── Liquidity: prefer vSolInBondingCurve, fallback marketCapSol ───────
    liq_sol = _optional_float(d, "vSolInBondingCurve")
    if liq_sol <= 0:
        liq_sol = _optional_float(d, "marketCapSol")

    market_cap_sol = _optional_float(d, "marketCapSol")

    # ── Wallets ───────────────────────────────────────────────────────────
    # creator = traderPublicKey on create events, else optional "creator" field
    trader  = _optional_str(d, "traderPublicKey", default="")
    creator = _optional_str(d, "creator", default="")
    if tx_type == "create" and not creator:
        creator = trader   # على create، المتداول هو المنشئ
    if creator and not (32 <= len(creator) <= 44):
        creator = ""       # عنوان غير صالح → نتجاهله بصمت

    # ── Signature ─────────────────────────────────────────────────────────
    signature = _optional_str(d, "signature", default="")

    # ── Timestamp ─────────────────────────────────────────────────────────
    ts_raw = d.get("timestamp")
    timestamp_ms: Optional[float] = None
    if isinstance(ts_raw, (int, float)) and ts_raw > 0:
        # seconds → ms seconds (< 2e12)
        timestamp_ms = float(ts_raw) if ts_raw > 1e12 else float(ts_raw) * 1000
        # sanity: ±24h
        now_ms = time.time() * 1000
        if not (now_ms - 86_400_000 <= timestamp_ms <= now_ms + 60_000):
            timestamp_ms = None   # قيمة بعيدة جداً — نتجاهلها

    return PumpPayload(
        tx_type        = tx_type,
        mint           = mint,
        symbol         = symbol,
        name           = name,
        sol_amount     = sol_amount,
        token_amount   = token_amount,
        liq_sol        = liq_sol,
        market_cap_sol = market_cap_sol,
        creator        = creator,
        trader         = trader,
        signature      = signature,
        timestamp_ms   = timestamp_ms,
    )


# ── Stage 1: raw frame → PumpPayload → pump_events ───────────────────────

@dataclass
class PumpRawEvent:
    """حدث buy مُحقَّق — يمر بين Stage 1 و Stage 2."""
    payload:    PumpPayload   # الـ payload كاملاً (بدلاً من حقول منفردة)
    recv_ts:    float         # وقت استقبال الـ frame من WebSocket


@dataclass
class PumpSellEvent:
    """حدث sell مُحقَّق — fast path مباشرة إلى Stage 2."""
    payload:    PumpPayload
    recv_ts:    float


async def pump_parse_worker(queues: Queues, state: BotState, worker_id: int = 0):
    """
    Stage 1 — Decode → Validate → Spam Filter → Enqueue.

    لا I/O خارجي — فقط:
      1. فك ترميز bytes/str
      2. تجاهل Socket.IO control frames
      3. JSON decode
      4. parse_pump_payload() ← validation layer الكاملة
      5. SpamFilter + is_valid
      6. put_nowait إلى pump_events
    """
    tag = f"[Pump|P{worker_id}]"
    logger.info(f"{tag} Parse worker started")

    while True:
        try:
            raw = await queues.pump_raw.get()
        except asyncio.CancelledError:
            logger.info(f"{tag} cancelled — exiting")
            break

        try:
            try:
                # ── 1. Decode bytes ───────────────────────────────────────
                if isinstance(raw, (bytes, bytearray)):
                    raw = raw.decode("utf-8", errors="replace")

                if not isinstance(raw, str) or not raw.strip():
                    continue

                # ── 2. T Socket.IO control frames ( ) ────────
                # : "2" (ping), "40" (connect), "42["event",{...}]"
                first_char = raw.lstrip()[0] if raw.strip() else ""
                if first_char.isdigit():
                    logger.debug(f"{tag} socket.io ctrl: {raw[:50]!r}")
                    continue

                # ── 3. JSON decode ────────────────────────────────────────
                try:
                    d = json.loads(raw)
                except json.JSONDecodeError as je:
                    logger.debug(f"{tag} bad JSON ({je.msg}): {raw[:80]!r}")
                    continue

                # Socket.IO wraps data in array: [eventName, payload]
                if isinstance(d, list) and len(d) >= 2 and isinstance(d[1], dict):
                    d = d[1]

                if not isinstance(d, dict):
                    logger.debug(f"{tag} non-dict payload: {type(d).__name__}")
                    continue

                recv_ts = time.time()

                # ── 4. Structured validation ──────────────────────────────
                try:
                    payload = parse_pump_payload(d)
                except PayloadError as pe:
                    logger.debug(f"{tag} payload invalid: {pe}")
                    continue

                # ── 5a. BUY path ──────────────────────────────────────────
                if payload.tx_type == "buy":
                    sol_price = await state.get_sol()
                    payload.value_usd     = payload.sol_amount * sol_price
                    payload.liq_usd       = payload.liq_sol * sol_price
                    payload.market_cap_usd= payload.market_cap_sol * sol_price

                    # SpamFilter
                    passed, reason = await spam_filter.full_check(
                        mint       = payload.mint,
                        symbol     = payload.symbol,
                        sol_amount = payload.sol_amount,
                        value_usd  = payload.value_usd,
                        sig        = payload.signature,
                    )
                    if not passed:
                        logger.debug(f"{tag} 🚫 spam: {reason}")
                        continue

                    # ── Pump-specific validity ──────────────────────────────────
                    if payload.symbol.upper() in STABLE_COINS:
                        await state.wd_inc("filtered_stable")
                        logger.debug(f"{tag} ❌ stablecoin: {payload.symbol}")
                        continue
                    # VIP: pump >= WHALE_ENTRY_MIN$
                    if payload.value_usd < WHALE_ENTRY_MIN:
                        await state.wd_inc("filtered_value")
                        logger.debug(
                            f"{tag} ❌ pump whale ${payload.value_usd:.0f} "
                            f"< ${WHALE_ENTRY_MIN}"
                        )
                        continue

                    event: PumpRawEvent | PumpSellEvent = PumpRawEvent(
                        payload = payload,
                        recv_ts = recv_ts,
                    )
                    # Record wallet activity early so cluster detection works
                    if payload.trader:
                        asyncio.create_task(
                            state.record_wallet_activity(payload.trader, payload.mint)
                        )
                    logger.info(
                        f"{tag} 🐋 BUY {payload.symbol} "
                        f"${payload.value_usd:,.0f} "
                        f"liq=${payload.liq_usd:,.0f} "
                        f"sol={payload.sol_amount:.4f} "
                        f"mcap_sol={payload.market_cap_sol:.1f} "
                        f"creator={payload.creator[:8] or 'N/A'}…"
                    )

                # ── 5b. SELL path ─────────────────────────────────────────
                elif payload.tx_type == "sell":
                    sol_price             = await state.get_sol()
                    payload.value_usd     = payload.sol_amount * sol_price
                    payload.liq_usd       = payload.liq_sol * sol_price
                    payload.market_cap_usd= payload.market_cap_sol * sol_price
                    event = PumpSellEvent(payload=payload, recv_ts=recv_ts)

                # ── 5c. CREATE: skip (no trading signal) ──────────────────
                else:
                    logger.debug(
                        f"{tag} create event: {payload.symbol} "
                        f"creator={payload.creator[:12] or 'N/A'}…"
                    )
                    continue

                # ── 6. Enqueue (non-blocking) ─────────────────────────────
                try:
                    queues.pump_events.put_nowait(event)
                except asyncio.QueueFull:
                    logger.warning(
                        f"{tag} pump_events full ({queues.pump_events.qsize()}) "
                        f"— {payload.tx_type} {payload.symbol} dropped"
                    )

            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"{tag} unexpected frame error: {e}", exc_info=True)
                await state.wd_error(f"Pump parse: {e}")

        except asyncio.CancelledError:
            logger.info(f"{tag} cancelled — exiting")
            break
        finally:
            queues.pump_raw.task_done()


# ── Stage 2: PumpRawEvent → enrichment → scoring → pump_signals ──────────

@dataclass
class PumpScoredSignal:
    """Fully scored signal — waiting to be dispatched."""
    platform:          str
    mint:              str
    symbol:            str
    name:              str
    value_usd:         float
    liq_usd:           float
    liq_sol:           float   # vSolInBondingCurve — for graduation progress display
    entry_price:       float
    age_hours:         Optional[float]
    celeb:             Optional[str]
    risk:              int
    risk_label:        str
    social_score:      int
    social_notes:      list
    cluster:           Optional[dict]
    history:           dict
    score_breakdown:   "ScoreBreakdown"
    recv_ts:           float   # latency tracking
    # ── New fields ────────────────────────────────────────────────────────
    is_graduation:     bool = False          # near Raydium graduation
    smart_wallet:      Optional[dict] = None # smart money wallet info


async def pump_score_worker(
    queues: Queues, http: HttpPool, db: Database,
    state: BotState, worker_id: int = 0
):
    """
    Stage 2 — Enrichment + V12 Scoring.

    يأخذ PumpRawEvent / PumpSellEvent من pump_events.
    - Buy:  يجلب token info + grok + cluster بالتوازي، يحسب score،
            يضع PumpScoredSignal في pump_signals إذا اجتاز الحد.
    - Sell: يُعالَج مباشرة (بيانات كافية من whale_data).
    """
    tag = f"[Pump|S{worker_id}]"
    logger.info(f"{tag} Score worker started")

    while True:
        try:
            event = await queues.pump_events.get()
        except asyncio.CancelledError:
            logger.info(f"{tag} cancelled — exiting")
            break

        try:
            try:
                # ── SELL fast path ─────────────────────────────────────
                if isinstance(event, PumpSellEvent):
                    p = event.payload
                    async with state._whale_lock:
                        if p.mint not in state.whale_data:
                            continue
                        wdata = dict(state.whale_data[p.mint])

                    if p.value_usd < state.whale_min * 0.3:
                        continue

                    info = await get_token_info(p.mint, http, state)
                    cp   = info.get("price", 0.0)
                    logger.info(
                        f"{tag} 💸 SELL {wdata['symbol']} ${p.value_usd:,.0f} "
                        f"trader={p.trader[:8] or 'N/A'}…"
                    )
                    msg = build_sell_msg(
                        "pump", wdata["symbol"], wdata["name"], p.mint,
                        p.value_usd, wdata["entry_value"],
                        wdata["entry_price"], cp,
                    )
                    await queues.telegram.put(("send", ADMIN_ID, msg, None))
                    continue

                # ── BUY enrichment (parallel I/O) ──────────────────────
                if not isinstance(event, PumpRawEvent):
                    continue

                p = event.payload  # PumpPayload — validated, typed

                celeb_task   = asyncio.create_task(
                    grok_check(p.symbol, p.name, http)
                )
                info_task    = asyncio.create_task(
                    get_token_info(p.mint, http, state)
                )
                history_task = asyncio.create_task(
                    db.get_history(p.mint)
                )

                celeb, info, history = await asyncio.gather(
                    celeb_task, info_task, history_task,
                    return_exceptions=True,
                )
                celeb   = celeb   if not isinstance(celeb,   Exception) else None
                info    = info    if not isinstance(info,    Exception) else {}
                history = history if not isinstance(history, Exception) else {
                    "prev_signals": 0, "max_value": 0,
                    "avg_value": 0, "last_price": 0, "last_liq": 0,
                }

                social_score, social_notes, boosts = await get_social_score(
                    p.mint, info, http
                )
                cluster = await state.detect_cluster(p.mint)
                if cluster:
                    asyncio.create_task(db.save_cluster(p.mint, cluster))
                    logger.info(
                        f"{tag} 🧠 cluster {p.mint[:8]}… "
                        f"| {cluster['wallet_count']} wallets"
                    )

                # Payload-derived values take priority; DexScreener fills gaps
                liq          = p.liq_usd       or info.get("liquidity",       0.0)
                market_cap   = p.market_cap_usd or info.get("market_cap",     0.0)
                entry_price  = info.get("price", 0.0)
                age_hours    = info.get("age_hours")
                volume_24h   = info.get("volume_24h",       0.0)
                price_change = info.get("price_change_24h", 0.0)

                # ── GRADUATION ALERT: bonding curve near Raydium listing ──────
                # When liq_sol >= GRADUATION_SOL_ALERT → send URGENT alert
                # This fires BEFORE the token hits Raydium (first movers = 10-50x)
                is_graduation_alert = (
                    p.liq_sol >= GRADUATION_SOL_ALERT and
                    p.liq_sol < GRADUATION_SOL_TARGET
                )
                if is_graduation_alert:
                    grad_pct = round(p.liq_sol / GRADUATION_SOL_TARGET * 100, 1)
                    logger.info(
                        f"{tag} 🎓 GRADUATION ALERT {p.symbol} | "
                        f"curve={p.liq_sol:.1f}/{GRADUATION_SOL_TARGET}SOL ({grad_pct}%)"
                    )

                # ── Smart Wallet check ────────────────────────────────────────
                smart_wallet_info = None
                if p.trader:
                    smart_wallet_info = await db.is_smart_wallet(p.trader)
                    if smart_wallet_info:
                        logger.info(
                            f"{tag} 🧠 SMART WALLET {p.symbol} | "
                            f"wallet={p.trader[:12]}… | "
                            f"wins={smart_wallet_info['wins']} | "
                            f"best={smart_wallet_info['best_mult']:.1f}x"
                        )
                    # Record this entry for future tracking
                    if entry_price > 0:
                        asyncio.create_task(
                            db.save_wallet_entry(p.trader, p.mint, p.symbol,
                                                 entry_price, p.value_usd)
                        )

                # ── #2: Pump Scoring ──────────────────────────
                # compute_pump_score ( bonding curve)
                # DexScreener
                score_bd = compute_pump_score(
                    value_usd      = p.value_usd,
                    liq_usd        = liq,
                    market_cap_usd = market_cap,
                    liq_sol        = p.liq_sol,
                    cluster        = cluster,
                    social_score   = social_score,
                    boosts         = boosts,
                    volume_24h     = volume_24h,
                    price_change   = price_change,
                    age_hours      = age_hours,
                )

                # ✅ — WHALE_ENTRY_MIN
                risk, risk_label = calc_risk(
                    p.value_usd, liq, age_hours,
                    history["prev_signals"], social_score, cluster,
                )

                signal = PumpScoredSignal(
                    platform      = "pump",
                    mint          = p.mint,
                    symbol        = p.symbol,
                    name          = p.name,
                    value_usd     = p.value_usd,
                    liq_usd       = liq,
                    liq_sol       = p.liq_sol,
                    entry_price   = entry_price,
                    age_hours     = age_hours,
                    celeb         = celeb,
                    risk          = risk,
                    risk_label    = risk_label,
                    social_score  = social_score,
                    social_notes  = social_notes,
                    cluster       = cluster,
                    history       = history,
                    score_breakdown = score_bd,
                    recv_ts       = event.recv_ts,
                    is_graduation = is_graduation_alert,
                    smart_wallet  = smart_wallet_info,
                )

                try:
                    queues.pump_signals.put_nowait(signal)
                except asyncio.QueueFull:
                    logger.warning(
                        f"{tag} pump_signals full — signal dropped "
                        f"({p.symbol} score={score_bd.total})"
                    )

            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"{tag} scoring error: {e}", exc_info=True)
                await state.wd_error(f"Pump score worker: {e}")

        except asyncio.CancelledError:
            logger.info(f"{tag} cancelled — exiting")
            break
        finally:
            queues.pump_events.task_done()


# ── Stage 3: PumpScoredSignal → Telegram + DB ─────────────────────────────

async def pump_dispatch_worker(
    queues: Queues, db: Database, state: BotState, tg: "TelegramClient"
):
    """
    Stage 3 — Telegram Dispatcher.

    يأخذ PumpScoredSignal من pump_signals، يبني الرسالة، يُرسلها،
    ويحفظ في DB + whale_data.
    نستخدم worker واحد للحفاظ على ترتيب الإرسال.
    """
    tag = "[Pump|D]"
    logger.info(f"{tag} Dispatch worker started")

    while True:
        try:
            signal: PumpScoredSignal = await queues.pump_signals.get()

            try:
                pipeline_latency = time.time() - signal.recv_ts
                msg = build_buy_msg(
                    signal.platform, signal.symbol, signal.name,
                    signal.mint, signal.value_usd, signal.liq_usd,
                    signal.entry_price, signal.age_hours,
                    signal.celeb, signal.risk, signal.risk_label,
                    signal.social_score, signal.social_notes,
                    signal.cluster, signal.history, signal.score_breakdown,
                    liq_sol=signal.liq_sol,
                    is_graduation=signal.is_graduation,
                    smart_wallet=signal.smart_wallet,
                )

                await tg.broadcast(msg)
                await state.wd_inc("signals_sent")

                asyncio.create_task(db.save_signal(
                    signal.platform, signal.mint, signal.symbol, signal.name,
                    signal.value_usd, signal.liq_usd, signal.entry_price,
                    signal.risk, signal.celeb, signal.score_breakdown.total,
                ))

                if signal.entry_price > 0:
                    asyncio.create_task(
                        db.save_price(signal.mint, signal.entry_price, signal.liq_usd)
                    )

                async with state._whale_lock:
                    state.whale_data[signal.mint] = {
                        "entry_price":  signal.entry_price,
                        "entry_value":  signal.value_usd,
                        "symbol":       signal.symbol,
                        "name":         signal.name,
                        "platform":     signal.platform,
                    }

                logger.info(
                    f"{tag} ✅ SIGNAL | {signal.symbol:<10} | "
                    f"${signal.value_usd:,.0f} | {signal.risk_label} | "
                    f"Score={signal.score_breakdown.total}/100 "
                    f"{signal.score_breakdown.grade} | "
                    f"pipe_lat={pipeline_latency*1000:.0f}ms"
                )

            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"{tag} dispatch error: {e}", exc_info=True)
                await state.wd_error(f"Pump dispatch: {e}")

        except asyncio.CancelledError:
            logger.info(f"{tag} cancelled — exiting")
            break
        finally:
            queues.pump_signals.task_done()


# ── Legacy _handle_pump_msg (now just a thin enqueue shim) ───────────────

async def _handle_pump_msg(raw: str, state: BotState, queues: Queues, http: HttpPool):
    """
    [DEPRECATED — الـ WebSocket loop يستدعي _pump_enqueue_raw مباشرة]
    احتُفظ بها لمنع BreakingChange في أي استدعاء خارجي.
    """
    _pump_enqueue_raw(raw, queues)

# ════════════════════════════════════════════════
#  HELIUS WebSocket
# ════════════════════════════════════════════════

async def helius_ws_loop(state: BotState, queues: Queues, http: HttpPool):
    if not HELIUS_API:
        logger.warning("[Helius] disabled — no HELIUS_RPC")
        return

    api_key  = HELIUS_API.split("api-key=")[-1] if "api-key=" in HELIUS_API else HELIUS_API
    url      = f"wss://mainnet.helius-rpc.com/?api-key={api_key}"
    ws_state = state.ws_helius

    while True:
        ws_state.state = ConnState.CONNECTING
        await state.wd_set("helius_connected", False)

        try:
            async with websockets.connect(
                url,
                ping_interval=15,           # أقل من الـ 20s الافتراضي
                ping_timeout=30,            # أطول timeout لتجنب false disconnects
                close_timeout=10,
                max_size=10 * 1024 * 1024,
                extra_headers={
                    "Origin": "https://mainnet.helius-rpc.com",
                    "User-Agent": "EliteSniper/12",
                },
            ) as ws:
                ws_state.state = ConnState.CONNECTED
                ws_state.last_connected_ts = time.time()
                ws_state.last_msg_ts = time.time()
                ws_state.reset_backoff()
                await state.wd_set("helius_connected", True)
                logger.info("[Helius] ✅ Connected")

                for prog in list(RAYDIUM) + [JUPITER]:
                    await ws.send(json.dumps({
                        "jsonrpc": "2.0", "id": 1,
                        "method":  "logsSubscribe",
                        "params":  [{"mentions": [prog]}, {"commitment": "confirmed"}],
                    }))

                heartbeat_task = asyncio.create_task(
                    _helius_heartbeat(ws, ws_state, state)
                )
                try:
                    async for raw in ws:
                        ws_state.last_msg_ts = time.time()
                        try:
                            await _handle_helius_msg(raw, state, queues, http)
                        except Exception as e:
                            await state.wd_error(f"helius_msg: {e}")
                finally:
                    heartbeat_task.cancel()
                    try:
                        await heartbeat_task
                    except asyncio.CancelledError:
                        pass

        except (ConnectionClosedOK, ConnectionClosedError) as e:
            logger.warning(f"[Helius] Connection closed: {e}")
        except WebSocketException as e:
            await state.wd_error(f"Helius WS: {e}")
        except asyncio.TimeoutError:
            await state.wd_error("Helius WS: ping timeout")
        except Exception as e:
            await state.wd_error(f"Helius fatal: {e}")

        ws_state.state = ConnState.RECONNECTING
        await state.wd_set("helius_connected", False)
        delay = ws_state.next_backoff()
        logger.info(f"[Helius] Reconnecting in {delay:.1f}s (#{ws_state.reconnect_attempts})")
        await asyncio.sleep(delay)

async def _helius_heartbeat(ws, ws_state: WSConnectionState, state: BotState):
    """
    V13 FIX: استخدام native WebSocket ping بدلاً من JSON message
    هذا يمنع مشكلة 'keepalive ping timeout' التي كانت تسبب disconnect كل 70s
    """
    HELIUS_KEEPALIVE_INTERVAL = 20  # V13: رُفع من 10s — أقل ضغطاً على الاتصال
    HELIUS_JSON_PING_INTERVAL = 60  # JSON ping كل دقيقة للتأكيد
    last_json_ping = time.time()

    while True:
        await asyncio.sleep(HELIUS_KEEPALIVE_INTERVAL)
        try:
            now = time.time()
            # ── Native WebSocket ping ( JSON) ──
            try:
                pong_waiter = await ws.ping()
                await asyncio.wait_for(pong_waiter, timeout=8.0)
                logger.debug("[Helius] ✅ Native ping/pong OK")
            except asyncio.TimeoutError:
                logger.warning("[Helius] ⚠️ Native ping timeout — forcing reconnect")
                await state.wd_error("Helius native ping timeout")
                await ws.close()
                break
            except Exception:
                pass  # بعض الـ endpoints لا تدعم native ping — نستمر

            # ── JSON keepalive 60s ──────────────────────────
            if now - last_json_ping >= HELIUS_JSON_PING_INTERVAL:
                try:
                    await ws.send(json.dumps({
                        "jsonrpc": "2.0", "id": 999,
                        "method": "getSlot", "params": []
                    }))
                    last_json_ping = now
                    logger.debug("[Helius] 📤 JSON keepalive sent")
                except Exception as e:
                    logger.warning(f"[Helius] JSON keepalive failed: {e}")
                    break

            # ── ─────────────────────────────────────
            if ws_state.is_silent:
                await state.wd_error(
                    f"Helius WS silent {ws_state.silence_seconds:.0f}s — forcing reconnect"
                )
                await ws.close()
                break
        except asyncio.CancelledError:
            break
        except Exception:
            break

async def _handle_helius_msg(raw: str, state: BotState, queues: Queues, http: HttpPool):
    d = json.loads(raw)

    if d.get("id") == 999:
        return
    if isinstance(d.get("result"), int):
        logger.info("[Helius] ✅ Subscribed")
        return
    if "params" not in d:
        return

    val_obj = d["params"]["result"]["value"]
    logs    = val_obj.get("logs", [])
    sig     = val_obj.get("signature")
    if not logs or not sig:
        return

    # ── V12: Duplicate signature check (fast path) ──
    if not await spam_filter.check_signature(sig):
        return

    logs_str = " ".join(logs)
    if any(p in logs_str for p in RAYDIUM):
        platform = "raydium"
    elif JUPITER in logs_str:
        platform = "jupiter"
    else:
        return

    tx = await get_tx(sig, http, state)
    if not tx:
        return

    # ── V12: Router/internal hop detection ──────────
    all_accounts = extract_all_accounts_from_tx(tx)
    if spam_filter.is_router_hop(all_accounts):
        await spam_filter._inc("filtered_router")
        logger.debug(f"[Helius] router hop: {sig[:12]}…")
        return

    exclude = RAYDIUM | {JUPITER}
    mint    = extract_mint_from_tx(tx, exclude)
    if not mint:
        return

    wallets = extract_wallets_from_tx(tx)
    for w in wallets:
        await state.record_wallet_activity(w, mint)

    sol_amount = extract_sol_value(tx)
    sol_price  = await state.get_sol()
    value_usd  = sol_amount * sol_price

    # ── V12: SOL amount filter ───────────────────────
    if not await spam_filter.check_sol_amount(sol_amount):
        return
    if not await spam_filter.check_value_usd(value_usd):
        return

    info        = await get_token_info(mint, http, state)
    symbol      = info.get("symbol", mint[:6].upper())
    name        = info.get("name", "Unknown")
    liq         = info.get("liquidity", 0.0)
    entry_price = info.get("price", 0.0)
    age_hours   = info.get("age_hours")

    # ── V12: Symbol spam check ───────────────────────
    if not await spam_filter.check_symbol_spam(symbol):
        return

    logger.info(
        f"[{platform.upper():<8}] {symbol:<10} | {sol_amount:.3f} SOL = "
        f"${value_usd:.0f} | liq=${liq:,.0f}"
    )

    # ── Mint cooldown + burst ────────────────────────
    if not await spam_filter.check_mint_cooldown(mint):
        return
    if not await spam_filter.check_burst(mint):
        return

    # ── Standard validity ────────────────────────────
    if symbol.upper() in STABLE_COINS:
        await state.wd_inc("filtered_stable")
        return
    if liq > state.liq_max and liq > 0:
        await state.wd_inc("filtered_liq")
        logger.debug(f"[{platform}] ❌ liq ${liq:,.0f} > max ${state.liq_max:,}")
        return

    # ── VIP: Whale filter ( >= WHALE_ENTRY_MIN$) ──────────────────
    if value_usd < WHALE_ENTRY_MIN:
        await state.wd_inc("filtered_value")
        logger.debug(f"[{platform}] ❌ whale value ${value_usd:.0f} < ${WHALE_ENTRY_MIN}")
        return

    logger.info(f"[{platform.upper()}] 🐋 {symbol} ${value_usd:,.0f}")
    await queues.signals.put(
        ("buy", platform, mint, symbol, name, value_usd, liq, entry_price, age_hours)
    )

# ════════════════════════════════════════════════
#  BIRDEYE SCANNERS
# ════════════════════════════════════════════════

async def scan_birdeye_new(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    """
    V13 FIX: Birdeye New Listings Scanner
    - يجرب v3 API أولاً ثم fallback لـ v1
    - أسرع (كل 60s بدل 90s)
    - معالجة أفضل للأخطاء
    """
    if not BIRDEYE_API:
        logger.warning("[Birdeye] No API key — scanner disabled")
        return
    logger.info(f"[Birdeye] 🔑 Using API key: {BIRDEYE_API[:8]}…")
    logger.info("[Birdeye] ✅ New token scanner started (V13)")

    birdeye_seen: set = set()

    # ✅ FIX: Expanded URL list with v1 free-tier fallbacks
    # v3 requires Business plan; v1 tokenlist is available on free plan
    NEW_LISTING_URLS = [
        BIRDEYE_NEW_URL,
        "https://public-api.birdeye.so/defi/v3/token/new-listing?sort_by=created_time&sort_type=desc&limit=20",
        "https://public-api.birdeye.so/defi/token_new_listing?limit=20&sort_by=created_time&sort_type=desc",
        # ✅ Free-tier fallback: public tokenlist sorted by recent volume
        "https://public-api.birdeye.so/public/tokenlist?sort_by=v24hUSD&sort_type=desc&offset=0&limit=50&chain=solana&min_liquidity=500",
    ]

    while True:
        try:
            tokens = []
            for url in NEW_LISTING_URLS:
                r = await http.get(
                    url, "birdeye",
                    headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
                )
                if r:
                    await state.wd_set("birdeye_ok", True)
                    data_block = r.get("data", {}) or {}
                    tokens = (
                        data_block.get("items") or
                        data_block.get("tokens") or
                        (data_block if isinstance(data_block, list) else [])
                    )
                    if tokens:
                        logger.info(f"[Birdeye] 📦 Got {len(tokens)} new tokens (url={url.split('?')[0].split('/')[-1]})")
                        break
                else:
                    logger.debug(f"[Birdeye] URL failed, trying next: {url[:60]}")

            if not tokens:
                logger.warning(
                    "[Birdeye] ⚠️ All new-listing URLs returned empty — "
                    "v3 API needs Business plan. Using DexScreener/GeckoTerminal as primary source."
                )
                await state.wd_set("birdeye_ok", False)
            else:
                for token in tokens:
                    mint   = token.get("address", "") or token.get("mint", "")
                    symbol = token.get("symbol", "???")
                    name   = token.get("name", "Unknown")
                    liq    = float(token.get("liquidity", 0) or token.get("realLiquidity", 0) or 0)
                    price  = float(token.get("price", 0) or 0)
                    mc     = float(token.get("mc", 0) or token.get("marketCap", 0) or token.get("marketcap", 0) or 0)

                    if not mint or symbol.upper() in STABLE_COINS:
                        continue
                    if not await spam_filter.check_symbol_spam(symbol):
                        continue

                    async with state._birdeye_lock:
                        if mint in birdeye_seen:
                            continue
                        birdeye_seen.add(mint)

                    if liq > state.liq_max and liq > 0:
                        logger.debug(f"[Birdeye] ❌ {symbol} liq=${liq:,.0f} > max")
                        continue

                    logger.info(f"[Birdeye] 🆕 {symbol} | liq=${liq:,.0f} | mc=${mc:,.0f} | price=${price:.8f}")
                    asyncio.create_task(
                        _process_birdeye_token(mint, symbol, name, liq, price, mc, http, db, state, tg)
                    )

        except Exception as e:
            await state.wd_error(f"Birdeye scanner: {e}")
            logger.warning(f"[Birdeye] ⚠️ Scanner error: {type(e).__name__}: {e}")
        await asyncio.sleep(BIRDEYE_NEW_INTERVAL)

async def _process_birdeye_token(mint, symbol, name, liq, price, mc, http, db, state, tg):
    try:
        celeb, info, history = await asyncio.gather(
            grok_check(symbol, name, http),
            get_token_info(mint, http, state),
            db.get_history(mint),
            return_exceptions=True,
        )
        celeb   = celeb if not isinstance(celeb, Exception) else None
        info    = info if not isinstance(info, Exception) else {}
        history = history if not isinstance(history, Exception) else {
            "prev_signals": 0, "max_value": 0, "avg_value": 0,
            "last_price": 0, "last_liq": 0
        }

        ss, sn, boosts = await get_social_score(mint, info, http)

        # info
        liq_final   = info.get("liquidity", liq) or liq
        vol_24h     = info.get("volume_24h", 0.0)
        price_final = info.get("price", price) or price
        mc_final    = info.get("market_cap", mc) or mc
        age_hours   = info.get("age_hours")

        # V12 scoring for Birdeye tokens
        # value_usd = volume_24h / 24
        # Safe: avoid zero liq_final causing zero estimated_value
        estimated_value = (vol_24h / 24.0) if vol_24h > 0 else max(liq_final * 0.05, 1.0)
        score_breakdown = compute_score(
            value_usd    = estimated_value,
            liq          = liq_final,
            age_hours    = age_hours,
            volume_24h   = vol_24h,
            price_change = info.get("price_change_24h", 0.0),
            cluster      = None,
            social_score = ss,
            market_cap   = mc_final,
            boosts       = boosts,
        )

        logger.info(
            f"[Birdeye] 📊 {symbol} | score={score_breakdown.total}/100 "
            f"| liq=${liq_final:,.0f} | vol24h=${vol_24h:,.0f} "
            f"| age={age_hours}h | threshold={state.min_score}"
        )

        # ✅ — whale/vol
        risk, rlabel = calc_risk(price_final, liq_final, age_hours, history["prev_signals"], ss, None)

        liq_str   = f"{liq_final:,.0f}$" if liq_final > 0 else "N/A"
        mc_str    = f"{mc_final:,.0f}$" if mc_final > 0 else "N/A"
        price_str = f"{price_final:.8f}$" if price_final > 0 else "N/A"
        age_str   = f"⏱️ Age: <b>{age_hours}h</b>\n" if age_hours is not None else ""
        targets   = f"\n📍 Targets:\n{multiplier_targets(price_final)}" if price_final > 0 else ""
        celeb_l   = f"🎖️ Celebrity: <b>{celeb}</b>\n" if celeb else ""
        social_l  = f"📣 Social ({ss}/10): {' | '.join(sn[:2])}\n" if sn else ""

        msg = (
            f"🦅 <b>NEW TOKEN — Birdeye</b>\n{'─'*22}\n"
            f"🪙 <b>{symbol}</b>  ({name})\n{celeb_l}{age_str}"
            f"💵 Price : <b>{price_str}</b>\n"
            f"💧 Liq   : <b>{liq_str}</b>\n"
            f"📊 MC    : <b>{mc_str}</b>\n"
            f"⚠️ Risk  : <b>{rlabel}</b>\n{social_l}"
            f"{'─'*22}\n{score_breakdown.to_str()}\n{'─'*22}"
            f"{targets}\n{'─'*22}\n"
            f"<a href='https://dexscreener.com/solana/{mint}'>DexScreener</a> | "
            f"<a href='https://birdeye.so/token/{mint}?chain=solana'>Birdeye</a> | "
            f"<a href='https://solscan.io/token/{mint}'>Solscan</a>"
        )
        await tg.broadcast(msg)
        await state.wd_inc("signals_sent")
        await db.save_signal("birdeye", mint, symbol, name, estimated_value, liq_final,
                             price_final, risk, celeb, score_breakdown.total)
    except Exception as e:
        await state.wd_error(f"Birdeye token processing: {e}")

async def scan_birdeye_trending(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    if not BIRDEYE_API:
        return
    logger.info("[Birdeye] ✅ Trending scanner started (V13)")
    trending_seen: set = set()

    while True:
        await asyncio.sleep(BIRDEYE_TREND_INTERVAL)
        try:
            r = await http.get(
                BIRDEYE_TRENDING_URL, "birdeye",
                headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
            )
            if not r:
                # ✅ FIX: Use correct v1 trending endpoint as fallback (free tier)
                r = await http.get(
                    "https://public-api.birdeye.so/defi/trending_v2?limit=20&chain=solana",
                    "birdeye",
                    headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
                )
            if not r:
                continue

            data_t = r.get("data", {}) or {}
            trending_items = (
                data_t.get("items") or data_t.get("tokens") or
                (data_t if isinstance(data_t, list) else [])
            )
            for token in trending_items:
                mint   = token.get("address", "")
                symbol = token.get("symbol", "???")
                liq    = float(token.get("liquidity", 0) or 0)
                v24h   = float(token.get("v24hUSD", token.get("volumeUSD24h", token.get("volume24hUSD", 0))) or 0)

                if not mint or symbol.upper() in STABLE_COINS:
                    continue
                if not await spam_filter.check_symbol_spam(symbol):
                    continue
                if mint in trending_seen:
                    continue
                trending_seen.add(mint)
                if liq > state.liq_max and liq > 0:
                    continue

                logger.info(f"[Birdeye Trending] 🔥 {symbol} v24h=${v24h:,.0f} liq=${liq:,.0f}")
                history = await db.get_history(mint)
                info    = await get_token_info(mint, http, state)
                ss, sn, boosts = await get_social_score(mint, info, http)

                estimated_val = max(v24h / 100.0 if v24h > 0 else 0.0, liq * 0.01 if liq > 0 else 1.0)
                score_breakdown = compute_score(
                    value_usd=estimated_val, liq=liq, age_hours=None,
                    volume_24h=v24h, price_change=info.get("price_change_24h", 0),
                    cluster=None, social_score=ss,
                    market_cap=info.get("market_cap", 0), boosts=boosts,
                )
                # ✅ — = whale/vol

                social_l = f"📣 {' | '.join(sn[:2])}\n" if sn else ""
                hist_l   = f"📊 History: seen {history['prev_signals']}x\n" if history["prev_signals"] else ""

                msg = (
                    f"🔥 <b>TRENDING — Birdeye</b>\n{'─'*22}\n"
                    f"🪙 <b>{symbol}</b>  ({token.get('name','?')})\n"
                    f"💧 Liq      : <b>{liq:,.0f}$</b>\n"
                    f"📈 Vol 24h  : <b>{v24h:,.0f}$</b>\n"
                    f"{social_l}{hist_l}"
                    f"{'─'*22}\n{score_breakdown.to_str()}\n{'─'*22}\n"
                    f"<a href='https://dexscreener.com/solana/{mint}'>DexScreener</a> | "
                    f"<a href='https://birdeye.so/token/{mint}?chain=solana'>Birdeye</a>"
                )
                await tg.broadcast(msg)
        except Exception as e:
            await state.wd_error(f"Birdeye trending: {e}")

# ════════════════════════════════════════════════
#  V13 NEW: DEXSCREENER ACTIVE SCANNERS
# ════════════════════════════════════════════════

# ════════════════════════════════════════════════
#  WHALE TRACKER — DexScreener & Birdeye
# >= $1,000 :
# ════════════════════════════════════════════════

WHALE_SCAN_MIN_USD  = 1_000    # رصد حركات >= $1,000
WHALE_SCAN_INTERVAL = 15       # فحص كل 15 ثانية


async def grok_cross_verify(
    mint: str, symbol: str, name: str, whale_value: float,
    liq: float, vol_24h: float, source: str, http: HttpPool
) -> tuple[bool, str, int]:  # ✅ FIX: returns (valid, verdict, confidence 0-100)
    """
    يستخدم Grok AI للتحقق من صحة العملة المكتشفة
    عن طريق فحص بياناتها من DexScreener و Birdeye معاً.
    يُعيد (valid: bool, verdict: str)
    """
    if not GROK_API_KEY:
        return True, "Grok غير متاح", 0
    try:
        dex_data = {}
        dex_r = await http.get(
            f"https://api.dexscreener.com/latest/dex/tokens/{mint}", "dexscreener"
        )
        if dex_r and dex_r.get("pairs"):
            p = sorted(dex_r["pairs"], key=lambda x: float((x.get("liquidity") or {}).get("usd", 0)), reverse=True)[0]
            dex_data = {
                "symbol":  p.get("baseToken", {}).get("symbol", ""),
                "liq":     float((p.get("liquidity") or {}).get("usd", 0)),
                "vol_m5":  float((p.get("volume") or {}).get("m5", 0) or 0),
                "vol_h24": float((p.get("volume") or {}).get("h24", 0) or 0),
                "pc_m5":   float((p.get("priceChange") or {}).get("m5", 0) or 0),
                "pc_h24":  float((p.get("priceChange") or {}).get("h24", 0) or 0),
            }
        birdeye_data = {}
        if BIRDEYE_API:
            be_r = await http.get(
                f"https://public-api.birdeye.so/defi/token_overview?address={mint}",
                "birdeye",
                headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
            )
            if be_r:
                d = be_r.get("data", {}) or {}
                birdeye_data = {
                    "symbol":  d.get("symbol", ""),
                    "liq":     float(d.get("liquidity", 0) or 0),
                    "vol_24h": float(d.get("v24hUSD", 0) or 0),
                    "holders": int(d.get("holder", 0) or 0),
                    "mc":      float(d.get("mc", 0) or 0),
                }
        r = await http.post(
            "https://api.x.ai/v1/chat/completions", "grok",
            headers={"Authorization": f"Bearer {GROK_API_KEY}"},
            json={
                "model": "grok-2-1212",   # ✅ FIX: grok-beta deprecated → grok-2-1212
                "messages": [{"role": "user", "content": (
                    f"تحقق من صحة هذا التوكن على Solana:\n"
                    f"Symbol: {symbol} | Name: {name} | Mint: {mint[:16]}...\n"
                    f"Whale Buy: ${whale_value:,.0f} | Source: {source}\n"
                    f"DexScreener: {json.dumps(dex_data, ensure_ascii=False)}\n"
                    f"Birdeye: {json.dumps(birdeye_data, ensure_ascii=False)}\n\n"
                    f"تحقق من: (1) هل Symbol متطابق بين المنصتين؟ "
                    f"(2) هل السيولة منطقية (> $100)؟ "
                    f"(3) هل vol_m5 يدعم وجود صفقة حوت حقيقية؟ "
                    f"(4) هل pc_m5 > -30% (ليس dump)؟ "
                    f"(5) هل البيانات متسقة؟\n"
                    f'أجب بـ JSON فقط: {{"valid": true/false, "confidence": 0-100, "verdict": "سبب مختصر"}}'
                )}],
                "temperature": 0.1,
                "max_tokens": 150,
            },
        )
        if r:
            raw = r["choices"][0]["message"]["content"].strip()
            raw = raw.replace("```json", "").replace("```", "").strip()
            result  = json.loads(raw)
            valid   = bool(result.get("valid", True))
            verdict = result.get("verdict", "")
            conf    = result.get("confidence", 100)
            logger.info(f"[Grok-Verify] {'✅' if valid else '❌'} {symbol} | conf={conf}% | {verdict}")
            return valid, verdict, conf   # ✅ FIX: return confidence too
    except Exception as e:
        logger.debug(f"[Grok-Verify] error: {e}")
    return True, "تحقق Grok فشل — تم السماح", 0


async def _enrich_whale_token(
    mint: str, symbol: str, name: str,
    whale_value: float, source: str,
    http: HttpPool, db: Database, state: BotState, tg: TelegramClient,
):
    """
    معالجة حوت مكتشف من DEX/Birdeye:
    1. جلب بيانات التوكن الكاملة
    2. التحقق المتقاطع عبر Grok AI
    3. التسجيل في whale_data
    4. إرسال الإشارة
    """
    try:
        info = await get_token_info(mint, http, state)
        final_symbol = info.get("symbol") or symbol or "???"
        final_name   = info.get("name") or name or "Unknown"
        final_liq    = info.get("liquidity", 0.0) or 0.0
        final_price  = info.get("price", 0.0) or 0.0
        final_vol    = info.get("volume_24h", 0.0) or 0.0
        final_mc     = info.get("market_cap", 0.0) or 0.0
        final_pc     = info.get("price_change_24h", 0.0) or 0.0
        pc_m5        = info.get("price_change_m5", 0.0) or 0.0
        pc_h1        = info.get("price_change_h1", 0.0) or 0.0
        age_hours    = info.get("age_hours")

        if final_symbol.upper() in STABLE_COINS:
            return
        if final_liq > state.liq_max and final_liq > 0:
            return
        if pc_m5 < -25.0:
            return

        # ✅ NEW: MC sanity check — reject fake data
        if final_mc > 0 and final_liq > 0 and (final_mc / final_liq) > MAX_REALISTIC_MC_TO_LIQ_RATIO:
            logger.info(
                f"[WhaleTracker] ❌ {final_symbol} | MC/Liq={final_mc/final_liq:,.0f}x — fake data"
            )
            return
        if final_mc > MAX_MC_LOW_LIQ and final_liq < 500_000:
            logger.info(f"[WhaleTracker] ❌ {final_symbol} | MC=${final_mc/1e6:.0f}M vs liq=${final_liq:,.0f} — fake")
            return

        # ✅ NEW: Global deduplication — don't re-alert same token within 5 min
        global_key = f"sent:{mint}"
        if await _global_sent.exists(global_key):
            logger.debug(f"[WhaleTracker] ⏭️ DEDUP {final_symbol} — already sent recently")
            return
        await _global_sent.set(global_key, source)

        # whale_data DEX
        async with state._whale_lock:
            state.whale_data[mint] = {
                "entry_price": final_price,
                "entry_value": whale_value,
                "symbol":      final_symbol,
                "name":        final_name,
                "platform":    source,
            }

        logger.info(
            f"[WhaleTracker] 🐋 {source} | {final_symbol} | "
            f"${whale_value:,.0f} | liq=${final_liq:,.0f} | mint={mint[:8]}…"
        )

        # Grok
        grok_valid, grok_verdict, grok_conf = await grok_cross_verify(
            mint, final_symbol, final_name, whale_value,
            final_liq, final_vol, source, http
        )
        if not grok_valid:
            logger.warning(f"[WhaleTracker] ❌ Grok rejected {final_symbol} | {grok_verdict}")
            return

        logger.info(f"[WhaleTracker] ✅ Grok verified {final_symbol} | conf={grok_conf}% | {grok_verdict}")

        ss, sn, boosts = await get_social_score(mint, info, http)
        celeb   = await grok_check(final_symbol, final_name, http)
        history = await db.get_history(mint)
        risk, rlabel = calc_risk(final_price, final_liq, age_hours, history["prev_signals"], ss, None)

        score_breakdown = compute_score(
            value_usd    = whale_value,
            liq          = final_liq,
            age_hours    = age_hours,
            volume_24h   = final_vol,
            price_change = final_pc,
            cluster      = None,
            social_score = ss,
            market_cap   = final_mc,
            boosts       = boosts,
        )

        # ✅ FIX: Integrate Grok confidence into score as bonus
        if grok_conf >= 85:
            score_breakdown.grok_bonus = 10
        elif grok_conf >= 70:
            score_breakdown.grok_bonus = 6
        elif grok_conf >= 50:
            score_breakdown.grok_bonus = 3
        score_breakdown.grok_verdict = grok_verdict

        # ✅ FIX: Minimum score gate — don't send weak signals (score < 25)
        WHALE_MIN_SCORE = 25
        if score_breakdown.total < WHALE_MIN_SCORE:
            logger.info(
                f"[WhaleTracker] ❌ Score gate: {final_symbol} "
                f"score={score_breakdown.total}/100 < {WHALE_MIN_SCORE} — blocked"
            )
            return

        # ✅ FIX: Claude AI pre-send verification for data integrity
        if ANTHROPIC_API_KEY:
            signal_data = {
                "symbol": final_symbol, "whale_value_usd": whale_value,
                "liq_usd": final_liq, "vol_24h": final_vol,
                "price_change_24h": final_pc, "price_change_m5": pc_m5,
                "age_hours": age_hours, "market_cap": final_mc,
                "score": score_breakdown.total, "source": source,
            }
            claude_valid, claude_verdict = await ai_verify_signal(signal_data, http)
            if not claude_valid:
                logger.warning(
                    f"[WhaleTracker] ❌ Claude blocked {final_symbol}: {claude_verdict}"
                )
                return
            logger.info(f"[WhaleTracker] ✅ Claude verified {final_symbol}: {claude_verdict}")

        def _pc(v: float) -> str:
            return f"{'📈' if v >= 0 else '📉'} {v:+.1f}%"
        pc_line  = f"📊 5m {_pc(pc_m5)} | 1h {_pc(pc_h1)} | 24h {_pc(final_pc)}\n" if (pc_m5 or pc_h1) else ""
        celeb_l  = f"🎖️ Celebrity: <b>{celeb}</b>\n" if celeb else ""
        age_l    = f"⏱️ Age: <b>{age_hours:.1f}h</b>\n" if age_hours is not None else ""
        targets  = f"\n📍 Targets:\n{multiplier_targets(final_price)}" if final_price > 0 else ""
        ai_note  = f"🤖 AI Grok: {grok_verdict}\n" if grok_verdict and grok_conf > 0 else ""

        # Social mentions
        social_l = f"📣 Social ({ss}/10): {' | '.join(sn[:3])}\n" if sn else ""
        mkt_l = ""
        if history["prev_signals"] >= SOCIAL_MENTION_THRESHOLD:
            mkt_l = f"🔁 <b>ذُكرت {history['prev_signals']} مرة</b> | max=${history['max_value']:,.0f}\n"
        elif history["prev_signals"] > 0:
            mkt_l = f"📊 Seen: {history['prev_signals']}x | max=${history['max_value']:,.0f}\n"

        # ✅ NEW: Trigger line first
        trigger_line = f"🐋 <b>TRIGGER: شراء حوت ${whale_value:,.0f}$</b>"

        icon_map = {"DEX-Whale": "🔵", "Birdeye-Whale": "🦅"}
        icon = icon_map.get(source, "🐋")

        msg = (
            f"{icon} <b>WHALE DETECTED — {source}</b>\n"
            f"{'─'*22}\n"
            f"{trigger_line}\n"           # ← السبب أولاً
            f"{'─'*22}\n"
            f"🐋 <b>حوت >= ${WHALE_ENTRY_MIN:,}</b>\n"
            f"🪙 <b>{final_symbol}</b>  ({final_name})\n"
            f"{celeb_l}{age_l}"
            f"💰 Whale Buy  : <b>${whale_value:,.0f}</b>\n"
            f"💵 Price      : <b>{final_price:.8f}$</b>\n"
            f"💧 Liq        : <b>{final_liq:,.0f}$</b>\n"
            f"📈 Vol24h     : <b>{final_vol:,.0f}$</b>\n"
            f"📊 MC         : <b>{final_mc:,.0f}$</b>\n"
            f"⚠️ Risk       : <b>{rlabel}</b>\n"
            f"{pc_line}"
            f"{ai_note}"
            f"{'─'*22}\n"
            f"{score_breakdown.to_str()}\n"  # ← السكور ثانياً
            f"{'─'*22}\n"
            f"{social_l}{mkt_l}"             # ← التسويق والمنشن ثالثاً
            f"{'─'*22}"
            f"{targets}\n{'─'*22}\n"
            f"<a href='https://dexscreener.com/solana/{mint}'>DexScreener</a> | "
            f"<a href='https://birdeye.so/token/{mint}?chain=solana'>Birdeye</a> | "
            f"<a href='https://solscan.io/token/{mint}'>Solscan</a>"
        )

        await tg.broadcast(msg)
        await state.wd_inc("signals_sent")
        await db.save_signal(
            source.lower(), mint, final_symbol, final_name,
            whale_value, final_liq, final_price, risk, celeb, score_breakdown.total
        )

    except Exception as e:
        await state.wd_error(f"WhaleTracker enrich: {e}")


async def scan_dex_whale_txns(
    http: HttpPool, db: Database, state: BotState, tg: TelegramClient
):
    """
    🐋 DexScreener Whale Tracker
    يرصد تحركات >= $1,000 من أنشط الـ pairs
    ويستخرج: اسم العملة، عقدها، منصتها ثم يُرسل للبوت
    """
    logger.info("[DEX-Whale] 🐋 DexScreener whale tracker started")
    dex_whale_seen: TTLCache = TTLCache(ttl=300, maxsize=5000)

    while True:
        try:
            # pairs Solana (trending + boosted)
            urls = [
                f"{DEXSCREENER_BASE}/token-boosts/top/v1",
                f"{DEXSCREENER_BASE}/latest/dex/search?q=solana&chainIds=solana",
            ]
            for url in urls:
                r = await http.get(url, "dexscreener")
                if not r:
                    continue
                items = r if isinstance(r, list) else (r.get("pairs") or [])
                for item in items[:40]:
                    chain = (item.get("chainId") or "").lower()
                    if chain and chain != "solana":
                        continue
                    mint = (
                        item.get("tokenAddress") or
                        item.get("baseToken", {}).get("address", "")
                    )
                    if not mint:
                        continue

                    # pair
                    txn_r = await http.get(
                        f"{DEXSCREENER_BASE}/latest/dex/tokens/{mint}", "dexscreener"
                    )
                    if not txn_r or not txn_r.get("pairs"):
                        continue

                    best_p = sorted(
                        txn_r["pairs"],
                        key=lambda x: float((x.get("liquidity") or {}).get("usd", 0)),
                        reverse=True
                    )[0]

                    b       = best_p.get("baseToken", {})
                    symbol  = b.get("symbol", "???") or "???"
                    name    = b.get("name", "Unknown") or "Unknown"
                    vol_m5  = float((best_p.get("volume") or {}).get("m5", 0) or 0)
                    txns_m5 = best_p.get("txns", {}).get("m5", {})
                    buys_m5 = int(txns_m5.get("buys", 0) or 0)

                    # ✅ FIX: Whale detection logic
                    # vol_5min
                    # ( = )
                    if vol_m5 >= WHALE_ENTRY_MIN and buys_m5 > 0:
                        avg_trade = vol_m5 / buys_m5
                        # ✅ FIXED: require avg_trade (proxy for single trade) >= $300
                        # AND few buys (1-3 = likely single whale, not many small trades)
                        is_single_whale = (
                            avg_trade >= WHALE_ENTRY_MIN and buys_m5 <= 5
                        )
                        # OR: extreme volume spike even with multiple buyers
                        is_volume_whale = vol_m5 >= (WHALE_ENTRY_MIN * 10) and buys_m5 <= 10
                        is_whale = is_single_whale or is_volume_whale
                        whale_value_estimate = avg_trade if is_single_whale else vol_m5 / max(buys_m5, 1)
                        if is_whale:
                            seen_key = f"dex_whale:{mint}:{int(vol_m5)}"
                            if await dex_whale_seen.exists(seen_key):
                                continue
                            await dex_whale_seen.set(seen_key, 1)

                            asyncio.create_task(_enrich_whale_token(
                                mint, symbol, name, whale_value_estimate,
                                "DEX-Whale", http, db, state, tg
                            ))

        except Exception as e:
            await state.wd_error(f"DEX-Whale tracker: {e}")
            logger.warning(f"[DEX-Whale] ⚠️ {type(e).__name__}: {e}")

        await asyncio.sleep(WHALE_SCAN_INTERVAL)


async def scan_birdeye_whale_txns(
    http: HttpPool, db: Database, state: BotState, tg: TelegramClient
):
    """
    🦅 Birdeye Whale Tracker
    يرصد large trades >= $1,000 عبر Birdeye API
    ويستخرج: اسم العملة، عقدها، منصتها ثم يُرسل للبوت
    """
    if not BIRDEYE_API:
        logger.warning("[Birdeye-Whale] ⚠️ No Birdeye API key — whale tracker disabled")
        return

    logger.info("[Birdeye-Whale] 🦅 Birdeye whale tracker started")
    birdeye_whale_seen: TTLCache = TTLCache(ttl=300, maxsize=5000)

    while True:
        await asyncio.sleep(WHALE_SCAN_INTERVAL + 5)
        try:
            # trending
            trend_r = await http.get(
                BIRDEYE_TRENDING_URL, "birdeye",
                headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
            )
            if not trend_r:
                continue

            data_t = trend_r.get("data", {}) or {}
            trending_items = (
                data_t.get("items") or data_t.get("tokens") or
                (data_t if isinstance(data_t, list) else [])
            )

            for token in trending_items[:15]:
                mint   = token.get("address", "")
                symbol = token.get("symbol", "???") or "???"
                name   = token.get("name", "Unknown") or "Unknown"
                if not mint or symbol.upper() in STABLE_COINS:
                    continue

                #
                txn_r = await http.get(
                    f"https://public-api.birdeye.so/defi/txs/token?"
                    f"address={mint}&tx_type=buy&sort_type=desc&limit=20",
                    "birdeye",
                    headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
                )
                if not txn_r:
                    continue

                txns = (txn_r.get("data") or {}).get("items") or []
                for tx in txns:
                    #
                    trade_usd = float(
                        tx.get("volumeInUsd") or
                        tx.get("uiAmountString") or
                        tx.get("value") or 0
                    )
                    if trade_usd == 0:
                        trade_usd = float(tx.get("amount", 0) or 0) * float(tx.get("price", 0) or 0)

                    if trade_usd < WHALE_SCAN_MIN_USD:
                        continue

                    tx_hash  = tx.get("txHash", "") or tx.get("signature", "") or ""
                    seen_key = (
                        f"be_whale:{mint}:{tx_hash[:16]}" if tx_hash
                        else f"be_whale:{mint}:{int(trade_usd)}"
                    )
                    if await birdeye_whale_seen.exists(seen_key):
                        continue
                    await birdeye_whale_seen.set(seen_key, 1)

                    logger.info(
                        f"[Birdeye-Whale] 🦅 {symbol} | "
                        f"${trade_usd:,.0f} whale buy detected"
                    )
                    asyncio.create_task(_enrich_whale_token(
                        mint, symbol, name, trade_usd,
                        "Birdeye-Whale", http, db, state, tg
                    ))
                    break  # أكبر صفقة في هذه الجولة

        except Exception as e:
            await state.wd_error(f"Birdeye-Whale tracker: {e}")
            logger.warning(f"[Birdeye-Whale] ⚠️ {type(e).__name__}: {e}")


def _update_vol_velocity(mint: str, vol_5min: float) -> tuple[bool, float, float]:
    """
    Track volume velocity per mint.
    Returns (is_breakout, prev_vol, multiplier).
    Breakout = current vol is VELOCITY_MULTIPLIER times the previous reading.
    """
    now = time.time()
    prev_ts, prev_vol = _vol_velocity.get(mint, (0.0, 0.0))
    _vol_velocity[mint] = (now, vol_5min)

    if prev_vol > 0 and (now - prev_ts) <= VELOCITY_WINDOW_SECS:
        multiplier = vol_5min / prev_vol if prev_vol > 0 else 0
        is_breakout = (multiplier >= VELOCITY_MULTIPLIER and vol_5min >= 15_000)
        return is_breakout, prev_vol, round(multiplier, 1)

    return False, 0.0, 0.0


async def _process_dex_token(
    mint: str, symbol: str, name: str, liq: float, price: float,
    volume_24h: float, price_change: float, source_tag: str,
    http: HttpPool, db: Database, state: BotState, tg: TelegramClient,
    dex_seen: set,
    vol_5min: float = 0.0,   # حجم 5 دقائق الفعلي من API
):
    """معالجة token من DexScreener/GeckoTerminal/Jupiter — VIP Filter"""
    try:
        async with state._birdeye_lock:
            key = f"{source_tag}:{mint}"
            if key in dex_seen:
                return
            dex_seen.add(key)

        if symbol.upper() in STABLE_COINS:
            return
        if not await spam_filter.check_symbol_spam(symbol):
            return

        # ── ──────────────────────────────────
        info = await get_token_info(mint, http, state)
        final_liq    = info.get("liquidity", liq) or liq
        final_price  = info.get("price", price) or price
        final_vol    = info.get("volume_24h", volume_24h) or volume_24h
        final_pc     = info.get("price_change_24h", price_change) or price_change
        final_mc     = info.get("market_cap", 0.0)
        age_hours    = info.get("age_hours")
        # m5 info scanner
        info_vol_m5  = info.get("volume_m5", 0.0)
        pc_m5        = info.get("price_change_m5", 0.0)   # تغيير السعر في 5 دقائق
        pc_h1        = info.get("price_change_h1", 0.0)   # تغيير السعر في ساعة

        # ── VIP FILTER 1: ────────────────────────────────────────
        # 300,000$
        if final_liq > state.liq_max and final_liq > 0:
            logger.debug(f"[{source_tag}] ❌ {symbol} liq=${final_liq:,.0f} > max ${state.liq_max:,}")
            return
        # (token )
        if final_liq > 0 and final_liq < DEX_LIQ_MIN:
            logger.debug(f"[{source_tag}] ❌ {symbol} liq=${final_liq:.0f} < min")
            return

        # ── VIP FILTER 1.5: ────────────────────────
        # 5 → dump
        if pc_m5 < -25.0:
            logger.info(
                f"[{source_tag}] ❌ SKIP {symbol} | 5min_pc={pc_m5:.1f}% (dumping) "
                f"| liq=${final_liq:,.0f}"
            )
            return

        # ── VIP FILTER 2: 5min activity (real data only — no estimates) ────────
        vol_5min_real = info_vol_m5 or vol_5min   # real number from API

        # Ultra-Fresh: lower thresholds for tokens < ULTRA_FRESH_MINUTES old
        is_ultra_fresh = (age_hours is not None and age_hours < ULTRA_FRESH_MINUTES / 60.0)
        eff_whale_min  = ULTRA_FRESH_WHALE_MIN if is_ultra_fresh else WHALE_ENTRY_MIN
        eff_vol_min    = ULTRA_FRESH_VOL_MIN   if is_ultra_fresh else DEX_5MIN_VALUE_MIN

        if vol_5min_real > 0:
            # Volume Velocity: detect 3x spike even if below threshold
            vel_breakout, prev_vol, vel_mult = _update_vol_velocity(mint, vol_5min_real)

            passes_volume = vol_5min_real >= eff_vol_min

            # Check whale confirmed by Helius/Pump
            async with state._whale_lock:
                helius_entry = state.whale_data.get(mint)

            if helius_entry:
                whale_val    = helius_entry.get("entry_value", 0)
                passes_whale = whale_val >= eff_whale_min
            else:
                passes_whale = False
                whale_val    = 0.0

            if not passes_volume and not passes_whale and not vel_breakout:
                logger.info(
                    f"[{source_tag}] ❌ SKIP {symbol} | vol_5min=${vol_5min_real:,.0f} "
                    f"(need >=${eff_vol_min:,} OR whale >=${eff_whale_min}) "
                    f"| liq=${final_liq:,.0f}"
                )
                return

            vol_5min_actual = vol_5min_real

            # Trigger label (priority: velocity > whale > volume)
            if vel_breakout and not passes_volume:
                trigger      = f"🚀 Vol Breakout {vel_mult:.0f}x spike: ~${vol_5min_actual:,.0f}"
                trigger_line = (
                    f"🚀 <b>TRIGGER: Volume Breakout {vel_mult:.0f}x!</b>\n"
                    f"   ${prev_vol:,.0f} → ${vol_5min_actual:,.0f} in &lt;60s"
                )
            elif passes_whale:
                trigger      = f"🐋 Whale Entry: ${whale_val:,.0f}"
                trigger_line = f"🐋 <b>TRIGGER: Whale Buy ${whale_val:,.0f}$</b>"
            else:
                fresh_tag    = " 🔥 Ultra-Fresh!" if is_ultra_fresh else ""
                trigger      = f"📈 Vol Spike: ~${vol_5min_actual:,.0f}{fresh_tag}"
                trigger_line = f"⚡ <b>TRIGGER: Vol Spike ${vol_5min_actual:,.0f}${fresh_tag}</b>"

        else:
            # vol_5min → ( = Helius/Pump)
            logger.info(
                f"[{source_tag}] ❌ SKIP {symbol} | no real vol_5min data "
                f"(whale detection = Helius/Pump only) | liq=${final_liq:,.0f}"
            )
            return
            vol_5min_actual = 0.0  # unreachable

        # ✅ NEW: — MC/Liq ratio
        if final_mc > 0 and final_liq > 0:
            mc_liq_ratio = final_mc / final_liq
            if mc_liq_ratio > MAX_REALISTIC_MC_TO_LIQ_RATIO:
                logger.info(
                    f"[{source_tag}] ❌ SKIP {symbol} | MC/Liq={mc_liq_ratio:,.0f}x "
                    f"(MC=${final_mc:,.0f} Liq=${final_liq:,.0f}) — fake data"
                )
                return
        if final_mc > MAX_MC_LOW_LIQ and final_liq < 500_000:
            logger.info(
                f"[{source_tag}] ❌ SKIP {symbol} | MC=${final_mc/1e6:.0f}M too high "
                f"vs liq=${final_liq:,.0f} — likely fake"
            )
            return

        # ✅ NEW: vol_5min > vol_24h = →
        if vol_5min_actual > 0 and final_vol > 0 and vol_5min_actual > final_vol * 1.5:
            logger.info(
                f"[{source_tag}] ❌ SKIP {symbol} | vol5min=${vol_5min_actual:,.0f} "
                f"> vol24h=${final_vol:,.0f} — impossible data, likely Gecko bug"
            )
            return

        # ✅ NEW: Global cross-scanner deduplication
        global_key = f"sent:{mint}"
        if await _global_sent.exists(global_key):
            logger.debug(f"[{source_tag}] ⏭️ DEDUP {symbol} — already sent recently")
            return
        await _global_sent.set(global_key, source_tag)

        logger.info(
            f"[{source_tag}] ✅ PASS {symbol} | {trigger} "
            f"| liq=${final_liq:,.0f} | vol24h=${final_vol:,.0f}"
        )

        ss, sn, boosts = await get_social_score(mint, info, http)
        history = await db.get_history(mint)
        celeb = await grok_check(symbol, name, http)
        risk, rlabel = calc_risk(final_price, final_liq, age_hours, history["prev_signals"], ss, None)

        # estimated_val scoring
        estimated_val = vol_5min_actual if vol_5min_actual > 0 else float(WHALE_ENTRY_MIN)
        score_breakdown = compute_score(
            value_usd=estimated_val, liq=final_liq, age_hours=age_hours,
            volume_24h=final_vol, price_change=final_pc,
            cluster=None, social_score=ss,
            market_cap=final_mc, boosts=boosts,
        )

        icon_map = {
            "DEX-New": "🔵", "DEX-Boost": "🚀", "DEX-Trend": "📈",
            "Gecko-New": "🦎", "Gecko-Trend": "🦎", "Jupiter": "🟠"
        }
        icon = icon_map.get(source_tag, "🔵")

        platform_names = []
        if source_tag.startswith("DEX"):
            platform_names.append("DexScreener")
        elif source_tag.startswith("Gecko"):
            platform_names.append("GeckoTerminal")
        elif source_tag == "Jupiter":
            platform_names.append("Jupiter")
        if info.get("dex"):
            dn = info["dex"].title()
            if dn not in platform_names:
                platform_names.append(dn)
        platforms_str = " | ".join(platform_names) if platform_names else source_tag

        celeb_l  = f"🎖️ Celebrity: <b>{celeb}</b>\n" if celeb else ""
        age_l    = f"⏱️ Age: <b>{age_hours:.1f}h</b>\n" if age_hours is not None else ""
        targets  = f"\n📍 Targets:\n{multiplier_targets(final_price)}" if final_price > 0 else ""

        def _pc(v: float) -> str:
            return f"{'📈' if v >= 0 else '📉'} {v:+.1f}%"
        pc_line = f"📊 5m {_pc(pc_m5)} | 1h {_pc(pc_h1)} | 24h {_pc(final_pc)}\n" if (pc_m5 or pc_h1) else ""

        # ✅ NEW: Social mentions line ( )
        social_l = ""
        if sn:
            social_l = f"📣 Social ({ss}/10): {' | '.join(sn[:3])}\n"
        mkt_l = ""
        if history["prev_signals"] >= SOCIAL_MENTION_THRESHOLD:
            mkt_l = f"🔁 <b>ذُكرت {history['prev_signals']} مرة</b> | max=${history['max_value']:,.0f}\n"
        elif history["prev_signals"] > 0:
            mkt_l = f"📊 Seen: {history['prev_signals']}x | max=${history['max_value']:,.0f}\n"

        # ✅ NEW: Message format — TRIGGER FIRST, then token info, then score, then social
        msg = (
            f"{icon} <b>{source_tag} — Proven Solana Alpha System</b>\n"
            f"{'─'*22}\n"
            f"{trigger_line}\n"     # ← السبب أولاً
            f"{'─'*22}\n"
            f"🪙 <b>{symbol}</b>  ({name})\n"
            f"🏪 Platforms: <b>{platforms_str}</b>\n"
            f"{celeb_l}{age_l}"
            f"💵 Price : <b>{final_price:.8f}$</b>\n"
            f"💧 Liq   : <b>{final_liq:,.0f}$</b>\n"
            f"📈 Vol24h: <b>{final_vol:,.0f}$</b>\n"
            f"⚡ {trigger}\n"
            f"{pc_line}"
            f"📊 MC    : <b>{final_mc:,.0f}$</b>\n"
            f"⚠️ Risk  : <b>{rlabel}</b>\n"
            f"{'─'*22}\n"
            f"{score_breakdown.to_str()}\n"   # ← السكور ثانياً
            f"{'─'*22}\n"
            f"{social_l}{mkt_l}"              # ← التسويق والمنشن ثالثاً
            f"{'─'*22}"
            f"{targets}\n{'─'*22}\n"
            f"<a href='https://dexscreener.com/solana/{mint}'>DexScreener</a> | "
            f"<a href='https://birdeye.so/token/{mint}?chain=solana'>Birdeye</a> | "
            f"<a href='https://solscan.io/token/{mint}'>Solscan</a>"
        )

        # ── AI AGENT: ───────────────
        ai_valid, ai_verdict = await ai_verify_signal({
            "symbol": symbol,      "source": source_tag,
            "price": final_price,  "liq": final_liq,
            "vol_24h": final_vol,  "vol_5min": vol_5min_actual,
            "market_cap": final_mc, "age_hours": age_hours,
            "pc_m5": pc_m5,        "pc_h1": pc_h1,
            "pc_24h": final_pc,    "trigger": trigger,
            "score": score_breakdown.total,
        }, http)
        if not ai_valid:
            logger.warning(f"[AI-Agent] ❌ BLOCKED {symbol} | {ai_verdict}")
            return

        await tg.broadcast(msg)
        await state.wd_inc("signals_sent")
        await db.save_signal(source_tag.lower(), mint, symbol, name,
                            estimated_val, final_liq, final_price, risk, celeb, score_breakdown.total)
        logger.info(f"✅ SIGNAL | {source_tag:<12} | {symbol:<10} | {trigger} | liq=${final_liq:,.0f}")
    except Exception as e:
        await state.wd_error(f"{source_tag} token process: {e}")


async def scan_dexscreener_new_pairs(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    """
    V13 NEW: DexScreener New Token Profiles Scanner
    يراقب أحدث التوكنات المُدرجة على DexScreener — بدون API key
    """
    logger.info("[DEX-New] ✅ DexScreener new pairs scanner started")
    dex_seen: set = set()

    # endpoints
    ENDPOINTS = [
        f"{DEXSCREENER_BASE}/token-profiles/latest/v1",
        f"{DEXSCREENER_BASE}/latest/dex/search?q=solana&chainIds=solana",
    ]

    while True:
        try:
            for url in ENDPOINTS:
                r = await http.get(url, "dexscreener")
                if not r:
                    continue

                # token-profiles/latest/v1 list
                items = r if isinstance(r, list) else (r.get("pairs") or r.get("data") or [])
                if not items:
                    continue

                sol_count = 0
                for item in items[:30]:
                    # Solana
                    chain = (item.get("chainId") or item.get("chain", "")).lower()
                    if chain and chain != "solana":
                        continue

                    mint   = (item.get("tokenAddress") or item.get("baseToken", {}).get("address", ""))
                    symbol = (item.get("symbol") or item.get("baseToken", {}).get("symbol", ""))
                    name   = (item.get("name") or item.get("baseToken", {}).get("name", ""))
                    liq    = float((item.get("liquidity") or {}).get("usd", 0) if isinstance(item.get("liquidity"), dict) else item.get("liquidity", 0) or 0)
                    price  = float(item.get("priceUsd", 0) or 0)
                    vol24  = float((item.get("volume") or {}).get("h24", 0) if isinstance(item.get("volume"), dict) else item.get("volume24h", 0) or 0)
                    vol5   = float((item.get("volume") or {}).get("m5", 0) if isinstance(item.get("volume"), dict) else 0)
                    pc24   = float((item.get("priceChange") or {}).get("h24", 0) if isinstance(item.get("priceChange"), dict) else 0)

                    if not mint:
                        continue

                    # ── FIX: symbol → DexScreener ──
                    if not symbol or symbol == "???":
                        token_r = await http.get(
                            f"{DEXSCREENER_BASE}/latest/dex/tokens/{mint}", "dexscreener"
                        )
                        if token_r and token_r.get("pairs"):
                            best_p = sorted(
                                token_r["pairs"],
                                key=lambda x: float((x.get("liquidity") or {}).get("usd", 0)),
                                reverse=True
                            )[0]
                            b = best_p.get("baseToken", {})
                            symbol = b.get("symbol", "") or symbol
                            name   = b.get("name", "") or name
                            if not liq:
                                liq   = float((best_p.get("liquidity") or {}).get("usd", 0))
                            if not price:
                                price = float(best_p.get("priceUsd") or 0)
                            if not vol24:
                                vol24 = float((best_p.get("volume") or {}).get("h24", 0))
                            if not vol5:
                                vol5  = float((best_p.get("volume") or {}).get("m5", 0) or 0)

                    symbol = symbol or "???"
                    name   = name or "Unknown"

                    if not symbol or symbol == "???":
                        continue

                    sol_count += 1
                    asyncio.create_task(_process_dex_token(
                        mint, symbol, name, liq, price, vol24, pc24,
                        "DEX-New", http, db, state, tg, dex_seen,
                        vol_5min=vol5,
                    ))

                if sol_count > 0:
                    logger.info(f"[DEX-New] 📦 Processing {sol_count} Solana pairs")
                    break  # نجح — لا نحتاج URL الثاني

        except Exception as e:
            await state.wd_error(f"DEX-New scanner: {e}")
            logger.warning(f"[DEX-New] ⚠️ {type(e).__name__}: {e}")

        await asyncio.sleep(DEX_NEW_PAIRS_INTERVAL)


async def scan_dexscreener_boosted(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    """
    V13 NEW: DexScreener Boosted Tokens Scanner
    يراقب التوكنات التي تلقت boosts — مؤشر قوي على الاهتمام
    """
    logger.info("[DEX-Boost] ✅ DexScreener boosted scanner started")
    dex_seen: set = set()

    BOOST_URLS = [
        f"{DEXSCREENER_BASE}/token-boosts/latest/v1",
        f"{DEXSCREENER_BASE}/token-boosts/top/v1",
    ]

    while True:
        try:
            for url in BOOST_URLS:
                r = await http.get(url, "dexscreener")
                if not r:
                    continue

                items = r if isinstance(r, list) else []
                sol_items = [i for i in items if (i.get("chainId") or "").lower() == "solana"]

                if not sol_items:
                    continue

                logger.info(f"[DEX-Boost] 🚀 {len(sol_items)} boosted Solana tokens")
                for item in sol_items[:20]:
                    mint   = item.get("tokenAddress", "")
                    amount = int(item.get("amount", 0) or 0)
                    if not mint or amount < 1:
                        continue

                    # DexScreener
                    token_r = await http.get(
                        f"{DEXSCREENER_BASE}/latest/dex/tokens/{mint}", "dexscreener"
                    )
                    symbol, name, liq, price, vol24, pc24 = "???", "Unknown", 0.0, 0.0, 0.0, 0.0
                    if token_r and token_r.get("pairs"):
                        p = sorted(
                            token_r["pairs"],
                            key=lambda x: float((x.get("liquidity") or {}).get("usd", 0)),
                            reverse=True
                        )[0]
                        b = p.get("baseToken", {})
                        symbol = b.get("symbol", "???")
                        name   = b.get("name", "Unknown")
                        liq    = float((p.get("liquidity") or {}).get("usd", 0))
                        price  = float(p.get("priceUsd") or 0)
                        vol24  = float((p.get("volume") or {}).get("h24", 0))
                        vol5   = float((p.get("volume") or {}).get("m5", 0) or 0)
                        pc24   = float((p.get("priceChange") or {}).get("h24", 0))

                    logger.info(f"[DEX-Boost] 🚀 {symbol} | boosts={amount} | liq=${liq:,.0f}")
                    asyncio.create_task(_process_dex_token(
                        mint, symbol, name, liq, price, vol24, pc24,
                        "DEX-Boost", http, db, state, tg, dex_seen,
                        vol_5min=vol5,
                    ))
                break

        except Exception as e:
            await state.wd_error(f"DEX-Boost scanner: {e}")

        await asyncio.sleep(DEX_BOOSTED_INTERVAL)


async def scan_gecko_new_pools(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    """
    V13 NEW: GeckoTerminal New Pools Scanner (مجاني — بدون API key)
    يراقب أحدث pools على Solana في GeckoTerminal
    """
    logger.info("[Gecko-New] ✅ GeckoTerminal new pools scanner started (FREE)")
    gecko_seen: set = set()

    while True:
        try:
            r = await http.get(
                f"{GECKO_BASE}/networks/solana/new_pools?page=1",
                "gecko",
                headers=GECKO_HEADERS,
            )
            if r:
                pools = r.get("data", [])
                logger.info(f"[Gecko-New] 🦎 {len(pools)} new Solana pools")

                for pool in pools[:25]:
                    attrs = pool.get("attributes", {})
                    rels  = pool.get("relationships", {})

                    mint = ""
                    base_token = rels.get("base_token", {}).get("data", {})
                    if base_token:
                        token_id = base_token.get("id", "")
                        # GeckoTerminal format: "solana_MINT"
                        if "_" in token_id:
                            mint = token_id.split("_", 1)[1]

                    if not mint:
                        continue

                    # GeckoTerminal pool name "MYTOKEN / SOL" —
                    pool_name = attrs.get("name", "Unknown")
                    if " / " in pool_name:
                        raw_sym = pool_name.split(" / ")[0].strip()
                    else:
                        raw_sym = pool_name.strip()
                    name   = raw_sym[:60] or "Unknown"
                    # DexScreener
                    symbol = raw_sym[:20] or "???"
                    # → DexScreener
                    if not symbol or symbol == "???" or len(symbol) > 12 or " " in symbol:
                        token_r = await http.get(
                            f"{DEXSCREENER_BASE}/latest/dex/tokens/{mint}", "dexscreener"
                        )
                        if token_r and token_r.get("pairs"):
                            best_p = sorted(
                                token_r["pairs"],
                                key=lambda x: float((x.get("liquidity") or {}).get("usd", 0)),
                                reverse=True
                            )[0]
                            b = best_p.get("baseToken", {})
                            if b.get("symbol"):
                                symbol = b["symbol"]
                            if b.get("name"):
                                name = b["name"]
                    liq    = float(attrs.get("reserve_in_usd", 0) or 0)
                    price  = float(attrs.get("base_token_price_usd", 0) or 0)
                    vol24  = float(attrs.get("volume_usd", {}).get("h24", 0) or 0)
                    vol5   = float(attrs.get("volume_usd", {}).get("m5",  0) or 0)
                    pc24   = float(attrs.get("price_change_percentage", {}).get("h24", 0) or 0)

                    if liq < 500:
                        continue

                    asyncio.create_task(_process_dex_token(
                        mint, symbol, name, liq, price, vol24, pc24,
                        "Gecko-New", http, db, state, tg, gecko_seen,
                        vol_5min=vol5,
                    ))

        except Exception as e:
            await state.wd_error(f"Gecko-New scanner: {e}")
            logger.warning(f"[Gecko-New] ⚠️ {type(e).__name__}: {e}")

        await asyncio.sleep(GECKO_NEW_INTERVAL)


async def scan_gecko_trending(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    """
    V13 NEW: GeckoTerminal Trending Pools (مجاني)
    يراقب أكثر pools نشاطاً على Solana
    """
    logger.info("[Gecko-Trend] ✅ GeckoTerminal trending scanner started (FREE)")
    gecko_trend_seen: set = set()

    while True:
        await asyncio.sleep(GECKO_TRENDING_INTERVAL)
        try:
            r = await http.get(
                f"{GECKO_BASE}/networks/solana/trending_pools?page=1",
                "gecko",
                headers=GECKO_HEADERS,
            )
            if not r:
                continue

            pools = r.get("data", [])
            logger.info(f"[Gecko-Trend] 🔥 {len(pools)} trending Solana pools")

            for pool in pools[:20]:
                attrs = pool.get("attributes", {})
                rels  = pool.get("relationships", {})

                mint = ""
                base_token = rels.get("base_token", {}).get("data", {})
                if base_token:
                    token_id = base_token.get("id", "")
                    if "_" in token_id:
                        mint = token_id.split("_", 1)[1]

                if not mint:
                    continue

                pool_name = attrs.get("name", "Unknown")
                if " / " in pool_name:
                    raw_sym = pool_name.split(" / ")[0].strip()
                else:
                    raw_sym = pool_name.strip()
                name   = raw_sym[:60] or "Unknown"
                symbol = raw_sym[:20] or "???"
                if not symbol or symbol == "???" or len(symbol) > 12 or " " in symbol:
                    token_r = await http.get(
                        f"{DEXSCREENER_BASE}/latest/dex/tokens/{mint}", "dexscreener"
                    )
                    if token_r and token_r.get("pairs"):
                        best_p = sorted(
                            token_r["pairs"],
                            key=lambda x: float((x.get("liquidity") or {}).get("usd", 0)),
                            reverse=True
                        )[0]
                        b = best_p.get("baseToken", {})
                        if b.get("symbol"):
                            symbol = b["symbol"]
                        if b.get("name"):
                            name = b["name"]
                liq   = float(attrs.get("reserve_in_usd", 0) or 0)
                price = float(attrs.get("base_token_price_usd", 0) or 0)
                vol24 = float(attrs.get("volume_usd", {}).get("h24", 0) or 0)
                vol5  = float(attrs.get("volume_usd", {}).get("m5",  0) or 0)
                pc24  = float(attrs.get("price_change_percentage", {}).get("h24", 0) or 0)

                txns_24h = attrs.get("transactions", {}).get("h24", {})
                total_txns = int(txns_24h.get("buys", 0) or 0) + int(txns_24h.get("sells", 0) or 0)
                if total_txns < 50:
                    continue

                asyncio.create_task(_process_dex_token(
                    mint, symbol, name, liq, price, vol24, pc24,
                    "Gecko-Trend", http, db, state, tg, gecko_trend_seen,
                    vol_5min=vol5,
                ))

        except Exception as e:
            await state.wd_error(f"Gecko-Trend scanner: {e}")


async def scan_jupiter_new_tokens(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    """
    V13 NEW: Jupiter New/Community Tokens Scanner
    يراقب التوكنات المُضافة حديثاً لـ Jupiter DEX
    """
    logger.info("[Jupiter] ✅ Jupiter new tokens scanner started")
    jupiter_seen: set = set()
    last_mints: set = set()

    while True:
        try:
            r = await http.get(JUPITER_TOKENS_URL, "jupiter")
            if not r:
                await asyncio.sleep(JUPITER_SCAN_INTERVAL)
                continue

            tokens = r if isinstance(r, list) else []
            current_mints = set()

            for token in tokens:
                mint   = token.get("address", "")
                symbol = token.get("symbol", "???")
                name   = token.get("name", "Unknown")

                if not mint:
                    continue
                current_mints.add(mint)

                # tokens ( scan )
                if mint in last_mints:
                    continue
                if mint in jupiter_seen:
                    continue

                if symbol.upper() in STABLE_COINS:
                    continue

                logger.info(f"[Jupiter] 🆕 New token: {symbol} ({mint[:8]}…)")
                asyncio.create_task(_process_dex_token(
                    mint, symbol, name, 0.0, 0.0, 0.0, 0.0,
                    "Jupiter", http, db, state, tg, jupiter_seen
                ))

            if last_mints:
                new_count = len(current_mints - last_mints)
                if new_count > 0:
                    logger.info(f"[Jupiter] 📦 {new_count} new tokens detected")
            last_mints = current_mints

        except Exception as e:
            await state.wd_error(f"Jupiter scanner: {e}")
            logger.warning(f"[Jupiter] ⚠️ {type(e).__name__}: {e}")

        await asyncio.sleep(JUPITER_SCAN_INTERVAL)


# ════════════════════════════════════════════════
#  SILENCE MONITOR
# ════════════════════════════════════════════════

async def silence_monitor(state: BotState, tg: TelegramClient):
    warned = {"pump": False, "helius": False}
    while True:
        await asyncio.sleep(30)
        try:
            for ws_state, key in [(state.ws_pump, "pump"), (state.ws_helius, "helius")]:
                if ws_state.state == ConnState.CONNECTED and ws_state.is_silent:
                    if not warned[key]:
                        warned[key] = True
                        msg = (
                            f"⚠️ <b>{key.capitalize()} Feed Silent</b>\n"
                            f"Silence: {ws_state.silence_seconds:.0f}s\n"
                            f"Reconnects: {ws_state.total_reconnects}"
                        )
                        await tg.send(ADMIN_ID, msg)
                        await state.wd_error(f"{key} silent {ws_state.silence_seconds:.0f}s")
                elif ws_state.state == ConnState.CONNECTED and not ws_state.is_silent:
                    warned[key] = False
        except Exception as e:
            logger.error(f"[SilenceMonitor] {e}")

# ════════════════════════════════════════════════
#  WATCHDOG
# ════════════════════════════════════════════════

async def check_apis(http: HttpPool, state: BotState) -> dict:
    results = {}

    r = await http.get(f"https://api.telegram.org/bot{TOKEN}/getMe", "telegram")
    results["Telegram"] = r is not None
    await state.wd_set("telegram_ok", results["Telegram"])

    r = await http.get(
        "https://api.dexscreener.com/latest/dex/tokens/So11111111111111111111111111111111111111112",
        "dexscreener",
    )
    results["DexScreener"] = r is not None
    await state.wd_set("dexscreener_ok", results["DexScreener"])

    if HELIUS_API:
        r = await http.post(
            get_helius_url(), "helius_rpc",
            json={"jsonrpc": "2.0", "id": 1, "method": "getHealth"}
        )
        ok = r is not None and "result" in r
        results["Helius"] = ok
        await state.wd_set("helius_rpc_ok", ok)

    if BIRDEYE_API:
        # V13 FIX: v3 fallback v1
        birdeye_ok = False
        for be_url in [
            BIRDEYE_TRENDING_URL,
            "https://public-api.birdeye.so/defi/token_new_listing?limit=1",
        ]:
            r = await http.get(
                be_url, "birdeye",
                headers={"X-API-KEY": BIRDEYE_API, "x-chain": "solana"},
            )
            if r is not None:
                birdeye_ok = True
                break
        results["Birdeye"] = birdeye_ok
        await state.wd_set("birdeye_ok", birdeye_ok)

    sol = await state.get_sol()
    results["SOL Price"] = sol > 10
    return results

async def run_watchdog(http: HttpPool, db: Database, state: BotState, tg: TelegramClient):
    last_count = 0
    warned     = False

    while True:
        await asyncio.sleep(120)
        try:
            api_r  = await check_apis(http, state)
            issues = [k for k, v in api_r.items() if not v]
            now    = time.time()

            async with state._wd_lock:
                sent   = state.watchdog["signals_sent"]
                uptime = now - state.watchdog["start_time"]
                pump_sil  = state.ws_pump.silence_seconds
                heli_sil  = state.ws_helius.silence_seconds

            alerts = []
            if issues:
                alerts.append(f"❌ API issues: {', '.join(issues)}")
            if pump_sil > WS_SILENCE_PUMP:
                alerts.append(f"⚠️ Pump silent {int(pump_sil)}s | reconnects: {state.ws_pump.total_reconnects}")
            if heli_sil > WS_SILENCE_HELIUS:
                alerts.append(f"⚠️ Helius silent {int(heli_sil)}s | reconnects: {state.ws_helius.total_reconnects}")

            # Pump feed health alert
            pump_health = state.watchdog.get("pump_health_score", 100)
            if pump_health < 50:
                mpm = state.watchdog.get("pump_msgs_per_min", 0)
                last_reason = state.watchdog.get("pump_disconnect_reason", "—")
                alerts.append(
                    f"🔴 Pump feed health: {pump_health}/100\n"
                    f"  mpm={mpm} | last_disconnect={last_reason}\n"
                    f"  → /pumpmonitor للتفاصيل"
                )

            if uptime > 600 and sent == 0 and not warned:
                warned = True
                alerts.append(
                    f"⚠️ No signals in 10min!\n"
                    f"Score threshold: {state.min_score}/100\n"
                    f"Try /setscore 50 or /setwhale 100"
                )
            if sent > last_count:
                if last_count > 0:
                    logger.info(f"[WD] {sent-last_count} new signals")
                last_count = sent
                warned = False

            if alerts:
                await tg.send(ADMIN_ID, "🔍 <b>WATCHDOG ALERT</b>\n\n" + "\n".join(alerts) + "\n\n/diagnostic")
        except Exception as e:
            logger.error(f"[WD] {e}")

async def build_report(state: BotState, db: Database) -> str:
    async with state._wd_lock:
        w = dict(state.watchdog)
    now  = time.time()
    up   = int(now - w["start_time"])
    h, m, s_val = up//3600, (up%3600)//60, up%60
    sol  = await state.get_sol()
    top  = await db.top_tokens(3)
    spam = await spam_filter.get_stats()

    top_lines = ""
    if top:
        top_lines = "\n<b>TOP 24h:</b>\n"
        for t in top:
            top_lines += f"  {t['symbol']} | {t['count']}x | max=${t['max_val']:,.0f} | score={t.get('max_score',0)}\n"

    # Pump feed health
    h_score = w.get("pump_health_score", 0)
    h_emoji = pump_monitor.health_emoji()
    pump_health_lines = "\n".join([
        "",
        f"<b>📡 PUMP FEED HEALTH: {h_emoji} {h_score}/100</b>",
        f"  Msgs/min     : {w.get('pump_msgs_per_min', 0)}",
        f"  Last msg ago : {w.get('pump_last_msg_ago', 0):.1f}s",
        f"  Avg latency  : {w.get('pump_avg_latency_ms') or '—'}ms",
        f"  Total frames : {w.get('pump_total_frames', 0)}",
        f"  Data recv    : {w.get('pump_frame_bytes_kb', 0):.1f} KB",
        f"  Last discnct : {w.get('pump_disconnect_reason') or '—'}",
    ])

    return "\n".join([
        "<b>📊 WATCHDOG DIAGNOSTIC</b>",
        f"⏱ Uptime: {h}h {m}m {s_val}s",
        f"💵 SOL: {sol:.2f}$",
        f"🎯 Min Score: {state.min_score}/100",
        "",
        "<b>CONNECTIONS:</b>",
        f"Pump.fun : {'✅' if w['pump_connected'] else '❌'} | "
        f"state={state.ws_pump.state.value} | "
        f"subscribed={'✅' if state.ws_pump.subscribed else '❌'} | "
        f"endpoint={state.ws_pump.endpoint_idx % len(PUMP_WS_ENDPOINTS)} | "
        f"reconnects={state.ws_pump.total_reconnects}",
        f"Helius   : {'✅' if w['helius_connected'] else '❌'} | "
        f"state={state.ws_helius.state.value} | reconnects={state.ws_helius.total_reconnects}",
        pump_health_lines,
        "",
        "<b>APIs:</b>",
        f"Telegram    : {'✅' if w['telegram_ok'] else '❌'}",
        f"Helius RPC  : {'✅' if w['helius_rpc_ok'] else '❌'}",
        f"DexScreener : {'✅' if w['dexscreener_ok'] else '❌'}",
        f"Birdeye     : {'✅' if w['birdeye_ok'] else '❌'} {'(no key)' if not BIRDEYE_API else ''}",
        f"GeckoTerminal: ✅ (مجاني — لا يحتاج key)",
        f"Jupiter     : ✅",
        f"SOL Price   : {'✅' if w['sol_ok'] else '⚠️ default'}",
        "",
        "<b>SIGNALS:</b>",
        f"Sent:                {w['signals_sent']}",
        f"Rejected (score):    {w.get('signals_rejected', 0)}",
        f"Filtered (value):    {w['filtered_value']}",
        f"Filtered (liq):      {w['filtered_liq']}",
        f"Filtered (stable):   {w['filtered_stable']}",
        f"Filtered (cooldown): {w['filtered_cooldown']}",
        "",
        "<b>SPAM FILTER V12:</b>",
        f"Zero SOL:      {spam.get('filtered_zero_sol', 0)}",
        f"Micro trade:   {spam.get('filtered_micro_trade', 0)}",
        f"Dup sig:       {spam.get('filtered_duplicate_sig', 0)}",
        f"Router hop:    {spam.get('filtered_router', 0)}",
        f"Spam symbol:   {spam.get('filtered_spam_symbol', 0)}",
        f"Cooldown:      {spam.get('filtered_cooldown', 0)}",
        f"Burst:         {spam.get('filtered_burst', 0)}",
        f"Passed:        {spam.get('passed', 0)}",
        top_lines,
    ])

# ════════════════════════════════════════════════
#  TELEGRAM BOT POLLING
# ════════════════════════════════════════════════

# ════════════════════════════════════════════════════════════════
#  BILINGUAL SYSTEM  (Arabic / English)
#  - _USER_LANG stores preference per user_id
#  - t(uid, key) returns the correct string
#  - /language command or inline button to switch
# ════════════════════════════════════════════════════════════════

_USER_LANG: dict[int, str] = {}   # user_id → "ar" | "en"

def get_lang(uid: int) -> str:
    """Return user's chosen language (default: Arabic)."""
    return _USER_LANG.get(uid, "ar")

# ── String table ─────────────────────────────────────────────────────────────
_STR: dict[str, dict[str, str]] = {

    # ── Welcome ──────────────────────────────────────────────────────────────
    "welcome": {
        "ar": (
            "👋 <b>Proven Solana Alpha System</b>\n"
            "╔══════════════════════════╗\n"
            "║  النسخة VIP الوحيدة     ║\n"
            "╚══════════════════════════╝\n\n"
            "🎯 <b>شروط الإشارة:</b>\n"
            "   🐋 حوت ≥ 300$ (صفقة واحدة)\n"
            "   📈 حجم 5min ≥ 20,000$\n"
            "   💧 سيولة ≤ 2,000,000$\n\n"
            "📡 <b>6 مصادر بيانات:</b>\n"
            "   🟣 Pump.fun (Real-time WS)\n"
            "   🔵 Raydium/Jupiter (Helius WS)\n"
            "   🦅 Birdeye (New + Trending)\n"
            "   🔵 DexScreener (New+Boosted+Whale)\n"
            "   🦎 GeckoTerminal (New+Trending)\n"
            "   🟠 Jupiter (New tokens)\n\n"
            "🧠 <b>المميزات:</b>\n"
            "   🎓 Graduation Alert (قبل Raydium)\n"
            "   🚀 Volume Velocity (كاشف الانفجار)\n"
            "   🧠 Smart Wallet Tracking\n"
            "   🤖 Grok AI + Live News Search\n"
            "   🔥 Ultra-Fresh Detection (<10min)\n\n"
            "اختر من القائمة أدناه 👇"
        ),
        "en": (
            "👋 <b>Proven Solana Alpha System</b>\n"
            "╔══════════════════════════╗\n"
            "║  The World's Only VIP    ║\n"
            "╚══════════════════════════╝\n\n"
            "🎯 <b>Signal Conditions:</b>\n"
            "   🐋 Whale ≥ $300 (single trade)\n"
            "   📈 5min Vol ≥ $20,000\n"
            "   💧 Liquidity ≤ $2,000,000\n\n"
            "📡 <b>6 Data Sources:</b>\n"
            "   🟣 Pump.fun (Real-time WS)\n"
            "   🔵 Raydium/Jupiter (Helius WS)\n"
            "   🦅 Birdeye (New + Trending)\n"
            "   🔵 DexScreener (New+Boosted+Whale)\n"
            "   🦎 GeckoTerminal (New+Trending)\n"
            "   🟠 Jupiter (New tokens)\n\n"
            "🧠 <b>Features:</b>\n"
            "   🎓 Graduation Alert (before Raydium)\n"
            "   🚀 Volume Velocity (breakout detector)\n"
            "   🧠 Smart Wallet Tracking\n"
            "   🤖 Grok AI + Live News Search\n"
            "   🔥 Ultra-Fresh Detection (<10min)\n\n"
            "Choose from the menu below 👇"
        ),
    },

    # ── Prices ───────────────────────────────────────────────────────────────
    "prices": {
        "ar": (
            "💎 <b>خطط الاشتراك — Elite VIP</b>\n\n"
            "💰 شهر واحد     : <b>79$</b>\n"
            "💰 3 أشهر       : <b>199$</b>\n"
            "💰 6 أشهر       : <b>349$</b>\n"
            "👑 مدى الحياة   : <b>999$</b>\n\n"
            "✅ يشمل: إشارات + Smart Wallet + AI + Graduation Alert\n\n"
            "📩 تواصل مع الآدمن للاشتراك 👇"
        ),
        "en": (
            "💎 <b>Subscription Plans — Elite VIP</b>\n\n"
            "💰 1 Month      : <b>$79</b>\n"
            "💰 3 Months     : <b>$199</b>\n"
            "💰 6 Months     : <b>$349</b>\n"
            "👑 Lifetime     : <b>$999</b>\n\n"
            "✅ Includes: Signals + Smart Wallet + AI + Graduation Alert\n\n"
            "📩 Contact admin to subscribe 👇"
        ),
    },

    # ── Not subscribed ────────────────────────────────────────────────────────
    "not_sub": {
        "ar": "🔒 <b>للمشتركين فقط</b>\n\nاضغط أدناه لعرض الخطط.",
        "en": "🔒 <b>Subscribers Only</b>\n\nPress below to view plans.",
    },

    # ── Language switched ─────────────────────────────────────────────────────
    "lang_switched_ar": {
        "ar": "✅ تم التبديل إلى العربية",
        "en": "✅ تم التبديل إلى العربية",
    },
    "lang_switched_en": {
        "ar": "✅ Switched to English",
        "en": "✅ Switched to English",
    },

    # ── Help (admin) ──────────────────────────────────────────────────────────
    "help": {
        "ar": (
            "🛠️ <b>أوامر الآدمن</b>\n\n"
            "/adduser ID         — إضافة مشترك\n"
            "/removeuser ID      — إزالة مشترك\n"
            "/listusers          — قائمة المشتركين\n"
            "/stats              — إحصائيات + 6 مصادر\n"
            "/top                — أفضل tokens (24h)\n"
            "/history [mint]     — تاريخ token\n"
            "/diagnostic         — تقرير كامل\n"
            "/pumpmonitor        — مراقبة Pump.fun\n"
            "/checkapis          — فحص جميع APIs\n"
            "/errors             — سجل الأخطاء\n"
            "/setwhale N         — حد الحوت $\n"
            "/setliq N           — حد السيولة $\n"
            "/setscore N         — حد Score (Helius)\n"
            "/setpumpscore N     — حد Score (Pump)\n"
            "/spamstats          — إحصائيات فلتر الـ spam\n"
            "/smartwallets       — أفضل المحافظ الذكية\n"
            "/broadcast [نص]    — إرسال للجميع\n\n"
            "📡 <b>المصادر:</b>\n"
            "🟣 Pump | 🔵 Raydium | 🦅 Birdeye\n"
            "🔵 DexScreener | 🦎 Gecko | 🟠 Jupiter"
        ),
        "en": (
            "🛠️ <b>Admin Commands</b>\n\n"
            "/adduser ID         — Add subscriber\n"
            "/removeuser ID      — Remove subscriber\n"
            "/listusers          — List subscribers\n"
            "/stats              — Stats + 6 sources\n"
            "/top                — Top tokens (24h)\n"
            "/history [mint]     — Token history\n"
            "/diagnostic         — Full diagnostic report\n"
            "/pumpmonitor        — Pump.fun feed monitor\n"
            "/checkapis          — Check all 6 APIs\n"
            "/errors             — Error log\n"
            "/setwhale N         — Whale threshold $\n"
            "/setliq N           — Max liquidity $\n"
            "/setscore N         — Min score (Helius)\n"
            "/setpumpscore N     — Min score (Pump)\n"
            "/spamstats          — Spam filter stats\n"
            "/smartwallets       — Top smart wallets\n"
            "/broadcast [text]   — Send to all subscribers\n\n"
            "📡 <b>Sources:</b>\n"
            "🟣 Pump | 🔵 Raydium | 🦅 Birdeye\n"
            "🔵 DexScreener | 🦎 Gecko | 🟠 Jupiter"
        ),
    },

    # ── Subscription active notification ─────────────────────────────────────
    "sub_active": {
        "ar": (
            "🎉 <b>اشتراكك مفعّل!</b>\n\n"
            "🐋 حوت ≥ 300$ | 📈 Vol5min ≥ 20,000$\n"
            "🎓 Graduation Alerts مفعّلة\n"
            "🧠 Smart Wallet Tracking مفعّل"
        ),
        "en": (
            "🎉 <b>Your subscription is active!</b>\n\n"
            "🐋 Whale ≥ $300 | 📈 Vol5min ≥ $20,000\n"
            "🎓 Graduation Alerts enabled\n"
            "🧠 Smart Wallet Tracking enabled"
        ),
    },

    # ── Score gate warning ────────────────────────────────────────────────────
    "score_warn_low": {
        "ar": "⚠️ منخفض جداً — سيزيد الإشارات الضعيفة!",
        "en": "⚠️ Too low — will increase weak signals!",
    },
    "score_ok": {
        "ar": "✅ إعداد جيد",
        "en": "✅ Good setting",
    },
}

def t(uid: int, key: str) -> str:
    """Translate a string key for user uid."""
    lang = get_lang(uid)
    entry = _STR.get(key, {})
    return entry.get(lang) or entry.get("ar") or f"[{key}]"

def lang_keyboard(uid: int) -> dict:
    """Return inline keyboard for language selection."""
    lang = get_lang(uid)
    return {"inline_keyboard": [[
        {"text": "🇸🇦 العربية" + (" ✅" if lang == "ar" else ""), "callback_data": "lang_ar"},
        {"text": "🇬🇧 English" + (" ✅" if lang == "en" else ""), "callback_data": "lang_en"},
    ]]}

# Legacy constants (kept for compatibility — now use t() instead)
WELCOME  = _STR["welcome"]["ar"]
PRICES   = _STR["prices"]["ar"]
NOT_SUB  = _STR["not_sub"]["ar"]

async def handle_admin_cmd(uid: int, text: str, state: BotState, tg: TelegramClient,
                            db: Database, http: HttpPool):
    parts = text.strip().split()
    cmd   = parts[0].lower() if parts else ""

    if cmd == "/adduser" and len(parts) == 2:
        try:
            nid = int(parts[1])
            state.subs.add(nid)
            await tg.send(uid, f"✅ Added <code>{nid}</code>")
            await tg.send(nid, t(nid, "sub_active"))
        except ValueError:
            await tg.send(uid, "❌ Invalid ID")

    elif cmd == "/removeuser" and len(parts) == 2:
        try:
            state.subs.discard(int(parts[1]))
            await tg.send(uid, f"✅ Removed <code>{parts[1]}</code>")
        except ValueError:
            await tg.send(uid, "❌ Invalid ID")

    elif cmd == "/listusers":
        if state.subs:
            await tg.send(uid, "👥 <b>Subscribers:</b>\n" + "\n".join(f"<code>{s}</code>" for s in sorted(state.subs)))
        else:
            await tg.send(uid, "📭 No subscribers")

    elif cmd == "/stats":
        sol = await state.get_sol()
        async with state._wd_lock:
            sent     = state.watchdog["signals_sent"]
            rejected = state.watchdog.get("signals_rejected", 0)
        async with state._wallet_lock:
            active_wallets = sum(len(v) for v in state.wallet_activity.values())
        spam = await spam_filter.get_stats()
        active_clusters = sum(1 for ww in state.mint_wallets.values() if len(ww) >= 3)
        await tg.send(uid, (
            f"📊 <b>Proven Solana Alpha System</b>\n\n"
            f"💵 SOL        : <b>{sol:.2f}$</b>\n"
            f"📡 Signals    : <b>{sent}</b>\n"
            f"❌ Rejected   : <b>{rejected}</b> (score)\n"
            f"🎯 Min Score  : <b>{state.min_score}/100</b>\n"
            f"🟣 Pump Score : <b>{state.pump_min_score}/100</b>\n"
            f"👥 Subs       : <b>{len(state.subs)}</b>\n"
            f"🔑 Whale min  : <b>{state.whale_min:,}$</b>\n"
            f"💧 Liq max    : <b>{state.liq_max:,}$</b>\n\n"
            f"🛡️ <b>Spam Filtered:</b>\n"
            f"  Dup sig: {spam.get('filtered_duplicate_sig',0)}\n"
            f"  Zero/Micro: {spam.get('filtered_zero_sol',0)+spam.get('filtered_micro_trade',0)}\n"
            f"  Router: {spam.get('filtered_router',0)}\n"
            f"  Cooldown: {spam.get('filtered_cooldown',0)}\n"
            f"  Burst: {spam.get('filtered_burst',0)}\n\n"
            f"🧠 Active wallets : <b>{active_wallets}</b>\n"
            f"🔵 Active clusters: <b>{active_clusters}</b>\n\n"
            f"📡 <b>6 Data Sources:</b>\n"
            f"🟣 Pump.fun  : {'✅' if state.watchdog['pump_connected'] else '❌'} "
            f"({state.ws_pump.state.value}) sub={'✅' if state.ws_pump.subscribed else '❌'}\n"
            f"🔵 Helius    : {'✅' if state.watchdog['helius_connected'] else '❌'} "
            f"({state.ws_helius.state.value})\n"
            f"🦅 Birdeye   : {'✅' if BIRDEYE_API else '❌ no key'}\n"
            f"🔵 DexScreener: ✅\n"
            f"🦎 GeckoTerminal: ✅\n"
            f"🟠 Jupiter   : ✅\n"
            f"🤖 Grok AI   : {'✅' if GROK_API_KEY else '⚠️ off'}\n"
        ))

    elif cmd == "/history" and len(parts) >= 2:
        mint_or_sym = parts[1]
        h   = await db.get_history(mint_or_sym)
        top = await db.top_tokens(5)
        top_txt = "\n".join(
            f"  {t['symbol']} | {t['count']}x | max=${t['max_val']:,.0f} | score={t.get('max_score',0)}"
            for t in top
        ) if top else "  (empty)"
        await tg.send(uid, (
            f"📊 <b>Historical Data</b>\n\n"
            f"Mint: <code>{mint_or_sym[:20]}</code>\n"
            f"Seen: {h['prev_signals']}x\n"
            f"Max: ${h['max_value']:,.0f}\n"
            f"Avg: ${h['avg_value']:,.0f}\n\n"
            f"<b>Top 24h Tokens:</b>\n{top_txt}"
        ))

    elif cmd == "/top":
        top = await db.top_tokens(10)
        if top:
            lines = "\n".join(
                f"{i+1}. <b>{t['symbol']}</b> | {t['count']}x | max=${t['max_val']:,.0f} | score={t.get('max_score',0)}"
                for i, t in enumerate(top)
            )
            await tg.send(uid, f"🏆 <b>Top Tokens (24h)</b>\n\n{lines}")
        else:
            await tg.send(uid, "📭 No history yet")

    elif cmd == "/diagnostic":
        report = await build_report(state, db)
        await tg.send(uid, report)

    elif cmd == "/pumpmonitor":
        report = await pump_monitor.build_report(state.ws_pump)
        await tg.send(uid, report)

    elif cmd == "/checkapis":
        await tg.send(uid, "🔍 Checking APIs…")
        results = await check_apis(http, state)
        lines = ["<b>API Health:</b>\n"] + [f"{'✅' if ok else '❌'} {name}" for name, ok in results.items()]
        await tg.send(uid, "\n".join(lines))

    elif cmd == "/errors":
        async with state._wd_lock:
            errors = list(state.watchdog["errors"])
        if errors:
            await tg.send(uid, "<b>🔴 Recent Errors:</b>\n\n" + "\n".join(errors[-15:]))
        else:
            await tg.send(uid, "✅ No errors!")

    elif cmd == "/setwhale" and len(parts) == 2:
        try:
            state.whale_min = int(parts[1])
            await tg.send(uid, f"✅ Whale min → {state.whale_min:,}$")
        except ValueError:
            await tg.send(uid, "❌ Invalid")

    elif cmd == "/setliq" and len(parts) == 2:
        try:
            state.liq_max = int(parts[1])
            await tg.send(uid, f"✅ Liq max → {state.liq_max:,}$")
        except ValueError:
            await tg.send(uid, "❌ Invalid")

    elif cmd == "/setscore" and len(parts) == 2:
        try:
            val = int(parts[1])
            if not 0 <= val <= 100:
                raise ValueError
            state.min_score = val
            warn = t(uid, "score_warn_low") if val < 50 else t(uid, "score_ok")
            await tg.send(uid, f"✅ Min score (Helius/Raydium) → {state.min_score}/100\n{warn}")
        except ValueError:
            await tg.send(uid, "❌ Invalid — enter 0 to 100")

    elif cmd == "/setpumpscore" and len(parts) == 2:
        try:
            val = int(parts[1])
            if not 0 <= val <= 100:
                raise ValueError
            state.pump_min_score = val
            warn = t(uid, "score_warn_low") if val < 25 else t(uid, "score_ok")
            await tg.send(uid, f"✅ Pump min score → {state.pump_min_score}/100\n{warn}")
        except ValueError:
            await tg.send(uid, "❌ Invalid — enter 0 to 100")

    elif cmd == "/smartwallets":
        wallets = await db.get_smart_wallets(10)
        if wallets:
            lines = "\n".join(f"<code>{w[:20]}…</code>" for w in wallets[:10])
            await tg.send(uid, f"🧠 <b>Top Smart Wallets</b>\n\n{lines}")
        else:
            await tg.send(uid, "📭 No smart wallets tracked yet")

    elif cmd == "/language":
        await tg.send(uid, "🌐 <b>Choose Language / اختر اللغة:</b>", lang_keyboard(uid))

    elif cmd == "/spamstats":
        spam = await spam_filter.get_stats()
        total_filtered = sum(v for k, v in spam.items() if k != "passed")
        await tg.send(uid, (
            f"🛡️ <b>Spam Filter Stats V13</b>\n\n"
            f"🚫 Zero SOL swaps  : {spam.get('filtered_zero_sol', 0)}\n"
            f"🚫 Micro trades    : {spam.get('filtered_micro_trade', 0)}\n"
            f"🚫 Dup signatures  : {spam.get('filtered_duplicate_sig', 0)}\n"
            f"🚫 Router hops     : {spam.get('filtered_router', 0)}\n"
            f"🚫 Spam symbols    : {spam.get('filtered_spam_symbol', 0)}\n"
            f"🚫 Cooldown        : {spam.get('filtered_cooldown', 0)}\n"
            f"🚫 Burst           : {spam.get('filtered_burst', 0)}\n"
            f"{'─'*22}\n"
            f"🚫 Total Filtered  : <b>{total_filtered}</b>\n"
            f"✅ Passed          : <b>{spam.get('passed', 0)}</b>\n"
            f"📊 Spam Rate       : <b>{total_filtered/(total_filtered+spam.get('passed',1))*100:.1f}%</b>"
        ))

    elif cmd == "/broadcast" and len(parts) > 1:
        await tg.broadcast(" ".join(parts[1:]))
        await tg.send(uid, "✅ Sent")

    elif cmd == "/help":
        await tg.send(uid, t(uid, "help"))
    else:
        await tg.send(uid, "❓ Unknown — /help")


async def telegram_polling_loop(state: BotState, tg: TelegramClient, db: Database, http: HttpPool):
    while True:
        try:
            updates = await tg.get_updates(state.last_uid + 1)
        except Exception as e:
            await state.wd_error(f"getUpdates: {e}")
            await asyncio.sleep(5)
            continue

        for up in updates:
            state.last_uid = max(state.last_uid, up["update_id"])

            if "message" in up:
                msg      = up["message"]
                uid      = msg["from"]["id"]
                text     = msg.get("text", "").strip()
                if not text:
                    continue
                is_admin = uid == ADMIN_ID
                is_sub   = uid in state.subs or is_admin

                if text == "/start":
                    kb = {"inline_keyboard": [
                        [{"text": "💰 " + ("خطط الاشتراك" if get_lang(uid) == "ar" else "Subscription Plans"),
                          "callback_data": "prices"}],
                        [{"text": "🌐 " + ("تغيير اللغة" if get_lang(uid) == "ar" else "Change Language"),
                          "callback_data": "language"}],
                        *([[{"text": "🛠️ Admin Panel", "callback_data": "admin_help"}]] if is_admin else [])
                    ]}
                    asyncio.create_task(tg.send(uid, t(uid, "welcome"), kb))
                elif is_admin:
                    asyncio.create_task(handle_admin_cmd(uid, text, state, tg, db, http))
                elif not is_sub:
                    asyncio.create_task(tg.send(uid, t(uid, "not_sub"), {
                        "inline_keyboard": [
                            [{"text": "💎 " + ("عرض الخطط" if get_lang(uid) == "ar" else "View Plans"),
                              "callback_data": "prices"}],
                            [{"text": "🌐 " + ("تغيير اللغة" if get_lang(uid) == "ar" else "Language"),
                              "callback_data": "language"}],
                        ]
                    }))

            elif "callback_query" in up:
                cq   = up["callback_query"]
                uid  = cq["from"]["id"]
                data = cq["data"]
                asyncio.create_task(tg.answer_cb(cq["id"]))
                if data == "prices":
                    asyncio.create_task(tg.send(uid, t(uid, "prices"), {
                        "inline_keyboard": [[{"text": "📩 " + ("تواصل مع الآدمن" if get_lang(uid) == "ar" else "Contact Admin"),
                                              "url": CONTACT_LINK}]]
                    }))
                elif data == "admin_help" and uid == ADMIN_ID:
                    asyncio.create_task(handle_admin_cmd(uid, "/help", state, tg, db, http))
                elif data == "language":
                    asyncio.create_task(tg.send(uid,
                        "🌐 <b>اختر اللغة / Choose Language:</b>",
                        lang_keyboard(uid)
                    ))
                elif data == "lang_ar":
                    _USER_LANG[uid] = "ar"
                    asyncio.create_task(tg.send(uid, t(uid, "lang_switched_ar")))
                elif data == "lang_en":
                    _USER_LANG[uid] = "en"
                    asyncio.create_task(tg.send(uid, t(uid, "lang_switched_en")))

        await asyncio.sleep(1)

# ════════════════════════════════════════════════
#  MAIN — Async Entry Point
# ════════════════════════════════════════════════

async def main():
    if not TOKEN:
        logger.critical("❌ BOT_TOKEN not set!")
        return

    logger.info("🚀 Proven Solana Alpha System starting…")

    state  = BotState()
    queues = Queues()
    http   = HttpPool()
    db     = Database()

    await http.start()
    await db.start()
    state.subs.add(ADMIN_ID)

    tg = TelegramClient(TOKEN, http, state, queues)

    await asyncio.sleep(2)
    api_r = await check_apis(http, state)
    logger.info(f"[APIs] {api_r}")

    # Critical: abort if Telegram is unreachable
    if not api_r.get("Telegram", False):
        logger.critical("❌ Telegram API unreachable — check BOT_TOKEN. Aborting.")
        await http.close()
        await db.close()
        return

    # Fetch SOL price directly at startup — background loop may not have run yet
    for _src, _url, _parser in [
        ("Binance", "https://api.binance.com/api/v3/ticker/price?symbol=SOLUSDT",
         lambda r: float(r["price"])),
        ("OKX", "https://www.okx.com/api/v5/market/ticker?instId=SOL-USDT",
         lambda r: float(r["data"][0]["last"])),
    ]:
        try:
            _r = await http.get(_url)
            if _r:
                _p = _parser(_r)
                if _p > 10:
                    await state.set_sol(_p)
                    logger.info(f"[main] SOL startup price from {_src}: {_p:.2f}$")
                    break
        except Exception:
            pass
    sol = await state.get_sol()
    await tg.send(ADMIN_ID, (
        f"🚀 <b>Proven Solana Alpha System — Running!</b>\n"
        f"╔══════════════════════════════╗\n"
        f"║  The World's Only VIP Edition║\n"
        f"╚══════════════════════════════╝\n\n"
        f"💵 SOL Price  : <b>{sol:.2f}$</b>\n"
        f"🐋 Whale min  : <b>{WHALE_ENTRY_MIN:,}$</b> (single trade)\n"
        f"🔥 Ultra-Fresh: <b>{ULTRA_FRESH_WHALE_MIN:,}$</b> (&lt;{ULTRA_FRESH_MINUTES}min tokens)\n"
        f"📈 Vol5min min: <b>{DEX_5MIN_VALUE_MIN:,}$</b>\n"
        f"🚀 Vel Breakout: <b>{VELOCITY_MULTIPLIER:.0f}x</b> spike in {VELOCITY_WINDOW_SECS:.0f}s\n"
        f"🎓 Grad Alert : <b>{GRADUATION_SOL_ALERT:.0f} SOL</b> (target {GRADUATION_SOL_TARGET:.0f} SOL)\n"
        f"💧 Liq max    : <b>{LIQ_MAX:,}$</b>\n\n"
        f"📡 <b>Data Sources (6 platforms):</b>\n"
        f"🟣 Pump.fun   : ON  (pipeline: {PUMP_PARSE_WORKERS}P/{PUMP_SCORE_WORKERS}S/1D)\n"
        f"🔵 Raydium/Jup: {'ON ✅' if HELIUS_API else 'OFF ❌'}\n"
        f"🦅 Birdeye    : {'ON ✅' if BIRDEYE_API else 'OFF ❌'}\n"
        f"🔵 DexScreener: ON ✅  (New+Boosted+Trending+Whale)\n"
        f"🦎 GeckoTerminal: ON ✅  (New+Trending — free)\n"
        f"🟠 Jupiter    : ON ✅  (New tokens)\n\n"
        f"🛡️ <b>Active Filters:</b>\n"
        f"  🐋 Whale ≥ {WHALE_ENTRY_MIN:,}$ OR Vol5min ≥ {DEX_5MIN_VALUE_MIN:,}$\n"
        f"  🚀 Vol Velocity: {VELOCITY_MULTIPLIER:.0f}x breakout detection\n"
        f"  🚫 Fake data: MC/Liq > {MAX_REALISTIC_MC_TO_LIQ_RATIO:,}x → blocked\n"
        f"  🌐 Global dedup: 5-min cross-scanner cache\n\n"
        f"Type /help for all commands"
    ))

    tasks = [
        # ── Infrastructure ────────────────────────────────────────────────
        asyncio.create_task(update_sol_loop(http, state),        name="SOL-Price"),
        asyncio.create_task(silence_monitor(state, tg),          name="Silence-Monitor"),
        asyncio.create_task(run_watchdog(http, db, state, tg),   name="Watchdog"),

        # ── Pump async pipeline ───────────────────────────────────────────
        # Stage 0: WebSocket producer
        asyncio.create_task(pump_ws_loop(state, queues, http),   name="Pump-WS"),
        # Stage 1: raw frame parsers + spam filter
        *[asyncio.create_task(
            pump_parse_worker(queues, state, i), name=f"Pump-Parse-{i}"
          ) for i in range(PUMP_PARSE_WORKERS)],
        # Stage 2: enrichment + scoring
        *[asyncio.create_task(
            pump_score_worker(queues, http, db, state, i), name=f"Pump-Score-{i}"
          ) for i in range(PUMP_SCORE_WORKERS)],
        # Stage 3: Telegram dispatcher (single writer)
        asyncio.create_task(
            pump_dispatch_worker(queues, db, state, tg), name="Pump-Dispatch"
        ),

        # ── Helius pipeline (unchanged) ───────────────────────────────────
        asyncio.create_task(helius_ws_loop(state, queues, http), name="Helius-WS"),
        *[asyncio.create_task(
            process_buy_worker(queues, http, db, state, tg), name=f"Signal-Worker-{i}"
          ) for i in range(SIGNAL_WORKERS)],

        # ── Telegram workers ──────────────────────────────────────────────
        *[asyncio.create_task(tg.worker(), name=f"TG-Worker-{i}")
          for i in range(TG_WORKERS)],

        # ── Scanners ──────────────────────────────────────────────────────
        asyncio.create_task(scan_birdeye_new(http, db, state, tg),      name="Birdeye-New"),
        asyncio.create_task(scan_birdeye_trending(http, db, state, tg), name="Birdeye-Trend"),
        # V13 NEW SCANNERS ──────────────────────────────────────────────
        asyncio.create_task(scan_dexscreener_new_pairs(http, db, state, tg),  name="DEX-New"),
        asyncio.create_task(scan_dexscreener_boosted(http, db, state, tg),    name="DEX-Boosted"),
        asyncio.create_task(scan_gecko_new_pools(http, db, state, tg),        name="Gecko-New"),
        asyncio.create_task(scan_gecko_trending(http, db, state, tg),         name="Gecko-Trend"),
        asyncio.create_task(scan_jupiter_new_tokens(http, db, state, tg),     name="Jupiter-New"),
        # ── Whale Trackers (V14: DEX + Birdeye) ────────────────────────
        asyncio.create_task(scan_dex_whale_txns(http, db, state, tg),         name="DEX-Whale"),
        asyncio.create_task(scan_birdeye_whale_txns(http, db, state, tg),     name="Birdeye-Whale"),
        # ──────────────────────────────────────────────────────────────
        asyncio.create_task(telegram_polling_loop(state, tg, db, http), name="TG-Polling"),

        # ── AI Agent ──────────────────────────────────────────────────
        asyncio.create_task(ai_watchdog_task(state, db, http, tg),      name="AI-Watchdog"),
    ]

    logger.info(f"✅ {len(tasks)} tasks launched (6 data sources)")

    try:
        await asyncio.gather(*tasks)
    except KeyboardInterrupt:
        logger.info("🛑 Shutting down…")
    except Exception as e:
        logger.critical(f"[FATAL] {e}", exc_info=True)
        await tg.send(ADMIN_ID, f"🚨 <b>FATAL ERROR</b>\n<code>{e}</code>")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await http.close()
        await db.close()
        logger.info("🛑 Shutdown complete")

if __name__ == "__main__":
    import signal as _signal

    def _handle_sigterm(signum, frame):
        raise KeyboardInterrupt("SIGTERM")

    try:
        _signal.signal(_signal.SIGTERM, _handle_sigterm)
    except (OSError, ValueError):
        pass  # Windows or non-main thread

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Stopped by user")

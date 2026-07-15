"""
zclash_merged.py
────────────────
Single FastAPI backend for both quiz modes:

  tournament  — original zClash: host + N players, live leaderboard, pool ZEC reward
  duel        — QuizHub 1v1: per-player ZEC escrow, 3-round AI questions, winner-takes-all

Routing overview
────────────────
  POST /api/quiz/create                   → create tournament
  POST /api/quiz/generate-ai              → AI-generate tournament
  POST /api/quiz/{code}/join              → join tournament
  POST /api/quiz/{code}/mark-funded       → mark tournament reward funded
  GET  /api/quiz/list                     → list all quizzes (both modes)
  GET  /api/quiz/{code}                   → get single quiz / duel
  GET  /api/quiz/{code}/results           → post-game results
  GET  /api/quiz/{code}/payouts           → payout records
  DELETE /api/quiz/{code}                 → delete (creator only)

  POST /api/duel/create                   → create 1v1 duel with escrow
  POST /api/duel/{code}/join              → join duel
  GET  /api/duel/{code}/escrow            → escrow address + balance
  POST /api/duel/{code}/sync-stake        → verify ZEC arrived
  POST /api/duel/{code}/on-chain-confirmed → record txid
  POST /api/duel/{code}/emergency-refund  → refund after expiry
  POST /api/duel/{code}/offer             → stake negotiation offer
  POST /api/duel/{code}/counter           → creator counter-offer
  POST /api/duel/{code}/pre-lobby-accept  → accept negotiated stake
  POST /api/duel/{code}/rematch           → request rematch
  POST /api/duel/{code}/rematch-invite    → send rematch invite
  POST /api/duel/{code}/rematch-decline   → decline rematch
  GET  /api/duel/lobby                    → public duel lobby
  GET  /api/duel/{code}                   → get duel state
  GET  /api/duel/{wallet}/history         → player duel history

  GET  /api/players/{wallet}
  POST /api/players/register
  GET  /api/profile/{wallet}
  POST /api/profile/sync
  POST /api/profile/update
  POST /api/profile/check-availability
  GET  /api/ranks
  POST /api/ranks/snapshot
  GET  /api/notifications/{wallet}
  GET  /api/notifications/{wallet}/count
  POST /api/notifications/{wallet}/read/{id}
  POST /api/notifications/{wallet}/read-all

  WS  /ws/quiz/{code}                     → tournament WebSocket
  WS  /ws/duel/{code}                     → duel WebSocket
  WS  /ws/notify/{wallet}                 → push notifications
  WS  /ws/presence                        → online presence

  GET  /health
"""

from __future__ import annotations

import asyncio
import base64
import collections
import copy
import datetime
import json
import logging
import math
import os
import random
import re
import string
import time
import traceback
import uuid
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

import asyncpg
import httpx
from functools import lru_cache
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from dotenv import load_dotenv
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.middleware.cors import CORSMiddleware

from models import (
    CheckAvailabilityRequest,
    ConfirmWalletVerificationRequest,
    CreateDuelRequest,
    CreateQuizRequest,
    FinalizeRewardsRequest,
    FinalizeWinner,
    GenerateQuizRequest,
    JoinDuelRequest,
    JoinQuizRequest,
    MarkFundedRequest,
    QuizQuestion,
    RematchRequest,
    RewardConfig,
    StakeOfferRequest,
    StartWalletVerificationRequest,
    SyncProfileRequest,
    UpdateProfileRequest,
)
from notifications import NotificationService
from zcash_engine import (
    ZCASH_TX_FEE,
    configure as zcash_configure,
    create_escrow_address,
    create_duel_escrows,
    create_tournament_pool,
    create_verification_address,
    dispatch_tournament_prize,
    emergency_refund_single,
    get_escrow_balance,
    ping as zcash_ping,
    refund_both,
    settle_winner,
    verify_address_ownership,
    verify_player_stake,
    verify_txid_to_address,
)

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
_zec_price_cache: dict = {"price": None, "fetched_at": 0.0}
_ZEC_PRICE_TTL = 300   # CoinGecko free tier rate-limits aggressively
# ─── Env / config ─────────────────────────────────────────────────────────────

DATABASE_URL           = os.getenv("DATABASE_URL", "")
GEMINI_API_KEY         = os.getenv("GEMINI_API_KEY", "")
GROQ_API_KEY           = os.getenv("GROQ_API_KEY", "")
MOONSHOT_API_KEY       = os.getenv("MOONSHOT_API_KEY", "")
ZCASH_NODE_URL         = os.getenv("ZCASH_NODE_URL", "http://127.0.0.1:8232")
ZCASH_RPC_USER         = os.getenv("ZCASH_RPC_USER", "")
ZCASH_RPC_PASS         = os.getenv("ZCASH_RPC_PASS", "")
ZCLASH_PLATFORM_ADDR   = os.getenv("ZCLASH_PLATFORM_ADDRESS", "")
CHALLENGE_EXPIRY_S     = int(os.getenv("CHALLENGE_EXPIRY_S", "600"))  # 10 min
ZCASH_TX_FEE = float(os.getenv("ZCASH_TX_FEE", "0.0001"))
ZCASH_FEE_RECIPIENT = os.getenv("ZCASH_FEE_RECIPIENT", "")
GEMINI_URL   = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent"
GROQ_URL     = "https://api.groq.com/openai/v1/chat/completions"
MOONSHOT_URL = "https://openrouter.ai/api/v1/chat/completions"

# ─── Duel round config (mirrors quiz_engine.py) ───────────────────────────────
# ─── Fee constants ────────────────────────────────────────────────────────────
PLATFORM_FEE_PER_PLAYER = float(os.getenv("PLATFORM_FEE_PER_PLAYER", "0.001"))
TOURNAMENT_FEE_PCT      = float(os.getenv("TOURNAMENT_FEE_PCT",      "0.05"))   # 5 %

DUEL_ROUND_CONFIG = [
    {"type": "easy",   "timeLimit": 7},
    {"type": "medium", "timeLimit": 10},
    {"type": "hard",   "timeLimit": 13},
]
DUEL_BASE_POINTS = 500
DUEL_SPEED_BONUS = 500

# ─── In-memory state ──────────────────────────────────────────────────────────
# Both modes share the same dicts, keyed by game code.

quizzes:        Dict[str, dict]                 = {}  # code → quiz/duel data
game_state:     Dict[str, dict]                 = {}  # code → runtime state
connections:    Dict[str, List[WebSocket]]       = {}  # code → [ws, ...]
player_sockets: Dict[str, Dict[str, WebSocket]] = {}  # code → {wallet → ws}
notify_conn:    Dict[str, List[WebSocket]]       = {}  # wallet → [ws, ...]
quiz_session_keys: Dict[str, bytes]             = {}

presence_wallets: set  = set()
presence_sockets: list = []

pool:  Optional[asyncpg.Pool]   = None
notif: Optional[NotificationService] = None

# ─── Rate limiting ────────────────────────────────────────────────────────────

_rate_store:  Dict[str, List[float]] = {}
_RATE_WINDOW  = 60.0
_RATE_MAX_REQ = 30


def _check_rate_limit(key: str):
    now    = time.monotonic()
    bucket = _rate_store.setdefault(key, [])
    _rate_store[key] = [t for t in bucket if now - t < _RATE_WINDOW]
    if len(_rate_store[key]) >= _RATE_MAX_REQ:
        raise HTTPException(status_code=429, detail="Too many requests — slow down.")
    _rate_store[key].append(now)


# ─── Helpers ──────────────────────────────────────────────────────────────────

def make_code(length: int = 6) -> str:
    while True:
        code = "".join(random.choices(string.ascii_uppercase + string.digits, k=length))
        if code not in quizzes:
            return code


def utc_now_ms() -> float:
    return datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000


def normalize_address(address: str) -> str:
    return address.strip() if address else ""


# ─── Scoring ──────────────────────────────────────────────────────────────────

def calc_tournament_points(time_limit: int, time_taken_s: float, is_correct: bool) -> int:
    if not is_correct:
        return 0
    safe      = max(0.0, min(float(time_taken_s), time_limit))
    speed     = max(0.0, min(1.0, 1.0 - (safe / time_limit)))
    return 1000 + int(speed * 1000)


def calc_duel_points(time_taken: float, time_limit: int) -> int:
    remaining    = max(0.0, time_limit - time_taken)
    speed_factor = remaining / time_limit
    return DUEL_BASE_POINTS + int(DUEL_SPEED_BONUS * speed_factor)

# ─── Duel settlement wrappers ─────────────────────────────────────────────────

async def settle_duel_winner(winner: str, stake_per_player: float, code: str) -> str:
    """
    _settle_duel() calls this with stake_per_player (one player's stake).
    settle_winner() in zcash_engine expects total_staked (both combined).

    Flow:
      Each player deposited:  stake_per_player + PLATFORM_FEE_PER_PLAYER
      settle_winner receives: total_staked = stake_per_player × 2
      Inside settle_winner:   platform_fee = PLATFORM_FEE_ZEC × 2  (swept to ZCASH_FEE_RECIPIENT)
                              payout       = total_staked - platform_fee - ZCASH_TX_FEE
                              winner gets: payout
    """
    total_staked = round(stake_per_player * 2, 8)
    return await settle_winner(winner, total_staked, code)

async def get_zec_usd_price() -> float:
    now = time.monotonic()
    if _zec_price_cache["price"] and now - _zec_price_cache["fetched_at"] < _ZEC_PRICE_TTL:
        return _zec_price_cache["price"]
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                "https://api.coingecko.com/api/v3/simple/price",
                params={"ids": "zcash", "vs_currencies": "usd"},
                headers={"User-Agent": "zclash/1.0"},  # ← add this
            )
            if resp.status_code == 429:
                logger.warning("CoinGecko rate limited — using cached or fallback")
                return _zec_price_cache["price"] or 30.0
            resp.raise_for_status()
            price = float(resp.json()["zcash"]["usd"])
            _zec_price_cache["price"]      = price
            _zec_price_cache["fetched_at"] = now
            return price
    except Exception as exc:
        logger.warning("ZEC price fetch failed: %s", exc)
        return _zec_price_cache["price"] or 30.0

def usd_to_zec(usd: float, zec_price: float) -> float:
    return round(usd / zec_price, 8)

async def settle_duel_tie(
    player1: str,
    player2: str,
    stake_per_player: float,
    code: str,
) -> tuple[str, str]:
    """
    _settle_duel() calls this on a draw.
    refund_both() already takes stake_per_player — signatures match exactly.

    Flow:
      Inside refund_both:  refund = stake_per_player - PLATFORM_FEE_ZEC - ZCASH_TX_FEE
                           each player gets: refund
    """
    return await refund_both(player1, player2, stake_per_player, code)

# ─── Leaderboard (tournament) ─────────────────────────────────────────────────

def leaderboard_snapshot(code: str) -> List[dict]:
    state      = game_state.get(code, {})
    quiz       = quizzes.get(code, {})
    players    = state.get("players", {})
    prev_ranks = state.get("prev_ranks", {})
    creator    = quiz.get("creatorAddress", "")

    entries = sorted(
        [
            {
                "walletAddress":    addr,
                "username":         p["username"],
                "avatarUrl":        p.get("avatarUrl"),
                "points":           p["points"],
                "pointsThisRound":  p.get("pointsThisRound", 0),
                "streak":           p.get("streak", 0),
                "answeredCorrectly": p.get("answeredCorrectly", False),
            }
            for addr, p in players.items()
            if addr != creator
        ],
        key=lambda x: x["points"],
        reverse=True,
    )
    result = []
    for i, e in enumerate(entries):
        rank = i + 1
        prev = prev_ranks.get(e["walletAddress"], rank)
        result.append({**e, "rank": rank, "rankChange": prev - rank})
    state["prev_ranks"] = {e["walletAddress"]: e["rank"] for e in result}
    return result

def calc_duel_required_send(stake_amount: float) -> dict:
    """How much a duel player must send = stake + platform fee."""
    total = round(stake_amount + PLATFORM_FEE_PER_PLAYER, 8)
    return {
        "stakeAmount":     stake_amount,
        "platformFee":     PLATFORM_FEE_PER_PLAYER,
        "networkFee":      ZCASH_TX_FEE,
        "totalSend":       total,
        "winnerReceives":  round(stake_amount * 2 - ZCASH_TX_FEE, 8),
    }


def calc_tournament_required_send(pool_amount: float) -> dict:
    """How much a tournament creator must send = pool + 5 % platform fee."""
    platform_fee = round(pool_amount * TOURNAMENT_FEE_PCT, 8)
    total        = round(pool_amount + platform_fee, 8)
    return {
        "poolAmount":      pool_amount,
        "platformFee":     platform_fee,
        "networkFee":      ZCASH_TX_FEE,
        "totalSend":       total,
        "winnersReceive":  pool_amount,   # full pool goes to winners
    }
    
# ─── WebSocket broadcast helpers ─────────────────────────────────────────────

async def broadcast(code: str, payload: dict):
    dead: List[WebSocket] = []
    for ws in list(connections.get(code, [])):
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            dead.append(ws)
    for ws in dead:
        if ws in connections.get(code, []):
            connections[code].remove(ws)


async def send_to_player(code: str, wallet: str, payload: dict):
    ws = player_sockets.get(code, {}).get(wallet)
    if ws:
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            pass


# ─── AI generation ────────────────────────────────────────────────────────────
## What to replace in zclash_merged.py
## ─────────────────────────────────────
## Replace the three _call_* functions AND _ai_generate with the versions below.
## Everything else stays the same.

# ─── Step 1: Add _clean_json and _try_parse right above _call_moonshot ────────

def _clean_json(text: str) -> str:
    """Strip fences, trailing commas, JS comments from AI JSON output."""
    import re
    text = re.sub(r"^```(?:json)?\s*", "", text.strip(), flags=re.IGNORECASE)
    text = re.sub(r"\s*```$", "", text.strip())
    text = text.strip()
    text = re.sub(r"//[^\n]*", "", text)           # single-line comments
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)  # block comments
    text = re.sub(r",\s*([}\]])", r"\1", text)     # trailing commas
    return text.strip()


def _try_parse(raw: str, provider: str) -> dict:
    """Parse JSON; fall back to extracting first {...} block."""
    cleaned = _clean_json(raw)
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        pass
    match = re.search(r"\{.*\}", cleaned, re.DOTALL)
    if match:
        try:
            return json.loads(_clean_json(match.group(0)))
        except json.JSONDecodeError:
            pass
    logger.error("[%s] JSON parse failed. First 500 chars:\n%s", provider, raw[:500])
    raise ValueError(f"{provider} returned unparseable JSON")


# ─── Step 2: Replace _call_moonshot ──────────────────────────────────────────

async def _call_moonshot(prompt: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(
            MOONSHOT_URL,
            headers={
                "Authorization": f"Bearer {MOONSHOT_API_KEY}",
                "Content-Type":  "application/json",
            },
            json={
                "model": "moonshotai/kimi-k2",
                "messages": [
                    {
                        "role":    "system",
                        "content": (
                            "You are a quiz generator. Return ONLY valid JSON "
                            "with no markdown, no comments, no trailing commas."
                        ),
                    },
                    {"role": "user", "content": prompt},
                ],
                "temperature": 0.7,
            },
        )
    resp.raise_for_status()
    text = resp.json()["choices"][0]["message"]["content"]
    return _try_parse(text, "Moonshot")


# ─── Step 3: Replace _call_gemini ─────────────────────────────────────────────

async def _call_gemini(prompt: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(
            GEMINI_URL,
            headers={"x-goog-api-key": GEMINI_API_KEY},  # header, not query — keys in URLs leak into logs
            json={
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": {
                    "temperature":      0.7,
                    "maxOutputTokens":  8192,
                    "responseMimeType": "application/json",
                },
            },
        )
    resp.raise_for_status()
    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
    return _try_parse(text, "Gemini")


# ─── Step 4: Replace _call_groq ───────────────────────────────────────────────

async def _call_groq(prompt: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(
            GROQ_URL,
            headers={
                "Authorization": f"Bearer {GROQ_API_KEY}",
                "Content-Type":  "application/json",
            },
            json={
                "model": "llama-3.3-70b-versatile",
                "messages": [
                    {
                        "role":    "system",
                        "content": (
                            "You are a quiz master. Return ONLY valid JSON "
                            "with no markdown fences, no comments, no trailing commas."
                        ),
                    },
                    {"role": "user", "content": prompt},
                ],
                "temperature": 0.7,
                "max_tokens":  8192,
            },
        )
    resp.raise_for_status()
    text = resp.json()["choices"][0]["message"]["content"]
    return _try_parse(text, "Groq")


# ─── Step 5: Replace _ai_generate ─────────────────────────────────────────────

_AI_PROVIDERS = {
    "moonshot": (lambda: MOONSHOT_API_KEY, _call_moonshot),
    "gemini":   (lambda: GEMINI_API_KEY,   _call_gemini),
    "groq":     (lambda: GROQ_API_KEY,     _call_groq),
}
# Gemini first by default — the OpenRouter (Moonshot) account is returning
# 402 Payment Required, so trying it first just wastes a round-trip per quiz.
# Restore with AI_PROVIDER_ORDER=moonshot,gemini,groq once it has credits.
_AI_ORDER = [
    p.strip() for p in
    os.getenv("AI_PROVIDER_ORDER", "gemini,groq,moonshot").split(",")
    if p.strip() in _AI_PROVIDERS
]


async def _ai_generate(prompt: str) -> dict:
    """Try providers in AI_PROVIDER_ORDER, falling through on any error."""
    last_error = None
    for name in _AI_ORDER:
        has_key, call = _AI_PROVIDERS[name]
        if not has_key():
            continue
        try:
            return await call(prompt)
        except Exception as exc:
            last_error = exc
            logger.warning("%s failed (%s), trying next provider...", name, exc)

    if last_error is not None:
        raise HTTPException(
            status_code=502,
            detail=f"All AI providers failed. Last error: {last_error}",
        )
    raise HTTPException(status_code=502, detail="No AI provider configured.")

async def generate_tournament_questions(body: GenerateQuizRequest) -> dict:
    prompt = f"""
Generate exactly {body.numQuestions} multiple-choice questions about "{body.topic}".
Difficulty: {body.difficulty}. Time per question: {body.timePerQuestion}s.
Return ONLY valid JSON (no markdown):
{{
  "title": "Quiz title here",
  "questions": [
    {{
      "question": "Question text?",
      "options": [
        {{"id": "A", "text": "Option A"}},
        {{"id": "B", "text": "Option B"}},
        {{"id": "C", "text": "Option C"}},
        {{"id": "D", "text": "Option D"}}
      ],
      "correctId": "B",
      "timeLimit": {body.timePerQuestion}
    }}
  ]
}}
Rules: 4 options per question, correctId in [A,B,C,D], vary correct answer positions.
"""
    return await _ai_generate(prompt)


async def generate_duel_rounds(topic: str, total_count: int = 15) -> dict:
    """Generate 3-round duel questions (easy/medium/hard)."""
    per_round = total_count // 3
    prompt = f"""
Generate a 1v1 quiz challenge about "{topic}".
Create exactly {total_count} multiple-choice questions in 3 rounds:
- Round 1 (Easy):   {per_round} questions — straightforward recall. timeLimit: 7
- Round 2 (Medium): {per_round} questions — requires understanding.  timeLimit: 10
- Round 3 (Hard):   {per_round} questions — tricky or analytical.    timeLimit: 13

Return ONLY valid JSON:
{{
  "rounds": [
    {{ "type": "easy",   "timeLimit": 7,  "questions": [ ... ] }},
    {{ "type": "medium", "timeLimit": 10, "questions": [ ... ] }},
    {{ "type": "hard",   "timeLimit": 13, "questions": [ ... ] }}
  ]
}}
Each question: {{"question":"?","options":[{{"id":"A","text":"..."}},...{{"id":"D","text":"..."}}],"correctId":"A"}}
"""
    data = await _ai_generate(prompt)
    for i, rnd in enumerate(data["rounds"]):
        rnd["timeLimit"] = DUEL_ROUND_CONFIG[i]["timeLimit"]
        rnd["type"]      = DUEL_ROUND_CONFIG[i]["type"]
    return data


def strip_duel_answers(rounds_data: dict) -> dict:
    safe = copy.deepcopy(rounds_data)
    for rnd in safe.get("rounds", []):
        for q in rnd.get("questions", []):
            q.pop("correctId", None)
    return safe


# ─── Zcash RPC (tournament pool dispatch) ────────────────────────────────────

async def zcash_rpc(method: str, params: list = None) -> Any:
    payload = {
        "jsonrpc": "1.0",
        "id":      "zclash",
        "method":  method,
        "params":  params or [],
    }
    auth = (ZCASH_RPC_USER, ZCASH_RPC_PASS) if ZCASH_RPC_USER else None
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(ZCASH_NODE_URL, json=payload, auth=auth)
    resp.raise_for_status()
    data = resp.json()
    if data.get("error"):
        raise Exception(f"Zcash RPC error: {data['error']}")
    return data["result"]


async def wait_for_zec_send(opid: str, timeout: int = 120) -> str:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        results = await zcash_rpc("z_getoperationstatus", [[opid]])
        if results:
            res = results[0]
            if res["status"] == "success":
                return res["result"]["txid"]
            if res["status"] == "failed":
                raise Exception(f"z_sendmany failed: {res.get('error')}")
        await asyncio.sleep(3)
    raise TimeoutError(f"ZEC send timed out for opid={opid}")


# ─── DB helpers ───────────────────────────────────────────────────────────────

def _fresh_state(status: str = "waiting") -> dict:
    return {
        "status":     status,
        "players":    {},
        "answers":    {},
        "prev_ranks": {},
        "current_q":  -1,
    }


def _build_quiz_dict(row, questions: list, distribution: list) -> dict:
    pool_amount = float(row["pool_amount"]) if row.get("pool_amount") else 0
    reward = None
    if pool_amount > 0:
        reward = {
            "poolAmount":       pool_amount,
            "poolZatoshis":     row.get("pool_zatoshis"),
            "tokenSymbol":      "ZEC",
            "tokenDecimals":    8,
            "totalWinners":     row.get("total_winners") or 0,
            "distributionType": row.get("distribution_type") or "equal",
            "isFunded":         row.get("reward_is_funded") or False,
            "fromAddress":      row.get("from_address"),
            "distribution":     distribution,
        }
    return {
        "mode":            row.get("mode", "tournament"),
        "code":            row["code"].upper(),
        "title":           row["title"],
        "description":     row.get("description", ""),
        "coverImageUrl":   row.get("cover_image_url"),
        "status":          row["status"],
        "creatorAddress":  row["creator_address"],
        "creatorUsername": row.get("creator_username", ""),
        "timePerQuestion": row.get("time_per_question", 30),
        "maxParticipants": row.get("max_participants", 0),
        "startTime":       row["start_time"].isoformat() if row.get("start_time") else None,
        "createdAt":       row["created_at"].isoformat(),
        "isAiGenerated":   row.get("is_ai_generated") or False,
        "db_id":           str(row["id"]),
        "questions":       questions,
        "totalQuestions":  len(questions),
        "reward":          reward,
        # duel fields (None for tournaments)
        "escrowAddress":   row.get("escrow_address"),
        "stakeAmount":     float(row.get("stake_amount") or 0),
        "inviteWallet":    row.get("invite_wallet"),
        "winnerAddress":   row.get("winner_address"),
    }


async def load_quizzes_from_db():
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT q.*,
                   r.pool_amount, r.pool_zatoshis, r.from_address,
                   r.total_winners, r.distribution_type, r.reward_is_funded
            FROM zclash_quizzes q
            LEFT JOIN zclash_quiz_rewards r ON r.quiz_id = q.id
            ORDER BY q.created_at DESC
        """)
        if not rows:
            return

        quiz_ids     = [r["id"] for r in rows]
        q_rows       = await conn.fetch(
            "SELECT * FROM zclash_quiz_questions WHERE quiz_id = ANY($1) ORDER BY position",
            quiz_ids,
        )
        question_ids = [q["id"] for q in q_rows]
        opts         = await conn.fetch(
            "SELECT question_id, option_id as id, option_text as text "
            "FROM zclash_quiz_question_options WHERE question_id = ANY($1)",
            question_ids,
        ) if question_ids else []
        tiers        = await conn.fetch(
            "SELECT quiz_id, rank, percentage, amount FROM zclash_quiz_reward_tiers "
            "WHERE quiz_id = ANY($1) ORDER BY rank",
            quiz_ids,
        )

        tier_map: Dict[str, list] = collections.defaultdict(list)
        for t in tiers:
            tier_map[t["quiz_id"]].append({"rank": t["rank"], "pct": float(t["percentage"]), "amount": float(t["amount"])})

        opt_map: Dict[str, list] = collections.defaultdict(list)
        for o in opts:
            opt_map[o["question_id"]].append({"id": o["id"], "text": o["text"]})

        q_map: Dict[str, list] = collections.defaultdict(list)
        for q in q_rows:
            q_map[q["quiz_id"]].append({
                "question":  q["question_text"],
                "options":   opt_map[q["id"]],
                "correctId": q["correct_id"],
                "timeLimit": q["time_limit"],
            })

        for row in rows:
            code = row["code"].upper()
            quiz = _build_quiz_dict(row, q_map[row["id"]], tier_map[row["id"]])
            quizzes[code]        = quiz
            game_state[code]     = _fresh_state(quiz["status"])
            connections[code]    = []
            player_sockets[code] = {}

    logger.info("[Startup] Loaded %d quizzes from DB", len(quizzes))


async def load_active_quizzes():
    """Reload active/waiting quizzes and resume tournament loops."""
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT q.*, r.pool_amount, r.pool_zatoshis, r.from_address,
                   r.total_winners, r.distribution_type, r.reward_is_funded
            FROM zclash_quizzes q
            LEFT JOIN zclash_quiz_rewards r ON r.quiz_id = q.id
            WHERE q.status IN ('waiting', 'active')
        """)
        if not rows:
            return

        quiz_ids     = [r["id"] for r in rows]
        q_rows       = await conn.fetch(
            "SELECT * FROM zclash_quiz_questions WHERE quiz_id = ANY($1) ORDER BY position",
            quiz_ids,
        )
        question_ids = [q["id"] for q in q_rows]
        opts         = await conn.fetch(
            "SELECT question_id, option_id as id, option_text as text "
            "FROM zclash_quiz_question_options WHERE question_id = ANY($1)",
            question_ids,
        ) if question_ids else []
        tiers        = await conn.fetch(
            "SELECT quiz_id, rank, percentage, amount FROM zclash_quiz_reward_tiers "
            "WHERE quiz_id = ANY($1) ORDER BY rank",
            quiz_ids,
        )
        participants = await conn.fetch(
            "SELECT * FROM zclash_quiz_participants WHERE quiz_id = ANY($1)",
            quiz_ids,
        )

        tier_map = collections.defaultdict(list)
        for t in tiers:
            tier_map[t["quiz_id"]].append({"rank": t["rank"], "pct": float(t["percentage"]), "amount": float(t["amount"])})

        opt_map = collections.defaultdict(list)
        for o in opts:
            opt_map[o["question_id"]].append({"id": o["id"], "text": o["text"]})

        q_map = collections.defaultdict(list)
        for q in q_rows:
            q_map[q["quiz_id"]].append({
                "question":  q["question_text"],
                "options":   opt_map[q["id"]],
                "correctId": q["correct_id"],
                "timeLimit": q["time_limit"],
            })

        p_map = collections.defaultdict(list)
        for p in participants:
            p_map[p["quiz_id"]].append(p)

        for row in rows:
            code = row["code"].upper()
            quiz = _build_quiz_dict(row, q_map[row["id"]], tier_map[row["id"]])
            state = _fresh_state(row["status"])
            state["current_q"] = (row.get("current_question_index") or 1) - 1

            for p in p_map[row["id"]]:
                addr = p["wallet_address"]
                state["players"][addr] = {
                    "walletAddress": addr,
                    "username":      p["username"],
                    "avatarUrl":     p.get("avatar_url"),
                    "points":        p.get("points", 0),
                    "streak":        p.get("streak", 0),
                    "pointsThisRound":   0,
                    "answeredCorrectly": False,
                    "txVerified":        p.get("tx_verified", False),
                    "ready":             p.get("ready", False),
                    "joinedAt":          row["created_at"].timestamp() * 1000,
                }

            quizzes[code]        = quiz
            game_state[code]     = state
            connections[code]    = []
            player_sockets[code] = {}

            if row["status"] == "active" and quiz["mode"] == "tournament":
                resume = state["current_q"] + 1
                asyncio.create_task(run_tournament_loop(code, start_from=resume))

    logger.info("[Startup] Loaded %d active/waiting quizzes", len(quizzes))


async def load_active_duels():
    """Reload waiting/active duels from zclash_duels into memory.
    Duels store their questions inline in `description` (rounds_data JSON),
    so there's no separate questions/options join here."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM zclash_duels WHERE status IN ('waiting','active')"
        )
        if not rows:
            return
        duel_ids = [r["id"] for r in rows]
        participants = await conn.fetch(
            "SELECT * FROM zclash_duel_participants WHERE duel_id = ANY($1)",
            duel_ids,
        )
        p_map = collections.defaultdict(list)
        for p in participants:
            p_map[p["duel_id"]].append(p)

        loaded = 0
        for row in rows:
            code = row["code"].upper()
            if code in quizzes:
                continue  # already in memory
            try:
                rounds_data = json.loads(row["description"]) if row["description"] else {}
            except (json.JSONDecodeError, TypeError):
                rounds_data = {}
            rounds = rounds_data.get("rounds", [])
            all_q = [
                {**q, "timeLimit": rnd.get("timeLimit", 30)}
                for rnd in rounds for q in rnd.get("questions", [])
            ]
            quiz = {
                "mode":            "duel",
                "code":            code,
                "db_id":           str(row["id"]),
                "title":           row["title"],
                "description":     row["description"],
                "topic":           row["topic"],
                "creatorAddress":  row["creator_address"],
                "creatorUsername": row["creator_username"],
                "coverImageUrl":   row["cover_image_url"],
                "escrowAddress":   row["escrow_address"],
                "creatorEscrow":   row["creator_escrow"],
                "joinerEscrow":    row["joiner_escrow"],
                "stakeAmount":     float(row["stake_amount"] or 0),
                "platformFeeZec":  float(row["platform_fee_zec"] or 0),
                "inviteWallet":    row["invite_wallet"],
                "isPublic":        row["is_public"],
                "status":          row["status"],
                "isAiGenerated":   row["is_ai_generated"],
                "rounds":          rounds,
                "totalQuestions":  len(all_q),
            }
            state = {**_fresh_state(row["status"]), "currentQuestion": None, "answers": {}}
            for p in p_map[row["id"]]:
                addr = p["wallet_address"]
                state["players"][addr] = {
                    "walletAddress": addr,
                    "username":      p["username"],
                    "avatarUrl":     None,
                    "points":        p.get("final_points", 0),
                    "escrowAddress": p.get("escrow_address"),
                    "txVerified":    p.get("tx_verified", False),
                    "txid":          p.get("tx_hash"),
                    "ready":         p.get("ready", False),
                    "joinedAt":      row["created_at"].timestamp() * 1000,
                }
            quizzes[code]        = quiz
            game_state[code]     = state
            connections[code]    = []
            player_sockets[code] = {}
            loaded += 1

    logger.info("[Startup] Loaded %d active/waiting duels", loaded)


async def _db_insert_quiz(conn, code: str, mode: str, title: str, description: str,
                          creator_address: str, creator_username: str,
                          cover_image_url: Optional[str], is_ai: bool,
                          time_per_question: int, max_participants: int,
                          start_time: Optional[str],
                          escrow_address: Optional[str] = None,
                          stake_amount: float = 0.0,
                          invite_wallet: Optional[str] = None) -> Any:
    start_dt = None
    if start_time:
        start_dt = datetime.datetime.fromisoformat(start_time.replace("Z", "+00:00"))
    return await conn.fetchval("""
        INSERT INTO zclash_quizzes
            (code, mode, title, description, cover_image_url, creator_address,
             creator_username, status, is_ai_generated, time_per_question,
             max_participants, start_time, escrow_address, stake_amount, invite_wallet)
        VALUES ($1,$2,$3,$4,$5,$6,$7,'waiting',$8,$9,$10,$11,$12,$13,$14)
        RETURNING id
    """, code, mode, title, description, cover_image_url,
         creator_address, creator_username, is_ai,
         time_per_question, max_participants, start_dt,
         escrow_address, stake_amount, invite_wallet)


async def _db_insert_questions(conn, quiz_id, questions):
    for i, q in enumerate(questions):
        q_dict = q.model_dump() if hasattr(q, "model_dump") else q
        q_id = await conn.fetchval("""
            INSERT INTO zclash_quiz_questions
                (quiz_id, position, question_text, correct_id, time_limit)
            VALUES ($1,$2,$3,$4,$5) RETURNING id
        """, quiz_id, i, q_dict["question"], q_dict["correctId"], q_dict.get("timeLimit", 30))
        for opt in q_dict["options"]:
            await conn.execute("""
                INSERT INTO zclash_quiz_question_options (question_id, option_id, option_text)
                VALUES ($1,$2,$3)
            """, q_id, opt["id"], opt["text"])


async def _db_insert_reward(conn, quiz_id, reward: RewardConfig):
    pool_zatoshis = int(reward.poolAmount * 1e8)
    await conn.execute("""
        INSERT INTO zclash_quiz_rewards
            (quiz_id, pool_amount, pool_zatoshis, total_winners, distribution_type)
        VALUES ($1,$2,$3,$4,$5)
    """, quiz_id, reward.poolAmount, pool_zatoshis, reward.totalWinners, reward.distributionType)


async def _db_insert_duel(conn, code, title, description, topic,
                          creator_address, creator_username, cover_image_url,
                          stake_amount, escrow_address, creator_escrow,
                          joiner_escrow, platform_fee_zec, zec_price,
                          invite_wallet, is_public):
    """Insert a duel into its OWN table (zclash_duels), never zclash_quizzes."""
    return await conn.fetchval("""
        INSERT INTO zclash_duels
            (code, title, description, topic, cover_image_url,
             creator_address, creator_username, status, is_public, is_ai_generated,
             stake_amount, escrow_address, creator_escrow, joiner_escrow,
             platform_fee_zec, zec_price_at_creation, invite_wallet)
        VALUES ($1,$2,$3,$4,$5,$6,$7,'waiting',$8,TRUE,$9,$10,$11,$12,$13,$14,$15)
        RETURNING id
    """, code, title, description, topic, cover_image_url,
         creator_address, creator_username, is_public,
         stake_amount, escrow_address, creator_escrow, joiner_escrow,
         platform_fee_zec, zec_price, invite_wallet)


async def _db_insert_duel_participant(conn, duel_id, wallet, username,
                                      escrow_address=None):
    await conn.execute("""
        INSERT INTO zclash_duel_participants
            (duel_id, wallet_address, username, escrow_address)
        VALUES ($1,$2,$3,$4)
        ON CONFLICT (duel_id, wallet_address) DO NOTHING
    """, duel_id, wallet, username, escrow_address)
    for tier in reward.distribution:
        await conn.execute("""
            INSERT INTO zclash_quiz_reward_tiers (quiz_id, rank, percentage, amount)
            VALUES ($1,$2,$3,$4)
        """, quiz_id, tier.rank, tier.pct, tier.amount)


async def _db_upsert_participant(quiz_id, wallet: str, username: str, avatar_url: Optional[str] = None):
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO zclash_quiz_participants (quiz_id, wallet_address, username, avatar_url)
            VALUES ($1,$2,$3,$4)
            ON CONFLICT (quiz_id, wallet_address) DO NOTHING
        """, quiz_id, wallet, username, avatar_url)


async def _db_save_progress(quiz_id: str, current_q: int, players: dict):
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "UPDATE zclash_quizzes SET current_question_index=$1 WHERE id=$2",
                current_q, quiz_id,
            )
            for addr, p in players.items():
                await conn.execute("""
                    UPDATE zclash_quiz_participants SET points=$1, streak=$2
                    WHERE quiz_id=$3 AND wallet_address=$4
                """, p.get("points", 0), p.get("streak", 0), quiz_id, addr)


async def _db_finalize_tournament(quiz_id: str, final_lb: list):
    async with pool.acquire() as conn:
        async with conn.transaction():
            for entry in final_lb:
                await conn.execute("""
                    UPDATE zclash_quiz_participants SET final_points=$1, final_rank=$2
                    WHERE quiz_id=$3 AND wallet_address=$4
                """, entry["points"], entry["rank"], quiz_id, entry["walletAddress"])
            await conn.execute("""
                UPDATE zclash_quizzes SET status='finished', finished_at=NOW() WHERE id=$1
            """, quiz_id)


async def _db_finalize_duel(quiz_id: str, winner: Optional[str], code: str):
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("""
                UPDATE zclash_duels
                SET status='finished', finished_at=NOW(), winner_address=$1
                WHERE id=$2
            """, winner, quiz_id)
            # Update player stats
            await conn.execute("""
                UPDATE players SET total_duels = COALESCE(total_duels,0) + 1
                WHERE wallet_address IN (
                    SELECT wallet_address FROM zclash_duel_participants WHERE duel_id=$1
                )
            """, quiz_id)
            if winner:
                await conn.execute(
                    "UPDATE players SET total_wins=COALESCE(total_wins,0)+1 WHERE wallet_address=$1",
                    winner,
                )
                await conn.execute("""
                    UPDATE players SET total_losses=COALESCE(total_losses,0)+1
                    WHERE wallet_address IN (
                        SELECT wallet_address FROM zclash_duel_participants
                        WHERE duel_id=$1 AND wallet_address!=$2
                    )
                """, quiz_id, winner)


async def _mark_quiz_distributed(quiz_id: str):
    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE zclash_quizzes
            SET rewards_distributed=true, rewards_distributed_at=NOW()
            WHERE id=$1
        """, quiz_id)


# ═══════════════════════════════════════════════════════════════════════════════
# TOURNAMENT GAME LOOP
# ═══════════════════════════════════════════════════════════════════════════════

async def dispatch_tournament_rewards(code: str, final_lb: List[dict]):
    quiz       = quizzes.get(code)
    reward_cfg = quiz.get("reward") if quiz else None
    if not reward_cfg or reward_cfg.get("poolAmount", 0) <= 0:
        return
    if not reward_cfg.get("isFunded"):
        logger.warning("[%s] Reward not funded — skipping dispatch", code)
        return

    await asyncio.sleep(2)
    creator_addr  = quiz.get("creatorAddress", "")
    pool_amount   = float(reward_cfg["poolAmount"])
    dist_type     = reward_cfg.get("distributionType", "equal")
    distribution  = reward_cfg.get("distribution", [])
    total_winners = int(reward_cfg.get("totalWinners", 1))
    quiz_db_id    = quiz.get("db_id")

    valid = [e for e in final_lb if e["walletAddress"] != creator_addr]
    if not valid:
        return

    winners: List[FinalizeWinner] = []

    if dist_type == "equal":
        actual      = valid[:total_winners]
        amount_each = round(pool_amount / len(actual), 8)
        for p in actual:
            winners.append(FinalizeWinner(address=p["walletAddress"], amount=amount_each, rank=p["rank"]))
    elif dist_type == "quadratic":
        actual  = valid[:total_winners]
        weights = [math.sqrt(max(p.get("points", 0), 0)) for p in actual]
        total_w = sum(weights)
        for i, p in enumerate(actual):
            if total_w > 0:
                amt = round(pool_amount * weights[i] / total_w, 8)
                if amt > 0:
                    winners.append(FinalizeWinner(address=p["walletAddress"], amount=amt, rank=p["rank"]))
    elif dist_type in ("custom_tiers", "custom"):
        for tier in distribution:
            rank = int(tier.get("rank", 0))
            amt  = round(float(tier.get("amount", 0)), 8)
            if rank < 1 or amt <= 0:
                continue
            player = next((e for e in valid if e.get("rank") == rank), None)
            if player:
                winners.append(FinalizeWinner(address=player["walletAddress"], amount=amt, rank=rank))

    if not winners:
        return

    amounts_list = [{"address": w.address, "amount": w.amount} for w in winners]
    try:
        opid = await zcash_rpc("z_sendmany", [ZCLASH_PLATFORM_ADDR, amounts_list, 1, 0.0001])
        txid = await wait_for_zec_send(opid)
        logger.info("[%s] ZEC sent txid=%s", code, txid)

        if quiz_db_id:
            async with pool.acquire() as conn:
                for w in winners:
                    p_entry  = next((p for p in valid if p["walletAddress"] == w.address), None)
                    username = p_entry.get("username", "") if p_entry else ""
                    points   = p_entry.get("points", 0)   if p_entry else 0
                    await conn.execute("""
                        INSERT INTO zclash_quiz_reward_payouts
                            (quiz_id, wallet_address, username, rank, points, amount_zec, status, tx_hash)
                        VALUES ($1,$2,$3,$4,$5,$6,'sent',$7)
                        ON CONFLICT (quiz_id, wallet_address) DO UPDATE
                            SET amount_zec=EXCLUDED.amount_zec, rank=EXCLUDED.rank,
                                status=CASE WHEN zclash_quiz_reward_payouts.status='claimed'
                                            THEN 'claimed' ELSE 'sent' END,
                                tx_hash=EXCLUDED.tx_hash
                    """, quiz_db_id, w.address, username, w.rank, points, w.amount, txid)
            await _mark_quiz_distributed(quiz_db_id)

        await broadcast(code, {
            "type":    "rewards_dispatched",
            "txid":    txid,
            "winners": [{"address": w.address, "amount": w.amount, "rank": w.rank} for w in winners],
            "message": "ZEC rewards sent!",
        })
    except Exception as exc:
        logger.error("[%s] Tournament reward dispatch failed: %s", code, exc)
        traceback.print_exc()


async def internal_reward_processor():
    """Background task: auto-dispatch unfulfilled tournament rewards."""
    logger.info("Reward processor started")
    await asyncio.sleep(30)
    while True:
        try:
            async with pool.acquire() as conn:
                pending = await conn.fetch("""
                    SELECT q.id, q.code FROM zclash_quizzes q
                    INNER JOIN zclash_quiz_rewards r ON r.quiz_id = q.id
                    WHERE q.status='finished' AND r.reward_is_funded=true
                      AND q.rewards_distributed=false AND r.pool_amount > 0
                      AND q.mode='tournament'
                    ORDER BY q.updated_at ASC
                """)
            for row in pending:
                code = row["code"].upper()
                if code not in quizzes:
                    continue
                async with pool.acquire() as conn:
                    participants = await conn.fetch("""
                        SELECT wallet_address, username,
                               COALESCE(final_points, points, 0) as points,
                               COALESCE(final_rank, 0) as rank
                        FROM zclash_quiz_participants WHERE quiz_id=$1
                        ORDER BY COALESCE(final_rank, 9999) ASC,
                                 COALESCE(final_points, points, 0) DESC
                    """, row["id"])
                lb = [
                    {"walletAddress": p["wallet_address"], "username": p["username"],
                     "points": p["points"], "rank": p["rank"] if p["rank"] > 0 else (i + 1)}
                    for i, p in enumerate(participants)
                ]
                await dispatch_tournament_rewards(code, lb)
        except Exception as exc:
            logger.error("Reward processor error: %s", exc)
        await asyncio.sleep(60)


async def run_tournament_loop(code: str, start_from: int = 0):
    quiz       = quizzes[code]
    state      = game_state[code]
    questions  = quiz["questions"]
    quiz_db_id = quiz.get("db_id")
    creator    = quiz.get("creatorAddress", "")

    state["status"]      = "active"
    quiz["status"]       = "active"

    if start_from == 0:
        for i in range(3, 0, -1):
            await broadcast(code, {"type": "countdown", "value": i})
            await asyncio.sleep(1)

    for q_idx in range(start_from, len(questions)):
        question = questions[q_idx]
        state["current_q"]       = q_idx
        state["answers"][q_idx]  = {}

        for addr in state["players"]:
            state["players"][addr]["pointsThisRound"]   = 0
            state["players"][addr]["answeredCorrectly"] = False

        await broadcast(code, {
            "type":      "question",
            "index":     q_idx,
            "total":     len(questions),
            "question":  question["question"],
            "options":   question["options"],
            "timeLimit": question.get("timeLimit", quiz["timePerQuestion"]),
            "startedAt": utc_now_ms(),
        })
        await asyncio.sleep(question.get("timeLimit", quiz["timePerQuestion"]))

        correct_id = question["correctId"]
        for addr, ans in state["answers"].get(q_idx, {}).items():
            if addr == creator:
                continue
            is_correct = ans["answerId"] == correct_id
            pts        = calc_tournament_points(question.get("timeLimit", quiz["timePerQuestion"]),
                                                ans["timeTaken"], is_correct)
            player = state["players"].get(addr)
            if player:
                player["points"]          += pts
                player["pointsThisRound"]  = pts
                player["answeredCorrectly"] = is_correct
                player["streak"] = (player.get("streak", 0) + 1) if is_correct else 0
                await send_to_player(code, addr, {
                    "type":         "answer_result",
                    "isCorrect":    is_correct,
                    "pointsEarned": pts,
                    "correctId":    correct_id,
                    "streak":       player["streak"],
                })

        await broadcast(code, {
            "type":        "question_end",
            "correctId":   correct_id,
            "correctText": next((o["text"] for o in question["options"] if o["id"] == correct_id), ""),
        })
        await asyncio.sleep(2)

        is_last = q_idx == len(questions) - 1
        lb = leaderboard_snapshot(code)
        await broadcast(code, {"type": "leaderboard", "entries": lb, "questionIndex": q_idx, "isLast": is_last})

        if quiz_db_id:
            asyncio.create_task(_db_save_progress(quiz_db_id, q_idx + 1, {
                addr: p for addr, p in state["players"].items() if addr != creator
            }))

        if not is_last:
            await asyncio.sleep(6)

    await asyncio.sleep(8)
    final_lb = leaderboard_snapshot(code)
    state["status"] = "finished"
    quiz["status"]  = "finished"

    if quiz_db_id:
        asyncio.create_task(_db_finalize_tournament(quiz_db_id, final_lb))

    reward_cfg = quiz.get("reward")
    await broadcast(code, {
        "type":             "game_over",
        "mode":             "tournament",
        "finalLeaderboard": final_lb,
        "reward": {
            "poolAmount":   reward_cfg.get("poolAmount", 0),
            "tokenSymbol":  "ZEC",
            "totalWinners": reward_cfg.get("totalWinners", 0),
        } if reward_cfg else None,
    })
    asyncio.create_task(dispatch_tournament_rewards(code, final_lb))


# ═══════════════════════════════════════════════════════════════════════════════
# DUEL GAME LOOP
# ═══════════════════════════════════════════════════════════════════════════════

async def _settle_duel(code: str, winner: Optional[str], quiz: dict):
    escrow_address   = quiz.get("escrowAddress", "")
    stake_per_player = float(quiz.get("stakeAmount", 0))
    players          = game_state.get(code, {}).get("players", {})
    wallets          = [w for w in players]
    total_staked     = stake_per_player * 2

    if not escrow_address or total_staked <= 0:
        logger.info("[%s] No escrow stake to settle", code)
        return

    try:
        if winner:
            txid = await settle_winner(winner, total_staked, code)
            logger.info("[%s] Duel settled winner=%s tx=%s", code, winner, txid)
            await broadcast(code, {"type": "settled", "winner": winner, "txid": txid})
        else:
            if len(wallets) < 2:
                return
            tx1, tx2 = await refund_both(wallets[0], wallets[1], stake_per_player, code)
            logger.info("[%s] Duel tied — refunded both tx1=%s tx2=%s", code, tx1, tx2)
            await broadcast(code, {"type": "settled", "winner": None, "tx1": tx1, "tx2": tx2})
    except Exception as exc:
        logger.error("[%s] Duel settle failed: %s", code, exc)


async def run_duel_loop(code: str):
    import time as _time
    quiz  = quizzes[code]
    state = game_state[code]
    quiz_db_id = quiz.get("db_id")

    quiz["status"]  = "active"
    state["status"] = "active"

    if quiz_db_id:
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE zclash_duels SET status='active', started_at=NOW() WHERE id=$1",
                quiz_db_id,
            )

    await broadcast(code, {"type": "game_start", "message": "Duel starting in 3…"})
    await asyncio.sleep(3)

    rounds = quiz.get("rounds", [])

    for r_idx, rnd in enumerate(rounds):
        await broadcast(code, {
            "type":        "round_announce",
            "round":       rnd["type"],
            "roundIndex":  r_idx,
            "totalRounds": len(rounds),
            "timeLimit":   rnd["timeLimit"],
        })
        await asyncio.sleep(3)

        for q_idx, q in enumerate(rnd["questions"]):
            payload = {
                "roundIndex":     r_idx,
                "questionIndex":  q_idx,
                "totalQuestions": len(rnd["questions"]),
                "roundName":      rnd["type"],
                "startedAt":      int(_time.time() * 1000),
                "data": {
                    "question":  q["question"],
                    "options":   q["options"],
                    "timeLimit": rnd["timeLimit"],
                },
            }
            state["currentQuestion"] = payload
            await broadcast(code, {"type": "question", **payload})
            await asyncio.sleep(rnd["timeLimit"])
            state["currentQuestion"] = None

            ans_key       = f"{r_idx}_{q_idx}"
            round_answers = state["answers"].get(ans_key, {})
            q_scores:  Dict[str, int] = {}

            for wallet, ans in round_answers.items():
                correct = ans["answerId"] == q["correctId"]
                pts     = calc_duel_points(ans["timeTaken"], rnd["timeLimit"]) if correct else 0
                state["players"][wallet]["points"] += pts
                q_scores[wallet] = pts

                if quiz_db_id:
                    asyncio.create_task(_save_duel_answer(
                        quiz_db_id, wallet, r_idx, q_idx,
                        ans["answerId"], correct, ans["timeTaken"], pts,
                    ))

            await broadcast(code, {
                "type":           "question_end",
                "roundIndex":     r_idx,
                "questionIndex":  q_idx,
                "correctId":      q["correctId"],
                "questionScores": q_scores,
                "totalScores":    {w: p["points"] for w, p in state["players"].items()},
            })
            await asyncio.sleep(3)

        await broadcast(code, {
            "type":       "round_end",
            "roundIndex": r_idx,
            "roundType":  rnd["type"],
            "scores":     {w: p["points"] for w, p in state["players"].items()},
        })
        await asyncio.sleep(4)

    players = state["players"]
    scores  = {w: p["points"] for w, p in players.items()}
    wallets = list(scores.keys())

    if len(wallets) < 2 or scores.get(wallets[0]) == scores.get(wallets[1]):
        winner  = None
        outcome = "tie"
    else:
        winner  = max(scores, key=scores.__getitem__)
        outcome = "winner"

    quiz["status"]  = "finished"
    state["status"] = "finished"

    if quiz_db_id:
        asyncio.create_task(_db_finalize_duel(quiz_db_id, winner, code))

    asyncio.create_task(_settle_duel(code, winner, quiz))

    # Notifications
    if notif:
        stake = float(quiz.get("stakeAmount", 0))
        if outcome == "winner" and winner:
            loser = next(w for w in wallets if w != winner)
            asyncio.create_task(notif.notify_game_over(code, winner, loser, stake, "ZEC"))
        else:
            for wallet in wallets:
                asyncio.create_task(notif.send(
                    wallet, "game_over", "It's a tie!",
                    "The duel ended in a draw. Stakes refunded.", {"code": code},
                ))

    await broadcast(code, {
        "type":    "game_over",
        "mode":    "duel",
        "outcome": outcome,
        "winner":  winner,
        "finalScores": {
            w: {"username": players[w]["username"], "points": players[w]["points"]}
            for w in wallets
        },
        "canRematch": True,
    })


async def _save_duel_answer(quiz_id, wallet, r_idx, q_idx, answer_id, is_correct, time_taken, points):
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO zclash_duel_answers
                (quiz_id, wallet_address, round_index, question_index,
                 answer_id, is_correct, time_taken, points_awarded)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            ON CONFLICT (quiz_id, wallet_address, round_index, question_index)
            DO UPDATE SET answer_id=EXCLUDED.answer_id, is_correct=EXCLUDED.is_correct,
                          time_taken=EXCLUDED.time_taken, points_awarded=EXCLUDED.points_awarded
        """, quiz_id, wallet, r_idx, q_idx, answer_id, is_correct, time_taken, points)


async def _maybe_auto_start_duel(code: str):
    quiz  = quizzes.get(code)
    state = game_state.get(code)
    if not quiz or not state:
        return
    if quiz["mode"] != "duel" or state["status"] != "waiting":
        return
    players = state["players"]
    if (
        len(players) == 2
        and all(p.get("txVerified") for p in players.values())
        and all(p.get("ready") for p in players.values())
    ):
        wallets = list(players.keys())
        if notif:
            asyncio.create_task(notif.notify_game_starting(code, wallets))
        asyncio.create_task(run_duel_loop(code))


# ─── Forfeit / disconnect (duel) ──────────────────────────────────────────────

GRACE_SECONDS = 60


async def _disconnect_grace_duel(code: str, wallet: str, username: str):
    if game_state.get(code):
        game_state[code][f"disconnected_{wallet}"] = True

    for elapsed in range(GRACE_SECONDS):
        await asyncio.sleep(1)
        if game_state.get(code, {}).get(f"reconnected_{wallet}"):
            game_state[code].pop(f"reconnected_{wallet}", None)
            game_state[code].pop(f"disconnected_{wallet}", None)
            await broadcast(code, {"type": "player_rejoined", "wallet": wallet, "username": username})
            return
        if code not in quizzes or quizzes[code].get("status") != "active":
            return
        seconds_left = GRACE_SECONDS - elapsed - 1
        if seconds_left % 10 == 0 or seconds_left <= 5:
            await broadcast(code, {
                "type":        "reconnect_countdown",
                "wallet":      wallet,
                "username":    username,
                "secondsLeft": seconds_left,
            })

    if quizzes.get(code, {}).get("status") != "active":
        return

    players = game_state[code]["players"]
    winner  = next((w for w in players if w != wallet), None)
    if not winner:
        return

    quiz = quizzes[code]
    quiz["status"]                = "finished"
    game_state[code]["status"]    = "finished"

    if quiz.get("db_id"):
        asyncio.create_task(_db_finalize_duel(quiz["db_id"], winner, code))

    asyncio.create_task(_settle_duel(code, winner, quiz))

    stake = float(quiz.get("stakeAmount", 0))
    if notif:
        asyncio.create_task(notif.notify_game_over(code, winner, wallet, stake, "ZEC"))

    await broadcast(code, {
        "type":        "game_over",
        "mode":        "duel",
        "outcome":     "winner",
        "winner":      winner,
        "reason":      "forfeit",
        "forfeitedBy": wallet,
        "finalScores": {
            w: {"username": players[w]["username"], "points": players[w]["points"]}
            for w in players
        },
        "canRematch": True,
    })


# ═══════════════════════════════════════════════════════════════════════════════
# FASTAPI APP
# ═══════════════════════════════════════════════════════════════════════════════

@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, notif
    db_url = DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")
    if db_url.startswith("postgres://"):
        db_url = db_url.replace("postgres://", "postgresql://", 1)

    pool = await asyncpg.create_pool(
        dsn=db_url, min_size=5, max_size=20,
        statement_cache_size=0, server_settings={"jit": "off"},
    )
    logger.info("DB pool ready")

    notif = NotificationService(pool, notify_conn)
    zcash_configure(pool)   # zcash_engine local-signing mode needs DB access

    try:
        info = await zcash_ping()
        logger.info("zcashd connected — chain=%s blocks=%s", info.get("chain"), info.get("blocks"))
    except Exception as exc:
        logger.warning("zcashd not reachable: %s", exc)

    await load_quizzes_from_db()
    await load_active_quizzes()
    asyncio.create_task(internal_reward_processor())
    asyncio.create_task(_nightly_snapshot_loop())
    yield
    await pool.close()
    logger.info("DB pool closed")


app = FastAPI(title="zClash — Tournament + Duel", version="4.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"],
    allow_headers=["*"], allow_credentials=True,
)

quiz_router   = APIRouter(prefix="/api/quiz",   tags=["tournament"])
duel_router   = APIRouter(prefix="/api/duel",   tags=["duel"])
verify_router = APIRouter(prefix="/api/verify", tags=["verify"])
ws_router     = APIRouter(tags=["websocket"])


# ─── Health ───────────────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"status": "ok", "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()}


# ─── Players / Profile ────────────────────────────────────────────────────────

@app.post("/api/players/register")
async def register_player(wallet: str, username: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO players (wallet_address, username)
            VALUES ($1,$2) ON CONFLICT (wallet_address) DO UPDATE SET username=EXCLUDED.username
        """, wallet, username)
    return {"success": True}


@app.get("/api/players/{wallet}")
async def get_player(wallet: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM players WHERE wallet_address=$1", wallet)
        if not row:
            uname = f"User{wallet[-4:].upper()}"
            await conn.execute("""
                INSERT INTO players (wallet_address, username)
                VALUES ($1,$2) ON CONFLICT DO NOTHING
            """, wallet, uname)
            row = await conn.fetchrow("SELECT * FROM players WHERE wallet_address=$1", wallet)
    if not row:
        raise HTTPException(status_code=404, detail="Player not found")
    return dict(row)


_PROFILE_COLS = """
    wallet_address, username,
    COALESCE(avatar_url,'')      AS avatar_url,
    COALESCE(bio,'')             AS bio,
    COALESCE(email,'')           AS email,
    COALESCE(phone,'')           AS phone,
    COALESCE(wallet_verified,FALSE) AS wallet_verified
"""
_USERNAME_RE = re.compile(r"^[a-zA-Z0-9_]+$")
_TADDR_RE    = re.compile(r"^t[13][a-km-zA-HJ-NP-Z1-9]{33}$")
VERIFY_EXPIRY_MINUTES = 30
VERIFY_MIN_AMOUNT_ZEC = 0.00001


def _is_valid_taddress(address: str) -> bool:
    if not address:
        return False
    address = address.strip()
    if _TADDR_RE.match(address):
        return True
    return len(address) == 35 and (address.startswith("tm") or address.startswith("t2"))


def _validate_username(username: str) -> Optional[str]:
    if len(username) < 3:
        return "Username must be at least 3 characters"
    if len(username) > 24:
        return "Username must be 24 characters or fewer"
    if not _USERNAME_RE.match(username):
        return "Letters, numbers, and underscores only"
    return None


@app.get("/api/profile/{wallet}")
async def get_profile(wallet: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(f"SELECT {_PROFILE_COLS} FROM players WHERE wallet_address=$1", wallet)
    return {"success": True, "profile": dict(row) if row else None}


@app.post("/api/profile/sync")
async def sync_profile(body: SyncProfileRequest):
    wallet   = normalize_address(body.wallet_address)
    username = (body.username or "").strip() or f"user_{wallet[-4:]}"
    if not wallet:
        raise HTTPException(status_code=400, detail="wallet_address required")
    async with pool.acquire() as conn:
        row = await conn.fetchrow(f"SELECT {_PROFILE_COLS} FROM players WHERE wallet_address=$1", wallet)
        if row and row["username"]:
            return {"success": True, "profile": dict(row)}
        row = await conn.fetchrow(f"""
            INSERT INTO players (wallet_address, username, avatar_url, email, updated_at)
            VALUES ($1,$2,$3,$4,now())
            ON CONFLICT (wallet_address) DO UPDATE
                SET username=CASE WHEN players.username IS NULL THEN EXCLUDED.username ELSE players.username END,
                    updated_at=now()
            RETURNING {_PROFILE_COLS}
        """, wallet, username, body.avatar_url or "", body.email or "")
    return {"success": True, "profile": dict(row)}


@app.post("/api/profile/update")
async def update_profile(body: UpdateProfileRequest):
    wallet   = normalize_address(body.wallet_address)
    username = body.username.strip()
    if not wallet:
        raise HTTPException(status_code=400, detail="wallet_address required")
    err = _validate_username(username)
    if err:
        raise HTTPException(status_code=400, detail=err)
    async with pool.acquire() as conn:
        verified_row = await conn.fetchrow(
            "SELECT COALESCE(wallet_verified,FALSE) AS wallet_verified FROM players WHERE wallet_address=$1",
            wallet,
        )
        if not verified_row or not verified_row["wallet_verified"]:
            raise HTTPException(
                status_code=403,
                detail="Verify wallet ownership before editing your profile",
            )
        conflict = await conn.fetchrow(
            "SELECT wallet_address FROM players WHERE LOWER(username)=LOWER($1) AND wallet_address!=$2",
            username, wallet,
        )
        if conflict:
            raise HTTPException(status_code=409, detail="Username already taken")
        row = await conn.fetchrow(f"""
            INSERT INTO players (wallet_address, username, avatar_url, bio, email, phone, updated_at)
            VALUES ($1,$2,$3,$4,$5,$6,now())
            ON CONFLICT (wallet_address) DO UPDATE
                SET username=EXCLUDED.username, avatar_url=EXCLUDED.avatar_url,
                    bio=EXCLUDED.bio, email=EXCLUDED.email, phone=EXCLUDED.phone, updated_at=now()
            RETURNING {_PROFILE_COLS}
        """, wallet, username, body.avatar_url or "", body.bio or "", body.email or "", body.phone or "")
    return {"success": True, "profile": dict(row)}


@app.post("/api/profile/check-availability")
async def check_availability(body: CheckAvailabilityRequest):
    if body.field.lower() != "username":
        return {"available": True}
    err = _validate_username(body.value.strip())
    if err:
        return {"available": False, "message": err}
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT wallet_address FROM players WHERE LOWER(username)=LOWER($1) AND wallet_address!=$2",
            body.value.strip(), normalize_address(body.current_wallet),
        )
    return {"available": not row, "message": "Available" if not row else "Username taken"}


# ─── Wallet ownership verification ────────────────────────────────────────────
# Proves the caller controls the t-address they claim, by requiring them to
# spend from it: we hand out a one-time deposit address, they send any small
# amount from their own wallet, and we check that address shows up in the
# transaction's inputs (only the private-key holder can produce that).

@verify_router.post("/wallet/start")
async def start_wallet_verification(body: StartWalletVerificationRequest):
    wallet = normalize_address(body.wallet_address)
    if not wallet:
        raise HTTPException(status_code=400, detail="wallet_address required")
    if not _is_valid_taddress(wallet):
        raise HTTPException(status_code=400, detail="Invalid Zcash t-address")

    _check_rate_limit(f"verify-start:{wallet}")

    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT COALESCE(wallet_verified,FALSE) AS wallet_verified,
                   verify_address, verify_expires_at
            FROM players WHERE wallet_address=$1
        """, wallet)

    if row and row["wallet_verified"]:
        return {"success": True, "alreadyVerified": True}

    now = datetime.datetime.now(datetime.timezone.utc)
    if row and row["verify_address"] and row["verify_expires_at"] and row["verify_expires_at"] > now:
        return {
            "success":       True,
            "verifyAddress": row["verify_address"],
            "minAmount":     VERIFY_MIN_AMOUNT_ZEC,
            "expiresAt":     row["verify_expires_at"].isoformat(),
        }

    verify_address = await create_verification_address(wallet)
    expires_at = now + datetime.timedelta(minutes=VERIFY_EXPIRY_MINUTES)

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO players (wallet_address, username, verify_address, verify_expires_at, updated_at)
            VALUES ($1, $2, $3, $4, now())
            ON CONFLICT (wallet_address) DO UPDATE
                SET verify_address=EXCLUDED.verify_address,
                    verify_expires_at=EXCLUDED.verify_expires_at,
                    updated_at=now()
        """, wallet, f"user_{wallet[-4:]}", verify_address, expires_at)

    return {
        "success":       True,
        "verifyAddress": verify_address,
        "minAmount":     VERIFY_MIN_AMOUNT_ZEC,
        "expiresAt":     expires_at.isoformat(),
    }


@verify_router.post("/wallet/confirm")
async def confirm_wallet_verification(body: ConfirmWalletVerificationRequest):
    wallet = normalize_address(body.wallet_address)
    txid   = (body.txid or "").strip()
    if not wallet:
        raise HTTPException(status_code=400, detail="wallet_address required")
    if not txid:
        raise HTTPException(status_code=400, detail="txid required")

    _check_rate_limit(f"verify-confirm:{wallet}")

    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT COALESCE(wallet_verified,FALSE) AS wallet_verified,
                   verify_address, verify_expires_at
            FROM players WHERE wallet_address=$1
        """, wallet)

    if row and row["wallet_verified"]:
        return {"success": True, "verified": True, "alreadyVerified": True}

    if not row or not row["verify_address"]:
        raise HTTPException(status_code=400, detail="No pending verification — start again")

    now = datetime.datetime.now(datetime.timezone.utc)
    if row["verify_expires_at"] and row["verify_expires_at"] <= now:
        raise HTTPException(status_code=400, detail="Verification window expired — start again")

    result = await verify_address_ownership(
        txid            = txid,
        deposit_address = row["verify_address"],
        claimed_address = wallet,
    )

    if not result["verified"]:
        return {"success": False, "verified": False, "reason": result.get("reason")}

    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE players
            SET wallet_verified=TRUE, verify_txid=$1, updated_at=now()
            WHERE wallet_address=$2
        """, txid, wallet)

    return {"success": True, "verified": True, "amount": result.get("amount")}


@verify_router.get("/wallet/{wallet}/status")
async def wallet_verification_status(wallet: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT COALESCE(wallet_verified,FALSE) AS wallet_verified FROM players WHERE wallet_address=$1",
            wallet,
        )
    return {"verified": bool(row and row["wallet_verified"])}


# ─── Ranks ────────────────────────────────────────────────────────────────────

async def _take_rank_snapshot():
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT wallet_address FROM players WHERE COALESCE(total_duels,0)>0 "
            "ORDER BY total_wins DESC, total_duels DESC"
        )
        if not rows:
            return
        today = datetime.date.today()
        await conn.executemany("""
            INSERT INTO rank_snapshots (wallet_address, rank_position, snapshotted_at)
            VALUES ($1,$2,$3)
            ON CONFLICT (wallet_address, snapshotted_at) DO UPDATE SET rank_position=EXCLUDED.rank_position
        """, [(r["wallet_address"], idx + 1, today) for idx, r in enumerate(rows)])
    logger.info("Rank snapshot taken")


async def _nightly_snapshot_loop():
    while True:
        now      = datetime.datetime.utcnow()
        tomorrow = (now + datetime.timedelta(days=1)).replace(hour=0, minute=0, second=5, microsecond=0)
        await asyncio.sleep((tomorrow - now).total_seconds())
        try:
            await _take_rank_snapshot()
        except Exception as exc:
            logger.error("Rank snapshot failed: %s", exc)


@app.get("/api/ranks")
async def get_ranks(limit: int = Query(default=100, le=200)):
    yesterday = datetime.date.today() - datetime.timedelta(days=1)
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT p.wallet_address,
                   COALESCE(p.username,'Anonymous')  AS username,
                   COALESCE(p.avatar_url,'')         AS avatar_url,
                   COALESCE(p.total_wins,0)          AS total_wins,
                   COALESCE(p.total_duels,0)         AS total_duels,
                   COALESCE(p.total_earned,0.0)      AS total_earned,
                   ys.rank_position                  AS yesterday_rank
            FROM players p
            LEFT JOIN rank_snapshots ys ON ys.wallet_address=p.wallet_address AND ys.snapshotted_at=$1
            WHERE COALESCE(p.total_duels,0)>0
            ORDER BY p.total_wins DESC, p.total_duels DESC LIMIT $2
        """, yesterday, limit)
    players = []
    for i, row in enumerate(rows, start=1):
        d = dict(row)
        yp = d.pop("yesterday_rank")
        d["rank_delta"] = 0 if yp is None else yp - i
        players.append(d)
    return {"success": True, "players": players}


@app.post("/api/ranks/snapshot")
async def trigger_snapshot():
    await _take_rank_snapshot()
    return {"success": True}


# ─── Notifications ────────────────────────────────────────────────────────────

@app.get("/api/notifications/{wallet}")
async def get_notifications(wallet: str, limit: int = Query(default=20, le=50)):
    return {"success": True, "notifications": await notif.get_unread(wallet, limit)}


@app.get("/api/notifications/{wallet}/count")
async def get_unread_count(wallet: str):
    return {"success": True, "unread": await notif.unread_count(wallet)}


@app.post("/api/notifications/{wallet}/read/{notif_id}")
async def mark_read(wallet: str, notif_id: str):
    await notif.mark_read(wallet, notif_id)
    return {"success": True}


@app.post("/api/notifications/{wallet}/read-all")
async def mark_all_read(wallet: str):
    await notif.mark_all_read(wallet)
    return {"success": True}


# ═══════════════════════════════════════════════════════════════════════════════
# TOURNAMENT ROUTES  /api/quiz/...
# ═══════════════════════════════════════════════════════════════════════════════

@quiz_router.get("/list")
async def list_quizzes(mode: Optional[str] = None):
    # This is the TOURNAMENT list endpoint. Duels have their own lobby
    # (/api/duel/lobby) and must never appear here — otherwise the tournament
    # page renders duels. Force the filter to 'tournament' regardless of what
    # the caller passes; the only other accepted value is an explicit
    # 'tournament', and 'duel' is rejected so it can't be used to pull duels.
    if mode and mode != "tournament":
        raise HTTPException(
            status_code=400,
            detail="/api/quiz/list only serves tournaments — use /api/duel/lobby for duels",
        )
    mode = "tournament"
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT q.id, q.code, q.mode, q.title, q.description, q.cover_image_url,
                   q.status, q.creator_address, q.creator_username,
                   q.max_participants, q.created_at, q.start_time,
                   q.is_ai_generated, q.rewards_distributed,
                   q.stake_amount, q.escrow_address,
                   r.pool_amount, r.total_winners, r.reward_is_funded,
                   COUNT(p.id) AS player_count
            FROM zclash_quizzes q
            LEFT JOIN zclash_quiz_rewards     r ON r.quiz_id = q.id
            LEFT JOIN zclash_quiz_participants p ON p.quiz_id = q.id
            WHERE q.mode = 'tournament'
            GROUP BY q.id, r.pool_amount, r.total_winners, r.reward_is_funded
            ORDER BY q.created_at DESC LIMIT 100
        """)

    result = []
    for row in rows:
        if row["mode"] != "tournament":
            continue
        code         = row["code"].upper()
        db_count     = int(row["player_count"] or 0)
        memory_count = len(game_state.get(code, {}).get("players", {}))
        result.append({
            "code":             code,
            "mode":             row["mode"],
            "title":            row["title"] or "",
            "description":      row["description"] or "",
            "coverImageUrl":    row["cover_image_url"],
            "status":           row["status"] or "waiting",
            "creatorUsername":  row["creator_username"] or "",
            "creatorAddress":   row["creator_address"] or "",
            "totalQuestions":   quizzes.get(code, {}).get("totalQuestions", 0),
            "playerCount":      max(db_count, memory_count),
            "maxParticipants":  row["max_participants"] or 0,
            "createdAt":        row["created_at"].isoformat() if row["created_at"] else "",
            "startTime":        row["start_time"].isoformat() if row["start_time"] else None,
            "isAiGenerated":    row["is_ai_generated"] or False,
            "rewardsDistributed": row.get("rewards_distributed") or False,
            "stakeAmount":      float(row["stake_amount"] or 0),
            "reward": {
                "poolAmount":   float(row["pool_amount"]),
                "tokenSymbol":  "ZEC",
                "totalWinners": row["total_winners"] or 0,
                "isFunded":     row["reward_is_funded"] or False,
            } if row.get("pool_amount") else None,
        })

    order = {"active": 0, "waiting": 1, "finished": 2}
    result.sort(key=lambda x: (
        order.get(x["status"], 3),
        -(datetime.datetime.fromisoformat(x["createdAt"]).timestamp() if x["createdAt"] else 0),
    ))
    return {"success": True, "quizzes": result, "total": len(result)}


@quiz_router.get("/{code}")
async def get_quiz(code: str):
    code = code.upper()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT q.*, r.reward_is_funded, r.pool_amount, r.pool_zatoshis,
                   r.from_address, r.total_winners, r.distribution_type,
                   q.rewards_distributed
            FROM zclash_quizzes q
            LEFT JOIN zclash_quiz_rewards r ON r.quiz_id = q.id
            WHERE q.code=$1
        """, code)
    if not row:
        raise HTTPException(status_code=404, detail="Quiz not found")
    # This loader serves TOURNAMENTS only. A duel code must go through
    # /api/duel/{code}; loading it here returns tournament-shaped data the
    # duel lobby can't parse ("failed to load quiz"). Redirect the caller.
    if row.get("mode") == "duel":
        raise HTTPException(
            status_code=409,
            detail="This code is a duel — load it via /api/duel/{code}",
        )
    state    = game_state.get(code, {})
    pool_amt = float(row["pool_amount"]) if row.get("pool_amount") else 0
    reward   = {
        "poolAmount": pool_amt, "poolZatoshis": row.get("pool_zatoshis"),
        "tokenSymbol": "ZEC", "tokenDecimals": 8,
        "totalWinners": row.get("total_winners") or 0,
        "distributionType": row.get("distribution_type") or "equal",
        "isFunded": row.get("reward_is_funded") or False,
        "fromAddress": row.get("from_address"),
    } if pool_amt > 0 else None
    return {
        "success": True,
        "quiz": {
            **dict(row),
            "mode":         row.get("mode", "tournament"),
            "reward":       reward,
            "rewardsReady": row.get("rewards_distributed"),
            "playerCount":  len(state.get("players", {})),
            "stakeAmount":  float(row.get("stake_amount") or 0),
        },
    }


@quiz_router.get("/user/{wallet_address}")
async def get_user_quizzes(wallet_address: str):
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT q.id, q.code, q.mode, q.title, q.status, q.creator_address,
                   q.max_participants, q.created_at, r.pool_amount, r.total_winners,
                   COUNT(p.id) AS player_count
            FROM zclash_quizzes q
            LEFT JOIN zclash_quiz_rewards     r ON r.quiz_id = q.id
            LEFT JOIN zclash_quiz_participants p ON p.quiz_id = q.id
            WHERE LOWER(q.creator_address)=$1
            GROUP BY q.id, r.pool_amount, r.total_winners
            ORDER BY q.created_at DESC
        """, wallet_address)
    result = []
    for row in rows:
        code = row["code"].upper()
        result.append({
            "code":            code,
            "mode":            row["mode"],
            "title":           row["title"] or "",
            "status":          row["status"] or "waiting",
            "creatorAddress":  row["creator_address"] or "",
            "playerCount":     max(int(row["player_count"] or 0),
                                   len(game_state.get(code, {}).get("players", {}))),
            "maxParticipants": row["max_participants"] or 0,
            "createdAt":       row["created_at"].isoformat() if row["created_at"] else "",
            "reward": {
                "poolAmount":  float(row["pool_amount"]) if row["pool_amount"] else 0,
                "tokenSymbol": "ZEC",
                "totalWinners": row["total_winners"] or 0,
            } if row.get("pool_amount") else None,
        })
    return {"success": True, "quizzes": result, "total": len(result)}




@quiz_router.post("/generate-ai")
async def generate_quiz_ai(body: GenerateQuizRequest):
    data      = await generate_tournament_questions(body)
    title     = body.title or data.get("title", f"{body.topic} Quiz")
    questions = [QuizQuestion(**q) for q in data.get("questions", [])]
    if not questions:
        raise HTTPException(status_code=502, detail="AI returned no questions")

    code = make_code()
    q_dicts = [q.model_dump() for q in questions]
    reward_dict = None
    if body.reward:
        reward_dict = {**body.reward.model_dump(), "tokenSymbol": "ZEC", "isFunded": False}

    quiz = {
        "mode": "tournament", "code": code, "title": title,
        "description": f"AI-generated quiz about {body.topic} ({body.difficulty})",
        "questions": q_dicts, "timePerQuestion": body.timePerQuestion,
        "maxParticipants": body.maxParticipants, "startTime": body.startTime,
        "creatorAddress": body.creatorAddress, "creatorUsername": body.creatorUsername,
        "coverImageUrl": body.coverImageUrl, "status": "waiting",
        "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "totalQuestions": len(q_dicts), "isAiGenerated": True,
        "reward": reward_dict, "stakeAmount": 0, "escrowAddress": None,
    }
    quizzes[code]        = quiz
    game_state[code]     = _fresh_state()
    connections[code]    = []
    player_sockets[code] = {}

    async with pool.acquire() as conn:
        async with conn.transaction():
            quiz_id = await _db_insert_quiz(
                conn, code, "tournament", title,
                f"AI-generated quiz about {body.topic}",
                body.creatorAddress, body.creatorUsername, body.coverImageUrl,
                True, body.timePerQuestion, body.maxParticipants, body.startTime,
            )
            quiz["db_id"] = str(quiz_id)
            await _db_insert_questions(conn, quiz_id, questions)
            if body.reward:
                await _db_insert_reward(conn, quiz_id, body.reward)

    return {"success": True, "code": code, "quiz": quiz}


@quiz_router.post("/{code}/join")
async def join_quiz(code: str, body: JoinQuizRequest):
    code = code.upper()
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Quiz not found")
    quiz  = quizzes[code]
    state = game_state[code]

    if quiz.get("mode") == "duel":
        raise HTTPException(status_code=400, detail="Use /api/duel/{code}/join for duels")
    if state.get("status") == "finished":
        return {"success": False, "finished": True}

    creator = quiz.get("creatorAddress", "")
    if body.walletAddress == creator:
        return {"success": True, "isCreator": True, "status": state["status"]}

    max_p = quiz.get("maxParticipants", 0)
    if max_p > 0 and len(state["players"]) >= max_p:
        return {"success": False, "message": "Quiz is full"}

    if body.walletAddress not in state["players"]:
        state["players"][body.walletAddress] = {
            "walletAddress": body.walletAddress, "username": body.username,
            "avatarUrl": body.avatarUrl, "points": 0, "streak": 0,
            "pointsThisRound": 0, "answeredCorrectly": False,
            "joinedAt": utc_now_ms(), "isReady": False,
        }
        if quiz.get("db_id"):
            asyncio.create_task(_db_upsert_participant(
                quiz["db_id"], body.walletAddress, body.username, body.avatarUrl,
            ))

    player_list = [
        {"walletAddress": a, "username": p["username"], "avatarUrl": p.get("avatarUrl"),
         "points": p.get("points", 0), "isReady": p.get("isReady", False)}
        for a, p in state["players"].items() if a != creator
    ]
    asyncio.create_task(broadcast(code, {"type": "player_list", "players": player_list}))
    return {"success": True, "status": state["status"]}


@quiz_router.get("/{code}/results")
async def get_results(code: str):
    code = code.upper()
    async with pool.acquire() as conn:
        quiz_row = await conn.fetchrow("""
            SELECT q.*, r.pool_amount, r.total_winners, r.distribution_type,
                   r.reward_is_funded, r.from_address
            FROM zclash_quizzes q
            LEFT JOIN zclash_quiz_rewards r ON r.quiz_id = q.id
            WHERE q.code=$1
        """, code)
    if not quiz_row:
        raise HTTPException(status_code=404, detail="Quiz not found")
    if quiz_row["status"] != "finished":
        raise HTTPException(status_code=400, detail="Quiz not finished yet")

    async with pool.acquire() as conn:
        participants = await conn.fetch("""
            SELECT wallet_address, username, avatar_url,
                   COALESCE(final_rank,0) AS final_rank,
                   COALESCE(final_points,0) AS final_points,
                   COALESCE(points,0) AS points, COALESCE(streak,0) AS streak
            FROM zclash_quiz_participants WHERE quiz_id=$1
            ORDER BY COALESCE(final_rank,9999) ASC, COALESCE(final_points,points,0) DESC
        """, quiz_row["id"])
        payouts = await conn.fetch("""
            SELECT wallet_address, username, rank, points, amount_zec, status, tx_hash
            FROM zclash_quiz_reward_payouts WHERE quiz_id=$1
        """, quiz_row["id"])
        total_q = await conn.fetchval(
            "SELECT COUNT(*) FROM zclash_quiz_questions WHERE quiz_id=$1", quiz_row["id"]
        )

    leaderboard = [
        {
            "rank":          p["final_rank"] if p["final_rank"] > 0 else i + 1,
            "walletAddress": p["wallet_address"], "username": p["username"],
            "avatarUrl":     p["avatar_url"],
            "points":        p["final_points"] if p["final_points"] > 0 else p["points"],
            "streak":        p["streak"],
        }
        for i, p in enumerate(participants)
    ]
    payout_map = {
        w["wallet_address"]: {
            "amount": float(w["amount_zec"] or 0), "tokenSymbol": "ZEC",
            "status": w["status"] or "pending", "txHash": w["tx_hash"], "rank": w["rank"],
        }
        for w in payouts
    }
    return {
        "success":      True,
        "mode":         quiz_row.get("mode", "tournament"),
        "quiz":         {"code": code, "title": quiz_row["title"], "totalQuestions": total_q},
        "leaderboard":  leaderboard,
        "payouts":      payout_map,
        "totalPlayers": len(participants),
        "winnerAddress": quiz_row.get("winner_address"),
    }


@quiz_router.get("/{code}/payouts")
async def get_payouts(code: str):
    code = code.upper()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT id FROM zclash_quizzes WHERE code=$1", code)
        if not row:
            raise HTTPException(status_code=404, detail="Quiz not found")
        payouts = await conn.fetch("""
            SELECT wallet_address, username, rank, points, amount_zec, status, tx_hash
            FROM zclash_quiz_reward_payouts WHERE quiz_id=$1 ORDER BY rank
        """, row["id"])
    return {
        "success": True,
        "payouts": [
            {"walletAddress": p["wallet_address"], "username": p["username"],
             "rank": p["rank"], "points": p["points"],
             "amountZec": float(p["amount_zec"] or 0), "status": p["status"], "txHash": p["tx_hash"]}
            for p in payouts
        ],
    }


@quiz_router.delete("/{code}")
async def delete_quiz(code: str, walletAddress: str):
    code = code.upper()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, creator_address, status FROM zclash_quizzes WHERE code=$1", code
        )
        if not row:
            quizzes.pop(code, None); game_state.pop(code, None)
            raise HTTPException(status_code=404, detail="Quiz not found")
        if row["creator_address"] != walletAddress:
            raise HTTPException(status_code=403, detail="Only creator can delete")
        if row["status"] == "active":
            raise HTTPException(status_code=400, detail="Cannot delete a live quiz")
        quiz_id = row["id"]
        async with conn.transaction():
            await conn.execute("DELETE FROM zclash_quiz_question_options WHERE question_id IN (SELECT id FROM zclash_quiz_questions WHERE quiz_id=$1)", quiz_id)
            await conn.execute("DELETE FROM zclash_quiz_questions WHERE quiz_id=$1", quiz_id)
            await conn.execute("DELETE FROM zclash_quiz_reward_tiers WHERE quiz_id=$1", quiz_id)
            await conn.execute("DELETE FROM zclash_quiz_reward_payouts WHERE quiz_id=$1", quiz_id)
            await conn.execute("DELETE FROM zclash_duel_answers WHERE quiz_id=$1", quiz_id)
            await conn.execute("DELETE FROM zclash_quiz_participants WHERE quiz_id=$1", quiz_id)
            await conn.execute("DELETE FROM zclash_quiz_rewards WHERE quiz_id=$1", quiz_id)
            await conn.execute("DELETE FROM zclash_quizzes WHERE id=$1", quiz_id)

    for ws in connections.get(code, []):
        try:
            await ws.send_text(json.dumps({"type": "error", "message": "Quiz deleted by host."}))
            await ws.close(code=4004)
        except Exception:
            pass
    for d in (quizzes, game_state, connections, player_sockets):
        d.pop(code, None)
    return {"success": True}


@quiz_router.get("/{code}/debug")
async def debug_quiz(code: str):
    code  = code.upper()
    quiz  = quizzes.get(code)
    state = game_state.get(code)
    return {
        "quiz_exists":  bool(quiz),
        "mode":         quiz.get("mode") if quiz else None,
        "status":       state.get("status") if state else None,
        "player_count": len(state.get("players", {})) if state else 0,
        "db_id":        quiz.get("db_id") if quiz else None,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# DUEL ROUTES  /api/duel/...
# ═══════════════════════════════════════════════════════════════════════════════

@duel_router.get("/lobby")
async def duel_lobby(limit: int = Query(default=20, le=50), offset: int = Query(default=0)):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM public_duel_lobby LIMIT $1 OFFSET $2", limit, offset
        )
    return {"success": True, "duels": [dict(r) for r in rows]}



@duel_router.get("/{code}")
async def get_duel(code: str):
    code = code.upper()
    if code in quizzes and quizzes[code].get("mode") == "duel":
        return {"success": True, "duel": _safe_duel(quizzes[code])}
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM zclash_duels WHERE code=$1", code
        )
        if not row:
            raise HTTPException(status_code=404, detail="Duel not found")
    return {"success": True, "duel": dict(row)}


@duel_router.post("/{code}/join")
async def join_duel(code: str, body: JoinDuelRequest):
    code   = code.upper()
    joiner = normalize_address(body.walletAddress)

    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    quiz  = quizzes[code]
    state = game_state[code]

    if quiz.get("mode") != "duel":
        raise HTTPException(status_code=400, detail="Not a duel — use /api/quiz/{code}/join")
    if state["status"] != "waiting":
        raise HTTPException(status_code=400, detail="Duel not open")

    players = state["players"]
    if len(players) >= 2:
        raise HTTPException(status_code=400, detail="Duel is full")
    if joiner in players:
        return {"success": True, "escrowAddress": quiz["escrowAddress"], "duel": _safe_duel(quiz)}

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO players (wallet_address, username, last_seen_at) VALUES ($1,$2,NOW())
            ON CONFLICT (wallet_address) DO UPDATE SET last_seen_at=NOW()
        """, joiner, body.username)
        if quiz.get("db_id"):
            await conn.execute("""
                INSERT INTO zclash_duel_participants (duel_id, wallet_address, username)
                VALUES ($1,$2,$3) ON CONFLICT DO NOTHING
            """, quiz["db_id"], joiner, body.username)

    players[joiner] = {
        "walletAddress": joiner, "username": body.username, "avatarUrl": None,
        "points": 0, "txVerified": False, "ready": False, "joinedAt": utc_now_ms(),
    }

    creator = quiz.get("creatorAddress", "")
    if notif:
        asyncio.create_task(notif.notify_player_joined(code, body.username, creator))

    await broadcast(code, {
        "type":          "player_joined",
        "player":        {"walletAddress": joiner, "username": body.username},
        "escrowAddress": quiz["escrowAddress"],
        "stakeAmount":   quiz["stakeAmount"],
    })
    return {
        "success":       True,
        "escrowAddress": quiz["escrowAddress"],
        "stakeAmount":   quiz["stakeAmount"],
        "duel":          _safe_duel(quiz),
    }


@duel_router.get("/{code}/escrow")
async def get_escrow_info(code: str):
    code = code.upper()
    if code in quizzes:
        escrow = quizzes[code].get("escrowAddress", "")
        stake  = float(quizzes[code].get("stakeAmount", 0))
    else:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT escrow_address, stake_amount FROM zclash_duels WHERE code=$1", code
            )
        if not row:
            raise HTTPException(status_code=404, detail="Duel not found")
        escrow = row["escrow_address"]
        stake  = float(row["stake_amount"])
    balance = await get_escrow_balance(escrow)
    return {
        "success":        True,
        "escrowAddress":  escrow,
        "balanceZEC":     balance,
        "stakePerPlayer": stake,
        "totalExpected":  stake * 2,
    }


@duel_router.post("/{code}/sync-stake")
async def sync_stake(code: str, body: dict):
    code   = code.upper()
    wallet = body.get("walletAddress", "").strip()
    if not wallet:
        raise HTTPException(status_code=400, detail="walletAddress required")
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    quiz   = quizzes[code]
    state  = game_state[code]
    escrow = quiz.get("escrowAddress", "")
    if not escrow:
        raise HTTPException(status_code=500, detail="No escrow address")

    if state["players"].get(wallet, {}).get("txVerified"):
        return {"success": True, "verified": True, "alreadyVerified": True}

    stake_per = float(quiz.get("stakeAmount", 0))
    verified_count = sum(1 for p in state["players"].values() if p.get("txVerified"))
    has_staked = await verify_player_stake(escrow, stake_per, verified_count + 1)

    if not has_staked:
        balance = await get_escrow_balance(escrow)
        return {
            "success": False, "verified": False,
            "escrowBalance": balance, "escrowAddress": escrow,
            "expectedAmount": stake_per * (verified_count + 1),
        }

    state["players"].setdefault(wallet, {})["txVerified"] = True

    if quiz.get("db_id"):
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE zclash_duel_participants SET tx_verified=TRUE
                WHERE quiz_id=$1 AND wallet_address=$2
            """, quiz["db_id"], wallet)

    await broadcast(code, {"type": "stake_verified", "wallet": wallet})
    await _maybe_auto_start_duel(code)
    return {"success": True, "verified": True, "escrowAddress": escrow}


@duel_router.post("/{code}/on-chain-confirmed")
async def on_chain_confirmed(code: str, body: dict):
    code          = code.upper()
    player_wallet = normalize_address(body.get("playerWallet", ""))
    txid          = body.get("txid", "")
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")
    quiz = quizzes[code]
    if quiz.get("db_id") and player_wallet:
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE zclash_duel_participants SET tx_hash=$1
                WHERE quiz_id=$2 AND wallet_address=$3
            """, txid, quiz["db_id"], player_wallet)
    return {"success": True, "txid": txid}


@duel_router.post("/{code}/emergency-refund")
async def emergency_refund(code: str, body: dict):
    code   = code.upper()
    wallet = body.get("walletAddress", "").strip()
    if not wallet:
        raise HTTPException(status_code=400, detail="walletAddress required")
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    quiz = quizzes[code]
    if quiz.get("status") in ("finished", "settled"):
        raise HTTPException(status_code=400, detail="Duel already resolved")

    created_str = quiz.get("createdAt")
    if not created_str:
        raise HTTPException(status_code=400, detail="No createdAt")

    created_at = datetime.datetime.fromisoformat(created_str)
    elapsed    = (datetime.datetime.now(datetime.timezone.utc) - created_at).total_seconds()

    if elapsed < CHALLENGE_EXPIRY_S:
        raise HTTPException(status_code=400, detail=f"Duel not yet expired. {int(CHALLENGE_EXPIRY_S - elapsed)}s remaining.")

    players          = game_state[code]["players"]
    escrow           = quiz.get("escrowAddress", "")
    stake_per_player = float(quiz.get("stakeAmount", 0))

    if wallet not in players:
        raise HTTPException(status_code=403, detail="You are not in this duel")

    if len(players) == 1:
        if wallet != quiz.get("creatorAddress"):
            raise HTTPException(status_code=403, detail="Not the creator")
        quiz["status"] = "settled"
        txid = await emergency_refund_single(wallet, stake_per_player, code)
        if quiz.get("db_id"):
            async with pool.acquire() as conn:
                await conn.execute("UPDATE zclash_duels SET status='finished' WHERE id=$1", quiz["db_id"])
        return {"success": True, "txid": txid, "refundedZEC": stake_per_player}

    if elapsed < CHALLENGE_EXPIRY_S * 2:
        raise HTTPException(status_code=400, detail=f"Wait {int(CHALLENGE_EXPIRY_S * 2 - elapsed)}s more.")

    wallets_list  = list(players.keys())
    quiz["status"] = "settled"
    tx1, tx2 = await refund_both(wallets_list[0], wallets_list[1], stake_per_player, code)
    if quiz.get("db_id"):
        async with pool.acquire() as conn:
            await conn.execute("UPDATE zclash_duels SET status='finished' WHERE id=$1", quiz["db_id"])
    return {"success": True, "txid1": tx1, "txid2": tx2, "refundedZEC": stake_per_player}


@duel_router.post("/{code}/offer")
async def stake_offer(code: str, body: StakeOfferRequest):
    code   = code.upper()
    wallet = normalize_address(body.walletAddress)
    amount = round(body.amount, 8)
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")
    quiz = quizzes[code]
    quiz.setdefault("player_offers", {})[wallet] = amount
    await broadcast(code, {
        "type": "pre_lobby_offer", "wallet": wallet, "amount": amount,
        "username": body.username or wallet[:8],
        "sentAt": datetime.datetime.utcnow().isoformat(),
        "isCreator": wallet == quiz.get("creatorAddress"),
    })
    return {"success": True, "amount": amount}


@duel_router.post("/{code}/counter")
async def stake_counter(code: str, body: dict):
    code          = code.upper()
    creator       = normalize_address(body.get("creatorWallet", ""))
    target        = normalize_address(body.get("targetWallet", ""))
    amount        = float(body.get("amount", 0))
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")
    quiz = quizzes[code]
    if quiz.get("creatorAddress") != creator:
        raise HTTPException(status_code=403, detail="Only creator can counter")
    if amount <= 0:
        raise HTTPException(status_code=400, detail="Amount must be positive")
    await broadcast(code, {
        "type": "pre_lobby_counter", "fromWallet": creator, "targetWallet": target,
        "amount": amount, "sentAt": datetime.datetime.utcnow().isoformat(),
    })
    return {"success": True, "amount": amount}


@duel_router.post("/{code}/pre-lobby-accept")
async def pre_lobby_accept(code: str, body: dict):
    code   = code.upper()
    creator    = normalize_address(body.get("creatorWallet", ""))
    challenger = normalize_address(body.get("challengerWallet", ""))
    amount     = float(body.get("amount", 0))
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")
    quiz = quizzes[code]
    if quiz.get("creatorAddress") != creator:
        raise HTTPException(status_code=403, detail="Only creator can accept")
    quiz["stakeAmount"] = amount
    if quiz.get("db_id"):
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE zclash_duels SET stake_amount=$1 WHERE id=$2", amount, quiz["db_id"]
            )
    await broadcast(code, {
        "type": "pre_lobby_accepted", "amount": amount,
        "challenger": challenger, "escrowAddress": quiz.get("escrowAddress"),
    })
    return {"success": True, "amount": amount, "escrowAddress": quiz.get("escrowAddress")}


@duel_router.post("/{code}/rematch")
async def request_rematch(code: str, body: RematchRequest):
    code      = code.upper()
    requester = normalize_address(body.requesterWallet)
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    orig_quiz = quizzes[code]
    players   = game_state[code]["players"]
    if requester not in players:
        raise HTTPException(status_code=403, detail="You were not in this duel")

    opponent = next((w for w in players if w != requester), None)
    if not opponent:
        raise HTTPException(status_code=400, detail="No opponent found")

    topic        = orig_quiz.get("topic", orig_quiz.get("title", "General"))
    stake        = float(orig_quiz.get("stakeAmount", 0))
    req_username = players[requester].get("username", requester[:8])

    rounds_data    = await generate_duel_rounds(topic)
    new_escrow     = await create_escrow_address()
    new_code       = make_code()

    all_questions = [
        {**q, "timeLimit": rnd["timeLimit"]}
        for rnd in rounds_data["rounds"]
        for q in rnd["questions"]
    ]

    new_quiz = {
        "mode": "duel", "code": new_code, "title": f"{topic} Duel (Rematch)",
        "description": json.dumps(rounds_data), "topic": topic,
        "creatorAddress": requester, "creatorUsername": req_username,
        "coverImageUrl": orig_quiz.get("coverImageUrl"), "escrowAddress": new_escrow,
        "stakeAmount": stake, "inviteWallet": opponent, "isPublic": False,
        "status": "waiting", "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "isAiGenerated": True, "rounds": rounds_data["rounds"],
        "totalQuestions": len(all_questions), "rematchOf": code,
    }
    quizzes[new_code]        = new_quiz
    game_state[new_code]     = {**_fresh_state(), "currentQuestion": None, "answers": {}}
    connections[new_code]    = []
    player_sockets[new_code] = {}

    async with pool.acquire() as conn:
        async with conn.transaction():
            quiz_id = await _db_insert_quiz(
                conn, new_code, "duel", new_quiz["title"], json.dumps(rounds_data),
                requester, req_username, None, True, 30, 2, None,
                escrow_address=new_escrow, stake_amount=stake, invite_wallet=opponent,
            )
            new_quiz["db_id"] = str(quiz_id)
            q_objects = [QuizQuestion(**q) for q in all_questions]
            await _db_insert_questions(conn, quiz_id, q_objects)
            await conn.execute("""
                INSERT INTO zclash_duel_participants (duel_id, wallet_address, username) VALUES ($1,$2,$3)
            """, quiz_id, requester, req_username)

    game_state[new_code]["players"][requester] = {
        "walletAddress": requester, "username": req_username, "avatarUrl": None,
        "points": 0, "txVerified": False, "ready": False, "joinedAt": utc_now_ms(),
    }

    await broadcast(code, {
        "type": "rematch_ready", "newCode": new_code,
        "topic": topic, "stakeAmount": stake, "escrowAddress": new_escrow,
        "requesterWallet": requester, "requesterName": req_username,
    })
    return {"success": True, "newCode": new_code, "escrowAddress": new_escrow}


@duel_router.post("/{code}/rematch-invite")
async def rematch_invite(code: str, body: dict):
    code      = code.upper()
    requester = body.get("requesterWallet", "").strip()
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")
    quiz    = quizzes[code]
    players = game_state[code]["players"]
    if requester not in players:
        raise HTTPException(status_code=403, detail="Not in this duel")
    opponent = next((w for w in players if w != requester), None)
    await broadcast(code, {
        "type": "rematch_invite", "originalCode": code,
        "topic": quiz.get("topic", quiz.get("title", "")),
        "stakeAmount": quiz.get("stakeAmount", 0),
        "requesterWallet": requester,
        "requesterName": players[requester].get("username", requester[:8]),
    })

    async def _timeout():
        await asyncio.sleep(30)
        await broadcast(code, {"type": "rematch_timeout", "requesterWallet": requester})

    asyncio.create_task(_timeout())
    return {"success": True, "opponentWallet": opponent}


@duel_router.post("/{code}/rematch-decline")
async def rematch_decline(code: str, body: dict):
    code     = code.upper()
    decliner = body.get("declinerWallet", "").strip()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT username FROM players WHERE wallet_address=$1", decliner)
    name = row["username"] if row else decliner[:8]
    await broadcast(code, {"type": "rematch_declined", "declinerWallet": decliner, "declinerName": name})
    return {"success": True}


@duel_router.get("/{wallet}/history")
async def duel_history(wallet: str, limit: int = Query(default=10, le=50)):
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT q.code, q.title, q.stake_amount, q.status,
                   q.winner_address, q.created_at, q.finished_at
            FROM zclash_duels q
            JOIN zclash_duel_participants p ON p.duel_id = q.id
            WHERE p.wallet_address=$1
            ORDER BY q.created_at DESC LIMIT $2
        """, normalize_address(wallet), limit)
    return {"success": True, "history": [dict(r) for r in rows]}

"""
Paste these into zclash_merged.py.

Changes:
  1. GET  /api/fees              →  show fee breakdown before user sends anything
  2. _settle_duel()             →  uses settle_duel_winner / settle_duel_tie
  3. dispatch_tournament_rewards() → uses dispatch_tournament_prize
  4. POST /api/duel/{code}/verify-stake  →  validates stake + platform_fee total
"""

# ════════════════════════════════════════════════════════════════════════════
# FEE INFO  —  call this before showing "send ZEC" UI
# ════════════════════════════════════════════════════════════════════════════

@app.get("/api/fees")
async def get_fee_info(stakeAmount: float = 0.0, poolAmount: float = 0.0):
    """
    Informational only — shows fee breakdown at current price.
    Do NOT use these values for verification; locked ZEC amounts
    from quiz.platformFeeZec are used for that.
    """
    price  = await get_zec_usd_price()
    result = {}

    if stakeAmount > 0:
        fee_zec = usd_to_zec(0.25, price)
        result["duel"] = {
            "stakeAmount":    stakeAmount,
            "platformFeeZec": fee_zec,
            "platformFeeUsd": 0.25,
            "networkFee":     ZCASH_TX_FEE,
            "totalSend":      round(stakeAmount + fee_zec, 8),
            "winnerReceives": round(stakeAmount * 2 - ZCASH_TX_FEE, 8),
            "zecUsdPrice":    price,
        }

    if poolAmount > 0:
        fee_zec = round(poolAmount * TOURNAMENT_FEE_PCT, 8)
        result["tournament"] = {
            "poolAmount":     poolAmount,
            "platformFeeZec": fee_zec,
            "platformFeeUsd": round(fee_zec * price, 4),
            "networkFee":     ZCASH_TX_FEE,
            "totalSend":      round(poolAmount + fee_zec, 8),
            "winnersReceive": poolAmount,
            "zecUsdPrice":    price,
        }

    if not result:
        duel_fee = usd_to_zec(0.25, price)
        result = {
            "zecUsdPrice":            price,
            "duelPlatformFeeUsd":     0.25,
            "duelPlatformFeeZec":     duel_fee,
            "tournamentFeePct":       TOURNAMENT_FEE_PCT * 100,
            "zcashNetworkFee":        ZCASH_TX_FEE,
            "minDuelStakeUsd":        1.00,
            "minDuelStakeZec":        usd_to_zec(1.00, price),
            "minTournamentPoolUsd":   5.00,
            "minTournamentPoolZec":   usd_to_zec(5.00, price),
        }

    return {"success": True, **result}

# ════════════════════════════════════════════════════════════════════════════
# VERIFY STAKE  —  checks stake + platform fee, not just stake
# ════════════════════════════════════════════════════════════════════════════

@duel_router.post("/{code}/verify-stake")
async def verify_stake(code: str, body: dict):
    code   = code.upper()
    wallet = normalize_address(body.get("walletAddress", ""))
    txid   = (body.get("txid") or "").strip()

    if not wallet:
        raise HTTPException(status_code=400, detail="walletAddress required")
    if not txid:
        raise HTTPException(status_code=400, detail="txid required")
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    quiz   = quizzes[code]
    state  = game_state[code]
    player = state["players"].get(wallet)

    if not player:
        raise HTTPException(status_code=403, detail="You are not in this duel")

    if player.get("txVerified"):
        return {"success": True, "verified": True, "cached": True, "txid": player.get("txid")}

    player_escrow = player.get("escrowAddress")
    if not player_escrow:
        raise HTTPException(status_code=500, detail="No escrow address for this player")

    # Use the ZEC amount locked at creation time — no USD conversion here
    stake = float(quiz.get("stakeAmount", 0))

    # Platform fee was also locked at creation time in ZEC
    platform_fee_zec = float(quiz.get("platformFeeZec", 0))

    result = await verify_txid_to_address(
        txid              = txid,
        expected_address  = player_escrow,
        expected_amount   = stake,
        min_confirmations = 1,
        sweep_fee         = platform_fee_zec,
        sweep_memo        = f"duel-fee:{code}:{wallet[:8]}",
    )

    if not result["verified"]:
        return {
            "success":        False,
            "verified":       False,
            "reason":         result.get("reason"),
            "escrowAddress":  player_escrow,
            "expectedAmount": stake,
        }

    player["txVerified"] = True
    player["txid"]       = txid

    if quiz.get("db_id"):
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE zclash_duel_participants
                SET tx_verified=TRUE, tx_hash=$1
                WHERE duel_id=$2 AND wallet_address=$3
            """, txid, quiz["db_id"], wallet)

    await broadcast(code, {
        "type": "stake_verified", "wallet": wallet,
        "txid": txid, "amount": result["amount"],
        "confirmations": result["confirmations"],
    })
    await _maybe_auto_start_duel(code)

    return {
        "success": True, "verified": True,
        "txid": txid, "amount": result["amount"],
        "confirmations": result["confirmations"],
        "escrowAddress": player_escrow,
    }
    
# ════════════════════════════════════════════════════════════════════════════
# DUEL SETTLEMENT  —  replace _settle_duel() in zclash_merged.py
# ════════════════════════════════════════════════════════════════════════════

async def _settle_duel(code: str, winner: Optional[str], quiz: dict):
    """
    Called at end of duel game loop.

    Each player deposited:  stake + PLATFORM_FEE_PER_PLAYER
    zcashd wallet controls both escrow addresses so it can spend from either.

    Winner:  receives stake × 2  (platform fees stay in wallet, swept later)
    Tie:     each player receives their stake back  (platform fees kept)
    """
    stake_amount = float(quiz.get("stakeAmount", 0))
    players      = game_state.get(code, {}).get("players", {})
    wallets      = list(players.keys())

    if stake_amount <= 0:
        logger.info("[%s] No stake — skipping settlement", code)
        return

    try:
        if winner:
            txid = await settle_duel_winner(winner, stake_amount, code)
            logger.info("[%s] Duel settled  winner=%s  tx=%s", code, winner, txid)
            await broadcast(code, {
                "type":   "settled",
                "winner": winner,
                "txid":   txid,
                "payout": round(stake_amount * 2 - ZCASH_TX_FEE, 8),
            })
        else:
            if len(wallets) < 2:
                logger.warning("[%s] Tie but < 2 wallets", code)
                return
            tx1, tx2 = await settle_duel_tie(wallets[0], wallets[1], stake_amount, code)
            logger.info("[%s] Duel tie  tx1=%s  tx2=%s", code, tx1, tx2)
            await broadcast(code, {
                "type":    "settled",
                "winner":  None,
                "tx1":     tx1,
                "tx2":     tx2,
                "refund":  round(stake_amount - ZCASH_TX_FEE, 8),
            })
    except Exception as exc:
        logger.error("[%s] Duel settle failed: %s", code, exc)
        traceback.print_exc()


# ════════════════════════════════════════════════════════════════════════════
# TOURNAMENT REWARD DISPATCH  —  replace dispatch_tournament_rewards()
# ════════════════════════════════════════════════════════════════════════════

async def dispatch_tournament_rewards(code: str, final_lb: list):
    """
    Tournament prize distribution.

    Creator deposited:  pool_amount × 1.05
    We distribute:      pool_amount  (winners' share)
    Platform keeps:     pool_amount × 0.05  (already in pool address)

    The 5% platform fee was front-loaded in the creator's deposit,
    so we never need to subtract it here — we simply pay out pool_amount.
    """
    quiz       = quizzes.get(code)
    reward_cfg = quiz.get("reward") if quiz else None

    if not reward_cfg or float(reward_cfg.get("poolAmount", 0)) <= 0:
        return
    if not reward_cfg.get("isFunded"):
        logger.warning("[%s] Reward not funded — skipping dispatch", code)
        return

    await asyncio.sleep(2)

    creator_addr  = quiz.get("creatorAddress", "")
    pool_amount   = float(reward_cfg["poolAmount"])   # the pure prize pool (excl. platform fee)
    dist_type     = reward_cfg.get("distributionType", "equal")
    distribution  = reward_cfg.get("distribution", [])
    total_winners = int(reward_cfg.get("totalWinners", 1))
    quiz_db_id    = quiz.get("db_id")

    valid = [e for e in final_lb if e["walletAddress"] != creator_addr]
    if not valid:
        return

    # Build winner list with prize amounts
    winners: list[dict] = []

    if dist_type == "equal":
        actual      = valid[:total_winners]
        amount_each = round(pool_amount / len(actual), 8)
        for p in actual:
            winners.append({"address": p["walletAddress"], "amount": amount_each, "rank": p["rank"]})

    elif dist_type == "quadratic":
        import math
        actual  = valid[:total_winners]
        weights = [math.sqrt(max(p.get("points", 0), 0)) for p in actual]
        total_w = sum(weights)
        for i, p in enumerate(actual):
            amt = round(pool_amount * weights[i] / total_w, 8) if total_w > 0 else 0
            if amt > 0:
                winners.append({"address": p["walletAddress"], "amount": amt, "rank": p["rank"]})

    elif dist_type in ("custom_tiers", "custom"):
        for tier in distribution:
            rank = int(tier.get("rank", 0))
            amt  = round(float(tier.get("amount", 0)), 8)
            if rank < 1 or amt <= 0:
                continue
            player = next((e for e in valid if e.get("rank") == rank), None)
            if player:
                winners.append({"address": player["walletAddress"], "amount": amt, "rank": rank})

    if not winners:
        return

    # Send prizes one by one — dispatch_tournament_prize handles the network fee
    sent = []
    for w in winners:
        try:
            txid = await dispatch_tournament_prize(w["address"], w["amount"], code)
            sent.append({**w, "txid": txid, "status": "sent"})
            logger.info("[%s] Prize sent  rank=%s  to=%s  amount=%.8f  tx=%s",
                        code, w["rank"], w["address"], w["amount"], txid)
        except Exception as exc:
            logger.error("[%s] Prize send failed  to=%s: %s", code, w["address"], exc)
            sent.append({**w, "txid": None, "status": "failed", "error": str(exc)})

    # Persist payouts
    if quiz_db_id:
        async with pool.acquire() as conn:
            for entry in sent:
                p_data   = next((e for e in valid if e["walletAddress"] == entry["address"]), None)
                username = p_data.get("username", "") if p_data else ""
                points   = p_data.get("points", 0)   if p_data else 0
                await conn.execute("""
                    INSERT INTO zclash_quiz_reward_payouts
                        (quiz_id, wallet_address, username, rank, points,
                         amount_zec, status, tx_hash)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                    ON CONFLICT (quiz_id, wallet_address) DO UPDATE
                        SET amount_zec=EXCLUDED.amount_zec,
                            rank=EXCLUDED.rank,
                            status=EXCLUDED.status,
                            tx_hash=EXCLUDED.tx_hash
                """, quiz_db_id,
                     entry["address"], username,
                     entry["rank"], points,
                     entry["amount"], entry["status"], entry["txid"])
        await _mark_quiz_distributed(quiz_db_id)

    successful = [e for e in sent if e["status"] == "sent"]
    await broadcast(code, {
        "type":    "rewards_dispatched",
        "winners": successful,
        "message": f"{len(successful)}/{len(winners)} prizes sent!",
    })

@app.get("/api/prices")
async def get_prices():
    price = await get_zec_usd_price()
    return {
        "success": True,
        "zecUsd": price,
        "minimums": {
            "duelStakeUsd":       1.00,
            "duelPlatformFeeUsd": 0.25,
            "duelStakeZec":       usd_to_zec(1.00, price),
            "duelPlatformFeeZec": usd_to_zec(0.25, price),
            "tournamentPoolUsd":  5.00,
            "tournamentFeePct":   0.05,
        },
    }
# (duplicate mark-funded route removed — the canonical, verified
#  implementation lives below, after /api/quiz/create)

"""
Funding routes for zclash_merged.py
─────────────────────────────────────────────────────────────────────────────
TOURNAMENT
  • Creator funds ONE pool address (escrow_address on the quiz row)
  • POST /api/quiz/{code}/mark-funded   ← creator submits txid
  • Backend decodes tx, confirms output → pool address, correct amount
  • Sets reward_is_funded = true

DUEL / CHALLENGE
  • Creator  → sends to creatorEscrow  (quiz:{CODE}:creator)
  • Joiner   → sends to joinerEscrow   (quiz:{CODE}:joiner)
  • POST /api/duel/{code}/verify-stake  ← each player submits their own txid
  • Backend decodes tx, confirms output → that player's escrow, correct amount
  • Both verified → game auto-starts
─────────────────────────────────────────────────────────────────────────────
"""

# ════════════════════════════════════════════════════════════════════════════
# TOURNAMENT  —  creator funds prize pool
# ════════════════════════════════════════════════════════════════════════════

@quiz_router.post("/create")
async def create_quiz(body: CreateQuizRequest):
    code         = make_code()
    q_dicts      = [q.model_dump() for q in body.questions]
    reward_dict  = None
    pool_address = None
    platform_fee_zec = 0.0

    if body.reward and body.reward.poolAmount > 0:
        zec_price    = await get_zec_usd_price()
        min_pool_zec = usd_to_zec(5.00, zec_price)

        if body.reward.poolAmount < min_pool_zec:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Minimum pool is $5.00 USD "
                    f"({min_pool_zec:.6f} ZEC at ${zec_price:.2f})"
                ),
            )

        # Lock fee in ZEC at creation time — never recalculate from USD again
        platform_fee_zec = round(body.reward.poolAmount * TOURNAMENT_FEE_PCT, 8)
        pool_address     = await create_tournament_pool(code)

        reward_dict = {
            **body.reward.model_dump(),
            "tokenSymbol":    "ZEC",
            "isFunded":       False,
            "poolAddress":    pool_address,
            "platformFeeZec": platform_fee_zec,
            "totalSend":      round(body.reward.poolAmount + platform_fee_zec, 8),
        }

    quiz = {
        "mode":            "tournament",
        "code":            code,
        "title":           body.title,
        "description":     body.description,
        "questions":       q_dicts,
        "timePerQuestion": body.timePerQuestion,
        "maxParticipants": body.maxParticipants,
        "startTime":       body.startTime,
        "creatorAddress":  body.creatorAddress,
        "creatorUsername": body.creatorUsername,
        "coverImageUrl":   body.coverImageUrl,
        "status":          "waiting",
        "createdAt":       datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "totalQuestions":  len(q_dicts),
        "isAiGenerated":   False,
        "reward":          reward_dict,
        "escrowAddress":   pool_address,
        "stakeAmount":     0,
    }
    quizzes[code]        = quiz
    game_state[code]     = _fresh_state()
    connections[code]    = []
    player_sockets[code] = {}

    async with pool.acquire() as conn:
        async with conn.transaction():
            quiz_id = await _db_insert_quiz(
                conn, code, "tournament",
                body.title, body.description,
                body.creatorAddress, body.creatorUsername,
                body.coverImageUrl, False,
                body.timePerQuestion, body.maxParticipants,
                body.startTime,
                escrow_address=pool_address,
            )
            quiz["db_id"] = str(quiz_id)
            await _db_insert_questions(conn, quiz_id, body.questions)
            if body.reward and body.reward.poolAmount > 0:
                await _db_insert_reward(conn, quiz_id, body.reward)
                await conn.execute(
                    "UPDATE zclash_quizzes SET platform_fee_zec=$1 WHERE id=$2",
                    platform_fee_zec, quiz_id,
                )

    return {
        "success":     True,
        "code":        code,
        "poolAddress": pool_address,
        "quiz":        quiz,
    }

@quiz_router.post("/{code}/mark-funded")
async def mark_funded(code: str, body: MarkFundedRequest):
    code = code.upper()

    if not body.txHash:
        raise HTTPException(status_code=400, detail="txHash required")

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, escrow_address, platform_fee_zec FROM zclash_quizzes WHERE code=$1",
            code,
        )
    if not row:
        raise HTTPException(status_code=404, detail="Quiz not found")

    pool_address     = row["escrow_address"]
    quiz_id          = row["id"]
    quiz             = quizzes.get(code, {})
    reward           = quiz.get("reward") or {}
    pool_amount      = float(reward.get("poolAmount", 0))

    # Read the fee that was locked at creation — never recalculate from USD
    platform_fee_zec = float(
        reward.get("platformFeeZec")            # from in-memory quiz dict
        or row.get("platform_fee_zec")          # fallback: from DB
        or round(pool_amount * TOURNAMENT_FEE_PCT, 8)  # last resort
    )
    expected_send = round(pool_amount + platform_fee_zec, 8)

    if pool_address and pool_amount > 0:
        result = await verify_txid_to_address(
            txid              = body.txHash,
            expected_address  = pool_address,
            expected_amount   = expected_send,
            min_confirmations = 1,
            sweep_fee         = platform_fee_zec,
            sweep_memo        = f"tournament-fee:{code}",
        )
        if not result["verified"]:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Funding not confirmed: {result.get('reason')}. "
                    f"Expected {expected_send:.8f} ZEC "
                    f"({pool_amount:.8f} pool + {platform_fee_zec:.8f} platform fee)"
                ),
            )

    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE zclash_quizzes
            SET reward_is_funded=true,
                reward_fund_tx_hash=$1,
                reward_funded_at=NOW()
            WHERE id=$2
        """, body.txHash, quiz_id)
        await conn.execute("""
            UPDATE zclash_quiz_rewards
            SET reward_is_funded=true, from_address=$1, funded_at=NOW()
            WHERE quiz_id=$2
        """, body.fromAddress, quiz_id)

    if quiz.get("reward"):
        quiz["reward"]["isFunded"]    = True
        quiz["reward"]["fromAddress"] = body.fromAddress

    await broadcast(code, {
        "type":        "reward_funded",
        "isFunded":    True,
        "txHash":      body.txHash,
        "poolAddress": pool_address,
    })
    return {"success": True}

# ════════════════════════════════════════════════════════════════════════════
# DUEL CREATE  —  two escrow addresses, one per player
# ════════════════════════════════════════════════════════════════════════════

@duel_router.post("/create")
async def create_duel(body: CreateDuelRequest):
    # USD minimum check — only at creation time
    zec_price        = await get_zec_usd_price()
    min_stake_zec    = usd_to_zec(1.00, zec_price)
    platform_fee_zec = usd_to_zec(0.25, zec_price)

    if body.stakeAmount < min_stake_zec:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Minimum stake is $1.00 USD "
                f"({min_stake_zec:.8f} ZEC at ${zec_price:.2f})"
            ),
        )

    creator = normalize_address(body.creatorAddress)

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO players (wallet_address, username, last_seen_at)
            VALUES ($1,$2,NOW())
            ON CONFLICT (wallet_address) DO UPDATE
                SET username=EXCLUDED.username, last_seen_at=NOW()
        """, creator, body.creatorUsername)

    code   = make_code()
    invite = normalize_address(body.inviteWallet) if body.inviteWallet else None

    # Escrow first: if address creation fails we bail cheaply, instead of
    # burning a ~15s AI generation and THEN 500ing (what the logs showed).
    escrows        = await create_duel_escrows(code)
    creator_escrow = escrows["creatorEscrow"]
    joiner_escrow  = escrows["joinerEscrow"]

    rounds_data = await generate_duel_rounds(body.topic, body.questionCount)

    all_questions = [
        {**q, "timeLimit": rnd["timeLimit"]}
        for rnd in rounds_data["rounds"]
        for q in rnd["questions"]
    ]

    quiz = {
        "mode":               "duel",
        "code":               code,
        "title":              f"{body.topic} Duel",
        "description":        json.dumps(rounds_data),
        "topic":              body.topic,
        "creatorAddress":     creator,
        "creatorUsername":    body.creatorUsername,
        "coverImageUrl":      body.coverImageUrl,
        "escrowAddress":      creator_escrow,   # legacy field
        "creatorEscrow":      creator_escrow,
        "joinerEscrow":       joiner_escrow,
        "stakeAmount":        body.stakeAmount,
        "platformFeeZec":     platform_fee_zec,   # locked at creation
        "zecPriceAtCreation": zec_price,           # informational only
        "inviteWallet":       invite,
        "isPublic":           body.isPublic,
        "status":             "waiting",
        "createdAt":          datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "isAiGenerated":      True,
        "rounds":             rounds_data["rounds"],
        "totalQuestions":     len(all_questions),
    }
    quizzes[code]        = quiz
    game_state[code]     = {**_fresh_state(), "currentQuestion": None, "answers": {}}
    connections[code]    = []
    player_sockets[code] = {}

    async with pool.acquire() as conn:
        async with conn.transaction():
            duel_id = await _db_insert_duel(
                conn, code,
                quiz["title"], json.dumps(rounds_data), body.topic,
                creator, body.creatorUsername, body.coverImageUrl,
                body.stakeAmount, creator_escrow, creator_escrow,
                joiner_escrow, platform_fee_zec, zec_price,
                invite, body.isPublic,
            )
            quiz["db_id"] = str(duel_id)
            # Duels store questions inline in description (rounds_data) — no
            # separate questions table, matching how the duel loader reads them.
            await _db_insert_duel_participant(
                conn, duel_id, creator, body.creatorUsername, creator_escrow
            )

    game_state[code]["players"][creator] = {
        "walletAddress": creator,
        "username":      body.creatorUsername,
        "avatarUrl":     None,
        "points":        0,
        "escrowAddress": creator_escrow,
        "txVerified":    False,
        "txid":          None,
        "ready":         False,
        "joinedAt":      utc_now_ms(),
    }

    if notif and invite and not body.isPublic:
        asyncio.create_task(notif.send(
            invite, "challenge_invite",
            f"{body.creatorUsername} challenged you!",
            f"Topic: {body.topic} · Stake: {body.stakeAmount} ZEC · Code: {code}",
            {
                "code":          code,
                "stakeAmount":   body.stakeAmount,
                "escrowAddress": joiner_escrow,
            },
        ))

    return {
        "success":        True,
        "code":           code,
        "creatorEscrow":  creator_escrow,
        "joinerEscrow":   joiner_escrow,
        "platformFeeZec": platform_fee_zec,
        "totalSend":      round(body.stakeAmount + platform_fee_zec, 8),
        "quiz":           _safe_duel(quiz),
    }

# ════════════════════════════════════════════════════════════════════════════
# DUEL JOIN  —  return joiner's pre-generated escrow address
# ════════════════════════════════════════════════════════════════════════════

@duel_router.post("/{code}/join")
async def join_duel(code: str, body: JoinDuelRequest):
    code   = code.upper()
    joiner = normalize_address(body.walletAddress)

    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    quiz  = quizzes[code]
    state = game_state[code]

    if quiz.get("mode") != "duel":
        raise HTTPException(status_code=400, detail="Not a duel")
    if state["status"] != "waiting":
        raise HTTPException(status_code=400, detail="Duel not open")

    players = state["players"]
    if len(players) >= 2:
        raise HTTPException(status_code=400, detail="Duel is full")

    joiner_escrow    = quiz.get("joinerEscrow", "")
    platform_fee_zec = float(quiz.get("platformFeeZec", 0))

    if joiner in players:
        return {
            "success":        True,
            "escrowAddress":  joiner_escrow,
            "stakeAmount":    quiz["stakeAmount"],
            "platformFeeZec": platform_fee_zec,
            "totalSend":      round(quiz["stakeAmount"] + platform_fee_zec, 8),
            "duel":           _safe_duel(quiz),
        }

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO players (wallet_address, username, last_seen_at)
            VALUES ($1,$2,NOW())
            ON CONFLICT (wallet_address) DO UPDATE SET last_seen_at=NOW()
        """, joiner, body.username)
        if quiz.get("db_id"):
            await conn.execute("""
                INSERT INTO zclash_duel_participants (duel_id, wallet_address, username)
                VALUES ($1,$2,$3) ON CONFLICT DO NOTHING
            """, quiz["db_id"], joiner, body.username)

    players[joiner] = {
        "walletAddress": joiner,
        "username":      body.username,
        "avatarUrl":     None,
        "points":        0,
        "escrowAddress": joiner_escrow,
        "txVerified":    False,
        "txid":          None,
        "ready":         False,
        "joinedAt":      utc_now_ms(),
    }

    if notif:
        asyncio.create_task(
            notif.notify_player_joined(code, body.username, quiz.get("creatorAddress", ""))
        )

    await broadcast(code, {
        "type":          "player_joined",
        "player":        {"walletAddress": joiner, "username": body.username},
        "escrowAddress": joiner_escrow,
        "stakeAmount":   quiz["stakeAmount"],
        "platformFeeZec": platform_fee_zec,
        "totalSend":     round(quiz["stakeAmount"] + platform_fee_zec, 8),
    })

    return {
        "success":        True,
        "escrowAddress":  joiner_escrow,
        "stakeAmount":    quiz["stakeAmount"],
        "platformFeeZec": platform_fee_zec,
        "totalSend":      round(quiz["stakeAmount"] + platform_fee_zec, 8),
        "duel":           _safe_duel(quiz),
    }

# ════════════════════════════════════════════════════════════════════════════
# VERIFY STAKE  —  player submits txid, we decode it on-chain
# ════════════════════════════════════════════════════════════════════════════

@duel_router.post("/{code}/verify-stake")
async def verify_stake(code: str, body: dict):
    code   = code.upper()
    wallet = normalize_address(body.get("walletAddress", ""))
    txid   = (body.get("txid") or "").strip()

    if not wallet:
        raise HTTPException(status_code=400, detail="walletAddress required")
    if not txid:
        raise HTTPException(status_code=400, detail="txid required")
    if code not in quizzes:
        raise HTTPException(status_code=404, detail="Duel not found")

    quiz   = quizzes[code]
    state  = game_state[code]
    player = state["players"].get(wallet)

    if not player:
        raise HTTPException(status_code=403, detail="You are not in this duel")

    # Idempotent
    if player.get("txVerified"):
        return {
            "success":  True,
            "verified": True,
            "cached":   True,
            "txid":     player.get("txid"),
        }

    player_escrow = player.get("escrowAddress")
    if not player_escrow:
        raise HTTPException(status_code=500, detail="No escrow address for this player")

    # Both values locked at creation — no USD recalculation
    stake            = float(quiz.get("stakeAmount", 0))
    platform_fee_zec = float(quiz.get("platformFeeZec", 0))

    result = await verify_txid_to_address(
        txid              = txid,
        expected_address  = player_escrow,
        expected_amount   = stake,
        min_confirmations = 1,
        sweep_fee         = platform_fee_zec,
        sweep_memo        = f"duel-fee:{code}:{wallet[:8]}",
    )

    if not result["verified"]:
        return {
            "success":        False,
            "verified":       False,
            "reason":         result.get("reason"),
            "escrowAddress":  player_escrow,
            "expectedAmount": stake,
        }

    player["txVerified"] = True
    player["txid"]       = txid

    if quiz.get("db_id"):
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE zclash_duel_participants
                SET tx_verified=TRUE, tx_hash=$1
                WHERE duel_id=$2 AND wallet_address=$3
            """, txid, quiz["db_id"], wallet)

    await broadcast(code, {
        "type":          "stake_verified",
        "wallet":        wallet,
        "txid":          txid,
        "amount":        result["amount"],
        "confirmations": result["confirmations"],
    })

    await _maybe_auto_start_duel(code)

    return {
        "success":       True,
        "verified":      True,
        "txid":          txid,
        "amount":        result["amount"],
        "confirmations": result["confirmations"],
        "escrowAddress": player_escrow,
    }

# ════════════════════════════════════════════════════════════════════════════
# ESCROW INFO  —  which address should I send to?
# ════════════════════════════════════════════════════════════════════════════

@duel_router.get("/{code}/escrow")
async def get_escrow_info(code: str, walletAddress: str = ""):
    code = code.upper()

    if code in quizzes:
        quiz  = quizzes[code]
        state = game_state.get(code, {})
    else:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT escrow_address, creator_escrow, joiner_escrow,
                       stake_amount, platform_fee_zec
                FROM zclash_duels WHERE code=$1
            """, code)
        if not row:
            raise HTTPException(status_code=404, detail="Duel not found")
        quiz  = dict(row)
        state = {}

    creator_escrow   = quiz.get("creatorEscrow") or quiz.get("escrowAddress", "")
    joiner_escrow    = quiz.get("joinerEscrow", "")
    stake            = float(quiz.get("stakeAmount", 0))
    platform_fee_zec = float(quiz.get("platformFeeZec") or quiz.get("platform_fee_zec") or 0)

    your_escrow = None
    if walletAddress:
        wallet      = normalize_address(walletAddress)
        player      = state.get("players", {}).get(wallet, {})
        your_escrow = player.get("escrowAddress")
        if not your_escrow:
            creator     = quiz.get("creatorAddress", "")
            your_escrow = creator_escrow if wallet == creator else joiner_escrow

    creator_bal = await get_escrow_balance(creator_escrow) if creator_escrow else 0.0
    joiner_bal  = await get_escrow_balance(joiner_escrow)  if joiner_escrow  else 0.0

    return {
        "success":         True,
        "creatorEscrow":   creator_escrow,
        "joinerEscrow":    joiner_escrow,
        "yourEscrow":      your_escrow,
        "stakePerPlayer":  stake,
        "platformFeeZec":  platform_fee_zec,
        "totalSend":       round(stake + platform_fee_zec, 8),
        "creatorBalance":  creator_bal,
        "joinerBalance":   joiner_bal,
        "creatorVerified": state.get("players", {}).get(
            quiz.get("creatorAddress", ""), {}
        ).get("txVerified", False),
        "joinerVerified": any(
            p.get("txVerified") and w != quiz.get("creatorAddress", "")
            for w, p in state.get("players", {}).items()
        ),
    }

# ════════════════════════════════════════════════════════════════════════════
# _maybe_auto_start_duel  —  updated check
# ════════════════════════════════════════════════════════════════════════════

async def _settle_duel(code: str, winner: Optional[str], quiz: dict):
    """
    Platform fee already swept at stake verification time.
    Settlement only moves the pure stake amounts.
    Winner gets stake × 2 minus network fee.
    Tie: each player gets stake back minus network fee.
    """
    stake_amount = float(quiz.get("stakeAmount", 0))
    players      = game_state.get(code, {}).get("players", {})
    wallets      = list(players.keys())

    if stake_amount <= 0:
        logger.info("[%s] No stake — skipping settlement", code)
        return

    try:
        if winner:
            txid = await settle_duel_winner(winner, stake_amount, code)
            logger.info("[%s] Duel settled  winner=%s  tx=%s", code, winner, txid)
            await broadcast(code, {
                "type":   "settled",
                "winner": winner,
                "txid":   txid,
                "payout": round(stake_amount * 2 - ZCASH_TX_FEE, 8),
            })
        else:
            if len(wallets) < 2:
                logger.warning("[%s] Tie but < 2 wallets", code)
                return
            tx1, tx2 = await settle_duel_tie(wallets[0], wallets[1], stake_amount, code)
            logger.info("[%s] Duel tie  tx1=%s  tx2=%s", code, tx1, tx2)
            await broadcast(code, {
                "type":   "settled",
                "winner": None,
                "tx1":    tx1,
                "tx2":    tx2,
                "refund": round(stake_amount - ZCASH_TX_FEE, 8),
            })
    except Exception as exc:
        logger.error("[%s] Duel settle failed: %s", code, exc)
        traceback.print_exc()
               
def _safe_duel(quiz: dict) -> dict:
    safe = copy.deepcopy(quiz)
    safe["rounds"] = strip_duel_answers({"rounds": safe.get("rounds", [])})["rounds"]
    safe.pop("description", None)  # don't leak raw rounds JSON
    return safe


# ═══════════════════════════════════════════════════════════════════════════════
# WEBSOCKETS
# ═══════════════════════════════════════════════════════════════════════════════

@ws_router.websocket("/ws/quiz/{code}")
async def tournament_ws(ws: WebSocket, code: str):
    code = code.upper()
    if code not in quizzes:
        # accept first — closing pre-accept surfaces as an opaque 403 to clients
        await ws.accept()
        await ws.send_text(json.dumps({"type": "error", "message": "Quiz not found"}))
        await ws.close(code=4004, reason="Quiz not found")
        return
    if quizzes[code].get("mode") == "duel":
        await ws.accept()
        await ws.send_text(json.dumps({"type": "error", "message": "Use /ws/duel/{code} for duels"}))
        await ws.close(code=4004, reason="Use /ws/duel/{code} for duels")
        return

    await ws.accept()
    connections.setdefault(code, []).append(ws)
    chat_history: List[dict] = []
    wallet: Optional[str]   = None

    try:
        async for raw in ws.iter_text():
            try:
                msg = json.loads(raw)
            except Exception:
                continue

            msg_type     = msg.get("type")
            state        = game_state.get(code, {})
            quiz         = quizzes.get(code, {})
            creator_addr = quiz.get("creatorAddress", "")

            if msg_type == "identify":
                wallet     = msg.get("walletAddress", "")
                is_creator = wallet == creator_addr
                player_sockets.setdefault(code, {})[wallet] = ws
                players_list = [
                    {"walletAddress": a, "username": p["username"], "avatarUrl": p.get("avatarUrl"),
                     "points": p.get("points", 0), "isReady": p.get("isReady", False)}
                    for a, p in state.get("players", {}).items() if a != creator_addr
                ]
                await ws.send_text(json.dumps({
                    "type": "state_sync", "status": state.get("status", "waiting"),
                    "players": players_list, "isCreator": is_creator,
                    "quiz": {"title": quiz.get("title"), "totalQuestions": quiz.get("totalQuestions"),
                             "creatorAddress": quiz.get("creatorAddress")},
                }))
                await broadcast(code, {"type": "player_list", "players": players_list})
                if chat_history:
                    await ws.send_text(json.dumps({"type": "chat_history", "messages": chat_history}))

            elif msg_type in ("submit_answer", "change_answer"):
                q_idx = state.get("current_q", -1)
                if q_idx < 0 or state.get("status") != "active" or not wallet:
                    continue
                if wallet == creator_addr:
                    continue
                state["answers"].setdefault(q_idx, {})[wallet] = {
                    "answerId":  msg["answerId"],
                    "timeTaken": msg.get("timeTaken", 0),
                }
                await ws.send_text(json.dumps({"type": "answer_ack", "answerId": msg["answerId"]}))

            elif msg_type == "set_ready":
                wallet = msg.get("walletAddress", "")
                if wallet == creator_addr:
                    continue
                if wallet in state["players"]:
                    state["players"][wallet]["isReady"] = msg.get("isReady", True)
                    await broadcast(code, {
                        "type": "player_list",
                        "players": [
                            {"walletAddress": a, "username": p["username"], "avatarUrl": p.get("avatarUrl"),
                             "points": p.get("points", 0), "isReady": p.get("isReady", False)}
                            for a, p in state["players"].items() if a != creator_addr
                        ],
                    })

            elif msg_type == "chat_message":
                if not wallet:
                    continue
                rate_key = f"chat:{code}:{wallet}"
                now      = time.monotonic()
                last_t   = (_rate_store.get(rate_key) or [0])[-1]
                if now - last_t < 1.0:
                    await ws.send_text(json.dumps({"type": "chat_error", "message": "Slow down!"}))
                    continue
                _rate_store[rate_key] = [now]
                raw_text = str(msg.get("text", "")).strip()[:200]
                if not raw_text:
                    continue
                p_data   = state.get("players", {}).get(wallet, {})
                chat_msg = {
                    "type": "chat_message", "wallet": wallet,
                    "username": p_data.get("username", wallet[:6] + "..." + wallet[-4:]),
                    "avatarUrl": p_data.get("avatarUrl"), "text": raw_text,
                    "isHost": wallet == creator_addr,
                    "timestamp": int(time.time() * 1000),
                }
                chat_history.append(chat_msg)
                if len(chat_history) > 50:
                    chat_history[:] = chat_history[-50:]
                await broadcast(code, chat_msg)

            elif msg_type == "kick_player":
                sender = msg.get("walletAddress", "")
                target = msg.get("targetWallet", "")
                if sender != creator_addr:
                    await ws.send_text(json.dumps({"type": "error", "message": "Only host can kick"}))
                    continue
                if target in state["players"]:
                    target_ws = player_sockets.get(code, {}).get(target)
                    if target_ws:
                        try:
                            await target_ws.send_text(json.dumps({"type": "kicked"}))
                            await target_ws.close(code=4003)
                        except Exception:
                            pass
                    del state["players"][target]
                    player_sockets.get(code, {}).pop(target, None)
                    await broadcast(code, {
                        "type": "player_list",
                        "players": [
                            {"walletAddress": a, "username": p["username"]}
                            for a, p in state["players"].items() if a != creator_addr
                        ],
                    })

            elif msg_type == "start_quiz":
                sender = msg.get("walletAddress", "")
                if sender != creator_addr:
                    await ws.send_text(json.dumps({"type": "error", "message": "Only creator can start"}))
                    continue
                if state.get("status") != "waiting":
                    await ws.send_text(json.dumps({"type": "error", "message": "Already started"}))
                    continue
                not_ready = [p["username"] for addr, p in state["players"].items()
                             if addr != creator_addr and not p.get("isReady")]
                if not_ready:
                    names  = ", ".join(not_ready[:3])
                    suffix = f" and {len(not_ready)-3} more" if len(not_ready) > 3 else ""
                    await broadcast(code, {"type": "waiting_for_ready", "notReady": not_ready,
                                           "message": f"Host starting — {names}{suffix} not ready!"})
                    continue
                state["status"] = "active"
                quiz["status"]  = "active"
                if quiz.get("db_id"):
                    async with pool.acquire() as conn:
                        await conn.execute(
                            "UPDATE zclash_quizzes SET status='active' WHERE id=$1", quiz["db_id"]
                        )
                await broadcast(code, {"type": "game_starting", "message": "Quiz starting in 3s…"})
                asyncio.create_task(run_tournament_loop(code))

    except WebSocketDisconnect:
        pass
    finally:
        if ws in connections.get(code, []):
            connections[code].remove(ws)
        if wallet and code in player_sockets:
            player_sockets[code].pop(wallet, None)


@ws_router.websocket("/ws/duel/{code}")
async def duel_ws(ws: WebSocket, code: str):
    import time as _time
    code = code.upper()
    if code not in quizzes:
        await ws.accept()
        await ws.send_text(json.dumps({"type": "error", "message": "Duel not found"}))
        await ws.close(code=4004, reason="Duel not found")
        return
    if quizzes[code].get("mode") != "duel":
        await ws.accept()
        await ws.send_text(json.dumps({"type": "error", "message": "Use /ws/quiz/{code} for tournaments"}))
        await ws.close(code=4004, reason="Use /ws/quiz/{code} for tournaments")
        return

    await ws.accept()
    connections.setdefault(code, []).append(ws)
    connected_wallet: Optional[str] = None

    await ws.send_text(json.dumps({
        "type":  "state_sync",
        "duel":  _safe_duel(quizzes[code]),
        "players": {
            w: {"username": p["username"], "txVerified": p.get("txVerified", False), "ready": p.get("ready", False)}
            for w, p in game_state[code]["players"].items()
        },
    }))

    try:
        async for raw in ws.iter_text():
            try:
                msg = json.loads(raw)
            except Exception:
                continue

            m_type = msg.get("type")
            wallet = normalize_address(msg.get("walletAddress", ""))
            if wallet and not connected_wallet:
                connected_wallet = wallet
                player_sockets.setdefault(code, {})[wallet] = ws

            state = game_state.get(code, {})

            if m_type == "rejoin":
                current_q = state.get("currentQuestion")
                if current_q and quizzes[code].get("status") == "active":
                    elapsed_ms = int(_time.time() * 1000) - current_q["startedAt"]
                    time_left  = max(0, current_q["data"]["timeLimit"] - elapsed_ms / 1000)
                    if time_left > 0:
                        await ws.send_text(json.dumps({"type": "question", **current_q}))

            elif m_type == "ready":
                if wallet and wallet in state["players"]:
                    if state["players"][wallet].get("txVerified"):
                        state["players"][wallet]["ready"] = True
                        await broadcast(code, {"type": "player_ready", "wallet": wallet})
                        await _maybe_auto_start_duel(code)
                    else:
                        await ws.send_text(json.dumps({"type": "error", "message": "Stake not verified yet"}))

            elif m_type == "submit_answer":
                r_idx  = msg.get("roundIndex")
                q_idx  = msg.get("questionIndex")
                ans_key = f"{r_idx}_{q_idx}"
                if wallet and state.get("status") == "active":
                    state["answers"].setdefault(ans_key, {})[wallet] = {
                        "answerId":  msg.get("answerId"),
                        "timeTaken": msg.get("timeTaken", 0),
                    }
                    await ws.send_text(json.dumps({"type": "answer_ack", "answerId": msg.get("answerId")}))

            elif m_type == "stake_offer":
                amount = float(msg.get("amount", 0))
                if amount > 0 and code in quizzes:
                    quiz = quizzes[code]
                    quiz.setdefault("player_offers", {})[wallet] = amount
                    await broadcast(code, {
                        "type": "pre_lobby_offer", "wallet": wallet, "amount": amount,
                        "username": state["players"].get(wallet, {}).get("username", wallet[:8]),
                        "sentAt": datetime.datetime.utcnow().isoformat(),
                    })

            elif m_type == "chat":
                await broadcast(code, {
                    "type": "chat", "sender": msg.get("username"),
                    "wallet": wallet, "text": msg.get("text"),
                    "timestamp": _time.time(),
                })

    except WebSocketDisconnect:
        if ws in connections.get(code, []):
            connections[code].remove(ws)
        if connected_wallet and code in player_sockets:
            player_sockets[code].pop(connected_wallet, None)
        if connected_wallet and code in quizzes:
            quiz   = quizzes[code]
            player = game_state[code]["players"].get(connected_wallet, {})
            uname  = player.get("username", connected_wallet[:8])
            await broadcast(code, {
                "type": "player_left", "wallet": connected_wallet, "username": uname,
                "isActiveGame": quiz.get("status") == "active",
            })
            if quiz.get("status") == "active":
                asyncio.create_task(_disconnect_grace_duel(code, connected_wallet, uname))


@ws_router.websocket("/ws/notify/{wallet}")
async def notify_socket(ws: WebSocket, wallet: str):
    wallet = normalize_address(wallet)
    await ws.accept()
    notify_conn.setdefault(wallet, []).append(ws)
    try:
        async with pool.acquire() as conn:
            await conn.execute("UPDATE players SET last_seen_at=NOW() WHERE wallet_address=$1", wallet)
    except Exception:
        pass
    try:
        count = await notif.unread_count(wallet)
        await ws.send_json({"type": "unread_count", "count": count})
    except Exception:
        notify_conn.get(wallet, []).remove(ws)
        return
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        sockets = notify_conn.get(wallet, [])
        if ws in sockets:
            sockets.remove(ws)
        if not sockets:
            notify_conn.pop(wallet, None)


@ws_router.websocket("/ws/presence")
async def presence_socket(ws: WebSocket):
    await ws.accept()
    presence_sockets.append(ws)
    await ws.send_json({"type": "presence", "online": list(presence_wallets)})
    wallet = None
    try:
        async for msg in ws.iter_json():
            if msg.get("type") == "hello" and msg.get("wallet"):
                wallet = normalize_address(msg["wallet"])
                presence_wallets.add(wallet)
                dead = []
                for s in presence_sockets:
                    try:
                        await s.send_json({"type": "presence", "online": list(presence_wallets)})
                    except Exception:
                        dead.append(s)
                for s in dead:
                    presence_sockets.remove(s)
    except WebSocketDisconnect:
        pass
    finally:
        if ws in presence_sockets:
            presence_sockets.remove(ws)
        if wallet:
            presence_wallets.discard(wallet)


# ─── Register routers ─────────────────────────────────────────────────────────

app.include_router(quiz_router)
app.include_router(duel_router)
app.include_router(verify_router)
app.include_router(ws_router)

# ─── Entry point ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("zclash_merged:app", host="0.0.0.0", port=8000, reload=True)
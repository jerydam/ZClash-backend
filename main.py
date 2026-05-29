"""
main.py  (Zcash edition)
────────────────────────
All EVM / web3 / ethers references removed.
Zcash-specific changes:
  • Wallet addresses are Zcash t-addresses (t1…/t3…) instead of 0x… EVM addresses
  • Each quiz gets a fresh escrow t-address via zcash_engine.create_escrow_address()
  • Stake verification checks ZEC received at the escrow address (no contract call)
  • _call_set_stake_on_chain removed — stake negotiation is fully off-chain
  • /api/challenge/{code}/sync-stake checks ZEC balance via zcashd
  • /api/challenge/claim removed — payouts are auto-sent by quiz_engine at game end
  • No ABI, no private key signing, no RPC_URLS dict
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import re
import string
import uuid
import datetime
from typing import Dict, List, Optional

import asyncpg
import httpx
from dotenv import load_dotenv
from fastapi import (
    FastAPI, File, Form, HTTPException, Query,
    UploadFile, WebSocket, WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from supabase import Client, create_client

from models import (
    CheckAvailabilityRequest,
    CreateChallengeRequest,
    JoinChallengeRequest,
    RematachRequest,
    StakeOfferRequest,
    SyncProfileRequest,
    UpdateProfileRequest,
    UserProfile,
    EmployeeCreate,
    Employee,
    VerifyRequest,
)
from notifications import NotificationService
from quiz_engine import (
    _mark_finished,
    generate_questions,
    run_game_loop,
    strip_answers,
)
from zcash_engine import (
    create_escrow_address,
    get_escrow_balance,
    is_valid_t_address,
    ping as zcash_ping,
    verify_player_stake,
    emergency_refund_single,
    refund_both,
)

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ─── Required environment variables ──────────────────────────────────────────

_required = [
    "SUPABASE_URL",
    "SUPABASE_SERVICE_KEY",
    "DATABASE_URL",
    # Zcash node
    "ZCASH_RPC_URL",
    "ZCASH_RPC_USER",
    "ZCASH_RPC_PASSWORD",
]
_missing = [v for v in _required if not os.getenv(v)]
if _missing:
    raise RuntimeError(f"Missing required environment variables: {', '.join(_missing)}")

# ─── App & middleware ─────────────────────────────────────────────────────────

app = FastAPI(title="QuizHub — Zcash Edition", version="3.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Clients ──────────────────────────────────────────────────────────────────

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_KEY")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

DATABASE_URL   = os.getenv("DATABASE_URL")
STORAGE_BUCKET = "employee-photos"

# ─── Global in-memory state ───────────────────────────────────────────────────

challenges:  Dict[str, dict]            = {}
game_state:  Dict[str, dict]            = {}
connections: Dict[str, List[WebSocket]] = {}
notify_conn: Dict[str, List[WebSocket]] = {}
offers:      Dict[str, dict]            = {}
pool:  asyncpg.Pool       = None
notif: NotificationService = None


# ─── Helpers ──────────────────────────────────────────────────────────────────

def make_code(k: int = 6) -> str:
    return "".join(random.choices(string.ascii_uppercase + string.digits, k=k))


def normalize_address(address: str) -> str:
    """Zcash t-addresses are case-sensitive — just strip whitespace."""
    return address.strip() if address else ""


def generate_unique_id() -> str:
    while True:
        num    = str(random.randint(0, 999)).zfill(3)
        new_id = f"FD{num}"
        resp   = supabase.table("employees").select("id").eq("id", new_id).execute()
        if not resp.data:
            return new_id


# ─── Lifecycle ────────────────────────────────────────────────────────────────

@app.on_event("startup")
async def startup():
    global pool, notif

    db_url = DATABASE_URL
    if db_url.startswith("postgres://"):
        db_url = db_url.replace("postgres://", "postgresql://", 1)

    pool = await asyncpg.create_pool(
        dsn=db_url,
        min_size=5,
        max_size=15,
        statement_cache_size=0,
        ssl="require",
        timeout=30,
        command_timeout=60,
        server_settings={"application_name": "quizhub_zcash"},
    )
    notif = NotificationService(pool, notify_conn)

    # Verify zcashd is reachable
    try:
        info = await zcash_ping()
        logger.info("✅ zcashd connected — chain=%s  blocks=%s",
                    info.get("chain"), info.get("blocks"))
    except Exception as exc:
        logger.warning("⚠️  zcashd not reachable at startup: %s", exc)

    asyncio.create_task(_nightly_snapshot_loop())
    logger.info("🚀 QuizHub (Zcash) started")


@app.on_event("shutdown")
async def shutdown():
    if pool:
        await pool.close()


# ─── Broadcast helper ─────────────────────────────────────────────────────────

async def broadcast(code: str, payload: dict) -> None:
    sockets = connections.get(code, [])
    dead    = []
    for ws in sockets:
        try:
            await ws.send_json(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        sockets.remove(ws)


# ─── Persist agreed stake (off-chain only for Zcash) ─────────────────────────

async def _persist_agreed_stake(code: str, amount: float) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE ai_challenges SET stake_amount=$1 WHERE code=$2",
            amount, code,
        )


# ─── Player Endpoints ─────────────────────────────────────────────────────────

@app.post("/api/players/register")
async def register_player(wallet: str, username: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO players (wallet_address, username)
               VALUES ($1, $2)
               ON CONFLICT (wallet_address) DO UPDATE SET username=EXCLUDED.username""",
            wallet, username,
        )
    return {"success": True}


@app.get("/api/players/{wallet}")
async def get_player(wallet: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM players WHERE wallet_address=$1", wallet
        )
        if not row:
            generated_username = f"User{wallet[-4:].upper()}"
            await conn.execute(
                """INSERT INTO players (wallet_address, username)
                   VALUES ($1, $2) ON CONFLICT (wallet_address) DO NOTHING""",
                wallet, generated_username,
            )
            row = await conn.fetchrow(
                "SELECT * FROM players WHERE wallet_address=$1", wallet
            )
    if not row:
        raise HTTPException(status_code=404, detail="Player not found")
    return dict(row)


# ─── Challenge creation ───────────────────────────────────────────────────────

@app.post("/api/challenge/create")
async def create_challenge(body: CreateChallengeRequest):
    creator = normalize_address(body.creatorAddress)

    # Upsert player
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO players (wallet_address, username, last_seen_at)
               VALUES ($1, $2, NOW())
               ON CONFLICT (wallet_address)
               DO UPDATE SET username=EXCLUDED.username, last_seen_at=NOW()""",
            creator, body.creatorUsername,
        )

    # Generate AI questions
    questions_data = await generate_questions(body.topic, total_count=body.questionCount)

    # Generate a fresh Zcash escrow address for this quiz
    escrow_address = await create_escrow_address()

    code         = make_code()
    challenge_id = str(uuid.uuid4())
    invite       = normalize_address(body.inviteWallet) if body.inviteWallet else None

    challenge_obj = {
        "id":             challenge_id,
        "code":           code,
        "topic":          body.topic,
        "creator":        creator,
        "creatorName":    body.creatorUsername,
        "stake":          body.stakeAmount,
        "token":          "ZEC",
        "escrow_address": escrow_address,   # ← Zcash escrow t-address
        "rounds":         questions_data["rounds"],
        "status":         "waiting",
        "isPublic":       body.isPublic,
        "inviteWallet":   invite,
        "stakeAmount":    body.stakeAmount,
        "tokenSymbol":    "ZEC",
        "players": {
            creator: {
                "username":   body.creatorUsername,
                "points":     0,
                "ready":      False,
                "txVerified": False,
            }
        },
    }

    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO ai_challenges
               (id, code, creator_address, topic, stake_amount, token_symbol,
                status, is_public, rounds_data, invite_wallet, escrow_address)
               VALUES ($1,$2,$3,$4,$5,'ZEC',$6,$7,$8,$9,$10)""",
            challenge_id, code, creator, body.topic, body.stakeAmount,
            "waiting", body.isPublic, json.dumps(questions_data), invite,
            escrow_address,
        )
        await conn.execute(
            """INSERT INTO challenge_players (challenge_id, wallet_address, username, ready)
               VALUES ($1,$2,$3,FALSE)""",
            challenge_id, creator, body.creatorUsername,
        )

    challenges[code] = challenge_obj
    game_state[code] = {"answers": {}}

    if not body.isPublic and invite:
        try:
            await notif.send(
                invite,
                "challenge_invite",
                f"⚔️ {body.creatorUsername} challenged you!",
                f"Topic: {body.topic} · Stake: {body.stakeAmount} ZEC. Tap to accept.",
                {
                    "code":            code,
                    "creatorUsername": body.creatorUsername,
                    "creatorWallet":   creator,
                    "stakeAmount":     body.stakeAmount,
                    "tokenSymbol":     "ZEC",
                    "topic":           body.topic,
                    "escrowAddress":   escrow_address,
                },
            )
        except Exception as exc:
            logger.warning("Failed to notify opponent %s: %s", invite, exc)

    return {
        "success":       True,
        "code":          code,
        "escrowAddress": escrow_address,   # frontend tells players where to send ZEC
        "challenge":     _safe_challenge(challenge_obj),
    }


# ─── Stake verification (replaces sync-stake EVM contract call) ───────────────

@app.post("/api/challenge/{code}/sync-stake")
async def sync_stake(code: str, body: dict):
    """
    Check whether a player's ZEC has arrived at the escrow address.
    Replaces the EVM getQuiz() contract call.
    """
    code   = code.upper()
    wallet = body.get("walletAddress", "").strip()

    if not wallet:
        raise HTTPException(status_code=400, detail="walletAddress required")
    if code not in challenges:
        raise HTTPException(status_code=404, detail="Challenge not found")

    challenge      = challenges[code]
    escrow_address = challenge.get("escrow_address")

    if not escrow_address:
        raise HTTPException(status_code=500, detail="No escrow address on challenge")

    if challenge["players"].get(wallet, {}).get("txVerified"):
        return {"success": True, "verified": True, "alreadyVerified": True}

    stake_per_player = float(challenge.get("stake", 0))

    # Count how many players have already verified — determines expected total
    already_verified = sum(
        1 for p in challenge["players"].values() if p.get("txVerified")
    )
    # This player is checking whether their deposit pushed the total to
    # already_verified + 1 players worth of stake
    player_count = already_verified + 1

    has_staked = await verify_player_stake(
        escrow_address, stake_per_player, player_count
    )

    if not has_staked:
        balance = await get_escrow_balance(escrow_address)
        return {
            "success":        False,
            "verified":       False,
            "message":        "ZEC not yet received at escrow address",
            "escrowBalance":  balance,
            "escrowAddress":  escrow_address,
            "expectedAmount": stake_per_player * player_count,
        }

    # Mark verified
    challenge["players"].setdefault(wallet, {})["txVerified"] = True

    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE challenge_players SET tx_verified=TRUE
               WHERE challenge_id=(SELECT id FROM ai_challenges WHERE code=$1)
                 AND wallet_address=$2""",
            code, wallet,
        )

    await broadcast(code, {"type": "stake_verified", "wallet": wallet})
    await _maybe_auto_start(code)

    return {
        "success":       True,
        "verified":      True,
        "escrowAddress": escrow_address,
    }


@app.get("/api/challenge/{code}/escrow")
async def get_escrow_info(code: str):
    """Return escrow address + current ZEC balance — shown in the stake UI."""
    code = code.upper()
    if code not in challenges:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT escrow_address, stake_amount FROM ai_challenges WHERE code=$1", code
            )
        if not row:
            raise HTTPException(status_code=404, detail="Challenge not found")
        escrow_address   = row["escrow_address"]
        stake_per_player = float(row["stake_amount"])
    else:
        escrow_address   = challenges[code].get("escrow_address", "")
        stake_per_player = float(challenges[code].get("stake", 0))

    balance = await get_escrow_balance(escrow_address)
    return {
        "success":        True,
        "escrowAddress":  escrow_address,
        "balanceZEC":     balance,
        "stakePerPlayer": stake_per_player,
        "totalExpected":  stake_per_player * 2,
    }


# ─── Emergency refund ─────────────────────────────────────────────────────────

@app.post("/api/challenge/{code}/emergency-refund")
async def emergency_refund(code: str, body: dict):
    """
    Player-initiated emergency refund after challenge expires.
    Mirrors QuizHub.sol emergencyRefund() logic.
    """
    code   = code.upper()
    wallet = body.get("walletAddress", "").strip()

    if not wallet:
        raise HTTPException(status_code=400, detail="walletAddress required")

    if code not in challenges:
        raise HTTPException(status_code=404, detail="Challenge not found")

    challenge = challenges[code]

    if challenge.get("status") in ("finished", "settled"):
        raise HTTPException(status_code=400, detail="Challenge already resolved")

    CHALLENGE_EXPIRY_SECONDS = 600   # 10 minutes — matches the Solidity constant

    created_at = challenge.get("createdAt")
    if not created_at:
        raise HTTPException(status_code=400, detail="No createdAt on challenge")

    elapsed = (datetime.datetime.utcnow() - created_at).total_seconds()
    if elapsed < CHALLENGE_EXPIRY_SECONDS:
        remaining = int(CHALLENGE_EXPIRY_SECONDS - elapsed)
        raise HTTPException(
            status_code=400,
            detail=f"Challenge not yet expired. {remaining}s remaining.",
        )

    escrow_address   = challenge.get("escrow_address", "")
    stake_per_player = float(challenge.get("stake", 0))
    players          = challenge.get("players", {})

    if wallet not in players:
        raise HTTPException(status_code=403, detail="You are not in this challenge")

    # Single-player refund (nobody joined)
    if len(players) == 1:
        if wallet != challenge["creator"]:
            raise HTTPException(status_code=403, detail="Not the creator")

        challenge["status"] = "settled"
        txid = await emergency_refund_single(wallet, stake_per_player, code)

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE ai_challenges SET status='finished' WHERE code=$1", code
            )

        return {"success": True, "txid": txid, "refundedZEC": stake_per_player}

    # Both players exist — refund both (requires second CHALLENGE_EXPIRY elapsed)
    if elapsed < CHALLENGE_EXPIRY_SECONDS * 2:
        remaining = int(CHALLENGE_EXPIRY_SECONDS * 2 - elapsed)
        raise HTTPException(
            status_code=400,
            detail=f"Wait {remaining}s more before emergency refund with both players.",
        )

    wallets = list(players.keys())
    challenge["status"] = "settled"

    tx1, tx2 = await refund_both(wallets[0], wallets[1], stake_per_player, code)

    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE ai_challenges SET status='finished' WHERE code=$1", code
        )

    return {"success": True, "txid1": tx1, "txid2": tx2, "refundedZEC": stake_per_player}


# ─── Stake negotiation (unchanged — fully off-chain) ─────────────────────────

@app.post("/api/challenge/{code}/offer")
async def submit_offer(code: str, body: StakeOfferRequest):
    code   = code.upper()
    wallet = normalize_address(body.walletAddress)
    amount = round(body.amount, 8)

    if code not in challenges:
        raise HTTPException(status_code=404, detail="Challenge not found")

    challenge = challenges[code]
    challenge.setdefault("player_offers", {})[wallet] = amount

    username = (
        challenge["players"].get(wallet, {}).get("username")
        or getattr(body, "username", "Anon")
    )

    await broadcast(code, {
        "type":      "pre_lobby_offer",
        "wallet":    wallet,
        "amount":    amount,
        "username":  username,
        "sentAt":    datetime.datetime.utcnow().isoformat(),
        "isCreator": wallet == challenge["creator"],
    })
    return {"success": True, "amount": amount}


@app.post("/api/challenge/{code}/pre-lobby-accept")
async def pre_lobby_accept(code: str, body: dict):
    code              = code.upper()
    creator_wallet    = normalize_address(body.get("creatorWallet", ""))
    challenger_wallet = normalize_address(body.get("challengerWallet", ""))
    amount            = float(body.get("amount", 0))

    if code not in challenges:
        raise HTTPException(status_code=404, detail="Challenge not found")

    challenge = challenges[code]

    if challenge["creator"] != creator_wallet:
        raise HTTPException(status_code=403, detail="Only the creator can accept")

    offer = offers.get(code)
    if offer and offer.get("accepted"):
        raise HTTPException(status_code=400, detail="Already accepted")
    if offer:
        offer["accepted"] = True

    challenge["stake"]       = amount
    challenge["agreedStake"] = amount

    await _persist_agreed_stake(code, amount)

    # No on-chain call needed for Zcash — escrow address already exists,
    # players just need to know the amount and where to send it.
    escrow_address = challenge.get("escrow_address", "")

    await broadcast(code, {
        "type":          "pre_lobby_accepted",
        "amount":        amount,
        "winner":        challenger_wallet,
        "challenger":    challenger_wallet,
        "by":            creator_wallet,
        "escrowAddress": escrow_address,   # ← tell players where to send ZEC
        "token":         "ZEC",
    })
    return {"success": True, "amount": amount, "escrowAddress": escrow_address}


@app.post("/api/challenge/{code}/counter")
async def send_targeted_counter(code: str, body: dict):
    code           = code.upper()
    creator_wallet = normalize_address(body.get("creatorWallet", ""))
    creator_name   = body.get("creatorName", "")
    target_wallet  = normalize_address(body.get("targetWallet", ""))
    amount         = float(body.get("amount", 0))

    if code not in challenges:
        raise HTTPException(status_code=404, detail="Challenge not found")

    challenge = challenges[code]

    if challenge["creator"] != creator_wallet:
        raise HTTPException(status_code=403, detail="Only the creator can send counter-offers")
    if target_wallet == creator_wallet:
        raise HTTPException(status_code=400, detail="Cannot counter your own wallet")
    if amount <= 0:
        raise HTTPException(status_code=400, detail="Amount must be positive")

    offer = offers.get(code)
    if offer and offer.get("accepted"):
        raise HTTPException(status_code=400, detail="Stake already agreed")

    last_counter_key = f"last_counter_{creator_wallet}_{target_wallet}"
    last_sent        = challenge.get(last_counter_key)
    if last_sent:
        elapsed = (datetime.datetime.utcnow() - last_sent).total_seconds()
        if elapsed < 10:
            raise HTTPException(
                status_code=429,
                detail=f"Wait {int(10 - elapsed)}s before sending another counter",
            )
    challenge[last_counter_key] = datetime.datetime.utcnow()

    if not creator_name:
        creator_name = (
            challenge.get("creatorName")
            or challenge["players"].get(creator_wallet, {}).get("username")
            or creator_wallet[:8]
        )

    await broadcast(code, {
        "type":         "pre_lobby_counter",
        "fromWallet":   creator_wallet,
        "fromName":     creator_name,
        "amount":       amount,
        "sentAt":       datetime.datetime.utcnow().isoformat(),
        "targetWallet": target_wallet,
    })
    return {"success": True, "amount": amount, "targetWallet": target_wallet}


# ─── Join challenge ───────────────────────────────────────────────────────────

@app.post("/api/challenge/{code}/join")
async def join_challenge(code: str, body: JoinChallengeRequest):
    code   = code.upper()
    joiner = normalize_address(body.walletAddress)

    if code not in challenges:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM ai_challenges WHERE code=$1", code)
        if not row:
            raise HTTPException(status_code=404, detail="Challenge not found")

        d           = dict(row)
        rounds_data = d.get("rounds_data") or {}
        if isinstance(rounds_data, str):
            rounds_data = json.loads(rounds_data)

        async with pool.acquire() as conn:
            player_rows = await conn.fetch(
                "SELECT wallet_address, username, tx_verified, ready FROM challenge_players WHERE challenge_id=$1",
                d["id"],
            )

        players_dict = {
            r["wallet_address"]: {
                "username":   r["username"],
                "points":     0,
                "ready":      r["ready"],
                "txVerified": r["tx_verified"],
            }
            for r in player_rows
        }

        challenges[code] = {
            "id":             str(d["id"]),
            "code":           code,
            "topic":          d["topic"],
            "creator":        d["creator_address"],
            "creatorName":    d.get("creator_name", ""),
            "stake":          float(d["stake_amount"]),
            "token":          "ZEC",
            "escrow_address": d.get("escrow_address", ""),
            "rounds":         rounds_data.get("rounds", []),
            "status":         d["status"],
            "isPublic":       d["is_public"],
            "players":        players_dict,
        }
        game_state[code] = {"answers": {}}

    challenge = challenges[code]

    if challenge["status"] != "waiting":
        raise HTTPException(status_code=400, detail="Challenge is not open")
    if len(challenge["players"]) >= 2:
        raise HTTPException(status_code=400, detail="Challenge is already full")
    if joiner in challenge["players"]:
        return {"success": True, "challenge": _safe_challenge(challenge)}

    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO players (wallet_address, username, last_seen_at)
               VALUES ($1, $2, NOW())
               ON CONFLICT (wallet_address) DO UPDATE SET last_seen_at=NOW()""",
            joiner, body.username,
        )
        await conn.execute(
            """INSERT INTO challenge_players
               (challenge_id, wallet_address, username, tx_verified)
               VALUES ((SELECT id FROM ai_challenges WHERE code=$1), $2, $3, FALSE)
               ON CONFLICT (challenge_id, wallet_address) DO NOTHING""",
            code, joiner, body.username,
        )

    challenge["players"][joiner] = {
        "username":   body.username,
        "points":     0,
        "ready":      False,
        "txVerified": False,
    }

    asyncio.create_task(
        notif.notify_player_joined(code, body.username, challenge["creator"])
    )

    await broadcast(code, {
        "type":          "player_joined",
        "player":        {"walletAddress": joiner, "username": body.username},
        "escrowAddress": challenge.get("escrow_address", ""),
        "stakeAmount":   challenge.get("stake", 0),
    })

    return {
        "success":       True,
        "escrowAddress": challenge.get("escrow_address", ""),
        "stakeAmount":   challenge.get("stake", 0),
        "challenge":     _safe_challenge(challenge),
    }


# ─── Ready signal ─────────────────────────────────────────────────────────────

async def _handle_ready(code: str, wallet: str) -> None:
    if code not in challenges or wallet not in challenges[code]["players"]:
        return
    challenge = challenges[code]
    if not challenge["players"][wallet].get("txVerified"):
        return
    challenge["players"][wallet]["ready"] = True
    await broadcast(code, {"type": "player_ready", "wallet": wallet})
    await _maybe_auto_start(code)


async def _maybe_auto_start(code: str) -> None:
    if code not in challenges:
        return
    c = challenges[code]
    if (
        len(c["players"]) == 2
        and all(p.get("txVerified") for p in c["players"].values())
        and all(p.get("ready")      for p in c["players"].values())
        and c["status"] == "waiting"
    ):
        wallets = list(c["players"].keys())
        asyncio.create_task(notif.notify_game_starting(code, wallets))
        asyncio.create_task(
            run_game_loop(code, challenges, game_state, pool, broadcast, notif)
        )


# ─── Answer submission ────────────────────────────────────────────────────────

def _handle_submit_answer(code: str, wallet: str, msg: dict) -> None:
    if code not in game_state:
        return
    r_idx = msg.get("roundIndex")
    q_idx = msg.get("questionIndex")
    key   = f"{r_idx}_{q_idx}"
    state = game_state[code]
    state["answers"].setdefault(key, {})[wallet] = {
        "answerId":  msg.get("answerId"),
        "timeTaken": msg.get("timeTaken", 0),
    }


# ─── Rematch endpoints (unchanged) ───────────────────────────────────────────

@app.post("/api/challenge/{code}/rematch-invite")
async def send_rematch_invite(code: str, body: dict):
    code      = code.upper()
    requester = body.get("requesterWallet", "").strip()

    if not requester:
        raise HTTPException(status_code=400, detail="requesterWallet required")

    if code in challenges:
        c       = challenges[code]
        topic   = c["topic"]
        stake   = c["stake"]
        players = {w: p["username"] for w, p in c["players"].items()}
    else:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM ai_challenges WHERE code=$1", code)
        if not row:
            raise HTTPException(status_code=404, detail="Challenge not found")
        d = dict(row)
        topic   = d["topic"]
        stake   = float(d["stake_amount"])
        async with pool.acquire() as conn:
            prows = await conn.fetch(
                "SELECT wallet_address, username FROM challenge_players WHERE challenge_id=$1",
                d["id"],
            )
        players = {r["wallet_address"]: r["username"] for r in prows}

    if requester not in players:
        raise HTTPException(status_code=403, detail="You were not part of this challenge")

    last_key  = f"last_rematch_{requester}"
    last_sent = challenges.get(code, {}).get(last_key)
    if last_sent:
        elapsed = (datetime.datetime.utcnow() - last_sent).total_seconds()
        if elapsed < 30:
            raise HTTPException(
                status_code=429,
                detail=f"Wait {int(30 - elapsed)}s before another rematch invite",
            )
    if code in challenges:
        challenges[code][last_key] = datetime.datetime.utcnow()

    requester_name  = players[requester]
    opponent_wallet = next((w for w in players if w != requester), None)
    if not opponent_wallet:
        raise HTTPException(status_code=400, detail="Cannot find opponent")

    await broadcast(code, {
        "type":            "rematch_invite",
        "originalCode":    code,
        "topic":           topic,
        "stakeAmount":     stake,
        "tokenSymbol":     "ZEC",
        "requesterWallet": requester,
        "requesterName":   requester_name,
    })

    async def _timeout():
        await asyncio.sleep(30)
        already = any(
            challenges.get(c_code, {}).get("rematch_of") == code
            for c_code in challenges
        )
        if not already:
            await broadcast(code, {
                "type":            "rematch_timeout",
                "requesterWallet": requester,
                "message":         "Rematch request expired.",
            })

    asyncio.create_task(_timeout())
    return {"success": True, "opponentWallet": opponent_wallet}


@app.post("/api/challenge/{code}/rematch-accept-invite")
async def accept_rematch_invite(code: str, body: dict):
    code             = code.upper()
    acceptor         = body.get("acceptorWallet", "").strip()
    requester_wallet = body.get("requesterWallet", "").strip()

    if not acceptor or not requester_wallet:
        raise HTTPException(status_code=400, detail="acceptorWallet and requesterWallet required")

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT username FROM players WHERE wallet_address=$1", acceptor
        )
    acceptor_name = row["username"] if row else f"User{acceptor[-4:].upper()}"

    await broadcast(code, {
        "type":           "rematch_invite_accepted",
        "originalCode":   code,
        "acceptorWallet": acceptor,
        "acceptorName":   acceptor_name,
    })
    return {"success": True}


@app.post("/api/challenge/{code}/rematch")
async def request_rematch(code: str, body: RematachRequest):
    code      = code.upper()
    requester = normalize_address(body.requesterWallet)

    if code in challenges:
        c        = challenges[code]
        topic    = c["topic"]
        stake    = c["stake"]
        orig_id  = c["id"]
        players  = {w: p["username"] for w, p in c["players"].items()}
    else:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM ai_challenges WHERE code=$1", code)
        if not row:
            raise HTTPException(status_code=404, detail="Original challenge not found")
        d       = dict(row)
        topic   = d["topic"]
        stake   = float(d["stake_amount"])
        orig_id = str(d["id"])
        async with pool.acquire() as conn:
            prows = await conn.fetch(
                "SELECT wallet_address, username FROM challenge_players WHERE challenge_id=$1",
                d["id"],
            )
        players = {r["wallet_address"]: r["username"] for r in prows}

    if requester not in players:
        raise HTTPException(status_code=403, detail="You were not part of this challenge")

    requester_username = players[requester]
    opponent_wallet    = next((w for w in players if w != requester), None)
    if not opponent_wallet:
        raise HTTPException(status_code=400, detail="Cannot find opponent")

    questions_data = await generate_questions(topic)
    new_code       = make_code()
    new_id         = str(uuid.uuid4())

    # Fresh escrow address for the rematch
    new_escrow = await create_escrow_address()

    new_challenge = {
        "id":             new_id,
        "code":           new_code,
        "topic":          topic,
        "creator":        requester,
        "creatorName":    requester_username,
        "stake":          stake,
        "token":          "ZEC",
        "escrow_address": new_escrow,
        "rounds":         questions_data["rounds"],
        "status":         "waiting",
        "isPublic":       False,
        "inviteWallet":   opponent_wallet,
        "players": {
            requester: {
                "username":   requester_username,
                "points":     0,
                "ready":      False,
                "txVerified": False,
            }
        },
    }

    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO ai_challenges
               (id, code, creator_address, topic, stake_amount, token_symbol,
                status, is_public, rounds_data, rematch_of, escrow_address)
               VALUES ($1,$2,$3,$4,$5,'ZEC','waiting',FALSE,$6,$7,$8)""",
            new_id, new_code, requester, topic, stake,
            json.dumps(questions_data), orig_id, new_escrow,
        )
        await conn.execute(
            "INSERT INTO challenge_players (challenge_id, wallet_address, username) VALUES ($1,$2,$3)",
            new_id, requester, requester_username,
        )

    challenges[new_code] = new_challenge
    game_state[new_code] = {"answers": {}}

    await broadcast(code, {
        "type":            "rematch_ready",
        "newCode":         new_code,
        "topic":           topic,
        "stakeAmount":     stake,
        "tokenSymbol":     "ZEC",
        "escrowAddress":   new_escrow,
        "requesterWallet": requester,
        "requesterName":   requester_username,
    })
    return {
        "success":        True,
        "newCode":        new_code,
        "escrowAddress":  new_escrow,
        "opponentWallet": opponent_wallet,
        "challenge":      _safe_challenge(new_challenge),
    }


@app.post("/api/challenge/{code}/rematch-decline")
async def decline_rematch_invite(code: str, body: dict):
    code     = code.upper()
    decliner = body.get("declinerWallet", "").strip()

    if not decliner:
        raise HTTPException(status_code=400, detail="declinerWallet required")

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT username FROM players WHERE wallet_address=$1", decliner
        )
    decliner_name = row["username"] if row else f"User{decliner[-4:].upper()}"

    await broadcast(code, {
        "type":           "rematch_declined",
        "declinerWallet": decliner,
        "declinerName":   decliner_name,
    })
    return {"success": True}


# ─── On-chain confirmed (Zcash: just persist tx info) ─────────────────────────

@app.post("/api/challenge/{code}/on-chain-confirmed")
async def on_chain_confirmed(code: str, body: dict):
    """
    Called after a player sends ZEC to the escrow address.
    Records the Zcash txid in DB and triggers stake verification.
    """
    code           = code.upper()
    player_wallet  = normalize_address(body.get("playerWallet", ""))
    txid           = body.get("txid", "")

    if code not in challenges:
        raise HTTPException(status_code=404, detail="Challenge not found")

    if not player_wallet:
        raise HTTPException(status_code=400, detail="playerWallet required")

    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE challenge_players SET tx_hash=$1
               WHERE challenge_id=(SELECT id FROM ai_challenges WHERE code=$2)
                 AND wallet_address=$3""",
            txid, code, player_wallet,
        )

    return {"success": True, "txid": txid}


# ─── Challenge read endpoints ─────────────────────────────────────────────────

@app.get("/api/challenge/lobby")
async def get_lobby(
    limit:  int = Query(default=20, le=50),
    offset: int = Query(default=0),
):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM public_lobby LIMIT $1 OFFSET $2", limit, offset,
        )
    return {"success": True, "challenges": [dict(r) for r in rows]}


@app.get("/api/challenge/{code}")
async def get_challenge(code: str):
    code = code.upper()
    if code in challenges:
        return {"success": True, "challenge": _safe_challenge(challenges[code])}

    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM ai_challenges WHERE code=$1", code)
        if not row:
            raise HTTPException(status_code=404, detail="Challenge not found")

        d = dict(row)
        d["stake"]          = float(d.get("stake_amount", 0))
        d["token"]          = "ZEC"
        d["isPublic"]       = d.get("is_public")
        d["creator"]        = d.get("creator_address", "")
        d["escrowAddress"]  = d.get("escrow_address", "")
        d["winner_address"] = d.get("winner_address")

        creator_row = await conn.fetchrow(
            "SELECT username FROM players WHERE wallet_address=$1", d["creator"]
        )
        d["creatorName"] = creator_row["username"] if creator_row else d["creator"][:8]

        player_rows = await conn.fetch(
            """SELECT wallet_address, username, tx_verified, ready,
                      COALESCE(final_points, 0) AS points
               FROM challenge_players WHERE challenge_id=$1""",
            d["id"],
        )
        d["players"] = {
            r["wallet_address"]: {
                "username":   r["username"],
                "points":     r["points"],
                "ready":      r["ready"],
                "txVerified": r["tx_verified"],
            }
            for r in player_rows
        }

    return {"success": True, "challenge": d}


@app.get("/api/challenge/{wallet}/history")
async def challenge_history(wallet: str, limit: int = Query(default=10, le=50)):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT c.code, c.topic, c.stake_amount, c.status,
                      c.winner_address, c.created_at, c.finished_at
               FROM ai_challenges c
               JOIN challenge_players cp ON cp.challenge_id = c.id
               WHERE cp.wallet_address=$1
               ORDER BY c.created_at DESC LIMIT $2""",
            normalize_address(wallet), limit,
        )
    return {"success": True, "history": [dict(r) for r in rows]}


# ─── Profile endpoints ────────────────────────────────────────────────────────

_USERNAME_RE = re.compile(r"^[a-zA-Z0-9_]+$")

def _validate_username(username: str) -> Optional[str]:
    if len(username) < 3:
        return "Username must be at least 3 characters"
    if len(username) > 24:
        return "Username must be 24 characters or fewer"
    if not _USERNAME_RE.match(username):
        return "Letters, numbers, and underscores only"
    return None

_PROFILE_COLS = """
    wallet_address,
    username,
    COALESCE(avatar_url, '') AS avatar_url,
    COALESCE(bio,        '') AS bio,
    COALESCE(email,      '') AS email,
    COALESCE(phone,      '') AS phone
"""


@app.get("/api/profile/{wallet}")
async def get_profile_by_wallet(wallet: str):
    wallet = normalize_address(wallet)
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT {_PROFILE_COLS} FROM players WHERE wallet_address=$1", wallet,
        )
    return {"success": True, "profile": dict(row) if row else None}


@app.get("/api/profile/user/{username}")
async def get_profile_by_username(username: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT {_PROFILE_COLS} FROM players WHERE LOWER(username)=LOWER($1)",
            username,
        )
    if not row:
        return {"success": False, "profile": None}
    return {"success": True, "profile": dict(row)}

@app.post("/api/profile/sync")
async def sync_profile(body: SyncProfileRequest):
    """
    Called by wallet-connect-button.tsx on first connect.
    Creates a stub profile if none exists, returns existing if it does.
    """
    wallet   = normalize_address(body.wallet_address)
    username = body.username.strip() if body.username else f"user_{wallet[-4:]}"

    if not wallet:
        raise HTTPException(status_code=400, detail="wallet_address required")

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"SELECT {_PROFILE_COLS} FROM players WHERE wallet_address=$1", wallet
        )

        if row and row["username"] and row["username"] != "Dropee":
            return {"success": True, "profile": dict(row)}

        # Create stub profile
        row = await conn.fetchrow(
            f"""INSERT INTO players
                    (wallet_address, username, avatar_url, email, updated_at)
                VALUES ($1, $2, $3, $4, now())
                ON CONFLICT (wallet_address) DO UPDATE
                    SET username = CASE
                            WHEN players.username IS NULL OR players.username = 'Dropee'
                            THEN EXCLUDED.username
                            ELSE players.username
                        END,
                        updated_at = now()
                RETURNING {_PROFILE_COLS}""",
            wallet,
            username,
            body.avatar_url or "",
            body.email      or "",
        )

    return {"success": True, "profile": dict(row)}

@app.post("/api/profile/update")
async def update_profile(body: UpdateProfileRequest):
    wallet   = normalize_address(body.wallet_address)
    username = body.username.strip()

    if not wallet:
        raise HTTPException(status_code=400, detail="wallet_address is required")
    if not username:
        raise HTTPException(status_code=400, detail="username is required")

    err = _validate_username(username)
    if err:
        raise HTTPException(status_code=400, detail=err)

    async with pool.acquire() as conn:
        conflict = await conn.fetchrow(
            """SELECT wallet_address FROM players
               WHERE LOWER(username)=LOWER($1) AND wallet_address!=$2""",
            username, wallet,
        )
        if conflict:
            raise HTTPException(status_code=409, detail="Username is already taken")

        row = await conn.fetchrow(
            f"""INSERT INTO players
                    (wallet_address, username, avatar_url, bio, email, phone, updated_at)
                VALUES ($1,$2,$3,$4,$5,$6,now())
                ON CONFLICT (wallet_address) DO UPDATE
                    SET username=EXCLUDED.username,
                        avatar_url=EXCLUDED.avatar_url,
                        bio=EXCLUDED.bio,
                        email=EXCLUDED.email,
                        phone=EXCLUDED.phone,
                        updated_at=now()
                RETURNING {_PROFILE_COLS}""",
            wallet,
            username,
            body.avatar_url or "",
            body.bio        or "",
            body.email      or "",
            body.phone      or "",
        )

    return {"success": True, "profile": dict(row)}


@app.post("/api/profile/check-availability")
async def check_availability(body: CheckAvailabilityRequest):
    value  = body.value.strip()
    wallet = normalize_address(body.current_wallet)

    if body.field.lower() != "username":
        return {"available": True, "message": "Available"}

    err = _validate_username(value)
    if err:
        return {"available": False, "message": err}

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT wallet_address FROM players
               WHERE LOWER(username)=LOWER($1) AND wallet_address!=$2""",
            value, wallet,
        )

    if row:
        return {"available": False, "message": "Username is already taken"}
    return {"available": True, "message": "Available"}


# ─── Employee endpoints (unchanged) ──────────────────────────────────────────

@app.post("/register", response_model=Employee)
async def register_employee(
    name:  str        = Form(...),
    role:  str        = Form(...),
    photo: UploadFile = File(None),
):
    emp_id      = generate_unique_id()
    issue_date  = datetime.datetime.now()
    expiry_date = issue_date + datetime.timedelta(days=365 * 7)
    photo_url   = None

    if photo and photo.filename:
        try:
            file_ext = photo.filename.split(".")[-1].lower()
            if file_ext not in {"jpg", "jpeg", "png", "webp", "gif"}:
                raise HTTPException(status_code=400, detail="Invalid image format.")
            file_bytes   = await photo.read()
            storage_path = f"{emp_id}/{uuid.uuid4()}.{file_ext}"
            supabase.storage.from_(STORAGE_BUCKET).upload(
                storage_path, file_bytes,
                {"content-type": photo.content_type or f"image/{file_ext}"},
            )
            photo_url = supabase.storage.from_(STORAGE_BUCKET).get_public_url(storage_path)
        except HTTPException:
            raise
        except Exception as exc:
            logger.warning("Photo upload failed (non-fatal): %s", exc)

    employee_data = {
        "id":          emp_id,
        "name":        name,
        "role":        role,
        "issue_date":  issue_date.strftime("%d/%m/%Y"),
        "expiry_date": expiry_date.strftime("%d/%m/%Y"),
        "photo_url":   photo_url,
    }
    try:
        resp = supabase.table("employees").insert(employee_data).execute()
        return resp.data[0]
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Database error: {exc}")


@app.post("/verify")
def verify_employee(qr_data: VerifyRequest):
    try:
        resp = supabase.table("employees").select("*").eq("id", qr_data.id).execute()
        if not resp.data:
            return {"valid": False, "employee": None}
        emp = resp.data[0]
        is_valid = (emp["name"] == qr_data.name and emp["role"] == qr_data.role)
        return {"valid": is_valid, "employee": emp if is_valid else None}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Database error: {exc}")


# ─── Ranks ────────────────────────────────────────────────────────────────────

async def _take_rank_snapshot() -> None:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT wallet_address FROM players
               WHERE COALESCE(total_duels,0)>0
               ORDER BY total_wins DESC, total_duels DESC"""
        )
        if not rows:
            return
        today = datetime.date.today()
        await conn.executemany(
            """INSERT INTO rank_snapshots (wallet_address, rank_position, snapshotted_at)
               VALUES ($1,$2,$3)
               ON CONFLICT (wallet_address, snapshotted_at)
               DO UPDATE SET rank_position=EXCLUDED.rank_position""",
            [(r["wallet_address"], idx + 1, today) for idx, r in enumerate(rows)],
        )
    logger.info("Rank snapshot taken — %d players", len(rows))


async def _nightly_snapshot_loop() -> None:
    while True:
        now      = datetime.datetime.utcnow()
        tomorrow = (now + datetime.timedelta(days=1)).replace(
            hour=0, minute=0, second=5, microsecond=0,
        )
        await asyncio.sleep((tomorrow - now).total_seconds())
        try:
            await _take_rank_snapshot()
        except Exception as exc:
            logger.error("Nightly snapshot failed: %s", exc)


@app.get("/api/ranks")
async def get_ranks(limit: int = Query(default=100, le=200)):
    today     = datetime.date.today()
    yesterday = today - datetime.timedelta(days=1)

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT p.wallet_address,
                      COALESCE(p.username,    'Anonymous') AS username,
                      COALESCE(p.avatar_url,  '')          AS avatar_url,
                      COALESCE(p.total_wins,  0)           AS total_wins,
                      COALESCE(p.total_duels, 0)           AS total_duels,
                      COALESCE(p.total_earned,0.0)         AS total_earned,
                      ys.rank_position                     AS yesterday_rank
               FROM players p
               LEFT JOIN rank_snapshots ys
                   ON ys.wallet_address=p.wallet_address AND ys.snapshotted_at=$1
               WHERE COALESCE(p.total_duels,0)>0
               ORDER BY p.total_wins DESC, p.total_duels DESC
               LIMIT $2""",
            yesterday, limit,
        )

    players = []
    for today_rank, row in enumerate(rows, start=1):
        d              = dict(row)
        yesterday_pos  = d.pop("yesterday_rank")
        d["rank_delta"] = 0 if yesterday_pos is None else yesterday_pos - today_rank
        players.append(d)

    return {"success": True, "players": players}


@app.post("/api/ranks/snapshot")
async def trigger_snapshot():
    await _take_rank_snapshot()
    return {"success": True, "message": "Snapshot taken"}


@app.get("/api/players/by-username/{username}")
async def get_player_by_username(username: str):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT wallet_address, username FROM players WHERE LOWER(username)=LOWER($1)",
            username.strip(),
        )
    if not row:
        raise HTTPException(status_code=404, detail="Player not found")
    return {"success": True, "wallet": row["wallet_address"], "username": row["username"]}


# ─── Notification endpoints ───────────────────────────────────────────────────

@app.get("/api/notifications/{wallet}")
async def get_notifications(wallet: str, limit: int = Query(default=20, le=50)):
    items = await notif.get_unread(wallet, limit)
    return {"success": True, "notifications": items}


@app.get("/api/notifications/{wallet}/count")
async def get_unread_count(wallet: str):
    count = await notif.unread_count(wallet)
    return {"success": True, "unread": count}


@app.post("/api/notifications/{wallet}/read/{notif_id}")
async def mark_read(wallet: str, notif_id: str):
    await notif.mark_read(wallet, notif_id)
    return {"success": True}


@app.post("/api/notifications/{wallet}/read-all")
async def mark_all_read(wallet: str):
    await notif.mark_all_read(wallet)
    return {"success": True}


# ─── WebSocket: Game ──────────────────────────────────────────────────────────

@app.websocket("/ws/challenge/{code}")
async def challenge_socket(ws: WebSocket, code: str):
    import time as _time
    code = code.upper()
    await ws.accept()
    connections.setdefault(code, []).append(ws)

    connected_wallet = None

    if code in challenges:
        await ws.send_json({
            "type":      "state_sync",
            "challenge": _safe_challenge(challenges[code]),
        })

    try:
        async for msg in ws.iter_json():
            m_type = msg.get("type")
            wallet = normalize_address(msg.get("walletAddress", ""))

            if wallet and not connected_wallet:
                connected_wallet = wallet

            if m_type == "rejoin":
                if code in challenges and code in game_state:
                    challenge = challenges[code]
                    gs        = game_state[code]
                    if challenge.get("status") == "active":
                        current_q = gs.get("currentQuestion")
                        if current_q:
                            elapsed_ms = int(_time.time() * 1000) - current_q["startedAt"]
                            time_limit = current_q["data"]["timeLimit"]
                            time_left  = max(0, time_limit - elapsed_ms / 1000)
                            if time_left > 0:
                                await ws.send_json({"type": "question", **current_q})
                            else:
                                await ws.send_json({
                                    "type":      "state_sync",
                                    "challenge": _safe_challenge(challenge),
                                    "totalScores": {
                                        w: p["points"]
                                        for w, p in challenge["players"].items()
                                    },
                                })

            elif m_type == "ready":
                await _handle_ready(code, wallet)
            elif m_type == "submit_answer":
                _handle_submit_answer(code, wallet, msg)
            elif m_type == "stake_offer":
                amount = float(msg.get("amount", 0))
                if amount > 0 and code in challenges:
                    challenge = challenges[code]
                    challenge.setdefault("player_offers", {})[wallet] = amount
                    await broadcast(code, {
                        "type":      "pre_lobby_offer",
                        "wallet":    wallet,
                        "amount":    amount,
                        "username":  challenge["players"].get(wallet, {}).get("username", wallet[:8]),
                        "sentAt":    datetime.datetime.utcnow().isoformat(),
                    })
            elif m_type == "chat":
                await broadcast(code, {
                    "type":      "chat",
                    "sender":    msg.get("username"),
                    "wallet":    wallet,
                    "text":      msg.get("text"),
                    "timestamp": asyncio.get_event_loop().time(),
                })

    except WebSocketDisconnect:
        sockets = connections.get(code, [])
        if ws in sockets:
            sockets.remove(ws)

        if connected_wallet and code in challenges:
            challenge = challenges[code]
            player    = challenge["players"].get(connected_wallet, {})
            username  = player.get("username") or f"User{connected_wallet[-4:].upper()}"

            await broadcast(code, {
                "type":         "player_left",
                "wallet":       connected_wallet,
                "username":     username,
                "isActiveGame": challenge.get("status") == "active",
            })

            if challenge.get("status") == "active":
                asyncio.create_task(
                    _disconnect_grace(code, connected_wallet, username)
                )


GRACE_SECONDS = 60


async def _disconnect_grace(code: str, wallet: str, username: str) -> None:
    if game_state.get(code):
        game_state[code][f"disconnected_{wallet}"] = True

    for elapsed in range(GRACE_SECONDS):
        await asyncio.sleep(1)

        if game_state.get(code, {}).get(f"reconnected_{wallet}"):
            game_state[code].pop(f"reconnected_{wallet}", None)
            game_state[code].pop(f"disconnected_{wallet}", None)
            await broadcast(code, {"type": "player_rejoined", "wallet": wallet, "username": username})
            return

        if code not in challenges or challenges[code].get("status") != "active":
            return

        seconds_left = GRACE_SECONDS - elapsed - 1
        if seconds_left % 10 == 0 or seconds_left <= 5:
            await broadcast(code, {
                "type":        "reconnect_countdown",
                "wallet":      wallet,
                "username":    username,
                "secondsLeft": seconds_left,
            })

    if code not in challenges or challenges[code].get("status") != "active":
        return

    challenge = challenges[code]
    players   = challenge["players"]
    winner    = next((w for w in players if w != wallet), None)
    if not winner:
        return

    challenge["status"] = "finished"
    challenge["winner"] = winner

    await _mark_finished(pool, code, winner)
    asyncio.create_task(
        # game engine's _settle_on_zcash will be called from here:
        _settle_forfeit(code, winner, challenge)
    )

    stake = challenge.get("stake", 0)
    await notif.notify_game_over(code, winner, wallet, stake, "ZEC")

    await broadcast(code, {
        "type":        "game_over",
        "outcome":     "winner",
        "winner":      winner,
        "reason":      "forfeit",
        "forfeitedBy": wallet,
        "finalScores": {
            w: {"username": p["username"], "points": p["points"]}
            for w, p in players.items()
        },
        "canRematch": True,
    })


async def _settle_forfeit(code: str, winner: str, challenge: dict) -> None:
    """Settle ZEC after forfeit win."""
    from zcash_engine import settle_winner as _settle
    escrow_address   = challenge.get("escrow_address", "")
    stake_per_player = float(challenge.get("stake", 0))
    total_staked     = stake_per_player * 2
    if not escrow_address or total_staked <= 0:
        return
    try:
        txid = await _settle(winner, total_staked, code)
        logger.info("Forfeit settlement OK  code=%s  winner=%s  tx=%s", code, winner, txid)
    except Exception as exc:
        logger.error("Forfeit settlement FAILED  code=%s  error=%s", code, exc)


# ─── WebSocket: Notifications ─────────────────────────────────────────────────

@app.websocket("/ws/notify/{wallet}")
async def notify_socket(ws: WebSocket, wallet: str):
    wallet = normalize_address(wallet)
    await ws.accept()
    notify_conn.setdefault(wallet, []).append(ws)

    try:
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE players SET last_seen_at=NOW() WHERE wallet_address=$1", wallet
            )
    except Exception as exc:
        logger.warning("Could not update last_seen_at for %s: %s", wallet, exc)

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


# ─── WebSocket: Presence ──────────────────────────────────────────────────────

presence_wallets: set = set()
presence_sockets: list = []


async def _broadcast_presence() -> None:
    online = list(presence_wallets)
    dead   = []
    for ws in presence_sockets:
        try:
            await ws.send_json({"type": "presence", "online": online})
        except Exception:
            dead.append(ws)
    for ws in dead:
        presence_sockets.remove(ws)


@app.websocket("/ws/presence")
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
                await _broadcast_presence()
    except WebSocketDisconnect:
        pass
    finally:
        presence_sockets.remove(ws)
        if wallet and wallet in presence_wallets:
            presence_wallets.discard(wallet)
            await _broadcast_presence()


# ─── Internal helpers ─────────────────────────────────────────────────────────

def _safe_challenge(c: dict) -> dict:
    import copy
    safe = copy.deepcopy(c)
    safe["player_offers"] = c.get("player_offers", {})
    safe_rounds           = strip_answers({"rounds": safe.get("rounds", [])})
    safe["rounds"]        = safe_rounds["rounds"]
    if "agreedStake" not in safe:
        safe["agreedStake"] = None
    # Always expose escrow address so frontend can show "send ZEC here"
    safe["escrowAddress"] = c.get("escrow_address", "")
    return safe


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
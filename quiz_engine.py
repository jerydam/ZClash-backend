"""
quiz_engine.py  (Zcash edition)
────────────────────────────────
Self-contained quiz logic: AI question generation, the async game loop,
and per-question scoring.

On-chain resolution (Zcash)
────────────────────────────
After the game ends the engine calls zcash_engine to settle funds:
  • Winner found  → settle_winner(winner_address, total_staked, code)
  • Tie           → refund_both(p1, p2, stake_per_player, code)

Required env vars:
  GEMINI_API_KEY         (primary AI)
  GROQ_API_KEY           (fallback AI)
  ZCASH_RPC_URL          zcashd node
  ZCASH_RPC_USER
  ZCASH_RPC_PASSWORD
  ZCASH_FEE_RECIPIENT    platform fee t-address
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Callable, Awaitable, Dict

import asyncpg
import httpx

from notifications import NotificationService
from zcash_engine import settle_winner, refund_both

logger = logging.getLogger(__name__)

# ─── AI config ────────────────────────────────────────────────────────────────

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
GEMINI_URL = (
    "https://generativelanguage.googleapis.com/v1beta"
    "/models/gemini-2.5-flash:generateContent"
)
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
GROQ_URL     = "https://api.groq.com/openai/v1/chat/completions"
GROQ_MODEL   = "llama-3.3-70b-versatile"

# ─── Round config ─────────────────────────────────────────────────────────────

ROUND_CONFIG = [
    {"type": "easy",   "timeLimit": 7},
    {"type": "medium", "timeLimit": 10},
    {"type": "hard",   "timeLimit": 13},
]

BASE_POINTS = 500
SPEED_BONUS = 500


# ─── AI Question Generation ───────────────────────────────────────────────────

async def _call_gemini(prompt: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(
            f"{GEMINI_URL}?key={GEMINI_API_KEY}",
            json={
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": {"responseMimeType": "application/json"},
            },
        )
        resp.raise_for_status()
        raw  = resp.json()
        text = raw["candidates"][0]["content"]["parts"][0]["text"]
        return json.loads(text)


async def _call_groq(prompt: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(
            GROQ_URL,
            headers={
                "Authorization": f"Bearer {GROQ_API_KEY}",
                "Content-Type":  "application/json",
            },
            json={
                "model": GROQ_MODEL,
                "messages": [
                    {
                        "role":    "system",
                        "content": "You are a quiz generator. Return ONLY valid JSON, no markdown fences.",
                    },
                    {"role": "user", "content": prompt},
                ],
                "temperature": 0.7,
            },
        )
        resp.raise_for_status()
        raw  = resp.json()
        text = raw["choices"][0]["message"]["content"]
        text = text.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
        return json.loads(text)


async def generate_questions(topic: str, total_count: int = 15) -> dict:
    per_round = total_count // 3
    prompt = f"""
Generate a 1v1 quiz challenge about "{topic}".
Create exactly {total_count} multiple-choice questions divided into 3 rounds:
- Round 1 (Easy):   {per_round} questions — straightforward recall.
- Round 2 (Medium): {per_round} questions — requires understanding.
- Round 3 (Hard):   {per_round} questions — tricky, nuanced, or analytical.

Return ONLY valid JSON:
{{
  "rounds": [
    {{ "type": "easy",   "timeLimit": 7,  "questions": [ ... ] }},
    {{ "type": "medium", "timeLimit": 10, "questions": [ ... ] }},
    {{ "type": "hard",   "timeLimit": 13, "questions": [ ... ] }}
  ]
}}
Each question object:
{{
  "question": "Question text here?",
  "options":  [ {{"id":"A","text":"..."}}, {{"id":"B","text":"..."}},
                {{"id":"C","text":"..."}}, {{"id":"D","text":"..."}} ],
  "correctId": "A"
}}
"""
    data = None

    if GEMINI_API_KEY:
        try:
            logger.info("generate_questions: trying Gemini…")
            data = await _call_gemini(prompt)
            logger.info("generate_questions: Gemini succeeded.")
        except Exception as exc:
            logger.warning("generate_questions: Gemini failed (%s), falling back to Groq.", exc)

    if data is None:
        if not GROQ_API_KEY:
            raise RuntimeError("Gemini unavailable and GROQ_API_KEY not set.")
        try:
            logger.info("generate_questions: trying Groq fallback…")
            data = await _call_groq(prompt)
            logger.info("generate_questions: Groq succeeded.")
        except Exception as exc:
            logger.error("generate_questions: Groq also failed: %s", exc)
            raise RuntimeError(f"Both Gemini and Groq failed. Last error: {exc}") from exc

    for i, rnd in enumerate(data["rounds"]):
        rnd["timeLimit"] = ROUND_CONFIG[i]["timeLimit"]
        rnd["type"]      = ROUND_CONFIG[i]["type"]

    return data


def strip_answers(rounds_data: dict) -> dict:
    import copy
    safe = copy.deepcopy(rounds_data)
    for rnd in safe.get("rounds", []):
        for q in rnd.get("questions", []):
            q.pop("correctId", None)
    return safe


# ─── Scoring ──────────────────────────────────────────────────────────────────

def calc_points(time_taken: float, time_limit: int) -> int:
    time_remaining = max(0.0, time_limit - time_taken)
    speed_factor   = time_remaining / time_limit
    return BASE_POINTS + int(SPEED_BONUS * speed_factor)


# ─── Zcash settlement (replaces EVM _set_winner_on_chain / _refund_quiz_on_chain)

async def _settle_on_zcash(code: str, winner: str | None, challenge: dict) -> None:
    """
    Called after game_over.  Uses zcash_engine to move funds out of escrow.

    challenge must contain:
      escrow_address   – the t-address that holds both players' stakes
      stake            – stake per player in ZEC
      players          – dict of wallet → player info (keys are t-addresses)
    """
    escrow_address   = challenge.get("escrow_address", "")
    stake_per_player = float(challenge.get("stake", 0))
    players          = challenge.get("players", {})
    wallets          = list(players.keys())

    if not escrow_address:
        logger.error("_settle_on_zcash: no escrow_address for code=%s", code)
        return

    total_staked = stake_per_player * 2

    try:
        if winner:
            txid = await settle_winner(winner, total_staked, code)
            logger.info("Zcash settlement OK  code=%s  winner=%s  tx=%s", code, winner, txid)
        else:
            # Tie — refund both
            if len(wallets) < 2:
                logger.error("_settle_on_zcash: tie but < 2 players  code=%s", code)
                return
            tx1, tx2 = await refund_both(wallets[0], wallets[1], stake_per_player, code)
            logger.info("Zcash tie refund OK  code=%s  tx1=%s  tx2=%s", code, tx1, tx2)

    except Exception as exc:
        # Log but don't crash — winner is already in DB, can retry manually
        logger.error("_settle_on_zcash FAILED  code=%s  error=%s", code, exc)


# ─── Game Loop ────────────────────────────────────────────────────────────────

BroadcastFn = Callable[[str, dict], Awaitable[None]]


async def run_game_loop(
    code:       str,
    challenges: Dict[str, dict],
    game_state: Dict[str, dict],
    pool:       asyncpg.Pool,
    broadcast:  BroadcastFn,
    notif:      "NotificationService",
) -> None:
    import time as _time

    challenge = challenges[code]
    state     = game_state[code]

    challenge["status"] = "active"
    await _mark_started(pool, code)

    await broadcast(code, {"type": "game_start", "message": "Challenge starting in 3…"})
    await asyncio.sleep(3)

    rounds = challenge["rounds"]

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
            current_q_payload = {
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
            state["currentQuestion"] = current_q_payload

            await broadcast(code, {"type": "question", **current_q_payload})
            await asyncio.sleep(rnd["timeLimit"])
            state["currentQuestion"] = None

            ans_key       = f"{r_idx}_{q_idx}"
            round_answers = state["answers"].get(ans_key, {})
            q_scores: Dict[str, int] = {}

            for wallet, ans in round_answers.items():
                correct = ans["answerId"] == q["correctId"]
                pts     = calc_points(ans["timeTaken"], rnd["timeLimit"]) if correct else 0
                challenge["players"][wallet]["points"] += pts
                q_scores[wallet] = pts
                asyncio.create_task(
                    _save_answer(pool, code, wallet, r_idx, q_idx,
                                 ans["answerId"], correct, ans["timeTaken"], pts)
                )

            await broadcast(code, {
                "type":           "question_end",
                "roundIndex":     r_idx,
                "questionIndex":  q_idx,
                "correctId":      q["correctId"],
                "questionScores": q_scores,
                "totalScores": {
                    w: p["points"] for w, p in challenge["players"].items()
                },
            })
            await asyncio.sleep(3)

        await broadcast(code, {
            "type":       "round_end",
            "roundIndex": r_idx,
            "roundType":  rnd["type"],
            "scores":     {w: p["points"] for w, p in challenge["players"].items()},
        })
        await asyncio.sleep(4)

    players = challenge["players"]
    scores  = {w: p["points"] for w, p in players.items()}
    wallets = list(scores.keys())

    if scores[wallets[0]] == scores[wallets[1]]:
        winner  = None
        outcome = "tie"
    else:
        winner  = max(scores, key=scores.__getitem__)
        outcome = "winner"

    challenge["status"] = "finished"
    challenge["winner"] = winner

    await _mark_finished(pool, code, winner)

    # ── Settle funds on Zcash (replaces EVM contract call) ────────────────────
    asyncio.create_task(_settle_on_zcash(code, winner, challenge))

    stake = challenge.get("stake", 0)
    token = "ZEC"

    if outcome == "winner" and winner:
        loser = next(w for w in wallets if w != winner)
        await notif.notify_game_over(code, winner, loser, stake, token)
    else:
        for wallet in wallets:
            await notif.send(
                wallet,
                "game_over",
                "🤝 It's a tie!",
                "The match ended in a draw. Both stakes will be refunded.",
                {"code": code},
            )

    await broadcast(code, {
        "type":    "game_over",
        "outcome": outcome,
        "winner":  winner,
        "finalScores": {
            w: {"username": players[w]["username"], "points": players[w]["points"]}
            for w in wallets
        },
        "canRematch": True,
    })
    logger.info("Game %s finished. Winner: %s", code, winner or "TIE")


# ─── DB Helpers ───────────────────────────────────────────────────────────────

async def _mark_started(pool: asyncpg.Pool, code: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE ai_challenges SET status='active', started_at=NOW() WHERE code=$1",
            code,
        )


async def _mark_finished(pool: asyncpg.Pool, code: str, winner: str | None) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE ai_challenges
               SET status='finished', winner_address=$1, finished_at=NOW()
               WHERE code=$2""",
            winner, code,
        )
        await conn.execute(
            """UPDATE players SET total_duels = COALESCE(total_duels, 0) + 1
               WHERE wallet_address IN (
                   SELECT wallet_address FROM challenge_players
                   WHERE challenge_id = (SELECT id FROM ai_challenges WHERE code = $1)
               )""",
            code,
        )
        if winner:
            await conn.execute(
                "UPDATE players SET total_wins = COALESCE(total_wins, 0) + 1 WHERE wallet_address=$1",
                winner,
            )
            await conn.execute(
                """UPDATE players SET total_losses = COALESCE(total_losses, 0) + 1
                   WHERE wallet_address IN (
                       SELECT wallet_address FROM challenge_players
                       WHERE challenge_id = (SELECT id FROM ai_challenges WHERE code=$1)
                         AND wallet_address != $2
                   )""",
                code, winner,
            )

    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE challenge_players cp
               SET final_points = COALESCE((
                   SELECT SUM(ca.points_awarded)
                   FROM challenge_answers ca
                   WHERE ca.challenge_id = cp.challenge_id
                     AND ca.wallet_address = cp.wallet_address
               ), 0)
               WHERE cp.challenge_id = (SELECT id FROM ai_challenges WHERE code=$1)""",
            code,
        )


async def _save_answer(
    pool:       asyncpg.Pool,
    code:       str,
    wallet:     str,
    r_idx:      int,
    q_idx:      int,
    answer_id:  str,
    is_correct: bool,
    time_taken: float,
    points:     int,
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO challenge_answers
               (challenge_id, wallet_address, round_index, question_index,
                answer_id, is_correct, time_taken, points_awarded)
               VALUES (
                   (SELECT id FROM ai_challenges WHERE code=$1),
                   $2, $3, $4, $5, $6, $7, $8
               )""",
            code, wallet, r_idx, q_idx, answer_id, is_correct, time_taken, points,
        )
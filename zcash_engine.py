"""
zcash_engine.py
───────────────
Funding rules:
  Tournament  → creator funds ONE pool address before quiz starts
                verification: creator submits txid → we decode & confirm
  Duel        → BOTH players each stake to their OWN escrow address
                creator gets  "quiz:{CODE}:creator"
                joiner  gets  "quiz:{CODE}:joiner"
                verification: each player submits their txid → decoded & confirmed

No balance-counting guesswork. Every payment is verified by txid.
"""
from __future__ import annotations

import logging
import os
from typing import Optional

import httpx

logger = logging.getLogger(__name__)

# ─── Config ───────────────────────────────────────────────────────────────────

ZCASH_RPC_URL      = os.getenv("ZCASH_RPC_URL",      "http://127.0.0.1:8232")
ZCASH_RPC_USER     = os.getenv("ZCASH_RPC_USER",     "zcashrpc")
ZCASH_RPC_PASSWORD = os.getenv("ZCASH_RPC_PASSWORD", "")
FEE_RECIPIENT      = os.getenv("ZCASH_FEE_RECIPIENT", "")
ZCASH_TX_FEE       = float(os.getenv("ZCASH_TX_FEE",     "0.0001"))
PLATFORM_FEE_ZEC   = float(os.getenv("PLATFORM_FEE_ZEC", "0.001"))

_RPC_ID = "quizhub"


# ─── Low-level RPC ────────────────────────────────────────────────────────────

async def _rpc(method: str, params: list):
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            ZCASH_RPC_URL,
            auth=(ZCASH_RPC_USER, ZCASH_RPC_PASSWORD),
            json={"jsonrpc": "1.0", "id": _RPC_ID, "method": method, "params": params},
        )
        resp.raise_for_status()
        body = resp.json()
        if body.get("error"):
            raise RuntimeError(f"zcashd [{method}]: {body['error']}")
        return body["result"]


# ─── Address creation ─────────────────────────────────────────────────────────

async def _new_address(label: str) -> str:
    """
    Create a fresh t-address in zcashd's wallet under the given label.
    Label is stored so getaddressesbyaccount(label) can reverse-lookup later.
    """
    try:
        addr = await _rpc("getnewaddress", [label])
        logger.info("New address created  label=%r  addr=%s", label, addr)
        return addr
    except Exception as exc:
        logger.error("getnewaddress failed (label=%r): %s", label, exc)
        raise


# ─── TOURNAMENT: single pool address ─────────────────────────────────────────

async def create_tournament_pool(code: str) -> str:
    """
    One address for the tournament prize pool.
    Only the creator sends ZEC here.
    Label: "quiz:{CODE}:pool"
    """
    return await _new_address(f"quiz:{code}:pool")


# ─── DUEL: two addresses, one per player ─────────────────────────────────────

async def create_duel_escrows(code: str) -> dict:
    """
    Two addresses for a duel — one per player slot.
    Creator sends to creatorEscrow, joiner sends to joinerEscrow.
    Labels: "quiz:{CODE}:creator"  /  "quiz:{CODE}:joiner"

    Returns:
        { "creatorEscrow": "t1...", "joinerEscrow": "t1..." }
    """
    creator_escrow = await _new_address(f"quiz:{code}:creator")
    joiner_escrow  = await _new_address(f"quiz:{code}:joiner")
    return {
        "creatorEscrow": creator_escrow,
        "joinerEscrow":  joiner_escrow,
    }


# Kept for backward-compat — old code calls create_escrow_address()
async def create_escrow_address(label: str = "") -> str:
    return await _new_address(label or "quiz:misc")


# ─── Balance helpers (UI display only) ───────────────────────────────────────

async def get_received_by_address(address: str, minconf: int = 1) -> float:
    try:
        return float(await _rpc("getreceivedbyaddress", [address, minconf]))
    except Exception as exc:
        logger.warning("get_received_by_address(%s): %s", address, exc)
        return 0.0


async def get_escrow_balance(address: str) -> float:
    """Unconfirmed + confirmed — for frontend display only."""
    return await get_received_by_address(address, minconf=0)


# ─── Txid verification ────────────────────────────────────────────────────────

async def verify_txid_to_address(
    txid:              str,
    expected_address:  str,
    expected_amount:   float,
    min_confirmations: int = 1,
) -> dict:
    """
    Decode a raw transaction and confirm:
      1. At least one output goes to expected_address
      2. That output's value is within 0.00001 ZEC of expected_amount
      3. The tx has >= min_confirmations confirmations

    Returns:
        { "verified": True,  "amount": float, "confirmations": int, "txid": str }
        { "verified": False, "reason": str }
    """
    try:
        raw = await _rpc("getrawtransaction", [txid, 1])
    except Exception as exc:
        return {"verified": False, "reason": f"Cannot fetch tx: {exc}"}

    confirmations = raw.get("confirmations", 0)
    if confirmations < min_confirmations:
        return {
            "verified":      False,
            "reason":        f"Only {confirmations} confirmation(s), need {min_confirmations}",
            "confirmations": confirmations,
        }

    for vout in raw.get("vout", []):
        addresses = vout.get("scriptPubKey", {}).get("addresses", [])
        amount    = float(vout.get("value", 0))
        if expected_address in addresses:
            if abs(amount - expected_amount) <= 0.000_01:
                return {
                    "verified":      True,
                    "amount":        amount,
                    "confirmations": confirmations,
                    "txid":          txid,
                    "toAddress":     expected_address,
                }
            else:
                return {
                    "verified": False,
                    "reason":   (
                        f"Output to escrow is {amount} ZEC, "
                        f"expected {expected_amount} ZEC"
                    ),
                    "amount":   amount,
                }

    return {
        "verified": False,
        "reason":   f"No output to {expected_address} found in tx",
    }


# Kept for backward-compat
async def verify_player_stake(
    escrow_address:   str,
    stake_per_player: float,
    player_count:     int = 1,
    minconf:          int = 1,
) -> bool:
    received = await get_received_by_address(escrow_address, minconf)
    return received >= stake_per_player * player_count - 0.000_001


# ─── Settlement helpers ───────────────────────────────────────────────────────

async def _send_zec(to_address: str, gross_amount: float, memo: str = "") -> str:
    net = round(gross_amount - ZCASH_TX_FEE, 8)
    if net <= 0:
        raise ValueError(f"Net {net} ZEC non-positive after fee (gross={gross_amount})")
    return await _rpc("sendtoaddress", [to_address, net, memo])


# ─── TOURNAMENT settlement ────────────────────────────────────────────────────

async def dispatch_tournament_prize(
    winner_address: str,
    amount_zec:     float,
    code:           str,
) -> str:
    """
    Send a single tournament prize payout to one winner.
    Called once per winner — the caller (zclash_merged) loops over all winners.
    Platform fee is NOT deducted here; the pool was funded by the creator
    and the fee can be taken as a percentage at pool-creation time instead.
    """
    txid = await _send_zec(winner_address, amount_zec, f"prize:{code}")
    logger.info("Tournament prize  code=%s  to=%s  amount=%.8f  tx=%s",
                code, winner_address, amount_zec, txid)
    return txid


# ─── DUEL settlement ──────────────────────────────────────────────────────────

async def settle_winner(
    winner_address: str,
    total_staked:   float,   # both players' stakes combined
    code:           str,
) -> str:
    """
    Duel winner takes all, minus platform fee (2 × per-player fee).
    """
    platform_fee = PLATFORM_FEE_ZEC * 2
    payout       = round(total_staked - platform_fee, 8)

    if payout <= 0:
        raise ValueError(
            f"Total stake {total_staked} ZEC too small to cover "
            f"platform fee {platform_fee} ZEC"
        )

    if FEE_RECIPIENT and platform_fee > 0:
        try:
            fee_tx = await _send_zec(FEE_RECIPIENT, platform_fee, f"fee:{code}")
            logger.info("Platform fee  tx=%s  amount=%.8f ZEC", fee_tx, platform_fee)
        except Exception as exc:
            logger.warning("Platform fee send failed (non-fatal): %s", exc)

    txid = await _send_zec(winner_address, payout, f"win:{code}")
    logger.info("settle_winner  code=%s  winner=%s  payout=%.8f  tx=%s",
                code, winner_address, payout, txid)
    return txid


async def refund_both(
    player1:          str,
    player2:          str,
    stake_per_player: float,
    code:             str,
) -> tuple[str, str]:
    """
    Duel tie or cancellation — refund both players their stake minus fee.
    """
    refund = round(stake_per_player - PLATFORM_FEE_ZEC, 8)
    if refund <= 0:
        raise ValueError(
            f"Stake {stake_per_player} ZEC too small to cover "
            f"platform fee {PLATFORM_FEE_ZEC} ZEC"
        )
    tx1 = await _send_zec(player1, refund, f"refund:{code}:p1")
    tx2 = await _send_zec(player2, refund, f"refund:{code}:p2")
    logger.info("refund_both  code=%s  tx1=%s  tx2=%s  each=%.8f ZEC",
                code, tx1, tx2, refund)
    return tx1, tx2


async def emergency_refund_single(
    player_address: str,
    amount:         float,
    code:           str,
) -> str:
    """
    Refund one player when the other never joined and the challenge expired.
    No platform fee — creator gets back exactly what they staked.
    """
    txid = await _send_zec(player_address, amount, f"emergency:{code}")
    logger.info("emergency_refund  code=%s  player=%s  amount=%.8f  tx=%s",
                code, player_address, amount, txid)
    return txid


# ─── Health check ─────────────────────────────────────────────────────────────

async def ping() -> dict:
    return await _rpc("getblockchaininfo", [])
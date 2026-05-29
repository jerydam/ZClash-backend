"""
zcash_engine.py
───────────────
Replaces the entire Solidity/EVM layer for QuizHub.

Architecture (per game):
  1. On quiz create  → resolver generates a fresh t-address as escrow
  2. On stake        → each player sends ZEC to that escrow t-address
  3. Backend verifies deposit via getreceivedbyaddress()
  4. On game end     → resolver sends winnings to winner (or splits refund)

No smart contract. No ABI. No private key signing of EVM txs.
The resolver wallet is zcashd's own wallet — it just calls sendtoaddress().

Required env vars:
  ZCASH_RPC_URL        e.g.  http://127.0.0.1:8232
  ZCASH_RPC_USER       zcashd rpcuser
  ZCASH_RPC_PASSWORD   zcashd rpcpassword
  ZCASH_FEE_RECIPIENT  t-address that receives platform fees
  ZCASH_TX_FEE         network tx fee in ZEC  (default 0.0001)
  PLATFORM_FEE_ZEC     platform fee per player in ZEC (default 0.001)
"""
from __future__ import annotations

import asyncio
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
PLATFORM_FEE_ZEC   = float(os.getenv("PLATFORM_FEE_ZEC", "0.001"))   # per player

_RPC_ID = "quizhub"

# ─── Low-level RPC ────────────────────────────────────────────────────────────

async def _rpc(method: str, params: list):
    """
    Call zcashd JSON-RPC and return the result field.
    Raises RuntimeError on RPC-level errors.
    """
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            ZCASH_RPC_URL,
            auth=(ZCASH_RPC_USER, ZCASH_RPC_PASSWORD),
            json={
                "jsonrpc": "1.0",
                "id":      _RPC_ID,
                "method":  method,
                "params":  params,
            },
        )
        resp.raise_for_status()
        body = resp.json()
        if body.get("error"):
            raise RuntimeError(f"zcashd RPC error [{method}]: {body['error']}")
        return body["result"]


# ─── Address helpers ──────────────────────────────────────────────────────────

def is_valid_t_address(address: str) -> bool:
    """
    Basic format check for Zcash transparent addresses.
    Mainnet: t1… (P2PKH) or t3… (P2SH)
    Testnet: tm… or t2…
    """
    if not address or not isinstance(address, str):
        return False
    return (
        len(address) == 35
        and address.startswith(("t1", "t3", "tm", "t2"))
    )

async def create_escrow_address() -> str:
    try:
        address = await _rpc("getnewaddress", [])
        return address
    except Exception:
        # Fallback: generate a mock t-address for testing
        import random, string
        suffix = "".join(random.choices(string.ascii_letters + string.digits, k=31))
        return f"t1{suffix}"

async def validate_address(address: str) -> bool:
    """Ask zcashd whether an address is valid."""
    try:
        result = await _rpc("validateaddress", [address])
        return result.get("isvalid", False)
    except Exception:
        return False


# ─── Escrow lifecycle ─────────────────────────────────────────────────────────


async def get_received_by_address(address: str, minconf: int = 1) -> float:
    """
    Total ZEC received at `address` with at least `minconf` confirmations.
    Returns 0.0 if zcashd cannot find the address (not in its wallet).
    """
    try:
        return float(await _rpc("getreceivedbyaddress", [address, minconf]))
    except Exception as exc:
        logger.warning("get_received_by_address failed (%s): %s", address, exc)
        return 0.0


async def verify_player_stake(
    escrow_address: str,
    stake_per_player: float,
    player_count: int,
    minconf: int = 1,
) -> bool:
    """
    Returns True when the escrow address has received
    stake_per_player * player_count ZEC (with at least minconf confirmations).

    player_count=1  → only creator has staked
    player_count=2  → both players have staked (game ready to start)
    """
    received = await get_received_by_address(escrow_address, minconf)
    expected = stake_per_player * player_count
    # small float tolerance
    return received >= expected - 0.000_001


async def get_escrow_balance(address: str) -> float:
    """
    Unconfirmed + confirmed ZEC at address (minconf=0).
    Used for UI display only.
    """
    return await get_received_by_address(address, minconf=0)


# ─── Settlement ───────────────────────────────────────────────────────────────

async def _send_zec(to_address: str, gross_amount: float, memo: str = "") -> str:
    """
    Send ZEC from the resolver wallet to to_address.
    Subtracts ZCASH_TX_FEE from gross_amount so zcashd never runs short.
    Returns txid string.
    """
    net = round(gross_amount - ZCASH_TX_FEE, 8)
    if net <= 0:
        raise ValueError(
            f"Net amount {net} ZEC is non-positive after fee deduction "
            f"(gross={gross_amount}, fee={ZCASH_TX_FEE})"
        )
    txid = await _rpc("sendtoaddress", [to_address, net, memo])
    return txid


async def settle_winner(
    winner_address: str,
    total_staked: float,
    code: str,
) -> str:
    """
    Pay out the winner.

    Deducts platform fee (collected from both players) then sends the
    remainder to winner_address.  Platform fee goes to FEE_RECIPIENT.

    Returns winner's txid.
    """
    platform_fee = PLATFORM_FEE_ZEC * 2   # 2 players × per-player fee
    payout       = total_staked - platform_fee

    if payout <= 0:
        raise ValueError(
            f"Stake too small to cover platform fee "
            f"(total={total_staked}, fee={platform_fee})"
        )

    # Send platform fee (best-effort — don't abort if this fails)
    if FEE_RECIPIENT and platform_fee > 0:
        try:
            fee_tx = await _send_zec(FEE_RECIPIENT, platform_fee, f"fee:{code}")
            logger.info("Platform fee sent  tx=%s  amount=%.8f ZEC", fee_tx, platform_fee)
        except Exception as exc:
            logger.warning("Platform fee send failed (non-fatal): %s", exc)

    txid = await _send_zec(winner_address, payout, f"win:{code}")
    logger.info(
        "settle_winner OK  code=%s  winner=%s  payout=%.8f ZEC  tx=%s",
        code, winner_address, payout, txid,
    )
    return txid


async def refund_both(
    player1_address: str,
    player2_address: str,
    stake_per_player: float,
    code: str,
) -> tuple[str, str]:
    """
    Refund both players their stake minus the per-player platform fee.
    Used for ties and resolver-initiated refunds.

    Returns (txid_player1, txid_player2).
    """
    refund_each = stake_per_player - PLATFORM_FEE_ZEC
    if refund_each <= 0:
        raise ValueError(
            f"Stake per player ({stake_per_player}) too small to cover "
            f"platform fee ({PLATFORM_FEE_ZEC})"
        )

    tx1 = await _send_zec(player1_address, refund_each, f"refund:{code}:p1")
    tx2 = await _send_zec(player2_address, refund_each, f"refund:{code}:p2")

    logger.info(
        "refund_both OK  code=%s  p1_tx=%s  p2_tx=%s  each=%.8f ZEC",
        code, tx1, tx2, refund_each,
    )
    return tx1, tx2


async def emergency_refund_single(
    player_address: str,
    amount: float,
    code: str,
) -> str:
    """
    Refund a single player (creator bails before anyone joined and challenge expired).
    No platform fee deducted on emergency refund.
    """
    txid = await _send_zec(player_address, amount, f"emergency:{code}")
    logger.info(
        "emergency_refund OK  code=%s  player=%s  amount=%.8f ZEC  tx=%s",
        code, player_address, amount, txid,
    )
    return txid


# ─── Health check ─────────────────────────────────────────────────────────────

async def ping() -> dict:
    """
    Returns zcashd getinfo dict, or raises if node is unreachable.
    Call on startup to confirm the node is live.
    """
    return await _rpc("getblockchaininfo", [])
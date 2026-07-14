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

Auth: Tatum gateway uses x-api-key header (not HTTP Basic Auth).
      Set TATUM_API_KEY in your environment.
"""
from __future__ import annotations

import logging
import os
from typing import Optional

import httpx

logger = logging.getLogger(__name__)

# ─── Config ───────────────────────────────────────────────────────────────────

ZCASH_RPC_URL    = os.getenv("ZCASH_RPC_URL",      "https://zcash-mainnet.gateway.tatum.io")
TATUM_API_KEY    = os.getenv("TATUM_API_KEY",      "")
FEE_RECIPIENT    = os.getenv("ZCASH_FEE_RECIPIENT", "")
ZCASH_TX_FEE     = float(os.getenv("ZCASH_TX_FEE",     "0.0001"))
PLATFORM_FEE_ZEC = float(os.getenv("PLATFORM_FEE_ZEC", "0.001"))

_RPC_ID = "quizhub"


# ─── Low-level RPC ────────────────────────────────────────────────────────────

async def _rpc(method: str, params: list):
    """
    Send a JSON-RPC request to the Zcash node via Tatum gateway.
    Tatum requires the API key in the x-api-key header — basic auth is rejected.
    """
    headers = {
        "Content-Type": "application/json",
        "x-api-key":    TATUM_API_KEY,
    }
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            ZCASH_RPC_URL,
            headers=headers,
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


async def sweep_platform_fee(amount: float, memo: str = "") -> Optional[str]:
    """Send platform fee to FEE_RECIPIENT immediately on deposit."""
    if not FEE_RECIPIENT or amount <= 0:
        return None
    try:
        txid = await _send_zec(FEE_RECIPIENT, amount, memo)
        logger.info("Platform fee swept  to=%s  amount=%.8f  tx=%s", FEE_RECIPIENT, amount, txid)
        return txid
    except Exception as exc:
        logger.warning("Platform fee sweep failed (non-fatal): %s", exc)
        return None


# ─── Txid verification ────────────────────────────────────────────────────────

async def verify_txid_to_address(
    txid:              str,
    expected_address:  str,
    expected_amount:   float,
    min_confirmations: int = 1,
    sweep_fee:         float = 0.0,
    sweep_memo:        str  = "",
) -> dict:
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
                # Sweep fee immediately on confirmed deposit
                fee_txid = None
                if sweep_fee > 0:
                    fee_txid = await sweep_platform_fee(sweep_fee, sweep_memo)
                return {
                    "verified":      True,
                    "amount":        amount,
                    "confirmations": confirmations,
                    "txid":          txid,
                    "toAddress":     expected_address,
                    "feeTxid":       fee_txid,
                }
            else:
                return {
                    "verified": False,
                    "reason":   f"Output to escrow is {amount} ZEC, expected {expected_amount} ZEC",
                    "amount":   amount,
                }

    return {
        "verified": False,
        "reason":   f"No output to {expected_address} found in tx",
    }


# ─── Wallet ownership verification ────────────────────────────────────────────

DUST_THRESHOLD_ZEC = 0.00001


async def create_verification_address(wallet: str) -> str:
    """
    Mint a fresh one-time deposit address for a wallet-ownership check.
    Label: "verify:{wallet}" — lets us reverse-lookup later if needed.
    """
    return await _new_address(f"verify:{wallet}")


async def verify_address_ownership(
    txid:              str,
    deposit_address:   str,
    claimed_address:   str,
    min_confirmations: int = 1,
) -> dict:
    """
    Proves `claimed_address` is spendable by whoever submitted `txid`, by
    checking it appears among the transaction's inputs (vin) — the only way
    an input can be produced is by signing with that address's private key.

    Also requires the same transaction to have paid `deposit_address` (the
    one-time address we handed out for this check), so an attacker can't
    reuse an unrelated transaction where the claimed address happens to be
    an input.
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

    deposit_amount = None
    for vout in raw.get("vout", []):
        addresses = vout.get("scriptPubKey", {}).get("addresses", [])
        if deposit_address in addresses:
            amount = float(vout.get("value", 0))
            if amount >= DUST_THRESHOLD_ZEC:
                deposit_amount = amount
            break

    if deposit_amount is None:
        return {
            "verified": False,
            "reason":   f"No output to {deposit_address} found in tx (or below dust threshold)",
        }

    input_addresses: set[str] = set()
    for vin in raw.get("vin", []):
        prev_txid = vin.get("txid")
        prev_vout = vin.get("vout")
        if prev_txid is None or prev_vout is None:
            continue  # coinbase or malformed vin — skip
        try:
            prev_raw = await _rpc("getrawtransaction", [prev_txid, 1])
        except Exception as exc:
            logger.warning("verify_address_ownership: prevout fetch failed (%s): %s", prev_txid, exc)
            continue
        prev_vouts = prev_raw.get("vout", [])
        if prev_vout >= len(prev_vouts):
            continue
        input_addresses.update(
            prev_vouts[prev_vout].get("scriptPubKey", {}).get("addresses", [])
        )

    if claimed_address not in input_addresses:
        return {
            "verified": False,
            "reason":   "Deposit received, but not sent from the claimed wallet address",
        }

    return {
        "verified":      True,
        "amount":        deposit_amount,
        "confirmations": confirmations,
        "txid":          txid,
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

async def settle_winner(winner_address: str, total_staked: float, code: str) -> str:
    """
    Pay the duel winner their prize.
    Platform fee was already swept at deposit time — just send stake × 2 minus network fee.
    """
    payout = round(total_staked - ZCASH_TX_FEE, 8)
    if payout <= 0:
        raise ValueError(f"Total stake {total_staked} ZEC too small to cover network fee")
    txid = await _send_zec(winner_address, payout, f"win:{code}")
    logger.info("settle_winner  code=%s  winner=%s  payout=%.8f  tx=%s",
                code, winner_address, payout, txid)
    return txid


async def refund_both(
    player1: str,
    player2: str,
    stake_per_player: float,
    code: str,
) -> tuple[str, str]:
    """
    Refund both players on a tie.
    Platform fee was already swept at deposit time — refund full stake minus network fee only.
    """
    refund = round(stake_per_player - ZCASH_TX_FEE, 8)
    if refund <= 0:
        raise ValueError(f"Stake {stake_per_player} ZEC too small to cover network fee")
    tx1 = await _send_zec(player1, refund, f"refund:{code}:p1")
    tx2 = await _send_zec(player2, refund, f"refund:{code}:p2")
    logger.info("refund_both  code=%s  tx1=%s  tx2=%s  each=%.8f ZEC", code, tx1, tx2, refund)
    return tx1, tx2


async def emergency_refund_single(
    player_address: str,
    amount:         float,
    code:           str,
) -> str:
    """
    Refund one player when the other never joined and the challenge expired.
    No platform fee — creator gets back exactly what they staked minus network fee.
    """
    txid = await _send_zec(player_address, amount, f"emergency:{code}")
    logger.info("emergency_refund  code=%s  player=%s  amount=%.8f  tx=%s",
                code, player_address, amount, txid)
    return txid


# ─── Health check ─────────────────────────────────────────────────────────────

async def ping() -> dict:
    return await _rpc("getblockchaininfo", [])
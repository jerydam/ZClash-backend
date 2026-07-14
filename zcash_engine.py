"""
zcash_engine.py  (v2 — walletless-gateway compatible)
─────────────────────────────────────────────────────
Funding rules (unchanged):
  Tournament  → creator funds ONE pool address before quiz starts
  Duel        → BOTH players each stake to their OWN escrow address
  Every payment is verified by txid. No balance-counting guesswork.

Two operating modes (ZCASH_MODE, auto-detected if unset):

  "local" (default with Tatum)
      Tatum's shared gateway exposes only public RPCs — getnewaddress /
      sendtoaddress / getreceivedbyaddress all return -32601. So in this
      mode we:
        • mint escrow keypairs ourselves (zcash_keys.py), encrypted at rest
        • record verified deposits as UTXOs in escrow_utxos
        • build + sign raw v5 transactions locally (zcash_tx.py, validated
          against the official ZIP-244 reference) and broadcast them with
          sendrawtransaction
      Requires: configure(pool) at startup, ESCROW_MASTER_KEY env var,
      and the escrow_keys / escrow_utxos tables.

  "node"
      A self-hosted zcashd with its wallet enabled. Uses the classic
      wallet RPCs. Set ZCASH_RPC_USER / ZCASH_RPC_PASSWORD for basic auth
      (or TATUM_API_KEY-style x-api-key if your provider needs it).

Auth: x-api-key header when TATUM_API_KEY is set; HTTP Basic Auth when
ZCASH_RPC_USER is set. Both may be set; both are sent.
"""
from __future__ import annotations

import logging
import os
import time
from typing import Optional

import httpx

from zcash_tx import (
    BRANCH_NU6,
    COIN,
    build_signed_tx,
    taddr_to_script,
)
import zcash_keys

logger = logging.getLogger(__name__)

# ─── Config ───────────────────────────────────────────────────────────────────

ZCASH_RPC_URL      = os.getenv("ZCASH_RPC_URL", "https://zcash-mainnet.gateway.tatum.io")
TATUM_API_KEY      = os.getenv("TATUM_API_KEY", "")
ZCASH_RPC_USER     = os.getenv("ZCASH_RPC_USER", "")
ZCASH_RPC_PASSWORD = os.getenv("ZCASH_RPC_PASSWORD", "")
FEE_RECIPIENT      = os.getenv("ZCASH_FEE_RECIPIENT", "")
ZCASH_TX_FEE       = float(os.getenv("ZCASH_TX_FEE", "0.0001"))
PLATFORM_FEE_ZEC   = float(os.getenv("PLATFORM_FEE_ZEC", "0.001"))

# "local" | "node" — default: node if RPC basic-auth creds exist, else local
ZCASH_MODE = os.getenv(
    "ZCASH_MODE", "node" if ZCASH_RPC_USER else "local"
).lower()

_RPC_ID       = "quizhub"
_TX_FEE_ZATS  = int(round(ZCASH_TX_FEE * COIN))
_AMOUNT_EPS   = 0.000_01

# Set by configure() — required in local mode
_pool = None

# Consensus branch id cache (needed to sign; refreshed from the node)
_branch: dict = {"id": BRANCH_NU6, "fetched_at": 0.0}
_BRANCH_TTL = 3600.0


def configure(pool) -> None:
    """Give the engine a DB pool. Call once at startup (required for local mode)."""
    global _pool
    _pool = pool


def _require_pool():
    if _pool is None:
        raise RuntimeError(
            "zcash_engine.configure(pool) was never called — "
            "local signing mode needs DB access for keys/UTXOs"
        )
    return _pool


# ─── Low-level RPC ────────────────────────────────────────────────────────────

async def _rpc(method: str, params: list):
    """JSON-RPC request. Sends x-api-key (Tatum) and/or Basic Auth (own node)."""
    headers = {"Content-Type": "application/json"}
    if TATUM_API_KEY:
        headers["x-api-key"] = TATUM_API_KEY
    auth = (ZCASH_RPC_USER, ZCASH_RPC_PASSWORD) if ZCASH_RPC_USER else None

    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            ZCASH_RPC_URL,
            headers=headers,
            auth=auth,
            json={"jsonrpc": "1.0", "id": _RPC_ID, "method": method, "params": params},
        )
        resp.raise_for_status()
        body = resp.json()
        if body.get("error"):
            raise RuntimeError(f"zcashd [{method}]: {body['error']}")
        return body["result"]


async def _consensus_branch_id() -> int:
    """Current chain-tip consensus branch id (needed for ZIP-244 signing)."""
    now = time.monotonic()
    if now - _branch["fetched_at"] < _BRANCH_TTL:
        return _branch["id"]
    try:
        info = await _rpc("getblockchaininfo", [])
        tip = (info.get("consensus") or {}).get("chaintip")
        if tip:
            _branch["id"] = int(tip, 16)
            _branch["fetched_at"] = now
    except Exception as exc:
        logger.warning("consensus branch id fetch failed (using cached %#x): %s",
                       _branch["id"], exc)
    return _branch["id"]


# ─── Address creation ─────────────────────────────────────────────────────────

async def _new_address(label: str) -> str:
    if ZCASH_MODE == "node":
        try:
            addr = await _rpc("getnewaddress", [label])
            logger.info("New node address  label=%r  addr=%s", label, addr)
            return addr
        except Exception as exc:
            logger.error("getnewaddress failed (label=%r): %s", label, exc)
            raise

    # local mode — mint and store an encrypted keypair
    pool = _require_pool()
    priv, addr = zcash_keys.generate_keypair()
    enc = zcash_keys.encrypt_privkey(priv)
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO escrow_keys (address, label, encrypted_privkey)
               VALUES ($1, $2, $3)""",
            addr, label, enc,
        )
    logger.info("New local address  label=%r  addr=%s", label, addr)
    return addr


async def create_tournament_pool(code: str) -> str:
    """One address for the tournament prize pool. Label: quiz:{CODE}:pool"""
    return await _new_address(f"quiz:{code}:pool")


async def create_duel_escrows(code: str) -> dict:
    """Two addresses for a duel — labels quiz:{CODE}:creator / quiz:{CODE}:joiner."""
    creator_escrow = await _new_address(f"quiz:{code}:creator")
    joiner_escrow  = await _new_address(f"quiz:{code}:joiner")
    return {"creatorEscrow": creator_escrow, "joinerEscrow": joiner_escrow}


async def create_escrow_address(label: str = "") -> str:
    return await _new_address(label or "quiz:misc")


async def create_verification_address(wallet: str) -> str:
    """One-time deposit address for a wallet-ownership check. Label: verify:{wallet}"""
    return await _new_address(f"verify:{wallet}")


# ─── UTXO ledger (local mode) ────────────────────────────────────────────────

async def _record_utxo(address: str, txid: str, vout: int, zatoshis: int) -> None:
    pool = _require_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO escrow_utxos (txid, vout, address, zatoshis)
               VALUES ($1,$2,$3,$4)
               ON CONFLICT (txid, vout) DO NOTHING""",
            txid, vout, address, zatoshis,
        )


async def _is_our_address(address: str) -> bool:
    if _pool is None:
        return False
    async with _pool.acquire() as conn:
        return bool(await conn.fetchval(
            "SELECT 1 FROM escrow_keys WHERE address=$1", address))


async def _unspent_for(conn, *, addresses: list[str] | None = None,
                       label_prefix: str | None = None) -> list[dict]:
    """Unspent UTXOs (with decrypted keys) for a set of addresses or a label prefix.
    Locks the rows FOR UPDATE — call inside a transaction."""
    if label_prefix is not None:
        rows = await conn.fetch(
            """SELECT u.txid, u.vout, u.zatoshis, u.address, k.encrypted_privkey
               FROM escrow_utxos u JOIN escrow_keys k ON k.address = u.address
               WHERE k.label LIKE $1 AND u.spent = FALSE
               ORDER BY u.created_at
               FOR UPDATE OF u""",
            label_prefix,
        )
    else:
        rows = await conn.fetch(
            """SELECT u.txid, u.vout, u.zatoshis, u.address, k.encrypted_privkey
               FROM escrow_utxos u JOIN escrow_keys k ON k.address = u.address
               WHERE u.address = ANY($1) AND u.spent = FALSE
               ORDER BY u.created_at
               FOR UPDATE OF u""",
            addresses,
        )
    return [
        {
            "txid": r["txid"],
            "vout": r["vout"],
            "zatoshis": r["zatoshis"],
            "address": r["address"],
            "script_pubkey": taddr_to_script(r["address"]),
            "privkey": zcash_keys.decrypt_privkey(r["encrypted_privkey"]),
        }
        for r in rows
    ]


async def _spend(
    *,
    outputs: list[tuple[str, int]],
    addresses: list[str] | None = None,
    label_prefix: str | None = None,
    change_address: Optional[str] = None,
    spend_all: bool = False,
) -> str:
    """
    Build, sign, and broadcast a transaction from our escrow UTXOs.
    outputs: [(to_address, zatoshis)]. With spend_all=True, exactly one output
    whose amount is ignored and replaced by (total_in - fee).
    Returns the broadcast txid.
    """
    pool = _require_pool()
    branch = await _consensus_branch_id()

    async with pool.acquire() as conn:
        async with conn.transaction():
            utxos = await _unspent_for(conn, addresses=addresses, label_prefix=label_prefix)
            if not utxos:
                raise ValueError("No unspent escrow funds found for this spend")

            total_in = sum(u["zatoshis"] for u in utxos)

            if spend_all:
                to_addr, _ = outputs[0]
                pay = total_in - _TX_FEE_ZATS
                if pay <= 0:
                    raise ValueError(
                        f"Escrow balance {total_in} zats can't cover the "
                        f"{_TX_FEE_ZATS}-zat network fee"
                    )
                outputs = [(to_addr, pay)]
                change_address = None

            raw_hex, txid, fee_used, change = build_signed_tx(
                utxos=utxos,
                outputs=outputs,
                change_address=change_address,
                consensus_branch_id=branch,
                fee_zats=_TX_FEE_ZATS,
            )

            sent_txid = await _rpc("sendrawtransaction", [raw_hex])
            if isinstance(sent_txid, str) and sent_txid.lower() != txid.lower():
                logger.warning("broadcast txid %s != computed %s", sent_txid, txid)
                txid = sent_txid

            await conn.executemany(
                "UPDATE escrow_utxos SET spent=TRUE, spent_txid=$3 WHERE txid=$1 AND vout=$2",
                [(u["txid"], u["vout"], txid) for u in utxos],
            )
            if change and change_address:
                await conn.execute(
                    """INSERT INTO escrow_utxos (txid, vout, address, zatoshis)
                       VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING""",
                    txid, len(outputs), change_address, change,
                )

    logger.info("Broadcast tx %s  (in=%d zats, fee=%d zats)", txid, total_in, fee_used)
    return txid


# ─── Balance helpers (UI display only) ───────────────────────────────────────

async def get_received_by_address(address: str, minconf: int = 1) -> float:
    if ZCASH_MODE == "node":
        try:
            return float(await _rpc("getreceivedbyaddress", [address, minconf]))
        except Exception as exc:
            logger.warning("get_received_by_address(%s): %s", address, exc)
            return 0.0
    # local mode: sum of every verified deposit we've recorded for the address
    if _pool is None:
        return 0.0
    async with _pool.acquire() as conn:
        zats = await conn.fetchval(
            "SELECT COALESCE(SUM(zatoshis),0) FROM escrow_utxos WHERE address=$1",
            address,
        )
    return float(zats) / COIN


async def get_escrow_balance(address: str) -> float:
    """For frontend display only."""
    if ZCASH_MODE == "node":
        return await get_received_by_address(address, minconf=0)
    if _pool is None:
        return 0.0
    async with _pool.acquire() as conn:
        zats = await conn.fetchval(
            "SELECT COALESCE(SUM(zatoshis),0) FROM escrow_utxos "
            "WHERE address=$1 AND spent=FALSE",
            address,
        )
    return float(zats) / COIN


# ─── Platform fee sweep ───────────────────────────────────────────────────────

async def sweep_platform_fee(
    amount: float, memo: str = "", from_address: str = ""
) -> Optional[str]:
    """Send the platform fee to FEE_RECIPIENT. Non-fatal on failure."""
    if not FEE_RECIPIENT or amount <= 0:
        return None
    try:
        if ZCASH_MODE == "node":
            txid = await _send_zec_node(FEE_RECIPIENT, amount, memo)
        else:
            if not from_address:
                logger.warning("fee sweep skipped — no source escrow given (local mode)")
                return None
            fee_zats = int(round(amount * COIN))
            txid = await _spend(
                outputs=[(FEE_RECIPIENT, fee_zats)],
                addresses=[from_address],
                change_address=from_address,
            )
        logger.info("Platform fee swept  to=%s  amount=%.8f  tx=%s",
                    FEE_RECIPIENT, amount, txid)
        return txid
    except Exception as exc:
        logger.warning("Platform fee sweep failed (non-fatal): %s", exc)
        return None


# ─── Txid verification ────────────────────────────────────────────────────────

async def verify_txid_to_address(
    txid: str,
    expected_address: str,
    expected_amount: float,
    min_confirmations: int = 1,
    sweep_fee: float = 0.0,
    sweep_memo: str = "",
) -> dict:
    try:
        raw = await _rpc("getrawtransaction", [txid, 1])
    except Exception as exc:
        return {"verified": False, "reason": f"Cannot fetch tx: {exc}"}

    confirmations = raw.get("confirmations", 0)
    if confirmations < min_confirmations:
        return {
            "verified": False,
            "reason": f"Only {confirmations} confirmation(s), need {min_confirmations}",
            "confirmations": confirmations,
        }

    for vout in raw.get("vout", []):
        spk = vout.get("scriptPubKey", {})
        addresses = spk.get("addresses") or ([spk["address"]] if spk.get("address") else [])
        amount = float(vout.get("value", 0))
        if expected_address in addresses:
            if abs(amount - expected_amount) <= _AMOUNT_EPS:
                # Local mode: remember this UTXO so we can spend it at settlement
                if ZCASH_MODE == "local" and await _is_our_address(expected_address):
                    await _record_utxo(
                        expected_address, txid, int(vout.get("n", 0)),
                        int(round(amount * COIN)),
                    )
                fee_txid = None
                if sweep_fee > 0:
                    fee_txid = await sweep_platform_fee(
                        sweep_fee, sweep_memo, from_address=expected_address
                    )
                return {
                    "verified": True,
                    "amount": amount,
                    "confirmations": confirmations,
                    "txid": txid,
                    "toAddress": expected_address,
                    "feeTxid": fee_txid,
                }
            return {
                "verified": False,
                "reason": f"Output to escrow is {amount} ZEC, expected {expected_amount} ZEC",
                "amount": amount,
            }

    return {"verified": False, "reason": f"No output to {expected_address} found in tx"}


# ─── Wallet ownership verification ────────────────────────────────────────────

DUST_THRESHOLD_ZEC = 0.00001


async def verify_address_ownership(
    txid: str,
    deposit_address: str,
    claimed_address: str,
    min_confirmations: int = 1,
) -> dict:
    """
    Proves `claimed_address` is spendable by whoever submitted `txid`, by
    checking it appears among the transaction's inputs (vin), AND that the
    same tx paid our one-time `deposit_address`.
    """
    try:
        raw = await _rpc("getrawtransaction", [txid, 1])
    except Exception as exc:
        return {"verified": False, "reason": f"Cannot fetch tx: {exc}"}

    confirmations = raw.get("confirmations", 0)
    if confirmations < min_confirmations:
        return {
            "verified": False,
            "reason": f"Only {confirmations} confirmation(s), need {min_confirmations}",
            "confirmations": confirmations,
        }

    deposit_amount = None
    for vout in raw.get("vout", []):
        spk = vout.get("scriptPubKey", {})
        addresses = spk.get("addresses") or ([spk["address"]] if spk.get("address") else [])
        if deposit_address in addresses:
            amount = float(vout.get("value", 0))
            if amount >= DUST_THRESHOLD_ZEC:
                deposit_amount = amount
            break

    if deposit_amount is None:
        return {
            "verified": False,
            "reason": f"No output to {deposit_address} found in tx (or below dust threshold)",
        }

    input_addresses: set[str] = set()
    for vin in raw.get("vin", []):
        prev_txid = vin.get("txid")
        prev_vout = vin.get("vout")
        if prev_txid is None or prev_vout is None:
            continue  # coinbase or malformed vin
        try:
            prev_raw = await _rpc("getrawtransaction", [prev_txid, 1])
        except Exception as exc:
            logger.warning("verify_address_ownership: prevout fetch failed (%s): %s",
                           prev_txid, exc)
            continue
        prev_vouts = prev_raw.get("vout", [])
        if prev_vout >= len(prev_vouts):
            continue
        spk = prev_vouts[prev_vout].get("scriptPubKey", {})
        input_addresses.update(
            spk.get("addresses") or ([spk["address"]] if spk.get("address") else [])
        )

    if claimed_address not in input_addresses:
        return {
            "verified": False,
            "reason": "Deposit received, but not sent from the claimed wallet address",
        }

    return {
        "verified": True,
        "amount": deposit_amount,
        "confirmations": confirmations,
        "txid": txid,
    }


async def verify_player_stake(
    escrow_address: str,
    stake_per_player: float,
    player_count: int = 1,
    minconf: int = 1,
) -> bool:
    received = await get_received_by_address(escrow_address, minconf)
    return received >= stake_per_player * player_count - 0.000_001


# ─── Settlement helpers ───────────────────────────────────────────────────────

async def _send_zec_node(to_address: str, gross_amount: float, memo: str = "") -> str:
    net = round(gross_amount - ZCASH_TX_FEE, 8)
    if net <= 0:
        raise ValueError(f"Net {net} ZEC non-positive after fee (gross={gross_amount})")
    return await _rpc("sendtoaddress", [to_address, net, memo])


# ─── TOURNAMENT settlement ────────────────────────────────────────────────────

async def dispatch_tournament_prize(winner_address: str, amount_zec: float, code: str) -> str:
    """Send one tournament prize payout. Called once per winner."""
    if ZCASH_MODE == "node":
        txid = await _send_zec_node(winner_address, amount_zec, f"prize:{code}")
    else:
        pool_db = _require_pool()
        async with pool_db.acquire() as conn:
            pool_addr = await conn.fetchval(
                "SELECT address FROM escrow_keys WHERE label=$1", f"quiz:{code}:pool")
        net = int(round(amount_zec * COIN)) - _TX_FEE_ZATS
        if net <= 0:
            raise ValueError(f"Prize {amount_zec} ZEC too small to cover network fee")
        txid = await _spend(
            outputs=[(winner_address, net)],
            label_prefix=f"quiz:{code}:%",
            change_address=pool_addr,
        )
    logger.info("Tournament prize  code=%s  to=%s  amount=%.8f  tx=%s",
                code, winner_address, amount_zec, txid)
    return txid


# ─── DUEL settlement ──────────────────────────────────────────────────────────

async def settle_winner(winner_address: str, total_staked: float, code: str) -> str:
    """Pay the duel winner. Fee already swept at deposit; winner gets everything
    left in both escrows minus the network fee."""
    if ZCASH_MODE == "node":
        payout = round(total_staked - ZCASH_TX_FEE, 8)
        if payout <= 0:
            raise ValueError(f"Total stake {total_staked} ZEC too small to cover network fee")
        txid = await _rpc("sendtoaddress", [winner_address, payout, f"win:{code}"])
    else:
        txid = await _spend(
            outputs=[(winner_address, 0)],
            label_prefix=f"quiz:{code}:%",
            spend_all=True,
        )
    logger.info("settle_winner  code=%s  winner=%s  tx=%s", code, winner_address, txid)
    return txid


async def refund_both(
    player1: str, player2: str, stake_per_player: float, code: str
) -> tuple[str, str]:
    """Refund both players on a tie — each gets their own escrow back minus fee."""
    if ZCASH_MODE == "node":
        refund = round(stake_per_player - ZCASH_TX_FEE, 8)
        if refund <= 0:
            raise ValueError(f"Stake {stake_per_player} ZEC too small to cover network fee")
        tx1 = await _rpc("sendtoaddress", [player1, refund, f"refund:{code}:p1"])
        tx2 = await _rpc("sendtoaddress", [player2, refund, f"refund:{code}:p2"])
    else:
        tx1 = await _spend(outputs=[(player1, 0)],
                           label_prefix=f"quiz:{code}:creator", spend_all=True)
        tx2 = await _spend(outputs=[(player2, 0)],
                           label_prefix=f"quiz:{code}:joiner", spend_all=True)
    logger.info("refund_both  code=%s  tx1=%s  tx2=%s", code, tx1, tx2)
    return tx1, tx2


async def emergency_refund_single(player_address: str, amount: float, code: str) -> str:
    """Refund one player when the other never joined and the challenge expired."""
    if ZCASH_MODE == "node":
        txid = await _send_zec_node(player_address, amount, f"emergency:{code}")
    else:
        txid = await _spend(
            outputs=[(player_address, 0)],
            label_prefix=f"quiz:{code}:%",
            spend_all=True,
        )
    logger.info("emergency_refund  code=%s  player=%s  tx=%s", code, player_address, txid)
    return txid


# ─── Health check ─────────────────────────────────────────────────────────────

async def ping() -> dict:
    info = await _rpc("getblockchaininfo", [])
    tip = (info.get("consensus") or {}).get("chaintip")
    if tip:
        _branch["id"] = int(tip, 16)
        _branch["fetched_at"] = time.monotonic()
        logger.info("Consensus branch id: %s (mode=%s)", tip, ZCASH_MODE)
    return info
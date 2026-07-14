"""
zcash_keys.py
─────────────
Local t-address key management for zClash.

Tatum's shared Zcash node has no wallet, so we mint our own escrow
addresses: a fresh secp256k1 keypair per escrow, private key encrypted
at rest with Fernet (AES-128-CBC + HMAC) under ESCROW_MASTER_KEY.

Environment:
  ESCROW_MASTER_KEY   Fernet key (generate once:
                      python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())")
                      Store it in your secret manager. Losing it = losing
                      access to every escrow's funds. Never commit it.
  ZCASH_NETWORK       "mainnet" (default) or "testnet"

DB tables (see schema_zclash_escrow.sql):
  escrow_keys   address PK, label, encrypted_privkey, created_at
  escrow_utxos  (txid, vout) PK, address, zatoshis, spent, spent_txid
"""
from __future__ import annotations

import os
import secrets

from cryptography.fernet import Fernet
from ecdsa import SECP256k1, SigningKey

from zcash_tx import pubkey_to_taddr, taddr_to_script

_TESTNET = os.getenv("ZCASH_NETWORK", "mainnet").lower() in ("testnet", "test")

_fernet: Fernet | None = None


def _get_fernet() -> Fernet:
    global _fernet
    if _fernet is None:
        key = os.getenv("ESCROW_MASTER_KEY", "")
        if not key:
            raise RuntimeError(
                "ESCROW_MASTER_KEY is not set. Generate one with:\n"
                '  python -c "from cryptography.fernet import Fernet; '
                'print(Fernet.generate_key().decode())"'
            )
        _fernet = Fernet(key.encode())
    return _fernet


def generate_keypair() -> tuple[bytes, str]:
    """Returns (privkey_32_bytes, t_address)."""
    priv = secrets.token_bytes(32)
    # astronomically unlikely, but stay in-range for secp256k1
    while not (0 < int.from_bytes(priv, "big") < SECP256k1.order):
        priv = secrets.token_bytes(32)
    sk = SigningKey.from_string(priv, curve=SECP256k1)
    vk = sk.get_verifying_key()
    x, y = vk.pubkey.point.x(), vk.pubkey.point.y()
    pubkey33 = bytes([0x02 + (y & 1)]) + x.to_bytes(32, "big")
    return priv, pubkey_to_taddr(pubkey33, testnet=_TESTNET)


def encrypt_privkey(priv: bytes) -> str:
    return _get_fernet().encrypt(priv.hex().encode()).decode()


def decrypt_privkey(token: str) -> bytes:
    return bytes.fromhex(_get_fernet().decrypt(token.encode()).decode())


def script_pubkey_for(address: str) -> bytes:
    return taddr_to_script(address)
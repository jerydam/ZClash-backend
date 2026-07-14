"""
zcash_tx.py
───────────
Minimal Zcash v5 (NU5+) *transparent-only* transaction builder & signer.

Why this exists: Tatum's shared Zcash gateway exposes only public RPCs
(getrawtransaction, sendrawtransaction, getblockchaininfo, ...) — no wallet.
So we generate t-addresses ourselves (see zcash_keys.py), track UTXOs in our
own DB, and build + sign raw v5 transactions locally, broadcasting via
sendrawtransaction.

Implements the ZIP-244 transaction digest algorithm (txid + SIGHASH_ALL
signature digest) for transactions with empty Sapling/Orchard bundles.
Validated against the official zcash/zcash-test-vectors zip_0244 vectors.

References:
  ZIP-225 (v5 tx format), ZIP-244 (txid/sighash digests), ZIP-317 (fees)
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from ecdsa import SECP256k1, SigningKey
from ecdsa.util import sigencode_der_canonize

# ── Constants ─────────────────────────────────────────────────────────────────

V5_TX_VERSION       = 0x80000005          # nVersion=5 | fOverwintered
V5_VERSION_GROUP_ID = 0x26A7270A
SIGHASH_ALL         = 0x01

# Consensus branch IDs (little-endian u32 values)
BRANCH_NU5 = 0xC2D6D0B4
BRANCH_NU6 = 0xC8E71055

COIN = 100_000_000                        # zatoshis per ZEC

# Base58check version bytes (mainnet)
T_ADDR_P2PKH_PREFIX = b"\x1c\xb8"         # t1...
T_ADDR_P2SH_PREFIX  = b"\x1c\xbd"         # t3...
# testnet
T_ADDR_P2PKH_TEST   = b"\x1d\x25"         # tm...
T_ADDR_P2SH_TEST    = b"\x1c\xba"         # t2...


# ── Small helpers ─────────────────────────────────────────────────────────────

def _u32(n: int) -> bytes:
    return n.to_bytes(4, "little")


def _u64(n: int) -> bytes:
    return n.to_bytes(8, "little")


def _compact_size(n: int) -> bytes:
    if n < 0xFD:
        return bytes([n])
    if n <= 0xFFFF:
        return b"\xfd" + n.to_bytes(2, "little")
    if n <= 0xFFFFFFFF:
        return b"\xfe" + n.to_bytes(4, "little")
    return b"\xff" + n.to_bytes(8, "little")


def _blake2b(personal: bytes, data: bytes) -> bytes:
    assert len(personal) == 16, personal
    return hashlib.blake2b(data, digest_size=32, person=personal).digest()


def sha256d(data: bytes) -> bytes:
    return hashlib.sha256(hashlib.sha256(data).digest()).digest()


def ripemd160(data: bytes) -> bytes:
    try:
        h = hashlib.new("ripemd160")
        h.update(data)
        return h.digest()
    except Exception:                      # OpenSSL 3 often disables ripemd160
        from Crypto.Hash import RIPEMD160  # pycryptodome fallback
        return RIPEMD160.new(data).digest()


def hash160(data: bytes) -> bytes:
    return ripemd160(hashlib.sha256(data).digest())


# ── Base58Check / address encoding ────────────────────────────────────────────

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58check_encode(payload: bytes) -> str:
    data = payload + sha256d(payload)[:4]
    n = int.from_bytes(data, "big")
    out = []
    while n > 0:
        n, r = divmod(n, 58)
        out.append(_B58_ALPHABET[r])
    for b in data:
        if b == 0:
            out.append(_B58_ALPHABET[0])
        else:
            break
    return "".join(reversed(out))


def b58check_decode(s: str) -> bytes:
    n = 0
    for ch in s:
        n = n * 58 + _B58_ALPHABET.index(ch)
    data = n.to_bytes((n.bit_length() + 7) // 8, "big")
    pad = 0
    for ch in s:
        if ch == _B58_ALPHABET[0]:
            pad += 1
        else:
            break
    data = b"\x00" * pad + data
    payload, checksum = data[:-4], data[-4:]
    if sha256d(payload)[:4] != checksum:
        raise ValueError(f"Bad base58 checksum for {s!r}")
    return payload


def pubkey_to_taddr(pubkey33: bytes, testnet: bool = False) -> str:
    prefix = T_ADDR_P2PKH_TEST if testnet else T_ADDR_P2PKH_PREFIX
    return b58check_encode(prefix + hash160(pubkey33))


def taddr_to_script(address: str) -> bytes:
    """Decode a transparent address into its scriptPubKey."""
    payload = b58check_decode(address.strip())
    prefix, h = payload[:2], payload[2:]
    if len(h) != 20:
        raise ValueError(f"Bad hash length in address {address!r}")
    if prefix in (T_ADDR_P2PKH_PREFIX, T_ADDR_P2PKH_TEST):
        return b"\x76\xa9\x14" + h + b"\x88\xac"          # P2PKH
    if prefix in (T_ADDR_P2SH_PREFIX, T_ADDR_P2SH_TEST):
        return b"\xa9\x14" + h + b"\x87"                  # P2SH
    raise ValueError(f"Unsupported address prefix {prefix.hex()} ({address!r})")


# ── Transaction structures ────────────────────────────────────────────────────

@dataclass
class TxIn:
    prev_txid: str                 # hex, big-endian display order
    prev_vout: int
    value: int                     # zatoshis of the spent output
    script_pubkey: bytes           # scriptPubKey of the spent output
    privkey: Optional[bytes] = None   # 32-byte secret (needed to sign)
    sequence: int = 0xFFFFFFFF
    script_sig: bytes = b""

    def prevout_bytes(self) -> bytes:
        return bytes.fromhex(self.prev_txid)[::-1] + _u32(self.prev_vout)


@dataclass
class TxOut:
    value: int                     # zatoshis
    script_pubkey: bytes

    @classmethod
    def to_address(cls, address: str, value: int) -> "TxOut":
        return cls(value=value, script_pubkey=taddr_to_script(address))


@dataclass
class Transaction:
    vin: List[TxIn] = field(default_factory=list)
    vout: List[TxOut] = field(default_factory=list)
    lock_time: int = 0
    expiry_height: int = 0                 # 0 = never expires
    consensus_branch_id: int = BRANCH_NU6

    # ── ZIP-244 digests ──────────────────────────────────────────────────────

    def _header_digest(self) -> bytes:
        data = (
            _u32(V5_TX_VERSION)
            + _u32(V5_VERSION_GROUP_ID)
            + _u32(self.consensus_branch_id)
            + _u32(self.lock_time)
            + _u32(self.expiry_height)
        )
        return _blake2b(b"ZTxIdHeadersHash", data)

    def _prevouts_digest(self) -> bytes:
        return _blake2b(b"ZTxIdPrevoutHash", b"".join(i.prevout_bytes() for i in self.vin))

    def _sequence_digest(self) -> bytes:
        return _blake2b(b"ZTxIdSequencHash", b"".join(_u32(i.sequence) for i in self.vin))

    def _outputs_digest(self) -> bytes:
        data = b"".join(
            _u64(o.value) + _compact_size(len(o.script_pubkey)) + o.script_pubkey
            for o in self.vout
        )
        return _blake2b(b"ZTxIdOutputsHash", data)

    def _transparent_txid_digest(self) -> bytes:
        if not self.vin and not self.vout:
            return _blake2b(b"ZTxIdTranspaHash", b"")
        return _blake2b(
            b"ZTxIdTranspaHash",
            self._prevouts_digest() + self._sequence_digest() + self._outputs_digest(),
        )

    @staticmethod
    def _empty_sapling_digest() -> bytes:
        return _blake2b(b"ZTxIdSaplingHash", b"")

    @staticmethod
    def _empty_orchard_digest() -> bytes:
        return _blake2b(b"ZTxIdOrchardHash", b"")

    def _top_personal(self) -> bytes:
        return b"ZcashTxHash_" + _u32(self.consensus_branch_id)

    def txid_digest(self) -> bytes:
        """ZIP-244 txid (internal byte order)."""
        return _blake2b(
            self._top_personal(),
            self._header_digest()
            + self._transparent_txid_digest()
            + self._empty_sapling_digest()
            + self._empty_orchard_digest(),
        )

    def txid_hex(self) -> str:
        """txid in the usual reversed display order."""
        return self.txid_digest()[::-1].hex()

    def _transparent_sig_digest(self, input_index: int) -> bytes:
        """ZIP-244 S.2 transparent_sig_digest, SIGHASH_ALL only."""
        txin = self.vin[input_index]
        amounts_digest = _blake2b(
            b"ZTxTrAmountsHash", b"".join(_u64(i.value) for i in self.vin)
        )
        scripts_digest = _blake2b(
            b"ZTxTrScriptsHash",
            b"".join(
                _compact_size(len(i.script_pubkey)) + i.script_pubkey for i in self.vin
            ),
        )
        txin_digest = _blake2b(
            b"Zcash___TxInHash",
            txin.prevout_bytes()
            + _u64(txin.value)
            + _compact_size(len(txin.script_pubkey))
            + txin.script_pubkey
            + _u32(txin.sequence),
        )
        return _blake2b(
            b"ZTxIdTranspaHash",
            bytes([SIGHASH_ALL])
            + self._prevouts_digest()
            + amounts_digest
            + scripts_digest
            + self._sequence_digest()
            + self._outputs_digest()
            + txin_digest,
        )

    def sighash_all(self, input_index: int) -> bytes:
        return _blake2b(
            self._top_personal(),
            self._header_digest()
            + self._transparent_sig_digest(input_index)
            + self._empty_sapling_digest()
            + self._empty_orchard_digest(),
        )

    # ── Signing ──────────────────────────────────────────────────────────────

    def sign_all_inputs(self) -> None:
        for idx, txin in enumerate(self.vin):
            if txin.privkey is None:
                raise ValueError(f"Input {idx} has no private key")
            digest = self.sighash_all(idx)
            sk = SigningKey.from_string(txin.privkey, curve=SECP256k1)
            sig = sk.sign_digest_deterministic(
                digest, hashfunc=hashlib.sha256, sigencode=sigencode_der_canonize
            ) + bytes([SIGHASH_ALL])
            vk = sk.get_verifying_key()
            x, y = vk.pubkey.point.x(), vk.pubkey.point.y()
            pubkey33 = bytes([0x02 + (y & 1)]) + x.to_bytes(32, "big")
            txin.script_sig = (
                _compact_size(len(sig)) + sig + _compact_size(len(pubkey33)) + pubkey33
            )

    # ── Serialization (ZIP-225 v5 format, empty shielded bundles) ───────────

    def serialize(self) -> bytes:
        out = (
            _u32(V5_TX_VERSION)
            + _u32(V5_VERSION_GROUP_ID)
            + _u32(self.consensus_branch_id)
            + _u32(self.lock_time)
            + _u32(self.expiry_height)
        )
        out += _compact_size(len(self.vin))
        for i in self.vin:
            out += (
                i.prevout_bytes()
                + _compact_size(len(i.script_sig))
                + i.script_sig
                + _u32(i.sequence)
            )
        out += _compact_size(len(self.vout))
        for o in self.vout:
            out += _u64(o.value) + _compact_size(len(o.script_pubkey)) + o.script_pubkey
        # empty Sapling bundle: nSpendsSapling=0, nOutputsSapling=0
        # empty Orchard bundle: nActionsOrchard=0
        out += b"\x00\x00\x00"
        return out


# ── ZIP-317 conventional fee ─────────────────────────────────────────────────

def zip317_fee(n_inputs: int, n_outputs: int) -> int:
    """Conventional fee in zatoshis (transparent-only)."""
    return 5000 * max(2, n_inputs, n_outputs)


# ── High-level convenience ────────────────────────────────────────────────────

def build_signed_tx(
    utxos: List[dict],
    outputs: List[Tuple[str, int]],
    change_address: Optional[str],
    consensus_branch_id: int,
    fee_zats: Optional[int] = None,
    expiry_height: int = 0,
) -> Tuple[str, str, int, Optional[int]]:
    """
    utxos:   [{txid, vout, zatoshis, script_pubkey(bytes), privkey(bytes)}]
    outputs: [(address, zatoshis)]  — payments, before change
    Returns (raw_hex, txid_hex, fee_used, change_zats or None).
    Raises ValueError if funds are insufficient.
    """
    total_in = sum(u["zatoshis"] for u in utxos)
    total_out = sum(v for _, v in outputs)

    n_out_guess = len(outputs) + (1 if change_address else 0)
    fee = fee_zats if fee_zats is not None else zip317_fee(len(utxos), n_out_guess)

    change = total_in - total_out - fee
    if change < 0:
        raise ValueError(
            f"Insufficient funds: inputs={total_in} zats, "
            f"outputs={total_out} zats, fee={fee} zats"
        )

    tx = Transaction(consensus_branch_id=consensus_branch_id, expiry_height=expiry_height)
    for u in utxos:
        tx.vin.append(
            TxIn(
                prev_txid=u["txid"],
                prev_vout=u["vout"],
                value=u["zatoshis"],
                script_pubkey=u["script_pubkey"],
                privkey=u["privkey"],
            )
        )
    for addr, value in outputs:
        tx.vout.append(TxOut.to_address(addr, value))

    change_out = None
    DUST = 546
    if change > 0:
        if change_address and change > DUST:
            tx.vout.append(TxOut.to_address(change_address, change))
            change_out = change
        # else: sub-dust change is burned into the fee

    tx.sign_all_inputs()
    return tx.serialize().hex(), tx.txid_hex(), fee, change_out
"""
models.py — zClash Merged (tournament + duel)
"""
from __future__ import annotations
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, field_validator


# ─── Quiz / Tournament models ─────────────────────────────────────────────────

class QuizOption(BaseModel):
    id:   str
    text: str


class QuizQuestion(BaseModel):
    question:  str
    options:   List[QuizOption]
    correctId: str
    timeLimit: int = 30


class RewardDistributionRow(BaseModel):
    rank:   int
    pct:    float
    amount: float


class RewardConfig(BaseModel):
    poolAmount:       float = 0
    tokenSymbol:      str   = "ZEC"
    tokenDecimals:    int   = 8
    totalWinners:     int   = 3
    distributionType: str   = "equal"  # equal | quadratic | custom_tiers
    distribution:     List[RewardDistributionRow] = []
    poolZatoshis:     Optional[int] = None
    fromAddress:      Optional[str] = None


class CreateQuizRequest(BaseModel):
    """Create a tournament-mode quiz (host + N players, pool reward)."""
    title:           str
    description:     str
    questions:       List[QuizQuestion]
    timePerQuestion: int            = 30
    maxParticipants: int            = 0
    startTime:       Optional[str]  = None
    creatorAddress:  str
    creatorUsername: str            = ""
    coverImageUrl:   Optional[str]  = None
    reward:          Optional[RewardConfig] = None


class GenerateQuizRequest(BaseModel):
    """AI-generate a tournament-mode quiz."""
    topic:           str
    numQuestions:    int            = 10
    difficulty:      str            = "medium"
    timePerQuestion: int            = 30
    creatorAddress:  str
    title:           Optional[str]  = None
    reward:          Optional[RewardConfig] = None
    creatorUsername: str            = ""
    coverImageUrl:   Optional[str]  = None
    maxParticipants: int            = 0
    startTime:       Optional[str]  = None


class JoinQuizRequest(BaseModel):
    walletAddress: str
    username:      str
    avatarUrl:     Optional[str] = None


class MarkFundedRequest(BaseModel):
    """Only txHash is required — the backend decodes the tx and verifies the
    amount itself (never trust a client-supplied confirmedAmount)."""
    txHash:          str
    fromAddress:     Optional[str]   = ""
    confirmedAmount: Optional[float] = None


class FinalizeWinner(BaseModel):
    address: str
    amount:  float
    rank:    int

    @field_validator("amount")
    @classmethod
    def amount_positive(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("amount must be positive ZEC")
        return v

    @field_validator("rank")
    @classmethod
    def rank_positive(cls, v: int) -> int:
        if v < 1:
            raise ValueError("rank must be ≥ 1")
        return v


class FinalizeRewardsRequest(BaseModel):
    winners: List[FinalizeWinner]

    @field_validator("winners")
    @classmethod
    def validate_winners(cls, v: list) -> list:
        if not v:
            raise ValueError("winners list cannot be empty")
        if len(v) > 10:
            raise ValueError("Maximum 10 winners")
        if len({w.rank for w in v}) != len(v):
            raise ValueError("Duplicate ranks")
        return v


# ─── Duel models ──────────────────────────────────────────────────────────────

class CreateDuelRequest(BaseModel):
    """Create a 1v1 duel with ZEC escrow stake."""
    topic:           str
    creatorAddress:  str
    creatorUsername: str   = ""
    stakeAmount:     float = 0.0        # ZEC per player
    isPublic:        bool  = True
    inviteWallet:    Optional[str] = None
    questionCount:   int   = 15         # total questions across 3 rounds
    coverImageUrl:   Optional[str] = None

    @field_validator("stakeAmount")
    @classmethod
    def stake_non_negative(cls, v: float) -> float:
        if v < 0:
            raise ValueError("stakeAmount must be ≥ 0")
        return v


class JoinDuelRequest(BaseModel):
    walletAddress: str
    username:      str


class StakeOfferRequest(BaseModel):
    walletAddress: str
    amount:        float
    username:      Optional[str] = None


class RematchRequest(BaseModel):
    requesterWallet: str


# ─── Profile models ───────────────────────────────────────────────────────────

class SyncProfileRequest(BaseModel):
    wallet_address: str
    username:       Optional[str] = ""
    avatar_url:     Optional[str] = ""
    email:          Optional[str] = ""


class UpdateProfileRequest(BaseModel):
    wallet_address:   str
    username:         str
    avatar_url:       Optional[str] = ""
    bio:              Optional[str] = ""
    email:            Optional[str] = ""
    phone:            Optional[str] = ""
    twitter_handle:   Optional[str] = ""
    discord_handle:   Optional[str] = ""
    telegram_handle:  Optional[str] = ""
    farcaster_handle: Optional[str] = ""


class CheckAvailabilityRequest(BaseModel):
    field:          str
    value:          str
    current_wallet: str


# ─── Wallet verification models ───────────────────────────────────────────────

class StartWalletVerificationRequest(BaseModel):
    wallet_address: str


class ConfirmWalletVerificationRequest(BaseModel):
    wallet_address: str
    txid:           str


# ─── Notification output ──────────────────────────────────────────────────────

class NotificationOut(BaseModel):
    id:        str
    type:      str
    title:     str
    body:      str
    data:      Optional[Dict[str, Any]] = None
    isRead:    bool
    createdAt: str
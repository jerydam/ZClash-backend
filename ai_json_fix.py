"""
Paste this into zclash_merged.py, replacing the existing _ai_generate
and the three _call_* functions.

Changes:
  1. _clean_json()   — strips fences, trailing commas, JS comments
  2. _try_parse()    — attempts json.loads then falls back to re-extraction
  3. All three _call_* functions use _clean_json + _try_parse
  4. _ai_generate()  — logs the raw text on parse failure so you can debug
"""

import json
import logging
import re

import httpx
from fastapi import HTTPException

logger = logging.getLogger(__name__)

# ── paste your env vars / URLs here (already defined in your file) ──
# MOONSHOT_API_KEY, MOONSHOT_URL, GEMINI_API_KEY, GEMINI_URL,
# GROQ_API_KEY, GROQ_URL  ← already exist, don't re-declare


# ─── Robust JSON cleaner ──────────────────────────────────────────────────────

def _clean_json(text: str) -> str:
    """
    Best-effort cleanup of AI-generated JSON text before parsing.
    Handles:
      • ```json … ``` fences (and plain ``` fences)
      • Trailing commas before ] or }
      • Single-line // comments
      • Multi-line /* … */ comments
      • Leading/trailing whitespace
    """
    # 1. Strip markdown code fences
    text = re.sub(r"^```(?:json)?\s*", "", text.strip(), flags=re.IGNORECASE)
    text = re.sub(r"\s*```$", "", text.strip())
    text = text.strip()

    # 2. Remove JS single-line comments  (// ...)
    text = re.sub(r"//[^\n]*", "", text)

    # 3. Remove JS block comments  (/* ... */)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)

    # 4. Remove trailing commas before } or ]
    text = re.sub(r",\s*([}\]])", r"\1", text)

    return text.strip()


def _try_parse(raw: str, provider: str) -> dict:
    """
    Try to parse JSON from the raw AI response text.
    Falls back to extracting the first {...} or [...] block if direct
    parse fails (handles models that wrap JSON in prose).
    """
    cleaned = _clean_json(raw)

    # Attempt 1: direct parse
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        pass

    # Attempt 2: extract the outermost { … } block
    match = re.search(r"\{.*\}", cleaned, re.DOTALL)
    if match:
        try:
            return json.loads(_clean_json(match.group(0)))
        except json.JSONDecodeError:
            pass

    # Attempt 3: extract the outermost [ … ] block (unlikely for our prompts)
    match = re.search(r"\[.*\]", cleaned, re.DOTALL)
    if match:
        try:
            return json.loads(_clean_json(match.group(0)))
        except json.JSONDecodeError:
            pass

    # Give up — log the raw text so you can inspect it
    logger.error(
        "[%s] JSON parse failed. First 500 chars of response:\n%s",
        provider,
        raw[:500],
    )
    raise ValueError(f"{provider} returned unparseable JSON")


# ─── Provider calls ───────────────────────────────────────────────────────────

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
                            "You are a quiz generator. "
                            "Return ONLY valid JSON with no markdown, no comments, "
                            "no trailing commas."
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


async def _call_gemini(prompt: str) -> dict:
    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(
            GEMINI_URL,
            params={"key": GEMINI_API_KEY},
            json={
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": {
                    "temperature":      0.7,
                    "maxOutputTokens":  8192,
                    # responseMimeType="application/json" tells Gemini to
                    # return valid JSON — keep it, but still clean defensively
                    "responseMimeType": "application/json",
                },
            },
        )
    resp.raise_for_status()
    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
    return _try_parse(text, "Gemini")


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
                            "You are a quiz master. "
                            "Return ONLY valid JSON with no markdown fences, "
                            "no comments, and no trailing commas."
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


# ─── Fallback chain ───────────────────────────────────────────────────────────

async def _ai_generate(prompt: str) -> dict:
    """Try Moonshot → Gemini → Groq with fallback chain."""
    last_error = None

    if MOONSHOT_API_KEY:
        try:
            return await _call_moonshot(prompt)
        except Exception as exc:
            last_error = exc
            logger.warning("Moonshot failed (%s), trying Gemini...", exc)

    if GEMINI_API_KEY:
        try:
            return await _call_gemini(prompt)
        except Exception as exc:
            last_error = exc
            logger.warning("Gemini failed (%s), trying Groq...", exc)

    if GROQ_API_KEY:
        try:
            return await _call_groq(prompt)
        except Exception as exc:
            last_error = exc
            logger.error("Groq also failed: %s", exc)
            raise HTTPException(
                status_code=502,
                detail=f"All AI providers failed. Last error: {exc}",
            )

    raise HTTPException(status_code=502, detail="No AI provider configured.")

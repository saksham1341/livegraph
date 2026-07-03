"""Injectable backends for the research tools.

Real implementations (Serper search, httpx fetch, Bedrock LLM) are the default.
Tests swap in deterministic stubs via the set_*_backend hooks, keeping the whole
suite network-free. httpx/anthropic are imported lazily so importing this module
costs nothing and needs no third-party deps until a real call is made."""
from __future__ import annotations
import os
import re
import html
import asyncio


# ---------------- search ----------------
_SEARCH_SEM = asyncio.Semaphore(int(os.environ.get("RESEARCH_SEARCH_CONCURRENCY", "2")))


async def _real_search(query: str) -> list[dict]:
    import httpx
    key = os.environ["SERPER_API_KEY"]
    last = None
    async with _SEARCH_SEM:                     # Serper rate-limits concurrent calls
        for attempt in range(4):
            try:
                async with httpx.AsyncClient(timeout=25) as c:
                    r = await c.post(
                        "https://google.serper.dev/search",
                        headers={"X-API-KEY": key},
                        json={"q": query, "num": 5},
                    )
                    r.raise_for_status()
                    organic = r.json().get("organic", [])
                return [
                    {"title": o.get("title", ""), "link": o.get("link", ""),
                     "snippet": o.get("snippet", "")}
                    for o in organic if o.get("link")
                ]
            except Exception as exc:            # noqa: BLE001 - 429 / timeout -> backoff
                last = exc
                await asyncio.sleep(1.5 * (attempt + 1))
    raise last


# ---------------- fetch ----------------
_SCRIPT = re.compile(r"<(script|style)[^>]*>.*?</\1>", re.S | re.I)
_TAGS = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def html_to_text(s: str, limit: int = 6000) -> str:
    s = _SCRIPT.sub(" ", s)
    s = _TAGS.sub(" ", s)
    s = html.unescape(s)
    s = _WS.sub(" ", s).strip()
    return s[:limit]


async def _real_fetch(url: str) -> dict:
    import httpx
    async with httpx.AsyncClient(
        timeout=25, follow_redirects=True,
        headers={"User-Agent": "Mozilla/5.0 (workspace-research-bot)"},
    ) as c:
        r = await c.get(url)
        r.raise_for_status()
        text = html_to_text(r.text)
    return {"url": url, "text": text}


# ---------------- llm (extract / synthesize) ----------------
# Bedrock accounts have low request quotas; cap concurrency and let the SDK retry
# with exponential backoff so a transient 429 rides out instead of tripping a
# cone-repair storm.
_LLM_SEM = asyncio.Semaphore(int(os.environ.get("RESEARCH_LLM_CONCURRENCY", "4")))


async def _real_llm(system: str, user: str) -> str:
    from anthropic import AsyncAnthropicBedrock
    region = os.environ.get("AWS_REGION", "us-east-1")
    model = os.environ.get("BEDROCK_MODEL_ID",
                           "us.anthropic.claude-sonnet-4-5-20250929-v1:0")
    client = AsyncAnthropicBedrock(aws_region=region, max_retries=8)
    async with _LLM_SEM:
        resp = await client.messages.create(
            model=model, max_tokens=1500, system=system,
            messages=[{"role": "user", "content": user}],
        )
    return "".join(b.text for b in resp.content if getattr(b, "type", "") == "text")


# ---------------- injectable hooks ----------------
_search = _real_search
_fetch = _real_fetch
_llm = _real_llm


def set_search_backend(fn) -> None:
    global _search
    _search = fn


def set_fetch_backend(fn) -> None:
    global _fetch
    _fetch = fn


def set_llm_backend(fn) -> None:
    global _llm
    _llm = fn


async def search(query: str) -> list[dict]:
    return await _search(query)


async def fetch_url(url: str) -> dict:
    return await _fetch(url)


async def llm(system: str, user: str) -> str:
    return await _llm(system, user)

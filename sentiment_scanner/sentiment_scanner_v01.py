# Date et heure de creation: 2026-05-01 12:19:36 -04:00
# Date et heure de revision: 2026-05-27 10:05:00 -04:00
# Date et heure de revision: 2026-05-28 08:23:00 -04:00
# Date et heure de revision: 2026-06-01 11:42:00 -04:00
# Date et heure de revision: 2026-06-17 13:41:16 -04:00
# Date et heure de revision: 2026-06-30 11:24:00 -04:00
# Objectif: scanner des discussions publiques pour detecter des tickers a rechercher.
# Le script ne place aucun ordre et ne donne pas de recommandation d'achat/vente.
# Il espace les requetes Reddit RSS avec un compteur persistant pour reduire les 429.
# Il fait tourner les subreddits Reddit RSS et saute la source pendant un cooldown
# pour ne pas bloquer les autres sources du scanner.
"""
Radar de discussions pour trouver des titres a rechercher.

Fonctions:
- collecte Stocktwits public API et enrichit la decouverte avec Yahoo Finance trending;
- collecte Telegram Bot API et Discord REST si leurs tokens/canaux sont configures;
- collecte Reddit RSS et des flux RSS financiers quand les flux sont accessibles;
- collecte GDELT DOC 2.0 et Alpaca News si ces sources sont configurees;
- peut collecter Reddit via OAuth API si la config l'active et si l'acces est approuve;
- decouvre les tickers dans les cashtags, discussions et symboles tendance;
- calcule mentions, sentiment simple, croissance relative et risque de pump;
- enrichit les tickers avec prix, variation 24h, volume relatif et market cap,
  en incluant les prix premarket/after-hours quand la source les expose;
- stocke dans PostgreSQL et produit des alertes de recherche.

Exemples:
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --offline-sample --dry-run
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --init-db
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --max-items 200
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --config .\\sentiment_scanner\\sentiment_config_v02.json
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --init-db --config .\\sentiment_scanner\\sentiment_config_v02.json
    $env:TELEGRAM_BOT_TOKEN="..."
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --max-items 200
    $env:DISCORD_BOT_TOKEN="..."
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --max-items 200
    $env:REDDIT_CLIENT_ID="..."
    $env:REDDIT_CLIENT_SECRET="..."
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --max-items 200
    $env:ALPACA_API_KEY="..."
    $env:ALPACA_SECRET_KEY="..."
    python .\\sentiment_scanner\\sentiment_scanner_v01.py --max-items 300 --skip-price-refresh

Important:
- Utiliser les API publiques ou autorisees des plateformes.
- Respecter les conditions d'utilisation des sources.
- Les alertes servent seulement a prioriser des recherches manuelles.
"""

from __future__ import annotations

import argparse
import base64
import csv
import json
import math
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import psycopg


DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/algo_monitoring"
DEFAULT_CONFIG = Path(__file__).with_name("sentiment_config_v02.json")
DEFAULT_SCHEMA = Path(__file__).with_name("sentiment_schema_v01.sql")
USER_AGENT = "algo_tqqq_sqqq_a_sentiment_scanner/0.1 research-only"
PUBLIC_TEXT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/125.0 Safari/537.36 sentiment-monitor/0.1"
)
REDDIT_TOKEN_URL = "https://www.reddit.com/api/v1/access_token"
REDDIT_OAUTH_BASE_URL = "https://oauth.reddit.com"
REDDIT_PUBLIC_BASE_URL = "https://www.reddit.com"
DEFAULT_MARKET_CAP_EXCLUDED_TICKERS = {
    "DIA", "GLD", "IWM", "QQQ", "SQQQ", "SPY", "TQQQ", "USO", "XLK", "XLE", "XLF",
    "XLI", "XLU", "XLV", "XLY",
}

COMMON_FALSE_TICKERS = {
    "A", "AI", "ALL", "AM", "ARE", "AT", "BE", "BIG", "BY", "CAN", "CEO", "DD",
    "DUE", "EV", "FOR", "GDP", "GO", "HAS", "HE", "HIGH", "I", "IPO", "IT",
    "LOW", "ME", "NEW", "NO", "NOW", "ON", "ONE", "OR", "OUT", "PM", "RH",
    "SEE", "SO", "TA", "THE", "TOP", "TV", "US", "USA", "VERY", "WE", "YOLO",
    "ATH", "BTFD", "CPI", "DDOG", "EPS", "ETF", "FOMO", "FUD", "IMO", "IRS",
    "JP", "LOL", "LMAO", "MACD", "MAGA", "NYSE", "PE", "PUT", "SEC", "SPY",
    "USD", "WSB",
}

POSITIVE_WORDS = {
    "accelerating", "beat", "beats", "breakout", "bull", "bullish", "contract",
    "demand", "growth", "guidance", "higher", "launch", "leader", "momentum",
    "partnership", "profit", "raise", "raised", "record", "revenue", "strong",
    "upgrade", "upside", "winner",
}
NEGATIVE_WORDS = {
    "bear", "bearish", "bubble", "cut", "debt", "delay", "dilution", "downgrade",
    "fraud", "lawsuit", "loss", "miss", "overvalued", "probe", "risk", "scam",
    "selloff", "short", "weak", "warning",
}


@dataclass
class DiscussionItem:
    source: str
    source_item_id: str
    author: str | None
    title: str
    body: str
    url: str
    created_at: datetime | None
    source_score: float | None
    comment_count: int | None
    raw: dict[str, Any]


@dataclass
class TickerMention:
    ticker: str
    item: DiscussionItem
    sentiment_label: str
    sentiment_score: float
    risk_score: float


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Radar de discussions boursieres.")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--dsn", default=os.getenv("ALGO_MONITORING_DSN") or DEFAULT_DSN)
    parser.add_argument("--init-db", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="N'ecrit pas dans PostgreSQL.")
    parser.add_argument("--offline-sample", action="store_true", help="Utilise des exemples locaux sans reseau.")
    parser.add_argument("--max-items", type=int, default=300)
    parser.add_argument("--alert-only", action="store_true", help="Affiche seulement les tickers qui depassent le seuil.")
    parser.add_argument("--skip-price-refresh", action="store_true", help="Ne rafraichit pas les prix 24h des tickers detectes.")
    return parser.parse_args()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def safe_console(text: Any) -> str:
    return str(text).encode(sys.stdout.encoding or "utf-8", errors="replace").decode(sys.stdout.encoding or "utf-8")


def load_config(path: str) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as file:
        return json.load(file)


def load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key or key in os.environ:
            continue
        os.environ[key] = value.strip().strip('"').strip("'")


def load_default_env_files() -> None:
    seen: set[Path] = set()
    for path in [Path.cwd() / ".env", Path(__file__).resolve().parents[1] / ".env"]:
        resolved = path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        load_env_file(resolved)


def request_json(url: str, timeout: int = 20, headers: dict[str, str] | None = None) -> Any:
    request_headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if headers:
        request_headers.update(headers)
    request = Request(url, headers=request_headers)
    with urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def safe_request_json(url: str, timeout: int = 20) -> Any | None:
    try:
        return request_json(url, timeout=timeout)
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
        print(f"[WARN] fetch failed url={url} error={exc}", file=sys.stderr)
        return None


def safe_request_json_with_headers(url: str, headers: dict[str, str], timeout: int = 20) -> Any | None:
    try:
        return request_json(url, timeout=timeout, headers=headers)
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
        print(f"[WARN] fetch failed url={url} error={exc}", file=sys.stderr)
        return None


def request_post_json(url: str, data: dict[str, str], headers: dict[str, str], timeout: int = 20) -> Any:
    encoded = urlencode(data).encode("utf-8")
    request_headers = {
        "User-Agent": os.getenv("REDDIT_USER_AGENT") or USER_AGENT,
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    request_headers.update(headers)
    request = Request(url, data=encoded, headers=request_headers, method="POST")
    with urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def get_reddit_access_token(reddit_config: dict[str, Any]) -> str | None:
    client_id = os.getenv(str(reddit_config.get("client_id_env", "REDDIT_CLIENT_ID")))
    client_secret = os.getenv(str(reddit_config.get("client_secret_env", "REDDIT_CLIENT_SECRET")))
    if not client_id or not client_secret:
        print(
            "[WARN] reddit oauth skipped: set REDDIT_CLIENT_ID and REDDIT_CLIENT_SECRET",
            file=sys.stderr,
        )
        return None

    basic_token = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
    try:
        payload = request_post_json(
            REDDIT_TOKEN_URL,
            {"grant_type": "client_credentials"},
            {"Authorization": f"Basic {basic_token}"},
        )
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
        print(f"[WARN] reddit oauth token failed error={exc}", file=sys.stderr)
        return None

    access_token = payload.get("access_token") if isinstance(payload, dict) else None
    if not access_token:
        print("[WARN] reddit oauth token failed: missing access_token", file=sys.stderr)
        return None
    return str(access_token)


def safe_reddit_oauth_json(url: str, access_token: str) -> Any | None:
    try:
        return request_json(
            url,
            headers={
                "Authorization": f"Bearer {access_token}",
                "User-Agent": os.getenv("REDDIT_USER_AGENT") or USER_AGENT,
            },
        )
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
        print(f"[WARN] reddit oauth fetch failed url={url} error={exc}", file=sys.stderr)
        return None


def request_text(url: str, timeout: int = 20) -> str:
    request = Request(
        url,
        headers={
            "User-Agent": os.getenv("PUBLIC_TEXT_USER_AGENT") or PUBLIC_TEXT_USER_AGENT
        },
    )
    with urlopen(request, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="ignore")


def safe_request_text(url: str) -> str | None:
    try:
        return request_text(url)
    except (HTTPError, URLError, TimeoutError) as exc:
        print(f"[WARN] text fetch failed url={url} error={exc}", file=sys.stderr)
        return None


def resolve_runtime_path(path_value: str | Path) -> Path:
    path = Path(path_value)
    return path if path.is_absolute() else Path.cwd() / path


@dataclass
class PublicRequestRateLimiter:
    name: str
    state_path: Path
    window_seconds: int
    max_requests: int
    safety_remaining: int
    cooldown_seconds_on_429: int

    @classmethod
    def from_config(cls, name: str, config: dict[str, Any]) -> "PublicRequestRateLimiter":
        rate_limit = config.get("rate_limit", {}) if isinstance(config.get("rate_limit", {}), dict) else {}
        return cls(
            name=name,
            state_path=resolve_runtime_path(str(rate_limit.get("state_path", f"state/{name}_rate_limit_v01.json"))),
            window_seconds=max(1, int(rate_limit.get("window_seconds", 600))),
            max_requests=max(1, int(rate_limit.get("max_requests", 8))),
            safety_remaining=max(0, int(rate_limit.get("safety_remaining", 1))),
            cooldown_seconds_on_429=max(1, int(rate_limit.get("cooldown_seconds_on_429", 600))),
        )

    def __post_init__(self) -> None:
        self.request_ts: list[float] = []
        self.cooldown_until = 0.0
        self.load()

    @property
    def effective_limit(self) -> int:
        return max(1, self.max_requests - self.safety_remaining)

    def load(self) -> None:
        if not self.state_path.exists():
            return
        try:
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            print(f"[WARN] {self.name} rate-limit state ignored path={self.state_path} error={exc}", file=sys.stderr)
            return
        self.request_ts = [float(value) for value in payload.get("request_ts", []) if isinstance(value, (int, float))]
        self.cooldown_until = float(payload.get("cooldown_until", 0.0) or 0.0)
        self.prune(time.time())

    def save(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "window_seconds": self.window_seconds,
            "max_requests": self.max_requests,
            "safety_remaining": self.safety_remaining,
            "request_ts": self.request_ts,
            "cooldown_until": self.cooldown_until,
        }
        self.state_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")

    def prune(self, now_ts: float) -> None:
        cutoff = now_ts - self.window_seconds
        self.request_ts = [value for value in self.request_ts if value >= cutoff]

    def wait_if_needed(self, url: str) -> None:
        now_ts = time.time()
        self.prune(now_ts)
        wait_seconds = self.seconds_until_available(now_ts)
        if wait_seconds > 0:
            print(
                f"[INFO] {self.name} rate-limit delay seconds={int(math.ceil(wait_seconds))} "
                f"used={len(self.request_ts)} effective_limit={self.effective_limit} url={url}",
                file=sys.stderr,
            )
            time.sleep(wait_seconds)
            self.prune(time.time())

    def seconds_until_available(self, now_ts: float | None = None) -> float:
        now_ts = time.time() if now_ts is None else now_ts
        self.prune(now_ts)
        wait_seconds = 0.0
        if self.cooldown_until > now_ts:
            wait_seconds = max(wait_seconds, self.cooldown_until - now_ts)
        if len(self.request_ts) >= self.effective_limit:
            wait_seconds = max(wait_seconds, self.request_ts[0] + self.window_seconds - now_ts)
        return max(0.0, wait_seconds)

    def record_request(self) -> None:
        self.request_ts.append(time.time())
        self.prune(time.time())
        self.save()

    def record_429(self, exc: HTTPError) -> None:
        retry_after = exc.headers.get("Retry-After") if exc.headers else None
        wait_seconds = self.cooldown_seconds_on_429
        if retry_after:
            try:
                wait_seconds = max(wait_seconds, int(float(retry_after)))
            except ValueError:
                pass
        self.cooldown_until = time.time() + wait_seconds
        self.save()
        print(
            f"[WARN] {self.name} rate-limit cooldown seconds={wait_seconds} retry_after={retry_after or 'none'}",
            file=sys.stderr,
        )


def safe_limited_request_text_with_status(url: str, limiter: PublicRequestRateLimiter) -> tuple[str | None, bool]:
    limiter.wait_if_needed(url)
    limiter.record_request()
    try:
        return request_text(url), False
    except HTTPError as exc:
        was_rate_limited = exc.code == 429
        if exc.code == 429:
            limiter.record_429(exc)
        print(f"[WARN] text fetch failed url={url} error={exc}", file=sys.stderr)
        return None, was_rate_limited
    except (URLError, TimeoutError) as exc:
        print(f"[WARN] text fetch failed url={url} error={exc}", file=sys.stderr)
        return None, False


def safe_limited_request_text(url: str, limiter: PublicRequestRateLimiter) -> str | None:
    text, _ = safe_limited_request_text_with_status(url, limiter)
    return text


def parse_abbrev_number(text: str) -> float | None:
    match = re.fullmatch(r"\s*([0-9]+(?:\.[0-9]+)?)\s*([KMBT]?)\s*", text.upper())
    if not match:
        return None
    value = float(match.group(1))
    suffix = match.group(2)
    multiplier = {"": 1.0, "K": 1_000.0, "M": 1_000_000.0, "B": 1_000_000_000.0, "T": 1_000_000_000_000.0}[suffix]
    return value * multiplier


def fetch_stockanalysis_market_cap(ticker: str, excluded_tickers: set[str] | None = None) -> tuple[float | None, str | None]:
    if ticker.upper() in (excluded_tickers or set()):
        return None, "market_cap_skipped_excluded_ticker"
    # StockAnalysis exposes the rendered marketCap value in the page payload.
    url = f"https://stockanalysis.com/stocks/{quote(ticker.lower())}/market-cap/"
    try:
        html = request_text(url)
    except HTTPError as exc:
        if exc.code == 404:
            return None, "stockanalysis_market_cap_not_found"
        print(f"[WARN] market cap fetch failed ticker={ticker} error={exc}", file=sys.stderr)
        return None, None
    except (HTTPError, URLError, TimeoutError) as exc:
        print(f"[WARN] market cap fetch failed ticker={ticker} error={exc}", file=sys.stderr)
        return None, None
    match = re.search(r"marketCap:\s*\"([0-9.]+[KMBT]?)\"", html)
    if match:
        return parse_abbrev_number(match.group(1)), "stockanalysis_market_cap"
    match = re.search(r"marketCap:\s*([0-9]+)", html)
    if match:
        return float(match.group(1)), "stockanalysis_market_cap"
    return None, None


def fetch_yahoo_price_snapshot(ticker: str, volume_config: dict[str, Any] | None = None) -> dict[str, Any] | None:
    # Unofficial public chart endpoint; used only to enrich research alerts.
    volume_config = volume_config or {}
    lookback_hours = max(1.0, float(volume_config.get("lookback_hours", 12)))
    baseline_days = max(1, int(volume_config.get("baseline_days", 10)))
    chart_days = max(5, baseline_days + 2)
    interval = str(volume_config.get("price_interval", "5m"))
    include_prepost = bool(volume_config.get("include_prepost", True))
    include_prepost_text = "true" if include_prepost else "false"
    url = (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(ticker)}"
        f"?range={chart_days}d&interval={quote(interval)}&includePrePost={include_prepost_text}"
    )
    payload = safe_request_json(url)
    try:
        result = payload["chart"]["result"][0]
        timestamps = result["timestamp"]
        quote_data = result["indicators"]["quote"][0]
        closes = quote_data["close"]
        volumes = quote_data.get("volume") or []
    except (TypeError, KeyError, IndexError):
        return None

    bars: list[tuple[int, float, float]] = []
    for timestamp, close, volume in zip(timestamps, closes, volumes):
        if close is None:
            continue
        try:
            bar_volume = float(volume or 0)
            bars.append((int(timestamp), float(close), max(0.0, bar_volume)))
        except (TypeError, ValueError):
            continue

    if len(bars) < 2:
        return None

    last_timestamp, last_price, _ = bars[-1]
    previous_cutoff = last_timestamp - 24 * 60 * 60
    previous_candidates = [close for timestamp, close, _volume in bars if timestamp <= previous_cutoff]
    previous_price = previous_candidates[-1] if previous_candidates else bars[-2][1]
    if previous_price == 0:
        return None

    volume_12h = None
    avg_volume_12h = None
    volume_12h_rel = None
    if volume_config.get("enabled", True):
        lookback_seconds = lookback_hours * 60 * 60
        current_cutoff = last_timestamp - lookback_seconds
        baseline_cutoff = last_timestamp - baseline_days * 24 * 60 * 60
        current_volumes = [
            volume
            for timestamp, _close, volume in bars
            if current_cutoff < timestamp <= last_timestamp
        ]
        baseline_volumes = [
            volume
            for timestamp, _close, volume in bars
            if baseline_cutoff <= timestamp <= current_cutoff
        ]
        volume_12h = sum(current_volumes)
        baseline_seconds = max(current_cutoff - baseline_cutoff, lookback_seconds)
        baseline_windows = max(baseline_seconds / lookback_seconds, 1.0)
        avg_volume_12h = sum(baseline_volumes) / baseline_windows if baseline_volumes else None
        if avg_volume_12h and avg_volume_12h > 0:
            volume_12h_rel = volume_12h / avg_volume_12h

    market_cap = None
    market_cap_source = None
    if volume_config.get("market_cap_enabled", True):
        excluded = {
            str(item).upper()
            for item in volume_config.get("market_cap_excluded_tickers", DEFAULT_MARKET_CAP_EXCLUDED_TICKERS)
        }
        market_cap, market_cap_source = fetch_stockanalysis_market_cap(ticker, excluded)

    return {
        "ticker": ticker.upper(),
        "last_price": last_price,
        "previous_price": previous_price,
        "change_24h_pct": ((last_price / previous_price) - 1.0) * 100.0,
        "volume_12h": volume_12h,
        "avg_volume_12h": avg_volume_12h,
        "volume_12h_ratio": volume_12h_rel,
        "volume_12h_rel": volume_12h_rel,
        "market_cap": market_cap,
        "market_cap_source": market_cap_source,
        "price_source": f"yahoo_chart_{chart_days}d_{interval}_prepost_{include_prepost_text}",
        "raw": {
            "bar_count": len(bars),
            "lookback_hours": lookback_hours,
            "baseline_days": baseline_days,
            "interval": interval,
            "include_prepost": include_prepost,
            "market_cap": market_cap,
            "market_cap_source": market_cap_source,
            "last_bar_utc": datetime.fromtimestamp(last_timestamp, tz=timezone.utc).isoformat(),
        },
    }


def collect_reddit(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    reddit = config.get("reddit", {})
    if not reddit.get("enabled", False):
        return []
    auth_mode = str(reddit.get("auth_mode", "oauth")).lower()
    access_token = get_reddit_access_token(reddit) if auth_mode == "oauth" else None
    if auth_mode == "oauth" and not access_token:
        if not reddit.get("fallback_to_public_json", False):
            return []
        print("[WARN] reddit oauth unavailable; falling back to public JSON", file=sys.stderr)

    items: list[DiscussionItem] = []
    listing = reddit.get("listing", "hot")
    limit = int(reddit.get("limit_per_subreddit", 50))
    for subreddit in reddit.get("subreddits", []):
        path = f"/r/{quote(subreddit)}/{quote(listing)}.json?limit={limit}"
        if access_token:
            url = f"{REDDIT_OAUTH_BASE_URL}{path}"
            payload = safe_reddit_oauth_json(url, access_token)
        else:
            url = f"{REDDIT_PUBLIC_BASE_URL}{path}"
            payload = safe_request_json(url)
        time.sleep(1.0)
        if not payload:
            continue
        for child in payload.get("data", {}).get("children", []):
            data = child.get("data", {})
            created = data.get("created_utc")
            items.append(
                DiscussionItem(
                    source="reddit",
                    source_item_id=str(data.get("id") or data.get("name") or ""),
                    author=data.get("author"),
                    title=data.get("title") or "",
                    body=data.get("selftext") or "",
                    url="https://www.reddit.com" + str(data.get("permalink") or ""),
                    created_at=datetime.fromtimestamp(float(created), tz=timezone.utc) if created else None,
                    source_score=float(data.get("score") or 0),
                    comment_count=int(data.get("num_comments") or 0),
                    raw={"subreddit": subreddit, "listing": listing},
                )
            )
            if len(items) >= max_items:
                return items
    return items


def xml_local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def xml_child_text(element: ET.Element, *names: str) -> str:
    wanted = set(names)
    for child in element:
        if xml_local_name(child.tag) in wanted:
            return child.text or ""
    return ""


def xml_link_href(element: ET.Element) -> str:
    for child in element:
        if xml_local_name(child.tag) != "link":
            continue
        href = child.attrib.get("href")
        if href:
            return href
        if child.text:
            return child.text
    return ""


def parse_feed_datetime(value: str) -> datetime | None:
    value = value.strip()
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        pass
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def read_json_file(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def write_json_file(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")


def collect_telegram(config: dict[str, Any], max_items: int, dry_run: bool = False) -> list[DiscussionItem]:
    telegram = config.get("telegram", {})
    if not telegram.get("enabled", False):
        return []
    token = os.getenv(str(telegram.get("token_env", "TELEGRAM_BOT_TOKEN")))
    if not token:
        print("[WARN] telegram skipped: set TELEGRAM_BOT_TOKEN", file=sys.stderr)
        return []

    state_path = Path(str(telegram.get("state_path", "state/telegram_sentiment_offset_v01.json")))
    state = read_json_file(state_path, {})
    offset = int(state.get("offset", 0) or 0)
    limit = min(max_items, int(telegram.get("limit", 100)))
    timeout_seconds = int(telegram.get("timeout_seconds", 0))
    params = {"limit": str(limit), "timeout": str(timeout_seconds), "allowed_updates": json.dumps(["message", "channel_post"])}
    if offset > 0:
        params["offset"] = str(offset)
    url = f"https://api.telegram.org/bot{token}/getUpdates?{urlencode(params)}"
    try:
        payload = request_json(url)
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
        print(f"[WARN] telegram fetch failed error={exc}", file=sys.stderr)
        return []
    if not payload or not payload.get("ok"):
        return []

    allowed_chat_ids = {str(item) for item in telegram.get("chat_ids", [])}
    items: list[DiscussionItem] = []
    next_offset = offset
    for update in payload.get("result", []):
        update_id = int(update.get("update_id", 0) or 0)
        next_offset = max(next_offset, update_id + 1)
        message = update.get("channel_post") or update.get("message") or {}
        chat = message.get("chat") or {}
        chat_id = str(chat.get("id") or "")
        if allowed_chat_ids and chat_id not in allowed_chat_ids:
            continue
        text = message.get("text") or message.get("caption") or ""
        if not text:
            continue
        message_id = str(message.get("message_id") or update_id)
        user = message.get("from") or {}
        author = user.get("username") or user.get("first_name") or chat.get("title")
        created_at = datetime.fromtimestamp(int(message.get("date") or time.time()), tz=timezone.utc)
        items.append(
            DiscussionItem(
                source="telegram",
                source_item_id=f"{chat_id}:{message_id}",
                author=author,
                title=str(chat.get("title") or chat.get("username") or "telegram"),
                body=text,
                url="",
                created_at=created_at,
                source_score=None,
                comment_count=None,
                raw={"chat_id": chat_id, "chat_title": chat.get("title"), "update_id": update_id},
            )
        )
        if len(items) >= max_items:
            break

    if not dry_run and not telegram.get("dry_run_keep_offset", False):
        write_json_file(state_path, {"offset": next_offset, "updated_at": utcnow().isoformat()})
    return items


def collect_discord(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    discord = config.get("discord", {})
    if not discord.get("enabled", False):
        return []
    token = os.getenv(str(discord.get("token_env", "DISCORD_BOT_TOKEN")))
    if not token:
        print("[WARN] discord skipped: set DISCORD_BOT_TOKEN", file=sys.stderr)
        return []
    channel_ids = [str(item) for item in discord.get("channel_ids", []) if str(item).strip()]
    if not channel_ids:
        print("[WARN] discord skipped: configure discord.channel_ids", file=sys.stderr)
        return []

    items: list[DiscussionItem] = []
    limit_per_channel = min(100, int(discord.get("limit_per_channel", 50)))
    headers = {"Authorization": f"Bot {token}", "User-Agent": USER_AGENT}
    for channel_id in channel_ids:
        url = f"https://discord.com/api/v10/channels/{quote(channel_id)}/messages?limit={limit_per_channel}"
        payload = safe_request_json_with_headers(url, headers)
        time.sleep(0.5)
        if not isinstance(payload, list):
            continue
        for message in payload:
            content = message.get("content") or ""
            if not content:
                continue
            author = message.get("author") or {}
            created_at = parse_feed_datetime(str(message.get("timestamp") or "")) or utcnow()
            items.append(
                DiscussionItem(
                    source="discord",
                    source_item_id=str(message.get("id") or ""),
                    author=author.get("username"),
                    title=str(discord.get("channel_names", {}).get(channel_id) or channel_id),
                    body=content,
                    url=f"https://discord.com/channels/{discord.get('guild_id', '@me')}/{channel_id}/{message.get('id')}",
                    created_at=created_at,
                    source_score=None,
                    comment_count=None,
                    raw={"channel_id": channel_id, "guild_id": discord.get("guild_id")},
                )
            )
            if len(items) >= max_items:
                return items
    return items


def load_reddit_rss_cursor(path: Path) -> int:
    if not path.exists():
        return 0
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[WARN] reddit_rss cursor ignored path={path} error={exc}", file=sys.stderr)
        return 0
    try:
        return int(payload.get("next_index", 0))
    except (TypeError, ValueError):
        return 0


def save_reddit_rss_cursor(path: Path, next_index: int, subreddit_count: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    next_index = next_index % max(1, subreddit_count)
    payload = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "next_index": next_index,
        "subreddit_count": subreddit_count,
    }
    path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")


def collect_reddit_rss(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    rss = config.get("reddit_rss", {})
    if not rss.get("enabled", False):
        return []
    items: list[DiscussionItem] = []
    listing = str(rss.get("listing", "hot")).strip("/") or "hot"
    limit = int(rss.get("limit_per_subreddit", 25))
    request_sleep = float(rss.get("request_sleep_seconds", 1.0) or 0.0)
    limiter = PublicRequestRateLimiter.from_config("reddit_rss", rss)
    wait_seconds = limiter.seconds_until_available()
    if wait_seconds > 0:
        print(
            f"[INFO] reddit_rss skipped due to active cooldown seconds={int(math.ceil(wait_seconds))}",
            file=sys.stderr,
        )
        return []
    subreddits = [str(value) for value in rss.get("subreddits", []) if str(value).strip()]
    if not subreddits:
        return []
    max_subreddits = max(1, int(rss.get("max_subreddits_per_run", len(subreddits))))
    cursor_path = resolve_runtime_path(str(rss.get("cursor_state_path", "state/reddit_rss_cursor_v01.json")))
    cursor = load_reddit_rss_cursor(cursor_path)
    cursor %= len(subreddits)
    ordered_subreddits = subreddits[cursor:] + subreddits[:cursor]
    selected_subreddits = ordered_subreddits[: min(max_subreddits, len(ordered_subreddits))]
    save_reddit_rss_cursor(cursor_path, cursor + len(selected_subreddits), len(subreddits))
    for subreddit in selected_subreddits:
        url = f"{REDDIT_PUBLIC_BASE_URL}/r/{quote(str(subreddit))}/{quote(listing)}/.rss?limit={limit}"
        feed_text, was_rate_limited = safe_limited_request_text_with_status(url, limiter)
        time.sleep(request_sleep)
        if was_rate_limited:
            break
        if not feed_text:
            continue
        try:
            root = ET.fromstring(feed_text)
        except ET.ParseError as exc:
            print(f"[WARN] reddit rss parse failed url={url} error={exc}", file=sys.stderr)
            continue

        entries = [node for node in root.iter() if xml_local_name(node.tag) in {"entry", "item"}]
        for entry in entries:
            title = xml_child_text(entry, "title")
            body = xml_child_text(entry, "content", "summary", "description")
            item_url = xml_link_href(entry) or xml_child_text(entry, "link")
            source_id = xml_child_text(entry, "id", "guid") or item_url or title
            author = ""
            for child in entry:
                if xml_local_name(child.tag) == "author":
                    author = xml_child_text(child, "name")
                    break
            created = parse_feed_datetime(xml_child_text(entry, "updated", "published", "pubDate"))
            items.append(
                DiscussionItem(
                    source="reddit_rss",
                    source_item_id=source_id,
                    author=author or None,
                    title=title,
                    body=body,
                    url=item_url,
                    created_at=created,
                    source_score=None,
                    comment_count=None,
                    raw={"subreddit": subreddit, "listing": listing, "feed_url": url},
                )
            )
            if len(items) >= max_items:
                return items
    return items


def collect_generic_rss(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    rss = config.get("generic_rss", {})
    if not rss.get("enabled", False):
        return []
    items: list[DiscussionItem] = []
    feeds = rss.get("feeds", [])
    request_sleep = float(rss.get("request_sleep_seconds", 0.5) or 0.0)
    for feed in feeds:
        if len(items) >= max_items:
            break
        name = str(feed.get("name") or "rss").strip() or "rss"
        url = str(feed.get("url") or "").strip()
        limit = min(max_items - len(items), int(feed.get("limit", rss.get("limit_per_feed", 25))))
        if not url or limit <= 0:
            continue
        feed_text = safe_request_text(url)
        time.sleep(request_sleep)
        if not feed_text:
            continue
        try:
            root = ET.fromstring(feed_text)
        except ET.ParseError as exc:
            print(f"[WARN] generic rss parse failed name={name} url={url} error={exc}", file=sys.stderr)
            continue

        entries = [node for node in root.iter() if xml_local_name(node.tag) in {"entry", "item"}]
        for entry in entries[:limit]:
            title = xml_child_text(entry, "title")
            body = xml_child_text(entry, "content", "summary", "description")
            item_url = xml_link_href(entry) or xml_child_text(entry, "link")
            source_id = xml_child_text(entry, "id", "guid") or item_url or title
            author = xml_child_text(entry, "author", "creator")
            created = parse_feed_datetime(xml_child_text(entry, "updated", "published", "pubDate", "date"))
            items.append(
                DiscussionItem(
                    source=f"rss_{name}",
                    source_item_id=str(source_id),
                    author=author or None,
                    title=title,
                    body=body,
                    url=item_url,
                    created_at=created,
                    source_score=None,
                    comment_count=None,
                    raw={"feed_name": name, "feed_url": url},
                )
            )
            if len(items) >= max_items:
                return items
    return items


def collect_gdelt(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    gdelt = config.get("gdelt", {})
    if not gdelt.get("enabled", False):
        return []
    items: list[DiscussionItem] = []
    base_url = str(gdelt.get("base_url", "https://api.gdeltproject.org/api/v2/doc/doc")).strip()
    max_records = min(max_items, int(gdelt.get("max_records", 50)))
    request_sleep = float(gdelt.get("request_sleep_seconds", 1.0) or 0.0)
    for query in gdelt.get("queries", []):
        if len(items) >= max_items:
            break
        query_text = str(query).strip()
        if not query_text:
            continue
        params = {
            "query": query_text,
            "mode": "artlist",
            "format": "json",
            "maxrecords": str(max(1, min(max_records, max_items - len(items)))),
            "sort": str(gdelt.get("sort", "datedesc")),
        }
        timespan = str(gdelt.get("timespan", "")).strip()
        if timespan:
            params["timespan"] = timespan
        url = f"{base_url}?{urlencode(params)}"
        payload = safe_request_json(url, timeout=int(gdelt.get("timeout_seconds", 6)))
        time.sleep(request_sleep)
        if not isinstance(payload, dict):
            continue
        for article in payload.get("articles", []):
            article_url = str(article.get("url") or "")
            title = str(article.get("title") or "")
            source_id = article_url or str(article.get("url_mobile") or title)
            created = parse_feed_datetime(str(article.get("seendate") or ""))
            items.append(
                DiscussionItem(
                    source="gdelt",
                    source_item_id=source_id,
                    author=str(article.get("sourceCommonName") or article.get("domain") or "") or None,
                    title=title,
                    body=str(article.get("description") or ""),
                    url=article_url,
                    created_at=created,
                    source_score=None,
                    comment_count=None,
                    raw={
                        "query": query_text,
                        "domain": article.get("domain"),
                        "language": article.get("language"),
                        "source_country": article.get("sourceCountry"),
                    },
                )
            )
            if len(items) >= max_items:
                return items
    return items


def collect_alpaca_news(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    alpaca = config.get("alpaca_news", {})
    if not alpaca.get("enabled", False):
        return []
    key = (
        os.getenv(str(alpaca.get("key_id_env", "ALPACA_API_KEY")))
        or os.getenv("ALPACA_API_KEY_ID")
        or os.getenv("APCA_API_KEY_ID")
    )
    secret = (
        os.getenv(str(alpaca.get("secret_key_env", "ALPACA_SECRET_KEY")))
        or os.getenv("ALPACA_API_SECRET_KEY")
        or os.getenv("APCA_API_SECRET_KEY")
    )
    if not key or not secret:
        print("[WARN] alpaca news skipped: set ALPACA_API_KEY and ALPACA_SECRET_KEY", file=sys.stderr)
        return []
    params = {
        "limit": str(max(1, min(max_items, int(alpaca.get("limit", 50))))),
        "sort": str(alpaca.get("sort", "desc")),
        "include_content": "true" if alpaca.get("include_content", False) else "false",
        "exclude_contentless": "true" if alpaca.get("exclude_contentless", False) else "false",
    }
    symbols = [str(symbol).upper().strip() for symbol in alpaca.get("symbols", []) if str(symbol).strip()]
    if symbols:
        params["symbols"] = ",".join(symbols)
    start = str(alpaca.get("start", "")).strip()
    if start:
        params["start"] = start
    url = f"{str(alpaca.get('url', 'https://data.alpaca.markets/v1beta1/news')).strip()}?{urlencode(params)}"
    headers = {
        "APCA-API-KEY-ID": key,
        "APCA-API-SECRET-KEY": secret,
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    payload = safe_request_json_with_headers(url, headers, timeout=int(alpaca.get("timeout_seconds", 20)))
    if not isinstance(payload, dict):
        return []

    items: list[DiscussionItem] = []
    for article in payload.get("news", []):
        article_id = str(article.get("id") or article.get("url") or article.get("headline") or "")
        symbols_raw = [str(symbol).upper() for symbol in article.get("symbols", []) if str(symbol).strip()]
        items.append(
            DiscussionItem(
                source="alpaca_news",
                source_item_id=article_id,
                author=str(article.get("author") or ""),
                title=str(article.get("headline") or ""),
                body=str(article.get("summary") or article.get("content") or ""),
                url=str(article.get("url") or ""),
                created_at=parse_feed_datetime(str(article.get("created_at") or article.get("updated_at") or "")),
                source_score=None,
                comment_count=None,
                raw={"symbols": symbols_raw, "provider": article.get("source"), "updated_at": article.get("updated_at")},
            )
        )
        if len(items) >= max_items:
            return items
    return items


def fetch_yahoo_trending_symbols(config: dict[str, Any]) -> list[str]:
    yahoo = config.get("yahoo_trending", {})
    if not yahoo.get("enabled", False):
        return []
    region = str(yahoo.get("region", "US")).upper()
    max_symbols = int(yahoo.get("max_symbols", 30))
    url = f"https://query1.finance.yahoo.com/v1/finance/trending/{quote(region)}"
    payload = safe_request_json(url)
    quotes = []
    try:
        quotes = payload["finance"]["result"][0]["quotes"]
    except (TypeError, KeyError, IndexError):
        return []

    symbols: list[str] = []
    excluded_suffixes = tuple(str(item).upper() for item in yahoo.get("excluded_suffixes", ["=F", "-USD"]))
    for quote_item in quotes:
        symbol = str(quote_item.get("symbol") or "").upper().strip()
        if not symbol or symbol in symbols:
            continue
        if any(symbol.endswith(suffix) for suffix in excluded_suffixes):
            continue
        if not re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,9}", symbol):
            continue
        symbols.append(symbol)
        if len(symbols) >= max_symbols:
            break
    return symbols


def is_stocktwits_supported_symbol(symbol: str, stocktwits_config: dict[str, Any]) -> bool:
    symbol = symbol.upper().strip()
    if not symbol:
        return False
    excluded_suffixes = tuple(
        str(item).upper()
        for item in stocktwits_config.get(
            "excluded_suffixes",
            [
                ".PA", ".TO", ".V", ".L", ".DE", ".F", ".AS", ".BR",
                ".MI", ".SW", ".HK", ".SS", ".SZ", ".T", ".AX",
            ],
        )
    )
    if any(symbol.endswith(suffix) for suffix in excluded_suffixes):
        return False
    # Stocktwits rejects most exchange-suffixed Yahoo symbols such as XFAB.PA.
    return bool(re.fullmatch(r"[A-Z][A-Z0-9]{0,9}(?:\.[A-Z])?", symbol))


def collect_stocktwits(config: dict[str, Any], max_items: int) -> list[DiscussionItem]:
    stocktwits = config.get("stocktwits", {})
    if not stocktwits.get("enabled", False):
        return []
    items: list[DiscussionItem] = []
    limit = int(stocktwits.get("limit_per_symbol", 30))
    symbols = list(config.get("watchlist", []))
    if stocktwits.get("use_yahoo_trending_symbols", True):
        for symbol in fetch_yahoo_trending_symbols(config):
            if symbol and symbol not in symbols:
                symbols.append(symbol)
    if stocktwits.get("use_trending_symbols", True):
        trending_payload = safe_request_json("https://api.stocktwits.com/api/2/trending/symbols.json")
        max_trending = int(stocktwits.get("max_trending_symbols", 30))
        for item in (trending_payload or {}).get("symbols", [])[:max_trending]:
            symbol = str(item.get("symbol") or "").upper()
            if symbol and symbol not in symbols:
                symbols.append(symbol)
    supported_symbols: list[str] = []
    for symbol in symbols:
        normalized = str(symbol).upper().strip()
        if not is_stocktwits_supported_symbol(normalized, stocktwits):
            continue
        if normalized not in supported_symbols:
            supported_symbols.append(normalized)
    for symbol in supported_symbols:
        url = f"https://api.stocktwits.com/api/2/streams/symbol/{quote(symbol)}.json?limit={limit}"
        payload = safe_request_json(url)
        time.sleep(0.5)
        if not payload:
            continue
        for message in payload.get("messages", []):
            created_at = None
            if message.get("created_at"):
                try:
                    created_at = datetime.fromisoformat(message["created_at"].replace("Z", "+00:00"))
                except ValueError:
                    created_at = None
            user = message.get("user") or {}
            items.append(
                DiscussionItem(
                    source="stocktwits",
                    source_item_id=str(message.get("id") or ""),
                    author=user.get("username"),
                    title="",
                    body=message.get("body") or "",
                    url=f"https://stocktwits.com/symbol/{symbol}",
                    created_at=created_at,
                    source_score=None,
                    comment_count=None,
                    raw={"symbol_stream": symbol},
                )
            )
            if len(items) >= max_items:
                return items
    return items


def collect_offline_sample() -> list[DiscussionItem]:
    now = utcnow()
    samples = [
        ("sample_1", "NVDA breakout demand is accelerating after new AI contracts", "Strong revenue growth and upside guidance discussion."),
        ("sample_2", "$MSFT Azure growth looks strong but valuation risk remains", "Bullish cloud momentum, bearish on multiple."),
        ("sample_3", "$PLTR short squeeze rumor 100x moon", "High risk language around pump and squeeze."),
        ("sample_4", "AMD upgrade and data center demand", "Analysts raised target, bullish momentum."),
    ]
    return [
        DiscussionItem(
            source="offline_sample",
            source_item_id=item_id,
            author="sample",
            title=title,
            body=body,
            url=f"offline://{item_id}",
            created_at=now,
            source_score=10.0,
            comment_count=5,
            raw={},
        )
        for item_id, title, body in samples
    ]


def extract_tickers(text: str, config: dict[str, Any]) -> set[str]:
    discovery = config.get("ticker_discovery", {})
    min_len = int(discovery.get("min_ticker_length", 2))
    max_len = int(discovery.get("max_ticker_length", 5))
    watchlist = {ticker.upper() for ticker in config.get("watchlist", [])}
    use_watchlist_filter = bool(discovery.get("use_watchlist_filter", False))
    cashtags = {
        match.upper()
        for match in re.findall(rf"\$([A-Za-z]{{{min_len},{max_len}}})\b", text)
    }
    exchange_tickers = {
        match.upper()
        for match in re.findall(
            rf"\b(?:NASDAQ|NYSE|NYSEAMERICAN|NYSEARCA|AMEX|OTC|OTCQB|OTCQX|TSX|TSXV|CSE|ASX)\s*:\s*([A-Za-z][A-Za-z0-9.\-]{{0,{max_len - 1}}})\b",
            text,
            flags=re.IGNORECASE,
        )
        if min_len <= len(match) <= max_len
    }
    uppercase = {
        match.upper()
        for match in re.findall(rf"\b[A-Z]{{{min_len},{max_len}}}\b", text)
    }
    if use_watchlist_filter and watchlist:
        candidates = (cashtags | exchange_tickers | uppercase) & watchlist
    elif discovery.get("prefer_cashtags", True):
        candidates = cashtags | exchange_tickers
    else:
        candidates = cashtags | exchange_tickers | uppercase
    return {
        ticker
        for ticker in candidates
        if ticker not in COMMON_FALSE_TICKERS and not ticker.endswith("USD")
    }


def score_text(text: str, risk_keywords: list[str], scoring_config: dict[str, Any] | None = None) -> tuple[str, float, float]:
    scoring_config = scoring_config or {}
    lower_text = text.lower()
    words = re.findall(r"[a-zA-Z][a-zA-Z\-]+", text.lower())
    counts = Counter(words)
    configured_positive = {
        str(word).lower()
        for word in scoring_config.get("positive_keywords", [])
        if str(word).strip()
    }
    positive_words = POSITIVE_WORDS | {
        word for word in configured_positive if " " not in word
    }
    positive = float(sum(counts[word] for word in positive_words))
    negative = sum(counts[word] for word in NEGATIVE_WORDS)
    catalyst_risk = 0.0
    for item in scoring_config.get("catalyst_keywords", []):
        if isinstance(item, str):
            term = item.lower().strip()
            sentiment_weight = 0.5
            risk_weight = 0.0
        else:
            term = str(item.get("term", "")).lower().strip()
            sentiment_weight = float(item.get("sentiment_weight", 0.5) or 0.0)
            risk_weight = float(item.get("risk_weight", 0.0) or 0.0)
        if not term:
            continue
        if re.search(rf"(?<![a-z0-9]){re.escape(term)}(?![a-z0-9])", lower_text):
            positive += sentiment_weight
            catalyst_risk += risk_weight
    for phrase in configured_positive:
        if " " in phrase and re.search(rf"(?<![a-z0-9]){re.escape(phrase)}(?![a-z0-9])", lower_text):
            positive += 0.75
    total = positive + negative
    sentiment_score = 0.0 if total == 0 else (positive - negative) / total
    if sentiment_score > 0.2:
        label = "positive"
    elif sentiment_score < -0.2:
        label = "negative"
    else:
        label = "neutral"
    risk_score = catalyst_risk
    for keyword in risk_keywords:
        if keyword.lower() in lower_text:
            risk_score += 1.0
    return label, round(sentiment_score, 4), round(risk_score, 4)


def build_mentions(items: list[DiscussionItem], config: dict[str, Any]) -> list[TickerMention]:
    risk_keywords = list(config.get("risk", {}).get("small_cap_keywords", [])) + list(config.get("risk", {}).get("high_risk_keywords", []))
    scoring_config = config.get("scoring", {})
    discovery = config.get("ticker_discovery", {})
    min_len = int(discovery.get("min_ticker_length", 2))
    max_len = int(discovery.get("max_ticker_length", 5))
    mentions: list[TickerMention] = []
    for item in items:
        text = f"{item.title}\n{item.body}"
        tickers = extract_tickers(text, config)
        stream_symbol = str(item.raw.get("symbol_stream") or "").upper()
        if item.source == "stocktwits" and stream_symbol and stream_symbol not in COMMON_FALSE_TICKERS:
            tickers.add(stream_symbol)
        raw_symbols = item.raw.get("symbols")
        if isinstance(raw_symbols, list):
            for symbol in raw_symbols:
                ticker = str(symbol).upper().strip()
                if (
                    min_len <= len(ticker) <= max_len
                    and re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,9}", ticker)
                    and ticker not in COMMON_FALSE_TICKERS
                    and not ticker.endswith("USD")
                ):
                    tickers.add(ticker)
        if not tickers:
            continue
        label, sentiment_score, risk_score = score_text(text, risk_keywords, scoring_config)
        for ticker in sorted(tickers):
            mentions.append(TickerMention(ticker, item, label, sentiment_score, risk_score))
    return mentions


def stocktwits_symbol_url(ticker: str, raw: dict[str, Any]) -> str:
    stream_symbol = str(raw.get("symbol_stream") or "").upper()
    ticker = ticker.upper()
    if stream_symbol == ticker:
        symbol = stream_symbol
    elif stream_symbol.endswith(".X") and stream_symbol.removesuffix(".X") == ticker:
        symbol = stream_symbol
    else:
        symbol = ticker
    return f"https://stocktwits.com/symbol/{symbol}"


def init_db(dsn: str) -> None:
    sql = DEFAULT_SCHEMA.read_text(encoding="utf-8")
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)


def insert_mentions(dsn: str, mentions: list[TickerMention]) -> None:
    if not mentions:
        return
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO discussion_posts (
                    source, source_item_id, ticker, author, title, body, url, created_at,
                    source_score, comment_count, sentiment_label, sentiment_score, risk_score, raw
                ) VALUES (
                    %(source)s, %(source_item_id)s, %(ticker)s, %(author)s, %(title)s, %(body)s, %(url)s, %(created_at)s,
                    %(source_score)s, %(comment_count)s, %(sentiment_label)s, %(sentiment_score)s, %(risk_score)s, %(raw)s
                )
                ON CONFLICT (source, source_item_id, ticker) DO UPDATE SET
                    source_score = EXCLUDED.source_score,
                    comment_count = EXCLUDED.comment_count,
                    sentiment_label = EXCLUDED.sentiment_label,
                    sentiment_score = EXCLUDED.sentiment_score,
                    risk_score = EXCLUDED.risk_score,
                    raw = EXCLUDED.raw;
                """,
                [
                    {
                        "source": mention.item.source,
                        "source_item_id": mention.item.source_item_id,
                        "ticker": mention.ticker,
                        "author": mention.item.author,
                        "title": mention.item.title[:500],
                        "body": mention.item.body[:5000],
                        "url": stocktwits_symbol_url(mention.ticker, mention.item.raw)
                        if mention.item.source == "stocktwits"
                        else mention.item.url,
                        "created_at": mention.item.created_at,
                        "source_score": mention.item.source_score,
                        "comment_count": mention.item.comment_count,
                        "sentiment_label": mention.sentiment_label,
                        "sentiment_score": mention.sentiment_score,
                        "risk_score": mention.risk_score,
                        "raw": json.dumps(mention.item.raw),
                    }
                    for mention in mentions
                ],
            )


def fetch_baseline_counts(dsn: str, tickers: list[str], lookback_days: int) -> dict[str, float]:
    if not tickers:
        return {}
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT ticker, count(*)::double precision / GREATEST(%s::double precision, 1.0) AS avg_daily_mentions
                FROM discussion_posts
                WHERE ticker = ANY(%s)
                  AND inserted_at >= now() - (%s::text || ' days')::interval
                GROUP BY ticker;
                """,
                (lookback_days, tickers, lookback_days),
            )
            return {ticker: float(avg) for ticker, avg in cur.fetchall()}


def summarize_ticker(ticker: str, ticker_mentions: list[TickerMention]) -> tuple[str, list[str]]:
    top = sorted(
        ticker_mentions,
        key=lambda mention: ((mention.item.source_score or 0) + (mention.item.comment_count or 0)),
        reverse=True,
    )[:3]
    positive = sum(1 for mention in ticker_mentions if mention.sentiment_label == "positive")
    negative = sum(1 for mention in ticker_mentions if mention.sentiment_label == "negative")
    themes = []
    for mention in top:
        title = mention.item.title or mention.item.body[:120]
        themes.append(title.replace("\n", " ")[:160])
    summary = (
        f"{ticker}: {len(ticker_mentions)} mentions; "
        f"{positive} positives, {negative} negatives. "
        f"Themes: " + " | ".join(themes)
    )
    urls = [mention.item.url for mention in top if mention.item.url]
    return summary, urls


def score_mentions(mentions: list[TickerMention], config: dict[str, Any], dsn: str | None, dry_run: bool) -> list[dict[str, Any]]:
    grouped: dict[str, list[TickerMention]] = defaultdict(list)
    for mention in mentions:
        grouped[mention.ticker].append(mention)
    tickers = sorted(grouped)
    scoring_config = config.get("scoring", {})
    lookback_days = int(scoring_config.get("baseline_lookback_days", 7))
    baselines = {} if dry_run or not dsn else fetch_baseline_counts(dsn, tickers, lookback_days)
    rows: list[dict[str, Any]] = []
    for ticker, ticker_mentions in grouped.items():
        mention_count = len(ticker_mentions)
        positive = sum(1 for mention in ticker_mentions if mention.sentiment_label == "positive")
        negative = sum(1 for mention in ticker_mentions if mention.sentiment_label == "negative")
        neutral = mention_count - positive - negative
        sentiment_score = sum(mention.sentiment_score for mention in ticker_mentions) / mention_count
        risk_score = sum(mention.risk_score for mention in ticker_mentions)
        baseline = baselines.get(ticker, 0.0)
        growth_score = mention_count if baseline <= 0 else mention_count / max(baseline, 1.0)
        # High-risk pump language increases the alert priority, but it is shown
        # separately so the user treats it as a research/risk flag, not as alpha.
        alert_score = mention_count + (sentiment_score * 1.5) + math.log1p(max(growth_score, 0.0)) + (risk_score * 0.8)
        summary, urls = summarize_ticker(ticker, ticker_mentions)
        rows.append(
            {
                "ticker": ticker,
                "mentions": mention_count,
                "positive_mentions": positive,
                "negative_mentions": negative,
                "neutral_mentions": neutral,
                "sentiment_score": round(sentiment_score, 4),
                "growth_score": round(growth_score, 4),
                "risk_score": round(risk_score, 4),
                "alert_score": round(alert_score, 4),
                "summary": summary,
                "top_urls": urls,
            }
        )
    rows.sort(key=lambda row: row["alert_score"], reverse=True)
    return rows


def insert_scores_and_alerts(dsn: str, rows: list[dict[str, Any]], config: dict[str, Any]) -> None:
    if not rows:
        return
    min_mentions = int(config.get("scoring", {}).get("min_mentions_for_alert", 3))
    threshold = float(config.get("scoring", {}).get("alert_score_threshold", 5.0))
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO discussion_ticker_scores (
                    ticker, mentions, positive_mentions, negative_mentions, neutral_mentions,
                    sentiment_score, growth_score, risk_score, alert_score, summary, top_urls
                ) VALUES (
                    %(ticker)s, %(mentions)s, %(positive_mentions)s, %(negative_mentions)s, %(neutral_mentions)s,
                    %(sentiment_score)s, %(growth_score)s, %(risk_score)s, %(alert_score)s, %(summary)s, %(top_urls)s
                );
                """,
                [{**row, "top_urls": json.dumps(row["top_urls"])} for row in rows],
            )
            alerts = [
                row
                for row in rows
                if row["mentions"] >= min_mentions and row["alert_score"] >= threshold
            ]
            cur.executemany(
                """
                INSERT INTO discussion_alerts (ticker, alert_score, summary, raw)
                VALUES (%(ticker)s, %(alert_score)s, %(summary)s, %(raw)s);
                """,
                [{**row, "raw": json.dumps(row)} for row in alerts],
            )


def insert_price_snapshots(dsn: str, snapshots: list[dict[str, Any]]) -> None:
    if not snapshots:
        return
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO discussion_price_snapshots (
                    ticker, last_price, previous_price, change_24h_pct,
                    volume_12h, avg_volume_12h, volume_12h_ratio, volume_12h_rel,
                    market_cap, market_cap_source, price_source, raw
                ) VALUES (
                    %(ticker)s, %(last_price)s, %(previous_price)s, %(change_24h_pct)s,
                    %(volume_12h)s, %(avg_volume_12h)s, %(volume_12h_ratio)s, %(volume_12h_rel)s,
                    %(market_cap)s, %(market_cap_source)s, %(price_source)s, %(raw)s
                );
                """,
                [{**snapshot, "raw": json.dumps(snapshot.get("raw", {}))} for snapshot in snapshots],
            )


def fill_missing_market_caps(dsn: str, snapshots: list[dict[str, Any]]) -> list[dict[str, Any]]:
    tickers = sorted({snapshot["ticker"] for snapshot in snapshots if snapshot.get("ticker") and snapshot.get("market_cap") is None})
    if not tickers:
        return snapshots

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (ticker) ticker, market_cap, market_cap_source
                FROM discussion_price_snapshots
                WHERE ticker = ANY(%s)
                  AND market_cap IS NOT NULL
                ORDER BY ticker, snapshot_ts DESC;
                """,
                (tickers,),
            )
            latest_market_caps = {ticker: (market_cap, source) for ticker, market_cap, source in cur.fetchall()}

    for snapshot in snapshots:
        if snapshot.get("market_cap") is not None:
            continue
        market_cap_row = latest_market_caps.get(snapshot.get("ticker"))
        if not market_cap_row:
            continue
        snapshot["market_cap"] = market_cap_row[0]
        snapshot["market_cap_source"] = market_cap_row[1] or "previous_price_snapshot"
        raw = snapshot.setdefault("raw", {})
        raw["market_cap_reused_from_previous_snapshot"] = True
    return snapshots


def postgres_table_exists(conn: psycopg.Connection, table_name: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL;", (table_name,))
        return bool(cur.fetchone()[0])


def update_growth_signal_metrics(dsn: str, tickers: list[str], lookback_hours: int = 36) -> int:
    tickers = sorted({ticker for ticker in tickers if ticker})
    if not tickers:
        return 0

    with psycopg.connect(dsn, autocommit=True) as conn:
        learned_exists = postgres_table_exists(conn, "discussion_learned_ticker_scores_v01")
        learned_join = (
            """
            LEFT JOIN LATERAL (
                SELECT learned_net_score
                FROM discussion_learned_ticker_scores_v01
                WHERE ticker = base.ticker
                  AND score_ts <= base.run_ts
                ORDER BY score_ts DESC
                LIMIT 1
            ) learned ON true
            """
            if learned_exists
            else ""
        )
        learned_score_expr = "COALESCE(learned.learned_net_score, 0)" if learned_exists else "0.0"
        query = f"""
        WITH base AS (
          SELECT
            s.id,
            s.run_ts,
            s.ticker,
            s.mentions,
            s.positive_mentions,
            s.sentiment_score,
            s.growth_score,
            s.risk_score
          FROM discussion_ticker_scores s
          WHERE s.ticker = ANY(%(tickers)s)
            AND s.run_ts >= now() - (%(lookback_hours)s::text || ' hours')::interval
        ), enriched AS (
          SELECT
            base.id,
            base.run_ts,
            base.ticker,
            COALESCE(price_snapshot.change_24h_pct, (((price_now.close / NULLIF(price_24h.close, 0)) - 1.0) * 100.0)) AS price_24h_pct,
            CASE
              WHEN price_1h.last_price > 0
              THEN ((COALESCE(price_snapshot.last_price, price_now.close) / price_1h.last_price) - 1.0) * 100.0
              ELSE NULL
            END AS recent_1h_pct,
            CASE
              WHEN high_6h.high_price > 0
              THEN ((COALESCE(price_snapshot.last_price, price_now.close) / high_6h.high_price) - 1.0) * 100.0
              ELSE NULL
            END AS drawdown_from_6h_high_pct,
            COALESCE(price_snapshot.volume_12h_rel, price_snapshot.volume_12h_ratio) AS volume_12h_rel,
            base.mentions,
            CASE WHEN base.mentions > 0 THEN base.positive_mentions::double precision / base.mentions ELSE 0 END AS positive_ratio,
            base.growth_score,
            base.sentiment_score,
            {learned_score_expr} AS learned_net_score,
            base.risk_score
          FROM base
          LEFT JOIN LATERAL (
            SELECT snapshot_ts, last_price, change_24h_pct, volume_12h_rel, volume_12h_ratio
            FROM discussion_price_snapshots
            WHERE ticker = base.ticker
              AND snapshot_ts <= base.run_ts + interval '5 minutes'
              AND snapshot_ts >= base.run_ts - interval '30 minutes'
            ORDER BY snapshot_ts DESC
            LIMIT 1
          ) price_snapshot ON true
          LEFT JOIN LATERAL (
            SELECT snapshot_ts, last_price
            FROM discussion_price_snapshots
            WHERE ticker = base.ticker
              AND last_price IS NOT NULL
              AND snapshot_ts <= COALESCE(price_snapshot.snapshot_ts, base.run_ts) - interval '1 hour'
            ORDER BY snapshot_ts DESC
            LIMIT 1
          ) price_1h ON true
          LEFT JOIN LATERAL (
            SELECT max(last_price) AS high_price
            FROM discussion_price_snapshots
            WHERE ticker = base.ticker
              AND last_price IS NOT NULL
              AND snapshot_ts >= COALESCE(price_snapshot.snapshot_ts, base.run_ts) - interval '6 hours'
              AND snapshot_ts <= COALESCE(price_snapshot.snapshot_ts, base.run_ts)
          ) high_6h ON true
          LEFT JOIN LATERAL (
            SELECT ts, close
            FROM market_bars
            WHERE symbol = base.ticker
              AND timeframe = '1min'
              AND ts <= base.run_ts
            ORDER BY ts DESC
            LIMIT 1
          ) price_now ON true
          LEFT JOIN LATERAL (
            SELECT ts, close
            FROM market_bars
            WHERE symbol = base.ticker
              AND timeframe = '1min'
              AND ts <= price_now.ts - interval '24 hours'
            ORDER BY ts DESC
            LIMIT 1
          ) price_24h ON true
          {learned_join}
        ), scored AS (
          SELECT
            id,
            run_ts,
            ticker,
            ROUND((
              CASE WHEN price_24h_pct >= 8 AND recent_1h_pct IS NOT NULL AND recent_1h_pct <= 0.5 THEN 8 ELSE 0 END
              + CASE WHEN price_24h_pct >= 8 AND recent_1h_pct IS NOT NULL AND recent_1h_pct <= 0 THEN 6 ELSE 0 END
              + CASE WHEN price_24h_pct >= 8 AND COALESCE(drawdown_from_6h_high_pct, 0) <= -2 THEN 6 ELSE 0 END
              + CASE WHEN price_24h_pct >= 15 AND recent_1h_pct IS NOT NULL AND recent_1h_pct <= 0.5 THEN 4 ELSE 0 END
            )::numeric, 2) AS plateau_score,
            price_24h_pct,
            volume_12h_rel,
            mentions,
            positive_ratio,
            growth_score,
            sentiment_score,
            learned_net_score,
            risk_score
          FROM enriched
        ), series AS (
          SELECT
            id,
            run_ts,
            ticker,
            ROUND((
              LEAST(GREATEST(COALESCE(price_24h_pct, 0), 0), 25) * 1.20
              + LEAST(LN(1 + GREATEST(COALESCE(mentions, 0), 0)) * 8.0, 35)
              + LEAST(GREATEST(COALESCE(volume_12h_rel, 0), 0) * 4.0, 20)
              + LEAST(GREATEST(COALESCE(growth_score, 0), 0) * 4.0, 20)
              + GREATEST(COALESCE(sentiment_score, 0), 0) * 12.0
              + GREATEST(COALESCE(learned_net_score, 0), 0) * 0.35
              + positive_ratio * 10.0
              - LEAST(GREATEST(COALESCE(risk_score, 0), 0) * 2.5, 20)
              - LEAST(GREATEST(COALESCE(plateau_score, 0), 0) * 1.8, 35)
            )::numeric, 2)::double precision AS growth_signal_score
          FROM scored
        ), lagged AS (
          SELECT
            id,
            growth_signal_score,
            growth_signal_score - LAG(growth_signal_score) OVER (PARTITION BY ticker ORDER BY run_ts, id) AS score_delta,
            EXTRACT(EPOCH FROM (
              run_ts - LAG(run_ts) OVER (PARTITION BY ticker ORDER BY run_ts, id)
            )) / 60.0 AS minutes_since_prev
          FROM series
        )
        UPDATE discussion_ticker_scores dst
        SET
          growth_signal_score = lagged.growth_signal_score,
          growth_signal_score_delta = ROUND(lagged.score_delta::numeric, 4)::double precision,
          growth_signal_score_minutes_since_prev = ROUND(lagged.minutes_since_prev::numeric, 4)::double precision,
          growth_signal_score_slope_per_min = ROUND((lagged.score_delta / NULLIF(lagged.minutes_since_prev, 0))::numeric, 6)::double precision
        FROM lagged
        WHERE dst.id = lagged.id;
        """
        with conn.cursor() as cur:
            cur.execute(query, {"tickers": tickers, "lookback_hours": lookback_hours})
            return cur.rowcount


def refresh_price_snapshots(
    dsn: str,
    rows: list[dict[str, Any]],
    config: dict[str, Any],
    max_tickers: int = 30,
) -> None:
    tickers = [row["ticker"] for row in rows[:max_tickers] if row.get("ticker")]
    snapshots: list[dict[str, Any]] = []
    volume_config = config.get("volume", {})
    market_cap_config = config.get("market_cap", {})
    volume_config = {
        **volume_config,
        "market_cap_enabled": market_cap_config.get("enabled", True),
        "market_cap_excluded_tickers": market_cap_config.get("excluded_tickers", list(DEFAULT_MARKET_CAP_EXCLUDED_TICKERS)),
    }
    for ticker in tickers:
        snapshot = fetch_yahoo_price_snapshot(ticker, volume_config)
        time.sleep(0.2)
        if snapshot:
            snapshots.append(snapshot)
    snapshots = fill_missing_market_caps(dsn, snapshots)
    insert_price_snapshots(dsn, snapshots)
    print(f"[PRICE] snapshots={len(snapshots)}")


def write_alert_csv(rows: list[dict[str, Any]], config: dict[str, Any]) -> None:
    alert_config = config.get("alerts", {})
    if not alert_config.get("write_csv", False) or not rows:
        return
    path = Path(alert_config.get("csv_path", "Reports/sentiment_scanner_alerts.csv"))
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "ticker", "mentions", "positive_mentions", "negative_mentions", "neutral_mentions",
        "sentiment_score", "growth_score", "risk_score", "alert_score", "summary",
    ]
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field) for field in fields})


def collect_items(config: dict[str, Any], args: argparse.Namespace) -> list[DiscussionItem]:
    if args.offline_sample:
        return collect_offline_sample()
    items: list[DiscussionItem] = []
    items.extend(collect_telegram(config, args.max_items, args.dry_run))
    if len(items) < args.max_items:
        items.extend(collect_discord(config, args.max_items - len(items)))
    if len(items) < args.max_items:
        items.extend(collect_reddit(config, args.max_items - len(items)))
    if len(items) < args.max_items:
        rss_config = config.get("reddit_rss", {})
        remaining = args.max_items - len(items)
        rss_budget = min(remaining, int(rss_config.get("max_items_total", 40)))
        if config.get("stocktwits", {}).get("enabled", False):
            rss_budget = min(rss_budget, max(1, remaining // 2))
        items.extend(collect_reddit_rss(config, rss_budget))
    if len(items) < args.max_items:
        rss_config = config.get("generic_rss", {})
        remaining = args.max_items - len(items)
        rss_budget = min(remaining, int(rss_config.get("max_items_total", 80)))
        items.extend(collect_generic_rss(config, rss_budget))
    if len(items) < args.max_items:
        gdelt_config = config.get("gdelt", {})
        remaining = args.max_items - len(items)
        gdelt_budget = min(remaining, int(gdelt_config.get("max_items_total", 40)))
        items.extend(collect_gdelt(config, gdelt_budget))
    if len(items) < args.max_items:
        alpaca_config = config.get("alpaca_news", {})
        remaining = args.max_items - len(items)
        alpaca_budget = min(remaining, int(alpaca_config.get("max_items_total", 50)))
        items.extend(collect_alpaca_news(config, alpaca_budget))
    if len(items) < args.max_items:
        items.extend(collect_stocktwits(config, args.max_items - len(items)))
    return items[: args.max_items]


def print_rows(rows: list[dict[str, Any]], config: dict[str, Any], alert_only: bool) -> None:
    min_mentions = int(config.get("scoring", {}).get("min_mentions_for_alert", 3))
    threshold = float(config.get("scoring", {}).get("alert_score_threshold", 5.0))
    for row in rows:
        is_alert = row["mentions"] >= min_mentions and row["alert_score"] >= threshold
        if alert_only and not is_alert:
            continue
        prefix = "ALERT" if is_alert else "WATCH"
        print(safe_console(
            f"[{prefix}] {row['ticker']} mentions={row['mentions']} "
            f"sentiment={row['sentiment_score']} growth={row['growth_score']} "
            f"risk={row['risk_score']} score={row['alert_score']}"
        ))
        print(safe_console(f"  {row['summary']}"))
        for url in row["top_urls"][:3]:
            print(safe_console(f"  - {url}"))


def main() -> None:
    load_default_env_files()
    args = parse_args()
    config = load_config(args.config)
    if args.init_db and not args.dry_run:
        init_db(args.dsn)
        print("[DB] schema ready")

    items = collect_items(config, args)
    mentions = build_mentions(items, config)
    if not args.dry_run:
        init_db(args.dsn)
        insert_mentions(args.dsn, mentions)

    rows = score_mentions(mentions, config, None if args.dry_run else args.dsn, args.dry_run)
    if not args.dry_run:
        insert_scores_and_alerts(args.dsn, rows, config)
        if not args.skip_price_refresh:
            refresh_price_snapshots(args.dsn, rows, config)
        updated_growth_rows = update_growth_signal_metrics(args.dsn, [row["ticker"] for row in rows])
        print(f"[GROWTH] score_slope_rows_updated={updated_growth_rows}")
    write_alert_csv(rows, config)
    print_rows(rows, config, args.alert_only)
    print(f"[DONE] items={len(items)} mentions={len(mentions)} tickers={len(rows)} dry_run={args.dry_run}")


if __name__ == "__main__":
    main()


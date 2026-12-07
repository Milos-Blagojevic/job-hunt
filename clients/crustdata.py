"""Crustdata: company, people, job-posting and LinkedIn-post data for `hunt.py discover --early-stage`.

https://docs.crustdata.com (API version 2025-11-01). The only place that talks to Crustdata: it adds the key and the
version header, retries what failed in passing, waits out the rate limits and keeps the credit tally. Optional
(`CRUSTDATA_API_KEY`).

Crustdata bills credits per result, and says what each request cost in its X-Credits-Used header. A search that finds
nothing is free, and so are a job search that asks for counts only (limit 0 with aggregations), the autocompletes and
the account endpoints. The self-serve tiers allow 5, 15 or 30 searches a minute per endpoint, set by lifetime spend;
a 429 says how many seconds to wait in X-RateLimit-Reset (or Retry-After).
"""

import logging
import os
import random
import threading
import time
from decimal import Decimal, InvalidOperation

import requests

logger = logging.getLogger("crustdata")

API_URL = "https://api.crustdata.com"
API_VERSION = "2025-11-01"
TIMEOUT = (15, 60)  # (connect, read): an `in` filter over thousands of ids takes a few seconds
MAX_ATTEMPTS = 4  # tries per request on a transient failure (1 initial + 3 retries)
BACKOFF_BASE_SECONDS = 1.0  # delay before retry n is ~BASE * 2**(n-1), jittered, capped
BACKOFF_MAX_SECONDS = 30.0
RATE_LIMIT_WAITS = 8  # 429s waited out per request: at 5 a minute, a run of checks meets the limit every 5th one
RATE_LIMIT_MAX_SECONDS = 65.0  # the longest single wait a 429 can ask for (the window is a minute)
RETRYABLE_STATUS = frozenset({408, 500, 502, 503, 504})  # 429 is a rate limit: waited out, not retried as a failure
TRANSIENT_ERRORS = (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError)

_usage_lock = threading.Lock()
_usage = {"requests": 0, "credits": Decimal(0)}
_not_before = {}  # path -> monotonic time before which the next request would only meet a 429


class CrustdataError(RuntimeError):
    """A request Crustdata refused or did not answer; `status` is its HTTP status, None without an answer."""

    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class OutOfCredits(CrustdataError):
    """402: the account (or the key's monthly cap) has no credits left. Nothing more can be bought by retrying."""


def configured():
    return bool(os.environ.get("CRUSTDATA_API_KEY"))


def _seconds(value):
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return 0.0


def _credits(response):
    try:
        return Decimal(response.headers.get("X-Credits-Used") or 0)
    except InvalidOperation:
        return Decimal(0)


def _message(response):
    """Crustdata's own message ({"error": {"message"}}, or {"message"} on the account endpoints), else the body."""
    try:
        data = response.json()
    except ValueError:
        return response.text[:300]
    if isinstance(data, dict):
        error = data.get("error")
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])[:300]
        if data.get("message"):
            return str(data["message"])[:300]
    return response.text[:300]


def _wait_turn(path):
    with _usage_lock:
        wait = _not_before.get(path, 0) - time.monotonic()
    if wait > 0:
        logger.info("waiting %.0fs for Crustdata's rate limit on %s", wait, path)
        time.sleep(wait)


def _note_limit(path, response):
    """After the last request a window allows, the next one waits for the window to roll over instead of being
    refused: X-RateLimit-Remaining 0 and X-RateLimit-Reset in seconds."""
    if response.headers.get("X-RateLimit-Remaining") == "0":
        wait = min(RATE_LIMIT_MAX_SECONDS, _seconds(response.headers.get("X-RateLimit-Reset")))
        with _usage_lock:
            _not_before[path] = time.monotonic() + wait


def request(method, path, body=None):
    """Crustdata's JSON answer to `method` `path` (with `body` as JSON). Retries transient failures, waits out 429s;
    raises OutOfCredits on 402 and CrustdataError on any other refusal or failure. Every answered request is
    tallied with what its X-Credits-Used header says it cost (a refusal costs 0)."""
    api_key = os.environ.get("CRUSTDATA_API_KEY")
    if not api_key:
        raise CrustdataError("CRUSTDATA_API_KEY is not set")
    headers = {"Authorization": f"Bearer {api_key}", "x-api-version": API_VERSION}
    attempt, waits = 0, 0
    while True:
        _wait_turn(path)
        attempt += 1
        try:
            response = requests.request(method, API_URL + path, json=body, headers=headers, timeout=TIMEOUT)
        except requests.RequestException as exc:  # a dropped connection is transient; a malformed request is not
            if attempt >= MAX_ATTEMPTS or not isinstance(exc, TRANSIENT_ERRORS):
                raise CrustdataError(f"Crustdata {path} failed: {type(exc).__name__}: {exc}") from exc
            problem = f"{type(exc).__name__}: {exc}"
        else:
            spent = _credits(response)
            with _usage_lock:
                _usage["requests"] += 1
                _usage["credits"] += spent
            _note_limit(path, response)
            if response.ok:
                try:
                    return response.json()
                except ValueError as exc:
                    raise CrustdataError(f"Crustdata {path} returned no JSON", response.status_code) from exc
            if response.status_code == 429 and waits < RATE_LIMIT_WAITS:
                waits += 1
                attempt -= 1  # waiting for the window is not a failed try
                wait = _seconds(response.headers.get("Retry-After") or response.headers.get("X-RateLimit-Reset"))
                wait = min(RATE_LIMIT_MAX_SECONDS, max(wait, 1.0) + random.uniform(0, 1))
                logger.info("Crustdata rate limit on %s; waiting %.0fs", path, wait)
                time.sleep(wait)
                continue
            problem = f"HTTP {response.status_code}: {_message(response)}"
            if response.status_code == 402:
                raise OutOfCredits(f"Crustdata {path}: {problem}", 402)
            if response.status_code not in RETRYABLE_STATUS or attempt >= MAX_ATTEMPTS:
                raise CrustdataError(f"Crustdata {path} failed ({problem})", response.status_code)
        delay = min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * 2 ** (attempt - 1)) * random.uniform(0.5, 1.0)
        logger.warning("Crustdata %s failed (attempt %d/%d): %s; retrying in %.1fs", path, attempt, MAX_ATTEMPTS,
                       problem, delay)
        time.sleep(delay)


def search(dataset, body):
    """POST /<dataset>/search: dataset is "company", "person", "job" or "social_post"."""
    return request("POST", f"/{dataset}/search", body)


def identify(domains):
    """{normalised input domain: {"id", "name", "domain"}} for the domains Crustdata knows (0.2 credits each match),
    25 a request (the endpoint's maximum)."""
    found = {}
    domains = list(dict.fromkeys(domains))
    for start in range(0, len(domains), 25):
        answer = request("POST", "/company/identify", {"domains": domains[start:start + 25]})
        for entry in answer if isinstance(answer, list) else ():
            if not isinstance(entry, dict) or entry.get("match_type") != "domain" or not entry.get("matches"):
                continue
            company = (entry["matches"][0] or {}).get("company_data") or {}
            info = company.get("basic_info") or {}
            if isinstance(company.get("crustdata_company_id"), int):
                found[entry.get("matched_on")] = {"id": company["crustdata_company_id"], "name": info.get("name") or "",
                                                  "domain": info.get("primary_domain") or ""}
    return found


def balance():
    """The account's credits left (free to ask), or None when Crustdata does not say."""
    try:
        credits = request("GET", "/account/credits").get("account", {}).get("credits")
    except (CrustdataError, AttributeError):
        return None
    return float(credits) if isinstance(credits, (int, float)) and not isinstance(credits, bool) else None


def spent():
    """Credits the answered requests of this process cost."""
    with _usage_lock:
        return float(_usage["credits"])


def usage_summary():
    with _usage_lock:
        return {"requests": _usage["requests"], "credits": round(float(_usage["credits"]), 2)}


def reset():
    """Clears the tally and the rate-limit waits (tests, or a new run in the same process)."""
    with _usage_lock:
        _usage.update(requests=0, credits=Decimal(0))
        _not_before.clear()


def summary_line():
    summary = usage_summary()
    return f"Crustdata: {summary['requests']} requests, {summary['credits']:.2f} credits"

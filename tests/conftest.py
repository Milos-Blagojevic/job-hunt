import threading
from types import SimpleNamespace

import pytest
import requests
import responses

from clients import crustdata, exa_client, jev, posthog_client
from crustdata_mock import CrustdataMock
from exa_mock import ExaMock
from jev_mock import JevMock
from pipeline import research, scoring
from posthog_mock import PostHogMock


@pytest.fixture(autouse=True)
def http():
    """Intercepts every HTTP request made through `requests` (Exa SDK, Ashby, posting checks, Telegram, TypeSafe,
    Crustdata, PostHog).

    Nothing reaches the network. A request with no registered mock fails the test, even when the code
    under test swallows the resulting ConnectionError.
    """
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock
        unmocked = [
            call.request.url
            for call in mock.calls
            if isinstance(call.response, requests.ConnectionError)
            and "Connection refused by Responses" in str(call.response)
        ]
        assert not unmocked, f"unmocked HTTP request(s): {unmocked}"


@pytest.fixture(autouse=True)
def _isolate(monkeypatch, http):
    """Fake Exa key, no other credentials (a local .env must not leak in), no retry sleeps, fresh caches, PostHog
    off. `http` is asked for so that it is still intercepting when this fixture ends."""
    monkeypatch.setenv("EXA_API_KEY", "test-exa-key")
    for var in ("ANTHROPIC_API_KEY", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "SCORING_MODEL", "DASHBOARD_URL",
                "RAILWAY_PUBLIC_DOMAIN", "OUTLOOK_CLIENT_ID", "OUTLOOK_TENANT", "GMAIL_CLIENT_ID", "GMAIL_CLIENT_SECRET",
                "TYPESAFE_API_KEY", "JEV_MODEL", "CHAT_BOT", "LOGFIRE_TOKEN", "POSTHOG_PROJECT_TOKEN", "POSTHOG_HOST",
                "POSTHOG_SUPPORT_WIDGET", "CRUSTDATA_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(exa_client, "BACKOFF_BASE_SECONDS", 0)
    monkeypatch.setattr(exa_client, "AGENT_POLL_SECONDS", 0)
    monkeypatch.setattr(exa_client, "_stop", threading.Event())
    monkeypatch.setattr(jev, "BACKOFF_BASE_SECONDS", 0)
    monkeypatch.setattr(crustdata, "BACKOFF_BASE_SECONDS", 0)
    monkeypatch.setattr(crustdata, "RATE_LIMIT_MAX_SECONDS", 0)
    exa_client.reset_costs()
    jev.reset()
    crustdata.reset()
    research._board.cache_clear()
    yield
    posthog_client.shutdown()  # a test that turned PostHog on: what it queued is sent here, into the mock


@pytest.fixture
def exa(http):
    return ExaMock(http)


@pytest.fixture
def jev_api(http, monkeypatch):
    """Sets TYPESAFE_API_KEY and answers Jev requests: jev_api.on(lambda state, key, question: ...)."""
    return JevMock(http, monkeypatch)


@pytest.fixture
def crustdata_api(http, monkeypatch):
    """Sets CRUSTDATA_API_KEY and answers Crustdata: crustdata_api.on("/job/search", handler) (crustdata_mock.py)."""
    return CrustdataMock(http, monkeypatch)


@pytest.fixture
def posthog_api(http, monkeypatch):
    """Turns PostHog on and collects what is sent to it: posthog_api.events(), posthog_api.records()."""
    return PostHogMock(http, monkeypatch)


@pytest.fixture
def profile():
    """Profile as returned by hunt.load_profile (defaults filled in)."""
    return {
        "search": {
            "roles": ["analytics engineer", "growth engineer"],
            "seniority": ["senior", "lead"],
            "work_mode": "Prefer fully remote roles.",
            "exclude_domains": [],
        },
        "candidate": {
            "location": "Belgrade, Serbia",
            "experience": "8 years of analytics engineering (dbt, Snowflake).",
            "notes": "",
            "gaps": "",
            "weak_spots": "",
        },
    }


class FakeClaude:
    """Stands in for anthropic.Anthropic: messages.parse returns a fresh instance of the requested output_format
    (scoring.Fit, coaching.Prep, ...) built from `fields`."""

    def __init__(self, fields):
        self.fields = fields
        self.calls = []
        self.messages = self

    def parse(self, **kwargs):
        self.calls.append(kwargs)
        parsed = None if self.fields is None else kwargs["output_format"](**self.fields)
        usage = SimpleNamespace(input_tokens=1200, output_tokens=300)
        return SimpleNamespace(parsed_output=parsed, stop_reason="end_turn", usage=usage)


@pytest.fixture
def fake_claude():
    """The FakeClaude class, for output models other than Fit: fake_claude(fields) or fake_claude(None)."""
    return FakeClaude


@pytest.fixture
def claude():
    """claude(**overrides) -> FakeClaude returning a Fit with sensible defaults; claude(None) -> unparsable."""

    def make(fit_fields=..., **overrides):
        if fit_fields is None:
            return FakeClaude(None)
        defaults = {
            "score": 80,
            "verdict": "apply",
            "best_role_title": "",
            "best_role_url": "",
            "reasons": ["Strong dbt match."],
            "concerns": [],
            "location_assessment": "Remote in Europe: fits.",
            "next_step": "Apply.",
            "gap_note": "",
            "proof_ideas": [],
            "scope_note": "",
        }
        return FakeClaude({**defaults, **overrides})

    return make

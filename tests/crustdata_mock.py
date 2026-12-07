"""Crustdata's API in its wire format (as it answered on 2026-12-07), for tests: registered on the `responses` mock.

Each endpoint answers through a handler: a payload (served for every request), a list of replies (one per request),
or a callable taking the decoded body. A reply is a payload, or (status, payload) / (status, payload, headers).
Answered requests carry X-Credits-Used as Crustdata prices them (PRICES, per result returned).
"""

import json
from urllib.parse import urlparse

import responses

from clients import crustdata

PATHS = {
    "/company/search": "POST", "/person/search": "POST", "/job/search": "POST", "/social_post/search": "POST",
    "/company/identify": "POST", "/account/credits": "GET",
}
PRICES = {"/company/search": ("companies", 0.83), "/person/search": ("profiles", 0.13),
          "/job/search": ("job_listings", 0.03), "/social_post/search": ("posts", 0.5)}
EMPTY = {
    "/company/search": {"companies": [], "next_cursor": None, "total_count": 0},
    "/person/search": {"profiles": [], "next_cursor": None, "total_count": 0},
    "/job/search": {"job_listings": [], "next_cursor": None, "total_count": 0},
    "/social_post/search": {"posts": [], "next_cursor": None, "total_count": 0},
    "/company/identify": [],
    "/account/credits": {"account": {"credits": 200.0, "recurring_credits": 0}},
}


def error(status, message="mocked Crustdata error", kind="invalid_request"):
    return status, {"error": {"type": kind, "message": message, "metadata": []}}


def company(company_id, name, domain, *, headcount=30, round_type="seed", raised_on="2026-09-01", raised=4_000_000,
            amount=None, founded=2022, country="DEU", growth=12.0):
    """A /company/search record with the fields early_stage asks for."""
    return {"crustdata_company_id": company_id,
            "basic_info": {"name": name, "primary_domain": domain, "year_founded": founded},
            "headcount": {"total": headcount, "growth_percent": {"1m": 1.0, "3m": 3.0, "6m": growth, "12m": 20.0}},
            "funding": {"total_investment_usd": raised, "last_fundraise_date": raised_on,
                        "last_round_type": round_type, "last_round_amount_usd": amount},
            "locations": {"country": country}}


def job(company_id, name, domain, title, *, job_id=None, url=None, posted="2026-11-20T10:00:00", headcount=30,
        round_type="seed", raised_on="2026-09-01T00:00:00", country="Germany"):
    """A /job/search listing with the fields early_stage asks for."""
    return {"crustdata_job_id": job_id or company_id * 1000 + len(title),
            "job_details": {"title": title, "url": url or f"https://www.linkedin.com/jobs/view/{company_id}{len(title)}"},
            "company": {"basic_info": {"crustdata_company_id": company_id, "name": name, "primary_domain": domain},
                        "locations": {"country": country}, "headcount": {"total": headcount},
                        "funding": {"total_investment_usd": None, "last_fundraise_date": raised_on,
                                    "last_round_type": round_type}},
            "metadata": {"date_added": posted}}


def post(url, text, *, actor_type="person", entity_id=1, name="Jane Doe", title="Co-founder & CEO",
         posted="2026-11-17T16:49:55Z"):
    """A /social_post/search post; a person's actor carries their title and their company's name only."""
    actor = {"actor_type": actor_type, "crustdata_entity_id": entity_id, "name": name}
    if actor_type == "person":
        actor.update(title=title, company_name="Somewhere")
    return {"share_url": url, "text": text, "post_type": "original", "date_posted": posted, "actor": actor}


def people(total):
    """A /person/search count reply: `total` people, one returned (limit 1)."""
    return {"profiles": [{"crustdata_person_id": 900}] if total else [], "next_cursor": None, "total_count": total}


def employment(person_id, company_id, name, website):
    """A /person/search profile with the person's current employment."""
    return {"crustdata_person_id": person_id, "experience": {"employment_details": {"current": [
        {"name": "Side gig", "crustdata_company_id": 1, "company_website": "https://side.example", "is_default": False},
        {"name": name, "crustdata_company_id": company_id, "company_website": website, "is_default": True}]}}}


def identified(domain, company_id, name):
    """One /company/identify entry that matched `domain`."""
    return {"matched_on": domain, "match_type": "domain", "matches": [{"confidence_score": 1.0, "company_data": {
        "crustdata_company_id": company_id,
        "basic_info": {"crustdata_company_id": company_id, "name": name, "primary_domain": domain}}}]}


def counts(*buckets):
    """A /job/search aggregation-only reply: (company id, postings) buckets."""
    return {"job_listings": [], "next_cursor": None, "total_count": sum(n for _, n in buckets),
            "aggregations": [{"type": "group_by", "field": "company.basic_info.company_id",
                              "buckets": [{"key": cid, "count": n, "metadata": {}} for cid, n in buckets]}]}


class CrustdataMock:
    """Sets CRUSTDATA_API_KEY and answers Crustdata's endpoints; `requests` holds (path, body) of each request."""

    def __init__(self, http, monkeypatch):
        monkeypatch.setenv("CRUSTDATA_API_KEY", "test-crustdata-key")
        self.handlers = {}
        self.requests = []
        self.headers = []
        for path, method in PATHS.items():
            http.add_callback(getattr(responses, method), crustdata.API_URL + path, callback=self._reply,
                              content_type="application/json")

    def on(self, path, handler):
        self.handlers[path] = list(handler) if isinstance(handler, list) else handler
        return self

    def bodies(self, path):
        return [body for p, body in self.requests if p == path]

    def _reply(self, request):
        path = urlparse(request.url).path
        body = json.loads(request.body) if request.body else None
        self.requests.append((path, body))
        self.headers.append(dict(request.headers))
        handler = self.handlers.get(path, EMPTY[path])
        if isinstance(handler, list):
            if not handler:
                raise AssertionError(f"unexpected extra request to {path}")
            reply = handler.pop(0)
        else:
            reply = handler(body) if callable(handler) else handler
        status, payload, headers = 200, reply, {}
        if isinstance(reply, tuple):
            status, payload, *rest = reply
            headers = dict(rest[0]) if rest else {}
        if status < 400:
            key, price = PRICES.get(path, (None, 0.0))
            if path == "/company/identify":
                spent = 0.2 * len(payload)
            elif body and body.get("limit") == 0:
                spent = 0.0  # counts only
            else:
                spent = price * len(payload.get(key) or []) if key else 0.0
            headers.setdefault("X-Credits-Used", f"{spent:.2f}")
        return status, headers, json.dumps(payload)

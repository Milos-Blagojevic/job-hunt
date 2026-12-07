import pytest
import requests

from clients import crustdata
from crustdata_mock import error, identified


def test_requests_carry_the_key_and_version_and_tally_what_each_answer_cost(crustdata_api):
    crustdata_api.on("/job/search", {"job_listings": [{}, {}], "next_cursor": None, "total_count": 2})

    answer = crustdata.search("job", {"limit": 2})

    assert answer["total_count"] == 2
    headers = crustdata_api.headers[0]
    assert headers["Authorization"] == "Bearer test-crustdata-key"
    assert headers["x-api-version"] == crustdata.API_VERSION
    assert crustdata.usage_summary() == {"requests": 1, "credits": 0.06}
    assert crustdata.summary_line() == "Crustdata: 1 requests, 0.06 credits"


def test_rate_limits_are_waited_out_without_using_up_the_retries(crustdata_api):
    limited = (429, {"error": {"type": "rate_limit_error", "message": "Rate limit exceeded", "metadata": []}},
               {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "12"})
    crustdata_api.on("/person/search", [limited] * (crustdata.MAX_ATTEMPTS + 1) + [{"profiles": [], "total_count": 0}])

    assert crustdata.search("person", {"limit": 1})["total_count"] == 0
    assert len(crustdata_api.bodies("/person/search")) == crustdata.MAX_ATTEMPTS + 2


def test_a_rate_limit_that_never_lifts_fails_the_request(crustdata_api):
    crustdata_api.on("/person/search", lambda body: (429, {"error": {"message": "Rate limit exceeded"}}))

    with pytest.raises(crustdata.CrustdataError, match="Rate limit exceeded") as failure:
        crustdata.search("person", {"limit": 1})
    assert failure.value.status == 429
    assert len(crustdata_api.bodies("/person/search")) == crustdata.RATE_LIMIT_WAITS + 1


def test_server_errors_are_retried_and_refusals_are_not(crustdata_api):
    crustdata_api.on("/company/search", [error(503, "Realtime data is temporarily unavailable"),
                                         {"companies": [], "total_count": 0}])
    assert crustdata.search("company", {"limit": 1})["companies"] == []

    crustdata_api.on("/company/search", [error(400, "Unsupported filter field: 'x'")])
    with pytest.raises(crustdata.CrustdataError, match="Unsupported filter field") as failure:
        crustdata.search("company", {"limit": 1})
    assert failure.value.status == 400
    assert len(crustdata_api.bodies("/company/search")) == 3


def test_an_account_out_of_credits_stops_at_once(crustdata_api):
    crustdata_api.on("/social_post/search", [error(402, "Insufficient credits.", "insufficient_credits")])

    with pytest.raises(crustdata.OutOfCredits, match="Insufficient credits"):
        crustdata.search("social_post", {"limit": 5})


def test_dropped_connections_are_retried(crustdata_api, http):
    calls = []

    def flaky(body):
        calls.append(body)
        if len(calls) == 1:
            raise requests.ConnectionError("connection reset")
        return {"companies": [], "total_count": 0}

    crustdata_api.on("/company/search", flaky)

    assert crustdata.search("company", {"limit": 1})["total_count"] == 0
    assert len(calls) == 2


def test_identify_asks_25_domains_at_a_time_and_keeps_the_domain_matches(crustdata_api):
    domains = [f"c{i}.com" for i in range(30)]
    crustdata_api.on("/company/identify", lambda body: [identified(d, 100 + int(d[1:-4]), d.upper())
                                                        for d in body["domains"] if d != "c3.com"])

    found = crustdata.identify(domains + ["c0.com"])

    assert [len(b["domains"]) for b in crustdata_api.bodies("/company/identify")] == [25, 5]
    assert len(found) == 29 and "c3.com" not in found
    assert found["c7.com"] == {"id": 107, "name": "C7.COM", "domain": "c7.com"}


def test_without_a_key_nothing_is_sent(http):
    with pytest.raises(crustdata.CrustdataError, match="CRUSTDATA_API_KEY is not set"):
        crustdata.search("job", {})
    assert crustdata.balance() is None
    assert len(http.calls) == 0

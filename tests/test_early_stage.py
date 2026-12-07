import json
from datetime import date, timedelta

import pytest

from clients import crustdata
from crustdata_mock import company, counts, employment, error, identified, job, people, post
from exa_mock import structured_response
from pipeline import early_stage


def ago(days):
    return (date.today() - timedelta(days=days)).isoformat()


TEAMS = {11: 0, 12: 6, 13: 0, 21: 1, 22: 0, 31: 2, 41: 0}  # people in data roles now


def conditions(item):
    """The filter conditions of a request (its `filters`), groups opened, in order."""
    if "conditions" in item:
        return [c for sub in item["conditions"] for c in conditions(sub)]
    return [item]


def values(body, field, kind=None):
    return [c["value"] for c in conditions(body["filters"])
            if c["field"] == field and (kind is None or c["type"] == kind)]


def counted(world):
    """The companies whose people in data roles were counted, in order."""
    return [values(b, "experience.employment_details.current.company_id")[0] for b in world.requests("/person/search")
            if values(b, "basic_profile.normalized_title.department")]


class World:
    """Crustdata and Exa as seen by one early-stage discover:
    11 Ledgerly: a founding data engineer posting, no one in data -> kept
    12 Bigdata: a data analyst posting, 6 people in data -> rejected
    13 Hireall: a data engineer posting, 300 postings in the window -> a recruiter, rejected
    21 Pagely: its page posted on LinkedIn; within the limits once checked, 1 person in data -> kept
    22 Bigcorp: its CEO posted on LinkedIn; outside the limits -> rejected
    31 TinyCo: an X post found by Exa, identified by its domain; 2 people in data -> kept
    41 Freshfund: raised a Series A a month ago; no one in data -> kept"""

    def __init__(self, crustdata_api, exa):
        self.api = crustdata_api
        self.exa = exa
        crustdata_api.on("/job/search", self.jobs)
        crustdata_api.on("/social_post/search", {"posts": [
            post("https://www.linkedin.com/posts/pagely-1", "Big news: we're hiring our first data engineer to "
                 "build our data stack. Join us!", actor_type="company", entity_id=21, name="Pagely",
                 posted=f"{ago(20)}T10:00:00Z"),
            post("https://www.linkedin.com/posts/ceo-2", "We are hiring a founding data engineer. DM me.",
                 entity_id=501, name="Pat Boss", title="CEO at Bigcorp", posted=f"{ago(25)}T08:00:00Z"),
        ], "next_cursor": None, "total_count": 2})
        crustdata_api.on("/person/search", self.people)
        crustdata_api.on("/company/search", self.companies)
        crustdata_api.on("/company/identify", lambda body: [identified(d, 31, "TinyCo") for d in body["domains"]
                                                            if d == "tinyco.ai"])
        exa.on_search(structured_response({"companies": [
            {"name": "TinyCo", "domain": "https://www.TinyCo.ai/", "url": "https://x.com/tinyco/status/1",
             "said": "TinyCo's founder is hiring a first data engineer", "date": ago(10)},
            {"name": "LinkedIn", "domain": "linkedin.com", "url": "https://linkedin.com/x", "said": "x", "date": ""},
        ]}))

    def jobs(self, body):
        if body["limit"] == 0:
            ids = values(body, "company.basic_info.company_id", "in")[0]
            return counts(*[(cid, n) for cid, n in ((11, 3), (12, 5), (13, 300), (21, 2)) if cid in ids])
        if values(body, "job_details.title"):
            return {"job_listings": [
                job(11, "Ledgerly", "ledgerly.io", "Founding Data Engineer", posted=f"{ago(5)}T09:00:00",
                    raised_on=f"{ago(90)}T00:00:00"),
                job(12, "Bigdata", "bigdata.co", "Data Analyst", headcount=120, posted=f"{ago(17)}T09:00:00",
                    raised_on=f"{ago(90)}T00:00:00"),
                job(13, "Hireall", "hireall.com", "Data Engineer", headcount=20, posted=f"{ago(17)}T09:00:00",
                    raised_on=None, round_type=""),
            ], "next_cursor": None, "total_count": 3}
        return {"job_listings": [], "next_cursor": None, "total_count": 0}

    def people(self, body):
        if values(body, "crustdata_person_id"):
            return {"profiles": [employment(501, 22, "Bigcorp", "https://www.bigcorp.com/")], "total_count": 1}
        return people(TEAMS[values(body, "experience.employment_details.current.company_id")[0]])

    def companies(self, body):
        ids = values(body, "crustdata_company_id", "in")
        if ids:
            records = {21: company(21, "Pagely", "pagely.dev", headcount=40, round_type="series_a", raised_on=ago(90),
                                   growth=3.0),
                       31: company(31, "TinyCo", "tinyco.ai", headcount=8, round_type="pre_seed", raised_on=ago(800),
                                   growth=0.0)}
            return {"companies": [records[i] for i in ids[0] if i in records], "total_count": None}
        return {"companies": [company(41, "Freshfund", "freshfund.com", round_type="series_a", raised_on=ago(30),
                                      amount=8_000_000, growth=12.0)], "total_count": 1}

    def requests(self, path):
        return self.api.bodies(path)


@pytest.fixture
def world(crustdata_api, exa):
    return World(crustdata_api, exa)


def run(profile, state, *, limit=10, skip=(), config=None):
    return early_stage.discover(profile, config or early_stage.Config(), state, limit=limit, skip_domains=skip)


def empty():
    return {"posts": {}, "companies": {}}


def test_discover_keeps_the_companies_with_no_data_team_or_a_small_one_from_every_signal(world, profile):
    state = empty()

    leads = run(profile, state)

    assert [lead.domain for lead in leads] == ["ledgerly.io", "pagely.dev", "freshfund.com", "tinyco.ai"]
    ledgerly, pagely, freshfund, tinyco = leads
    assert ledgerly.why.startswith("Seed (")
    assert "30 people, no one in data roles" in ledgerly.why and "Posting: Founding Data Engineer" in ledgerly.why
    assert "Series A" in pagely.why and "1 person in a data role" in pagely.why
    assert "LinkedIn post by Pagely: “" in pagely.why and "hiring our first data engineer" in pagely.why
    assert "Raised Series A $8.0M" in freshfund.why
    assert "2 people in data roles" in tinyco.why and "x.com: TinyCo's founder is hiring" in tinyco.why
    companies = state["companies"]
    assert {cid: e["reason"] for cid, e in companies.items() if e["status"] == "rejected"} == {
        "12": "6 people in data roles",
        "13": "lists 300 job postings in 60 days: a recruiter or job marketplace",
        "22": "outside the size, round, industry or country limits (or unknown to Crustdata)",
    }
    assert companies["21"]["signals"][0]["url"] == "https://www.linkedin.com/posts/pagely-1"
    assert set(state["posts"]) == {"https://www.linkedin.com/posts/pagely-1", "https://www.linkedin.com/posts/ceo-2"}

    postings_query = world.requests("/job/search")[0]
    assert values(postings_query, "company.headcount.total") == [5, 250]
    late = values(postings_query, "company.funding.last_round_type", "not_in")[0]
    assert "series_c" in late and "seed" not in late and "series_unknown" not in late
    assert "Staffing and Recruiting" in values(postings_query, "company.basic_info.industries", "not_in")[0]
    assert {"growth engineer", "head of data"} <= set(values(postings_query, "job_details.title"))
    posts_query = world.requests("/social_post/search")[0]
    assert "founding data engineer" in values(posts_query, "text") and "hiring" in values(posts_query, "text")
    assert "founding data" not in values(posts_query, "text")  # too loose: a founding Data Science Camp
    assert values(posts_query, "actor.actor_type") == ["company"]
    web = world.exa.requests()[0]
    assert "news.ycombinator.com" in web["includeDomains"] and "startPublishedDate" in web
    assert sorted(counted(world)) == [11, 12, 21, 31, 41]  # neither the recruiter nor the company outside the limits


def test_a_second_run_buys_no_post_and_no_check_twice(world, profile):
    state = empty()
    first = run(profile, state, limit=2)
    # Checks take turns by kind of signal: Pagely's LinkedIn post and TinyCo's web post come before the postings.
    assert [lead.domain for lead in first] == ["pagely.dev", "tinyco.ai"]
    assert {state["companies"][cid]["status"] for cid in ("11", "12", "41")} == {"pending"}  # beyond the limit
    world.api.requests.clear()

    second = run(profile, json.loads(json.dumps(state)), limit=5, skip=["https://www.pagely.dev", "tinyco.ai"])

    assert [lead.domain for lead in second] == ["ledgerly.io", "freshfund.com"]
    posts_query = world.requests("/social_post/search")[0]
    assert set(values(posts_query, "share_url", "not_in")[0]) == {"https://www.linkedin.com/posts/pagely-1",
                                                                 "https://www.linkedin.com/posts/ceo-2"}
    assert {21, 22, 31} <= set(values(world.requests("/job/search")[0], "company.basic_info.company_id",
                                      "not_in")[0])
    assert sorted(counted(world)) == [11, 12, 41]  # the ones left pending, and none of the first run's


def test_a_kept_company_not_written_yet_is_listed_without_paying_again(world, profile):
    state = empty()
    run(profile, state, limit=4)
    world.api.requests.clear()

    again = run(profile, state, limit=4)

    assert [lead.domain for lead in again] == ["ledgerly.io", "pagely.dev", "freshfund.com", "tinyco.ai"]
    assert world.api.requests == []


def test_the_credit_budget_stops_the_checks_and_keeps_the_companies_for_the_next_run(world, profile):
    state = empty()

    leads = run(profile, state, config=early_stage.Config(max_credits=1.0))

    assert leads == []
    assert crustdata.spent() >= 1.0
    assert world.requests("/company/search") == []  # funding and every check came after the budget was spent
    # Each request asks for no more than what is left pays for: 33 postings at 0.03, then one post with its author.
    assert [b["limit"] for b in world.requests("/job/search")][:1] == [33]
    assert world.requests("/social_post/search")[0]["limit"] == 1
    assert {e["status"] for e in state["companies"].values()} == {"pending"}

def test_a_failed_check_leaves_its_companies_for_the_next_run_and_keeps_the_others(world, profile):
    """The limits check and the postings count failing (after their retries) cost the run neither its other checks
    nor what it found: the companies that needed the limits check wait, pending, for the next run."""
    world.api.on("/company/search", lambda body: error(500, "internal server error", "internal_error")
                 if values(body, "crustdata_company_id", "in") else world.companies(body))
    world.api.on("/job/search", lambda body: error(500, "internal server error", "internal_error")
                 if body["limit"] == 0 else world.jobs(body))
    state = empty()

    leads = run(profile, state)

    assert [lead.domain for lead in leads] == ["ledgerly.io", "hireall.com", "freshfund.com"]  # no recruiter check
    assert {cid: state["companies"][cid]["status"] for cid in ("21", "22", "31")} == {
        "21": "pending", "22": "pending", "31": "pending"}
    assert sorted(counted(world)) == [11, 12, 13, 41]



def test_running_out_of_credits_keeps_what_was_checked(world, profile):
    checks = []

    def count(body):
        if values(body, "crustdata_person_id"):
            return world.people(body)
        checks.append(body)
        return world.people(body) if len(checks) == 1 else error(402, "Insufficient credits.", "insufficient_credits")

    world.api.on("/person/search", count)
    state = empty()

    leads = run(profile, state)

    assert [lead.domain for lead in leads] == ["pagely.dev"]  # the first one checked: its LinkedIn post's turn
    assert [e["status"] for e in state["companies"].values()].count("kept") == 1
    assert len(checks) == 2


def test_one_failing_search_does_not_lose_the_others(world, profile, monkeypatch):
    world.api.on("/social_post/search", error(500, "internal server error", "internal_error"))
    monkeypatch.delenv("EXA_API_KEY")  # no web search
    state = empty()

    leads = run(profile, state)

    assert [lead.domain for lead in leads] == ["ledgerly.io", "freshfund.com"]
    assert state["posts"] == {}  # a failed search bought nothing to remember


def test_every_search_failing_is_an_error(crustdata_api, profile, monkeypatch):
    monkeypatch.delenv("EXA_API_KEY")
    for path in ("/job/search", "/social_post/search", "/company/search"):
        crustdata_api.on(path, error(401, "Invalid API key in request.", "unauthorized"))

    with pytest.raises(RuntimeError, match="All early-stage searches failed"):
        run(profile, empty())


def test_config_defaults_and_validation():
    config = early_stage.load_config({})
    assert config.headcount == (5, 250) and config.max_data_team == 3
    assert "series_c" in config.late_rounds() and "seed" not in config.late_rounds()
    assert "series_unknown" not in config.late_rounds()  # says nothing about the stage
    wider = early_stage.load_config({"early_stage": {"rounds": ["seed", "series_c"], "countries": ["Germany"]}})
    assert "series_c" not in wider.late_rounds() and wider.countries == ("Germany",)
    for table, message in (({"headcount": [300, 5]}, "headcount"), ({"rounds": ["seed", "series_z"]}, "series_z"),
                           ({"countries": "Germany"}, "list of names"), ({"max_posts": 500}, "max_posts"),
                           ({"budget": 5}, "unknown keys: budget"), ({"max_credits": 0}, "max_credits")):
        with pytest.raises(ValueError, match=message):
            early_stage.load_config({"early_stage": table})


def test_a_state_file_in_another_shape_is_refused(tmp_path):
    assert early_stage.load_state(tmp_path / "none.json") == {"posts": {}, "companies": {}}
    odd = tmp_path / "odd.json"
    odd.write_text(json.dumps({"companies": {"1": {"status": "maybe", "signals": [], "facts": {}}}}))
    with pytest.raises(ValueError, match="not what `discover --early-stage` writes"):
        early_stage.load_state(odd)
    state = {"posts": {"https://p": ago(1)}, "companies": {}}
    early_stage.save_state(tmp_path / "s.json", state)
    assert early_stage.load_state(tmp_path / "s.json") == state


def test_signals_keep_only_web_links_and_one_line_titles(crustdata_api, profile, monkeypatch):
    monkeypatch.delenv("EXA_API_KEY")
    crustdata_api.on("/job/search", lambda body: {"total_count": 1, "job_listings": [
        job(11, "Ledgerly", "ledgerly.io", "Data\nEngineer   (m/f)", url="javascript:alert(1)")]
        if body["limit"] and values(body, "job_details.title") else []})
    crustdata_api.on("/person/search", people(0))
    state = empty()

    run(profile, state, limit=1)

    (signal,) = state["companies"]["11"]["signals"]
    assert signal["title"] == "Posting: Data Engineer (m/f)" and signal["url"] == ""


def test_a_posting_both_searches_find_is_one_signal_the_one_that_says_more(crustdata_api, profile, monkeypatch):
    monkeypatch.delenv("EXA_API_KEY")
    crustdata_api.on("/job/search", lambda body: {"total_count": 1, "job_listings": [
        job(11, "Ledgerly", "ledgerly.io", "Data Analyst", url="https://www.linkedin.com/jobs/view/7")]
        if body["limit"] else []})  # the title search and the description search alike
    crustdata_api.on("/person/search", people(0))
    state = empty()

    (lead,) = run(profile, state, limit=1)

    (signal,) = state["companies"]["11"]["signals"]
    assert (signal["title"], signal["strong"]) == ("Posting: Data Analyst (its description speaks of a first data hire)",
                                                   True)
    assert lead.why.count("Posting:") == 1

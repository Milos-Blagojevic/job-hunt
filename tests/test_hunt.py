import argparse
import csv
import json
import time
from datetime import datetime
from pathlib import Path

import pytest

import boards_mock
import crustdata_mock
import hunt
from clients import jev
from dashboard_data import INTERVIEW_TURNS, PREP, review_fields, wispr, write_interview
from exa_mock import AGENT_URL, agent_run, contents_response, error, result, structured_response
from pipeline import runs, scoring

PROFILE_TOML = """
[search]
roles = ["analytics engineer", "growth engineer"]
seniority = ["senior", "lead"]
work_mode = "Prefer fully remote roles."
exclude_domains = ["https://www.mine.com/"]

[candidate]
location = "Belgrade, Serbia"
experience = "8 years of analytics engineering (dbt, Snowflake)."
"""


@pytest.fixture
def workdir(tmp_path, monkeypatch):
    """Runs the CLI in an empty directory with profile.toml and companies.csv; out/ is created there."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "profile.toml").write_text(PROFILE_TOML)
    (tmp_path / "companies.csv").write_text("# name,domain\nAcme,acme.com\n\nBeta,beta.io\n")
    return tmp_path


def run_args(**overrides):
    return argparse.Namespace(
        **{"profile": "profile.toml", "companies": "companies.csv", "dry_run": False, "research_only": False,
           "fiber": False, **overrides}
    )


def saved_results(workdir):
    """{file name: parsed JSON} of the only saved run, the manifest included."""
    (run_dir,) = (workdir / "out").iterdir()
    return {path.name: json.loads(path.read_text()) for path in run_dir.iterdir()}


def company(name, domain, roles):
    return {
        "company": name,
        "domain": domain,
        "identity_verified": True,
        "business_summary": f"{name} sells software.",
        "signals": "unknown",
        "open_roles": roles,
    }


# discover ---------------------------------------------------------------------------------------


def discovered(*companies):
    return structured_response({"companies": [{"name": n, "domain": d, "why": f"{n} is hiring."} for n, d in companies]})


def discovery_exa(exa, *, deep):
    """Analytics query: Ramp, job board, anonymous employer, Notion (URL-form domain).
    Growth query: Ramp again (www.), Linear, the profile's excluded domain."""

    def handler(body):
        if body["type"] == "deep":
            return deep
        if "analytics engineer" in body["query"]:
            return discovered(
                ("Ramp", "ramp.com"),
                ("LinkedIn", "linkedin.com"),
                ("Confidential fintech", "stealth.io"),
                ("Notion", "https://www.Notion.so/careers"),
            )
        return discovered(("Ramp", "www.ramp.com"), ("Linear", "linear.app"), ("Mine", "mine.com"))

    exa.on_search(handler)


def discover(limit, capsys):
    args = argparse.Namespace(profile="profile.toml", focus="fintech", limit=limit, history="discovered.csv",
                              early_stage=False)
    assert hunt.cmd_discover(args) == 0
    return list(csv.reader(capsys.readouterr().out.splitlines()))


def test_discover_filters_merges_and_remembers_history(exa, workdir, capsys):
    discovery_exa(exa, deep=error(400))  # a failing query does not lose the others

    first = discover(2, capsys)
    second = discover(10, capsys)

    assert first == [["Ramp", "ramp.com", "Ramp is hiring."], ["Notion", "notion.so", "Notion is hiring."]]
    assert second == [["Linear", "linear.app", "Linear is hiring."]]
    with open(workdir / "discovered.csv", newline="") as f:
        history = list(csv.DictReader(f))
    assert [(r["domain"], r["focus"]) for r in history] == [
        ("ramp.com", "fintech"),
        ("notion.so", "fintech"),
        ("linear.app", "fintech"),
    ]
    sent = exa.requests()
    assert sorted(b["type"] for b in sent[:3]) == ["auto", "auto", "deep"]
    assert {b["numResults"] for b in sent} == {12, 20}  # min(100, limit + 10)


def test_discover_exits_when_every_query_fails(exa, workdir, capsys):
    exa.on_search(error(400))

    with pytest.raises(SystemExit, match="All discovery searches failed"):
        discover(5, capsys)
    assert not (workdir / "discovered.csv").exists()


def early_stage_world(crustdata_api, exa):
    """Crustdata finds Ledgerly through a founding data engineer posting (no one in data: kept) and Mine (the
    profile's excluded domain) through a data analyst posting; the web search finds nothing."""
    crustdata_api.on("/job/search", lambda body: {"total_count": 2, "job_listings": [
        crustdata_mock.job(11, "Ledgerly", "ledgerly.io", "Founding Data Engineer"),
        crustdata_mock.job(12, "Mine", "mine.com", "Data Analyst")]
        if body["limit"] and "job_details.title" in json.dumps(body["filters"]) else []})
    crustdata_api.on("/person/search", crustdata_mock.people(0))
    exa.on_search(structured_response({"companies": []}))


def early(capsys, **overrides):
    args = argparse.Namespace(**{"profile": "profile.toml", "focus": "", "limit": 5, "history": "discovered.csv",
                                 "early_stage": True, "state": "discover_state.json", **overrides})
    assert hunt.cmd_discover(args) == 0
    return list(csv.reader(capsys.readouterr().out.splitlines()))


def test_discover_early_stage_lists_the_kept_companies_and_keeps_what_it_paid_for(crustdata_api, exa, workdir,
                                                                                  capsys):
    early_stage_world(crustdata_api, exa)

    first = early(capsys, focus="fintech")

    assert [row[:2] for row in first] == [["Ledgerly", "ledgerly.io"]]
    assert "no one in data roles" in first[0][2] and "Posting: Founding Data Engineer" in first[0][2]
    with open(workdir / "discovered.csv", newline="") as f:
        assert [(r["domain"], r["focus"]) for r in csv.DictReader(f)] == [("ledgerly.io", "fintech")]
    companies = json.loads((workdir / "discover_state.json").read_text())["companies"]
    assert companies["11"]["status"] == "kept"
    assert companies["12"]["reason"] == "already in discovered.csv or excluded"  # [search].exclude_domains
    paid = len(crustdata_api.requests)

    assert early(capsys) == []  # Ledgerly is in discovered.csv now
    assert "/person/search" not in [path for path, _ in crustdata_api.requests[paid:]]  # nothing checked twice


def test_discover_early_stage_checks_its_key_profile_and_state_before_any_paid_call(http, workdir, monkeypatch,
                                                                                    capsys):
    with pytest.raises(SystemExit, match="CRUSTDATA_API_KEY is not set"):
        early(capsys)
    monkeypatch.setenv("CRUSTDATA_API_KEY", "test-crustdata-key")
    (workdir / "discover_state.json").write_text("[]")
    with pytest.raises(SystemExit, match="discover_state.json cannot be read"):
        early(capsys)
    (workdir / "profile.toml").write_text(PROFILE_TOML + "\n[early_stage]\nmax_posts = 9999\n")
    with pytest.raises(SystemExit, match=r"profile.toml: \[early_stage\].max_posts"):
        early(capsys)
    assert len(http.calls) == 0
    assert (workdir / "discover_state.json").read_text() == "[]"  # never overwritten with an empty state


# run --------------------------------------------------------------------------------------------


def research_exa(exa, http):
    """Acme: one live Ashby role. Beta: Exa rejects the request."""
    acme_role = {
        "title": "Senior Analytics Engineer",
        "url": "https://jobs.ashbyhq.com/acme/1111",
        "location": "Remote",
        "remote_or_relocation": "Remote (EU)",
    }
    exa.on_search(
        lambda body: structured_response(company("Acme", "acme.com", [acme_role])) if "Acme" in body["query"] else error(400)
    )
    exa.on_contents(contents_response([result(acme_role["url"], text="dbt, Snowflake, Looker.")]))
    http.get("https://api.ashbyhq.com/posting-api/job-board/acme", json={"jobs": [{"id": "1111", "title": "x"}]})
    return acme_role


def test_research_only_saves_results_and_reports_failures(exa, http, workdir, monkeypatch, capsys):
    research_exa(exa, http)
    monkeypatch.setenv("TYPESAFE_API_KEY", "test-jev-key")  # set, but research-only never screens (no mock needed)

    assert hunt.cmd_run(run_args(research_only=True)) == 1

    results = saved_results(workdir)
    assert results["acme.com.json"]["research"]["content"]["open_roles"][0]["description"] == "dbt, Snowflake, Looker."
    assert "Request failed with status code 400" in results["beta.io.json"]["error"]
    manifest = results["_run.json"]
    assert (manifest["mode"], manifest["fiber"], manifest["companies"], manifest["errors"]) == ("research_only", False, 2, 1)
    assert manifest["exa"]["requests"] == 2
    assert manifest["claude"] is None and manifest["jev"] is None
    assert "Exa: 2 requests" in capsys.readouterr().out  # Acme search + posting text; failures are not tallied


def test_run_with_fiber_takes_open_roles_from_fiber_and_records_it(exa, http, workdir, capsys):
    (workdir / "companies.csv").write_text("Acme,acme.com\n")
    role = {"title": "Data Engineer, Product", "url": "https://jobs.ashbyhq.com/acme/3333", "location": "Remote",
            "remote_or_relocation": "Remote (EU)"}  # fmt: skip
    exa.on_search(structured_response(company("Acme", "acme.com", [])))
    exa.on_agent(agent_run({"open_roles": [role]}, cost=0.205, partners={"fiber": 0.18}))
    exa.on_contents(contents_response())
    http.get("https://api.ashbyhq.com/posting-api/job-board/acme", json={"jobs": [{"id": "3333", "title": "x"}]})

    assert hunt.cmd_run(run_args(research_only=True, fiber=True)) == 0

    results = saved_results(workdir)
    assert results["acme.com.json"]["research"]["role_source"] == "fiber"
    assert results["_run.json"]["fiber"] is True  # the dashboard's estimates average Fiber runs apart from the others
    # the agent run and Fiber's charge are part of the run's Exa cost, which the dashboard's estimates average
    assert results["_run.json"]["exa"]["by_label"]["agent:low"] == {"requests": 1, "dollars": pytest.approx(0.205)}
    out = capsys.readouterr().out
    assert "Open roles also come from Fiber's jobs database" in out
    assert "roles: 1 (source: fiber)\n  - Data Engineer, Product | Remote | Remote (EU) | https://jobs.ashbyhq.com/acme/3333" in out


def earlier_run(workdir, *, verified):
    """A saved run that holds one closed posting on the Ashby board named acme, for Acme at acme.com."""
    earlier = workdir / "out" / "20261101-080000"
    earlier.mkdir(parents=True)
    (earlier / "acme.com.json").write_text(json.dumps({"name": "Acme", "domain": "acme.com", "research": {
        "content": {"identity_verified": verified, "open_roles": []},
        "dead_roles": [{"title": "Closed since", "url": "https://jobs.ashbyhq.com/Acme/0000"}]}}))


def newest_research(workdir):
    newest = max(path for path in (workdir / "out").iterdir())
    return json.loads((newest / "acme.com.json").read_text())["research"]


def test_a_later_run_reads_the_job_board_an_earlier_run_found_and_asks_fiber_nothing(exa, http, workdir, capsys):
    (workdir / "companies.csv").write_text("Acme,https://www.Acme.com/\n")
    earlier_run(workdir, verified=True)
    exa.on_search(structured_response(company("Acme", "acme.com", [])))  # the search finds no posting this time
    boards_mock.ashby(http, "acme", boards_mock.ashby_job("3333", "Senior Analytics Engineer", text="dbt, Snowflake."))

    assert hunt.cmd_run(run_args(research_only=True, fiber=True)) == 0

    research = newest_research(workdir)
    assert research["role_source"] == "board"
    assert [(r["title"], r["url"], r["description"]) for r in research["content"]["open_roles"]] == [
        ("Senior Analytics Engineer", "https://jobs.ashbyhq.com/acme/3333", "dbt, Snowflake.")]
    assert exa.requests(AGENT_URL) == [] and len(exa.requests()) == 1  # no Fiber agent run, no ATS search
    assert "roles: 1 (source: board)" in capsys.readouterr().out


def test_a_saved_run_that_did_not_verify_the_company_names_no_job_board(exa, http, workdir):
    # an unverified result is where a namesake's postings are saved, and the namesake's board carries the same name
    (workdir / "companies.csv").write_text("Acme,acme.com\n")
    earlier_run(workdir, verified=False)
    exa.on_search(structured_response(company("Acme", "acme.com", [])))

    assert hunt.cmd_run(run_args(research_only=True)) == 0

    research = newest_research(workdir)
    assert (research["role_source"], research["content"]["open_roles"]) == ("none", [])
    assert not [call.request.url for call in http.calls if "ashbyhq.com" in call.request.url]  # the board is not asked
    assert len(exa.requests()) == 2  # the main search and the ATS search, as for a company without a board


def test_ctrl_c_during_a_run_cancels_the_agent_runs_its_workers_wait_for(exa, http, workdir):
    def search(body):
        if "Beta" in body["query"]:
            return structured_response(company("Beta", "beta.io", []))
        waited_until = time.monotonic() + 10
        while not exa.requests(AGENT_URL) and time.monotonic() < waited_until:  # Beta's worker has its agent run
            time.sleep(0.001)
        return KeyboardInterrupt()  # what Ctrl-C raises in the main thread, which waits for Acme first

    exa.on_search(search)
    exa.on_agent(agent_run(status="running"))  # it would run, billed, until Exa's own limit

    with pytest.raises(KeyboardInterrupt):
        hunt.cmd_run(run_args(research_only=True, fiber=True))

    assert f"{AGENT_URL}/agent_run_1/cancel" in [call.request.url for call in http.calls]
    assert not (workdir / "out").exists()


def test_run_without_fiber_never_starts_an_agent_run_even_with_the_old_profile_key(exa, http, workdir, caplog):
    """[search].role_source used to turn Fiber on; it is now chosen per run, and a leftover key must not cost money."""
    (workdir / "profile.toml").write_text(PROFILE_TOML.replace("[search]", '[search]\nrole_source = "fiber"'))
    research_exa(exa, http)
    exa.on_agent(agent_run({"open_roles": []}))

    hunt.cmd_run(run_args(research_only=True))

    assert exa.requests(AGENT_URL) == []
    assert saved_results(workdir)["_run.json"]["fiber"] is False
    assert "[search].role_source is no longer read" in caplog.text


def test_run_scores_and_sends_digest_to_telegram(exa, http, workdir, monkeypatch, claude, capsys):
    acme_role = research_exa(exa, http)
    fake = claude(score=82, verdict="apply", best_role_title=acme_role["title"], best_role_url=acme_role["url"])
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    telegram_api = http.post("https://api.telegram.org/bottest-token/sendMessage", json={"ok": True})

    assert hunt.cmd_run(run_args()) == 1

    (sent,) = [json.loads(call.request.body) for call in telegram_api.calls]
    assert sent["chat_id"] == "42"
    assert "[82] APPLY Acme: Senior Analytics Engineer\nhttps://jobs.ashbyhq.com/acme/1111" in sent["text"]
    assert "Failed: Beta" in sent["text"]
    assert "dbt, Snowflake, Looker." in fake.calls[0]["messages"][0]["content"]  # posting text reaches the scorer
    results = saved_results(workdir)
    assert results["acme.com.json"]["usage"] == {"input_tokens": 1200, "output_tokens": 300}
    manifest = results["_run.json"]
    assert manifest["mode"] == "deliver"
    assert manifest["claude"] == {"model": scoring.DEFAULT_MODEL, "input_tokens": 1200, "output_tokens": 300}
    assert manifest["jev"] is None  # no TYPESAFE_API_KEY: no screen
    assert "Sent 1 Telegram message(s)" in capsys.readouterr().out


def test_a_role_listed_only_on_a_third_party_site_becomes_check_careers_with_the_listing_named(exa, http, workdir,
                                                                                               monkeypatch, claude, capsys):
    (workdir / "companies.csv").write_text("Acme,acme.com\n")
    listing = {"title": "Head of Data Science", "url": "https://hirify.me/jobs/1347972-head-data-science",
               "location": "Remote", "remote_or_relocation": "Remote (Europe)"}
    main = structured_response(company("Acme", "acme.com", [listing]))
    exa.on_search(lambda body: structured_response({"open_roles": []}) if "includeDomains" in body else main)
    http.get(listing["url"], status=200, body="<h1>Head of Data Science</h1><a href='/login'>Log in to apply</a>")
    # Claude takes the listing for a posting to apply to
    fake = claude(score=78, verdict="apply", best_role_title=listing["title"], best_role_url=listing["url"])
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")

    assert hunt.cmd_run(run_args(dry_run=True)) == 0

    saved = saved_results(workdir)["acme.com.json"]
    assert saved["research"]["content"]["open_roles"] == []
    assert saved["research"]["third_party_roles"] == [listing]
    assert (saved["fit"]["verdict"], saved["fit"]["best_role_url"]) == ("check_careers", "")
    out = capsys.readouterr().out
    assert "0 apply, 0 consider, 0 stretch, 1 check careers, 0 skip" in out
    assert "[78] CHECK CAREERS: Acme (acme.com)\nRole: Head of Data Science\nLocation:" in out  # no link to apply through
    assert f"Next: Apply.\nthird-party listing: Head of Data Science | {listing['url']}" in out


def test_research_only_lists_third_party_listings_under_the_roles(exa, http, workdir, capsys):
    (workdir / "companies.csv").write_text("Acme,acme.com\n")
    listing = {"title": "Head of Data Science", "url": "https://hirify.me/jobs/1347972-head-data-science",
               "location": "Remote", "remote_or_relocation": "Remote (Europe)"}
    main = structured_response(company("Acme", "acme.com", [listing]))
    exa.on_search(lambda body: structured_response({"open_roles": []}) if "includeDomains" in body else main)
    http.get(listing["url"], status=200)

    assert hunt.cmd_run(run_args(research_only=True)) == 0

    assert f"roles: 0 (source: none)\n  third-party listing: Head of Data Science | {listing['url']}" in capsys.readouterr().out


def test_run_skips_claude_for_a_company_jev_screens_out_and_records_jev_cost(exa, http, workdir, monkeypatch, claude,
                                                                            jev_api, capsys):
    research_exa(exa, http)
    jev_api.on(lambda state, key, question: [0, 0.05, 0.9, 0.05] if key == "seniority"
               else 0.03 if key == "target_role" else 0.5)
    fake = claude()
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")

    hunt.cmd_run(run_args(dry_run=True))

    assert fake.calls == []
    acme = saved_results(workdir)["acme.com.json"]
    assert (acme["fit"]["score"], acme["fit"]["verdict"]) == (0, "skip")
    assert acme["screen"]["roles"][0]["failed"] == ["not one of your target roles"]
    manifest = saved_results(workdir)["_run.json"]
    assert manifest["jev"] == {"model": jev.DEFAULT_MODEL, "requests": 1, "input_tokens": 500, "dollars": 0.000021}
    assert manifest["claude"]["input_tokens"] == 0
    assert "Acme [0]: Senior Analytics Engineer: not one of your target roles" in capsys.readouterr().out


def test_run_scores_every_role_with_claude_when_jev_fails(exa, http, workdir, monkeypatch, claude):
    research_exa(exa, http)
    monkeypatch.setenv("TYPESAFE_API_KEY", "revoked")
    http.post(jev.API_URL, status=401, json={"detail": "invalid key"})
    fake = claude()
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")

    hunt.cmd_run(run_args(dry_run=True))

    acme = saved_results(workdir)["acme.com.json"]
    assert "HTTP 401" in acme["screen"]["error"] and acme["fit"]["score"] == 80
    assert "Senior Analytics Engineer" in fake.calls[0]["messages"][0]["content"]


@pytest.mark.parametrize(
    ("args", "env", "message"),
    [
        (run_args(dry_run=True), {}, "ANTHROPIC_API_KEY is not set"),
        (run_args(), {"ANTHROPIC_API_KEY": "k"}, "TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set"),
        (run_args(research_only=True), {"EXA_API_KEY": None}, "EXA_API_KEY is not set"),
    ],
    ids=["no-anthropic-key", "no-telegram", "no-exa-key"],
)
def test_run_checks_keys_before_any_paid_call(http, workdir, monkeypatch, args, env, message):
    for key, value in env.items():
        if value is None:
            monkeypatch.delenv(key)
        else:
            monkeypatch.setenv(key, value)

    with pytest.raises(SystemExit, match=message):
        hunt.cmd_run(args)
    assert len(http.calls) == 0
    assert not Path("out").exists()


def test_discover_and_news_check_the_exa_key_before_any_paid_call(http, workdir, monkeypatch):
    monkeypatch.delenv("EXA_API_KEY")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "k")
    (workdir / "profile.toml").write_text(PROFILE_TOML + '\n[news]\ntopics = ["dbt releases"]\n')

    with pytest.raises(SystemExit, match="EXA_API_KEY is not set"):
        hunt.cmd_discover(argparse.Namespace(profile="profile.toml", focus="fintech", limit=2, history="discovered.csv",
                                             early_stage=False))
    with pytest.raises(SystemExit, match="EXA_API_KEY is not set"):
        hunt.cmd_news(argparse.Namespace(profile="profile.toml", dry_run=True, state="news_state.json", days=7))
    assert len(http.calls) == 0
    assert not Path("discovered.csv").exists()


# companies.csv ----------------------------------------------------------------------------------


def test_companies_domains_are_normalised_deduplicated_and_bom_stripped(workdir, caplog):
    (workdir / "companies.csv").write_bytes(
        "\ufeffAcme,https://www.Acme.com/\nAcme again,acme.com\nAcme www,www.acme.com\nBeta,beta.io\n".encode()
    )

    with caplog.at_level("WARNING", logger="hunt"):
        companies = hunt.load_companies("companies.csv")

    assert companies == [("Acme", "acme.com"), ("Beta", "beta.io")]
    assert [r.message for r in caplog.records] == [
        "companies.csv: duplicate domain acme.com (Acme again); keeping the first row",
        "companies.csv: duplicate domain acme.com (Acme www); keeping the first row",
    ]


@pytest.mark.parametrize("domain", ["acme.com/careers", "https://acme.com/jobs/1", "localhost"])
def test_run_rejects_a_domain_that_is_not_a_bare_domain_before_any_request(http, workdir, domain):
    (workdir / "companies.csv").write_text(f"Acme,{domain}\n")

    with pytest.raises(SystemExit, match="is not a domain"):
        hunt.cmd_run(run_args(research_only=True))
    assert len(http.calls) == 0
    assert not Path("out").exists()


# notification and send --------------------------------------------------------------------------


def scored(name, score, verdict, role="", url=""):
    fit = {
        "score": score,
        "verdict": verdict,
        "best_role_title": role,
        "best_role_url": url,
        "reasons": [],
        "concerns": ["Too junior."],
        "location_assessment": "Remote EU.",
        "next_step": "Apply.",
        "gap_note": "",
        "proof_ideas": [],
        "scope_note": "",
    }
    return {"name": name, "domain": f"{name.lower()}.com", "fit": fit}


def test_digest_lists_research_warnings_under_the_company():
    top = scored("Top", 90, "apply", "Lead AE", "https://top.com/jobs/1")
    top["research"] = {"warnings": ["ATS fallback search failed: ValueError: Request failed with status code 500"]}

    blocks = hunt.build_digest([top, scored("Low", 60, "consider")])

    assert blocks[1].endswith(
        "Next: Apply.\nwarnings: ATS fallback search failed: ValueError: Request failed with status code 500"
    )
    assert "warnings:" not in blocks[2]


def test_notification_lists_only_actionable_roles(monkeypatch):
    monkeypatch.setenv("DASHBOARD_URL", "http://127.0.0.1:9000")
    results = [
        scored("Low", 60, "consider", "Data Analyst", "https://low.com/jobs/1"),
        scored("Top", 90, "apply", "Lead AE", "https://top.com/jobs/1"),
        scored("Grow", 70, "stretch", "Growth Engineer"),
        scored("Careers", 55, "check_careers"),
        scored("Nope", 20, "skip"),
        {"name": "Broken", "domain": "broken.com", "error": "ValueError: boom"},
    ]

    blocks = hunt.build_notification(results)

    assert blocks[0].endswith("| 6 companies | 1 apply, 1 consider, 1 stretch, 1 check careers, 1 skip, 1 errors")
    assert blocks[1:] == [
        "[90] APPLY Top: Lead AE\nhttps://top.com/jobs/1",
        "[60] CONSIDER Low: Data Analyst\nhttps://low.com/jobs/1",
        "[70] STRETCH Grow: Growth Engineer",
        "Failed: Broken",
        "Dashboard: http://127.0.0.1:9000",
    ]


def test_notification_links_the_railway_dashboard_unless_dashboard_url_is_set(monkeypatch):
    results = [scored("Top", 90, "apply", "Lead AE", "https://top.com/jobs/1")]
    assert hunt.build_notification(results)[-1] == "Dashboard: http://127.0.0.1:8000"
    monkeypatch.setenv("RAILWAY_PUBLIC_DOMAIN", "hunt-production.up.railway.app")
    assert hunt.build_notification(results)[-1] == "Dashboard: https://hunt-production.up.railway.app"
    monkeypatch.setenv("DASHBOARD_URL", "https://jobs.example.com")
    assert hunt.build_notification(results)[-1] == "Dashboard: https://jobs.example.com"


def test_send_uses_latest_run_and_ignores_its_manifest(http, workdir, monkeypatch, capsys):
    old, new = workdir / "out" / "20260101-090000", workdir / "out" / "20260102-090000"
    for run_dir, result in ((old, scored("Old", 80, "apply", "Old role")), (new, scored("Top", 90, "apply", "Lead AE"))):
        run_dir.mkdir(parents=True)
        (run_dir / f"{result['domain']}.json").write_text(json.dumps(result))
        (run_dir / "_run.json").write_text(json.dumps({"mode": "dry_run", "companies": 1}))
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    telegram_api = http.post("https://api.telegram.org/bottok/sendMessage", json={"ok": True})

    assert hunt.cmd_send(argparse.Namespace(run_dir=None)) == 0

    (sent,) = [json.loads(call.request.body)["text"] for call in telegram_api.calls]
    assert sent.startswith("Job hunt digest 2026-01-02 |")  # no saved_at in this manifest: the folder name dates it
    assert "| 1 companies | 1 apply" in sent
    assert "[90] APPLY Top: Lead AE" in sent
    assert "Old" not in sent


def test_send_dates_the_header_from_the_run_not_today(http, workdir, monkeypatch):
    run_dir = workdir / "out" / "20260105-090000"
    run_dir.mkdir(parents=True)
    result = scored("Top", 90, "apply", "Lead AE")
    (run_dir / f"{result['domain']}.json").write_text(json.dumps(result))
    (run_dir / "_run.json").write_text(json.dumps({"mode": "dry_run", "companies": 1, "saved_at": "2026-01-05T09:00:12"}))
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    telegram_api = http.post("https://api.telegram.org/bottok/sendMessage", json={"ok": True})

    assert hunt.cmd_send(argparse.Namespace(run_dir=str(run_dir))) == 0

    (sent,) = [json.loads(call.request.body)["text"] for call in telegram_api.calls]
    assert sent.startswith("Job hunt digest 2026-01-05 |")


@pytest.mark.parametrize("manifest", ["{ half written", "[]"])  # interrupted while saving, or not an object at all
def test_send_dates_the_header_from_the_folder_when_the_manifest_is_corrupt(http, workdir, monkeypatch, manifest):
    run_dir = workdir / "out" / "20260106-090000"
    run_dir.mkdir(parents=True)
    result = scored("Top", 90, "apply", "Lead AE")
    (run_dir / f"{result['domain']}.json").write_text(json.dumps(result))
    (run_dir / "_run.json").write_text(manifest)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    telegram_api = http.post("https://api.telegram.org/bottok/sendMessage", json={"ok": True})

    assert hunt.cmd_send(argparse.Namespace(run_dir=None)) == 0

    (sent,) = [json.loads(call.request.body)["text"] for call in telegram_api.calls]
    assert sent.startswith("Job hunt digest 2026-01-06 |")


@pytest.mark.parametrize("manifest", [None, '{"saved_at": "yesterday"}'])  # no manifest, or a saved_at that is no date
def test_send_dates_a_hand_picked_folder_today(http, workdir, monkeypatch, manifest):
    run_dir = workdir / "picked"
    run_dir.mkdir()
    result = scored("Top", 90, "apply", "Lead AE")
    (run_dir / f"{result['domain']}.json").write_text(json.dumps(result))
    if manifest:
        (run_dir / "_run.json").write_text(manifest)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    telegram_api = http.post("https://api.telegram.org/bottok/sendMessage", json={"ok": True})

    assert hunt.cmd_send(argparse.Namespace(run_dir=str(run_dir))) == 0

    (sent,) = [json.loads(call.request.body)["text"] for call in telegram_api.calls]
    assert sent.startswith(f"Job hunt digest {datetime.now():%Y-%m-%d} |")


def test_a_second_command_exits_while_one_holds_the_lock(workdir, monkeypatch):
    monkeypatch.setattr("sys.argv", ["hunt.py", "send"])

    with runs.lock(workdir), pytest.raises(SystemExit, match="Another hunt.py command is running"):
        hunt.main()
    with pytest.raises(SystemExit, match="No saved runs"):  # lock released: the command itself runs
        hunt.main()


def test_chat_and_gmail_login_run_without_the_lock(workdir, monkeypatch):
    monkeypatch.setattr("sys.argv", ["hunt.py", "chat"])
    with runs.lock(workdir), pytest.raises(SystemExit, match="ANTHROPIC_API_KEY is not set"):  # past the lock check
        hunt.main()

    monkeypatch.setattr("sys.argv", ["hunt.py", "gmail-login"])
    with runs.lock(workdir), pytest.raises(SystemExit, match="GMAIL_CLIENT_ID / GMAIL_CLIENT_SECRET are not set"):
        hunt.main()


def test_posthog_gets_a_command_and_its_model_calls_and_nothing_they_read_or_wrote(exa, http, workdir, monkeypatch, claude,
                                                                                  jev_api, posthog_api, capsys):
    """With POSTHOG_PROJECT_TOKEN and POSTHOG_HOST set, a command says that it ran and how it ended, and each model
    call says who answered, with how many tokens and how fast. Companies, postings and the profile stay here."""
    acme_role = research_exa(exa, http)
    jev_api.on(lambda state, key, question: [0, 0.05, 0.9, 0.05] if key == "seniority" else 0.5)
    fake = claude(score=82, verdict="apply", best_role_title=acme_role["title"], best_role_url=acme_role["url"])
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.setattr("sys.argv", ["hunt.py", "run", "--dry-run"])

    with pytest.raises(SystemExit) as exit_info:
        hunt.main()

    assert exit_info.value.code == 1 and "[82] APPLY: Acme" in capsys.readouterr().out  # Beta's research failed
    started, ended = posthog_api.records()
    assert started == {"name": "hunt_command_started", "level": "INFO", "service": "hunt", "command": "run"}
    assert ended.pop("seconds") >= 0
    assert ended == {"name": "hunt_command_finished", "level": "ERROR", "service": "hunt", "command": "run", "exit_code": 1}
    events = posthog_api.events()
    assert {event["event"] for event in events} == {"$ai_generation"}
    calls = {e["properties"]["$ai_provider"]: e["properties"] for e in events}
    assert {provider: p["$ai_model"] for provider, p in calls.items()} == {
        "exa": "search-auto", "typesafe": jev.DEFAULT_MODEL, "anthropic": scoring.DEFAULT_MODEL}
    assert (calls["anthropic"]["$ai_input_tokens"], calls["anthropic"]["$ai_output_tokens"]) == (1200, 300)
    assert calls["typesafe"]["$ai_input_tokens"] == 500 and "$ai_input_tokens" not in calls["exa"]
    assert len({p["$ai_session_id"] for p in calls.values()}) == 1 and all(p["service"] == "hunt" for p in calls.values())
    told = json.dumps([events, posthog_api.records()])
    for private in ("Acme", "acme", "Beta", "Analytics Engineer", "dbt", "Snowflake", "Belgrade", "remote"):
        assert private not in told


def test_posthog_hears_an_early_stage_discover_and_nothing_it_found(crustdata_api, exa, workdir, monkeypatch,
                                                                    posthog_api, capsys):
    """Crustdata is no model: the command's records and Exa's web search are all PostHog hears."""
    early_stage_world(crustdata_api, exa)
    monkeypatch.setattr("sys.argv", ["hunt.py", "discover", "--early-stage", "fintech"])

    with pytest.raises(SystemExit) as exit_info:
        hunt.main()

    assert exit_info.value.code == 0 and "ledgerly.io" in capsys.readouterr().out
    started, ended = posthog_api.records()
    assert started == {"name": "hunt_command_started", "level": "INFO", "service": "hunt", "command": "discover"}
    assert ended.pop("seconds") >= 0
    assert ended == {"name": "hunt_command_finished", "level": "INFO", "service": "hunt", "command": "discover",
                     "exit_code": 0}
    events = posthog_api.events()
    assert [(e["event"], e["properties"]["$ai_provider"], e["properties"]["$ai_model"]) for e in events] == [
        ("$ai_generation", "exa", "search-auto")]
    told = json.dumps([events, posthog_api.records()])
    for private in ("Ledgerly", "ledgerly", "Founding Data Engineer", "fintech", "Mine", "mine.com", "linkedin"):
        assert private not in told


def test_posthog_refusing_everything_changes_nothing_about_a_command(exa, http, workdir, monkeypatch, posthog_api, capsys):
    research_exa(exa, http)
    posthog_api.status = 400
    monkeypatch.setattr("sys.argv", ["hunt.py", "run", "--research-only"])

    with pytest.raises(SystemExit) as exit_info:
        hunt.main()

    assert exit_info.value.code == 1  # as without PostHog: Acme researched and saved, Beta failed
    assert "Acme (acme.com) verified=True" in capsys.readouterr().out
    assert saved_results(workdir)["_run.json"]["companies"] == 2


def chat_args(**overrides):
    return argparse.Namespace(**{"profile": "profile.toml", "outlook_token": "outlook_token.json",
                                 "gmail_token": "gmail_token.json", "news_state": "news_state.json", **overrides})


def test_chat_needs_telegram_and_a_signed_in_mailbox_before_it_starts(http, workdir, monkeypatch, caplog):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "key")
    with pytest.raises(SystemExit, match="TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set"):
        hunt.cmd_chat(chat_args())

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")
    with pytest.raises(SystemExit, match="No mailbox is set up"):
        hunt.cmd_chat(chat_args())

    monkeypatch.setenv("OUTLOOK_CLIENT_ID", "app")
    monkeypatch.setenv("GMAIL_CLIENT_ID", "gid")
    monkeypatch.setenv("GMAIL_CLIENT_SECRET", "gsecret")
    Path("outlook_token.json").write_text("{}")
    with pytest.raises(SystemExit, match=r"Gmail is set up but not signed in \(gmail_token.json is missing\): run `python hunt.py gmail-login`"):
        hunt.cmd_chat(chat_args())
    assert len(http.calls) == 0

    Path("gmail_token.json").write_text("{}")
    served = []

    def serve(agent, mailboxes):
        served.append((agent, mailboxes))
        raise KeyboardInterrupt

    monkeypatch.setattr(hunt.chat, "serve", serve)
    monkeypatch.setattr(hunt.chat, "build_agent", lambda: "agent")
    assert hunt.cmd_chat(chat_args()) == 0
    ((agent, mailboxes),) = served
    assert agent == "agent" and mailboxes.accounts() == ["outlook", "gmail"]
    assert (mailboxes.outlook_token, mailboxes.gmail_token) == ("outlook_token.json", "gmail_token.json")
    assert mailboxes.news.profile["search"]["roles"] == ["analytics engineer", "growth engineer"]
    assert mailboxes.news.state == "news_state.json"

    # Without Exa, or a profile it can use, the bot still starts for the mail; the digest tool says what is missing.
    with caplog.at_level("WARNING", logger="hunt"):
        assert hunt.cmd_chat(chat_args(profile="none.toml")) == 0
        Path("profile.toml").write_text("[search]\nroles = []\n")
        assert hunt.cmd_chat(chat_args()) == 0
        Path("profile.toml").write_bytes(b'[search]\nroles = ["caf\xe9"]\n')  # not UTF-8
        assert hunt.cmd_chat(chat_args()) == 0
        monkeypatch.delenv("EXA_API_KEY")
        assert hunt.cmd_chat(chat_args()) == 0
    off = [boxes.news.off for _, boxes in served[1:] if boxes.news.profile is None]
    assert off[0].startswith("none.toml cannot be used (FileNotFoundError: ")
    assert off[1] == "profile.toml cannot be used (profile.toml: [search].roles is required)"
    assert off[2].startswith("profile.toml cannot be used (UnicodeDecodeError: ")
    assert off[3] == "EXA_API_KEY is not set" and "news digests are off: EXA_API_KEY is not set" in caplog.text

    # A digest on your topics shares the state file of `news` unless --news-state names another.
    for argv, state in ((["hunt.py", "chat"], "news_state.json"),
                        (["hunt.py", "chat", "--news-state", "elsewhere.json"], "elsewhere.json")):
        monkeypatch.setattr("sys.argv", argv)
        with pytest.raises(SystemExit):
            hunt.main()
        assert served[-1][1].news.state == state

    def interrupted(path):
        raise KeyboardInterrupt

    monkeypatch.setenv("EXA_API_KEY", "key")
    monkeypatch.setattr(hunt, "load_profile", interrupted)
    with pytest.raises(KeyboardInterrupt):  # Ctrl-C while the profile loads is not "a profile it cannot use"
        hunt.cmd_chat(chat_args())


RHO = "20261013-rho-senior-data-engineer"
SER = "20261020-se-ranking-senior-data-analyst"


def interview_args(interview_id):
    return argparse.Namespace(profile="profile.toml", interview=f"interviews/{interview_id}")


def test_interview_prep_fetches_the_posting_and_learns_from_past_reviews(workdir, exa, fake_claude, monkeypatch):
    write_interview(workdir, RHO, company="Rho", transcript=wispr(*INTERVIEW_TURNS), me="2", review=review_fields())
    posting_url = "https://seranking.com/vacancies/senior-data-analyst.html"
    write_interview(workdir, SER, posting_text="", posting_url=posting_url, focus="the AI analyst at Tenderly")
    exa.on_contents(contents_response([result(posting_url, text="Senior Data Analyst: experiments and AI Analyst.")]))
    fake = fake_claude(PREP)
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")

    assert hunt.cmd_interview_prep(interview_args(SER)) == 0

    saved = json.loads((workdir / "interviews" / SER / "prep.json").read_text())
    assert (saved["posting_source"], saved["lessons_from"], saved["prep"]) == ("fetched", [RHO], PREP)
    prompt = fake.calls[0]["messages"][0]["content"]
    for expected in ("experiments and AI Analyst", "Keep the intro to 90 seconds.", "the AI analyst at Tenderly",
                     "8 years of analytics engineering"):
        assert expected in prompt


def test_interview_prep_checks_the_exa_key_only_when_it_would_fetch(workdir, http, fake_claude, monkeypatch):
    write_interview(workdir, SER, posting_text="", posting_url="https://seranking.com/vacancies/1.html")
    write_interview(workdir, RHO, posting_text="Pasted posting.", posting_url="https://rho.com/jobs/1")
    fake = fake_claude(PREP)
    monkeypatch.setattr(scoring, "_client", lambda: fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    monkeypatch.delenv("EXA_API_KEY")

    with pytest.raises(SystemExit, match="EXA_API_KEY is not set"):
        hunt.cmd_interview_prep(interview_args(SER))
    assert len(http.calls) == 0 and fake.calls == []
    assert not (workdir / "interviews" / SER / "prep.json").exists()

    assert hunt.cmd_interview_prep(interview_args(RHO)) == 0  # pasted text: no Exa needed
    assert json.loads((workdir / "interviews" / RHO / "prep.json").read_text())["posting_source"] == "pasted"


def test_interview_review_needs_your_speaker_and_saves_metrics_and_bounded_scores(workdir, fake_claude, monkeypatch):
    write_interview(workdir, RHO, company="Rho", transcript=wispr(*INTERVIEW_TURNS))
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")
    with pytest.raises(SystemExit, match="which speaker is you"):
        hunt.cmd_interview_review(interview_args(RHO))

    write_interview(workdir, RHO, company="Rho", transcript=wispr(*INTERVIEW_TURNS), me="2")
    fake = fake_claude(review_fields(score=9))
    monkeypatch.setattr(scoring, "_client", lambda: fake)

    assert hunt.cmd_interview_review(interview_args(RHO)) == 0

    saved = json.loads((workdir / "interviews" / RHO / "review.json").read_text())
    assert set(saved["review"]["scores"].values()) == {5}  # Claude said 9; scores are 1-5
    assert (saved["metrics"]["answers"], saved["transcript_uploaded_at"]) == (2, "2026-10-20T15:00:00")
    assert "] YOU: Sure, mislim" in fake.calls[0]["messages"][0]["content"]

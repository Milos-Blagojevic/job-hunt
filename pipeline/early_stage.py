"""Early-stage companies with no data team or a small one: `hunt.py discover --early-stage`.

Four kinds of signal say a company is starting its data function, each from its own search:

- postings: data-role job postings of the last `days`, by title, or by a description that says the hire is the
  company's first data person (Crustdata job search, 0.03 credits a posting);
- LinkedIn posts: founders, executives, recruiters or company pages saying they are hiring their first data person or
  starting their data team (Crustdata social post search, 0.5 credits a post, at most `max_posts` new ones a run);
- web posts: the same said on X, Hacker News, Reddit, or YC's and Wellfound's job pages (one Exa structured search,
  skipped without EXA_API_KEY; Crustdata identifies each company by its domain, 0.2 credits a match);
- funding: companies whose latest round, one of `rounds`, closed in the last `funded_months` (Crustdata company
  search, about 0.8 credits a company, at most `max_funded`).

The searches only look at companies of `headcount` people whose latest round is not a late one (a company with no
known round is kept) and whose industry is not one of `exclude_industries` (recruiters, consultancies, non-profits).
Each company found is then checked, best signals first, until `limit` are kept: its size, round, industry and
country when no search has checked them yet (a company search that returns only those within the limits, about 0.8
credits each); how many jobs it lists (free: a recruiter or job marketplace lists more than it has people); and how
many of its people work in data now, by their normalised titles (Crustdata person search, 0.13 credits). A company
with at most `max_data_team` is kept and written to discovered.csv with a `why` naming those facts and its
signals. A run stops paying for checks once its Crustdata spend reaches `max_credits`.

discover_state.json keeps what was found, so nothing is paid for twice: the LinkedIn posts already read; each
company checked (kept, or rejected with the reason, which is asked again after RECHECK_DAYS); each company found but
not checked yet (pending, with its signals, for the next run). The dashboard shows the signals of every kept
company next to it on Leads.

What the searches return is web content, untrusted like email: it is kept as titles and links on one line and
shown, never given to a model.
"""

import json
import logging
import re
from dataclasses import dataclass, fields
from datetime import date, datetime, timedelta, timezone
from itertools import zip_longest
from pathlib import Path

from clients import crustdata, exa_client
from pipeline import runs

logger = logging.getLogger("early_stage")

STATE = "discover_state.json"
STATUSES = ("pending", "kept", "rejected")

# funding.last_round_type: Crustdata's 28 values. A round of UNSTAGED_ROUNDS says nothing about the company's stage,
# so it is never a reason to leave a company out; every other round outside `rounds` is.
ALL_ROUNDS = (
    "pre_seed", "seed", "angel", "series_a", "series_b", "series_c", "series_d", "series_e", "series_f", "series_g",
    "series_h", "series_i", "series_j", "series_unknown", "private_equity", "debt_financing", "convertible_note",
    "grant", "corporate_round", "equity_crowdfunding", "product_crowdfunding", "secondary_market", "post_ipo_equity",
    "post_ipo_debt", "post_ipo_secondary", "non_equity_assistance", "initial_coin_offering", "undisclosed",
)
EARLY_ROUNDS = ("pre_seed", "seed", "angel", "series_a", "series_b")
UNSTAGED_ROUNDS = frozenset({
    "series_unknown", "undisclosed", "debt_financing", "convertible_note", "grant", "non_equity_assistance",
    "corporate_round", "equity_crowdfunding", "product_crowdfunding", "initial_coin_offering",
})
# Companies that hire data people for others, or are no startups (Crustdata's LinkedIn industry names).
EXCLUDED_INDUSTRIES = (
    "Staffing and Recruiting", "Staffing & Recruiting", "Human Resources Services",
    "Outsourcing and Offshoring Consulting", "Outsourcing/Offshoring", "IT Services and IT Consulting",
    "Business Consulting and Services", "Management Consulting", "Non-profit Organizations",
    "Civic and Social Organizations", "Higher Education", "Government Administration",
)
# Posting titles of a data role (exact phrases, any case); the profile's [search].roles are added.
DATA_TITLES = (
    "data engineer", "data analyst", "data scientist", "analytics engineer", "head of data", "head of analytics",
    "data lead", "lead data", "analytics lead", "data platform", "data infrastructure", "business intelligence",
    "bi analyst", "bi engineer", "bi developer", "data & analytics", "data and analytics",
)
STRONG_TITLE_WORDS = ("founding", "first", "head of", "lead", "principal")  # the first data hire, or the one who leads
# Phrases of a company starting its data team, in a posting's description or a post. Whole roles, not "founding
# data" alone: that also names a founding Data Science Camp, and "first data analyst" alone a job seeker's first job.
FIRST_DATA_PHRASES = (
    "first data hire", "first data engineer", "first data scientist", "first analytics engineer", "first data person",
    "first dedicated data", "our first data analyst", "founding data engineer", "founding data scientist",
    "founding data analyst", "founding analytics engineer", "founding data &", "build our data team",
    "building our data team", "build out our data team", "data team of one", "first member of our data team",
)
HIRING_CUES = (
    "hiring", "we're looking", "we are looking", "join us", "join our", "looking for a", "apply", "open role",
    "job opening", "come build", "dm me",
)
# A post counts when its author can hire (or is the company's page): job seekers write the same phrases.
AUTHOR_TITLES = (
    "founder", "co-founder", "ceo", "cto", "coo", "cpo", "chief", "head of", "vp", "vice president", "director",
    "talent", "recruiter", "recruiting", "president", "owner",
)
DATA_DEPARTMENT = "Data & Analytics"  # basic_profile.normalized_title.department
DATA_SUB_DEPARTMENTS = ("Data Engineering & Analytics",)  # the data part of "Engineering & Technology"
WEB_SITES = (
    "x.com", "twitter.com", "news.ycombinator.com", "reddit.com", "ycombinator.com", "wellfound.com", "threads.net",
    "bsky.app", "indiehackers.com",
)
NOT_COMPANIES = frozenset({
    *WEB_SITES, "linkedin.com", "indeed.com", "glassdoor.com", "ziprecruiter.com", "medium.com", "substack.com",
    "github.com", "google.com", "youtube.com", "facebook.com", "instagram.com", "lever.co", "greenhouse.io",
    "ashbyhq.com", "workable.com",
})
# What Crustdata bills a result (December 2026): each request asks for no more than the run's budget still pays for.
POSTING_CREDITS = 0.03
POST_CREDITS = 0.5 + 0.13  # a LinkedIn post, and its author's current company
COMPANY_CREDITS = 0.83  # a company with its headcount and funding
IDENTIFY_CREDITS = 0.2
PERSON_CREDITS = 0.13  # a count of a company's people in data
MAX_POSTINGS = 200  # postings read a search (0.03 credits each)
MAX_SIGNALS = 3  # signals of one kind kept per company
WEB_RESULTS = 30
CHECKS_PER_LEAD = 3  # companies checked for each lead asked for, at most MAX_CHECKS
MAX_CHECKS = 60
# A company that lists more postings in the window than AGENCY_POSTINGS and AGENCY_RATIO times its headcount posts
# for others (a recruiter, a job marketplace: 438 listings at 20 people). A product company that lists each job once
# per city stays under it (827 listings at 163 people).
AGENCY_POSTINGS = 100
AGENCY_RATIO = 10
RECHECK_DAYS = 180  # a rejected company is not checked (or paid for) again before this
KEEP_DAYS = 90  # a kept company not yet in discovered.csv is checked again after this
PENDING_DAYS = 180  # a company found but not checked is forgotten after this
POSTS_KEPT_DAYS = 400  # LinkedIn posts already read, remembered so that none is bought twice
NOT_IN_MAX = 5000  # ids or domains an exclusion filter carries (Crustdata answers lists of that size in seconds)
TEXT_CHARS = 140

SYSTEM_PROMPT = (
    "List only real operating companies (not recruiters, agencies, job boards or communities) that a post or job "
    "page says are hiring their first data person or starting their data team. Give each company's own website "
    "domain, the URL of the post or page, and one sentence on who said what. One entry per company."
)
WEB_SCHEMA = {
    "type": "object",
    "properties": {
        "companies": {
            "type": "array",
            "maxItems": 20,
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "domain": {"type": "string", "description": "The company's own website domain, e.g. acme.com"},
                    "url": {"type": "string", "description": "URL of the post or page that says it"},
                    "said": {"type": "string", "description": "One sentence: who said what"},
                    "date": {"type": "string", "description": "When it was posted, YYYY-MM-DD, or empty"},
                },
                "required": ["name", "domain", "url", "said", "date"],
            },
        }
    },
    "required": ["companies"],
}
JOB_FIELDS = [
    "crustdata_job_id", "job_details.title", "job_details.url", "company.basic_info.crustdata_company_id",
    "company.basic_info.name", "company.basic_info.primary_domain", "company.headcount.total",
    "company.funding.last_round_type", "company.funding.last_fundraise_date", "company.funding.total_investment_usd",
    "company.locations.country", "metadata.date_added",
]
COMPANY_FIELDS = [
    "crustdata_company_id", "basic_info.name", "basic_info.primary_domain", "basic_info.year_founded",
    "headcount.total", "headcount.growth_percent", "funding.last_round_type", "funding.last_fundraise_date",
    "funding.total_investment_usd", "funding.last_round_amount_usd", "locations.country",
]
POST_FIELDS = [
    "share_url", "date_posted", "text", "actor.actor_type", "actor.name", "actor.title", "actor.company_name",
    "actor.crustdata_entity_id",
]


@dataclass(frozen=True)
class Config:
    """[early_stage] in profile.toml; every key is optional."""

    headcount: tuple = (5, 250)
    rounds: tuple = EARLY_ROUNDS
    max_data_team: int = 3
    countries: tuple = ()
    days: int = 60
    post_days: int = 180
    funded_months: int = 6
    max_posts: int = 30
    max_funded: int = 15
    max_credits: float = 60.0
    exclude_industries: tuple = EXCLUDED_INDUSTRIES

    def late_rounds(self):
        """Rounds that put a company past the early stage: every staged round outside `rounds`."""
        return sorted(set(ALL_ROUNDS) - set(self.rounds) - UNSTAGED_ROUNDS)


def _whole(table, key, low, high):
    value = table[key]
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"[early_stage].{key} must be a whole number from {low} to {high}")
    return value


def _strings(table, key):
    value = table[key]
    if not isinstance(value, list) or not all(isinstance(v, str) and v.strip() for v in value):
        raise ValueError(f"[early_stage].{key} must be a list of names")  # a bare string would be read letter by letter
    return tuple(dict.fromkeys(v.strip() for v in value))


def load_config(profile):
    """The [early_stage] table as a Config; raises ValueError for an unknown key or a value out of range."""
    table = profile.get("early_stage", {})
    if not isinstance(table, dict):
        raise ValueError("[early_stage] must be a table")
    unknown = sorted(set(table) - {f.name for f in fields(Config)})
    if unknown:
        raise ValueError(f"[early_stage] has unknown keys: {', '.join(unknown)}")
    values = {}
    if "headcount" in table:
        low_high = table["headcount"]
        if (not isinstance(low_high, list) or len(low_high) != 2
                or not all(isinstance(n, int) and not isinstance(n, bool) for n in low_high)
                or not 1 <= low_high[0] <= low_high[1] <= 100_000):
            raise ValueError("[early_stage].headcount must be [smallest, largest], e.g. [5, 250]")
        values["headcount"] = tuple(low_high)
    if "rounds" in table:
        rounds = _strings(table, "rounds")
        wrong = [r for r in rounds if r not in ALL_ROUNDS]
        if wrong or not rounds:
            raise ValueError(f"[early_stage].rounds must name Crustdata rounds ({', '.join(ALL_ROUNDS)}); "
                             f"got {', '.join(wrong) or 'none'}")
        values["rounds"] = rounds
    for key, low, high in (("max_data_team", 0, 50), ("days", 1, 365), ("post_days", 1, 730),
                           ("funded_months", 1, 36), ("max_posts", 0, 200), ("max_funded", 0, 100)):
        if key in table:
            values[key] = _whole(table, key, low, high)
    for key in ("countries", "exclude_industries"):
        if key in table:
            values[key] = _strings(table, key)
    if "max_credits" in table:
        credits = table["max_credits"]
        if isinstance(credits, bool) or not isinstance(credits, (int, float)) or not 1 <= credits <= 10_000:
            raise ValueError("[early_stage].max_credits must be a number of credits from 1 to 10000")
        values["max_credits"] = float(credits)
    return Config(**values)


def load_state(path):
    """{"posts": {share_url: date posted}, "companies": {crustdata id: entry}}, empty before the first run. Raises
    ValueError for a file in another shape: read as empty, it would buy every post and check again.

    An entry is {"name", "domain", "status" (pending, kept or rejected), "reason" (why it was rejected), "seen_at"
    (last found), "checked_at" (when its data team was counted, or its limits found wanting), "filtered" (a search
    with the size, round, industry and country limits returned it), "facts" ({"headcount", "round", "raised_on",
    "raised_usd", "founded", "country", "growth_6m", "postings", "data_team"}, each only when known), "signals"
    ([{"kind": posting, post, web or funding, "date", "title", "url", "strong"}]), "score"}."""
    path = Path(path)
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    posts, companies = (state.get("posts", {}), state.get("companies", {})) if isinstance(state, dict) else (0, 0)
    if (not isinstance(posts, dict) or not isinstance(companies, dict)
            or not all(isinstance(k, str) and isinstance(v, str) for k, v in posts.items())
            or not all(isinstance(e, dict) and e.get("status") in STATUSES and isinstance(e.get("signals"), list)
                       and isinstance(e.get("facts"), dict) for e in companies.values())):
        raise ValueError(f"{path} is not what `discover --early-stage` writes")
    return {"posts": posts, "companies": companies}


def save_state(path, state):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)  # atomic: a crash never leaves a half-written state file


@dataclass
class Lead:
    name: str
    domain: str
    why: str
    score: int


def _line(text, limit=TEXT_CHARS):
    """One line of at most `limit` characters: titles go into discovered.csv and the job log."""
    text = " ".join(str(text or "").split())
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "…"


def _day(value):
    return value[:10] if isinstance(value, str) and re.match(r"\d{4}-\d{2}-\d{2}", value) else ""


def _url(value):
    """An http(s) link, or "": the dashboard puts it in an href."""
    return value if isinstance(value, str) and value.startswith(("https://", "http://")) and len(value) < 2000 else ""


def _domain(value):
    domain = runs.normalize_domain(value) if isinstance(value, str) else ""
    return domain if runs.HOST_NAME.fullmatch(domain) and domain not in NOT_COMPANIES else ""


def _number(value):
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _since(days):
    return (date.today() - timedelta(days=days)).isoformat()


def _round_label(round_type):
    """"series_a" -> "Series A", "pre_seed" -> "Pre-seed"."""
    if round_type.startswith("series_") and round_type != "series_unknown":
        return "Series " + round_type.removeprefix("series_").upper()
    return round_type.replace("_", " ").capitalize().replace("Pre seed", "Pre-seed")


def _money(usd):
    if not usd:
        return ""
    return f"${usd / 1e9:.1f}B" if usd >= 1e9 else f"${usd / 1e6:.1f}M" if usd >= 1e6 else f"${usd / 1e3:.0f}K"


def _facts(company):
    """Crustdata's company record (a company search's, or a job posting's `company`) as a lead's facts."""
    basic = company.get("basic_info") or {}
    headcount = company.get("headcount") or {}
    funding = company.get("funding") or {}
    growth = headcount.get("growth_percent")
    facts = {
        "headcount": _number(headcount.get("total")),
        "round": funding.get("last_round_type") or None,
        "raised_on": _day(funding.get("last_fundraise_date")) or None,
        "raised_usd": _number(funding.get("total_investment_usd")) or None,
        "founded": _number(basic.get("year_founded")),
        "country": (company.get("locations") or {}).get("country") or None,
        "growth_6m": _number(growth.get("6m")) if isinstance(growth, dict) else None,
    }
    return {key: value for key, value in facts.items() if value is not None and value != ""}


def _add(found, company_id, *, name="", domain="", facts=None, signal=None, filtered=False):
    """Adds what one search said about a company to `found` ({id: entry}), merging with what others said."""
    if isinstance(company_id, bool) or not isinstance(company_id, int):
        return
    entry = found.setdefault(str(company_id), {"name": "", "domain": "", "facts": {}, "signals": [],
                                               "filtered": False})
    entry["name"] = entry["name"] or _line(name, 100)
    entry["domain"] = entry["domain"] or _domain(domain)
    entry["facts"].update(facts or {})
    entry["filtered"] = entry["filtered"] or filtered
    if signal:
        _add_signal(entry, signal)


def _add_signal(entry, signal):
    """Adds `signal` unless the company has it, or MAX_SIGNALS of its kind. One posting found by both posting
    searches (title and description) is one signal: the one that says more."""
    same = [s for s in entry["signals"] if s["kind"] == signal["kind"]]
    twin = next((s for s in same if s["url"] and s["url"] == signal["url"] or s["title"] == signal["title"]), None)
    if twin is not None:
        if signal.get("strong") and not twin.get("strong"):
            entry["signals"][entry["signals"].index(twin)] = signal
    elif len(same) < MAX_SIGNALS:
        entry["signals"].append(signal)


def _company_limits(config, prefix=""):
    """The size, round, industry and country filters, for company search ("") or a posting's company ("company.")."""
    low, high = config.headcount
    conditions = [{"field": f"{prefix}headcount.total", "type": "=>", "value": low},
                  {"field": f"{prefix}headcount.total", "type": "=<", "value": high}]
    if config.late_rounds():
        conditions.append({"field": f"{prefix}funding.last_round_type", "type": "not_in", "value": config.late_rounds()})
    if config.exclude_industries:
        conditions.append({"field": f"{prefix}basic_info.industries", "type": "not_in",
                           "value": list(config.exclude_industries)})
    if config.countries:
        where = {"field": f"{prefix}locations.country", "type": "in", "value": list(config.countries)}
        if prefix:  # a posting counts when the company is based there or the job is
            where = {"op": "or", "conditions": [where, {"field": "location.country", "type": "in",
                                                        "value": list(config.countries)}]}
        conditions.append(where)
    return conditions


def _exclusions(known_ids, known_domains, *, id_field, domain_field):
    conditions = []
    if known_ids:
        conditions.append({"field": id_field, "type": "not_in", "value": known_ids[-NOT_IN_MAX:]})
    if known_domains:
        conditions.append({"field": domain_field, "type": "not_in", "value": known_domains[-NOT_IN_MAX:]})
    return conditions


def _any(field, phrases):
    return {"op": "or", "conditions": [{"field": field, "type": "[.]", "value": p} for p in phrases]}


def postings(config, roles, focus, known_ids, known_domains):
    """{id: entry} of the companies with a data-role posting of the last `days`, within the limits: one search by
    title (data roles and the profile's roles) and one by a description that says the hire is the first one."""
    common = [{"field": "metadata.date_added", "type": "=>", "value": _since(config.days)},
              *_company_limits(config, "company."),
              *_exclusions(known_ids, known_domains, id_field="company.basic_info.company_id",
                           domain_field="company.basic_info.primary_domain")]
    if focus:
        common.append({"field": "content.description", "type": "(.)", "value": focus})
    titles = list(dict.fromkeys([*DATA_TITLES, *(r.strip().lower() for r in roles if r.strip())]))
    found = {}
    for first_hire, match in ((False, _any("job_details.title", titles)),
                              (True, _any("content.description", FIRST_DATA_PHRASES))):
        answer = crustdata.search("job", {"filters": {"op": "and", "conditions": [match, *common]},
                                          "fields": JOB_FIELDS,
                                          "limit": _affordable(config, POSTING_CREDITS, MAX_POSTINGS),
                                          "sorts": [{"field": "metadata.date_added", "order": "desc"}]})
        for job in answer.get("job_listings") or []:
            details, company = job.get("job_details") or {}, job.get("company") or {}
            basic = company.get("basic_info") or {}
            title = _line(details.get("title"), 100)
            if not title:
                continue
            strong = first_hire or any(word in title.lower() for word in STRONG_TITLE_WORDS)
            signal = {"kind": "posting", "date": _day((job.get("metadata") or {}).get("date_added")),
                      "title": f"Posting: {title}" + (" (its description speaks of a first data hire)" if first_hire
                                                      else ""),
                      "url": _url(details.get("url")), "strong": strong}
            _add(found, basic.get("crustdata_company_id"), name=basic.get("name"), domain=basic.get("primary_domain"),
                 facts=_facts(company), signal=signal, filtered=True)
    return found


def funded(config, focus, known_ids, known_domains):
    """{id: entry} of the companies whose latest round, one of `rounds`, closed in the last `funded_months`, newest
    first (or best matching `focus`). None when `max_funded` is 0: the search is skipped."""
    if not config.max_funded:
        return None
    since = (date.today() - timedelta(days=round(config.funded_months * 30.44))).isoformat()
    conditions = [{"field": "funding.last_round_type", "type": "in", "value": list(config.rounds)},
                  {"field": "funding.last_fundraise_date", "type": "=>", "value": since},
                  *_company_limits(config),
                  *_exclusions(known_ids, known_domains, id_field="crustdata_company_id",
                               domain_field="basic_info.primary_domain")]
    body = {"filters": {"op": "and", "conditions": conditions}, "fields": COMPANY_FIELDS,
            "limit": _affordable(config, COMPANY_CREDITS, config.max_funded)}
    if focus:
        body["search"] = {"query": focus, "mode": "hybrid"}
    else:
        body["sorts"] = [{"field": "funding.last_fundraise_date", "order": "desc"}]
    found = {}
    for company in crustdata.search("company", body).get("companies") or []:
        basic, funding = company.get("basic_info") or {}, company.get("funding") or {}
        facts = _facts(company)
        if not facts.get("round"):
            continue
        amount = _money(_number(funding.get("last_round_amount_usd")))
        signal = {"kind": "funding", "date": facts.get("raised_on", ""), "strong": False, "url": "",
                  "title": f"Raised {_round_label(facts['round'])}" + (f" {amount}" if amount else "")}
        _add(found, company.get("crustdata_company_id"), name=basic.get("name"), domain=basic.get("primary_domain"),
             facts=facts, signal=signal, filtered=True)
    return found


def _snippet(text, phrases):
    """The words around the first of `phrases` in `text`, on one line."""
    flat = " ".join(str(text or "").split())
    lower = flat.lower()
    at = min((lower.find(p) for p in phrases if p in lower), default=-1)
    if at < 0:
        return _line(flat, 100)
    start = max(0, at - 40)
    return ("…" if start else "") + _line(flat[start:start + 100], 100)


def linkedin_posts(config, state):
    """{id: entry} of the companies whose page, founder, executive or recruiter posted on LinkedIn in the last
    `post_days` that they are hiring their first data person, newest first, `max_posts` not read before. A person's
    company is their current one; the posts are remembered in `state` once their companies are known. None when
    `max_posts` is 0: the search is skipped."""
    if not config.max_posts:
        return None
    conditions = [{"field": "date_posted", "type": "=>", "value": _since(config.post_days)},
                  _any("text", FIRST_DATA_PHRASES), _any("text", HIRING_CUES),
                  {"op": "or", "conditions": [_any("actor.title", AUTHOR_TITLES),
                                              {"field": "actor.actor_type", "type": "=", "value": "company"}]},
                  {"field": "post_type", "type": "!=", "value": "repost_without_thoughts"}]
    seen = list(state["posts"])
    if seen:
        conditions.append({"field": "share_url", "type": "not_in", "value": seen[-NOT_IN_MAX:]})
    answer = crustdata.search("social_post", {"filters": {"op": "and", "conditions": conditions},
                                              "fields": POST_FIELDS,
                                              "limit": _affordable(config, POST_CREDITS, config.max_posts),
                                              "sorts": [{"field": "date_posted", "order": "desc"}]})
    posts = [p for p in answer.get("posts") or [] if isinstance(p, dict)]
    found, people = {}, {}
    for post in posts:
        actor = post.get("actor") or {}
        author = ", ".join(part for part in (_line(actor.get("name"), 60), _line(actor.get("title"), 60)) if part)
        signal = {"kind": "post", "date": _day(post.get("date_posted")), "strong": True,
                  "url": _url(post.get("share_url")),
                  "title": _line(f"LinkedIn post by {author or 'someone'}: “{_snippet(post.get('text'), FIRST_DATA_PHRASES)}”",
                                 220)}
        entity = actor.get("crustdata_entity_id")
        if actor.get("actor_type") == "company":
            _add(found, entity, name=actor.get("name"), signal=signal)
        elif actor.get("actor_type") == "person" and isinstance(entity, int) and not isinstance(entity, bool):
            people.setdefault(entity, []).append(signal)
    if people:
        answer = crustdata.search("person", {
            "filters": {"field": "crustdata_person_id", "type": "in", "value": list(people)},
            "fields": ["crustdata_person_id", "experience.employment_details.current"], "limit": len(people)})
        for profile in answer.get("profiles") or []:
            current = ((profile.get("experience") or {}).get("employment_details") or {}).get("current") or []
            jobs = [j for j in current if isinstance(j, dict)]
            job = next((j for j in jobs if j.get("is_default")), jobs[0] if jobs else None)
            for signal in people.get(profile.get("crustdata_person_id"), ()) if job else ():
                _add(found, job.get("crustdata_company_id"), name=job.get("name"), domain=job.get("company_website"),
                     signal=signal)
    for post in posts:  # paid for: never bought again
        if _url(post.get("share_url")):
            state["posts"][post["share_url"]] = _day(post.get("date_posted")) or date.today().isoformat()
    return found


def web_posts(config, focus):
    """{id: entry} of the companies that posts on X, Hacker News, Reddit or YC's and Wellfound's job pages of the
    last `post_days` say are hiring their first data person (one Exa search; Crustdata identifies each company by
    its domain). None (skipped) without EXA_API_KEY."""
    if not exa_client.configured():
        logger.info("web posts: skipped (EXA_API_KEY is not set)")
        return None
    query = ("Posts by startup founders, executives or recruiters saying their company is hiring its first data "
             "engineer, data analyst, analytics engineer or data scientist, or is starting its data team"
             + (f". Focus: {focus}" if focus else ""))
    start = (datetime.now(timezone.utc) - timedelta(days=config.post_days)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    response = exa_client.search_structured(query, WEB_SCHEMA, system_prompt=SYSTEM_PROMPT, num_results=WEB_RESULTS,
                                            include_domains=list(WEB_SITES), start_published_date=start)
    content = getattr(getattr(response, "output", None), "content", None)
    if not isinstance(content, dict):
        raise RuntimeError("Exa returned no structured output")
    said = {}
    for row in content.get("companies") or []:
        domain = _domain(row.get("domain")) if isinstance(row, dict) else ""
        if domain and domain not in said:
            site = runs.normalize_domain(row.get("url") or "") or "web"
            said[domain] = {"kind": "web", "date": _day(row.get("date")), "strong": True, "url": _url(row.get("url")),
                            "title": _line(f"{site}: {row.get('said') or row.get('name')}", 220)}
    found = {}
    for domain, match in crustdata.identify(list(said)[:_affordable(config, IDENTIFY_CREDITS, len(said))]).items():
        _add(found, match["id"], name=match["name"], domain=match["domain"] or domain, signal=said.get(domain))
    return found


def score(entry):
    """How strongly the signals and facts say the company is starting its data team: a strong posting (founding,
    first, head of, lead, or a description that speaks of a first data hire) 5, another data posting 3, a LinkedIn post
    5, a web post 3, a recent round 2 (1 when the round is under a year old but not the signal); 1 more for each kind
    of signal beyond the first, for headcount growth of 10% in 6 months, and for one to max_data_team people in
    data (2 for none)."""
    signals = entry["signals"]
    kinds = {s["kind"] for s in signals}
    total = sum(points for kind, points in (("post", 5), ("web", 3), ("funding", 2)) if kind in kinds)
    postings = [s for s in signals if s["kind"] == "posting"]
    if postings:
        total += 5 if any(s.get("strong") for s in postings) else 3
    total += max(0, len(kinds) - 1)
    facts = entry["facts"]
    raised = facts.get("raised_on")
    if "funding" not in kinds and raised and raised >= _since(365):
        total += 1
    if (facts.get("growth_6m") or 0) >= 10:
        total += 1
    if facts.get("data_team") == 0:
        total += 2
    elif facts.get("data_team") is not None:
        total += 1
    return total


def _latest(entry):
    return max((s["date"] for s in entry["signals"] if s.get("date")), default="")


SIGNAL_ORDER = {"post": 0, "web": 1, "posting": 2, "funding": 3}


def why(entry):
    """One line for discovered.csv: the facts, then the strongest signals with their dates."""
    facts = entry["facts"]
    parts = []
    if facts.get("round"):
        parts.append(_round_label(facts["round"]) + (f" ({facts['raised_on'][:7]})" if facts.get("raised_on") else ""))
    if facts.get("headcount") is not None:
        parts.append(f"{facts['headcount']} people")
    team = facts.get("data_team")
    if team is not None:
        parts.append("no one in data roles" if team == 0 else "1 person in a data role" if team == 1
                     else f"{team} people in data roles")
    if facts.get("founded"):
        parts.append(f"founded {facts['founded']}")
    if facts.get("country"):
        parts.append(str(facts["country"]))
    signals = sorted(entry["signals"], key=lambda s: s.get("date") or "", reverse=True)  # newest first, then by kind
    signals.sort(key=lambda s: (SIGNAL_ORDER.get(s["kind"], 9), not s.get("strong")))
    told = "; ".join(s["title"] + (f" ({s['date']})" if s.get("date") else "") for s in signals[:3])
    return _line(", ".join(parts) + (". " if parts and told else "") + told, 400)


def data_team(company_id):
    """How many of the company's current people have a data title (Crustdata's normalised department "Data &
    Analytics", or data engineering within engineering): 0.13 credits, free when it is none."""
    answer = crustdata.search("person", {
        "filters": {"op": "and", "conditions": [
            {"field": "experience.employment_details.current.company_id", "type": "=", "value": int(company_id)},
            {"op": "or", "conditions": [
                {"field": "basic_profile.normalized_title.department", "type": "=", "value": DATA_DEPARTMENT},
                {"field": "basic_profile.normalized_title.sub_department", "type": "in",
                 "value": list(DATA_SUB_DEPARTMENTS)}]}]},
        "fields": ["crustdata_person_id"], "limit": 1})
    total = answer.get("total_count")
    if isinstance(total, bool) or not isinstance(total, int):
        if answer.get("profiles"):
            raise crustdata.CrustdataError("Crustdata did not say how many people it found")
        return 0
    return total


def _check_limits(config, companies, ids):
    """Asks Crustdata for the facts of `ids` (companies no search has held to the limits yet), within the limits:
    a company it returns is within them, any other is rejected. One request; only the returned companies cost."""
    answer = crustdata.search("company", {
        "filters": {"op": "and", "conditions": [{"field": "crustdata_company_id", "type": "in",
                                                 "value": [int(i) for i in ids]}, *_company_limits(config)]},
        "fields": COMPANY_FIELDS, "limit": len(ids)})
    within = set()
    for company in answer.get("companies") or []:
        cid = str(company.get("crustdata_company_id"))
        if cid in ids:
            entry = companies[cid]
            entry["facts"].update(_facts(company))
            entry["filtered"] = True
            basic = company.get("basic_info") or {}
            entry["domain"] = entry["domain"] or _domain(basic.get("primary_domain"))
            entry["name"] = entry["name"] or _line(basic.get("name"), 100)
            within.add(cid)
    for cid in ids:
        if cid not in within:
            _reject(companies[cid], "outside the size, round, industry or country limits (or unknown to Crustdata)")


def _count_postings(config, companies, ids):
    """Rejects the companies that listed more postings in the last `days` than AGENCY_POSTINGS and AGENCY_RATIO
    times their headcount: recruiters and job marketplaces post for others. Free: a count, no postings."""
    answer = crustdata.search("job", {
        "filters": {"op": "and", "conditions": [
            {"field": "company.basic_info.company_id", "type": "in", "value": [int(i) for i in ids]},
            {"field": "metadata.date_added", "type": "=>", "value": _since(config.days)}]},
        "limit": 0, "aggregations": [{"type": "group_by", "field": "company.basic_info.company_id",
                                      "size": min(1000, len(ids))}]})
    buckets = next((a.get("buckets") or [] for a in answer.get("aggregations") or [] if a.get("type") == "group_by"),
                   [])
    for bucket in buckets:
        cid, count = str(bucket.get("key")), bucket.get("count")
        if cid not in ids or not isinstance(count, int):
            continue
        entry = companies[cid]
        entry["facts"]["postings"] = count
        if count > max(AGENCY_POSTINGS, AGENCY_RATIO * (entry["facts"].get("headcount") or 0)):
            _reject(entry, f"lists {count} job postings in {config.days} days: a recruiter or job marketplace")


def _reject(entry, reason):
    entry.update(status="rejected", reason=reason, checked_at=date.today().isoformat())


def _prune(state, skip):
    """Forgets old posts, rejections and unchecked companies; a kept company not yet in discovered.csv for
    KEEP_DAYS is checked again."""
    today = date.today()
    state["posts"] = {url: day for url, day in state["posts"].items() if day >= (today - timedelta(POSTS_KEPT_DAYS)).isoformat()}
    for cid, entry in list(state["companies"].items()):
        checked = entry.get("checked_at") or ""
        if entry["status"] == "rejected" and checked < (today - timedelta(RECHECK_DAYS)).isoformat():
            del state["companies"][cid]
        elif entry["status"] == "pending" and (entry.get("seen_at") or "") < (today - timedelta(PENDING_DAYS)).isoformat():
            del state["companies"][cid]
        elif (entry["status"] == "kept" and entry.get("domain") not in skip
              and checked < (today - timedelta(KEEP_DAYS)).isoformat()):
            entry.update(status="pending", checked_at=None)
            entry["facts"].pop("data_team", None)


def _merge(companies, found):
    """Adds what this run's searches found to the state's companies: new ones pending, signals of known ones
    added."""
    today = date.today().isoformat()
    for cid, new in found.items():
        entry = companies.get(cid)
        if entry is None:
            entry = companies[cid] = {"name": "", "domain": "", "status": "pending", "reason": "", "seen_at": today,
                                      "checked_at": None, "filtered": False, "facts": {}, "signals": [], "score": 0}
        entry["name"] = entry["name"] or new["name"]
        entry["domain"] = entry["domain"] or new["domain"]
        entry["seen_at"] = today
        if entry["status"] == "pending":
            entry["facts"].update(new["facts"])
            entry["filtered"] = entry.get("filtered") or new["filtered"]
        for signal in new["signals"]:
            _add_signal(entry, signal)


class _Stop(Exception):
    """Crustdata has no credits left, or the run's budget is spent: no more paid requests."""


def _budget(config):
    if crustdata.spent() >= config.max_credits:
        raise _Stop(f"spent {crustdata.spent():.2f} of the {config.max_credits:g} credits [early_stage].max_credits "
                    "allows a run")


def _affordable(config, price, wanted):
    """How many of `wanted` results at `price` credits each the run's budget still pays for: each request asks for
    no more, so a run passes max_credits by one count of data people (0.13) at most. Raises _Stop at none."""
    if wanted <= 0:
        return 0
    count = min(wanted, int((config.max_credits - crustdata.spent()) // price))
    if count <= 0:
        raise _Stop(f"spent {crustdata.spent():.2f} of the {config.max_credits:g} credits [early_stage].max_credits "
                    "allows a run")
    return count


def discover(profile, config, state, *, focus="", limit=15, skip_domains=()):
    """At most `limit` early-stage leads, best first: companies kept by an earlier run that `skip_domains`
    (discovered.csv and [search].exclude_domains) does not hold yet, then companies found and checked now.
    Updates `state` as it goes; the caller saves it, also when this raises. Raises RuntimeError when every search
    failed and nothing is left to check."""
    companies = state["companies"]
    skip = {d for d in (runs.normalize_domain(d) for d in skip_domains) if d}
    _prune(state, skip)

    def ready():
        return [cid for cid, e in companies.items() if e["status"] == "kept" and e["domain"] and e["domain"] not in skip]

    known_ids = [int(cid) for cid, e in companies.items() if e["status"] != "pending"]
    known_domains = sorted(skip | {e["domain"] for e in companies.values() if e["status"] != "pending" and e["domain"]})
    focus = " ".join(focus.split())
    stopped = None
    if len(ready()) < limit:
        sources = (
            ("postings", lambda: postings(config, profile["search"]["roles"], focus, known_ids, known_domains)),
            ("LinkedIn posts", lambda: linkedin_posts(config, state)),
            ("web posts", lambda: web_posts(config, focus)),
            ("funding", lambda: funded(config, focus, known_ids, known_domains)),
        )
        failed = answered = 0
        for label, search in sources:
            try:
                _budget(config)
                found = search()
            except (_Stop, crustdata.OutOfCredits) as exc:
                stopped = str(exc)
                break
            except Exception as exc:  # one failing search must not lose the others
                failed += 1
                logger.error("%s search failed: %s: %s", label, type(exc).__name__, exc)
                continue
            if found is None:
                continue
            answered += 1
            logger.info("%s: %d companies", label, len(found))
            _merge(companies, found)
        pending = [cid for cid, e in companies.items() if e["status"] == "pending"]
        if failed and not answered and not pending and not ready():
            raise RuntimeError("All early-stage searches failed")
        if stopped is None:
            try:
                _check(config, companies, skip, limit - len(ready()))
            except (_Stop, crustdata.OutOfCredits) as exc:
                stopped = str(exc)
    if stopped:
        logger.warning("Stopped paying for Crustdata: %s", stopped)
    leads = []
    for cid in ready():
        entry = companies[cid]
        entry["score"] = score(entry)
        leads.append(Lead(entry["name"] or entry["domain"], entry["domain"], why(entry), entry["score"]))
    leads.sort(key=lambda lead: -lead.score)
    return leads[:limit]


def _check(config, companies, skip, wanted):
    """Checks pending companies until `wanted` are kept: their limits (when no search held them to the limits), how
    many jobs they list, and how many people work in data. At most CHECKS_PER_LEAD a lead asked for, taken in turns
    by their best kind of signal (a LinkedIn post, a web post, a posting, a round), strongest first within each:
    sorted by score alone, the many postings would leave the posts unchecked run after run."""
    if wanted <= 0:
        return
    for entry in companies.values():  # known by a domain already (a company page's post knows none yet)
        if entry["status"] == "pending" and entry["domain"] in skip:
            _reject(entry, "already in discovered.csv or excluded")
    pending = [cid for cid, e in companies.items() if e["status"] == "pending"]
    for cid in pending:
        companies[cid]["score"] = score(companies[cid])
    pending.sort(key=lambda cid: (companies[cid]["score"], _latest(companies[cid])), reverse=True)
    turns = {}
    for cid in pending:
        best = min((SIGNAL_ORDER.get(s["kind"], 9) for s in companies[cid]["signals"]), default=9)
        turns.setdefault(best, []).append(cid)
    taken_in_turns = [cid for row in zip_longest(*(turns[k] for k in sorted(turns))) for cid in row if cid]
    pool = taken_in_turns[:min(MAX_CHECKS, wanted * CHECKS_PER_LEAD)]
    if not pool:
        return
    unchecked = [cid for cid in pool if not companies[cid].get("filtered")]
    if unchecked:
        try:
            _check_limits(config, companies, unchecked[:_affordable(config, COMPANY_CREDITS, len(unchecked))])
        except crustdata.OutOfCredits:
            raise
        except crustdata.CrustdataError as exc:  # left pending, unchecked: the next run checks them again
            logger.warning("limits check failed (%s); %d companies wait for the next run", exc, len(unchecked))
    for cid in pool:  # the limits check gave the companies their domains; one it could not check keeps waiting
        entry = companies[cid]
        if entry["status"] == "pending" and entry["domain"] in skip:
            _reject(entry, "already in discovered.csv or excluded")
        elif entry["status"] == "pending" and entry.get("filtered") and not entry["domain"]:
            _reject(entry, "no website domain")
    pool = [cid for cid in pool if companies[cid]["status"] == "pending" and companies[cid].get("filtered")]
    if pool:
        try:
            _count_postings(config, companies, pool)
        except crustdata.OutOfCredits:
            raise
        except crustdata.CrustdataError as exc:  # a recruiter may slip through; the data-team count still runs
            logger.warning("postings count failed (%s); recruiters are not told apart this run", exc)
    kept = 0
    for cid in pool:
        entry = companies[cid]
        if entry["status"] != "pending":
            continue
        if kept >= wanted:
            break
        _affordable(config, PERSON_CREDITS, 1)
        try:
            team = data_team(cid)
        except crustdata.OutOfCredits:
            raise
        except Exception as exc:  # left pending: the next run checks it again
            logger.warning("%s (%s): data team count failed: %s: %s", entry["name"], entry["domain"],
                           type(exc).__name__, exc)
            continue
        entry["facts"]["data_team"] = team
        entry["checked_at"] = date.today().isoformat()
        if team > config.max_data_team:
            _reject(entry, f"{team} people in data roles")
        else:
            entry.update(status="kept", reason="")
            kept += 1
        entry["score"] = score(entry)
        logger.info("%s (%s): %d in data roles: %s", entry["name"], entry["domain"], team, entry["status"])

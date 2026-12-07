"""Job-hunt pipeline: research companies with Exa, score fit with Claude, deliver via Telegram.

    python hunt.py discover [focus]          # suggest companies (name,domain) to research
    python hunt.py discover --early-stage    # early-stage companies with no data team yet (Crustdata, one Exa search)
    python hunt.py run [--dry-run]           # research + score + deliver for companies.csv
    python hunt.py run --research-only       # Exa research only (no Claude, no Telegram)
    python hunt.py run --fiber               # also take open roles from Fiber's jobs database (paid agent runs)
    python hunt.py send [out/<run>]          # send a saved run's notification to Telegram (default: latest)
    python hunt.py monitor-sync              # watch each company in monitors.csv: its job board, or an Exa monitor
    python hunt.py monitor [--dry-run]       # send the suitable new postings the boards and monitors found (Claude)
    python hunt.py outlook-login             # sign in to Outlook once, for `mail` and `chat`
    python hunt.py mail [--dry-run]          # find application confirmations, rejections and interview invites in new email (Claude)
    python hunt.py followup [--dry-run]      # list the applications without a reply for 8 days, and whether each is still open
    python hunt.py news [--dry-run]          # news digest on your [news].topics (Exa + Claude)
    python hunt.py interview-prep <dir>      # prep brief for one interview in interviews/ (Claude)
    python hunt.py interview-review <dir>    # review one interview's transcript (Claude)
    python hunt.py apply-kit <domain>        # application kit for a company's best role: form answers, a note (Claude)
    python hunt.py gmail-login               # sign in to Gmail once, for `chat`
    python hunt.py chat                      # answer Telegram messages: your mail, drafts, news digests (Claude, Exa)
"""

import argparse
import csv
import json
import logging
import os
import re
import sys
import tomllib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import zip_longest
from pathlib import Path

import logfire

from clients import boards, crustdata, exa_client, jev, posthog_client, telegram
from inbox import chat, followup, gmail, mail, mail_labels, outlook
from interview import coaching, interviews
from pipeline import early_stage, kit, monitor, news, research, runs, scoring

logger = logging.getLogger("hunt")
WORKERS = 4
VERDICTS = ("apply", "consider", "stretch", "check_careers", "skip")
OUT_DIR = Path("out")
DEFAULT_DASHBOARD_URL = "http://127.0.0.1:8000"
NOTIFY_VERDICTS = ("apply", "consider", "stretch")


def load_profile(path):
    with open(path, "rb") as f:
        profile = tomllib.load(f)
    search = profile.get("search", {})
    for key in ("roles", "seniority", "work_mode"):
        if not search.get(key):
            sys.exit(f"{path}: [search].{key} is required")
    if "role_source" in search:
        logger.warning("%s: [search].role_source is no longer read; choose Fiber per run with `hunt.py run --fiber` "
                       "or the Fiber option on the dashboard's Runs page", path)
    candidate = profile.setdefault("candidate", {})
    candidate.setdefault("experience", "")
    candidate.setdefault("notes", "")
    candidate.setdefault("location", "")
    candidate.setdefault("gaps", "")
    candidate.setdefault("weak_spots", "")
    cv_file = candidate.get("cv_file")
    if cv_file:
        cv_path = Path(cv_file)
        if not cv_path.is_file():
            sys.exit(f"{path}: [candidate].cv_file {cv_file!r} not found")
        parts = (cv_path.read_text().strip(), candidate["experience"].strip())
        candidate["experience"] = "\n\n".join(p for p in parts if p)
    if not candidate["experience"].strip():
        logger.warning("%s: [candidate].experience is empty; fit is scored on role/location criteria only", path)
    return profile


def load_companies(path):
    """CSV rows of name,domain (extra columns ignored). Blank lines and '#' comments are skipped.

    Domains are normalised (scheme, www. and path dropped, lower-cased) since they name the saved
    result files; a domain with a path or no dot exits, and a repeated domain keeps its first row.
    """
    companies = []
    seen = set()
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.reader(f):
            if not row or row[0].strip().startswith("#"):
                continue
            if len(row) < 2 or not row[0].strip() or not row[1].strip():
                sys.exit(f"{path}: each row needs name,domain; got {row!r}")
            name, domain = row[0].strip(), runs.normalize_domain(row[1])
            if "/" in runs.without_scheme(row[1]).rstrip("/") or "." not in domain:
                sys.exit(f"{path}: {row[1].strip()!r} is not a domain (expected e.g. acme.com); got {row!r}")
            if domain in seen:
                logger.warning("%s: duplicate domain %s (%s); keeping the first row", path, domain, name)
                continue
            seen.add(domain)
            companies.append((name, domain))
    if not companies:
        sys.exit(f"{path}: no companies found")
    return companies


def process_company(name, domain, profile, *, score, fiber=False, known_links=()):
    """Research (and optionally score) one company. Never raises; errors are returned in the result.
    `known_links` are the posting links earlier runs saved for it: they say which job board it posts on."""
    result = {"name": name, "domain": domain}
    try:
        result["research"] = research.research_company(name, domain, profile, fiber=fiber, known_links=known_links)
        if score:
            _score(result, profile)
    except Exception as exc:  # one failing company must not abort the batch
        logger.exception("%s (%s) failed", name, domain)
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def _score(result, profile):
    """Adds the Jev screen (when TYPESAFE_API_KEY is set) and Claude's fit to a result that holds its research."""
    screen = None
    if jev.configured() and result["research"]["content"]["open_roles"]:
        try:
            screen = result["screen"] = scoring.screen_roles(result["research"], profile)
        except Exception as exc:  # the screen only saves Claude tokens: without it Claude scores every role
            logger.warning("%s: Jev screen failed (%s); Claude scores every role", result["name"], exc)
            result["screen"] = {"error": f"{type(exc).__name__}: {exc}"}
    fit, usage = scoring.score_company(result["research"], profile, screen=screen)
    result["fit"] = fit.model_dump()
    result["usage"] = usage


def format_company(result):
    fit = result["fit"]
    lines = [f"[{fit['score']}] {fit['verdict'].upper().replace('_', ' ')}: {result['name']} ({result['domain']})"]
    if fit["best_role_title"]:
        lines.append(f"Role: {fit['best_role_title']}")
        if fit["best_role_url"]:
            lines.append(fit["best_role_url"])
    if fit.get("scope_note"):
        lines.append(f"* Scope: {fit['scope_note']}")
    lines.append(f"Location: {fit['location_assessment']}")
    lines += [f"+ {reason}" for reason in fit["reasons"]]
    lines += [f"- {concern}" for concern in fit["concerns"]]
    if fit.get("gap_note"):
        lines.append(f"Gap: {fit['gap_note']}")
    lines += [f"Build: {idea}" for idea in fit.get("proof_ideas", [])]
    lines.append(f"Next: {fit['next_step']}")
    lines += _listing_lines(result)
    lines += _warning_lines(result)
    return "\n".join(lines)


def _listing_lines(result):
    """A line per posting the research saw only on a third-party site (a lead, not a posting), or nothing."""
    listings = (result.get("research") or {}).get("third_party_roles") or []
    return [f"third-party listing: {listing['title']} | {listing['url']}" for listing in listings]


def _warning_lines(result):
    """A 'warnings:' line for the research warnings (e.g. a failed ATS fallback search), or nothing."""
    warnings = (result.get("research") or {}).get("warnings") or []
    return [f"warnings: {'; '.join(warnings)}"] if warnings else []


def _by_verdict(results):
    scored = sorted((r for r in results if "fit" in r), key=lambda r: r["fit"]["score"], reverse=True)
    return {v: [r for r in scored if r["fit"]["verdict"] == v] for v in VERDICTS}


def _header(results, by_verdict, date=None):
    errors = sum("error" in r for r in results)
    return (
        f"Job hunt digest {date or datetime.now():%Y-%m-%d} | {len(results)} companies | "
        f"{len(by_verdict['apply'])} apply, {len(by_verdict['consider'])} consider, {len(by_verdict['stretch'])} stretch, "
        f"{len(by_verdict['check_careers'])} check careers, {len(by_verdict['skip'])} skip, {errors} errors"
    )


def build_digest(results):
    """Returns text blocks: header, apply/consider by score, stretch roles, check-careers leads, skipped, errors."""
    by_verdict = _by_verdict(results)
    shortlist = sorted(by_verdict["apply"] + by_verdict["consider"], key=lambda r: r["fit"]["score"], reverse=True)
    skipped = by_verdict["skip"]
    errors = [r for r in results if "error" in r]

    blocks = [_header(results, by_verdict)]
    blocks += [format_company(r) for r in shortlist + by_verdict["stretch"] + by_verdict["check_careers"]]
    if skipped:
        blocks.append(
            "Skipped:\n"
            + "\n".join(
                f"- {r['name']} [{r['fit']['score']}]: {r['fit']['concerns'][0] if r['fit']['concerns'] else 'no fit'}"
                for r in skipped
            )
        )
    if errors:
        blocks.append("Errors:\n" + "\n".join(f"- {r['name']}: {r['error']}" for r in errors))
    return blocks


def build_notification(results, *, date=None):
    """Short Telegram text blocks: header, one entry per apply/consider/stretch role, failures, dashboard link.

    The full reasoning lives in the dashboard; each entry keeps the posting URL so it works away from the laptop.
    `date` is the run's date (defaults to today; `send` passes the saved run's).
    """
    by_verdict = _by_verdict(results)
    blocks = [_header(results, by_verdict, date)]
    for verdict in NOTIFY_VERDICTS:
        for r in by_verdict[verdict]:
            fit = r["fit"]
            line = f"[{fit['score']}] {verdict.upper()} {r['name']}: {fit['best_role_title'] or 'no role title'}"
            blocks.append(f"{line}\n{fit['best_role_url']}" if fit["best_role_url"] else line)
    failed = [r["name"] for r in results if "error" in r]
    if failed:
        blocks.append(f"Failed: {', '.join(failed)}")
    blocks.append(f"Dashboard: {dashboard_url()}")
    return blocks


def dashboard_url():
    """DASHBOARD_URL, else the Railway service's public domain (Railway sets RAILWAY_PUBLIC_DOMAIN), else local."""
    if os.environ.get("DASHBOARD_URL"):
        return os.environ["DASHBOARD_URL"]
    domain = os.environ.get("RAILWAY_PUBLIC_DOMAIN")
    return f"https://{domain}" if domain else DEFAULT_DASHBOARD_URL


def _tokens(results):
    return {
        "input_tokens": sum(r.get("usage", {}).get("input_tokens", 0) for r in results),
        "output_tokens": sum(r.get("usage", {}).get("output_tokens", 0) for r in results),
    }


def save_results(results, *, mode, fiber, started_at):
    """Writes out/<timestamp>/<domain>.json per company plus the MANIFEST (mode, Fiber, times, counts, costs)."""
    saved_at = datetime.now()
    run_dir = OUT_DIR / saved_at.strftime("%Y%m%d-%H%M%S")
    run_dir.mkdir(parents=True, exist_ok=True)
    for result in results:
        (run_dir / f"{result['domain']}.json").write_text(json.dumps(result, indent=2))
    manifest = {
        "mode": mode,
        "fiber": fiber,
        "started_at": started_at.isoformat(timespec="seconds"),
        "saved_at": saved_at.isoformat(timespec="seconds"),
        "companies": len(results),
        "errors": sum("error" in r for r in results),
        "exa": exa_client.cost_summary(),
        "claude": {"model": os.environ.get("SCORING_MODEL", scoring.DEFAULT_MODEL), **_tokens(results)}
        if mode != "research_only"
        else None,
        "jev": jev.usage_summary() if mode != "research_only" and jev.configured() else None,
    }
    (run_dir / runs.MANIFEST).write_text(json.dumps(manifest, indent=2))
    return run_dir


def log_costs(results, *, score):
    summary = exa_client.cost_summary()
    tokens = _tokens(results)
    print(
        f"\nExa: {summary['requests']} requests, ${summary['dollars']:.4f}"
        f" | Claude: {tokens['input_tokens']} input / {tokens['output_tokens']} output tokens"
        + (f" | {jev.summary_line()}" if score and jev.configured() else "")
    )


def cmd_run(args):
    profile = load_profile(args.profile)
    companies = load_companies(args.companies)
    score = not args.research_only
    deliver = not (args.dry_run or args.research_only)

    # Fail before spending anything.
    _require_exa()
    if score and not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit("ANTHROPIC_API_KEY is not set. Add it to .env (or use --research-only).")
    if deliver and not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env (or use --dry-run).")
    if score and not jev.configured():
        print("TYPESAFE_API_KEY is not set: Claude scores every open role (no Jev screen).")
    if args.fiber:
        print("Open roles also come from Fiber's jobs database: one Exa agent run per verified company whose job "
              "board has no public feed, about $0.09 to $0.40 each on top of the usual research.")

    started_at = datetime.now()
    saved = runs.saved_postings(OUT_DIR)
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        try:
            results = list(pool.map(
                lambda c: process_company(*c, profile, score=score, fiber=args.fiber,
                                          known_links=saved.get(c[1], {}).get("links", ())),
                companies,
            ))
        except KeyboardInterrupt:
            exa_client.stop_agent_runs()  # Ctrl-C does not reach the workers: their agent runs would be billed on
            raise
    mode = "research_only" if args.research_only else "deliver" if deliver else "dry_run"
    run_dir = save_results(results, mode=mode, fiber=args.fiber, started_at=started_at)
    print(f"Saved raw results to {run_dir}/")

    if args.research_only:
        for r in results:
            if "error" in r:
                print(f"\n{r['name']}: ERROR {r['error']}")
                continue
            c = r["research"]["content"]
            print(f"\n{r['name']} ({r['domain']}) verified={c['identity_verified']}: {c['business_summary']}")
            print(f"  roles: {len(c['open_roles'])} (source: {r['research']['role_source']})")
            for role in c["open_roles"]:
                print(f"  - {role['title']} | {role['location']} | {role['remote_or_relocation']} | {role['url']}")
            for line in _listing_lines(r) + _warning_lines(r):
                print(f"  {line}")
    elif deliver:
        messages = telegram.pack_blocks(build_notification(results))
        for message in messages:
            telegram.send(message)
        print(f"Sent {len(messages)} Telegram message(s)")
    else:
        print("\n\n".join(build_digest(results)))

    log_costs(results, score=score)
    return 1 if any("error" in r for r in results) else 0


HISTORY_FIELDS = ["discovered_at", "name", "domain", "why", "focus"]


def history_domains(path):
    """The normalised domains of the history CSV (discovered.csv); none when it does not exist yet."""
    path = Path(path)
    if not path.exists():
        return set()
    with open(path, newline="", encoding="utf-8-sig") as f:
        return {runs.normalize_domain(row["domain"]) for row in csv.DictReader(f) if row.get("domain")}


def append_history(path, discovered, focus, *, limit=None):
    """Append (name, domain, why) rows whose domain is not yet in the history CSV.

    Duplicates within `discovered` are dropped; at most `limit` new rows are kept. Returns the new rows.
    """
    path = Path(path)
    seen = history_domains(path)
    new = []
    for name, domain, why in discovered:
        if limit is not None and len(new) >= limit:
            break
        if domain not in seen:
            seen.add(domain)
            new.append((name, domain, why))
    if new:
        write_header = not path.exists() or path.stat().st_size == 0
        stamp = datetime.now().isoformat(timespec="seconds")
        with open(path, "a", newline="") as f:
            writer = csv.writer(f)
            if write_header:
                writer.writerow(HISTORY_FIELDS)
            for name, domain, why in new:
                writer.writerow([stamp, name, domain, why, focus])
    return new


EXCLUDED_DOMAINS = {"linkedin.com", "indeed.com", "glassdoor.com", "wellfound.com", "ziprecruiter.com"}
ANONYMOUS_NAME = re.compile(r"\b(undisclosed|confidential|anonymous)\b", re.IGNORECASE)
DISCOVERY_SYSTEM_PROMPT = (
    "Only include real operating companies with a verifiable primary company website (not a free-hosting "
    "subdomain, recruitment agency or job board) and evidence of current hiring. One entry per company."
)


def discovery_queries(profile, focus):
    """One auto search per target role plus one deep search over all roles: [(label, query, type)].

    A single search yields few companies (the structured answer covers only well-evidenced ones), so the
    union of several differently-angled searches is used.
    """
    search = profile["search"]
    seniority = " or ".join(search["seniority"])
    location = profile["candidate"].get("location", "").strip()
    location_clause = (
        f" Prefer companies that hire remotely across Europe (candidate is in {location}) or offer relocation."
        if location
        else ""
    )
    suffix = f"{search['work_mode']}{location_clause} {focus}".strip()
    queries = [
        (role, f"Companies currently hiring a {seniority} {role}. {suffix}", "auto") for role in search["roles"]
    ]
    queries.append(
        ("all roles (deep)", f"Companies currently hiring {seniority}-level {', '.join(search['roles'])}. {suffix}", "deep")
    )
    return queries


def run_discovery_query(query, search_type, limit):
    schema = {
        "type": "object",
        "properties": {
            "companies": {
                "type": "array",
                "maxItems": limit,
                "items": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "domain": {"type": "string", "description": "Primary website domain, e.g. ramp.com"},
                        "why": {"type": "string", "description": "One sentence: why this company matches"},
                    },
                    "required": ["name", "domain", "why"],
                },
            }
        },
        "required": ["companies"],
    }
    response = exa_client.search_structured(
        query,
        schema,
        type=search_type,
        system_prompt=DISCOVERY_SYSTEM_PROMPT,
        num_results=min(100, limit + 10),  # one result rarely yields one company
    )
    if response.output is None or not isinstance(response.output.content, dict):
        raise RuntimeError("Exa returned no structured output")
    rows = []
    for company in response.output.content["companies"]:
        name, domain = company["name"].strip(), runs.normalize_domain(company["domain"])
        if "." in domain and domain not in EXCLUDED_DOMAINS and not ANONYMOUS_NAME.search(name):
            rows.append((name, domain, company["why"].strip()))
    return rows


def _run_date(run_dir):
    """When the run was saved: the manifest's saved_at, else the folder name (older runs had no manifest), else today
    (a hand-picked --run-dir). A manifest or saved_at that cannot be read falls through to the next source."""
    try:
        return datetime.fromisoformat((runs.load_manifest(run_dir) or {}).get("saved_at"))
    except (OSError, ValueError, TypeError, AttributeError):  # unreadable, corrupt or non-object manifest; bad saved_at
        pass
    try:
        return datetime.strptime(run_dir.name, "%Y%m%d-%H%M%S")
    except ValueError:
        return datetime.now()


def cmd_discover(args):
    if args.early_stage:
        return discover_early_stage(args)
    _require_exa()
    profile = load_profile(args.profile)
    queries = discovery_queries(profile, args.focus)

    def run_one(item):
        label, query, search_type = item
        try:
            rows = run_discovery_query(query, search_type, args.limit)
            logger.info("discovery [%s]: %d companies", label, len(rows))
            return rows
        except Exception as exc:  # one failing query must not lose the others
            logger.error("discovery [%s] failed: %s: %s", label, type(exc).__name__, exc)
            return None

    with ThreadPoolExecutor(max_workers=len(queries)) as pool:
        results = list(pool.map(run_one, queries))
    if all(r is None for r in results):
        sys.exit("All discovery searches failed")

    exclude = {runs.normalize_domain(d) for d in profile["search"].get("exclude_domains", [])}
    # Round-robin across queries so the limit does not favour the first role.
    merged = [
        row
        for group in zip_longest(*(r or [] for r in results))
        for row in group
        if row and row[1] not in exclude
    ]
    new = append_history(args.history, merged, args.focus, limit=args.limit)
    writer = csv.writer(sys.stdout)
    for row in new:
        writer.writerow(row)
    logger.info(
        "%d unique candidates, %d new saved to %s (limit %d)",
        len({d for _, d, _ in merged}),
        len(new),
        args.history,
        args.limit,
    )
    return 0


def discover_early_stage(args):
    """`discover --early-stage`: pipeline/early_stage.py finds and checks the companies; new ones are appended to the
    history CSV and printed as name,domain,why rows, like discover's."""
    _require_crustdata()
    profile = load_profile(args.profile)
    try:
        config = early_stage.load_config(profile)
    except ValueError as exc:
        sys.exit(f"{args.profile}: {exc}")
    try:
        state = early_stage.load_state(args.state)
    except (OSError, ValueError) as exc:  # read as empty, it would buy every post and check again
        sys.exit(f"{args.state} cannot be read ({type(exc).__name__}: {exc}); fix or move it first")
    skip = history_domains(args.history) | {
        runs.normalize_domain(d) for d in profile["search"].get("exclude_domains", [])}
    left = crustdata.balance()
    logger.info("Crustdata: %s credits left; this run spends at most %g ([early_stage].max_credits)",
                "unknown" if left is None else f"{left:.2f}", config.max_credits)
    try:
        leads = early_stage.discover(profile, config, state, focus=args.focus, limit=args.limit, skip_domains=skip)
    except RuntimeError as exc:
        sys.exit(str(exc))
    finally:  # what was paid for is kept, whatever happens after
        early_stage.save_state(args.state, state)
    new = append_history(args.history, [(lead.name, lead.domain, lead.why) for lead in leads], args.focus,
                         limit=args.limit)
    writer = csv.writer(sys.stdout)
    for row in new:
        writer.writerow(row)
    exa = exa_client.cost_summary()
    logger.info("%d new saved to %s (limit %d). %s%s", len(new), args.history, args.limit, crustdata.summary_line(),
                f" | Exa: {exa['requests']} requests, ${exa['dollars']:.4f}" if exa["requests"] else "")
    return 0


def cmd_send(args):
    if args.run_dir:
        run_dir = Path(args.run_dir)
    else:
        saved = runs.run_dirs(OUT_DIR)
        if not saved:
            sys.exit(f"No saved runs in {OUT_DIR}/")
        run_dir = saved[-1]
    results = runs.load_results(run_dir)
    if not any("fit" in r for r in results):
        sys.exit(f"{run_dir}: no scored results (was it a --research-only run?)")
    if not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env.")
    messages = telegram.pack_blocks(build_notification(results, date=_run_date(run_dir)))
    for message in messages:
        telegram.send(message)
    print(f"Sent {len(messages)} Telegram message(s) from {run_dir}/")
    return 0


def cmd_monitor_sync(args):
    profile = load_profile(args.profile)
    if profile.get("monitor", {}).get("companies"):  # a sync on monitors.csv alone would delete these monitors
        sys.exit(f"{args.profile}: [monitor].companies is no longer read. Move each company to {args.companies} as a "
                 "name,domain row, then delete the list from the profile. Nothing was changed on Exa.")
    state = _monitor_state(args.state)
    if state["monitors"] and not Path(args.companies).exists():
        sys.exit(f"{args.companies} not found, and {len(state['monitors'])} monitor(s) of this folder run on Exa: "
                 "create it with a name,domain row per company to keep (an empty file deletes them all).")
    try:
        companies = runs.read_monitors(args.companies)
    except ValueError as exc:
        sys.exit(f"{args.companies}: {exc}")
    if not companies and not state["monitors"] and "folder" not in state:
        sys.exit(f"{args.companies}: no companies listed")
    # With nothing listed and a folder id, the sync still runs: a monitor whose create lost its reply may be left.
    saved = runs.saved_postings(OUT_DIR)
    on_board = {}  # the companies whose job board has a public feed: read from it, with no monitor
    unread = []  # the companies whose board did not answer: nothing is decided from that
    for name, domain in companies:
        found, failed = monitor.board(name, domain, state["monitors"].get(domain), saved.get(domain, {}).get("links", ()))
        if found:
            on_board[domain] = found
        if failed:
            unread.append(f"{name} ({domain})")
    try:
        # only a company that gets a monitor needs the address; deleting the last ones needs none
        needs_monitor = any(domain not in on_board for _, domain in companies)
        webhook = monitor.webhook_url(dashboard_url()) if needs_monitor else None
    except ValueError as exc:
        sys.exit(str(exc))
    _require_exa()

    lines, problems = monitor.sync(companies, profile, webhook, state, lambda: monitor.save_state(args.state, state),
                                   on_board)
    for line in lines:
        print(line)
    for company in unread:
        print(f"{company}: a job board of its did not answer, so nothing was decided from it; the next sync reads it again")
    for problem in problems:
        logger.warning("monitor-sync: %s", problem)
    on_exa = sum(bool(entry.get("id")) for entry in state["monitors"].values())
    summary = []
    if on_exa:
        summary.append(f"{on_exa} monitor(s). Exa runs each every {monitor.PERIOD} and bills "
                       f"${monitor.RUN_DOLLARS} a run; `python hunt.py monitor` reads what they find.")
    if len(state["monitors"]) > on_exa:
        summary.append(f"{len(state['monitors']) - on_exa} company(ies) read from their job board, free; "
                       "`python hunt.py monitor` reads what they list.")
    print("\n" + ("\n".join(summary) or f"No monitors: {args.companies} lists none."))
    return 1 if problems else 0


def _monitor_state(path):
    try:
        return monitor.load_state(path)
    except ValueError as exc:
        sys.exit(f"{path}: {exc}. Fix the file by hand: without it `python hunt.py monitor-sync` starts over with new "
                 "monitors and leaves the old ones running on Exa.")


def judge_posting(found, profile):
    """Screen and score one posting a monitor found (a research with that one open role). Never raises; an error
    is returned in the result."""
    result = {"name": found["name"], "domain": found["domain"], "research": found}
    try:
        _score(result, profile)
    except Exception as exc:  # one failing posting must not lose the others
        logger.exception("%s: scoring %s failed", found["name"], found["content"]["open_roles"][0]["title"])
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def cmd_monitor(args):
    profile = load_profile(args.profile)
    state = _monitor_state(args.state)
    if not state["monitors"]:
        sys.exit(f"{args.state}: no monitors yet. Add a company with New monitor on the dashboard's Runs page, or "
                 f"list companies in {runs.MONITORS} and run `python hunt.py monitor-sync`.")
    if any(entry.get("id") for entry in state["monitors"].values()):
        _require_exa()
    _require_claude()
    if not args.dry_run and not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env (or use --dry-run).")
    if not jev.configured():
        print("TYPESAFE_API_KEY is not set: Claude scores every new posting (no Jev screen).")

    results, problems, unreadable = [], [], 0
    for domain, entry in state["monitors"].items():
        try:
            if entry.get("board"):
                found, run_problems = monitor.board_findings(domain, entry, profile)
                dead, progress = [], None
                unreadable += bool(run_problems)  # a board has no partial answer: it was read or it was not
            else:
                found, dead, progress, run_problems = monitor.findings(domain, entry)
        except Exception as exc:  # one monitor that cannot be read must not stop the others
            problems.append(f"{entry['name']}: {type(exc).__name__}: {exc}")
            unreadable += 1
            continue
        judged = [judge_posting(posting, profile) for posting in found]
        problems += [f"{entry['name']}: {problem}" for problem in run_problems]
        for closed in dead:
            print(f"{entry['name']}: closed already: {closed['title']} | {closed['url']}")
        again = monitor.remember(entry, judged, dead)
        for result in judged:
            if "error" in result:
                given_up = "" if any(result is one for one in again) else f"; given up after {monitor.MAX_TRIES} checks"
                title = result["research"]["content"]["open_roles"][0]["title"]
                problems.append(f"{entry['name']}: {title}: {result['error']}{given_up}")
        # A posting to be scored again keeps the last run read where it was: its run is read again by the next check.
        if progress is not None:
            monitor.advance(entry, progress, hold=bool(again))
        results += judged
    for problem in problems:
        logger.warning("monitor: %s", problem)

    scored = sorted((r for r in results if "fit" in r), key=lambda r: r["fit"]["score"], reverse=True)
    suitable = [r for r in scored if r["fit"]["verdict"] in NOTIFY_VERDICTS]
    read = len(state["monitors"]) - unreadable
    if not scored:
        print(f"No new postings from {read}/{len(state['monitors'])} monitor(s).")
    else:
        print("\n\n".join(format_company(r) for r in scored))
        print(f"\n{len(suitable)} of {len(scored)} new posting(s) from {read}/{len(state['monitors'])} monitor(s) "
              "are worth a look.")
    if suitable:
        message = monitor.format_message(suitable, problems)
        if args.dry_run:
            print(f"\n{message}")
        else:
            for part in telegram.pack_blocks([message]):
                telegram.send(part)
            print(f"Sent {len(suitable)} new posting(s) to Telegram.")
    if not args.dry_run:
        monitor.save_state(args.state, state)  # only after a successful send, so a failed send is judged again
    log_costs(results, score=True)
    return 1 if problems else 0


def cmd_outlook_login(args):
    if not outlook.configured():
        sys.exit("OUTLOOK_CLIENT_ID is not set. Add it to .env (see inbox/README.md, Email updates).")
    try:
        outlook.login(args.token)
    except outlook.AuthError as exc:
        sys.exit(f"Outlook {exc}")
    print(f"Signed in. Saved the Outlook sign-in to {args.token} (keep it private; on Railway, upload it to the volume).")
    return 0


def cmd_gmail_login(args):
    if not gmail.configured():
        sys.exit("GMAIL_CLIENT_ID / GMAIL_CLIENT_SECRET are not set. Add them to .env "
                 "(see inbox/README.md, Chat with your mail).")
    try:
        gmail.login(args.token)
    except gmail.AuthError as exc:
        sys.exit(f"Gmail {exc}")
    print(f"Signed in. Saved the Gmail sign-in to {args.token} (keep it private; on Railway, upload it to the volume).")
    return 0


def cmd_chat(args):
    _require_claude()
    if not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env.")
    mailboxes = chat.Mailboxes(news=chat.News(state=args.news_state))
    for name, module, path in (("outlook", outlook, args.outlook_token), ("gmail", gmail, args.gmail_token)):
        if not module.configured():
            continue
        if not Path(path).exists():
            sys.exit(f"{name.capitalize()} is set up but not signed in ({path} is missing): run `python hunt.py {name}-login`.")
        setattr(mailboxes, f"{name}_token", path)
    if not mailboxes.accounts():
        sys.exit("No mailbox is set up: set OUTLOOK_CLIENT_ID or GMAIL_CLIENT_ID / GMAIL_CLIENT_SECRET in .env "
                 "(see inbox/README.md, Chat with your mail).")
    if not exa_client.configured():
        mailboxes.news.off = "EXA_API_KEY is not set"
    else:
        try:
            mailboxes.news.profile = load_profile(args.profile)  # the target roles and [news].topics of a news digest
        except (SystemExit, Exception) as exc:  # load_profile exits on a profile it rejects; the mail chat starts anyway
            why = exc if isinstance(exc, SystemExit) else f"{type(exc).__name__}: {exc}"
            mailboxes.news.off = f"{args.profile} cannot be used ({why})"
    if mailboxes.news.profile is None:  # the mail chat must not go down with the profile
        logger.warning("news digests are off: %s", mailboxes.news.off)
    if os.environ.get("LOGFIRE_TOKEN"):
        # Traces of each answer without its text (chat.build_agent). Nothing else is instrumented: Logfire never
        # scrubs Claude's messages, and request URLs carry the Telegram bot token and mail search terms.
        logfire.configure(service_name="chat", console=False)
    try:
        chat.serve(chat.build_agent(), mailboxes)
    except KeyboardInterrupt:
        pass
    return 0


def cmd_mail(args):
    if not outlook.configured():
        sys.exit("OUTLOOK_CLIENT_ID is not set. Add it to .env (see inbox/README.md, Email updates).")
    _require_claude()
    if not args.dry_run and not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env (or use --dry-run).")

    state = mail.load_state(args.state)
    started = datetime.now(timezone.utc)
    since = mail.since(state, started, days=args.days)
    try:
        messages, resume = outlook.messages(outlook.access_token(args.token), since)
    except outlook.AuthError as exc:
        sys.exit(f"Outlook: {exc}")
    read_until = started
    if resume is not None:  # more mail than one check reads: the next check continues where this one stopped
        read_until = min(started, resume + mail.OVERLAP)
        logger.warning("more than %d emails in a folder since %s; the next check reads on from %s", outlook.MAX_MESSAGES,
                       f"{since.astimezone():%Y-%m-%d %H:%M}", f"{resume.astimezone():%Y-%m-%d %H:%M}")
    seen = state.get("seen", {})
    new = [m for m in messages if m["id"] not in seen]
    candidates = [m for m in new if mail.likely(m)]
    print(f"Checked {len(new)} new email(s) since {since.astimezone():%Y-%m-%d %H:%M}: "
          f"{len(candidates)} look like application email.")

    for_claude, dropped = candidates, []
    if candidates and jev.configured():
        for_claude, dropped = mail_labels.screen(candidates)
        print(f"Jev: {len(dropped)} clearly not about an application; Claude labels {len(for_claude)}.")
        for m in dropped:
            print(f"- other (Jev, confidence {m['jev_confidence']:.2f}): {m['from_address']} {m['subject']!r}")
    elif candidates:
        print("TYPESAFE_API_KEY is not set: Claude labels every one.")
    events, usage, problems, unanswered = (mail_labels.label(for_claude) if for_claude
                                           else ([], {"input_tokens": 0, "output_tokens": 0}, [], []))
    for p in problems:
        print(f"Claude failed on {p}; those emails are labelled again next time.")
    for e in events:
        role = f" · {e['role']}" if e["role"] else ""
        print(f"- {e['outcome']}: {e['company'] or e['from']}{role} ({e['received_at'][:16].replace('T', ' ')})"
              f" {e['summary']}")
    updates = [e for e in events if e["outcome"] in mail.SUGGESTED_STATUS]
    if args.dry_run:
        if updates:
            print("\n" + mail.format_message(updates, dashboard_url()))
    else:
        if updates:
            path = mail.save_updates(".", updates, since=since.isoformat(timespec="seconds"), emails_checked=len(new),
                                     screened_out=len(dropped), labelled=len(events),
                                     model=os.environ.get("SCORING_MODEL", scoring.DEFAULT_MODEL), usage=usage,
                                     jev=jev.usage_summary() if jev.configured() else None)
            print(f"Saved {len(updates)} update(s) to {path}")
            for part in telegram.pack_blocks([mail.format_message(updates, dashboard_url())]):
                telegram.send(part)
            print(f"Sent {len(updates)} email update(s) to Telegram.")
        # Only after a successful send, so a failed send is labelled and sent again next time.
        labelled, skipped = {e["id"] for e in events}, {m["id"] for m in unanswered}
        new_state, given_up = mail.next_state(state, read_until, labelled | {m["id"] for m in dropped},
                                              [m for m in for_claude if m["id"] not in labelled | skipped], unanswered)
        if len(labelled) < len(for_claude):
            logger.warning("Claude returned no label for %d email(s); %d will be labelled again next time",
                           len(for_claude) - len(labelled), len(for_claude) - len(labelled) - len(given_up))
        for m in given_up:
            logger.warning("giving up on %r from %s after %d checks without a label", m["subject"],
                           m["from_address"], mail.MAX_TRIES)
        mail.save_state(args.state, new_state)
    print(f"\nClaude: {usage['input_tokens']} input / {usage['output_tokens']} output tokens"
          + (f" | {jev.summary_line()}" if jev.configured() else ""))
    return 1 if problems else 0


def cmd_followup(args):
    if not Path(args.db).exists():
        print(f"{args.db}: nothing is tracked yet. Set an application's status to Applied on the dashboard first.")
        return 0
    if not args.dry_run and not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env (or use --dry-run).")
    try:
        state = followup.load_state(args.state)
    except ValueError as exc:
        sys.exit(f"{args.state}: {exc}. Fix it, or delete it: every waiting application is then reported once more.")
    now = datetime.now()
    try:
        applications = followup.applications(args.db)
    except ValueError as exc:
        sys.exit(f"{args.db}: {exc}")
    waiting = followup.waiting(applications, followup.replies("."), state["nudged"], now)
    if not waiting:
        print(f"No application has waited {followup.SILENT_DAYS} days for a reply.")
        return 0
    groups = followup.check(waiting)
    message = followup.format_message(groups, dashboard_url())
    if args.dry_run:
        print(message)
        return 0
    for part in telegram.pack_blocks([message]):
        telegram.send(part)
    print(f"Sent {len(waiting)} follow-up(s) to Telegram.")
    followup.record(state, groups, now)
    followup.save_state(args.state, state)  # only after a successful send, so a failed send is reported again
    return 0


def cmd_news(args):
    profile = load_profile(args.profile)
    try:
        topics = news.load_config(profile)
    except ValueError as exc:
        sys.exit(f"{args.profile}: {exc}")
    _require_exa()
    _require_claude()
    if not args.dry_run and not telegram.configured():
        sys.exit("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID are not set. Add them to .env (or use --dry-run).")

    state = news.load_state(args.state)
    articles, problems = news.search(topics, state, days=args.days)
    usage = {"input_tokens": 0, "output_tokens": 0}
    if not articles:
        print(f"No new articles on {len(topics) - len(problems)}/{len(topics)} topic(s).")
    else:
        relevant = articles
        if jev.configured():
            relevant, dropped = news.screen(articles, profile, topics)
            print(f"Jev: {len(dropped)} of {len(articles)} new article(s) not relevant; Claude reads {len(relevant)}.")
            for a in dropped:
                print(f"- dropped (Jev, relevance {a['jev_relevance']:.2f}): {a['title']} ({a['source']})")
        overview, picks, usage = news.digest(relevant, profile, topics) if relevant else ("", [], usage)
        if not picks:
            print(f"None of {len(articles)} new article(s) was worth sending.")
        else:
            message = news.format_message(overview, picks, problems)
            if args.dry_run:
                print(message)
            else:
                for part in telegram.pack_blocks([message]):
                    telegram.send(part)
                print(f"Sent a digest of {len(picks)} of {len(articles)} new article(s) to Telegram.")
        if not args.dry_run:
            news.record(args.state, articles)  # after the send, so failures retry
    summary = exa_client.cost_summary()
    print(f"\nExa: {summary['requests']} requests, ${summary['dollars']:.4f}"
          f" | Claude: {usage['input_tokens']} input / {usage['output_tokens']} output tokens"
          + (f" | {jev.summary_line()}" if jev.configured() else ""))
    return 1 if problems else 0


POSTING_CHARS = 8000  # posting text sent to the interview prep and the application kit


def _interview_dir(arg):
    path = Path(arg)
    interview = interviews.load_json(path, interviews.INTERVIEW)
    if interview is None:
        sys.exit(f"{path}: no {interviews.INTERVIEW} (create the interview on the dashboard's Interviews page)")
    return path, interview


def _require_claude():
    if not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit("ANTHROPIC_API_KEY is not set. Add it to .env.")


def _require_exa():
    if not exa_client.configured():
        sys.exit("EXA_API_KEY is not set. Add it to .env.")


def _require_crustdata():
    if not crustdata.configured():
        sys.exit("CRUSTDATA_API_KEY is not set. Add it to .env (a key from https://crustdata.com).")


def fetch_posting(url):
    """Posting text from Exa (about $0.001), or "" when it cannot be fetched."""
    try:
        response = exa_client.contents([url], highlights=False, text={"max_characters": POSTING_CHARS})
    except Exception as exc:
        logger.warning("fetching the posting failed (%s: %s); preparing without it", type(exc).__name__, exc)
        return ""
    return next(((r.text or "").strip() for r in response.results if (r.text or "").strip()), "")


def _saved_runs():
    """Each saved run with its results, newest first: (run_dir, results). A run that cannot be read (one still being
    written) is passed by."""
    for run_dir in reversed(runs.run_dirs(OUT_DIR)):
        try:
            yield run_dir, runs.load_results(run_dir)
        except (OSError, ValueError):
            continue


def company_notes(domain):
    """What earlier runs found about the company: summary, signals and the fit judgement, or None."""
    if not domain:
        return None
    for run_dir, results in _saved_runs():
        for r in results:
            if r.get("domain") == domain and "research" in r:
                content, fit = r["research"].get("content", {}), r.get("fit") or {}
                return {
                    "business_summary": content.get("business_summary"),
                    "signals": content.get("signals"),
                    "fit_reasons": fit.get("reasons", []),
                    "fit_concerns": fit.get("concerns", []),
                    "scope_note": fit.get("scope_note", ""),
                    "gap_note": fit.get("gap_note", ""),
                    "researched_in_run": run_dir.name,
                }
    return None


def cmd_interview_prep(args):
    profile = load_profile(args.profile)
    path, interview = _interview_dir(args.interview)
    _require_claude()
    posting, source = interview.get("posting_text", ""), "pasted"
    if not posting and interview.get("posting_url"):
        _require_exa()
        posting, source = fetch_posting(interview["posting_url"]), "fetched"
    posting = posting[:POSTING_CHARS * 2]
    lessons = interviews.past_reviews(".", exclude=path.name)  # hunt.py runs in the data folder
    prep, usage = coaching.prepare(interview, posting, profile, company_notes(interview.get("domain")), lessons)
    interviews.save_json(path, interviews.PREP, {
        "created_at": interviews.now(),
        "model": os.environ.get("SCORING_MODEL", scoring.DEFAULT_MODEL),
        "usage": usage,
        "posting_source": source if posting else "none",
        "posting_text": posting,
        "lessons_from": [lesson["id"] for lesson in lessons],
        "prep": prep.model_dump(),
    })
    print(f"Saved interview prep to {path / interviews.PREP}")
    print(f"\nPositioning: {prep.positioning}")
    summary = exa_client.cost_summary()
    print(f"\nExa: {summary['requests']} requests, ${summary['dollars']:.4f}"
          f" | Claude: {usage['input_tokens']} input / {usage['output_tokens']} output tokens")
    return 0


def cmd_interview_review(args):
    profile = load_profile(args.profile)
    path, interview = _interview_dir(args.interview)
    transcript = interviews.load_json(path, interviews.TRANSCRIPT)
    if transcript is None:
        sys.exit(f"{path}: no transcript; upload one on the interview's page")
    if transcript.get("me") is None:
        sys.exit(f"{path}: choose which speaker is you on the interview's page first")
    _require_claude()
    prep_file = interviews.load_json(path, interviews.PREP) or {}
    posting = interview.get("posting_text") or prep_file.get("posting_text", "")
    metrics = interviews.metrics(transcript, interview["language"])
    result, usage = coaching.review(interview, transcript, metrics, prep_file.get("prep"), posting, profile)
    interviews.save_json(path, interviews.REVIEW, {
        "created_at": interviews.now(),
        "model": os.environ.get("SCORING_MODEL", scoring.DEFAULT_MODEL),
        "usage": usage,
        "transcript_uploaded_at": transcript["uploaded_at"],
        "metrics": metrics,
        "review": result.model_dump(),
    })
    print(f"Saved interview review to {path / interviews.REVIEW}")
    print(f"\n{result.summary}")
    print(f"\nClaude: {usage['input_tokens']} input / {usage['output_tokens']} output tokens")
    return 0


def _scored_posting(domain):
    """The company's newest saved result whose fit names a best role with a posting link: (result, run), or None."""
    for run_dir, results in _saved_runs():
        for r in results:
            best = (r.get("fit") or {}).get("best_role_url")
            if runs.normalize_domain(str(r.get("domain") or "")) == domain and isinstance(best, str) and best.strip():
                return r, run_dir.name
    return None


def _same_posting(url, link):
    """True when `link`, a saved role's or a job board's, points at the posting `url` does (research.is_listed)."""
    try:
        return isinstance(link, str) and bool(link) and research.is_listed(url, [{"url": link}])
    except ValueError:  # a saved link that is no URL at all
        return False


def cmd_apply_kit(args):
    profile = load_profile(args.profile)
    _require_claude()
    domain = runs.normalize_domain(args.domain)
    try:
        runs.kit_path(".", domain)  # hunt.py runs in the data folder
    except ValueError as exc:
        sys.exit(str(exc))
    found = _scored_posting(domain)
    if found is None:
        sys.exit(f"No saved result for {domain} names a best role with a posting link. Run it first: add it to "
                 "companies.csv and use `python hunt.py run`, or Re-run on its dashboard page.")
    result, run = found
    fit, name = result["fit"], str(result.get("name") or domain)
    # The link is kept as the fit spells it: the dashboard tracks the posting by that spelling, and tells by it
    # whether a kit is for the company's current best role.
    link = fit["best_role_url"].strip()
    open_roles = ((result.get("research") or {}).get("content") or {}).get("open_roles") or []
    role = next((r for r in open_roles if isinstance(r, dict) and _same_posting(link, r.get("url"))), {})
    title = " ".join(str(role.get("title") or fit.get("best_role_title") or "").split())

    # Posting text, from the cheapest source that has it: the saved run, the company's job board (free), Exa.
    links = (runs.saved_postings(OUT_DIR).get(domain) or {}).get("links") or []
    job_boards = research.company_boards(name, domain, links)
    posting, source = str(role.get("description") or "").strip(), "saved"
    if not posting:
        for board in job_boards:
            _, postings = research.board_postings(board)
            listed = next((p for p in postings if any(_same_posting(link, p[key]) for key in ("url", "hosted"))), None)
            if listed and listed["text"].strip():
                posting, source = listed["text"].strip(), "board"
                break
    if not posting and exa_client.configured():
        posting, source = fetch_posting(link), "fetched"
    posting = posting[:POSTING_CHARS]
    questions = boards.questions(link, job_boards[0] if job_boards else None)

    written, usage = kit.write({"title": title, "url": link, "company": name}, posting, questions, profile,
                               company_notes(domain))
    path = runs.save_kit(".", domain, {
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "model": os.environ.get("SCORING_MODEL", scoring.DEFAULT_MODEL),
        "usage": usage,
        "domain": domain,
        "company": name,
        "title": title,
        "url": link,
        "run": run,
        "posting_source": source if posting else "none",
        "questions": questions,
        "kit": written.model_dump(),
    })
    print(f"Saved application kit to {path}")
    print(f"\n{name}: {title}\n{link}")
    print(f"Posting text: {source if posting else 'none'}. Application questions found: {len(questions)}.")
    summary = exa_client.cost_summary()
    print(f"\nExa: {summary['requests']} requests, ${summary['dollars']:.4f}"
          f" | Claude: {usage['input_tokens']} input / {usage['output_tokens']} output tokens")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", default="profile.toml")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="research, score and deliver")
    run.add_argument("--companies", default="companies.csv")
    run.add_argument("--dry-run", action="store_true", help="print the digest instead of sending to Telegram")
    run.add_argument("--research-only", action="store_true", help="Exa research only; skip Claude and Telegram")
    run.add_argument("--fiber", action="store_true",
                     help="also take open roles from Fiber's jobs database: one paid Exa agent run per verified company")
    run.set_defaults(func=cmd_run)

    discover = sub.add_parser("discover", help="suggest companies as name,domain,why CSV rows")
    discover.add_argument("focus", nargs="?", default="", help="optional extra focus, e.g. 'fintech'")
    discover.add_argument("--limit", type=int, default=15)
    discover.add_argument("--history", default="discovered.csv", help="CSV log of every discovered company")
    discover.add_argument("--early-stage", action="store_true",
                          help="early-stage companies with no data team or a small one, from data-role postings, "
                               "LinkedIn posts, web posts and recent funding (Crustdata credits, one Exa search); "
                               "see [early_stage] in profile.example.toml")
    discover.add_argument("--state", default=early_stage.STATE,
                          help="with --early-stage: JSON file of the posts read and the companies checked")
    discover.set_defaults(func=cmd_discover)

    send = sub.add_parser("send", help="send a saved run's short notification to Telegram (no new research or scoring)")
    send.add_argument("run_dir", nargs="?", help="a directory under out/; default: the latest run")
    send.set_defaults(func=cmd_send)

    sync_cmd = sub.add_parser("monitor-sync", help="watch the companies in monitors.csv: read each from its job board, "
                                                   "or create, update and delete its Exa monitor")
    sync_cmd.add_argument("--companies", default=runs.MONITORS, help="name,domain CSV of the companies to monitor")
    sync_cmd.add_argument("--state", default=monitor.STATE,
                          help="JSON file of the boards, the monitors and the postings judged")
    sync_cmd.set_defaults(func=cmd_monitor_sync)

    monitor_cmd = sub.add_parser("monitor", help="send the suitable new postings the job boards and your Exa monitors "
                                                 "found to Telegram (Claude)")
    monitor_cmd.add_argument("--state", default=monitor.STATE,
                             help="JSON file of the boards, the monitors and the postings judged")
    monitor_cmd.add_argument("--dry-run", action="store_true", help="print the postings; do not send or save state")
    monitor_cmd.set_defaults(func=cmd_monitor)

    login_cmd = sub.add_parser("outlook-login", help="sign in to Outlook (read, create drafts) for mail and chat")
    login_cmd.add_argument("--token", default=outlook.TOKEN_FILE, help="where the sign-in is saved")
    login_cmd.set_defaults(func=cmd_outlook_login)

    mail_cmd = sub.add_parser("mail", help="find application confirmations, rejections and interview invites in new "
                                           "Outlook email (Claude)")
    mail_cmd.add_argument("--token", default=outlook.TOKEN_FILE, help="the sign-in saved by outlook-login")
    mail_cmd.add_argument("--state", default=mail.STATE, help="JSON file of what was already checked")
    mail_cmd.add_argument("--days", type=int, default=mail.LOOKBACK_DAYS, help="how far back the first check reads")
    mail_cmd.add_argument("--dry-run", action="store_true", help="print the labels; do not save, send or update state")
    mail_cmd.set_defaults(func=cmd_mail)

    followup_cmd = sub.add_parser("followup", help="send the applications without a reply for "
                                                   f"{followup.SILENT_DAYS} days to Telegram, with whether each "
                                                   "posting is still open (free)")
    followup_cmd.add_argument("--state", default=followup.STATE, help="JSON file of the applications already reported")
    followup_cmd.add_argument("--db", default=followup.DB, help="the dashboard's database, where your statuses are")
    followup_cmd.add_argument("--dry-run", action="store_true", help="print the message; do not send or save state")
    followup_cmd.set_defaults(func=cmd_followup)

    news_cmd = sub.add_parser("news", help="send a news digest on your [news].topics to Telegram (Exa + Claude)")
    news_cmd.add_argument("--state", default=news.STATE, help="JSON file of articles already considered")
    news_cmd.add_argument("--days", type=int, default=news.DAYS, help="articles published in the last N days")
    news_cmd.add_argument("--dry-run", action="store_true", help="print the digest; do not send or save state")
    news_cmd.set_defaults(func=cmd_news)

    prep_cmd = sub.add_parser("interview-prep", help="write a prep brief for one interview (Claude)")
    prep_cmd.add_argument("interview", help="the interview's folder, interviews/<id>")
    prep_cmd.set_defaults(func=cmd_interview_prep)

    review_cmd = sub.add_parser("interview-review", help="review one interview's transcript (Claude)")
    review_cmd.add_argument("interview", help="the interview's folder, interviews/<id>")
    review_cmd.set_defaults(func=cmd_interview_review)

    kit_cmd = sub.add_parser("apply-kit", help="draft what you need to apply to a company's best role: answers to the "
                                               "posting's application questions, a note, CV points (Claude)")
    kit_cmd.add_argument("domain", help="the company's domain, as in companies.csv; it needs a scored result with "
                                        "a posting")
    kit_cmd.set_defaults(func=cmd_apply_kit)

    gmail_cmd = sub.add_parser("gmail-login", help="sign in to Gmail (read, create drafts) for the chat command")
    gmail_cmd.add_argument("--token", default=gmail.TOKEN_FILE, help="where the sign-in is saved")
    gmail_cmd.set_defaults(func=cmd_gmail_login)

    chat_cmd = sub.add_parser("chat", help="answer Telegram messages about your mail (summaries, drafts) and make "
                                           "news digests when asked (Claude; Exa for the digests)")
    chat_cmd.add_argument("--outlook-token", default=outlook.TOKEN_FILE, help="the sign-in saved by outlook-login")
    chat_cmd.add_argument("--gmail-token", default=gmail.TOKEN_FILE, help="the sign-in saved by gmail-login")
    chat_cmd.add_argument("--news-state", default=news.STATE,
                          help="the articles `news` has already considered; a digest on your topics shares it")
    chat_cmd.set_defaults(func=cmd_chat)

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    # PostHog, when POSTHOG_PROJECT_TOKEN and POSTHOG_HOST are set: a record when the command starts and one when
    # it ends (exit code, seconds), next to the generation each model call reports (clients/posthog_client.py).
    posthog_client.configure(os.environ.get("POSTHOG_PROJECT_TOKEN"), os.environ.get("POSTHOG_HOST"), service="hunt")
    with posthog_client.command(args.command):
        if args.func is cmd_outlook_login:  # interactive, up to 15 minutes; writes only the token file, so no lock
            if runs.is_locked():  # a running `mail` could overwrite the new sign-in with the token it refreshed
                sys.exit("Another hunt.py command is running here; sign in when it finishes.")
            sys.exit(args.func(args))
        if args.func in (cmd_gmail_login, cmd_chat):
            # gmail-login writes only gmail_token.json, which nothing else rewrites (Google keeps the refresh token).
            # chat runs for hours, so it cannot hold the lock. It shares two files with the other commands:
            # outlook_token.json, which it and `mail` replace atomically with tokens that are both valid, and
            # news_state.json, which it and `news` write through news.record, under a file lock of its own.
            sys.exit(args.func(args))
        # One command at a time (shell, cron or dashboard): two runs would mix costs in out/ and race on the state
        # files.
        try:
            with runs.lock():
                code = args.func(args)
        except runs.Busy:
            sys.exit(f"Another hunt.py command is running here (lock: {runs.LOCK_FILE}); try again when it finishes.")
        sys.exit(code)


if __name__ == "__main__":
    main()

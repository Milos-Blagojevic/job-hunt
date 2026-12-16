"""hunt.py commands started from the dashboard: validation, cost estimates, and a one-at-a-time subprocess runner.

Each job runs `python hunt.py ...` (the hunt.py next to this package) with the data folder (root) as working
directory, exactly as from a shell there, so retries, cost logging, the run lock (runs.LOCK_FILE) and Telegram
delivery behave the same. Its output goes to jobs/<id>.log and its outcome to the jobs table.
"""

import csv
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from dashboard import db, ingest
from inbox import mail, outlook
from interview import interviews
from pipeline import runs

logger = logging.getLogger("dashboard.jobs")

JOBS_DIR = "jobs"
HUNT_SCRIPT = Path(__file__).resolve().parent.parent / "hunt.py"
SAVED_RUN = re.compile(r"Saved raw results to out/([^/\s]+)/")
LOG_TAIL_BYTES = 200_000
# Recording how a job ended: tries, each waiting up to db.BUSY_TIMEOUT for another write, and the pause before the
# second, doubling after each (about two minutes in all). A job whose end is never recorded shows as running until
# the dashboard restarts.
END_ATTEMPTS = 6
END_RETRY_SECONDS = 2

RUN_MODES = {
    "dry_run": ("Dry run", ["--dry-run"]),  # research + score, digest printed in the log
    "deliver": ("Run and notify", []),  # research + score + Telegram notification
    "research_only": ("Research only", ["--research-only"]),
}
# docs/parked-ideas.md: "a full 19-company run currently costs about $0.27 in Claude" (before the Jev screen, so an
# upper bound).
CLAUDE_DOLLARS_PER_COMPANY = 0.27 / 19
JEV_RUN_ESTIMATE = ("Jev (when TYPESAFE_API_KEY is set): under $0.001 per company, one request per open role; "
                    "companies whose roles all fail the screen skip Claude.")
# pipeline/README.md: discovery runs 6 searches, "roughly $0.15-0.20 for --limit 20".
DISCOVER_ESTIMATE = "Exa: roughly $0.15–0.20 (one search per target role plus one deep search; pipeline/README.md)"
# pipeline/README.md, Early-stage discovery: what each search and check costs, and the per-run cap.
EARLY_STAGE_ESTIMATE = [
    "Crustdata: at most [early_stage].max_credits credits a run (60 unless profile.toml says otherwise): LinkedIn "
    "posts 0.5 each (30 new ones at most), postings 0.03 each, about 0.8 per company found by funding or checked "
    "for its size and round, 0.13 per company whose data team is counted.",
    "Exa: one web search, about $0.01–0.03 (skipped without EXA_API_KEY).",
    "Takes a few minutes: Crustdata's starter tier answers 5 searches a minute, one per company checked.",
]
MAX_DISCOVER_LIMIT = 50
# pipeline/README.md, Role search: what one company's Fiber search cost in the first runs.
FIBER_DOLLARS_PER_COMPANY = (0.09, 0.40)
MAIL_ESTIMATE = ("Jev (when TYPESAFE_API_KEY is set): one request per application email, a fraction of a cent in total. "
                 "Claude: one call per 20 application emails Jev does not rule out, a few cents each; none when no "
                 "email looks like one. Reading Outlook is free.")
# inbox/README.md, Follow-ups: no model is asked and no search is made.
FOLLOWUP_ESTIMATE = ["Free: no Exa, Jev or Claude call. It reads hunt.db, the saved email updates (mail/), job "
                     "boards' public feeds and the posting pages of your applications."]
NEWS_ESTIMATE = ["Exa: about $0.007 per search, one per [news].topics entry.",
                 "Jev (when TYPESAFE_API_KEY is set): one request per new article, a fraction of a cent in total.",
                 "Claude: one call, a few cents; none when no new article is relevant."]
# pipeline/README.md, Monitors: Exa bills the monitors' own runs, not the commands that manage or read them.
MONITOR_ESTIMATE = ["Reading the job boards and the monitors' runs is free; Exa: about $0.001 for a posting whose "
                    "link is unclear or whose text neither a board nor a run has.",
                    "Jev (when TYPESAFE_API_KEY is set): one request per new posting, a fraction of a cent in total.",
                    f"Claude: one call per new posting Jev does not rule out, about ${CLAUDE_DOLLARS_PER_COMPANY:.3f} "
                    "each (the same call as a company's in a run); none when nothing is new. The first check of a "
                    "company's job board judges every posting in your target roles that is open there, some of "
                    "them at later checks when there are many."]
MONITOR_SYNC_ESTIMATE = ["Free by itself. A company whose job board has a public feed is read from the board, free. "
                         "Exa bills every other company's monitor $0.002 a run, two runs a day: about $0.12 a month "
                         "each."]
MONITOR_SYNC_WARNINGS = [f"Creates, updates and deletes monitors on your Exa account to match {runs.MONITORS}, and "
                         "records them in monitor_state.json. The monitor of a company that is read from its job "
                         "board is deleted.",
                         "A new monitor runs, billed, every 12 hours until a later sync deletes it."]


@dataclass
class Spec:
    """A validated job: hunt.py arguments plus what the confirmation dialog shows."""

    kind: str
    args: list
    label: str
    fields: dict  # the form fields that produced it, resubmitted on confirm
    companies: list = None  # (name, domain) subset written to a CSV for --companies; None = companies.csv
    estimate: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    # How it was started, for PostHog (app.py sends it with hunt_run_started): values from fixed sets, booleans and
    # counts. Never a field's text: a focus is reported as given or not, and no company, run or interview is named.
    options: dict = field(default_factory=dict)
    # Called by Runner.start once no other command runs, before the job starts: New, Edit and Remove under Monitors
    # change monitors.csv here, so a sync that is refused leaves the list as it was. Raises ValueError to refuse it.
    prepare: object = None
    # (name, properties) of the PostHog event of the action that starts the job, sent before its hunt_run_started:
    # New, Edit and Remove under Monitors. Properties follow `options`' rule.
    event: tuple = None


def _now():
    return datetime.now().isoformat(timespec="seconds")


def _exa_per_company(conn, fiber):
    """Average Exa cost per company of the saved runs made with (or without) Fiber: (dollars, runs) or (None, 0)."""
    row = conn.execute(
        "SELECT SUM(exa_dollars) AS dollars, SUM(companies) AS n, COUNT(*) AS runs FROM runs"
        " WHERE exa_dollars IS NOT NULL AND companies > 0 AND fiber = ?",
        [fiber],
    ).fetchone()
    return (row["dollars"] / row["n"], row["runs"]) if row["n"] else (None, 0)


def _exa_estimate(conn, n, fiber):
    """Estimate lines for Exa over n companies, from saved runs made the same way: a company's Fiber search costs
    $0.09 to $0.40 against about $0.01 for the rest of its research, so the two kinds of runs are averaged apart."""
    per_company, history = _exa_per_company(conn, fiber)
    if per_company is not None:
        made = f"{history} saved run{'s' if history > 1 else ''} {'with' if fiber else 'without'} Fiber"
        line = f"Exa: about ${per_company * n:.2f} (${per_company:.3f} per company, average of {made})."
        return [line + (" Fiber's agent runs have no cost cap." if fiber else "")]
    if not fiber:
        return ["Exa: no cost history yet for runs without Fiber."]
    low, high = FIBER_DOLLARS_PER_COMPANY
    return _exa_estimate(conn, n, False) + [
        f"Fiber: no saved run with Fiber yet; expect ${low:.2f} to ${high:.2f} more per verified company, up to "
        f"${high * n:.2f} here, with no cost cap (pipeline/README.md, Role search)."
    ]


def build(conn, root, form):
    """Validates submitted form fields into a Spec. Raises ValueError with a message for the user."""
    kind = form.get("kind", "")
    if kind == "run":
        return _build_run(conn, root, form)
    if kind == "discover":
        focus = " ".join(form.get("focus", "").split())[:100]
        if focus.startswith("-"):
            raise ValueError("focus cannot start with a dash: hunt.py would read it as an option")
        try:
            limit = int(form.get("limit") or 15)
        except ValueError:
            raise ValueError("limit must be a number") from None
        if not 1 <= limit <= MAX_DISCOVER_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_DISCOVER_LIMIT}")
        early = form.get("early_stage") == "1"
        args = (["discover"] + (["--early-stage"] if early else []) + ["--limit", str(limit)]
                + ([focus] if focus else []))  # options first: focus is positional
        label = f"Discover{' early-stage' if early else ''}{f' “{focus}”' if focus else ''} (limit {limit})"
        warnings = ["Appends new companies to discovered.csv."]
        if early:
            warnings = ["Appends new companies to discovered.csv, and records the posts it read and the companies it "
                        "checked in discover_state.json, so that none is paid for twice.",
                        "Needs CRUSTDATA_API_KEY."]
        return Spec("discover", args, label,
                    {"kind": kind, "focus": focus, "limit": str(limit), "early_stage": "1" if early else ""},
                    estimate=EARLY_STAGE_ESTIMATE if early else [DISCOVER_ESTIMATE], warnings=warnings,
                    options={"has_focus": bool(focus), "limit": limit, "early_stage": early})
    if kind == "mail":
        if not (Path(root) / outlook.TOKEN_FILE).exists():
            raise ValueError("Sign in to Outlook first: run `python hunt.py outlook-login` in the data folder "
                             "(see inbox/README.md, Email updates).")
        dry = form.get("dry_run") == "1"
        warnings = [f"Sends the sender, subject and first {mail.BODY_CHARS:,} characters of each email that looks "
                    "like an application email to Jev (TypeSafe, when TYPESAFE_API_KEY is set) and, unless Jev rules "
                    "it out, to Claude."]
        if not dry:
            warnings.append("Sends application confirmations, rejections and interview invites to Telegram and records "
                            f"the checked mail in {mail.STATE}.")
        return Spec("mail", ["mail"] + (["--dry-run"] if dry else []), "Check email" + (" (dry run)" if dry else ""),
                    {"kind": kind, "dry_run": "1" if dry else ""}, estimate=[MAIL_ESTIMATE], warnings=warnings,
                    options={"dry_run": dry})
    if kind == "followup":
        dry = form.get("dry_run") == "1"
        warnings = [] if dry else ["Sends the applications without a reply to Telegram and records them in "
                                   "followup_state.json, so each is reported once."]
        return Spec("followup", ["followup"] + (["--dry-run"] if dry else []),
                    "Follow-ups" + (" (dry run)" if dry else ""), {"kind": kind, "dry_run": "1" if dry else ""},
                    estimate=FOLLOWUP_ESTIMATE, warnings=warnings, options={"dry_run": dry})
    if kind == "news":
        dry = form.get("dry_run") == "1"
        warnings = [] if dry else ["Sends the digest to Telegram and records the articles in news_state.json."]
        return Spec("news", ["news"] + (["--dry-run"] if dry else []), "News digest" + (" (dry run)" if dry else ""),
                    {"kind": kind, "dry_run": "1" if dry else ""}, estimate=NEWS_ESTIMATE, warnings=warnings,
                    options={"dry_run": dry})
    if kind == "monitor":
        dry = form.get("dry_run") == "1"
        warnings = [] if dry else ["Sends the suitable new postings to Telegram and records what was judged in "
                                   "monitor_state.json."]
        return Spec("monitor", ["monitor"] + (["--dry-run"] if dry else []),
                    "Check monitors" + (" (dry run)" if dry else ""), {"kind": kind, "dry_run": "1" if dry else ""},
                    estimate=MONITOR_ESTIMATE, warnings=warnings, options={"dry_run": dry})
    if kind == "monitor_sync":
        return Spec("monitor_sync", ["monitor-sync"], "Sync monitors", {"kind": kind}, estimate=MONITOR_SYNC_ESTIMATE,
                    warnings=MONITOR_SYNC_WARNINGS)
    if kind in ("interview_prep", "interview_review"):
        return _build_interview(root, kind, form.get("interview", ""))
    if kind == "apply_kit":
        return _build_apply_kit(conn, root, str(form.get("domain") or ""))
    raise ValueError(f"unknown job kind {kind!r}")


CLAUDE_INTERVIEW_ESTIMATE = "Claude: one call, a few cents; the saved result records the actual tokens."


def _build_interview(root, kind, interview_id):
    try:
        path = interviews.directory(root, interview_id)
    except LookupError as exc:
        raise ValueError(str(exc)) from None
    interview = interviews.load_json(path, interviews.INTERVIEW)
    name = f"{interview['company']} · {interview['role']}"
    fields = {"kind": kind, "interview": interview_id}
    args = [kind.replace("_", "-"), f"{interviews.DIR}/{interview_id}"]
    if kind == "interview_prep":
        estimate = [CLAUDE_INTERVIEW_ESTIMATE]
        if not interview.get("posting_text") and interview.get("posting_url"):
            estimate.append("Exa: about $0.001 to fetch the posting text.")
        warnings = ["Sends your profile, CV, the posting and the findings of your past interview reviews to Claude."]
        if (path / interviews.PREP).exists():
            warnings.append("Replaces the current prep brief.")
        return Spec(kind, args, f"Interview prep · {name}", fields, estimate=estimate, warnings=warnings)
    transcript = interviews.load_json(path, interviews.TRANSCRIPT)
    if transcript is None:
        raise ValueError("upload a transcript first")
    if transcript.get("me") is None:
        raise ValueError("choose which speaker is you first")
    words = sum(s["words"] for s in transcript["speakers"].values())
    warnings = ["Sends the whole transcript, including the interviewer's words, to Claude."]
    if (path / interviews.REVIEW).exists():
        warnings.append("Replaces the current review (the progress table keeps only the latest one).")
    return Spec(kind, args, f"Interview review · {name}", fields,
                estimate=[f"{CLAUDE_INTERVIEW_ESTIMATE} The transcript has about {words:,} words."], warnings=warnings)


APPLY_KIT_ESTIMATE = ["Claude: one call, a few cents; the saved kit records the actual tokens.",
                      "Exa: about $0.001 when the posting text has to be fetched: the saved run has none and the "
                      "company's job board does not list it."]


def _build_apply_kit(conn, root, given):
    """The application kit of one company. The command gets the domain as the board spells it, and only that of a
    company whose latest scored result has a posting link: never the form's own text, which could read as an option
    of hunt.py or name another file."""
    domain = runs.normalize_domain(given)
    if domain.startswith("-"):
        raise ValueError("domain cannot start with a dash: hunt.py would read it as an option")
    kit = runs.kit_path(root, domain)
    row = conn.execute(
        "SELECT name, best_role_url FROM results WHERE domain = ? AND score IS NOT NULL ORDER BY run_id DESC LIMIT 1",
        [domain],
    ).fetchone()
    if row is None:
        raise ValueError(f"unknown company: {domain}")
    if not (row["best_role_url"] or "").strip():
        raise ValueError(f"{row['name']} has no posting to apply to: its latest scored result names no posting link")
    warnings = ["Sends your profile, CV, the posting and its application questions to Claude.",
                "Reads the posting's application form from its job board (Greenhouse and Ashby show the questions)."]
    if kit.exists():
        warnings.append("Replaces the current application kit.")
    return Spec("apply_kit", ["apply-kit", domain], f"Application kit · {row['name']}",
                {"kind": "apply_kit", "domain": domain}, estimate=APPLY_KIT_ESTIMATE, warnings=warnings)


def _build_run(conn, root, form):
    mode = form.get("mode") or "dry_run"
    if mode not in RUN_MODES:
        raise ValueError(f"unknown run mode {mode!r}")
    name, flags = RUN_MODES[mode]
    fiber = form.get("fiber") == "1"
    if fiber:
        name, flags = f"{name} with Fiber", [*flags, "--fiber"]
    domains = [d for d in form.getlist("domains") if d] if hasattr(form, "getlist") else form.get("domains", [])
    if domains:
        known = {
            r["domain"]: r["name"]
            for r in conn.execute("SELECT domain, name FROM leads UNION SELECT domain, name FROM results")
        }
        unknown = [d for d in domains if d not in known]
        if unknown:
            raise ValueError(f"unknown companies: {', '.join(unknown)}")
        companies = [(known[d], d) for d in dict.fromkeys(domains)]
        target = companies[0][0] if len(companies) == 1 else f"{len(companies)} selected companies"
    else:
        companies = None
        try:
            listed = ingest.read_companies(Path(root) / ingest.COMPANIES)
        except ValueError as exc:
            raise ValueError(f"companies.csv {exc}") from exc
        if not listed:
            raise ValueError("companies.csv is missing or empty")
        target = f"{len(listed)} companies in companies.csv"
    n = len(companies or listed)

    estimate = _exa_estimate(conn, n, fiber)
    warnings = []
    if mode != "research_only":
        estimate.append(f"Claude: at most about ${CLAUDE_DOLLARS_PER_COMPANY * n:.2f} (docs/parked-ideas.md: $0.27 for 19 "
                        "companies, before the Jev screen).")
        estimate.append(JEV_RUN_ESTIMATE)
    if mode == "deliver":
        warnings.append("Sends the notification to Telegram.")
    fields = {"kind": "run", "mode": mode, "fiber": "1" if fiber else "",
              "domains": [d for _, d in companies] if companies else []}
    return Spec("run", ["run", *flags], f"{name} · {target}", fields, companies=companies, estimate=estimate,
                warnings=warnings, options={"mode": mode, "fiber": fiber})


class Runner:
    """Starts at most one job at a time and records its outcome. Thread-safe."""

    def __init__(self, root, command=None):
        self.root = Path(root)
        self.command = list(command or [sys.executable, str(HUNT_SCRIPT)])
        self._lock = threading.Lock()
        self._procs = {}  # job id -> Popen
        self._cancelled = set()

    def recover(self, conn):
        """Jobs left "running" by a previous dashboard process lost their watcher: mark them interrupted."""
        with conn:
            conn.execute("UPDATE jobs SET status = 'interrupted', finished_at = ? WHERE status = 'running'", [_now()])

    def busy(self):
        with self._lock:
            return bool(self._procs) or runs.is_locked(self.root)

    def log_path(self, job_id):
        return self.root / JOBS_DIR / f"{job_id}.log"

    def start(self, conn, spec):
        """Starts the job and returns its id. Raises runs.Busy if a hunt.py command is already running, and what
        `spec.prepare` raises."""
        with self._lock:
            if self._procs or runs.is_locked(self.root):
                raise runs.Busy("another hunt.py command is running")
            if spec.prepare:
                spec.prepare()
            (self.root / JOBS_DIR).mkdir(exist_ok=True)
            with conn:
                job_id = conn.execute(
                    "INSERT INTO jobs (kind, args, label, estimate, status, started_at) VALUES (?, ?, ?, ?, 'running', ?)",
                    [spec.kind, json.dumps(spec.args), spec.label, "\n".join(spec.estimate), _now()],
                ).lastrowid
            args = list(spec.args)
            if spec.companies is not None:
                path = self.root / JOBS_DIR / f"{job_id}-companies.csv"
                with open(path, "w", newline="") as f:
                    csv.writer(f).writerows(spec.companies)
                args += ["--companies", str(path)]
                with conn:
                    conn.execute("UPDATE jobs SET args = ? WHERE id = ?", [json.dumps(args), job_id])
            log = open(self.log_path(job_id), "w")
            try:
                proc = subprocess.Popen(
                    self.command + args,
                    cwd=self.root,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    env={**os.environ, "PYTHONUNBUFFERED": "1"},
                )
            except OSError as exc:
                log.write(f"Could not start: {exc}\n")
                log.close()
                with conn:
                    conn.execute(
                        "UPDATE jobs SET status = 'failed', finished_at = ? WHERE id = ?", [_now(), job_id]
                    )
                raise
            self._procs[job_id] = proc
            threading.Thread(target=self._wait, args=(job_id, proc, log), daemon=True).start()
            return job_id

    def cancel(self, job_id):
        """Stops a running job (SIGTERM). Returns False if it is not running."""
        with self._lock:
            proc = self._procs.get(job_id)
            if proc is None:
                return False
            self._cancelled.add(job_id)
            proc.terminate()
            return True

    def _wait(self, job_id, proc, log):
        code = proc.wait()
        log.close()
        match = None
        for match in SAVED_RUN.finditer(self.read_log(job_id)):
            pass
        run_id = match.group(1) if match else None
        with self._lock:
            cancelled = job_id in self._cancelled
        if cancelled:
            status = "cancelled"
        elif code == 0:
            status = "succeeded"
        elif run_id:
            status = "partial"  # results saved, but some companies failed (hunt.py exits 1)
        else:
            status = "failed"
        try:
            self._record_end(job_id, status, code, run_id, _now())
        finally:
            with self._lock:
                self._procs.pop(job_id, None)
                self._cancelled.discard(job_id)

    def _record_end(self, job_id, status, code, run_id, finished_at):
        """Writes how the job ended, trying again while another connection holds hunt.db's write lock longer than
        db.BUSY_TIMEOUT (a slow disk): given up on, the job would show as running for good."""
        for attempt in range(END_ATTEMPTS):
            try:
                conn = db.connect(self.root)
                try:
                    with conn:
                        conn.execute(
                            "UPDATE jobs SET status = ?, exit_code = ?, run_id = ?, finished_at = ? WHERE id = ?",
                            [status, code, run_id, finished_at, job_id],
                        )
                finally:
                    conn.close()
                return
            except sqlite3.OperationalError as exc:
                busy = (getattr(exc, "sqlite_errorcode", 0) & 0xFF) == sqlite3.SQLITE_BUSY  # extended codes too
                if not busy or attempt == END_ATTEMPTS - 1:
                    raise
                logger.warning("job %s ended %s, but hunt.db is locked; trying again", job_id, status)
                time.sleep(END_RETRY_SECONDS * 2**attempt)

    def read_log(self, job_id):
        return tail(self.log_path(job_id))


def tail(path):
    """The last LOG_TAIL_BYTES of a log file ("" when missing); a cut log starts with "…" and a whole line."""
    if not path.exists():
        return ""
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        f.seek(max(0, size - LOG_TAIL_BYTES))
        text = f.read().decode(errors="replace")
    return text if size <= LOG_TAIL_BYTES else "…\n" + text.split("\n", 1)[-1]


def recent(conn, limit=30):
    return [dict(r) | {"args": json.loads(r["args"])} for r in conn.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", [limit])]


def get(conn, job_id):
    row = conn.execute("SELECT * FROM jobs WHERE id = ?", [job_id]).fetchone()
    return dict(row) | {"args": json.loads(row["args"])} if row else None

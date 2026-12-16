"""Job-hunt dashboard over the pipeline's files (served by `python -m dashboard`).

Pages read the pipeline's saved files (through hunt.db); your statuses, notes and side projects live in hunt.db;
jobs start hunt.py commands as subprocesses, from a button or from HUNT_SCHEDULE. Every request needs an allowed
Host (loopback, plus the deployment's own host name), and with a password every page needs the login cookie. Every
POST also needs the per-process CSRF token (sent by htmx as the X-CSRF-Token header) and a matching Origin, so other
websites open in the browser cannot start paid runs. The MCP endpoint (/mcp, with MCP_TOKEN: mcp_server.py) takes a
bearer token instead of both, and no Origin but the dashboard's own.

Pages and actions that touch hunt.db or the data files are plain `def` handlers, which FastAPI runs in its thread
pool (an action reads its form through `_form`): a write that waits on a slow disk then holds up that request only,
not the event loop and with it every other request.

With PostHog on (`python -m dashboard` turns it on from POSTHOG_PROJECT_TOKEN and POSTHOG_HOST), each action of
yours that succeeds is reported as an event (`posthog_client.capture`: a name and a few properties that are values
from fixed sets, booleans or counts, never a company, a note or an id), each page you open as a $pageview of its
route as it is declared, with the route of the page you opened it from, and each exception nothing handled by its
type, stack and route. All of them are the owner's, without a person profile. With POSTHOG_SUPPORT_WIDGET on, the
pages behind the login also show PostHog Support's chat widget (`posthog_client.support_widget`): what you type in
it is sent to PostHog as a ticket.
"""

import hashlib
import secrets
import threading
from contextlib import asynccontextmanager, contextmanager, nullcontext
from datetime import datetime
from pathlib import Path
from urllib.parse import quote, urlparse

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.datastructures import FormData, Headers
from starlette.routing import Match, Route

from clients import posthog_client
from dashboard import (auth, bot, db, email_updates, ingest, jobs, mcp_server, monitors, projects, queries, schedule,
                       tracking)
from interview import interviews
from pipeline import runs

HERE = Path(__file__).parent
VERDICT_LABELS = {
    "apply": "Apply",
    "consider": "Consider",
    "stretch": "Stretch",
    "check_careers": "Check careers",
    "skip": "Skip",
}
STATUS_LABELS = {
    "new": "New",
    "saved": "Saved",
    "applied": "Applied",
    "interviewing": "Interviewing",
    "offer": "Offer",
    "rejected": "Rejected",
    "dismissed": "Dismissed",
}
JOB_LABELS = {
    "running": "running",
    "succeeded": "done",
    "partial": "done, some failed",
    "failed": "failed",
    "cancelled": "cancelled",
    "interrupted": "interrupted",
}
MODE_LABELS = {"research_only": "research only", "dry_run": "dry run", "deliver": "sent to Telegram"}
MAX_TRANSCRIPT_BYTES = 2 * 1024 * 1024
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
PUBLIC_PATHS = ("/login", "/static/")  # reachable without logging in


def _ago(iso):
    if not iso:
        return ""
    delta = datetime.now() - datetime.fromisoformat(iso)
    if delta.days >= 1:
        return f"{delta.days}d ago"
    if delta.seconds < 60:
        return "just now"
    hours = delta.seconds // 3600
    return f"{hours}h ago" if hours else f"{delta.seconds // 60}m ago"


def _duration(job):
    end = datetime.fromisoformat(job["finished_at"]) if job["finished_at"] else datetime.now()
    seconds = int((end - datetime.fromisoformat(job["started_at"])).total_seconds())
    return f"{seconds // 60}m {seconds % 60:02d}s" if seconds >= 60 else f"{seconds}s"


def _host(url):
    return urlparse(url).netloc.removeprefix("www.") if url else ""


def _safe_next(url):
    """Only same-site paths, so the login page cannot be used to redirect elsewhere."""
    return url if url.startswith("/") and not url.startswith(("//", "/\\")) else "/"


def _same_origin(origin, host):
    """True when an Origin or Referer header names the host and port the request was sent to."""
    try:
        return urlparse(origin).netloc == host
    except ValueError:  # not a URL, such as "http://[x"
        return False


class _ReportErrors:
    """ASGI middleware. PostHog: an exception a page or an action did not handle, with the route as it is declared
    rather than the address asked for, which names a company or an interview."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        try:
            await self.app(scope, receive, send)
        except Exception as exc:
            if scope["type"] == "http":
                posthog_client.capture_exception(
                    exc, {"route": getattr(scope.get("route"), "path", ""), "method": scope["method"]})
            raise


def _previous_route(scope, route):
    """The page of the dashboard the browser was showing when it asked for the page at `route`, by its route as it
    is declared, or None when the page was opened from elsewhere (a typed address, a bookmark, a link in Telegram).
    Referer holds the address of the page a link was clicked on: only the route that address matches is kept, never
    the address, which names a company or an interview and holds what was searched. A page that is loaded again was
    showing itself: browsers mark a reload with Cache-Control: max-age=0 (cache mode "no-cache" in the Fetch
    standard), and their own reload button repeats the Referer the page was first opened with. A forced reload is
    marked no-cache instead and is not taken for one: so is every click while the developer tools keep the cache off."""
    headers = Headers(scope=scope)
    if headers.get("cache-control") == "max-age=0":
        return route
    referer = headers.get("referer", "")
    if not _same_origin(referer, headers.get("host", "")):
        return None
    asked = {"type": "http", "method": "GET", "path": urlparse(referer).path}
    return next((r.path for r in scope["app"].router.routes
                 if isinstance(r, Route) and r.matches(asked)[0] is Match.FULL), None)


class _ReportPageviews:
    """ASGI middleware. PostHog: a page the browser loaded (a GET answered with a full HTML page and 200), as a
    $pageview of its route as it is declared, with the route of the dashboard page it was opened from
    (`_previous_route`): a click on a tab says which page it led to and which page it was made on. What htmx asks for
    by itself (a company's slide-over panel, a form, the board's live filter, the polls of a running job) is part of
    the page it was asked from, not a page of its own."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] != "GET" or any(
                name == b"hx-request" for name, _ in scope["headers"]):
            await self.app(scope, receive, send)
            return
        page = False

        async def watch(message):
            nonlocal page
            if message["type"] == "http.response.start":
                page = message["status"] == 200 and any(
                    name.lower() == b"content-type" and value.startswith(b"text/html")
                    for name, value in message.get("headers", ()))
            await send(message)

        await self.app(scope, receive, watch)
        route = getattr(scope.get("route"), "path", "")
        if page and route:
            posthog_client.pageview(route, _previous_route(scope, route))


async def _form(request: Request) -> FormData:
    """The submitted form, read on the event loop for an action that is a plain `def` (`form = Depends(_form)`).
    FastAPI runs those in its thread pool: an action waits on hunt.db and the data files, which on a slow disk takes
    seconds, and on the event loop that wait would hold up every other request, the polls of open pages included."""
    return await request.form()


async def _transcript_form(request: Request) -> FormData:
    """`_form` for a transcript upload, whose file may be up to MAX_TRANSCRIPT_BYTES."""
    return await request.form(max_part_size=MAX_TRANSCRIPT_BYTES)


def create_app(root=".", *, hunt_command=None, allowed_hosts=LOOPBACK_HOSTS, password=None, schedule_entries=(),
               chat_bot=False, support_widget=None, mcp_token=None):
    """`hunt_command` replaces `python hunt.py` (tests use a stub); `allowed_hosts` are the accepted Host names;
    `password` turns on the login (required when serving beyond loopback); `schedule_entries` come from
    schedule.parse(HUNT_SCHEDULE); `chat_bot` keeps `hunt.py chat` running while the app serves (CHAT_BOT=1);
    `support_widget` (posthog_client.support_widget, POSTHOG_SUPPORT_WIDGET=1) puts PostHog Support's chat widget on
    every page but the login page; `mcp_token` (MCP_TOKEN) serves the MCP endpoint (mcp_server.py) at /mcp to clients
    that send it as a bearer token."""
    root = Path(root).resolve()
    login = auth.Auth(password) if password else None
    if mcp_token:
        mcp_server.check_token(mcp_token)
    scheduler = None  # set below, once the job helpers exist
    tools = None  # the MCP server, likewise
    chat = bot.Bot(root, hunt_command) if chat_bot else None

    @asynccontextmanager
    async def lifespan(app):
        # Open while the dashboard serves, so a request's connection is never the last one: closing the last one
        # copies the WAL into hunt.db and waits for the disk, seconds on Railway's volume. The copy happens as the WAL
        # grows instead (SQLite's automatic checkpoint, every 1000 pages).
        held = db.connect(root)
        try:
            posthog_client.log("dashboard_started")
            if scheduler:
                scheduler.start()
            if chat:
                chat.start()
            async with tools.session_manager.run() if tools else nullcontext():
                yield
            if scheduler:
                scheduler.stop()
            if chat:
                chat.stop()
            await posthog_client.flush_mcp()
            posthog_client.flush()
        finally:
            held.close()

    app = FastAPI(title="Job hunt dashboard", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
    templates = Jinja2Templates(directory=HERE / "templates")
    csrf_token = secrets.token_urlsafe(32)
    # ?v=<content hash> on the CSS and JS URLs: a deploy that changes them gives new URLs, so browsers never keep
    # an old stylesheet next to new pages (static files carry no Cache-Control, so browsers cache them heuristically).
    asset_version = {name: hashlib.sha256((HERE / "static" / name).read_bytes()).hexdigest()[:12]
                     for name in ("app.css", "htmx.min.js")}
    templates.env.globals.update(
        csrf_token=csrf_token,
        login_required=login is not None,
        statuses=tracking.STATUSES,
        project_statuses=projects.STATUSES,
        key_for=tracking.key_for,
        interview_stages=interviews.STAGES,
        asset_version=asset_version,
        score_labels=interviews.SCORES,
        support_widget=support_widget,
    )
    templates.env.filters.update(
        ago=_ago,
        host=_host,
        duration=_duration,
        label=lambda v: VERDICT_LABELS.get(v, v or ""),
        mode=lambda m: MODE_LABELS.get(m, "unscored"),
        status=lambda s: STATUS_LABELS.get(s, s),
        job_status=lambda s: JOB_LABELS.get(s, s),
        stage=lambda s: interviews.STAGES.get(s, s),
        clock=interviews.fmt_time,
        pct=lambda v: f"{v:.0%}" if v is not None else "—",
    )
    ingest_lock = threading.Lock()  # one ingest at a time; requests run in a thread pool
    runner = jobs.Runner(root, hunt_command)
    app.state.runner = runner
    app.state.bot = chat
    app.state.csrf_token = csrf_token
    startup = db.connect(root)
    runner.recover(startup)
    startup.close()

    # Before the guard, which so stays outermost: only requests it admits get here.
    app.add_middleware(_ReportErrors)
    app.add_middleware(_ReportPageviews)

    @app.middleware("http")
    async def guard(request: Request, call_next):
        host = request.headers.get("host", "")
        hostname = urlparse(f"//{host}").hostname
        if hostname not in allowed_hosts:
            return PlainTextResponse("Unknown host.", status_code=400)  # also blocks DNS rebinding
        if mcp_token and request.url.path == mcp_server.PATH:
            # An MCP client is no browser: its bearer token stands in for the login cookie and the CSRF token, and
            # neither of those opens /mcp. A page of another site cannot send the header without a CORS preflight,
            # which nothing here answers, and an Origin other than the dashboard's own is refused as for the pages.
            origin = request.headers.get("origin")
            if origin is not None and not _same_origin(origin, host):
                return PlainTextResponse("Cross-origin request refused.", status_code=403)
            scheme, _, given = request.headers.get("authorization", "").partition(" ")
            if scheme.lower() != "bearer" or not secrets.compare_digest(given.encode(), mcp_token.encode()):
                return PlainTextResponse("Missing or wrong MCP token.", status_code=401,
                                         headers={"WWW-Authenticate": "Bearer"})
            if request.method != "POST":  # stateless: no stream to open (GET) and no session to end (DELETE)
                return PlainTextResponse("POST only.", status_code=405, headers={"Allow": "POST"})
            return await call_next(request)
        if request.method not in ("GET", "HEAD"):
            # Browsers send Origin with every POST, so one without it is not from a page of the dashboard.
            if not _same_origin(request.headers.get("origin", ""), host):
                return PlainTextResponse("Cross-origin request refused.", status_code=403)
            if not secrets.compare_digest(request.headers.get("x-csrf-token", "").encode(), csrf_token.encode()):
                return PlainTextResponse("This page is out of date (the dashboard restarted). Reload it.", status_code=403)
        path = request.url.path
        if login and not path.startswith(PUBLIC_PATHS) and not login.valid(request.cookies.get(auth.COOKIE)):
            here = path + (f"?{request.url.query}" if request.url.query else "")
            to_login = f"/login?next={quote(here if request.method in ('GET', 'HEAD') else '/')}"
            if request.headers.get("HX-Request"):  # htmx follows HX-Redirect even on an error status
                return PlainTextResponse("Log in again.", status_code=401, headers={"HX-Redirect": to_login})
            if request.method in ("GET", "HEAD"):
                return RedirectResponse(to_login, status_code=303)
            return PlainTextResponse("Log in again.", status_code=401)
        return await call_next(request)

    @app.get("/login", response_class=HTMLResponse)
    def login_page(request: Request, next: str = "/"):
        if login is None or login.valid(request.cookies.get(auth.COOKIE)):
            return RedirectResponse(_safe_next(next), status_code=303)
        return templates.TemplateResponse(request, "login.html", {"next": _safe_next(next)})

    @app.post("/login")
    async def login_submit(request: Request):
        if login is None:
            return redirect("/")
        form = await request.form()
        try:
            token = login.login(form.get("password", ""))
        except auth.TooManyAttempts as exc:
            minutes = -(-exc.retry_after // 60)
            return PlainTextResponse(f"Too many failed logins. Try again in {minutes} min.", status_code=429)
        if token is None:
            return PlainTextResponse("Wrong password.", status_code=401)
        response = redirect(_safe_next(form.get("next", "/")))
        response.set_cookie(auth.COOKIE, token, max_age=auth.SESSION_DAYS * 86400, httponly=True, samesite="lax",
                            secure=request.url.hostname not in LOOPBACK_HOSTS)
        return response

    @app.post("/logout")
    def logout():
        response = redirect("/login")
        response.delete_cookie(auth.COOKIE)
        return response

    @contextmanager
    def connection(refresh=True):
        """A hunt.db connection, after copying what changed in the pipeline's files (`refresh`): a full rebuild of the
        derived tables, so whatever only needs the user tables (a job's row) passes refresh=False."""
        conn = db.connect(root)
        try:
            if refresh:
                with ingest_lock:
                    ingest.refresh(conn, root)
            yield conn
        finally:
            conn.close()

    def render(request, name, conn, **context):
        return templates.TemplateResponse(
            request,
            name,
            {
                "latest_run": queries.latest_run(conn),
                "problems": queries.problems(conn),
                "running_job": next((j for j in jobs.recent(conn, 1) if j["status"] == "running"), None),
                **context,
            },
        )

    def redirect(url):
        """Full navigation after an htmx POST."""
        return Response(status_code=204, headers={"HX-Redirect": url})

    def reload():
        """Reload the current page after an htmx POST (HX-Redirect to the same URL with a #fragment would only scroll)."""
        return Response(status_code=204, headers={"HX-Refresh": "true"})

    # Board, detail, leads -----------------------------------------------------------------------------------

    @app.get("/", response_class=HTMLResponse)
    def board(request: Request, verdict: str = "apply", q: str = "", min_score: int = 0, sort: str = "score",
              status: str = ""):
        if verdict not in queries.VERDICTS:
            verdict = "apply"
        if status not in ("", "all", *tracking.STATUSES):
            status = ""
        with connection() as conn:
            return render(
                request,
                "board.html",
                conn,
                page="board",
                verdict=verdict,
                q=q,
                min_score=min_score,
                sort=sort,
                status=status,
                counts=queries.verdict_counts(conn, status=status),
                failures=queries.latest_failures(conn),
                cards=queries.board(conn, verdict=verdict, q=q.strip(), min_score=min_score, sort=sort, status=status),
            )

    @app.get("/c/{domain}", response_class=HTMLResponse)
    def company(request: Request, domain: str):
        with connection() as conn:
            detail = queries.company(conn, domain)
            if detail is None:
                raise HTTPException(404, f"No results for {domain}")
            kind, ref = tracking.key_for(detail["result"]["best_role_url"], domain)
            # HTMX loads the slide-over panel only; a direct visit gets the full page.
            name = "partials/company.html" if request.headers.get("HX-Request") else "company.html"
            return render(request, name, conn, page="board", track=tracking.get(conn, kind, ref), **detail)

    @app.post("/track", response_class=HTMLResponse)
    def track(request: Request, form: FormData = Depends(_form)):
        with connection() as conn:
            try:
                item = tracking.update(
                    conn, form.get("kind", ""), form.get("ref", ""), status=form.get("status"), notes=form.get("notes")
                )
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
            if form.get("status"):  # not for the notes, which save as the owner types
                posthog_client.capture("pipeline_status_updated", {"status": item["status"]})
            if form.get("variant") == "reload":  # Pipeline: the card belongs in another column now
                return reload()
            return templates.TemplateResponse(request, "partials/track.html", {"track": item})

    @app.get("/leads", response_class=HTMLResponse)
    def leads(request: Request, status: str = ""):
        with connection() as conn:
            return render(request, "leads.html", conn, page="leads", status=status, **queries.leads(conn, status=status))

    @app.post("/leads/queue")
    def leads_queue(form: FormData = Depends(_form)):
        """Appends the selected leads to companies.csv, so the next full run (scheduled or not) researches them."""
        domains = form.getlist("domains")
        with connection() as conn:
            try:
                ingest.queue_leads(conn, root, domains)
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
        posthog_client.capture("leads_queued", {"lead_count": len([d for d in domains if d])})
        return Response(status_code=204, headers={"HX-Refresh": "true"})

    # Pipeline and side projects -----------------------------------------------------------------------------

    @app.get("/pipeline", response_class=HTMLResponse)
    def pipeline(request: Request):
        with connection() as conn:
            suggestions = email_updates.suggestions(conn)
            return render(request, "pipeline.html", conn, page="pipeline", columns=tracking.pipeline(conn),
                          mail_suggestions=suggestions, mail_confirmable=len(email_updates.confirmable(suggestions)))

    @app.post("/mail/decide")
    def mail_decide(form: FormData = Depends(_form)):
        """Confirm an email update (set its suggested status on one tracked item, or add it to the pipeline as a new
        one when nothing tracked matches) or dismiss it."""
        with connection() as conn:
            try:
                email_updates.decide(conn, form.get("update", ""), form.get("action", ""), form.get("kind", ""),
                                     form.get("ref", ""))
            except LookupError as exc:
                return PlainTextResponse(str(exc), status_code=409)
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
        posthog_client.capture("email_update_decided")
        return reload()

    @app.post("/mail/confirm-applied")
    def mail_confirm_applied():
        """Confirm every pending application confirmation in one click: each is added to the pipeline as applied, or
        sets that status on the one tracked item it matches; those that match several stay for the owner to pick."""
        with connection() as conn:
            confirmed = email_updates.confirm_applied(conn)
        if not confirmed:
            return PlainTextResponse("No application confirmation is waiting to be added. Reload the page.",
                                     status_code=409)
        posthog_client.capture("email_confirmations_added", {"update_count": confirmed})
        return reload()

    @app.get("/projects", response_class=HTMLResponse)
    def projects_page(request: Request):
        with connection() as conn:
            return render(request, "projects.html", conn, page="projects", columns=projects.board(conn),
                          suggestions=projects.suggestions(conn))

    @app.get("/projects/new", response_class=HTMLResponse)
    def project_new(request: Request):
        return templates.TemplateResponse(request, "partials/project_form.html", {"project": None})

    @app.get("/projects/{project_id}/edit", response_class=HTMLResponse)
    def project_edit(request: Request, project_id: int):
        with connection() as conn:
            project = projects.get(conn, project_id)
        if project is None:
            raise HTTPException(404, "No such side project")
        return templates.TemplateResponse(request, "partials/project_form.html", {"project": project})

    @app.post("/projects")
    def project_create(form: FormData = Depends(_form)):
        with connection() as conn:
            try:
                projects.create(conn, **{k: form.get(k, "") for k in projects.FIELDS})
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
        posthog_client.capture("project_created")
        return redirect("/projects")

    @app.post("/projects/{project_id}")
    def project_update(project_id: int, form: FormData = Depends(_form)):
        with connection() as conn:
            try:
                projects.update(conn, project_id, status=form.get("status"), **{k: form.get(k) for k in projects.FIELDS})
            except LookupError as exc:
                return PlainTextResponse(str(exc), status_code=404)
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
        posthog_client.capture("project_updated")
        return redirect("/projects")

    @app.post("/projects/{project_id}/delete")
    def project_delete(project_id: int):
        with connection() as conn:
            try:
                projects.delete(conn, project_id)
            except LookupError as exc:
                return PlainTextResponse(str(exc), status_code=404)
        posthog_client.capture("project_deleted")
        return redirect("/projects")

    @app.post("/projects/suggestions/{key}")
    def suggestion(key: str, form: FormData = Depends(_form)):
        with connection() as conn:
            try:
                projects.accept(conn, key, status="dismissed" if form.get("action") == "dismiss" else "idea")
            except LookupError as exc:
                return PlainTextResponse(str(exc), status_code=404)
        posthog_client.capture("project_suggestion_decided",
                               {"decision": "dismissed" if form.get("action") == "dismiss" else "accepted"})
        return redirect("/projects")

    # Interviews ---------------------------------------------------------------------------------------------

    @app.get("/interviews", response_class=HTMLResponse)
    def interviews_page(request: Request):
        with connection() as conn:
            return render(request, "interviews.html", conn, page="interviews",
                          progress=queries.interview_progress(conn), **queries.interview_list(conn))

    @app.get("/interviews/new", response_class=HTMLResponse)
    def interview_new(request: Request, domain: str = ""):
        """The new-interview form; from a company's details it starts with that company and its best role."""
        values = {"stage": "hr", "language": "English"}
        if domain:
            with connection() as conn:
                detail = queries.company(conn, domain)
            if detail:
                r = detail["result"]
                values |= {"company": r["name"], "domain": domain, "role": r["best_role_title"] or "",
                           "posting_url": r["best_role_url"] or ""}
        return templates.TemplateResponse(request, "partials/interview_form.html", {"interview_id": None, "values": values})

    def interview_dir_or_404(interview_id):
        try:
            return interviews.directory(root, interview_id)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from None

    @app.get("/interviews/{interview_id}/edit", response_class=HTMLResponse)
    def interview_edit(request: Request, interview_id: str):
        values = interviews.load_json(interview_dir_or_404(interview_id), interviews.INTERVIEW)
        return templates.TemplateResponse(request, "partials/interview_form.html",
                                          {"interview_id": interview_id, "values": values})

    @app.post("/interviews")
    def interview_create(form: FormData = Depends(_form)):
        try:
            interview_id = interviews.create(root, form)
        except ValueError as exc:
            return PlainTextResponse(str(exc), status_code=400)
        posthog_client.capture("interview_created")
        return redirect(f"/interviews/{interview_id}")

    @app.post("/interviews/{interview_id}")
    def interview_update(interview_id: str, form: FormData = Depends(_form)):
        interview_dir_or_404(interview_id)
        try:
            interviews.update(root, interview_id, form)
        except ValueError as exc:
            return PlainTextResponse(str(exc), status_code=400)
        posthog_client.capture("interview_updated")
        return redirect(f"/interviews/{interview_id}")

    @app.get("/interviews/{interview_id}", response_class=HTMLResponse)
    def interview_page(request: Request, interview_id: str):
        with connection() as conn:
            detail = queries.interview_detail(conn, interview_id)
            if detail is None:
                raise HTTPException(404, "No such interview")
            return render(request, "interview.html", conn, page="interviews", iv=detail)

    @app.post("/interviews/{interview_id}/transcript")
    def interview_transcript(interview_id: str, form: FormData = Depends(_transcript_form)):
        """Upload a Wispr Flow meeting file (refined.ndjson) or paste `Name: text` lines. Replaces any transcript."""
        path = interview_dir_or_404(interview_id)
        upload = form.get("file")
        if upload is not None and getattr(upload, "filename", ""):
            raw, filename, source = upload.file.read(MAX_TRANSCRIPT_BYTES + 1), upload.filename, "file"
        else:
            raw, filename, source = (form.get("text") or "").encode(), "pasted text", "pasted"
        if len(raw) > MAX_TRANSCRIPT_BYTES:
            return PlainTextResponse("The transcript is larger than 2 MB.", status_code=400)
        if not raw.strip():
            return PlainTextResponse("Choose a file or paste the transcript first.", status_code=400)
        try:
            transcript = interviews.parse_transcript(raw, filename)
        except (ValueError, UnicodeDecodeError) as exc:
            return PlainTextResponse(f"Could not read the transcript: {exc}", status_code=400)
        interviews.save_json(path, interviews.TRANSCRIPT, transcript)
        posthog_client.capture("interview_transcript_saved", {"source": source})
        return reload()

    @app.post("/interviews/{interview_id}/me")
    def interview_me(interview_id: str, form: FormData = Depends(_form)):
        path = interview_dir_or_404(interview_id)
        transcript = interviews.load_json(path, interviews.TRANSCRIPT)
        me = form.get("me", "")
        if transcript is None or me not in transcript["speakers"]:
            return PlainTextResponse("Choose one of the transcript's speakers.", status_code=400)
        interviews.save_json(path, interviews.TRANSCRIPT, transcript | {"me": me})
        posthog_client.capture("interview_speaker_selected")
        return reload()

    # Runs ---------------------------------------------------------------------------------------------------

    @app.get("/runs", response_class=HTMLResponse)
    def runs_page(request: Request):
        try:
            companies = len(ingest.read_companies(root / ingest.COMPANIES))
        except ValueError:  # the ingest banner names the file; the run button is disabled
            companies = 0
        monitored, monitors_error = monitors.listing(root)
        with connection() as conn:
            return render(
                request,
                "runs.html",
                conn,
                page="runs",
                busy=runner.busy(),
                jobs=jobs.recent(conn),
                saved=queries.saved_runs(conn),
                companies=companies,
                modes=jobs.RUN_MODES,
                monitored=monitored,
                monitors_error=monitors_error,
                monitors_shown=monitors.SHOWN,
                schedules=scheduler.status() if scheduler else None,
                chat=chat.status() if chat else None,
                chat_log=chat.read_log() if chat else "",
            )

    @app.get("/runs/chat", response_class=HTMLResponse)
    def chat_status(request: Request):
        """Polled every 5 s by the chat bot block on the Runs page."""
        if chat is None:
            raise HTTPException(404, "The chat bot is not running here")
        return templates.TemplateResponse(
            request, "partials/chat_bot.html", {"chat": chat.status(), "chat_log": chat.read_log()}
        )

    @app.post("/runs/preview", response_class=HTMLResponse)
    def run_preview(request: Request, form: FormData = Depends(_form)):
        with connection() as conn:
            try:
                spec = jobs.build(conn, root, form)
                error = None
            except ValueError as exc:
                spec, error = None, str(exc)
            return templates.TemplateResponse(
                request,
                "partials/run_confirm.html",
                {"spec": spec, "error": error, "busy": runner.busy(), "modes": jobs.RUN_MODES},
            )

    def report_started(spec, trigger):
        """PostHog: a job started, by its kind, what started it and the options it was started with (`Spec.options`:
        a run's mode and whether it asks Fiber, whether a discover has a focus and its limit, a dry run)."""
        posthog_client.capture("hunt_run_started", {"kind": spec.kind, "trigger": trigger, **spec.options})

    @app.post("/runs")
    def run_start(form: FormData = Depends(_form)):
        with connection() as conn:
            try:
                spec = jobs.build(conn, root, form)
                job_id = runner.start(conn, spec)
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
            except runs.Busy:
                return PlainTextResponse("Another hunt.py command is running; wait for it to finish.", status_code=409)
            except OSError as exc:
                return PlainTextResponse(f"Could not start hunt.py: {exc}", status_code=500)
        report_started(spec, "button")
        return redirect(f"/runs/jobs/{job_id}")

    def monitor_form(request, company):
        return templates.TemplateResponse(request, "partials/monitor_form.html", {
            "busy": runner.busy(), "estimate": jobs.MONITOR_SYNC_ESTIMATE, "warnings": jobs.MONITOR_SYNC_WARNINGS,
            "file": runs.MONITORS, "company": company,
        })

    @app.get("/runs/monitors/new", response_class=HTMLResponse)
    def monitor_new(request: Request):
        return monitor_form(request, None)

    @app.get("/runs/monitors/edit", response_class=HTMLResponse)
    def monitor_edit_form(request: Request, domain: str = ""):
        """Edit on a company under Monitors: its name and domain, to change."""
        try:
            name, domain = monitors.company(root, domain)
        except LookupError as exc:
            return PlainTextResponse(str(exc), status_code=404)
        except ValueError as exc:
            return PlainTextResponse(str(exc), status_code=400)
        return monitor_form(request, {"name": name, "domain": domain})

    @app.get("/runs/monitors/remove", response_class=HTMLResponse)
    def monitor_remove_confirm(request: Request):
        """Remove under Monitors: the dialog that confirms the companies picked and says what their sync does."""
        try:
            spec, error = monitors.remove(root, request.query_params), None
        except ValueError as exc:
            spec, error = None, str(exc)
        return templates.TemplateResponse(request, "partials/run_confirm.html", {
            "spec": spec, "error": error, "busy": runner.busy(), "action": "/runs/monitors/remove",
            "submit": "Remove and sync",
        })

    def change_monitors(form, build):
        """New, Edit and Remove under Monitors: change monitors.csv and start the monitor-sync that makes Exa match."""
        with connection() as conn:
            try:
                spec = build(root, form)
                job_id = runner.start(conn, spec)
            except ValueError as exc:
                return PlainTextResponse(str(exc), status_code=400)
            except runs.Busy:
                return PlainTextResponse("Another hunt.py command is running; change the monitors when it finishes.",
                                         status_code=409)
            except OSError as exc:
                return PlainTextResponse(f"Could not start hunt.py: {exc}", status_code=500)
        posthog_client.capture(*spec.event)
        report_started(spec, "button")
        return redirect(f"/runs/jobs/{job_id}")

    @app.post("/runs/monitors")
    def monitor_add(form: FormData = Depends(_form)):
        return change_monitors(form, monitors.new)

    @app.post("/runs/monitors/edit")
    def monitor_edit(form: FormData = Depends(_form)):
        return change_monitors(form, monitors.edit)

    @app.post("/runs/monitors/remove")
    def monitor_remove(form: FormData = Depends(_form)):
        return change_monitors(form, monitors.remove)

    def job_or_404(conn, job_id):
        job = jobs.get(conn, job_id)
        if job is None:
            raise HTTPException(404, "No such job")
        return job

    @app.get("/runs/jobs/{job_id}", response_class=HTMLResponse)
    def job_page(request: Request, job_id: int):
        with connection() as conn:
            job = job_or_404(conn, job_id)
            return render(request, "job.html", conn, page="runs", job=job, log=runner.read_log(job_id),
                          run=queries.run_summary(conn, job["run_id"]) if job["run_id"] else None)

    @app.get("/runs/jobs/{job_id}/log", response_class=HTMLResponse)
    def job_log(request: Request, job_id: int):
        """Polled every second while the job runs. The first poll that sees it finished reloads the whole page,
        so the top bar and the saved-run summary update too. A poll reads the job's row and log only: copying the
        pipeline's files waits for that reload, not for each result file a run writes."""
        with connection(refresh=False) as conn:
            job = job_or_404(conn, job_id)
            if job["status"] != "running":
                return Response(status_code=204, headers={"HX-Refresh": "true"})
            return templates.TemplateResponse(
                request, "partials/job_log.html", {"job": job, "log": runner.read_log(job_id), "run": None}
            )

    @app.post("/runs/jobs/{job_id}/cancel")
    def job_cancel(job_id: int):
        if not runner.cancel(job_id):
            return PlainTextResponse("This job is not running.", status_code=409)
        posthog_client.capture("hunt_run_cancelled")
        return Response(status_code=204)

    def start_scheduled(form):
        with connection() as conn:
            spec = jobs.build(conn, root, form)
            spec.label = f"Scheduled · {spec.label}"
            job_id = runner.start(conn, spec)
        report_started(spec, "schedule")
        return job_id

    if schedule_entries:
        scheduler = schedule.Scheduler(schedule_entries, start_scheduled)
        app.state.scheduler = scheduler

    if mcp_token:
        tools = mcp_server.build(root, runner, connection, report_started)
        app.router.routes.extend(mcp_server.http_routes(tools))

    return app

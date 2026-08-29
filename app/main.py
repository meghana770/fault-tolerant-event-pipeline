from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from . import aggregate, db
from .ingest import SimulatedFailure, ingest_event

app = FastAPI(title="Fault-Tolerant Data Processing System")

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

# Anonymous per-browser session. Purely an ownership/visibility boundary --
# it never restricts what a client is allowed to submit. One cookie per
# browser, issued on first contact (whichever endpoint it hits first,
# including the initial page load), reused on every subsequent request as
# long as the browser keeps the cookie (so a refresh keeps the same
# session). A new/incognito browser sends no cookie, so it gets a new
# session_id and therefore starts with empty history -- no server-side
# "current user" state is ever kept, everything hangs off this cookie.
SESSION_COOKIE = "session_id"
SESSION_MAX_AGE = 60 * 60 * 24 * 365  # 1 year


def ensure_session(request: Request, carrier: Response) -> str:
    """Read the session cookie off the incoming request, or mint a new one
    and set it (HttpOnly, so client-side JS can't read/tamper with it) on
    whatever Response object will carry the reply. Cookie is set on
    `carrier` directly rather than relying on FastAPI's dependency-response
    merging, since that merging does not apply to endpoints that return a
    Response object directly (e.g. FileResponse for the index page)."""
    session_id = request.cookies.get(SESSION_COOKIE)
    if not session_id:
        session_id = uuid.uuid4().hex
        carrier.set_cookie(
            key=SESSION_COOKIE,
            value=session_id,
            httponly=True,
            samesite="lax",
            max_age=SESSION_MAX_AGE,
            path="/",
        )
    return session_id


@app.on_event("startup")
def startup():
    db.init_db()


class IngestRequest(BaseModel):
    source: str | None = None
    payload: dict[str, Any]
    simulate_failure: bool = False


@app.post("/api/events")
def post_event(req: IngestRequest, request: Request, response: Response):
    session_id = ensure_session(request, response)

    payload = req.payload
    source = req.source

    if isinstance(payload, dict) and isinstance(payload.get("payload"), dict):
        envelope_source = payload.get("source")
        payload = payload["payload"]

        if not source and envelope_source:
            source = str(envelope_source).strip()

    try:
        result = ingest_event(
            session_id,
            source,
            payload,
            simulate_failure=req.simulate_failure,
        )
    except SimulatedFailure as e:
        return {"status": "simulated_failure", "detail": str(e)}
    return {
        "status": result.status,
        "detail": result.detail,
        "raw_event_id": result.raw_event_id,
        "canonical_event_id": result.canonical_event_id,
        "fingerprint": result.fingerprint,
    }


@app.get("/api/events")
def list_events(
    request: Request,
    response: Response,
    status: str | None = Query(None, description="filter: accepted|rejected|duplicate|simulated_failure"),
    limit: int = 100,
):
    session_id = ensure_session(request, response)
    conn = db.get_conn()
    if status:
        rows = conn.execute(
            "SELECT * FROM raw_events WHERE session_id = ? AND status = ? ORDER BY id DESC LIMIT ?",
            (session_id, status, limit),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM raw_events WHERE session_id = ? ORDER BY id DESC LIMIT ?",
            (session_id, limit),
        ).fetchall()
    return [dict(r) for r in rows]


@app.get("/api/aggregate")
def get_aggregate(
    request: Request,
    response: Response,
    client_id: str | None = None,
    start: str | None = None,
    end: str | None = None,
):
    session_id = ensure_session(request, response)
    return aggregate.get_aggregates(session_id=session_id, client_id=client_id, start=start, end=end)


@app.get("/")
def index(request: Request):
    # FileResponse is returned directly, so the cookie must be set on it
    # explicitly -- this is also what guarantees a session exists from the
    # very first page load, before any /api call is ever made.
    resp = FileResponse(STATIC_DIR / "index.html")
    ensure_session(request, resp)
    return resp


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

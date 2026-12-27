"""Optional local dashboard. It reads the history, checks plans and can stop experiments. It never starts one."""

from __future__ import annotations

import hmac
import secrets
from importlib import resources
from typing import TYPE_CHECKING, Any

from ..exceptions import ChaosError, ConfigurationError, OptionalDependencyError

if TYPE_CHECKING:
    from ..config import ChaosConfig

LOOPBACK = {"127.0.0.1", "localhost", "[::1]", "::1"}


def create_app(config: ChaosConfig, *, token: str, hosts: set[str] | None = None, protect_reads: bool = False) -> Any:
    """Build the FastAPI application.

    Requests must carry a known Host header (protection against DNS rebinding). Changes need the token in the
    ``X-Sparkchaos-Token`` header, and so does every API call when ``protect_reads`` is set.
    """
    try:
        from fastapi import Body, FastAPI, HTTPException, Request
        from fastapi.responses import HTMLResponse, JSONResponse
    except ImportError as exc:
        raise OptionalDependencyError("The dashboard", "dashboard", "fastapi") from exc
    from ..chaos import SparkChaos
    from ..experiment import experiment_from_dict
    from ..faults import fault_types
    from ..models import TERMINAL
    from ..propagation import graph_dict
    from ..safety import admin_policy
    from ..scenarios import catalog
    from ..security import parse_document

    chaos = SparkChaos(config=config)
    allowed = hosts or LOOPBACK
    app = FastAPI(title="wisen-sparkchaos", docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def guard(request: Request, call_next: Any) -> Any:
        header = request.headers.get("host", "")
        name = header if header.endswith("]") else header.rsplit(":", 1)[0]
        if name not in allowed:
            return JSONResponse({"detail": "unknown host"}, 400)
        needs_token = request.method not in ("GET", "HEAD") or (protect_reads and request.url.path.startswith("/api/"))
        given = request.headers.get("x-sparkchaos-token", "")
        if needs_token and not hmac.compare_digest(given.encode(), token.encode()):
            return JSONResponse({"detail": "missing or wrong token"}, 401)
        response = await call_next(request)
        response.headers["Content-Security-Policy"] = (
            "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'"
        )
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(ChaosError)
    async def on_error(request: Request, exc: ChaosError) -> Any:
        return JSONResponse({"detail": str(exc)}, 404 if "no single experiment" in str(exc) else 400)

    def asset(name: str) -> str:
        return resources.files("wisen_sparkchaos.dashboard").joinpath(name).read_text(encoding="utf-8")

    @app.get("/", response_class=HTMLResponse)
    def index() -> Any:
        return HTMLResponse(asset("index.html"))

    @app.get("/app.js")
    def script() -> Any:
        return HTMLResponse(asset("app.js"), media_type="text/javascript")

    @app.get("/app.css")
    def style() -> Any:
        return HTMLResponse(asset("app.css"), media_type="text/css")

    @app.get("/api/overview")
    def overview() -> Any:
        rows = chaos.store.history(limit=1000)
        done = {p.value for p in TERMINAL}
        results = chaos._campaign_results(None)
        from ..scoring import assess_risks, score

        return {
            "counts": {v: sum(r["verdict"] == v for r in rows) for v in ("passed", "failed", "inconclusive")},
            "active": [r for r in rows if r["phase"] not in done],
            "open_cleanup": [r["id"] for r in rows if r["phase"] == "cleanup_required"],
            "score": score(results).model_dump(mode="json"),
            "risks": [r.model_dump(mode="json") for r in assess_risks(results, include_untested=False)],
        }

    @app.get("/api/experiments")
    def experiments(text: str = "", verdict: str = "", limit: int = 50, offset: int = 0) -> Any:
        return chaos.store.history(text=text or None, verdict=verdict or None, limit=limit, offset=offset)

    @app.get("/api/experiments/{exp_id}")
    def experiment(exp_id: str) -> Any:
        status = chaos.store.status(exp_id)
        if status["verdict"] is None:
            return {"status": status, "result": None, "propagation": None}
        result = chaos.result(status["id"])
        return {
            "status": status,
            "result": result.model_dump(mode="json", exclude={"evidence"}),
            "propagation": graph_dict(result),
        }

    @app.get("/api/experiments/{exp_id}/evidence")
    def evidence(exp_id: str, text: str = "", limit: int = 200) -> Any:
        return [e.model_dump(mode="json") for e in chaos.store.evidence(exp_id, text, max(1, min(limit, 1000)))]

    @app.post("/api/experiments/{exp_id}/abort")
    def abort(exp_id: str) -> Any:
        return {"requested": chaos.store.request_abort(exp_id, "stopped from the dashboard")}

    @app.post("/api/check")
    def check(body: dict[str, Any] = Body(...)) -> Any:
        text = body.get("definition")
        if not isinstance(text, str):
            raise HTTPException(422, "definition must be text")
        loaded = experiment_from_dict(parse_document(text))
        return chaos.plan(loaded.experiment, save=False).to_dict()

    @app.get("/api/catalog")
    def catalogs() -> Any:
        return {
            "scenarios": [{**s.model_dump(), "cleanup": s.cleanup} for s in catalog().values()],
            "faults": [c.describe().model_dump(mode="json") for c in fault_types().values()],
        }

    @app.get("/api/safety")
    def safety() -> Any:
        return {
            "policy": chaos.policy.tightened_by(admin_policy()).model_dump(mode="json"),
            "audit": chaos.store.audit_log(100),
        }

    return app


def serve(config: ChaosConfig, *, host: str = "127.0.0.1", port: int = 8765, allow_remote: bool = False) -> None:
    remote = host not in LOOPBACK
    if remote and not allow_remote:
        raise ConfigurationError(f"{host} is not a loopback address; add --allow-remote to expose the dashboard")
    if host in ("0.0.0.0", "::"):  # noqa: S104  # nosec B104 - refused here, not bound
        raise ConfigurationError("bind a specific address, so that the Host header can be checked")
    try:
        import uvicorn
    except ImportError as exc:
        raise OptionalDependencyError("The dashboard", "dashboard", "uvicorn") from exc
    token = secrets.token_urlsafe(24)
    app = create_app(config, token=token, hosts={host} if remote else None, protect_reads=remote)
    print(f"Dashboard: http://{host}:{port}/#token={token}", flush=True)
    if remote:
        print("Traffic is not encrypted. Put a TLS proxy in front of it on untrusted networks.", flush=True)
    uvicorn.run(app, host=host, port=port, log_level="warning")

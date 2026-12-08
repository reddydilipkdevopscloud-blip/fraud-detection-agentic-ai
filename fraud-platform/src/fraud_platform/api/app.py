"""FastAPI application factory (Phase 2: transaction ingestion).

create_app() wires settings, JSON logging, the request-id middleware,
the dual-mode database engine (url | lakebase) and the routers. The
module-level `app` is the uvicorn entrypoint; tests build their own
instance via create_app(Settings(...)) with an injected database.
"""

from __future__ import annotations

import hmac
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Request, Response

from ..common import logging as flog
from ..common.config import Settings, get_settings
from ..common.db import build_engine, build_session_factory
from . import metrics
from .routers import health, monitor, reviews, transactions


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    flog.configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.engine = build_engine(settings)
        app.state.session_factory = build_session_factory(app.state.engine)
        flog.log_event(
            "api_startup", status="success", environment=settings.environment
        )
        yield
        app.state.engine.dispose()
        flog.log_event("api_shutdown", status="success")

    app = FastAPI(
        title=settings.app_name,
        version="0.2.0",
        lifespan=lifespan,
    )
    app.state.settings = settings

    @app.middleware("http")
    async def request_middleware(request: Request, call_next):
        """Correlation id + structured request logs (path in log fields
        only; bounded, non-sensitive labels)."""

        def route_template() -> str:
            """Route TEMPLATE (/v1/transactions/{id}), never the raw
            path — cardinality hygiene for the metrics labels."""
            route = request.scope.get("route")
            if route is None:
                endpoint = request.scope.get("endpoint")
                for candidate in app.routes:
                    if getattr(candidate, "endpoint", None) is not None and (
                        candidate.endpoint == endpoint
                    ):
                        route = candidate
                        break
            return getattr(route, "path", "unmatched")

        request_id = request.headers.get("X-Request-ID") or flog.new_request_id()
        flog.set_request_id(request_id)
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception as exc:
            # scope["route"]/"endpoint" are set by the router DURING
            # call_next — resolve the template only after it ran.
            route = route_template()
            metrics.HTTP_REQUESTS.labels(
                method=request.method, route=route, status="500"
            ).inc()
            metrics.HTTP_LATENCY.labels(
                method=request.method, route=route
            ).observe(time.perf_counter() - started)
            flog.log_event(
                "api_request",
                status="error",
                method=request.method,
                path=request.url.path,
                error=flog.classify_error(exc),
            )
            flog.set_request_id("")
            raise
        response.headers["X-Request-ID"] = request_id
        route = route_template()
        metrics.HTTP_REQUESTS.labels(
            method=request.method, route=route, status=str(response.status_code)
        ).inc()
        metrics.HTTP_LATENCY.labels(method=request.method, route=route).observe(
            time.perf_counter() - started
        )
        flog.log_event(
            "api_request",
            status=str(response.status_code),
            method=request.method,
            path=request.url.path,
            latency_ms=round((time.perf_counter() - started) * 1000.0, 1),
        )
        flog.set_request_id("")
        return response

    app.include_router(health.router)
    app.include_router(transactions.router)
    app.include_router(reviews.router)
    app.include_router(monitor.router)

    # Prometheus exposition (Phase 11). Internal endpoint — but C2
    # hardens it: when FRAUD_METRICS_API_KEYS is set, scrapers must
    # authenticate (Authorization: Bearer <key> or X-Metrics-Key), so a
    # NetworkPolicy gap alone never exposes the metrics. Unset keys:
    # open in development (local scrapers), 503 fail-closed in production.
    @app.get("/metrics", include_in_schema=False)
    def prometheus_metrics(
        authorization: str | None = Header(default=None),
        x_metrics_key: str | None = Header(default=None, alias="X-Metrics-Key"),
    ) -> Response:
        settings = app.state.settings
        keys = settings.metrics_api_keys
        if keys:
            supplied = None
            if x_metrics_key:
                supplied = x_metrics_key
            elif authorization and authorization.lower().startswith("bearer "):
                supplied = authorization[7:].strip()
            if not supplied:
                raise HTTPException(
                    status_code=401,
                    detail="Metrics key required (Authorization: Bearer or X-Metrics-Key).",
                )
            if not any(hmac.compare_digest(k, supplied) for k in keys):
                raise HTTPException(status_code=403, detail="Invalid metrics key.")
        elif settings.environment == "production":
            raise HTTPException(
                status_code=503,
                detail="Metrics authentication not configured (fail-closed).",
            )
        # Pull-time gauges refresh on scrape — a DB or broker outage
        # degrades a gauge, never the scrape itself.
        return Response(
            content=metrics.render_metrics(
                app.state.session_factory,
                broker_url=getattr(settings, "broker_url", None),
                queue_name=getattr(settings, "task_default_queue", None),
                redis_read_urls=getattr(settings, "redis_read_urls", None),
            ),
            media_type=metrics.CONTENT_TYPE_LATEST,
        )

    # Investigator console (Phase 9): XSS-safe static HTML/JS served at
    # /console — no innerHTML anywhere, DOM textContent rendering only.
    from fastapi.staticfiles import StaticFiles

    from ..dashboard import STATIC_DIR

    if STATIC_DIR.is_dir():
        app.mount(
            "/console",
            StaticFiles(directory=str(STATIC_DIR), html=True),
            name="console",
        )
    return app


app = create_app()

import json
import logging
import os
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from time import perf_counter

from fastapi import Request, Response
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

tracer = trace.get_tracer(__name__)
propagator = TraceContextTextMapPropagator()
logger = logging.getLogger("lr9")
requests_total = Counter(
    "http_requests_total", "HTTP requests", ["method", "endpoint", "status"]
)
duration = Histogram(
    "http_request_duration_seconds", "HTTP request duration", ["method", "endpoint"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)
errors_total = Counter("errors_total", "HTTP responses with status 4xx or 5xx")


class JsonLogFormatter(logging.Formatter):
    def __init__(self, service_name):
        super().__init__()
        self.service_name = service_name

    def format(self, record):
        context = trace.get_current_span().get_span_context()
        log = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "service_name": self.service_name,
            "level": record.levelname,
            "message": record.getMessage(),
            "trace_id": trace.format_trace_id(context.trace_id) if context.is_valid else None,
            "span_id": trace.format_span_id(context.span_id) if context.is_valid else None,
        }
        for field in ("method", "endpoint", "status", "duration_ms", "order_id"):
            if hasattr(record, field):
                log[field] = getattr(record, field)
        if record.exc_info:
            log["exception"] = self.formatException(record.exc_info)
        return json.dumps(log, ensure_ascii=False)


def configure_logs(service_name):
    formatter = JsonLogFormatter(service_name)
    stream = logging.StreamHandler() # Обработчик, который выводит записи в консоль
    stream.setFormatter(formatter)
    logger.addHandler(stream)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    log_dir = os.getenv("APP_LOG_DIR")
    if log_dir:
        file = Path(log_dir) / f"{service_name}.log"
        file.parent.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(file, maxBytes=5_000_000, backupCount=2, encoding="utf-8")
        handler.setFormatter(formatter)
        logger.addHandler(handler)


def install(app, service_name):
    provider = TracerProvider(
        resource=Resource.create({"service.name": service_name}), sampler=ALWAYS_ON
    )
    exporter = OTLPSpanExporter(timeout=3)
    provider.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=1000))
    trace.set_tracer_provider(provider)
    configure_logs(service_name)

    for route in app.routes:
        for method in getattr(route, "methods", ()) or ():
            if getattr(route, "include_in_schema", False) and route.path != "/health":
                status = route.status_code or 200
                requests_total.labels(method, route.path, str(status))
                duration.labels(method, route.path)

    @app.get("/metrics", include_in_schema=False)
    def metrics():
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    @app.middleware("http")
    async def observe_request(request: Request, call_next):
        if request.url.path in {"/health", "/metrics", "/docs", "/openapi.json", "/redoc"}:
            return await call_next(request)

        parent = propagator.extract(dict(request.headers))
        method = request.method
        with tracer.start_as_current_span(method, context=parent, kind=SpanKind.SERVER) as span:
            start = perf_counter() # Измерение времени
            status = 500
            try:
                response = await call_next(request)
                status = response.status_code
                if span.get_span_context().is_valid and "X-Trace-Id" not in response.headers:
                    response.headers["X-Trace-Id"] = trace.format_trace_id(span.get_span_context().trace_id)
                return response
            finally:
                elapsed = perf_counter() - start
                endpoint = getattr(request.scope.get("route"), "path", "unmatched") # /orders/{order_id}
                span.update_name(f"{method} {endpoint}")
                span.set_attribute("http.request.method", method)
                span.set_attribute("http.route", endpoint)
                span.set_attribute("http.response.status_code", status)
                if status >= 500:
                    span.set_status(Status(StatusCode.ERROR))
                requests_total.labels(method, endpoint, str(status)).inc()
                duration.labels(method, endpoint).observe(elapsed)
                if status >= 400:
                    errors_total.inc()
                level = logging.ERROR if status >= 400 else logging.INFO
                logger.log(
                    level, "HTTP request",
                    extra={
                        "method": method, "endpoint": endpoint, "status": status,
                        "duration_ms": round(elapsed * 1000, 3),
                    },
                )


async def traced_request(client, method, url, *, headers=None, **kwargs):
    outgoing_headers = dict(headers or {})
    with tracer.start_as_current_span(f"HTTP {method}", kind=SpanKind.CLIENT) as span:
        propagator.inject(outgoing_headers)
        span.set_attribute("http.request.method", method)
        span.set_attribute("server.address", url.split("/")[2])
        response = await client.request(method, url, headers=outgoing_headers, **kwargs)
        span.set_attribute("http.response.status_code", response.status_code)
        if response.status_code >= 400:
            span.set_status(Status(StatusCode.ERROR))
        return response

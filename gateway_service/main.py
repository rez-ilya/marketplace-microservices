import os
from contextlib import asynccontextmanager

import httpx
import jwt
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from slowapi import Limiter
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

import consul_registry
from observability import install, traced_request

PROXY = "http://nginx"
SECRET = os.environ["AUTH_SECRET"]
LOGIN_LIMIT = os.environ["LOGIN_LIMIT"]
limiter = Limiter(key_func=get_remote_address)
service = consul_registry.make_registration("api-gateway", int(os.environ["PORT"]))


@asynccontextmanager
async def lifespan(app):
    async with httpx.AsyncClient(timeout=12) as client:
        app.state.client = client
        await consul_registry.register(service)
        try:
            yield
        finally:
            await consul_registry.deregister(service["ID"])


app = FastAPI(title="API Gateway", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.state.limiter = limiter


@app.exception_handler(RateLimitExceeded)
async def rate_limit_handler(request, error):
    return JSONResponse({"error": "Слишком много попыток входа", "limit": str(error.detail)}, status_code=429)


async def forward(request, target, *, auth=True, admin=False):
    if any(part in {".", ".."} for part in target.split("/")) or any(c in target for c in ("%", "?", "#", chr(92))):
        return JSONResponse({"error": "Недопустимый путь"}, status_code=400)

    headers = {
        key: request.headers[key]
        for key in ("content-type", "authorization", "idempotency-key")
        if key in request.headers
    }
    if auth:
        scheme, _, token = headers.get("authorization", "").partition(" ")
        try:
            if scheme.lower() != "bearer":
                raise jwt.InvalidTokenError()
            claims = jwt.decode(token, SECRET, algorithms=["HS256"], options={"require": ["sub", "exp", "role"]})
        except jwt.InvalidTokenError:
            return JSONResponse({"error": "Требуется действующий JWT"}, status_code=401)
        if admin and claims["role"] != "admin":
            return JSONResponse({"error": "Доступно только администратору"}, status_code=403)
        headers["X-User-Id"] = claims["sub"]

    try:
        upstream = await traced_request(
            request.app.state.client, request.method, PROXY + target, headers=headers,
            content=await request.body(), params=request.query_params.multi_items(),
        )
    except httpx.RequestError:
        return JSONResponse({"error": "Сервис недоступен"}, status_code=503)

    outgoing = {
        key: upstream.headers[key]
        for key in ("content-type", "location", "x-upstream")
        if key in upstream.headers
    }
    return Response(upstream.content, status_code=upstream.status_code, headers=outgoing)


@app.get("/health")
@app.get("/gateway/health")
def health():
    return {"status": "ok"}


@app.post("/auth/register", status_code=201)
@app.post("/api/auth/register", status_code=201)
async def register(request: Request):
    return await forward(request, "/api/auth/register", auth=False)


@app.post("/auth/login")
@app.post("/api/auth/login")
@limiter.limit(LOGIN_LIMIT)
async def login(request: Request):
    return await forward(request, "/api/auth/login", auth=False)


@app.get("/api/auth/me")
async def me(request: Request):
    return await forward(request, "/api/auth/me")


@app.api_route("/catalog/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
@app.api_route("/api/catalog/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def catalog(path: str, request: Request):
    write = request.method != "GET"
    return await forward(request, "/api/catalog/" + path, auth=write, admin=write)


@app.get("/orders")
@app.get("/api/orders")
async def orders(request: Request):
    return await forward(request, "/api/orders")


@app.post("/orders", status_code=201)
@app.post("/api/orders", status_code=201)
async def create_order(request: Request):
    return await forward(request, "/api/orders")


@app.api_route("/orders/{path:path}", methods=["GET", "POST"])
@app.api_route("/api/orders/{path:path}", methods=["GET", "POST"])
async def order_details(path: str, request: Request):
    return await forward(request, "/api/orders/" + path)


@app.get("/analytics/{path:path}")
@app.get("/api/analytics/{path:path}")
async def analytics(path: str, request: Request):
    return await forward(request, "/api/analytics/" + path)


@app.api_route("/graphql", methods=["GET", "POST"])
async def graphql(request: Request):
    return await forward(request, "/graphql")


@app.get("/api-docs")
@app.get("/api-docs/{path:path}")
async def api_docs(request: Request):
    return await forward(request, request.url.path, auth=False)


install(app, "gateway")

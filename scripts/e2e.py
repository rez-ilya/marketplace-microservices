"""Полный сценарий с проверкой Jaeger. Достаточно стандартной библиотеки Python."""
import json
import os
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE_URL = os.getenv("BASE_URL", "http://127.0.0.1:8080")
JAEGER_URL = os.getenv("JAEGER_URL", "http://127.0.0.1:16686")
OTLP_URL = os.getenv("OTLP_URL", "http://127.0.0.1:4318")
TRACE_ID = uuid.uuid4().hex
SPAN_ID = uuid.uuid4().hex[:16]
TRACE_HEADER = {"traceparent": f"00-{TRACE_ID}-{SPAN_ID}-01"}


def request(url, data=None, headers=None, method=None):
    body = None if data is None else json.dumps(data).encode()
    req = Request(url, data=body, headers={"Content-Type": "application/json", **(headers or {})}, method=method)
    try:
        with urlopen(req, timeout=5) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except HTTPError as error:
        return error.code, error.read().decode()


def api(path, status=200, data=None, auth=None, headers=None):
    received, result = request(BASE_URL + path, data, {**TRACE_HEADER, **(auth or {}), **(headers or {})})
    if received != status:
        raise RuntimeError(f"{path}: ожидался HTTP {status}, получен {received}: {result}")
    print(f"{'POST' if data is not None else 'GET'} {path} → {received}")
    return result


def wait(label, probe, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = probe()
        except URLError:
            result = None
        if result:
            return result
        time.sleep(0.5)
    raise RuntimeError(f"Истекло ожидание: {label}")


def confirmed(path, auth):
    status, data = request(BASE_URL + path, headers={**TRACE_HEADER, **auth})
    return data if status == 200 and data.get("status") == "CONFIRMED" else None


def publish_root(start, end):
    status, data = request(OTLP_URL + "/v1/traces", {"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "e2e-client"}}]},
        "scopeSpans": [{"scope": {"name": "lr9"}, "spans": [{
            "traceId": TRACE_ID, "spanId": SPAN_ID, "name": "Покупка в Marketplace",
            "kind": 3, "startTimeUnixNano": str(start), "endTimeUnixNano": str(end),
        }]}],
    }]})
    if status != 200:
        raise RuntimeError(f"Jaeger OTLP: {status} {data}")


def trace_services():
    status, result = request(f"{JAEGER_URL}/api/traces/{TRACE_ID}")
    if status != 200 or not result.get("data"):
        return None
    services = {p["serviceName"] for p in result["data"][0]["processes"].values()}
    required = {"e2e-client", "gateway", "auth", "order", "payment", "notification", "analytics"}
    if required <= services and services & {"catalog-1", "catalog-2"}:
        return services
    return None


def main():
    start = time.time_ns()
    wait("готовность Gateway", lambda: request(BASE_URL + "/health")[0] == 200)
    credentials = {"email": f"e2e-{TRACE_ID[:12]}@example.com", "password": "lr9_e2e_demo"}
    api("/auth/register", 201, credentials)
    token = api("/auth/login", data=credentials)["access_token"]
    auth = {"Authorization": f"Bearer {token}"}
    before = api("/analytics/summary", auth=auth)
    catalog = api("/catalog/products?ids=5", auth=auth)
    product = catalog["products"][0]
    print(f"Товар: {product['name']} | Catalog: {catalog['instance_id']}")
    payload = {"items": [{"productId": product["id"], "quantity": 1}]}
    key = {"Idempotency-Key": TRACE_ID}
    event = api("/orders", 201, payload, auth, key)
    order_id = event["orderId"]
    duplicate = api("/orders", 201, payload, auth, key)
    if duplicate["orderId"] != order_id:
        raise RuntimeError("Идемпотентный повтор вернул другой заказ")
    order = wait("CONFIRMED", lambda: confirmed(f"/orders/{order_id}", auth))
    if not order.get("transactionId"):
        raise RuntimeError("Заказ подтверждён без идентификатора оплаты")
    wait("проекция заказа в Analytics", lambda: confirmed(f"/analytics/orders/{order_id}", auth))
    after = api("/analytics/summary", auth=auth)
    if after["ordersByStatus"]["CONFIRMED"] < before["ordersByStatus"]["CONFIRMED"] + 1:
        raise RuntimeError("Число подтверждённых заказов в сводке не выросло")
    print(f"Заказ: {order_id} | {order['status']} | Оплата: {order['transactionId']}")
    print(f"Подтверждённые в Analytics: {before['ordersByStatus']['CONFIRMED']} → {after['ordersByStatus']['CONFIRMED']}")
    publish_root(start, time.time_ns())
    services = wait("единый трейс с Notification", trace_services)
    print("Сервисы в трейсе:", ", ".join(sorted(services)))
    print(f"E2E OK | {JAEGER_URL}/trace/{TRACE_ID}")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, URLError, KeyError, IndexError) as error:
        raise SystemExit(f"E2E FAIL: {error}")

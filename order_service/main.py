from observability import install, logger, propagator, traced_request, tracer
from messaging import process_message, declare_exchange, declare_queue, publish
from opentelemetry.trace import SpanKind
import aio_pika
import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime
import grpc
import httpx
import pybreaker
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
import consul_registry
from event_store import ConcurrencyError, EventStore
from order_aggregate import BusinessRuleError, rehydrate
from read_model import find_by_user, find_order, project
import payment_pb2
import payment_pb2_grpc

PORT = int(os.getenv("PORT", "8004"))
# адрес Kafka и топик событий заказов
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = "orders-events"
PAYMENT_GRPC_ADDR = os.getenv("PAYMENT_GRPC_ADDR", "payment:50051")
GRPC_TIMEOUT = 3
CB_FAIL_MAX = 3
CB_RESET_TIMEOUT = 10

# Event Store: единственный источник данных о заказах
event_store = EventStore()
# Kafka-producer, создаётся в lifespan
producer = None
exchange = None
http_client = None
requests_by_key = {}
creation_locks = {}


class OrderItemIn(BaseModel):
    productId: int
    quantity: int = Field(ge=1)


class OrderCreate(BaseModel):
    items: list[OrderItemIn] = Field(min_length=1)


service = consul_registry.make_registration("order-service", PORT)


@asynccontextmanager
async def lifespan(app):
    global producer, exchange, http_client
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")
    await producer.start()
    rabbit = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with rabbit, httpx.AsyncClient(timeout=5) as http_client:
        channel = await rabbit.channel(on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        exchange = await declare_exchange(channel)
        results = await declare_queue(channel, exchange, "orders.payment-results", "payment.completed", "payment.failed")
        await results.consume(handle_payment_result)
        read_model_task = asyncio.create_task(consume_read_model())
        await consul_registry.register(service)
        try:
            yield
        finally:
            read_model_task.cancel()
            await asyncio.gather(read_model_task, return_exceptions=True)
            await producer.stop()
            await consul_registry.deregister(service["ID"])


app = FastAPI(title="Order Service", version="1.0.0", lifespan=lifespan)


async def calc_total(items):
    ids = ",".join(str(item.productId) for item in items)
    try:
        r = await traced_request(http_client, "GET", "http://nginx/api/catalog/products", params={"ids": ids})
        r.raise_for_status()
    except httpx.HTTPError as error:
        raise HTTPException(503, "Каталог временно недоступен") from error

    prices = {}
    for product in r.json()["products"]:
        prices[product["id"]] = product["price"]

    total = 0
    for item in items:
        if item.productId not in prices:
            raise HTTPException(400, "Товар " + str(item.productId) + " не найден")
        total += prices[item.productId] * item.quantity
    return total


@app.get("/health")
def health():
    return {"status": "ok", "service": "orders"}


# загрузка событий заказа и восстановление состояния, 404 - если событий нет
def load_order(order_id):
    events = event_store.load(order_id)
    if not events:
        raise HTTPException(404, "Заказ не найден")
    return rehydrate(order_id, events)


# публикация события в Kafka; ключ orderId сохраняет порядок событий одного заказа
async def publish_event(event):
    with tracer.start_as_current_span(f"Kafka publish {event['eventType']}", kind=SpanKind.PRODUCER) as span:
        span.set_attribute("order.id", event["orderId"])
        headers = {}
        propagator.inject(headers)
        await producer.send_and_wait(
            KAFKA_TOPIC, value=json.dumps(event).encode(), key=event["orderId"].encode(),
            headers=[(key, value.encode()) for key, value in headers.items()],
        )


def record(order, command, *args):
    try:
        event_type, payload = command(*args)
        return event_store.append(order.id, event_type, payload, order.version)
    except (BusinessRuleError, ConcurrencyError) as error:
        raise HTTPException(409, str(error)) from error


async def handle_payment_result(message):
    async with process_message(message, requeue=True) as span:
        try:
            result = json.loads(message.body)
            order_id = result["orderId"]
            completed = message.routing_key == "payment.completed"
            if completed:
                transaction_id = result["transactionId"]
            else:
                reason = result["reason"]
        except (ValueError, KeyError, TypeError):
            await message.reject(requeue=False)
            return

        events = event_store.load(order_id)
        if not events:
            await message.reject(requeue=False)
            return

        span.set_attribute("order.id", order_id)
        order = rehydrate(order_id, events)
        if order.status == "CREATED":
            if completed:
                event = record(order, order.pay, transaction_id)
            else:
                event = event_store.append(order_id, "OrderCancelled", {"reason": reason}, order.version)
        else:
            # При повторной доставке публикуем то же событие и ту же версию.
            event = events[-1]
        await publish_event(event)
        if event["eventType"] == "OrderCancelled":
            await notify_cancellation(event, order.user_id)
        logger.info("Обработан результат %s", message.routing_key, extra={"order_id": order_id})


async def notify_cancellation(event, user_id):
    await publish(exchange, "order.cancelled", {
        "orderId": event["orderId"], "userId": user_id, "reason": event["payload"]["reason"],
    })


# подписка на топик: каждое событие обновляет read-модель, затем фиксируется offset
async def consume_read_model():
    consumer = AIOKafkaConsumer(KAFKA_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP, group_id=f"orders-read-model-{uuid.uuid4()}",
                                auto_offset_reset="earliest", enable_auto_commit=False)
    await consumer.start()
    try:
        async for message in consumer:
            event = json.loads(message.value)
            headers = {key: value.decode() for key, value in message.headers if value}
            parent = propagator.extract(headers)
            with tracer.start_as_current_span("Kafka project order", context=parent, kind=SpanKind.CONSUMER):
                project(event)
                await consumer.commit()
            print(now(), "[orders] read-модель:", event["eventType"], "offset =", message.offset,
                  "orderId =", event["orderId"])
    finally:
        await consumer.stop()


def require_owner(order_id, user_id):
    order = load_order(order_id)
    if order.user_id != user_id:
        raise HTTPException(404, "Заказ не найден")
    return order


@app.get("/orders")
def get_orders(x_user_id: str = Header()):
    return find_by_user(x_user_id)


@app.get("/orders/{order_id}")
def get_order(order_id: str, x_user_id: str = Header()):
    require_owner(order_id, x_user_id)
    order = find_order(order_id)
    if order is None:
        raise HTTPException(404, "Заказ ещё не готов для чтения")
    return order


@app.get("/orders/{order_id}/events")
def get_order_events(order_id: str, x_user_id: str = Header()):
    require_owner(order_id, x_user_id)
    return event_store.load(order_id)


@app.post("/orders", status_code=201)
async def create_order(data: OrderCreate, x_user_id: str = Header(),
                       idempotency_key: str | None = Header(default=None, max_length=128)):
    items = [item.model_dump() for item in data.items]
    key = (x_user_id, idempotency_key)
    lock = creation_locks.setdefault(key, asyncio.Lock()) if idempotency_key else nullcontext()
    async with lock:
        existing = requests_by_key.get(key) if idempotency_key else None
        if existing:
            event, published = existing
            if items != event["payload"]["items"]:
                raise HTTPException(409, "Idempotency-Key уже использован для другого заказа")
            if published:
                return event
        else:
            total = await calc_total(data.items)
            order = rehydrate(str(uuid.uuid4()), [])
            event = record(order, order.create, x_user_id, items, total)
            if idempotency_key:
                requests_by_key[key] = (event, False)

        await publish_event(event)
        await publish(exchange, "order.created", {
            "orderId": event["orderId"], "userId": x_user_id,
            "totalAmount": event["payload"]["totalAmount"],
        })
        if idempotency_key:
            requests_by_key[key] = (event, True)
        return event


@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: str, x_user_id: str = Header()):
    order = require_owner(order_id, x_user_id)
    if order.status == "CREATED":
        raise HTTPException(409, "Дождитесь результата оплаты")
    event = record(order, order.cancel)
    await publish_event(event)
    await notify_cancellation(event, x_user_id)
    return event


payment_channel = grpc.insecure_channel(PAYMENT_GRPC_ADDR)
payment_stub = payment_pb2_grpc.PaymentServiceStub(payment_channel)


def now():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


class BreakerLogger(pybreaker.CircuitBreakerListener):

    def state_change(self, cb, old_state, new_state):
        old_name = old_state.name.upper() if old_state else "-"
        print(now(), "[orders] Circuit Breaker", old_name, "->", new_state.name.upper())

    def failure(self, cb, exc):
        reason = exc.code().name if isinstance(exc, grpc.RpcError) else type(exc).__name__
        print(now(), "[orders] CB: ошибка", cb.fail_counter, "из", cb.fail_max, "-", reason)


payment_breaker = pybreaker.CircuitBreaker(
    fail_max=CB_FAIL_MAX,
    reset_timeout=CB_RESET_TIMEOUT,
    listeners=[BreakerLogger()],
    name="payment",
    throw_new_error_on_trip=False,
)


def payment_fallback(order_id, amount, reason):
    print(now(), "[orders] fallback для заказа", order_id, "-", reason)
    return {
        "orderId": order_id,
        "amount": amount,
        "transactionId": "fallback-tx",
        "status": "PROCESSING",
        "message": "Платёжная система временно недоступна. Платёж в обработке.",
        "fallback": True,
        "reason": reason,
        "circuitState": payment_breaker.current_state,
    }


def grpc_check_payment(order_id, amount, simulate_failure):
    request = payment_pb2.PaymentRequest(order_id=order_id, amount=amount, simulate_failure=simulate_failure)
    print(now(), "[orders] -> gRPC CheckPaymentStatus orderId =", order_id)
    with tracer.start_as_current_span("gRPC CheckPaymentStatus", kind=SpanKind.CLIENT):
        headers = {}
        propagator.inject(headers)
        response = payment_stub.CheckPaymentStatus(request, timeout=GRPC_TIMEOUT, metadata=list(headers.items()))
    return {"transactionId": response.transaction_id, "status": response.status, "message": response.message}


@app.get("/orders/check-payment/{order_id}")
async def check_payment(order_id: str, simulate_failure: bool = False, x_user_id: str = Header()):
    amount = require_owner(order_id, x_user_id).total_amount
    print(now(), "[orders] check-payment orderId =", order_id, "simulate_failure =", simulate_failure,
          "| CB:", payment_breaker.current_state.upper())
    try:
        result = await asyncio.to_thread(payment_breaker.call, grpc_check_payment, order_id, amount, simulate_failure)
    except pybreaker.CircuitBreakerError:
        return payment_fallback(order_id, amount, "Circuit Breaker OPEN: запрос в Payment не отправлялся")
    except grpc.RpcError as e:
        return payment_fallback(order_id, amount, "ошибка gRPC " + e.code().name)
    return {"orderId": order_id, "amount": amount, **result, "fallback": False,
            "circuitState": payment_breaker.current_state}


install(app, "order")

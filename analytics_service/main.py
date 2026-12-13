from observability import install, propagator, tracer
from opentelemetry.trace import SpanKind
from prometheus_client import Gauge
import asyncio
import json
import os
from contextlib import asynccontextmanager
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
from fastapi import FastAPI, HTTPException
import consul_registry

PORT = int(os.getenv("PORT", "8005"))
# адрес Kafka, топик событий заказов и имя группы этого сервиса
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = "orders-events"
GROUP_ID = "analytics"
states = ("CREATED", "CONFIRMED", "CANCELLED")
order_count = Gauge("lr9_orders_by_status", "Orders in the Analytics projection", ["status"])
for state in states:
    order_count.labels(state).set(0)

# статус и сумма каждого заказа, id заказа -> данные; хранятся в памяти
orders = {}
# сколько событий обработано с момента чтения топика сначала
events_processed = 0

service = consul_registry.make_registration("analytics-service", PORT)


# при подключении статистика обнуляется и топик читается сначала: так данные восстанавливаются после падения
class ReadFromBeginning(ConsumerRebalanceListener):

    def __init__(self, consumer):
        self.consumer = consumer

    async def on_partitions_revoked(self, revoked):
        pass

    async def on_partitions_assigned(self, assigned):
        global events_processed
        orders.clear()
        events_processed = 0
        for state in states:
            order_count.labels(state).set(0)
        await self.consumer.seek_to_beginning(*assigned)
        print("[analytics] чтение топика", KAFKA_TOPIC, "сначала")


# учёт одного события в статистике
def apply_event(event):
    global events_processed
    order_id = event["orderId"]
    order = orders.get(order_id)
    if order and event["version"] <= order["version"]:
        return
    previous_status = order["status"] if order else None
    if event["eventType"] == "OrderCreated":
        order = {"status": "CREATED", "amount": event["payload"]["totalAmount"]}
        orders[order_id] = order
    elif order is None:
        return
    elif event["eventType"] == "OrderPaid":
        order["status"] = "CONFIRMED"
    elif event["eventType"] == "OrderCancelled":
        order["status"] = "CANCELLED"
    if previous_status != order["status"]:
        if previous_status:
            order_count.labels(previous_status).dec()
        order_count.labels(order["status"]).inc()
    order["version"] = event["version"]
    events_processed += 1


# подписка на топик: каждое событие попадает в статистику, затем фиксируется offset
async def consume_events():
    consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=GROUP_ID,
                                auto_offset_reset="earliest", enable_auto_commit=False)
    consumer.subscribe(topics=[KAFKA_TOPIC], listener=ReadFromBeginning(consumer))
    await consumer.start()
    try:
        async for message in consumer:
            event = json.loads(message.value)
            headers = {key: value.decode() for key, value in message.headers if value}
            with tracer.start_as_current_span(
                f"Kafka analytics {event['eventType']}", context=propagator.extract(headers), kind=SpanKind.CONSUMER
            ) as span:
                span.set_attribute("order.id", event["orderId"])
                apply_event(event)
                await consumer.commit()
            print("[analytics] <- Kafka", event["eventType"], "offset =", message.offset, "orderId =", event["orderId"])
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(app):
    await consul_registry.register(service)
    # фоновая подписка на Kafka
    consumer_task = asyncio.create_task(consume_events())

    yield

    consumer_task.cancel()
    await asyncio.gather(consumer_task, return_exceptions=True)
    await consul_registry.deregister(service["ID"])


app = FastAPI(title="Analytics Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "service": "analytics"}


# статистика по заказам, агрегированная из событий Kafka
@app.get("/analytics/summary")
def get_summary():
    by_status = {"CREATED": 0, "CONFIRMED": 0, "CANCELLED": 0}
    total_amount = 0
    paid_amount = 0
    for order in orders.values():
        by_status[order["status"]] += 1
        total_amount += order["amount"]
        if order["status"] == "CONFIRMED":
            paid_amount += order["amount"]
    total_orders = len(orders)
    average_amount = round(total_amount / total_orders, 2) if total_orders else 0
    return {
        "totalOrders": total_orders,
        "ordersByStatus": by_status,
        "totalAmount": total_amount,
        "paidAmount": paid_amount,
        "averageAmount": average_amount,
        "eventsProcessed": events_processed,
    }

@app.get("/analytics/orders/{order_id}")
def get_order_projection(order_id: str):
    if order_id not in orders:
        raise HTTPException(404, "Заказ ещё не обработан аналитикой")
    return {"orderId": order_id, **orders[order_id]}


install(app, "analytics")

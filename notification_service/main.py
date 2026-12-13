import json
import os
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI

import consul_registry
from messaging import process_message, declare_exchange, declare_queue
from observability import install, logger

sent = set()
service = consul_registry.make_registration("notification-service", int(os.environ["PORT"]))


async def on_event(message):
    async with process_message(message) as span:
        try:
            data = json.loads(message.body)
            order_id = data["orderId"]
        except (ValueError, KeyError, TypeError):
            await message.reject(requeue=False)
            return
        span.set_attribute("order.id", order_id)
        key = (message.routing_key, order_id)
        if key not in sent:
            sent.add(key)
            logger.info("Уведомление: %s", message.routing_key, extra={"order_id": order_id})


@asynccontextmanager
async def lifespan(app):
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        exchange = await declare_exchange(channel)
        queue = await declare_queue(channel, exchange, "notification.events", "payment.completed", "order.cancelled")
        await queue.consume(on_event)
        await consul_registry.register(service)
        try:
            yield
        finally:
            await consul_registry.deregister(service["ID"])


app = FastAPI(title="Notification Service", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


install(app, "notification")

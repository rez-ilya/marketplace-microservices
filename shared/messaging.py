import json
from contextlib import asynccontextmanager

import aio_pika
from opentelemetry.trace import SpanKind

from observability import propagator, tracer

EXCHANGE_NAME = "marketplace"
DLX_NAME = "marketplace.dlx"
DLQ_NAME = "marketplace.dead-letters"


async def declare_exchange(channel):
    return await channel.declare_exchange(EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC, durable=True)


async def declare_queue(channel, exchange, name, *keys):
    dlx = await channel.declare_exchange(DLX_NAME, aio_pika.ExchangeType.FANOUT, durable=True)
    dlq = await channel.declare_queue(DLQ_NAME, durable=True)
    await dlq.bind(dlx)
    queue = await channel.declare_queue(name, durable=True, arguments={"x-dead-letter-exchange": DLX_NAME})
    for key in keys:
        await queue.bind(exchange, routing_key=key)
    return queue


async def publish(exchange, key, payload):
    with tracer.start_as_current_span(f"RabbitMQ publish {key}", kind=SpanKind.PRODUCER) as span:
        span.set_attribute("order.id", payload["orderId"])
        headers = {}
        propagator.inject(headers)
        message = aio_pika.Message(
            json.dumps(payload).encode(),
            headers=headers,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await exchange.publish(message, routing_key=key)


@asynccontextmanager
async def process_message(message, *, requeue=False):
    async with message.process(requeue=requeue, ignore_processed=True):
        with tracer.start_as_current_span(
            f"RabbitMQ consume {message.routing_key}",
            context=propagator.extract(message.headers or {}),
            kind=SpanKind.CONSUMER,
        ) as span:
            yield span

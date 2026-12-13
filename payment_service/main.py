import json
import os
import uuid
from contextlib import asynccontextmanager

import aio_pika
import grpc
from fastapi import FastAPI
from opentelemetry.trace import SpanKind

import consul_registry
import payment_pb2
import payment_pb2_grpc
from messaging import process_message, declare_exchange, declare_queue, publish
from observability import install, logger, propagator, tracer

CARD_LIMIT = 100000
results = {}
exchange = None
service = consul_registry.make_registration("payment-service", int(os.environ["PORT"]))


async def on_order_created(message):
    async with process_message(message, requeue=True) as span:
        try:
            data = json.loads(message.body)
            order_id = data["orderId"]
            total = float(data["totalAmount"])
        except (ValueError, KeyError, TypeError):
            await message.reject(requeue=False)
            return
        span.set_attribute("order.id", order_id)
        if order_id not in results:
            if total > CARD_LIMIT:
                key = "payment.failed"
                result = {"event": "PaymentFailed", "reason": "Превышен лимит карты"}
            else:
                key = "payment.completed"
                result = {"event": "PaymentCompleted", "transactionId": str(uuid.uuid4())}
            results[order_id] = (key, {**result, "orderId": order_id, "userId": data["userId"]})
        key, result = results[order_id]
        await publish(exchange, key, result)
        logger.info(result["event"], extra={"order_id": order_id})


class PaymentService(payment_pb2_grpc.PaymentServiceServicer):

    # проверка платежа: SUCCESS, FAILED (лимит карты) или ошибка UNAVAILABLE (имитация сбоя)
    async def CheckPaymentStatus(self, request, context):
        parent = propagator.extract(dict(context.invocation_metadata()))
        with tracer.start_as_current_span("gRPC CheckPaymentStatus", context=parent, kind=SpanKind.SERVER):
            return await self.check_payment(request, context)

    async def check_payment(self, request, context):

        # имитация падения сервиса: клиент получит ошибку с кодом UNAVAILABLE
        if request.simulate_failure:
            print("[payment] -> gRPC UNAVAILABLE orderId =", request.order_id)
            await context.abort(grpc.StatusCode.UNAVAILABLE, "Платёжная система недоступна (simulate_failure)")

        # тот же лимит карты, что и в саге: это отказ в оплате, а не сбой сервиса
        if request.amount > CARD_LIMIT:
            response = payment_pb2.PaymentResponse(transaction_id="", status="FAILED",
                                                   message="Превышен лимит карты")
        else:
            response = payment_pb2.PaymentResponse(transaction_id=str(uuid.uuid4()), status="SUCCESS",
                                                   message="Платёж проведён")
        print("[payment] -> gRPC", response.status, "orderId =", request.order_id)
        return response



@asynccontextmanager
async def lifespan(app):
    global exchange
    server = grpc.aio.server()
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentService(), server)
    server.add_insecure_port("[::]:" + os.environ.get("GRPC_PORT", "50051"))
    await server.start()
    try:
        connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
        async with connection:
            channel = await connection.channel(on_return_raises=True)
            await channel.set_qos(prefetch_count=1)
            exchange = await declare_exchange(channel)
            queue = await declare_queue(channel, exchange, "payment.order-created", "order.created")
            await queue.consume(on_order_created)
            await consul_registry.register(service)
            try:
                yield
            finally:
                await consul_registry.deregister(service["ID"])
    finally:
        await server.stop(2)


app = FastAPI(title="Payment Service", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


install(app, "payment")

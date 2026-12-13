import sys
import grpc
import payment_pb2
import payment_pb2_grpc

# адрес gRPC-сервера Payment (можно передать аргументом)
TARGET = sys.argv[1] if len(sys.argv) > 1 else "localhost:50051"


# один вызов CheckPaymentStatus с таймаутом 3 секунды, вывод ответа или кода ошибки
def check(stub, order_id, amount, simulate_failure=False):
    request = payment_pb2.PaymentRequest(order_id=order_id, amount=amount, simulate_failure=simulate_failure)
    print("->", order_id, "amount =", amount, "simulate_failure =", simulate_failure)
    try:
        response = stub.CheckPaymentStatus(request, timeout=3)
        print("<- status =", response.status, "| transaction_id =", response.transaction_id,
              "| message =", response.message)
    except grpc.RpcError as e:
        print("<- ошибка gRPC:", e.code().name, "|", e.details())


# три сценария: успех, отказ по лимиту, имитация сбоя
with grpc.insecure_channel(TARGET) as channel:
    stub = payment_pb2_grpc.PaymentServiceStub(channel)
    check(stub, "test-1", 990)
    check(stub, "test-2", 129980)
    check(stub, "test-3", 990, simulate_failure=True)

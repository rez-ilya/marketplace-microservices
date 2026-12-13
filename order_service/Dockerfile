FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
ENV PORT=8004

WORKDIR /app
COPY requirements.txt .
COPY --from=shared observability-requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt -r observability-requirements.txt
COPY . .
COPY --from=shared observability.py messaging.py ./
# генерация gRPC-кода из общего контракта (контекст proto задан в docker-compose.yml)
COPY --from=proto payment.proto .
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. payment.proto

# exec нужен, чтобы uvicorn получил SIGTERM от docker stop и успел удалиться из Consul
CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port $PORT"]

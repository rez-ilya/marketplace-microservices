FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
COPY --from=shared observability-requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt -r observability-requirements.txt
COPY . .
COPY --from=shared observability.py messaging.py ./
# генерация gRPC-кода из общего контракта (контекст proto задан в docker-compose.yml)
COPY --from=proto payment.proto .
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. payment.proto

COPY --from=shared consul_registry.py .
CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port $PORT"]

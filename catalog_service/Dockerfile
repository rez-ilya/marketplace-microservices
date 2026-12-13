FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
ENV PORT=8002

WORKDIR /app
COPY requirements.txt .
COPY --from=shared observability-requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt -r observability-requirements.txt
COPY . .
COPY --from=shared observability.py messaging.py ./

CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port $PORT"]

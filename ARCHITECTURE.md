# Архитектура Marketplace

## C4 · Уровень контейнеров

```mermaid
flowchart TD
    Client["Клиент / k6"] -->|HTTP| Gateway["API Gateway · FastAPI"]
    subgraph Marketplace["Marketplace · Docker Compose"]
        Gateway --> Nginx["Nginx · маршрутизация и балансировка"]
        Nginx --> Auth["Auth"]
        Nginx --> C1["Catalog 1"]
        Nginx --> C2["Catalog 2"]
        Nginx --> Order["Order"]
        Nginx --> Analytics["Analytics"]
        Nginx --> GraphQL["GraphQL Gateway"]
        GraphQL --> Order
        GraphQL --> C1
        GraphQL --> C2
        C1 --> DB[("PostgreSQL")]
        C2 --> DB
        Order -->|Стоимость товаров| Nginx
        Order -->|События заказов| Kafka["Kafka"]
        Kafka -->|Проекция заказов| Order
        Kafka --> Analytics
        Order -->|Команда оплаты| Rabbit["RabbitMQ"]
        Rabbit -->|Новый заказ| Payment["Payment"]
        Payment -->|Результат оплаты| Rabbit
        Rabbit -->|Результат оплаты| Order
        Rabbit --> Notification["Notification"]
        Order -->|gRPC: проверка оплаты| Payment
        GraphQL -.->|Обнаружение сервисов| Consul["Consul"]
    end
```

## Наблюдаемость

```mermaid
flowchart TD
    Apps["Gateway и бизнес-сервисы"]
    Apps -->|OTLP| Jaeger["Jaeger"]
    Apps -->|JSON-логи| Promtail["Promtail"]
    Promtail --> Loki["Loki"]
    Prometheus["Prometheus"] -->|Scrape /metrics| Apps
    Grafana["Grafana"] --> Prometheus
    Grafana --> Loki
    Grafana --> Jaeger
    Apps -.->|Регистрация и health checks| Consul["Consul"]
```

## Контейнеры

| Компонент | Порт в сети Compose | Ответственность и технология |
|---|---:|---|
| API Gateway | 8080 | FastAPI, JWT, RBAC, SlowAPI, проксирование и HTTP-метрики |
| Nginx | 80 | Внутренние маршруты, round-robin двух Catalog, переключение при сетевой ошибке |
| Auth | 8001 | FastAPI, регистрация, хеширование паролей, выпуск JWT |
| Catalog 1 / 2 | 8002 / 8003 | FastAPI, CRUD каталога, один PostgreSQL для обеих реплик |
| Order | 8004 | FastAPI, Event Store, CQRS, Saga, gRPC-клиент и Circuit Breaker |
| Analytics | 8005 | FastAPI, проекция событий Kafka и статистика заказов |
| Payment | 8006 / 50051 | Обработка оплаты из RabbitMQ, повторная публикация сохранённого результата, gRPC для проверки |
| Notification | 8007 | Подписка на RabbitMQ и имитация уведомления записью в Loki |
| GraphQL Gateway | 4000 | Ariadne, запрос заказов пользователя с деталями товаров |
| PostgreSQL | 5432 | Персистентные товары и тестовые данные при первом запуске |
| RabbitMQ | 5672 | События саги и очередь недоставленных сообщений |
| Kafka | 9092 | Топик `orders-events`, события для проекций Order и Analytics |
| Consul | 8500 | Регистрация Gateway и бизнес-сервисов, проверки доступности, discovery для GraphQL |
| Jaeger / Loki / Promtail | 16686 / 3100 / 9080 | Трейсы OTLP, хранилище и сбор логов |
| Prometheus / Grafana | 9090 / 3000 | Сбор метрик и дашборды |

## Процесс заказа

1. Gateway проверяет JWT и сам передаёт Order идентификатор клиента. Операции записи в Catalog требуют роль `admin`. Swagger UI доступен через `/api-docs/`, [описание REST API](docs/openapi.yaml) лежит в репозитории.
2. Order читает цены из Catalog, записывает `OrderCreated`, публикует его в Kafka и отправляет `order.created` в RabbitMQ.
3. Payment публикует `payment.completed` или `payment.failed`. При успехе Order сохраняет `OrderPaid`, а Kafka-проекции переводят заказ в `CONFIRMED`. При отказе создаётся `OrderCancelled`. Notification фиксирует отправку уведомления в логах.
4. HTTP и брокеры передают W3C Trace Context. Трейс одной покупки связывает Gateway, Auth, Catalog, Order, Payment, Notification и Analytics. Nginx передаёт заголовки трассировки между приложениями. Для демонстрации имеет отдельные access-логи с адресом upstream.

## Хранение и повторная обработка

В Catalog данные общие и переживают перезапуск реплик. В Order Event Store и кэш ключей идемпотентности хранятся в памяти. Payment хранит результат с идентификатором транзакции по `orderId` в памяти, а Kafka-проекции учитывают версии событий. При повторе запроса ключ относится к паре «пользователь, ключ». Повтор с изменёнными позициями получает HTTP 409. Доставка RabbitMQ допускает повтор сообщения. Учебная гарантия идемпотентности действует в пределах текущего запуска. Между записью в память и публикацией в двух брокерах отсутствует общая транзакция. Перезапуск Auth сбрасывает зарегистрированных пользователей, а перезапуск Order сбрасывает историю, используемую командами заказа. Две реплики предусмотрены для Catalog; остальные сервисы запускаются по одному экземпляру.

# Marketplace · Лабораторная работа №9

Шесть бизнес-сервисов поднимаются одним Docker Compose. Два экземпляра Catalog используют общий PostgreSQL. Order хранит события в памяти и публикует их в Kafka. Saga оплаты работает через RabbitMQ. Схема и роли сервисов описаны в [ARCHITECTURE.md](ARCHITECTURE.md).

## Запуск

Распакуй архив и открой терминал в каталоге, где лежит `docker-compose.yml`. Нужны Docker с Compose v2.17+ и BuildKit, Python 3.11+ для сценария и отчёта, а также свободные локальные порты из таблицы ниже. Останови старое окружение ЛР №1–8, если оно запущено: часть имён контейнеров и портов совпадает. На первом запуске Docker скачает образы и соберёт приложения. В ZIP уже есть `.env` с локальными демонстрационными значениями. После клонирования репозитория, где `.env` игнорируется, создай его из `.env.example`.

```powershell
# Только если .env отсутствует:
Copy-Item .env.example .env
```

```bash
docker compose up -d
docker compose ps -a
```

Дождись статуса `healthy` у Gateway и приложений. У `kafka-init` штатный результат — `Exited (0)`: топик создан. При ошибке посмотри `docker compose logs --tail 100 <service>`. Для остановки используй `docker compose down`. PostgreSQL хранит товары в именованном томе `catalog-data`. Удаление томов командой `docker compose down -v` сбрасывает сохранённые данные.

| Сервис | Интерфейс |
|---|---|
| Gateway / Swagger UI | [localhost:8080/api-docs/](http://127.0.0.1:8080/api-docs/) |
| Consul | [localhost:8500](http://127.0.0.1:8500) |
| Grafana | [localhost:3000](http://127.0.0.1:3000), пользователь `admin`, пароль `GRAFANA_PASSWORD` из `.env` |
| Jaeger | [localhost:16686](http://127.0.0.1:16686) |
| Prometheus | [localhost:9090/targets](http://127.0.0.1:9090/targets) |
| RabbitMQ | [localhost:15672](http://127.0.0.1:15672), учётные данные из `.env` |
| Kafka UI | [localhost:8090](http://127.0.0.1:8090) |

## Автоматический сценарий заказа

```bash
python scripts/e2e.py
```

Сценарий регистрирует нового пользователя, получает JWT, берёт тестовый товар из PostgreSQL и создаёт заказ. Повтор с тем же `Idempotency-Key` должен вернуть тот же заказ. Затем скрипт ждёт статус `CONFIRMED`, сверяет проекцию и сводку Analytics и находит единый трейс с Notification в Jaeger. При успехе он выводит `E2E OK` и ссылку на трейс. Запускай сценарий отдельно от нагрузочного прогона, чтобы сравнить сводку Analytics до и после одной покупки.

Пример запроса `POST /orders` с `Authorization: Bearer <JWT>` и `Idempotency-Key: demo-key`:

```json
{"items":[{"productId":5,"quantity":1}]}
```

Сразу возвращается HTTP 201 с событием `OrderCreated` и полем `orderId`. После оплаты `GET /orders/{id}` возвращает `status: CONFIRMED` и `transactionId`. Эти примеры описывают контракт. Для отчёта используй ответы из своего прогона.

## Нагрузочный тест

Темп теста задают VU: сценарий проходит плато 20, 50 и 100 VU, длится 120 секунд и повторяет «логин → чтение каталога → создание заказа». Grafana показывает метрики Gateway, потребление CPU и RSS процессов Python и доступность целей Prometheus. Для штатного замера выбери на дашборде «ЛР №9 — нагрузка и ресурсы» интервал прогона. Для профиля нагрузки повышаем лимит логина, чтобы HTTP 429 от штатной настройки не определял измерение.

```powershell
$env:LOGIN_LIMIT = "30000/1 minute"
docker compose up -d gateway
docker compose run --rm k6 run --out json=/out/baseline.json /scripts/checkout.js
python scripts/load_report.py out/baseline.json out/baseline.html
```

В Bash вместо строки PowerShell используй `export LOGIN_LIMIT="30000/1 minute"`. Открой `out/baseline.html` в браузере. В нём будут графики k6 и таблица с RPS, p50, p95, p99 и долей HTTP-ошибок на плато. Максимум среди измеренных плато показывает результат выбранного прогона. Если верхнее плато прошло без ошибок, предел системы в этом тесте не достигнут.

## Отказ одного экземпляра Catalog

1. Убедись, что оба Catalog работают и Gateway отвечает. Запусти приведённый ниже k6 во втором окне.
2. Во время плато 50 или 100 VU в первом окне выполни `docker stop catalog-1` и запиши время команды.
3. Проверь через Gateway, что `instance_id` в ответе стал `catalog-2`: `curl.exe http://127.0.0.1:8080/catalog/products?ids=5` (в Bash используй `curl`). Проверь, что товар тот же и k6 продолжает создавать заказы. Посмотри RPS, задержку, ошибки и панель доступности Grafana в момент остановки.
4. После прогона верни экземпляр через `docker compose start catalog-1`. Верни обычный лимит командой `Remove-Item Env:LOGIN_LIMIT` (Bash: `unset LOGIN_LIMIT`), затем выполни `docker compose up -d gateway`.

```bash
docker compose run --rm k6 run --out json=/out/failover.json /scripts/checkout.js
python scripts/load_report.py out/failover.json out/failover.html
```

Если пороги k6 не пройдены, команда вернёт ненулевой код. JSON всё равно пригоден для анализа завершённого прогона. Сравни p95, RPS и долю ошибок до и после остановки. Тест создания HTTP-заказов не измеряет время до подтверждения оплаты; для этого используется E2E.

## Материалы для отчёта и защиты

- `docker compose ps -a` после запуска и список зарегистрированных сервисов в Consul.
- Вывод E2E с идентификатором заказа, подтверждением Analytics и скриншот трейса в Jaeger.
- Параметры обоих прогонов k6, графики из HTML и скриншоты Grafana в интервале нагрузки. Для отказа приложи время остановки и ответ Gateway от `catalog-2`.
- Схема, таблица сервисов и ссылки на API из [ARCHITECTURE.md](ARCHITECTURE.md), выводы по фактическим замерам и URL своего GitHub-репозитория.

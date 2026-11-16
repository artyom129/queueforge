<div align="center">

# QueueForge

**Фоновые задачи, которые переживают падения, дубли и медленные воркеры.**

Отправьте работу по HTTP: QueueForge сохранит её в PostgreSQL, опубликует через транзакционный outbox в Redis и выполнит на воркерах с повторами, таймаутами, отменой и очередью «мёртвых» задач.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7.4-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-34%20unit%20%2B%206%20integration-2f7d4f)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

[English](README.md) · **Русский** · [Қазақша](README.kk.md)

</div>

## Что гарантируется

| Проблема | Как QueueForge с ней справляется |
|---|---|
| API падает между «сохранено» и «в очереди» | Задача и её событие outbox фиксируются одной транзакцией; публикатор переносит события в Redis. |
| Два одинаковых запроса одновременно | Уникальный `idempotency_key` определяет победителя в PostgreSQL; проигравший получает ту же задачу с `deduplicated: true`. |
| Два воркера взяли одну задачу | Захват — переход состояния с блокировкой строки в PostgreSQL; каждый захват получает новый `execution_token`, завершить задачу может только его владелец. |
| Воркер умер посреди задачи | Heartbeat истекает, reaper записывает потерянную попытку и отправляет задачу на повтор или в DLQ; старый воркер отсечён. |
| Redis потерял извлечённый элемент | Проход сверки заново публикует готовые задачи `QUEUED` через `ZADD NX`. |
| Задача падает снова и снова | Экспоненциальная пауза с ограниченным разбросом, затем очередь мёртвых задач с ручным возвратом. |
| Задача зависла или её надо остановить | `timeout_seconds` на каждую задачу и кооперативная отмена выполняющихся. |
| Кто-то хочет запустить произвольный код | Отправить можно только типы задач, заранее зарегистрированные в приложении. |

## Архитектура

```mermaid
flowchart LR
    C["Клиент"] -->|"POST /api/v1/jobs"| API["FastAPI"]
    API --> PG[("PostgreSQL<br/>задачи + outbox")]
    PG --> OB["Публикатор outbox"]
    OB --> RQ[("Redis<br/>очереди + расписание")]
    S["Планировщик"] --> RQ
    RQ -->|"BZPOPMIN"| W["Воркеры"]
    W -->|"захват / завершение"| PG
    W --> CB["Подписанный callback"]
    W --> DLQ["Очередь мёртвых задач"]
    API --> SSE["Поток статусов SSE"]
```

## Что нового в этой версии

| Что | Как теперь работает |
|---|---|
| Подписанные callback-и | Задайте `QUEUEFORGE_CALLBACK_SECRET`, и каждый callback несёт `X-QueueForge-Signature: t=<unix>,v1=<hmac-sha256 от "t.тело">`, поэтому получатель может доказать, что вызов пришёл от QueueForge. |
| Callback-и не уходят внутрь вашей сети | `callback_url` на localhost, частные диапазоны, link-local или метаданные облака (`169.254.169.254`) отклоняется при отправке задачи. Прямо перед отправкой хост разрешается ещё раз и отклоняется, если теперь указывает внутрь. Для закрытой compose-сети есть `QUEUEFORGE_CALLBACK_ALLOW_PRIVATE_NETWORKS=true`. |
| Аккуратный отказ на плохом URL | Неверный адрес callback записывается как неудачная доставка и не вылетает из цикла воркера. |

Проверка callback на стороне получателя:

```python
import hashlib, hmac

def verify(body: bytes, header: str, secret: str) -> bool:
    parts = dict(item.split("=", 1) for item in header.split(","))
    expected = hmac.new(secret.encode(), f"{parts['t']}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, parts["v1"])
```

## Быстрый старт

```bash
docker compose up --build
```

Compose запускает PostgreSQL, Redis, миграции, API, публикатор outbox, планировщик и воркер. `.env.example` в `.env` копируйте только чтобы поменять значения по умолчанию.

- Swagger: `http://localhost:8000/docs`
- Готовность: `http://localhost:8000/api/v1/health/ready`
- Метрики: `http://localhost:8000/api/v1/metrics`

Больше воркеров: `docker compose up --build --scale worker=4`.

## Отправить задачу

```bash
curl -i -X POST http://localhost:8000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "type": "generate_report",
    "payload": {"customer_id": 421},
    "priority": 5,
    "max_retries": 3,
    "timeout_seconds": 60,
    "idempotency_key": "report-customer-421",
    "callback_url": "https://hooks.example.com/queueforge"
  }'
```

```json
{
  "id": "9e6d61e4-528b-4d76-84b0-8063c6101c78",
  "status": "queued",
  "created_at": "2026-08-19T10:00:00Z",
  "queue_name": "default",
  "deduplicated": false
}
```

Следить в реальном времени: `curl -N http://localhost:8000/api/v1/jobs/<JOB_ID>/events`. Отменить: `POST /api/v1/jobs/<JOB_ID>/cancel`.

### Демо-задачи

| Тип | Данные | Что показывает |
|---|---|---|
| `echo` | `{"message": "hello"}` | Возвращает данные |
| `slow_task` | `{"seconds": 3}` | Таймауты и отмену |
| `unstable_task` | `{"fail_until_attempt": 2}` | Падает на 1-й и 2-й попытках, проходит на 3-й; детерминированно |

## Состояния задачи

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    [*] --> SCHEDULED
    QUEUED --> RUNNING
    SCHEDULED --> RUNNING
    RUNNING --> COMPLETED
    RUNNING --> RETRYING
    RETRYING --> RUNNING
    RUNNING --> FAILED
    RUNNING --> DEAD_LETTER
    RETRYING --> DEAD_LETTER
    QUEUED --> CANCELLED
    SCHEDULED --> CANCELLED
    RETRYING --> CANCELLED
    RUNNING --> CANCELLED
```

Из конечных состояний машина состояний не возвращает в `RUNNING`. Возврат из DLQ — явное действие оператора, оно сбрасывает запас повторов.

## Очереди и доставка

- Готовые очереди — отсортированные множества Redis (`queueforge:queue:critical`, `:default`, `:low`). Оценка складывается из приоритета и времени поступления: сначала высокий приоритет, внутри приоритета FIFO.
- Воркеры ждут на `BZPOPMIN`, поэтому пустая очередь не тратит процессор.
- Отложенные задачи и повторы ждут в `queueforge:schedule`; Lua-скрипт атомарно переносит наступившие в нужную очередь.
- Доставка «хотя бы один раз». Элемент множества — это ID задачи, поэтому повторная публикация того же события безвредна.
- Пауза перед повтором: `min(base * 2^retry, max)` с разбросом ±10% (по умолчанию 1 с, потолок 60 с).

## Идемпотентность при гонке

Наивное `if not exists(key): create(key)` пропускает оба запроса. QueueForge вставляет запись с уникальным ограничением внутри транзакции, ловит `IntegrityError` и возвращает проигравшему задачу победителя. Строку outbox пишет только победившая транзакция. `tests/integration/test_idempotency.py` шлёт восемь одновременных запросов и проверяет, что задача и строка outbox ровно одна.

## Настройка

| Переменная | По умолчанию | Смысл |
|---|---|---|
| `QUEUEFORGE_API_KEY` | пусто | Если задан, изменяющие запросы требуют `X-API-Key` |
| `QUEUEFORGE_RETRY_BASE_DELAY_SECONDS` | `1.0` | Первая пауза перед повтором |
| `QUEUEFORGE_RETRY_MAX_DELAY_SECONDS` | `60.0` | Потолок паузы |
| `QUEUEFORGE_WORKER_LOST_AFTER_SECONDS` | `30.0` | Возраст heartbeat, после которого воркер считается потерянным |
| `QUEUEFORGE_CALLBACK_MAX_ATTEMPTS` | `3` | Попыток доставки callback |
| `QUEUEFORGE_CALLBACK_SECRET` | пусто | HMAC-секрет для `X-QueueForge-Signature` |
| `QUEUEFORGE_CALLBACK_ALLOW_PRIVATE_NETWORKS` | `false` | Разрешить callback-и на внутренние адреса |

Полный список в `.env.example`.

## Запуск без Docker

```bash
python -m venv .venv
python -m pip install -e ".[dev]"
alembic upgrade head
uvicorn app.main:app --reload
queueforge outbox        # каждый в своём терминале
queueforge scheduler
queueforge worker
```

## Наблюдаемость

`/api/v1/health/live`, `/api/v1/health/ready` (PostgreSQL и Redis), `/api/v1/metrics` и `/api/v1/workers`. Метрики: принятые задачи, исходы, повторы, задержки, исходы callback (включая `blocked`), heartbeat и outbox. Логи в JSON.

## Тесты

```bash
pytest tests/unit                       # 34 теста, сервисы не нужны
pytest -m integration tests/integration  # 6 тестов на PostgreSQL + Redis
ruff check .
```

CI поднимает PostgreSQL и Redis, применяет миграции и запускает всё с покрытием.

## Структура

```text
app/
├── api/          маршруты и зависимости
├── callbacks/    отправка callback, проверка адреса и подпись
├── core/         настройки, машина состояний, метрики, логи, безопасность
├── database/     модели и репозитории
├── queue/        производитель, потребитель, публикатор outbox, DLQ
├── scheduler/    планировщик и сверка
├── services/     сервис задач и политика повторов
├── tasks/        зарегистрированные обработчики
└── workers/      цикл воркера, исполнитель, heartbeat, reaper
alembic/          миграции
docs/             архитектура, надёжность, примеры API
tests/            модульные и интеграционные тесты
```

Подробнее: [ARCHITECTURE](docs/ARCHITECTURE.md), [RELIABILITY](docs/RELIABILITY.md), [примеры API](docs/API_EXAMPLES.md).

## Чего здесь нет намеренно

QueueForge не выполняет присланный пользователем код и не пытается повторить все возможности Celery. Он показывает решения по надёжности, которые полноценный фреймворк обычно прячет.

## Автор

Koncha Artyom, [github.com/artyom129](https://github.com/artyom129). Беру фриланс по бэкенду.

## Лицензия

[MIT](LICENSE)

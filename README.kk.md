<div align="center">

# QueueForge

**Құлауларға, қайталамаларға және баяу воркерлерге төтеп беретін фондық тапсырмалар.**

Жұмысты HTTP арқылы жіберіңіз: QueueForge оны PostgreSQL-де сақтайды, транзакциялық outbox арқылы Redis-ке жариялайды және воркерлерде қайталаулармен, уақыт шектеулерімен, тоқтатумен және «өлі» тапсырмалар кезегімен орындайды.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7.4-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-34%20unit%20%2B%206%20integration-2f7d4f)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

[English](README.md) · [Русский](README.ru.md) · **Қазақша**

</div>

## Не кепілдік беріледі

| Мәселе | QueueForge қалай шешеді |
|---|---|
| API «сақталды» мен «кезекте» арасында құлайды | Тапсырма мен оның outbox оқиғасы бір транзакцияда бекітіледі; жариялаушы оқиғаларды Redis-ке көшіреді. |
| Бір уақытта екі бірдей сұраныс | Бірегей `idempotency_key` жеңімпазды PostgreSQL-де анықтайды; жеңілгені `deduplicated: true` белгісімен сол тапсырманы алады. |
| Екі воркер бір тапсырманы алды | Алу — PostgreSQL-дегі жол құлыпталған күй ауысуы; әр алу жаңа `execution_token` алады, тапсырманы тек оның иесі аяқтай алады. |
| Воркер тапсырма ортасында өлді | Heartbeat мерзімі өтеді, reaper жоғалған әрекетті жазып, тапсырманы қайталауға немесе DLQ-ға жібереді; ескі воркер шеттетіледі. |
| Redis алынған элементті жоғалтты | Салыстыру өтімі дайын `QUEUED` тапсырмаларды `ZADD NX` арқылы қайта жариялайды. |
| Тапсырма қайта-қайта құлайды | Шектелген шашыраңқы экспоненциалды үзіліс, содан кейін қолмен қайтаруы бар өлі тапсырмалар кезегі. |
| Тапсырма қатып қалды немесе тоқтату керек | Әр тапсырмаға `timeout_seconds` және орындалып жатқандарды кооперативті тоқтату. |
| Біреу кез келген кодты іске қосқысы келеді | Тек қосымшада алдын ала тіркелген тапсырма түрлерін жіберуге болады. |

## Архитектура

```mermaid
flowchart LR
    C["Клиент"] -->|"POST /api/v1/jobs"| API["FastAPI"]
    API --> PG[("PostgreSQL<br/>тапсырмалар + outbox")]
    PG --> OB["Outbox жариялаушысы"]
    OB --> RQ[("Redis<br/>кезектер + кесте")]
    S["Жоспарлағыш"] --> RQ
    RQ -->|"BZPOPMIN"| W["Воркерлер"]
    W -->|"алу / аяқтау"| PG
    W --> CB["Қол қойылған callback"]
    W --> DLQ["Өлі тапсырмалар кезегі"]
    API --> SSE["SSE күй ағыны"]
```

## Осы нұсқада не жаңа

| Не | Қазір қалай жұмыс істейді |
|---|---|
| Қол қойылған callback-тер | `QUEUEFORGE_CALLBACK_SECRET` орнатыңыз, сонда әр callback `X-QueueForge-Signature: t=<unix>,v1=<"t.дене" HMAC-SHA256>` тақырыбын алып жүреді, сондықтан алушы шақырудың QueueForge-тен келгенін дәлелдей алады. |
| Callback-тер желіңіздің ішіне кірмейді | localhost, жеке ауқымдар, link-local немесе бұлт метадеректері (`169.254.169.254`) көрсетілген `callback_url` тапсырма жіберілгенде қабылданбайды. Жіберер алдында хост қайта шешіледі және енді ішке нұсқаса қабылданбайды. Жабық compose желісі үшін `QUEUEFORGE_CALLBACK_ALLOW_PRIVATE_NETWORKS=true` бар. |
| Қате URL-де ұқыпты бас тарту | Дұрыс емес callback мекенжайы сәтсіз жеткізу ретінде жазылады және воркер циклінен шығып кетпейді. |

Алушы жақта callback-ті тексеру:

```python
import hashlib, hmac

def verify(body: bytes, header: str, secret: str) -> bool:
    parts = dict(item.split("=", 1) for item in header.split(","))
    expected = hmac.new(secret.encode(), f"{parts['t']}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, parts["v1"])
```

## Жылдам бастау

```bash
docker compose up --build
```

Compose PostgreSQL, Redis, миграциялар, API, outbox жариялаушысы, жоспарлағыш және воркерді іске қосады. `.env.example` файлын `.env`-ке тек әдепкі мәндерді өзгерту үшін көшіріңіз.

- Swagger: `http://localhost:8000/docs`
- Дайындық: `http://localhost:8000/api/v1/health/ready`
- Метрикалар: `http://localhost:8000/api/v1/metrics`

Көбірек воркер: `docker compose up --build --scale worker=4`.

## Тапсырма жіберу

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

Нақты уақытта бақылау: `curl -N http://localhost:8000/api/v1/jobs/<JOB_ID>/events`. Тоқтату: `POST /api/v1/jobs/<JOB_ID>/cancel`.

### Демо тапсырмалар

| Түрі | Деректер | Не көрсетеді |
|---|---|---|
| `echo` | `{"message": "hello"}` | Деректерді қайтарады |
| `slow_task` | `{"seconds": 3}` | Уақыт шектеулері мен тоқтату |
| `unstable_task` | `{"fail_until_attempt": 2}` | 1 және 2 әрекетте құлайды, 3-де өтеді; детерминирленген |

## Тапсырма күйлері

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

Соңғы күйлерден күй машинасы `RUNNING`-ке қайтармайды. DLQ-дан қайтару — оператордың нақты әрекеті, ол қайталау қорын қалпына келтіреді.

## Кезектер және жеткізу

- Дайын кезектер — Redis-тің сұрыпталған жиындары (`queueforge:queue:critical`, `:default`, `:low`). Баға басымдық пен келу уақытынан құралады: алдымен жоғары басымдық, бір басымдық ішінде FIFO.
- Воркерлер `BZPOPMIN` күтеді, сондықтан бос кезек процессорды жұмсамайды.
- Кейінге қалдырылған және қайталанатын тапсырмалар `queueforge:schedule` ішінде күтеді; Lua скрипті мерзімі жеткендерін атомарлы түрде кезекке көшіреді.
- Жеткізу «кем дегенде бір рет». Жиын элементі — тапсырма ID-і, сондықтан сол оқиғаны қайта жариялау зиянсыз.
- Қайталау алдындағы үзіліс: `min(base * 2^retry, max)` ±10% шашыраумен (әдепкі 1 с, шегі 60 с).

## Жарыс кезіндегі идемпотенттілік

Қарапайым `if not exists(key): create(key)` екі сұранысты да өткізеді. QueueForge транзакция ішінде бірегей шектеумен жазады, `IntegrityError` ұстайды және жеңілгенге жеңімпаздың тапсырмасын қайтарады. Outbox жолын тек жеңген транзакция жазады. `tests/integration/test_idempotency.py` сегіз бір мезгілдегі сұраныс жіберіп, тапсырма мен outbox жолы дәл біреу екенін тексереді.

## Баптау

| Айнымалы | Әдепкі | Мағынасы |
|---|---|---|
| `QUEUEFORGE_API_KEY` | бос | Орнатылса, өзгертетін сұраныстар `X-API-Key` талап етеді |
| `QUEUEFORGE_RETRY_BASE_DELAY_SECONDS` | `1.0` | Алғашқы қайталау үзілісі |
| `QUEUEFORGE_RETRY_MAX_DELAY_SECONDS` | `60.0` | Үзіліс шегі |
| `QUEUEFORGE_WORKER_LOST_AFTER_SECONDS` | `30.0` | Воркер жоғалды деп есептелетін heartbeat жасы |
| `QUEUEFORGE_CALLBACK_MAX_ATTEMPTS` | `3` | Callback жеткізу әрекеттері |
| `QUEUEFORGE_CALLBACK_SECRET` | бос | `X-QueueForge-Signature` үшін HMAC құпиясы |
| `QUEUEFORGE_CALLBACK_ALLOW_PRIVATE_NETWORKS` | `false` | Ішкі мекенжайларға callback-ке рұқсат беру |

Толық тізім `.env.example` ішінде.

## Docker-сіз іске қосу

```bash
python -m venv .venv
python -m pip install -e ".[dev]"
alembic upgrade head
uvicorn app.main:app --reload
queueforge outbox        # әрқайсысы өз терминалында
queueforge scheduler
queueforge worker
```

## Бақылау

`/api/v1/health/live`, `/api/v1/health/ready` (PostgreSQL және Redis), `/api/v1/metrics` және `/api/v1/workers`. Метрикалар: қабылданған тапсырмалар, нәтижелер, қайталаулар, кідірістер, callback нәтижелері (`blocked` қоса), heartbeat және outbox. Логтар JSON пішімінде.

## Тесттер

```bash
pytest tests/unit                       # 34 тест, сервистер керек емес
pytest -m integration tests/integration  # PostgreSQL + Redis-те 6 тест
ruff check .
```

CI PostgreSQL мен Redis-ті көтереді, миграцияларды қолданады және бәрін қамтумен іске қосады.

## Құрылым

```text
app/
├── api/          маршруттар және тәуелділіктер
├── callbacks/    callback жіберу, мекенжайды тексеру және қолтаңба
├── core/         баптаулар, күй машинасы, метрикалар, логтар, қауіпсіздік
├── database/     модельдер және репозиторийлер
├── queue/        өндіруші, тұтынушы, outbox жариялаушысы, DLQ
├── scheduler/    жоспарлағыш және салыстыру
├── services/     тапсырма сервисі және қайталау саясаты
├── tasks/        тіркелген өңдеушілер
└── workers/      воркер циклі, орындаушы, heartbeat, reaper
alembic/          миграциялар
docs/             архитектура, сенімділік, API мысалдары
tests/            модульдік және интеграциялық тесттер
```

Толығырақ: [ARCHITECTURE](docs/ARCHITECTURE.md), [RELIABILITY](docs/RELIABILITY.md), [API мысалдары](docs/API_EXAMPLES.md).

## Мұнда әдейі жоқ нәрселер

QueueForge пайдаланушы жіберген кодты орындамайды және Celery-дің барлық мүмкіндігін қайталауға тырыспайды. Ол толық фреймворк әдетте жасыратын сенімділік шешімдерін көрсетеді.

## Автор

Koncha Artyom, [github.com/artyom129](https://github.com/artyom129). Бэкенд бойынша фрилансқа ашықпын.

## Лицензия

[MIT](LICENSE)

# Архитектура MoloFlow Gateway

Документ объясняет, как устроен сервер **MoloFlow Gateway**, как он выполняет HTTP-эндпоинты и как держит в онлайне Python-ботов (Telegram / Discord) в режиме 24/7 даже на серверах с 512 МБ RAM.

---

## 1. Назначение

**MoloFlow Gateway** — отдельный легковесный Node.js-сервер (Fastify + MongoDB), который:
1. Принимает публичные API-запросы `/v1/:enterpriseId/:slug` и проверяет ключ `X-Molo-Key` по SHA-256 хешу.
2. Запускает JS/TS-скрипты и одноразовые Python-скрипты.
3. Запускает постоянных Python-ботов (`aiogram`, `discord.py` и др.) и следит за их стабильной работой.
4. Даёт Python-ботам прямой доступ к MoloDB предприятия (`moloflow_db.py`).

---

## 2. Структура `src/`

```text
src/
├─ server.ts                        # Точка входа (HTTP + keep-alive + запуск супервизора)
├─ serverless.ts                    # Обёртка для serverless-хостингов (Vercel)
├─ app.ts                           # Конфигурация Fastify, CORS, /health и /health/diagnostics
├─ config/env.ts                    # Валидация .env через zod
├─ database/mongo.ts                # Подключение к MongoDB, getEndpoints(), getTenantDb()
├─ routes/
│  ├─ public.ts                     # Публичный шлюз /v1/:enterpriseId/:slug
│  ├─ publish.ts                    # Админ-API (/api/v1/publish, /api/v1/unpublish, /api/v1/bots)
│  └─ molodb.ts                     # Единая точка операций MoloDB (executeGatewayMoloDbOp + HTTP-роут)
└─ plugins/
   ├─ auth.ts                       # Проверка X-Molo-Key и X-Gateway-Publish-Key (timingSafeEqual)
   ├─ executor.ts                   # Исполнение JS/TS/Python эндпоинтов и делегирование БД в molodb.ts
   ├─ logger.ts                     # Логи с маскировкой токенов + журнал важных событий gateway_events (TTL 7д)
   ├─ leader.ts                     # Режим лидерства (standalone или кластерный лиз в gateway_leader)
   ├─ supervisor.ts                 # Сторож ботов/памяти раз в 20с и graceful shutdown
   ├─ pythonManager.ts              # Оркестратор ботов: старт, стоп, рестарт, hot-reload, автоподъём
   ├─ pyodideTransport.ts           # Barrel-реэкспорт модулей Pyodide-транспорта
   ├─ python/
   │  ├─ moloflowDbSource.ts        # Встроенный исходник moloflow_db.py
   │  ├─ nativeRunner.ts            # Запуск через системный Python 3 (воркспейс, pip, SIGTERM->SIGKILL)
   │  └─ pyodideBootstrap.ts        # Bootstrap внутри Pyodide (изоляция ботов, шим потоков discord.py, GC)
   └─ pyodide/
      ├─ pypiResolver.ts            # Подбор WASM-пакетов Pyodide и скачивание pure-Python wheels с PyPI
      ├─ nodeBridges.ts             # Сетевые мосты Node.js (fetch + WebSocket) для WASM
      └─ aiohttpBridgeSource.ts     # Реализация aiohttp поверх сетевых мостов Node.js
```

---

## 3. Как запускаются Python-боты

Шлюз автоматически выбирает движок при старте:

### Вариант 1: Native Python 3 (VPS / Docker с Python 3)
- Если в системе найден `python3` / `python` (`findPythonExecutable()`), код бота выкладывается во временную директорию, зависимости ставятся через `pip install --target`, и каждый бот запускается как отдельный процесс `python -u _molo_runner.py`.
- Это самый экономичный режим по памяти и совместимости.
- Супервизор читает RSS процесса из `/proc/<pid>/status` и перезапускает конкретный процесс, если он упал или превысил `BOT_MAX_MEMORY_MB`.

### Вариант 2: Node-Pyodide (WASM Python — Enzonic и хостинги без Python)
- Если на сервере есть только Node.js (например, бесплатный контейнер на 512 МБ RAM), поднимается **один общий экземпляр Pyodide WASM** внутри процесса Node.js.
- Каждый бот изолирован в своей папке `/home/pyodide/bots/<enterpriseId>_<moduleId>`, со своим `sys.path`, `contextvars.ContextVar("_CURRENT_BOT_KEY")` (чтобы логи и HTTP-запросы не смешивались между ботами) и асинхронной задачей `_runner()` в едином event loop.
- Так как в WASM нет нативных сокетов, вся библиотека `aiohttp` (`aiohttpBridgeSource.ts`) подменена на прослойку, которая передаёт HTTP-запросы и WebSocket-соединения в Node.js (`nodeBridges.ts` -> `fetch` / `ws`).
- **Шим для `discord.py`**: в WASM нельзя создавать системные ОС-потоки (`RuntimeError: can't start new thread` в `KeepAliveHandler`). В `pyodideBootstrap.ts` перехватывается `threading.Thread.start`: если это heartbeat-поток Discord, он автоматически запускается как `asyncio.Task` внутри event loop.

---

## 4. Контроль памяти и почему раньше бот "падал, но продолжал работать"

На контейнере 512 МБ один загруженный Pyodide с `pydantic_core`, `aiogram` и `discord.py` занимает ~450–460 МБ (~88–90% лимита) — это нормальный базовый объём WASM + V8.

Раньше происходила следующая ошибка:
1. Порог тревоги стоял на 82%, поэтому сторож раз в 2 минуты вызывал `recyclePyodideRuntime()`.
2. Та функция останавливала бота и обнуляла `pyodideInstancePromise = null`, создавая **второй** экземпляр WASM внутри того же процесса Node.js, при этом линейная память первого WASM не освобождалась — память взлетала до 99% (509/512 МБ), а старые/новые задачи конфликтовали.

**Как это исправлено сейчас:**
- `recyclePyodideRuntime()` полностью удалён: экземпляр Pyodide создаётся **один раз** на процесс и никогда не пересоздаётся внутри одного Node-процесса.
- При достижении порога (94% для Pyodide, 85% для native Python) вызывается `trimPyodideMemory()`: очищает кэши PyPI в Node (`clearPyodideResolverCaches()`), удаляет старые `.whl`/`.zip` из `/tmp` в MEMFS, запускает `gc.collect()` в Python и `globalThis.gc()` в V8 — **без остановки работающих ботов**.
- В `package.json` скрипт `start` запускает Node с `--expose-gc --max-old-space-size=192`, чтобы V8 не раздувал JS-кучу, ориентируясь на память физической хост-ноды.
- Хэш исходников бандла хранится в виде SHA-256 (64 байта вместо хранения всех исходников в RAM), а `vendorZipBase64` больше не кэшируется в памяти после распаковки.

---

## 5. Автоподъём, Hot-Reload и самодиагностика

- **Сверка с БД** (`ensureGatewayBotsAlive`, раз в 60с + при `/health`): проверяет опубликованные эндпоинты в `gateway_endpoints` лёгкой проекцией (без скачивания тяжёлых бандлов для уже работающих ботов).
- **Hot-Reload** (`startBotHotReloadWatcher`, раз в 20с): сначала читает только одно поле `updatedAt` из коллекции `modules`, и только если время изменилось — пересчитывает SHA-256 и перезапускает бота.
- **Падения и перезапуск**: при сбое задачи/процесса срабатывает автоподъём с экспоненциальной задержкой (`3с -> 6с -> 15с -> 30с -> 60с`).
- **Логи и алерты (`logger.ts`)**: токены Telegram (`/bot123456:XXX`) автоматически маскируются; в MongoDB (`gateway_events`, TTL 7 дней) пишутся только значимые события с антиспамом; опционально шлются алерты в Telegram (`GATEWAY_ALERT_TG_TOKEN`, `GATEWAY_ALERT_TG_CHAT`).

---

## 6. Основные переменные окружения (`.env`)

| Переменная | Назначение |
| --- | --- |
| `PORT`, `HOST` | Порт и хост HTTP-сервера (по умолчанию `4000`, `0.0.0.0`) |
| `MONGODB_URI` | Строка подключения к MongoDB (та же, что у MoloFlow) |
| `GATEWAY_PUBLISH_KEY` | Секретный ключ для `/api/v1/publish`, `/api/v1/bots`, `/health/diagnostics` |
| `GATEWAY_PUBLIC_URL` | Публичный URL шлюза для самопинга `/health` раз в 4 минуты |
| `GATEWAY_BOTS_ENABLED` | `true` — запускать ботов, `false` — только HTTP API |
| `GATEWAY_MEMORY_LIMIT_MB` | `0` — определять автоматически из Linux cgroup; иначе явный лимит в МБ |
| `BOT_MAX_MEMORY_MB` | Лимит RSS на одного бота в режиме native Python |
| `GATEWAY_EXIT_ON_MEMORY` | `true` — завершать процесс при критическом OOM (только если хостинг сам перезапускает контейнер) |
| `GATEWAY_CLUSTER_MODE` | `false` (standalone по умолчанию) или `true` для резервного failover через лиз |
| `GATEWAY_DB_EVENT_LOGS` | `true` — писать важные события жизненного цикла в коллекцию `gateway_events` |
| `GATEWAY_ALERT_TG_TOKEN` / `GATEWAY_ALERT_TG_CHAT` | Опциональный бот и чат для уведомлений о падениях/перезапусках шлюза |

---

## 7. Деплой

- **Enzonic / Node-хостинг (512 МБ RAM)**: `npm run build` -> `npm start` (`node --expose-gc --max-old-space-size=192 dist/server.js`).
- **VPS / Docker**: `Dockerfile` устанавливает Node 22 + `python3` + `tini`, боты работают в нативном Python с минимальным потреблением RAM.
- **Vercel (только stateless HTTP-эндпоинты)**: `vercel.json` использует современный формат (`functions` + `rewrites` на `api/index.js` без конфликта со старым `builds`). Для постоянно работающих polling-ботов нужен постоянный контейнер (Enzonic / VPS / Docker).

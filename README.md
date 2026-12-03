# Практична робота №8 — Асинхронна обробка черг та HLS

**Варіант 6 — будівельні матеріали**

Повний конвеєр обробки відеозавдань: RabbitMQ (AMQP 0-9-1) → Go Producer → конкурентний Worker Pool із QoS, ACK/NACK і Dead Letter Exchange → HTTP-сервер HLS із плеєром `hls.js`.

## Що реалізовано

| Рівень | Функціональність |
|---|---|
| 1 | `docker-compose.yml` з RabbitMQ 3-management; модель `VideoTask`; Producer із persistent-публікацією; Worker з `autoAck=false` та ручним ACK |
| 2 | `Qos(3)`, пул із 3 горутин, graceful shutdown через `signal.NotifyContext` + `WaitGroup`; HLS-маніфест і 3 сегменти; MIME/CORS/Cache-Control; сторінка плеєра |
| 3 | DLX `tasks_dlx` (direct), DLQ `video_tasks_dlq`, binding `dead_letter`; `Nack(false,false)` для пошкодженого JSON і непідтримуваної роздільності; демонстраційна сторінка `static/index.html` |

## Структура

```
cmd/producer/main.go      публікація завдань (-count, -raw, -raw-file)
cmd/worker/main.go        пул воркерів, ACK/NACK, DLX, graceful shutdown
cmd/server/main.go        HTTP-сервер :8080 (HLS + static)
internal/queue/queue.go   підключення та декларація топології
model/task.go             VideoTask, допустимі resolution
hls/                      playlist.m3u8, segment_000..002.ts
static/index.html         плеєр hls.js + журнал завантаження сегментів
demo/                     некоректні payload для перевірки DLQ
screenshots/              скриншоти реального запуску
report/                   звіт (HTML + PDF)
```

## Запуск

```bash
# 1. Брокер
docker compose up -d
# вебпанель: http://localhost:15672  (guest / guest)

# 2. Worker (окремий термінал)
go run ./cmd/worker

# 3. Коректні завдання
go run ./cmd/producer -count 6

# 4. Перевірка DLQ: пошкоджений JSON і resolution 4k
go run ./cmd/producer -raw-file demo/malformed.json
go run ./cmd/producer -raw-file demo/unsupported.json

# 5. HLS-сервер (окремий термінал)
go run ./cmd/server
# плеєр:   http://localhost:8080/
# маніфест: http://localhost:8080/hls/playlist.m3u8
```

Перевірка заголовків:

```bash
curl -I http://localhost:8080/hls/playlist.m3u8
curl -I http://localhost:8080/hls/segment_000.ts
```

Очікувано: `application/vnd.apple.mpegurl` + `no-cache` для плейлиста, `video/MP2T` + `max-age=3600` для сегмента, `Access-Control-Allow-Origin: *` для обох.

## Результати

- 9 завдань успішно оброблено пулом із трьох горутин (prefetch = 3).
- 2 некоректні повідомлення перенаправлено до `video_tasks_dlq` без втрати.
- Усі 3 HLS-сегменти віддано зі статусом `200 OK`; потік відтворюється у браузері, помилок у консолі немає.

### Скриншоти

![Черга до запуску воркера](screenshots/01-rabbitmq-backlog.png)
*Рис. 1. 9 завдань у `video_tasks` до запуску воркера.*

![DLQ після обробки](screenshots/02-rabbitmq-dlq.png)
*Рис. 2. Після обробки: основна черга порожня, у DLQ — 2 повідомлення.*

![Відтворення HLS](screenshots/03-hls-player.png)
*Рис. 3. Відтворення HLS-потоку та журнал завантаження сегментів.*

![Логи сервісів](screenshots/04-console-logs.png)
*Рис. 4. Логи Producer, Worker, HTTP-сервера та `curl -I`.*

## Як це працює

1. **Producer** серіалізує `VideoTask` у JSON і публікує його в durable-чергу `video_tasks` з `amqp.Persistent`.
2. **Worker** встановлює `Qos(3)`, запускає 3 горутини й читає спільний канал доставки. Валідне завдання обробляється ~1 с та підтверджується `Ack(false)`.
3. Пошкоджений JSON або `resolution`, відмінна від `1080p/720p/480p`, відхиляється через `Nack(false,false)`; RabbitMQ маршрутизує його через `tasks_dlx` у `video_tasks_dlq`.
4. **HTTP-сервер** віддає `hls/` із явними MIME-типами, CORS і політикою кешування, а `static/index.html` відтворює потік через `hls.js`.

## Звіт

- [`report/Практична_робота_8_Дурицький.pdf`](report/Практична_робота_8_Дурицький.pdf)
- [`report/report.html`](report/report.html)

## Примітки

- HLS-контент згенеровано FFmpeg у контейнері `jrottenberg/ffmpeg` (12 с, 3 сегменти по 4 с).
- Для навчального запуску використано стандартні guest/guest; у production ці дані слід винести в секрети та вимкнути guest-доступ.

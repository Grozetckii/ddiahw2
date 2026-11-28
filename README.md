# HW2: Kafka

---

## 📋 Описание

Реализована система генерации и обработки событий на Apache Kafka 3.8.0 (KRaft, 3 брокера) + Spring Boot 4.2.0.

**Компоненты:**
- **Kafka**: 3 брокера, топики `events` и `events.dlt` (3 партиции, RF=3, min.insync=2).
- **Продюсеры** (×3): `acks=all`, `enable.idempotence=true`, ключ = `user_id`. Около 2% poison-событий.
- **Консьюмеры** (×3, группа `events-processor`): ручной коммит после записи в PostgreSQL, дедупликация по `event_id`, poison → DLT после 3 попыток.
- **Sink**: PostgreSQL, таблица `processed_events` с PK `event_id`.
- **verify**: Python-скрипт для проверки пропусков `seq`, дублей и нарушений порядка.

**Модель события:** `event_id` (UUID), `user_id` (UUID), `type`, `seq` (с 1 без пропусков), `produced_at`, `payload`.

---

## 🚀 Запуск

```bash
docker compose up -d --build
docker compose logs -f consumer-0 consumer-1 consumer-2
GITHUB_LOGIN=Grozetckii python3 scripts/verify.py
```

---

## 🧪 Эксперименты

### 1. `kill -9` консьюмера

**Гипотеза:** ребаланс перераспределит партиции между оставшимися подами. Обработка продолжится с закоммиченных оффсетов. Возможны дубликаты (at-least-once), пропусков быть не должно.

**Результат `verify`:**
```
Sink rows: 5778
DLT events: 119
Duplicates dropped: 0
[OK] No seq gaps (considering DLT)
[OK] No order violations
```

**Вывод:** гипотеза подтвердилась. Ребаланс прошёл успешно, пропусков нет. Дубликатов не было, т.к. consumer-0 не успел обработать много событий до убийства.

![Ребаланс](screenshots/exp1-rebalance.png) ![Verify](screenshots/exp1-verify.png)

---

### 2. Остановка брокеров

**Гипотеза:** при остановке одного брокера — новый лидер из ISR, продюсеры работают. При остановке второго — `NOT_ENOUGH_REPLICAS` (min.insync=2 не выполняется), отправка приостанавливается. После возврата — восстановление.

**Результат `verify`:**
```
Sink rows: 23791
DLT events: 474
[OK] No seq gaps (considering DLT)
[OK] No order violations
```

**Вывод:** гипотеза подтвердилась. При остановке kafka1 в логах `NOT_LEADER_OR_FOLLOWER` (Kafka выбрала нового лидера). При остановке kafka2 — `NOT_ENOUGH_REPLICAS`, продюсеры перестали отправлять, но **не потеряли данные** (буфер). После возврата брокеров ISR восстановился, отправка продолжилась. Пропусков нет.

![NOT_LEADER](screenshots/exp2-not-leader.png) ![NOT_ENOUGH_REPLICAS](screenshots/exp2-not-enough-replicas.png)

---

### 3. `KEY_MODE=none`

**Гипотеза:** при `user_id` события одного пользователя идут в одну партицию → порядок сохраняется. При `none` sticky partitioner распределяет по разным партициям → возможны нарушения порядка.

**Результат `verify` при `none`:**
```
Sink rows: 2752
DLT events: 56
[FAIL] Users with seq gaps: 4
Duplicates dropped: 0
[OK] No order violations
```

**Объяснение расхождения:** нарушения порядка не проявились, потому что sticky partitioner отправляет батчи в одну партицию, а консьюмеры обрабатывают быстро (`PROCESSING_DELAY_MS=100`). Чтобы увидеть нарушения, нужно увеличить нагрузку (`EVENTS_PER_SECOND=50–100`), замедлить обработку (`PROCESSING_DELAY_MS=500–1000`) и уменьшить `linger.ms` до 0. **Главное:** при `KEY_MODE=user_id` порядок гарантирован, при `none` — гарантий нет.

![Verify user_id](screenshots/exp3-userid.png) ![Verify none](screenshots/exp3-none.png)

---

## 📌 Реализация требований

- **Ручной коммит:** `enable-auto-commit=false`, `ack-mode=record`. Коммит после успешной записи в sink.
- **Идемпотентность:** `INSERT ... ON CONFLICT DO NOTHING` по `event_id`. Счётчик дублей — `AtomicLong`, отдаётся через `/metrics/duplicates`.
- **DLT:** `DefaultErrorHandler` + `FixedBackOff(1000L, 2L)` (3 попытки) + `DeadLetterPublishingRecoverer` с `DelegatingByTypeSerializer`. Заголовки: `kafka_dlt-original-topic`, `-partition`, `-offset`, `-exception-message`.
- **`auto.offset.reset=earliest`:** чтобы при первом запуске прочитать все накопленные события.
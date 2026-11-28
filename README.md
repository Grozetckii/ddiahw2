# HW2: Kafka (Время на скриншотах UTC+10)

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
python3 scripts/verify.py
```

---

## 🧪 Эксперименты

### 1. `kill -9` консьюмера

**Гипотеза:** ребаланс перераспределит партиции между оставшимися подами. Обработка продолжится с закоммиченных оффсетов. Возможны дубликаты (at-least-once), пропусков быть не должно.

**Результат `verify`:**
<img width="3172" height="812" alt="image" src="https://github.com/user-attachments/assets/079efce9-8e8d-4727-98b1-21cf971983bf" />
<img width="3774" height="1108" alt="image" src="https://github.com/user-attachments/assets/a5af9fbd-621e-4626-8485-2c4fb8e7e781" />


**Вывод:** гипотеза подтвердилась. Ребаланс прошёл успешно, пропусков нет. Дубликатов не было, т.к. consumer-0 не успел обработать много событий до убийства.

---

### 2. Остановка брокеров

**Гипотеза:** при остановке одного брокера — новый лидер из ISR, продюсеры работают. При остановке второго — `NOT_ENOUGH_REPLICAS` (min.insync=2 не выполняется), отправка приостанавливается. После возврата — восстановление.

**Результат `verify`:**
<img width="3212" height="854" alt="image" src="https://github.com/user-attachments/assets/17e0e4de-0d4d-4c82-9cfe-d576c8a8ac8e" />
<img width="3758" height="894" alt="image" src="https://github.com/user-attachments/assets/acc41d61-ff51-462d-94b7-4d25f27c0c18" />


**Вывод:** гипотеза подтвердилась. При остановке kafka1 в логах `NOT_LEADER_OR_FOLLOWER` (Kafka выбрала нового лидера). При остановке kafka2 — `NOT_ENOUGH_REPLICAS`, продюсеры перестали отправлять, но **не потеряли данные** (буфер). После возврата брокеров ISR восстановился, отправка продолжилась. Пропусков нет.

---

### 3. `KEY_MODE=none`

**Гипотеза:** при `user_id` события одного пользователя идут в одну партицию → порядок сохраняется. При `none` sticky partitioner распределяет по разным партициям → возможны нарушения порядка.

**Результат `verify` при `none`:**
<img width="3142" height="1022" alt="image" src="https://github.com/user-attachments/assets/e3bab8c3-9d99-4b8a-b1eb-1c8b3ff94d3b" />


**Вывод:** 
Гипотеза подтвердилась: при `KEY_MODE=user_id` порядок событий для каждого пользователя гарантирован (все события попадают в одну партицию), и `verify` показывает `Order violations: 0`. При `KEY_MODE=none` sticky partitioner распределяет события одного пользователя по разным партициям, которые обрабатываются разными консьюмерами параллельно. Это приводит к нарушениям порядка: `verify` фиксирует `Order violations: 147`. 

---

## 📌 Реализация требований

- **Ручной коммит:** `enable-auto-commit=false`, `ack-mode=record`. Коммит после успешной записи в sink.
- **Идемпотентность:** `INSERT ... ON CONFLICT DO NOTHING` по `event_id`. Счётчик дублей — `AtomicLong`, отдаётся через `/metrics/duplicates`.
- **DLT:** `DefaultErrorHandler` + `FixedBackOff(1000L, 2L)` (3 попытки) + `DeadLetterPublishingRecoverer` с `DelegatingByTypeSerializer`. Заголовки: `kafka_dlt-original-topic`, `-partition`, `-offset`, `-exception-message`.
- **`auto.offset.reset=earliest`:** чтобы при первом запуске прочитать все накопленные события.

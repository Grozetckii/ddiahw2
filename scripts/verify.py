#!/usr/bin/env python3
"""
verify.py — проверка корректности обработки событий.
Печатает:
  1. Пропуски в seq для каждого user_id (с учётом events.dlt).
  2. Количество отброшенных дублей (из HTTP-эндпоинтов консьюмеров).
  3. Количество нарушений порядка (seq_i < seq_j, но processed_at_i > processed_at_j).
"""

import os
import sys
import json
import datetime
import requests
import psycopg2
from confluent_kafka import Consumer, KafkaError

# ===== Настройки =====
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "sink")
PG_USER = os.getenv("PG_USER", "sink")
PG_PASSWORD = os.getenv("PG_PASSWORD", "sink")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DLT_TOPIC = os.getenv("DLT_TOPIC", "events.dlt")

CONSUMER_PORTS = [8081, 8082, 8083]  # порты, проброшенные на хост
GITHUB_LOGIN = os.getenv("GITHUB_LOGIN", "your-github-login")

# ===== Утилиты =====

def read_sink():
    """Читает все записи из processed_events."""
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT user_id, seq, event_id, processed_at
        FROM processed_events
        ORDER BY processed_at
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


def read_dlt():
    """Читает все события из events.dlt (только user_id и seq)."""
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP,
        'group.id': f'verify-dlt-{datetime.datetime.now().timestamp()}',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
    })
    consumer.subscribe([DLT_TOPIC])

    events = []
    idle_polls = 0
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            idle_polls += 1
            if idle_polls >= 5:  # 5 секунд без сообщений — считаем, что всё прочитали
                break
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print(f"DLT error: {msg.error()}", file=sys.stderr)
            continue
        idle_polls = 0
        try:
            data = json.loads(msg.value().decode('utf-8'))
            events.append({
                'user_id': data.get('userId'),
                'seq': data.get('seq'),
                'event_id': data.get('eventId'),
            })
        except Exception as e:
            print(f"Failed to parse DLT message: {e}", file=sys.stderr)

    consumer.close()
    return events


def read_duplicates():
    """Суммирует счётчики дублей со всех консьюмеров."""
    total = 0
    details = {}
    for port in CONSUMER_PORTS:
        try:
            r = requests.get(f"http://localhost:{port}/metrics/duplicates", timeout=3)
            r.raise_for_status()
            data = r.json()
            details[port] = data.get('duplicates', 0)
            total += data.get('duplicates', 0)
        except Exception as e:
            details[port] = f"error: {e}"
    return total, details


def check_seq_gaps(sink_rows, dlt_events):
    """
    Для каждого user_id проверяет, что seq идёт без пропусков.
    Событие считается «учтённым», если оно есть в sink или в DLT.
    """
    from collections import defaultdict

    sink_seqs = defaultdict(set)
    sink_event_ids = defaultdict(set)
    for user_id, seq, event_id, _ in sink_rows:
        sink_seqs[user_id].add(seq)
        sink_event_ids[user_id].add(event_id)

    dlt_seqs = defaultdict(set)
    dlt_event_ids = defaultdict(set)
    for ev in dlt_events:
        if ev['user_id'] is None or ev['seq'] is None:
            continue
        dlt_seqs[ev['user_id']].add(ev['seq'])
        dlt_event_ids[ev['user_id']].add(ev['event_id'])

    all_users = set(sink_seqs.keys()) | set(dlt_seqs.keys())
    gaps = {}
    for user in all_users:
        all_seqs = sink_seqs[user] | dlt_seqs[user]
        if not all_seqs:
            continue
        max_seq = max(all_seqs)
        expected = set(range(1, max_seq + 1))
        missing = expected - all_seqs
        if missing:
            gaps[user] = sorted(missing)
    return gaps


def check_order_violations(sink_rows):
    """
    Считает нарушения порядка: для одного user_id событие с меньшим seq
    записано позже события с большим seq.
    """
    from collections import defaultdict

    by_user = defaultdict(list)
    for user_id, seq, event_id, processed_at in sink_rows:
        by_user[user_id].append((seq, processed_at, event_id))

    violations = 0
    examples = []
    for user_id, events in by_user.items():
        # Сортируем по времени записи
        events.sort(key=lambda x: x[1])
        # Считаем инверсии: для каждой пары (i, j), i < j, seq_i > seq_j
        seen = []
        for seq, ts, eid in events:
            # Сколько уже записанных событий имеют seq больше текущего
            inv = sum(1 for s, _, _ in seen if s > seq)
            if inv > 0:
                violations += inv
                if len(examples) < 5:
                    examples.append({
                        'user_id': user_id,
                        'current_seq': seq,
                        'current_event': eid,
                        'processed_at': str(ts),
                        'larger_seqs_before': [s for s, _, _ in seen if s > seq][:3],
                    })
            seen.append((seq, ts, eid))
    return violations, examples


def main():
    print(f"GitHub: {GITHUB_LOGIN}")
    print(f"Time: {datetime.datetime.now().isoformat()}")
    print("-" * 60)

    print("Reading sink...")
    sink_rows = read_sink()
    print(f"  Sink rows: {len(sink_rows)}")

    print("Reading events.dlt...")
    dlt_events = read_dlt()
    print(f"  DLT events: {len(dlt_events)}")

    print("Reading duplicate counters...")
    dup_total, dup_details = read_duplicates()
    print(f"  Duplicate counters per pod: {dup_details}")

    print("-" * 60)

    # 1. Пропуски в seq
    gaps = check_seq_gaps(sink_rows, dlt_events)
    if gaps:
        print(f"[FAIL] Users with seq gaps: {len(gaps)}")
        for user, missing in list(gaps.items())[:10]:
            print(f"  user={user}: missing seqs {missing[:10]}{'...' if len(missing) > 10 else ''}")
    else:
        print("[OK] No seq gaps (considering DLT)")

    # 2. Дубли
    print(f"[INFO] Duplicates dropped: {dup_total}")

    # 3. Нарушения порядка
    violations, examples = check_order_violations(sink_rows)
    if violations:
        print(f"[WARN] Order violations: {violations}")
        for ex in examples:
            print(f"  user={ex['user_id']} current_seq={ex['current_seq']} "
                  f"processed_at={ex['processed_at']} "
                  f"larger_seqs_before={ex['larger_seqs_before']}")
    else:
        print("[OK] No order violations")

    print("-" * 60)
    return 0 if not gaps else 1


if __name__ == "__main__":
    sys.exit(main())
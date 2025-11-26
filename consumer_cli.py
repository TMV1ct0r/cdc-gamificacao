import json
import signal
import sys
from datetime import datetime, timedelta
from kafka import KafkaConsumer

TOPICS = [
    "server1.public.entregas_de_trabalhos",
    "server1.public.frequencia",
]
BOOTSTRAP = "localhost:29092"
GROUP_ID = "t1-gamificacao-consumer"

EPOCH_DATE = datetime(1970, 1, 1)

def debezium_date_to_iso(days_since_epoch: int) -> str:
    try:
        return (EPOCH_DATE + timedelta(days=int(days_since_epoch))).date().isoformat()
    except Exception:
        return str(days_since_epoch)

def normalize_row(d):
    if not isinstance(d, dict):
        return d
    return {k: (debezium_date_to_iso(v) if k.lower() in {"data", "data_entrega"} and isinstance(v, int) else v)
            for k, v in d.items()}

def print_event(value: dict):
    payload = value.get("payload") or {}
    op = payload.get("op")
    src = payload.get("source") or {}
    table = f"{src.get('schema')}.{src.get('table')}" if src else "?"
    before = normalize_row(payload.get("before"))
    after  = normalize_row(payload.get("after"))

    print("=" * 80)
    print(f"Tópico: {table} | op={op}")
    if op == "c":
        print("INSERT:", json.dumps(after, indent=2, ensure_ascii=False))
    elif op == "u":
        print("UPDATE from:", json.dumps(before, indent=2, ensure_ascii=False))
        print("         to:", json.dumps(after, indent=2, ensure_ascii=False))
    elif op == "d":
        print("DELETE:", json.dumps(before, indent=2, ensure_ascii=False))
    elif op == "r":
        print("SNAPSHOT:", json.dumps(after, indent=2, ensure_ascii=False))

def main():
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=[BOOTSTRAP],
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
        key_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None
    )

    print("Consumidor iniciado. Aguardando mensagens (Ctrl+C para sair).")

    def handle_sigint(sig, frame):
        consumer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_sigint)

    for msg in consumer:
        if msg.value:
            print_event(msg.value)

if __name__ == "__main__":
    main()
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

def normalize_after_before(obj):

    if not isinstance(obj, dict):
        return obj
    out = {}
    for k, v in obj.items():
        if k.lower() in {"data", "data_entrega"} and isinstance(v, int):
            out[k] = debezium_date_to_iso(v)
        else:
            out[k] = v
    return out

def print_event(record):

    payload = record.get("payload") or {}
    op = payload.get("op")
    src = payload.get("source") or {}
    table = f"{src.get('schema')}.{src.get('table')}" if src else "desconhecida"

    before = normalize_after_before(payload.get("before"))
    after  = normalize_after_before(payload.get("after"))

    print("=" * 88)
    print(f"Tópico: {table} | op={op} | ts={payload.get('ts_ms')}")
    if op == "c":
        print("• INSERT (create)")
        print("  after:", json.dumps(after, ensure_ascii=False, indent=2))
    elif op == "u":
        print("• UPDATE")
        print("  before:", json.dumps(before, ensure_ascii=False, indent=2))
        print("  after :", json.dumps(after,  ensure_ascii=False, indent=2))
    elif op == "d":
        print("• DELETE")
        print("  before:", json.dumps(before, ensure_ascii=False, indent=2))
    elif op == "r":
        print("• READ (snapshot inicial)")
        print("  after:", json.dumps(after, ensure_ascii=False, indent=2))
    else:
        print("• Evento não reconhecido, payload bruto:")
        print(json.dumps(payload, ensure_ascii=False, indent=2))

def main():
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=[BOOTSTRAP],
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,   
        value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
        key_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,    
        )

    print(f"Conectado ao Kafka em {BOOTSTRAP}. Assinando tópicos: {', '.join(TOPICS)}")
    print("Aguardando mensagens... (Ctrl+C para sair)")

    def handle_sigint(sig, frame):
        print("\nEncerrando consumidor...")
        consumer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_sigint)

    for msg in consumer:
        try:
            value = msg.value
            key = msg.key
            if value is None:
                print("(Tombstone) key=", key)
                continue
            print_event(value)
        except Exception as e:
            print("Erro ao processar mensagem:", e, file=sys.stderr)

if __name__ == "__main__":
    main()

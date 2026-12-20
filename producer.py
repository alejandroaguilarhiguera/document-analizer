import os
import json
from pathlib import Path
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

DOCS_DIR = Path(__file__).resolve().parent / "docs"
TOPIC = os.environ["TOPIC"]
MAX_INLINE_BYTES = 900_000  # Margen bajo ~1 MB por defecto en Kafka

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "document-events-producer",
})

def delivery_report(err, msg):
    if err is not None:
        print(f"Error enviando {msg.key()}: {err}")
    else:
        clave = msg.key().decode("utf-8") if msg.key() else ""
        print(f"OK -> {clave} | {msg.topic()} [{msg.partition()}] @{msg.offset()}")

files = sorted(p for p in DOCS_DIR.rglob("*") if p.is_file())

for file in files:
    raw = file.read_bytes()
    if len(raw) > MAX_INLINE_BYTES:
        print(f"Omitido por tamaño ({len(raw)} bytes): {file.name}")
        continue

    rel_path = file.relative_to(DOCS_DIR).as_posix()
    payload = {
        "filename": file.name,
        "relative_path": rel_path,
        "extension": file.suffix.lower()
    }

    producer.produce(
        topic=TOPIC,
        key=rel_path.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_report,
    )
    producer.poll(0)

producer.flush()

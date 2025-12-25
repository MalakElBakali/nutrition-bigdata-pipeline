from kafka import KafkaConsumer
import json
import signal
import sys

TOPIC = "ngs-raw-reads"
BOOTSTRAP_SERVERS = "localhost:9092"
GROUP_ID = "validation-squad"

print(f"🕵️‍♂️ Écoute du topic Kafka : {TOPIC}")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="latest",
    enable_auto_commit=True,
    value_deserializer=lambda v: v.decode("utf-8"),
)

def graceful_shutdown(sig, frame):
    print("\n🛑 Arrêt du consumer Kafka...")
    consumer.close()
    sys.exit(0)

signal.signal(signal.SIGINT, graceful_shutdown)

print("✅ Consumer connecté. En attente de messages...\n")

for message in consumer:
    payload = message.value

    # Exemple : afficher uniquement un identifiant ou résumé
    first_line = payload.split("\n")[0]
    print(f"📥 Message reçu | partition={message.partition} offset={message.offset}")
    print(f"   ➜ {first_line}")

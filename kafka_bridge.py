import json
import os
import time
from simulator import FleetSimulator

# Configure via environment variables at the hackathon (e.g., Zeliot Condense / Confluent / Local Kafka)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TELEMETRY_TOPIC", "kinetix.vehicle.telemetry")


def run_kafka_producer():
    """Streams simulated fleet CAN/OBD-II packets directly into an Apache Kafka / Condense topic."""
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("⚠️ 'kafka-python' not installed. Run: pip install kafka-python")
        return

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    sim = FleetSimulator()
    step = 0
    print(f"📡 Streaming 5-vehicle fleet telemetry to Kafka topic '{KAFKA_TOPIC}' at {KAFKA_BOOTSTRAP}...")

    try:
        while True:
            for pkt in sim.generate_fleet_tick(step=step):
                producer.send(KAFKA_TOPIC, key=pkt["vehicle_id"].encode("utf-8"), value=pkt)
            producer.flush()
            step += 1
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n🛑 Kafka producer stopped.")


if __name__ == "__main__":
    run_kafka_producer()
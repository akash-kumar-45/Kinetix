import asyncio
import json
import os
import threading
from collections import defaultdict, deque
from datetime import datetime
import joblib
import pandas as pd
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from simulator import FleetSimulator

app = FastAPI(title="Kinetix Fleet Telemetry & Eco-Routing AI")

# Streaming configuration (Switch STREAM_SOURCE=kafka for Condense / Apache Kafka)
STREAM_SOURCE = os.getenv("STREAM_SOURCE", "simulator").lower()
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_IN_TOPIC = os.getenv("KAFKA_IN_TOPIC", "kinetix.vehicle.telemetry")
KAFKA_OUT_TOPIC = os.getenv("KAFKA_OUT_TOPIC", "kinetix.ai.insights")

bundle = joblib.load("kinetix_brain.joblib")
clf = bundle["classifier"]
eco_reg = bundle["eco_regressor"]
iso_forest = bundle["anomaly_detector"]
feature_cols = bundle["feature_cols"]
classes = bundle["classes"]

sim = FleetSimulator()
score_windows = defaultdict(lambda: deque(maxlen=15))
incident_log = deque(maxlen=12)
latest_kafka_packets = {}
step_counter = 0


class ModeRequest(BaseModel):
    vehicle_id: str
    mode: str


def analyze_vehicle_packet(pkt: dict) -> dict:
    vid = pkt["vehicle_id"]
    row = pd.DataFrame([{
        "speed_kmh": pkt["speed_kmh"],
        "rpm": pkt["rpm"],
        "throttle_pct": pkt["throttle_pct"],
        "brake_pct": pkt["brake_pct"],
        "abs_lateral_g": abs(pkt["lateral_g"]),
        "motor_temp_c": pkt["motor_temp_c"],
    }])

    # 1. Behavior Classification & Rolling Score
    probs = clf.predict_proba(row[feature_cols])[0]
    prob_map = dict(zip(classes, probs))
    behavior = clf.predict(row[feature_cols])[0]

    instant_score = (
        prob_map.get("eco", 0) * 100
        + prob_map.get("normal", 0) * 74
        + prob_map.get("aggressive", 0) * 18
    )
    score_windows[vid].append(instant_score)
    rolling_score = round(sum(score_windows[vid]) / len(score_windows[vid]), 1)

    # 2. Eco-Optimal Energy & EV Range Impact
    eco_kw = float(eco_reg.predict(row[["speed_kmh", "abs_lateral_g"]])[0])
    actual_kw = pkt["energy_draw_kw"]
    waste_kw = max(0.0, actual_kw - eco_kw)
    waste_pct = round((waste_kw / max(eco_kw, 1.0)) * 100, 1)

    remaining_kwh = (pkt["battery_soc_pct"] / 100.0) * 60.0
    ideal_range_km = round(remaining_kwh * 6.5, 1)
    efficiency_factor = max(0.55, 1.0 - (waste_pct / 220.0))
    projected_range_km = round(ideal_range_km * efficiency_factor, 1)
    range_lost_km = round(max(0.0, ideal_range_km - projected_range_km), 1)

    # 3. Unsupervised Anomaly Detection (IsolationForest)
    is_anomaly = int(iso_forest.predict(row[feature_cols])[0]) == -1
    anomaly_reason = None
    if is_anomaly:
        if pkt["motor_temp_c"] > 85:
            anomaly_reason = f"Thermal Stress ({pkt['motor_temp_c']}°C)"
        elif pkt["brake_pct"] > 70:
            anomaly_reason = f"Emergency Braking ({pkt['brake_pct']}%)"
        elif abs(pkt["lateral_g"]) > 0.55:
            anomaly_reason = f"Severe Cornering ({pkt['lateral_g']}g)"
        else:
            anomaly_reason = "Erratic Throttle/RPM Surge"

        timestamp_str = datetime.now().strftime("%H:%M:%S")
        if not incident_log or incident_log[0]["vehicle_id"] != vid or incident_log[0]["reason"] != anomaly_reason:
            incident_log.appendleft({
                "time": timestamp_str,
                "vehicle_id": vid,
                "driver": pkt["driver_name"],
                "reason": anomaly_reason,
                "speed": pkt["speed_kmh"],
            })

    if anomaly_reason:
        advice = f"ALERT: {anomaly_reason} — reduce throttle immediately"
    elif behavior == "aggressive":
        advice = f"High energy burn (+{waste_pct}%) — ease off throttle to recover {range_lost_km} km range"
    elif behavior == "normal":
        advice = "Moderate efficiency — smoother coasting saves ~12% battery"
    else:
        advice = "Optimal Eco-Cruise — regenerative braking & aero drag balanced"

    return {
        **pkt,
        "ai": {
            "behavior": behavior,
            "confidence": round(max(probs) * 100, 1),
            "rolling_score": rolling_score,
            "eco_baseline_kw": round(eco_kw, 2),
            "waste_kw": round(waste_kw, 2),
            "waste_pct": waste_pct,
            "ideal_range_km": ideal_range_km,
            "projected_range_km": projected_range_km,
            "range_lost_km": range_lost_km,
            "is_anomaly": is_anomaly,
            "anomaly_reason": anomaly_reason,
            "advice": advice,
        },
    }


def start_kafka_worker():
    """Background consumer/producer loop for Condense / Apache Kafka integration."""
    from kafka import KafkaConsumer, KafkaProducer

    consumer = KafkaConsumer(
        KAFKA_IN_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"🔗 Connected to Kafka/Condense at {KAFKA_BOOTSTRAP} | Consuming '{KAFKA_IN_TOPIC}' -> Publishing '{KAFKA_OUT_TOPIC}'")
    for msg in consumer:
        enriched = analyze_vehicle_packet(msg.value)
        latest_kafka_packets[enriched["vehicle_id"]] = enriched
        producer.send(KAFKA_OUT_TOPIC, key=enriched["vehicle_id"].encode("utf-8"), value=enriched)


@app.on_event("startup")
async def startup_event():
    if STREAM_SOURCE == "kafka":
        t = threading.Thread(target=start_kafka_worker, daemon=True)
        t.start()


@app.post("/set-mode")
async def set_mode(req: ModeRequest):
    sim.set_vehicle_mode(req.vehicle_id, req.mode)
    return {"status": "ok", "vehicle_id": req.vehicle_id, "mode": req.mode}


@app.get("/")
async def get_dashboard():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.websocket("/ws/fleet")
async def fleet_stream(websocket: WebSocket):
    global step_counter
    await websocket.accept()
    try:
        while True:
            if STREAM_SOURCE == "kafka" and latest_kafka_packets:
                enriched_fleet = list(latest_kafka_packets.values())
            else:
                raw_fleet = sim.generate_fleet_tick(step=step_counter)
                enriched_fleet = [analyze_vehicle_packet(pkt) for pkt in raw_fleet]

            avg_score = round(sum(v["ai"]["rolling_score"] for v in enriched_fleet) / len(enriched_fleet), 1)
            total_waste_kw = round(sum(v["ai"]["waste_kw"] for v in enriched_fleet), 1)
            active_anomalies = sum(1 for v in enriched_fleet if v["ai"]["is_anomaly"])

            payload = {
                "step": step_counter,
                "source": STREAM_SOURCE,
                "fleet_summary": {
                    "active_vehicles": len(enriched_fleet),
                    "avg_fleet_score": avg_score,
                    "total_waste_kw": total_waste_kw,
                    "active_anomalies": active_anomalies,
                },
                "vehicles": enriched_fleet,
                "incidents": list(incident_log),
            }
            step_counter += 1
            await websocket.send_text(json.dumps(payload))
            await asyncio.sleep(1.0)
    except WebSocketDisconnect:
        pass
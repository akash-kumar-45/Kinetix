# Kinetix — Real-Time Connected Fleet Intelligence & Eco-Routing AI

**Kinetix** is a low-latency streaming telemetry and machine learning platform designed for connected EV and commercial vehicle fleets. Built for real-time stream processing (Apache Kafka / Zeliot Condense), Kinetix ingests high-frequency CAN/OBD-II vehicle packets, scores driver behavior over sliding windows, quantifies EV range loss caused by aggressive driving, and detects mechanical/thermal anomalies in sub-15ms.

---

## System Architecture

```text
+-----------------------+      +-----------------------------------+      +-----------------------------+
|  Connected EV Fleet   |      |   Streaming Ingestion Backbone    |      |   Kinetix Real-Time AI      |
|  (CAN / OBD-II 1Hz)   | ---> |  Apache Kafka / Zeliot Condense   | ---> |  - RandomForest Classifier  |
|  Speed, RPM, Throttle |      |  Topic: kinetix.vehicle.telemetry |      |  - Eco-Energy Regressor     |
|  Brake, Lat-G, Temp   |      +-----------------------------------+      |  - IsolationForest Anomaly  |
+-----------------------+                                                 +--------------+--------------+
                                                                                         |
                                                                                         v
+-----------------------+      +-----------------------------------+      +-----------------------------+
| Live Command Center   | <--- |   FastAPI + WebSocket Engine      | <--- |  Enriched Telemetry Stream  |
| Dark-Mode Leaflet Map |      |   15s Sliding-Window Aggregator   |      |  Topic: kinetix.ai.insights |
| Range & Incident Feed |      +-----------------------------------+      +-----------------------------+
```

---

## Key Features

- **Multi-Model Real-Time Inference:**
  - **Driver Behavior Classifier (`RandomForestClassifier` — 99.6% accuracy):** Classifies driving styles (`Eco`, `Normal`, `Aggressive`) and computes a smoothed 15-second sliding-window Driver Score (`0–100`).
  - **Eco-Optimal Energy & EV Range Predictor (`RandomForestRegressor` — 0.91 R²):** Models ideal aerodynamic and drivetrain power draw to calculate real-time excess energy waste (`kW`) and projected EV range penalty (`km`).
  - **Unsupervised Anomaly Detection (`IsolationForest`):** Flags thermal motor stress, emergency braking events, and severe lateral G-force spikes into a live incident feed.
- **Dual Streaming Modes:** Runs out-of-the-box with an integrated 5-vehicle physics simulator or connects directly to **Apache Kafka / Zeliot Condense** topics via environment variables.
- **Interactive Geospatial Fleet Dashboard:** Live dark-mode OpenStreetMap tracking, real-time Chart.js power comparison curves, and interactive per-vehicle driving mode overrides.

---

## Project Structure

- `simulator.py` — Multi-vehicle CAN/OBD-II physics & telemetry generator (`KTX-101` to `KTX-105`).
- `train_model.py` — Generates training telemetry and builds the `kinetix_brain.joblib` 3-model ML bundle.
- `kafka_bridge.py` — Apache Kafka / Zeliot Condense producer for streaming raw vehicle packets.
- `server.py` — FastAPI + WebSocket real-time inference engine supporting both standalone and Kafka modes.
- `index.html` — Live Fleet Command Center UI with Leaflet map, Chart.js analytics, and incident logs.

---

## Quickstart (Windows PowerShell)

1. **Create & activate virtual environment:**
   ```powershell
   python -m venv venv
   .\venv\Scripts\Activate.ps1
   ```

2. **Install dependencies:**
   ```powershell
   pip install numpy pandas scikit-learn joblib fastapi uvicorn websockets kafka-python-ng
   ```

3. **Train the multi-model AI bundle:**
   ```powershell
   python train_model.py
   ```

4. **Launch the Kinetix server & live dashboard:**
   ```powershell
   uvicorn server:app --reload
   ```
   Open `[http://127.0.0.1:8000](http://127.0.0.1:8000)` in your browser.

---

## Connecting to Apache Kafka / Zeliot Condense

To run Kinetix over a live Kafka or Condense cluster instead of the built-in simulator loop:

**Terminal 1 (Start Kafka Telemetry Producer):**
```powershell
$env:KAFKA_BOOTSTRAP_SERVERS="your-broker-url:9092"
python kafka_bridge.py
```

**Terminal 2 (Run Kinetix Server in Kafka Consumer/Producer Mode):**
```powershell
$env:STREAM_SOURCE="kafka"
$env:KAFKA_BOOTSTRAP_SERVERS="your-broker-url:9092"
uvicorn server:app --reload
```
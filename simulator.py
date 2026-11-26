import math
import random
from datetime import datetime, timezone

# 5 realistic fleet vehicles around Lucknow
FLEET_INIT = [
    {"id": "KTX-101", "driver": "Aarav S.", "lat": 26.8467, "lon": 80.9462, "heading": 0.4, "soc": 88.0, "mode": "eco"},
    {"id": "KTX-102", "driver": "Riya M.", "lat": 26.8520, "lon": 80.9390, "heading": 1.8, "soc": 74.5, "mode": "normal"},
    {"id": "KTX-103", "driver": "Kabir V.", "lat": 26.8410, "lon": 80.9550, "heading": 3.1, "soc": 62.0, "mode": "aggressive"},
    {"id": "KTX-104", "driver": "Neha K.", "lat": 26.8580, "lon": 80.9510, "heading": 4.5, "soc": 91.2, "mode": "eco"},
    {"id": "KTX-105", "driver": "Dev P.", "lat": 26.8390, "lon": 80.9410, "heading": 5.6, "soc": 53.8, "mode": "normal"},
]


class FleetSimulator:
    def __init__(self):
        self.vehicles = {v["id"]: dict(v) for v in FLEET_INIT}

    def set_vehicle_mode(self, vehicle_id: str, mode: str):
        if vehicle_id in self.vehicles and mode in ["eco", "normal", "aggressive"]:
            self.vehicles[vehicle_id]["mode"] = mode

    def generate_packet(self, vehicle_id: str, step: int = 0) -> dict:
        v = self.vehicles[vehicle_id]
        mode = v["mode"]

        if mode == "eco":
            speed = random.uniform(35, 65)
            rpm = speed * 32 + random.uniform(-100, 100)
            throttle = random.uniform(15, 32)
            brake = 0.0 if random.random() > 0.08 else random.uniform(5, 15)
            lateral_g = random.uniform(-0.12, 0.12)
            motor_temp = random.uniform(52, 62)
        elif mode == "aggressive":
            speed = random.uniform(75, 130)
            rpm = speed * 48 + random.uniform(200, 600)
            throttle = random.uniform(68, 99)
            brake = random.uniform(55, 96) if random.random() > 0.45 else 0.0
            lateral_g = random.uniform(-0.72, 0.72)
            motor_temp = random.uniform(78, 96)
        else:  # normal
            speed = random.uniform(30, 75)
            rpm = speed * 38 + random.uniform(-150, 200)
            throttle = random.uniform(28, 52)
            brake = random.uniform(10, 35) if random.random() > 0.65 else 0.0
            lateral_g = random.uniform(-0.28, 0.28)
            motor_temp = random.uniform(60, 72)

        # Smooth curved movement on the city map
        v["heading"] += random.uniform(-0.08, 0.08) + (lateral_g * 0.05)
        dist_deg = (speed / 3600.0) * 0.009
        v["lat"] += dist_deg * math.cos(v["heading"])
        v["lon"] += dist_deg * math.sin(v["heading"])

        # Realistic aerodynamic + drivetrain power draw (kW)
        aero_drag = 0.0018 * (speed ** 2)
        drivetrain_load = (speed * 0.11) + (throttle * 0.14) + (abs(lateral_g) * 6.5)
        regen_recovery = (brake * 0.06) if mode == "eco" else (brake * 0.01)
        energy_draw_kw = round(max(1.5, aero_drag + drivetrain_load - regen_recovery), 2)

        # Drain battery SoC realistically (assuming 60 kWh EV pack, accelerated slightly for live demo)
        v["soc"] = max(5.0, round(v["soc"] - (energy_draw_kw / 3600.0) * 2.5, 3))

        return {
            "vehicle_id": v["id"],
            "driver_name": v["driver"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "mode_label": mode,
            "speed_kmh": round(speed, 1),
            "rpm": round(rpm, 0),
            "throttle_pct": round(throttle, 1),
            "brake_pct": round(brake, 1),
            "lateral_g": round(lateral_g, 3),
            "motor_temp_c": round(motor_temp, 1),
            "energy_draw_kw": energy_draw_kw,
            "battery_soc_pct": v["soc"],
            "gps": {"lat": round(v["lat"], 6), "lon": round(v["lon"], 6)},
        }

    def generate_fleet_tick(self, step: int = 0) -> list:
        return [self.generate_packet(vid, step) for vid in self.vehicles]
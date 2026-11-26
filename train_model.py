import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest, RandomForestClassifier, RandomForestRegressor
from sklearn.metrics import accuracy_score, r2_score
from sklearn.model_selection import train_test_split

from simulator import FleetSimulator

print("🧠 Generating 9,000 multi-vehicle telemetry samples...")

sim = FleetSimulator()
records = []
modes = ["eco", "normal", "aggressive"]

for i in range(9000):
    mode = modes[i % 3]
    sim.set_vehicle_mode("KTX-101", mode)
    pkt = sim.generate_packet("KTX-101", step=i)
    records.append({
        "speed_kmh": pkt["speed_kmh"],
        "rpm": pkt["rpm"],
        "throttle_pct": pkt["throttle_pct"],
        "brake_pct": pkt["brake_pct"],
        "abs_lateral_g": abs(pkt["lateral_g"]),
        "motor_temp_c": pkt["motor_temp_c"],
        "energy_draw_kw": pkt["energy_draw_kw"],
        "mode_label": mode,
    })

df = pd.DataFrame(records)
feature_cols = ["speed_kmh", "rpm", "throttle_pct", "brake_pct", "abs_lateral_g", "motor_temp_c"]

# 1. Behavior Classifier
X_train, X_test, y_train, y_test = train_test_split(df[feature_cols], df["mode_label"], test_size=0.2, random_state=42)
clf = RandomForestClassifier(n_estimators=120, random_state=42)
clf.fit(X_train, y_train)
print(f"✅ Behavior Classifier Accuracy: {accuracy_score(y_test, clf.predict(X_test)) * 100:.2f}%")

# 2. Eco-Optimal Energy Regressor (trained on eco driving across speeds)
eco_df = df[df["mode_label"] == "eco"]
X_e_tr, X_e_te, y_e_tr, y_e_te = train_test_split(
    eco_df[["speed_kmh", "abs_lateral_g"]], eco_df["energy_draw_kw"], test_size=0.2, random_state=42
)
reg = RandomForestRegressor(n_estimators=120, random_state=42)
reg.fit(X_e_tr, y_e_tr)
print(f"✅ Eco-Energy Predictor R2 Score: {r2_score(y_e_te, reg.predict(X_e_te)):.4f}")

# 3. Unsupervised Anomaly Detector (trained on normal + eco driving)
safe_df = df[df["mode_label"].isin(["eco", "normal"])][feature_cols]
iso = IsolationForest(contamination=0.05, random_state=42)
iso.fit(safe_df)
print("✅ IsolationForest Anomaly Detector trained!")

joblib.dump({
    "classifier": clf,
    "eco_regressor": reg,
    "anomaly_detector": iso,
    "feature_cols": feature_cols,
    "classes": list(clf.classes_),
}, "kinetix_brain.joblib")

print("💾 Upgraded AI Brain saved to 'kinetix_brain.joblib'!")
"""
Brick-Con Challenge - UC1: Agentic Field Asset Management
Génération des datasets synthétiques pour 100 éoliennes
"""

import json
import random
import csv
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()
random.seed(42)

# ─── CONFIG ───────────────────────────────────────────────────────────────────
N_TURBINES = 100
CRITICAL_IDS = [f"WTG-{str(i).zfill(3)}" for i in random.sample(range(1, 101), 5)]
SITES = ["Dunkerque-Nord", "Saint-Nazaire", "Fécamp", "Dieppe", "Belle-Île"]
MODELS = {
    "Vestas V150-4.5":    4.5,
    "Siemens SG 5.0-145": 5.0,
    "GE Haliade-X 12MW":  12.0,
    "Nordex N163/5.X":    5.7,
}
FAILURE_TYPES = {
    "HIGH_VIBRATION": {"vibration_hz": (82, 95), "temperature_c": (70, 85)},
    "OVERHEATING":    {"vibration_hz": (30, 50), "temperature_c": (91, 105)},
    "BEARING_WEAR":   {"vibration_hz": (75, 88), "temperature_c": (80, 92)},
}
NORMAL = {"vibration_hz": (10, 70), "temperature_c": (40, 75)}

# ─── 1. ASSET REGISTRY ────────────────────────────────────────────────────────
print("Generating asset_registry.csv...")
asset_registry = []
for i in range(1, N_TURBINES + 1):
    asset_id = f"WTG-{str(i).zfill(3)}"
    model = random.choice(list(MODELS.keys()))
    site = random.choice(SITES)
    asset_registry.append({
        "asset_id": asset_id,
        "serial_number": f"SN-{fake.bothify('??####??').upper()}",
        "model": model,
        "site": site,
        "latitude": round(random.uniform(46.5, 51.5), 6),
        "longitude": round(random.uniform(-5.0, 3.5), 6),
        "installation_date": fake.date_between(start_date="-10y", end_date="-1y").isoformat(),
        "rated_power_mw": MODELS[model],
        "hub_height_m": random.choice([90, 100, 110, 120]),
        "status": "CRITICAL" if asset_id in CRITICAL_IDS else random.choice(["OPERATIONAL", "OPERATIONAL", "OPERATIONAL", "MAINTENANCE"]),
        "manual_ref": f"MANUAL-{model.split()[0].upper()}-v{random.randint(1,3)}.pdf",
    })

with open("/Users/marc.bonnet/Desktop/260305_MBO-Brick-Con-Challenge/data/asset_registry.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=asset_registry[0].keys())
    w.writeheader()
    w.writerows(asset_registry)

print(f"  -> {len(asset_registry)} assets generated. Critical: {CRITICAL_IDS}")

# ─── 2. SENSOR TELEMETRY (streaming simulation - dernières 24h) ───────────────
print("Generating sensor_telemetry.json...")
telemetry = []
now = datetime.utcnow()

for asset in asset_registry:
    asset_id = asset["asset_id"]
    is_critical = asset_id in CRITICAL_IDS
    n_readings = 24 * 6  # une lecture toutes les 10 minutes sur 24h

    if is_critical:
        failure_type = random.choice(list(FAILURE_TYPES.keys()))
        ranges = FAILURE_TYPES[failure_type]
    else:
        ranges = NORMAL
        failure_type = None

    for j in range(n_readings):
        ts = now - timedelta(minutes=10 * (n_readings - j))

        # Progressive degradation for critical assets
        if is_critical and j > n_readings * 0.7:
            vib = round(random.uniform(*ranges["vibration_hz"]), 2)
            temp = round(random.uniform(*ranges["temperature_c"]), 2)
        else:
            vib = round(random.uniform(10, 70), 2)
            temp = round(random.uniform(40, 75), 2)

        rpm = round(random.uniform(8, 16), 2)
        power_kw = round(rpm * random.uniform(250, 320), 1)
        wind_speed = round(random.uniform(4, 18), 2)

        telemetry.append({
            "timestamp": ts.isoformat() + "Z",
            "asset_id": asset_id,
            "site": asset["site"],
            "vibration_hz": vib,
            "temperature_c": temp,
            "rotor_speed_rpm": rpm,
            "power_output_kw": power_kw,
            "wind_speed_ms": wind_speed,
            "oil_pressure_bar": round(random.uniform(3.5, 6.5), 2),
            "is_anomaly": vib > 80 or temp > 90,
            "failure_type": failure_type if (vib > 80 or temp > 90) else None,
        })

with open("/Users/marc.bonnet/Desktop/260305_MBO-Brick-Con-Challenge/data/sensor_telemetry.json", "w") as f:
    json.dump(telemetry, f, indent=2)

print(f"  -> {len(telemetry)} telemetry records generated.")

# ─── 3. MAINTENANCE HISTORY ───────────────────────────────────────────────────
print("Generating maintenance_history.csv...")
INTERVENTION_TYPES = [
    "Blade inspection", "Gearbox oil change", "Bearing replacement",
    "Control system reset", "Tower inspection", "Generator servicing",
    "Brake pad replacement", "Vibration sensor calibration",
]
PARTS_CATALOG = {
    "Gearbox oil change":          "OIL-GEAR-20L, FILTER-G45",
    "Bearing replacement":         "BRG-6320-C3, BRG-6322-C3, GREASE-HT",
    "Blade inspection":            "INSPECTION-KIT-BL, REPAIR-EPOXY-2KG",
    "Control system reset":        "FIRMWARE-v4.2, DIAGNOSTIC-CABLE",
    "Tower inspection":            "SAFETY-HARNESS, ROPE-ACCESS-KIT",
    "Generator servicing":         "BRUSH-SET-GEN, SEAL-KIT-G10",
    "Brake pad replacement":       "BRAKE-PAD-SET-WT, CALIPER-TOOL",
    "Vibration sensor calibration":"SENSOR-VIBE-ACC, CALIB-TOOL-V3",
}

maintenance = []
for asset in asset_registry:
    n_events = random.randint(3, 12)
    for _ in range(n_events):
        intervention = random.choice(INTERVENTION_TYPES)
        date = fake.date_between(start_date="-3y", end_date="today")
        maintenance.append({
            "work_order_id": f"WO-{fake.bothify('######')}",
            "asset_id": asset["asset_id"],
            "site": asset["site"],
            "intervention_type": intervention,
            "date": date.isoformat(),
            "technician": fake.name(),
            "duration_hours": round(random.uniform(1.5, 8.0), 1),
            "parts_used": PARTS_CATALOG.get(intervention, "N/A"),
            "outcome": random.choice(["Resolved", "Resolved", "Resolved", "Partial fix - monitor"]),
            "next_service_date": (date + timedelta(days=random.randint(90, 365))).isoformat(),
            "notes": fake.sentence(nb_words=10),
        })

with open("/Users/marc.bonnet/Desktop/260305_MBO-Brick-Con-Challenge/data/maintenance_history.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=maintenance[0].keys())
    w.writeheader()
    w.writerows(maintenance)

print(f"  -> {len(maintenance)} maintenance records generated.")

# ─── 4. SAFETY CHECKLIST ─────────────────────────────────────────────────────
print("Generating safety_checklists.json...")
checklists = {
    "HIGH_VIBRATION": {
        "failure_type": "HIGH_VIBRATION",
        "checklist": [
            "Isolate turbine from grid before ascending",
            "Verify rotor is fully stopped (< 0.5 RPM)",
            "Lock rotor hub with mechanical lock pin",
            "Check vibration sensor connections before disassembly",
            "Inspect main bearing for scoring or pitting",
            "Measure bearing clearance with feeler gauge",
            "Torque all bolts to specification after reassembly",
            "Run 15-minute test cycle, monitor vibration < 70Hz",
        ],
        "required_ppe": ["Full body harness", "Hard hat", "Safety glasses", "Anti-vibration gloves"],
        "required_parts": ["BRG-6320-C3", "BRG-6322-C3", "GREASE-HT", "TORQUE-WRENCH-500NM"],
    },
    "OVERHEATING": {
        "failure_type": "OVERHEATING",
        "checklist": [
            "Allow 30-min cooldown before entering nacelle",
            "Check cooling system fluid level",
            "Inspect heat exchanger for blockage",
            "Test thermal fuse continuity",
            "Verify cooling fan operation (all blades intact)",
            "Flush and replace coolant if discolored",
            "Monitor temperature for 1 hour post-repair",
        ],
        "required_ppe": ["Heat-resistant gloves", "Face shield", "Cooling vest"],
        "required_parts": ["COOLANT-WT-20L", "HEAT-EXCHANGER-KIT", "THERMAL-FUSE-SET"],
    },
    "BEARING_WEAR": {
        "failure_type": "BEARING_WEAR",
        "checklist": [
            "Perform acoustic emission test to confirm bearing wear",
            "Document wear pattern before removal",
            "Use hydraulic press for bearing extraction (never hammer)",
            "Clean bearing housing with solvent before installation",
            "Apply correct grease quantity (see manual Appendix C)",
            "Install new bearing with correct orientation",
            "Verify axial play is within spec (0.05–0.15mm)",
        ],
        "required_ppe": ["Safety glasses", "Anti-vibration gloves", "Steel-toed boots"],
        "required_parts": ["BRG-6320-C3", "GREASE-HT", "HYDRAULIC-PRESS-TON"],
    },
}

with open("/Users/marc.bonnet/Desktop/260305_MBO-Brick-Con-Challenge/data/safety_checklists.json", "w") as f:
    json.dump(checklists, f, indent=2)

print("  -> Safety checklists generated for 3 failure types.")
print("\nAll datasets generated successfully!")
print(f"\nCritical turbines (vibration > 80Hz): {CRITICAL_IDS}")

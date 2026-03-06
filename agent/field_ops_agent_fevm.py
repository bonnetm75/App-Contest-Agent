"""
Brick-Con Challenge UC1 - Agentic Field Asset Management
Technical Assistant Agent using Databricks Agent Bricks / MLflow

This agent:
1. Receives a critical alert from gold_critical_alerts
2. Retrieves the correct repair procedure from the technical manuals
3. Builds a Smart Work Order (parts + instructions + safety checklist)
4. Writes the work order to field_work_orders Delta table

Run this notebook on a cluster with Databricks Runtime 15.4+ (ML).
"""

# ── Imports ───────────────────────────────────────────────────────────────────
import json
import uuid
from datetime import datetime, timedelta
import mlflow
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

# ── Config ────────────────────────────────────────────────────────────────────
CATALOG = "brickcon_field_ops_catalog"
SCHEMA  = "field_operations"
MODEL_ENDPOINT = "databricks-claude-3-7-sonnet"  # or "databricks-meta-llama-3-3-70b-instruct"

w = WorkspaceClient()

# ── Safety Checklists (loaded from volume JSON) ───────────────────────────────
import json

with open("/Volumes/brickcon_field_ops_catalog/field_operations/raw_data/safety/safety_checklists.json") as f:
    SAFETY_CHECKLISTS = json.load(f)

# ── Manual Procedures (simplified lookup - in production: vector search) ──────
PROCEDURE_LOOKUP = {
    ("Vestas V150-4.5",    "HIGH_VIBRATION"): {
        "procedure_id": "P-VIB-001",
        "title": "Main Bearing Replacement",
        "steps": [
            "Lock Out / Tag Out (LOTO) - isolate from grid",
            "Verify rotor at full stop. Apply rotor lock pin RL-V150-003",
            "Drain main bearing grease reservoir (4.5 kg capacity)",
            "Remove nacelle cover panels (12x M20 bolts, torque: 340 Nm)",
            "Extract bearing with hydraulic puller P/N HYD-PULL-150T",
            "Inspect bearing seat. If scoring > 0.3mm depth, replace shaft",
            "Install BRG-6320-C3. Apply GREASE-HT (3.2 kg)",
            "Reassemble. Torque sequence A→B→C→D at 50% then 100%",
            "Run idle test 15 min. Vibration must be < 35 Hz before reconnect",
        ],
        "parts": ["BRG-6320-C3", "BRG-6322-C3", "GREASE-HT (5 kg)", "SEAL-KIT-V150"],
        "duration": "6–8 hours (2 technicians)",
    },
    ("Siemens SG 5.0-145", "BEARING_WEAR"): {
        "procedure_id": "P-BRW-003",
        "title": "Pitch Bearing Inspection & Replacement",
        "steps": [
            "Feather all blades to 90° (safe position)",
            "Run acoustic emission (AE) test on all 3 pitch bearings",
            "If AE energy > 45 dB above baseline: replacement required",
            "Remove blade (crane required, blade weight: 17.5 T)",
            "Extract bearing with hydraulic press SG-HP-200T. NEVER hammer",
            "Clean housing. Inspect for corrosion or deformation",
            "Install BRG-6320-C3. Verify axial play: 0.05–0.15 mm",
            "Apply GREASE-HT per Appendix C quantities",
            "Blade reattachment: torque 680 Nm star pattern",
            "Run pitch actuator test: ±90° travel < 45 seconds",
        ],
        "parts": ["BRG-6320-C3", "GREASE-HT (8 kg)", "SEAL-RING-SG145"],
        "duration": "12–16 hours (3 technicians + crane)",
    },
}

GENERIC_PROCEDURES = {
    "HIGH_VIBRATION": {
        "procedure_id": "P-VIB-GEN",
        "title": "Vibration Anomaly - Generic Investigation",
        "steps": [
            "Lock Out / Tag Out (LOTO) procedure",
            "Verify rotor at full stop before ascending",
            "Inspect main bearing for wear or contamination",
            "Check gearbox oil level and quality",
            "Inspect all mechanical fasteners for looseness",
            "Run vibration analysis tool to isolate source",
            "Replace identified failing component",
            "Run 30-minute monitored test cycle",
        ],
        "parts": ["BRG-6320-C3", "GREASE-HT", "INSPECTION-KIT"],
        "duration": "4–10 hours",
    },
    "OVERHEATING": {
        "procedure_id": "P-TEMP-GEN",
        "title": "Thermal Anomaly - Cooling System Service",
        "steps": [
            "Allow 30-minute cooling before entering nacelle",
            "Check coolant level (min 18L, max 22L)",
            "Inspect heat exchanger fins for blockage",
            "Test cooling fan current draw (nominal 2.3A ± 0.2A)",
            "Check thermal fuse continuity (< 1 Ohm)",
            "Flush and replace coolant if pH < 7.0",
            "Monitor nacelle temp for 60 min post-repair (must stay < 75°C)",
        ],
        "parts": ["COOLANT-WT-20L", "THERMAL-FUSE-SET", "CLEANING-KIT-HE"],
        "duration": "3–4 hours",
    },
    "BEARING_WEAR": {
        "procedure_id": "P-BRW-GEN",
        "title": "Bearing Wear - Inspection & Replacement",
        "steps": [
            "Perform acoustic emission test to confirm bearing wear",
            "Document wear pattern before removal",
            "Use hydraulic press for bearing extraction (never hammer)",
            "Clean bearing housing with solvent",
            "Apply correct grease quantity (see manual Appendix C)",
            "Install new bearing with correct orientation",
            "Verify axial play within spec (0.05–0.15mm)",
        ],
        "parts": ["BRG-6320-C3", "GREASE-HT", "HYDRAULIC-PRESS"],
        "duration": "6–12 hours",
    },
}


def get_procedure(model: str, failure_type: str) -> dict:
    """Look up the most specific repair procedure for this asset/failure combination."""
    # Try exact match first
    key = (model, failure_type)
    if key in PROCEDURE_LOOKUP:
        return PROCEDURE_LOOKUP[key]
    # Fall back to generic procedure by failure type
    return GENERIC_PROCEDURES.get(failure_type, GENERIC_PROCEDURES["HIGH_VIBRATION"])


def generate_smart_work_order_with_llm(alert: dict, procedure: dict, safety: dict) -> str:
    """
    Use the Databricks LLM endpoint to generate a rich, contextualized work order summary.
    """
    prompt = f"""You are a field operations AI assistant for a wind energy company.
A critical alert has been detected. Generate a concise, professional "Smart Work Order" summary
that a field technician can read on their mobile device before departing.

## Alert Details
- Asset ID: {alert['asset_id']}
- Model: {alert['model']}
- Site: {alert['site']} (GPS: {alert.get('latitude', 'N/A')}, {alert.get('longitude', 'N/A')})
- Failure Type: {alert['failure_type']}
- Severity: {alert['severity']}
- Max Vibration: {alert['max_vibration_hz']} Hz (threshold: 80 Hz)
- Max Temperature: {alert['max_temperature_c']} °C (threshold: 90 °C)
- Serial Number: {alert['serial_number']}

## Repair Procedure: {procedure['title']} ({procedure['procedure_id']})
Steps: {json.dumps(procedure['steps'], indent=2)}
Required Parts: {', '.join(procedure['parts'])}
Estimated Duration: {procedure['duration']}

## Safety Requirements
PPE Required: {', '.join(safety.get('required_ppe', ['Standard PPE']))}

Generate a 3-4 sentence summary that:
1. States the diagnosed problem clearly
2. Confirms the parts the technician must bring
3. Highlights the most critical safety precaution
4. Sets the expected timeline

Write in a direct, operational tone. No bullet points. Plain text only."""

    messages = [ChatMessage(role=ChatMessageRole.USER, content=prompt)]

    try:
        response = w.serving_endpoints.query(
            name=MODEL_ENDPOINT,
            messages=messages,
            max_tokens=300,
            temperature=0.3,
        )
        return response.choices[0].message.content
    except Exception as e:
        # Fallback summary if LLM unavailable
        return (
            f"ALERT: {alert['failure_type']} detected on {alert['asset_id']} ({alert['model']}) "
            f"at {alert['site']}. Max readings: {alert['max_vibration_hz']} Hz vibration, "
            f"{alert['max_temperature_c']}°C. Procedure: {procedure['title']}. "
            f"Required parts: {', '.join(procedure['parts'])}. "
            f"Estimated duration: {procedure['duration']}."
        )


def create_work_order(alert: dict) -> dict:
    """
    Main agent function: takes an alert dict, creates and returns a work order.
    """
    failure_type = alert.get("failure_type") or "HIGH_VIBRATION"
    model = alert.get("model", "")

    # 1. Get repair procedure
    procedure = get_procedure(model, failure_type)

    # 2. Get safety checklist
    safety = SAFETY_CHECKLISTS.get(failure_type, {
        "checklist": ["Follow standard safety protocol"],
        "required_ppe": ["Standard PPE"],
        "required_parts": procedure["parts"],
    })

    # 3. Generate AI summary
    ai_summary = generate_smart_work_order_with_llm(alert, procedure, safety)

    # 4. Build work order
    now = datetime.utcnow()
    work_order = {
        "work_order_id":         f"WO-{uuid.uuid4().hex[:8].upper()}",
        "asset_id":              alert["asset_id"],
        "alert_id":              alert.get("alert_id", ""),
        "site":                  alert.get("site", ""),
        "model":                 alert.get("model", ""),
        "serial_number":         alert.get("serial_number", ""),
        "failure_type":          failure_type,
        "severity":              alert.get("severity", "WARNING"),
        "predicted_failure_date": now + timedelta(hours=48),
        "max_vibration_hz":      float(alert.get("max_vibration_hz", 0)),
        "max_temperature_c":     float(alert.get("max_temperature_c", 0)),
        "parts_list":            ", ".join(procedure["parts"]),
        "ai_repair_summary":     ai_summary,
        "safety_checklist":      json.dumps(safety.get("checklist", [])),
        "assigned_technician":   "",
        "status":                "OPEN",
        "created_at":            now,
        "updated_at":            now,
    }

    return work_order


def run_agent():
    """
    Main agent loop:
    - Reads open critical alerts from Delta gold table
    - Generates a work order for each alert
    - Writes work orders to field_work_orders table
    """
    print("=" * 60)
    print("FIELD OPS AGENT - Starting work order generation")
    print("=" * 60)

    # Read active alerts
    alerts_df = spark.table(f"{CATALOG}.{SCHEMA}.gold_critical_alerts").toPandas()
    print(f"\nFound {len(alerts_df)} active critical alerts\n")

    work_orders = []
    for _, alert in alerts_df.iterrows():
        alert_dict = alert.to_dict()
        print(f"Processing alert: {alert_dict['asset_id']} - {alert_dict['failure_type']}")
        wo = create_work_order(alert_dict)
        work_orders.append(wo)
        print(f"  -> Work Order created: {wo['work_order_id']}")
        print(f"  -> Parts: {wo['parts_list']}")
        print(f"  -> Summary: {wo['ai_repair_summary'][:100]}...")

    # Write to Delta table
    if work_orders:
        wo_df = spark.createDataFrame(work_orders)
        (
            wo_df
            .write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(f"{CATALOG}.{SCHEMA}.field_work_orders")
        )
        print(f"\n✓ {len(work_orders)} work orders written to {CATALOG}.{SCHEMA}.field_work_orders")

    return work_orders


# Run when executed as a notebook/script on cluster
if __name__ == "__main__" or "spark" in dir():
    mlflow.set_experiment(f"/Users/marc.bonnet@databricks.com/field_ops_agent")
    with mlflow.start_run(run_name="field_ops_agent_run"):
        mlflow.log_param("catalog", CATALOG)
        mlflow.log_param("schema", SCHEMA)
        mlflow.log_param("model_endpoint", MODEL_ENDPOINT)

        work_orders = run_agent()

        mlflow.log_metric("alerts_processed", len(work_orders))
        mlflow.log_metric("work_orders_created", len(work_orders))
        print("\nAgent run complete. MLflow run logged.")

"""
Génère des manuels de réparation PDF mock pour les éoliennes
"""
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, HRFlowable
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT

MANUALS = {
    "MANUAL-VESTAS-v2.pdf": {
        "model": "Vestas V150-4.5 MW",
        "procedures": {
            "HIGH_VIBRATION": {
                "title": "Procedure P-VIB-001: Main Bearing Replacement",
                "symptoms": "Vibration reading > 80 Hz sustained for > 30 minutes.",
                "root_cause": "Bearing race fatigue, lubrication failure, or contamination.",
                "steps": [
                    "1. Lock Out / Tag Out (LOTO) procedure — isolate from grid.",
                    "2. Verify rotor at full stop. Apply rotor lock pin (ref: RL-V150-003).",
                    "3. Drain main bearing grease reservoir (capacity: 4.5 kg).",
                    "4. Remove nacelle cover panels (12x M20 bolts, torque: 340 Nm).",
                    "5. Use hydraulic puller (P/N: HYD-PULL-150T) to extract bearing.",
                    "6. Inspect bearing seat for scoring. If depth > 0.3 mm, replace shaft.",
                    "7. Install new bearing BRG-6320-C3. Apply GREASE-HT (3.2 kg).",
                    "8. Reassemble. Torque sequence: A→B→C→D at 50%, then 100%.",
                    "9. Run idle test 15 min. Vibration must be < 35 Hz before grid connect.",
                ],
                "required_parts": ["BRG-6320-C3", "BRG-6322-C3", "GREASE-HT (5 kg)", "SEAL-KIT-V150"],
                "estimated_time": "6–8 hours (2 technicians)",
                "safety_notes": "Working at height > 80m. Full harness mandatory. Wind < 11 m/s required."
            },
            "OVERHEATING": {
                "title": "Procedure P-TEMP-002: Cooling System Service",
                "symptoms": "Nacelle temperature > 90°C or thermal alarm triggered.",
                "root_cause": "Coolant level low, heat exchanger blockage, fan failure.",
                "steps": [
                    "1. Allow 30-minute cooling period before entering nacelle.",
                    "2. Check coolant level in reservoir (min: 18L, max: 22L).",
                    "3. Inspect heat exchanger fins for blockage (use CLEANING-KIT-HE).",
                    "4. Test cooling fan: measure current draw (nominal: 2.3A ± 0.2A).",
                    "5. Check thermal fuse continuity (should read < 1 Ohm).",
                    "6. Flush system if coolant is discolored or pH < 7.0.",
                    "7. Refill with COOLANT-WT-20L. Bleed air from system.",
                    "8. Monitor nacelle temp for 60 min. Must stay below 75°C.",
                ],
                "required_parts": ["COOLANT-WT-20L", "THERMAL-FUSE-SET", "CLEANING-KIT-HE"],
                "estimated_time": "3–4 hours (1 technician)",
                "safety_notes": "High temperature risk. Heat-resistant gloves mandatory."
            },
        }
    },
    "MANUAL-SIEMENS-v1.pdf": {
        "model": "Siemens Gamesa SG 5.0-145",
        "procedures": {
            "BEARING_WEAR": {
                "title": "Procedure P-BRW-003: Pitch Bearing Inspection & Replacement",
                "symptoms": "Vibration 75–88 Hz with acoustic clicking noise. Uneven blade pitch.",
                "root_cause": "Rolling element wear, grease degradation, micro-pitting.",
                "steps": [
                    "1. Feather all blades to 90° (safe position).",
                    "2. Perform acoustic emission test (AE) on all 3 pitch bearings.",
                    "3. If AE energy > 45 dB above baseline: replacement required.",
                    "4. Remove blade (crane required, blade weight: 17.5 T).",
                    "5. Extract bearing with hydraulic press (P/N: SG-HP-200T). NEVER hammer.",
                    "6. Clean housing. Inspect for corrosion or deformation.",
                    "7. Install new bearing BRG-6320-C3. Verify axial play: 0.05–0.15 mm.",
                    "8. Apply GREASE-HT per Appendix C quantities (model-specific).",
                    "9. Blade reattachment: bolt torque 680 Nm in star pattern.",
                    "10. Run pitch actuator test: ±90° travel, < 45 seconds.",
                ],
                "required_parts": ["BRG-6320-C3", "GREASE-HT (8 kg)", "SEAL-RING-SG145"],
                "estimated_time": "12–16 hours (3 technicians + crane)",
                "safety_notes": "Crane operations require separate lift plan. Exclusion zone: 200m."
            },
        }
    },
}

def build_pdf(filename, manual_data):
    doc = SimpleDocTemplate(
        f"/Users/marc.bonnet/Desktop/260305_MBO-Brick-Con-Challenge/data/{filename}",
        pagesize=A4,
        rightMargin=2*cm, leftMargin=2*cm, topMargin=2*cm, bottomMargin=2*cm
    )
    styles = getSampleStyleSheet()
    story = []

    # Header
    title_style = ParagraphStyle("title", parent=styles["Title"], fontSize=18, spaceAfter=6)
    sub_style = ParagraphStyle("sub", parent=styles["Normal"], fontSize=10, textColor=colors.grey)
    h2_style = ParagraphStyle("h2", parent=styles["Heading2"], fontSize=13, textColor=colors.HexColor("#c0392b"))
    h3_style = ParagraphStyle("h3", parent=styles["Heading3"], fontSize=11)
    body_style = ParagraphStyle("body", parent=styles["Normal"], fontSize=9, leading=14)
    warn_style = ParagraphStyle("warn", parent=styles["Normal"], fontSize=9, leading=14,
                                 textColor=colors.HexColor("#c0392b"), backColor=colors.HexColor("#fdecea"))

    story.append(Paragraph(f"FIELD MAINTENANCE MANUAL", title_style))
    story.append(Paragraph(f"Model: {manual_data['model']}", sub_style))
    story.append(Paragraph(f"Document: {filename} | Rev. 2026-Q1 | Confidential", sub_style))
    story.append(HRFlowable(width="100%", thickness=2, color=colors.HexColor("#c0392b"), spaceAfter=12))

    for proc_id, proc in manual_data["procedures"].items():
        story.append(Spacer(1, 0.3*cm))
        story.append(Paragraph(proc["title"], h2_style))
        story.append(HRFlowable(width="100%", thickness=0.5, color=colors.lightgrey, spaceAfter=6))

        story.append(Paragraph("<b>Failure Pattern ID:</b> " + proc_id, body_style))
        story.append(Paragraph("<b>Symptoms:</b> " + proc["symptoms"], body_style))
        story.append(Paragraph("<b>Root Cause:</b> " + proc["root_cause"], body_style))
        story.append(Spacer(1, 0.2*cm))

        story.append(Paragraph("Repair Procedure", h3_style))
        for step in proc["steps"]:
            story.append(Paragraph(step, body_style))

        story.append(Spacer(1, 0.2*cm))
        story.append(Paragraph("<b>Required Parts:</b> " + ", ".join(proc["required_parts"]), body_style))
        story.append(Paragraph("<b>Estimated Time:</b> " + proc["estimated_time"], body_style))
        story.append(Spacer(1, 0.2*cm))
        story.append(Paragraph("⚠ SAFETY: " + proc["safety_notes"], warn_style))

    doc.build(story)
    print(f"  -> Generated: {filename}")

print("Generating maintenance manual PDFs...")
for fname, data in MANUALS.items():
    build_pdf(fname, data)
print("Done!")

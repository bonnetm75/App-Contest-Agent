#!/usr/bin/env python3
import subprocess, base64, json, os
from urllib.request import Request, urlopen

result = subprocess.run(
    ["databricks", "auth", "token", "--profile", "brickcon-field-ops"],
    capture_output=True, text=True
)
token = json.loads(result.stdout)["access_token"]

BASE_WS = "/Workspace/Users/marc.bonnet@databricks.com/brickcon_uc1/app"
APP_DIR = "/Users/marc.bonnet/Desktop/260305_MBO-Brick-Con-Challenge/app"
HOST    = "https://fevm-brickcon-field-ops.cloud.databricks.com"

files = [
    "app.py", "requirements.txt", "app.yaml",
    "img_pipeline.py", "img_catalog.py",
    "img_work_orders_table.py", "img_mlflow.py"
]

for fname in files:
    fpath = os.path.join(APP_DIR, fname)
    with open(fpath, "rb") as f:
        content_b64 = base64.b64encode(f.read()).decode()

    payload = json.dumps({
        "path": f"{BASE_WS}/{fname}",
        "format": "AUTO",
        "overwrite": True,
        "content": content_b64
    }).encode()

    req = Request(
        f"{HOST}/api/2.0/workspace/import",
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST"
    )
    with urlopen(req) as resp:
        body = json.loads(resp.read())
    print(f"{fname}: {body}")

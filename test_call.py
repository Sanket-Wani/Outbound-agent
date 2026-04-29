import urllib.request, json, sys

data = {
    "phone": "+919322051181",
    "lead_name": "Test User",
    "business_name": "Test Co",
    "service_type": "Demo"
}

req = urllib.request.Request(
    "http://127.0.0.1:8000/api/call",
    data=json.dumps(data).encode(),
    headers={"Content-Type": "application/json"},
    method="POST"
)

try:
    with urllib.request.urlopen(req, timeout=30) as resp:
        result = json.loads(resp.read())
        print("SUCCESS:", json.dumps(result, indent=2))
except urllib.error.HTTPError as e:
    body = e.read().decode()
    print(f"HTTP {e.code}: {body}")
except Exception as e:
    print(f"ERROR: {e}")

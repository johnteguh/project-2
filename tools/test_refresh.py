import json
import sys
import requests

TOKEN_FILE = sys.argv[1] if len(sys.argv) > 1 else "token.json"

with open(TOKEN_FILE, "r") as f:
    tok = json.load(f)

refresh_token = tok.get("refresh_token")
if not refresh_token:
    raise SystemExit("refresh_token kosong di token.json")

headers = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "Authorization": f"Bearer {refresh_token}",
    "User-Agent": tok.get("user_agent") or "Mozilla/5.0",
}

r = requests.post("https://exodus.stockbit.com/login/refresh", headers=headers)
print("status:", r.status_code)
print(r.text[:2000])

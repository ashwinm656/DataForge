"""Dev helper: mint a Clerk dev-instance session token + sign-in ticket for the
test operator (preview only). Usage: cd /app/backend && python tests/clerk_token.py
Prints JSON {token, ticket, user_id}. Never prints the secret key."""

import json
import os
import urllib.parse
import urllib.request

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
SK = os.environ["CLERK_SECRET_KEY"]
EMAIL = "operator+clerk_test@example.com"


def bapi(path: str, body: dict | None = None, method: str = "POST"):
    req = urllib.request.Request(
        "https://api.clerk.com/v1" + path,
        data=json.dumps(body).encode() if body is not None else None, method=method,
        headers={"Authorization": "Bearer " + SK, "Content-Type": "application/json", "User-Agent": "dataforge-test"})
    return json.load(urllib.request.urlopen(req))


users = bapi("/users?email_address=" + urllib.parse.quote(EMAIL), method="GET")
user = users[0] if users else bapi("/users", {"email_address": [EMAIL], "password": "Test-pass-12345!",
                                               "skip_password_checks": True})
session = bapi("/sessions", {"user_id": user["id"]})
token = bapi(f"/sessions/{session['id']}/tokens", {"expires_in_seconds": 3600})["jwt"]
ticket = bapi("/sign_in_tokens", {"user_id": user["id"], "expires_in_seconds": 3600})["token"]
print(json.dumps({"token": token, "ticket": ticket, "user_id": user["id"]}))

"""Governed onboarding acceptance against running control and data planes."""

import json
import os
import time
import urllib.error
import urllib.request
import uuid

CONTROL = os.environ.get("GATEWAY_CONTROL_URL", "http://127.0.0.1:18081")
DATA = os.environ.get("GATEWAY_DATA_URL", "http://127.0.0.1:18080")
ADMIN = os.environ["GATEWAY_SMOKE_ADMIN_TOKEN"]
AGENT = os.environ["GATEWAY_SMOKE_AGENT_TOKEN"]
VERSION = "2026-07-28"
SERVICE = "widgets-" + uuid.uuid4().hex[:8]
TOOL = SERVICE + "-get-widget-v1"


def request(url, method="GET", body=None, token=None, headers=None):
    fields = {"Content-Type": "application/json"}
    fields.update(headers or {})
    if token:
        fields["Authorization"] = f"Bearer {token}"
    call = urllib.request.Request(
        url, None if body is None else json.dumps(body).encode(), fields, method=method
    )
    with urllib.request.urlopen(call, timeout=5) as response:
        raw = response.read().decode()
        if response.headers.get_content_type() == "text/event-stream":
            messages = [json.loads(line[6:]) for line in raw.splitlines() if line.startswith("data: ")]
            return next(message for message in messages if message.get("id") == 1)
        return json.loads(raw) if raw else None


def poll(operation, expected, timeout=20):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            last = operation()
            if expected(last):
                return last
        except (ConnectionError, urllib.error.URLError, TimeoutError) as exc:
            last = str(exc)
        time.sleep(0.4)
    raise AssertionError(f"condition did not converge: {last!r}")


def admin(path, method="GET", body=None):
    return request(f"{CONTROL}/admin/v1/demo/{path}", method, body, ADMIN)


def mcp(method, params=None):
    params = dict(params or {})
    params["_meta"] = {
        "io.modelcontextprotocol/protocolVersion": VERSION,
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    headers = {
        "Accept": "application/json, text/event-stream",
        "Mcp-Protocol-Version": VERSION,
        "Mcp-Method": method,
    }
    if method == "tools/call":
        headers["Mcp-Name"] = params["name"]
    message = request(
        DATA + "/tenants/demo/mcp", "POST",
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        AGENT, headers,
    )
    assert "result" in message, message
    return message["result"]


def listed():
    return any(tool["name"] == TOOL for tool in mcp("tools/list")["tools"])


def call(tool, arguments):
    return mcp("tools/call", {"name": tool, "arguments": arguments})["structuredContent"]


def main():
    for base in (CONTROL, DATA):
        poll(lambda: request(base + "/health/ready"), lambda _: True)
    admin("services/" + SERVICE, "PUT", {
        "protocol": "http", "source": "http://fixture:8081/api.json",
        "endpoint": "http://fixture:8081", "healthPath": "/health",
        "owner": "local-owner", "version": 1,
        "policy": {"roles": ["runner"], "scopes": ["widgets:read"], "maxBytes": 4096,
                   "ratePerMinute": 120, "maxInFlight": 16},
    })
    poll(lambda: admin("tools")["items"], lambda items: any(
        entry["id"] == "demo/" + TOOL and entry["value"]["state"] == "disabled"
        for entry in items
    ))
    assert not listed()
    proposal = admin("tools/" + TOOL + "/proposals", "POST")["proposal"]
    admin("proposals/" + proposal + "/approve", "POST")
    poll(listed, bool)
    args = {"path": {"id": "example"}}
    assert call("gateway-dry-run", {"tool": TOOL, "arguments": args})["data"]["valid"]
    assert call(TOOL, args)["data"]["id"] == "example"
    assert call(TOOL, {**args, "header": {"If-None-Match": '"v1"'}})["status"] == 304
    admin("tools/" + TOOL + "/disable", "POST")
    assert call(TOOL, args)["code"] == "TOOL_UNAVAILABLE"
    print("Minikube acceptance passed for discovery, approval, hot publication, dry-run, HTTP 304, and immediate revocation.")


if __name__ == "__main__":
    main()

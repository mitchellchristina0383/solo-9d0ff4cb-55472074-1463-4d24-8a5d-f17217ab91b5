#!/usr/bin/env python3
"""End-to-end walkthrough against a running replica (default http://127.0.0.1:8000).

Uses only the standard library.  Prints, for every export, whether it was
revoked or can still be paged, and shows the retained-deleted watermark.
Run it after `docker compose up -d` (or a local uvicorn) and before shutting
the stack down; it leaves the replica in a demonstrable end state.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
POINT = "cold-1"


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        return exc.code, json.loads(payload) if payload else {}


def ingest(*ops: dict, as_transaction: bool = False) -> dict:
    status, payload = call("POST", "/ingest", {"ops": list(ops), "as_transaction": as_transaction})
    assert status == 200, (status, payload)
    return payload


def replay(**kwargs) -> dict:
    status, payload = call("POST", "/replay", kwargs)
    assert status == 200, (status, payload)
    return payload


def insert(reading_id: int, value: float) -> dict:
    return {"op": "insert", "id": reading_id, "point": POINT, "value": value}


def delete(reading_id: int) -> dict:
    return {"op": "delete", "id": reading_id}


def open_export() -> dict:
    status, payload = call("POST", "/exports", {"point": POINT})
    assert status == 201, (status, payload)
    return payload


def export_probe(export_id: str) -> tuple[str, list[int]]:
    status, payload = call("GET", f"/exports/{export_id}/readings?limit=100")
    if status == 200:
        return "pageable", [i["id"] for i in payload["items"]]
    if status == 410:
        return "revoked (410)", []
    return f"error {status}", []


def step(line: str) -> None:
    print(f"\n== {line}")


def main() -> int:
    status, health = call("GET", "/health")
    assert status == 200 and health.get("status") == "ok", health
    print(f"replica healthy at {BASE}")
    _, state = call("GET", "/state")
    limit = state["retention_limit"]
    if state["exports"] or state["applied_seq"]:
        print(
            "\nThis replica already has replay history; the walkthrough uses fixed ids "
            "and assumes a fresh replica. Run `docker compose down -v` and start again.",
            file=sys.stderr,
            flush=True,
        )
        sys.stdout.flush()
        return 2

    step(f"seed readings 1001..1006, retention limit = {limit}")
    ingest(*[insert(1001 + i, -18.0 - i) for i in range(6)])
    replay()

    step("export A opens (snapshot: 1001..1006)")
    a = open_export()
    print(f"A = {a['export_id']} as_of_seq={a['as_of_seq']} pinned={a['pinned_readings']}")

    step("commit: delete 1002, insert 1007 -> replay; A keeps reading 1002")
    ingest(delete(1002), insert(1007, -25.0))
    replay()
    print("point view:", [i["id"] for i in call("GET", f"/points/{POINT}/readings?limit=100")[1]["items"]])
    print("A page:", export_probe(a["export_id"]))

    step("export B opens now (snapshot excludes 1002, includes 1007)")
    b = open_export()
    print(f"B = {b['export_id']} as_of_seq={b['as_of_seq']} pinned={b['pinned_readings']}")

    step("commit: delete 1003 -> replay; 1002 and 1003 are retained, one slot each")
    ingest(delete(1003))
    r = replay()
    _, state = call("GET", "/state")
    print("revoked:", r["revoked_exports"])
    print("retained deleted:", [(d["id"], len(d["pinned_by"])) for d in state["retained_deleted_readings"]])

    step("commit: delete 1004 -> over the limit, revoke the earliest export (A)")
    ingest(delete(1004))
    r = replay()
    print("revoked:", [(x["export_id"], x["reason"]) for x in r["revoked_exports"]])
    for name, exp in (("A", a), ("B", b)):
        print(f"{name} {exp['export_id']}: {export_probe(exp['export_id'])}")

    step("export C opens after 1004 was deleted")
    c = open_export()
    print(f"C = {c['export_id']} as_of_seq={c['as_of_seq']} pinned={c['pinned_readings']}")

    step("commit: delete 1005 -> over the limit, revoke B (next earliest)")
    ingest(delete(1005))
    r = replay()
    print("revoked:", [(x["export_id"], x["reason"]) for x in r["revoked_exports"]])

    step("simulated replay failure: 409, state and pagination unchanged")
    ingest(delete(1006))
    _, before = call("GET", "/state")
    status, detail = call("POST", "/replay", {"fail_at_seq": before["applied_seq"] + 1})
    print("replay status:", status, "detail:", detail)
    _, after = call("GET", "/state")
    print(
        "watermark unchanged:",
        before["applied_seq"] == after["applied_seq"],
        "| pending stays:",
        after["pending_ops"],
    )

    step("probe-swap transaction: swap one probe's readings for another's, atomically")
    # the failed delete(1006) is still pending and sits before this transaction
    swap = ingest(
        delete(1001),
        insert(2001, -20.1),
        insert(2002, -20.4),
        as_transaction=True,
    )
    print("ingested transaction:", swap)
    txn_id = swap["txn_id"]
    _, state = call("GET", "/state")
    print("pending transactions:", state["pending_transactions"])

    step("replay limit cut inside the transaction -> stop before it, report required_ops")
    # first drain the leftover standalone delete(1006) with a one-op budget
    one = replay(limit=1)
    print("drain one op:", {k: one[k] for k in ("applied", "applied_seq", "blocked")})
    blocked_round = replay(limit=2)  # the transaction needs 3 ops
    print("blocked round:", blocked_round)
    assert blocked_round["applied"] == 0
    assert blocked_round["blocked"] == {
        "type": "transaction",
        "txn_id": txn_id,
        "first_seq": swap["seqs"][0],
        "last_seq": swap["seqs"][-1],
        "required_ops": 3,
        "remaining_limit": 2,
    }
    point_ids_now = [i["id"] for i in call("GET", f"/points/{POINT}/readings?limit=100")[1]["items"]]
    print("point view while blocked (old reading 1001 still visible, 2001/2002 absent):", point_ids_now)
    assert 1001 in point_ids_now and 2001 not in point_ids_now and 2002 not in point_ids_now

    step("full-budget replay applies the whole swap; replica never shows a half swap")
    swapped = replay()
    print("swap applied:", {k: swapped[k] for k in ("applied", "applied_seq", "blocked")})
    point_ids_after = [i["id"] for i in call("GET", f"/points/{POINT}/readings?limit=100")[1]["items"]]
    print("point view after swap (1001 gone, 2001/2002 visible):", point_ids_after)
    assert 1001 not in point_ids_after and {2001, 2002} <= set(point_ids_after)

    step("failure inside a transaction rolls the whole round back (readings, exports, watermark)")
    fail_txn = ingest(delete(2001), insert(2003, -21.0), as_transaction=True)
    _, pre = call("GET", "/state")
    pre_view = call("GET", f"/points/{POINT}/readings?limit=100")[1]
    status, detail = call("POST", "/replay", {"fail_at_seq": fail_txn["seqs"][1]})
    print("replay status:", status, "detail:", detail)
    assert status == 409 and detail["detail"]["rolled_back"] is True
    _, post = call("GET", "/state")
    post_view = call("GET", f"/points/{POINT}/readings?limit=100")[1]
    print(
        "watermark unchanged:",
        pre["applied_seq"] == post["applied_seq"],
        "| pending stays:",
        post["pending_ops"],
        "| view unchanged:",
        pre_view == post_view,
    )
    assert pre["applied_seq"] == post["applied_seq"] and pre_view == post_view
    recovered = replay()
    print("retry after rollback applies the full transaction:", recovered)
    final_view = [i["id"] for i in call("GET", f"/points/{POINT}/readings?limit=100")[1]["items"]]
    assert 2001 not in final_view and 2003 in final_view

    step("final report")
    _, state = call("GET", "/state")
    print("applied_seq:", state["applied_seq"], "| pending:", state["pending_ops"])
    print(
        "retained deleted readings:",
        [(d["id"], d["pinned_by"]) for d in state["retained_deleted_readings"]],
    )
    for name, exp in (("A", a), ("B", b), ("C", c)):
        status_str, ids = export_probe(exp["export_id"])
        print(f"{name} {exp['export_id']}: {status_str}" + (f" ids={ids}" if ids else ""))
    print("point view:", [i["id"] for i in call("GET", f"/points/{POINT}/readings?limit=100")[1]["items"]])
    return 0


if __name__ == "__main__":
    sys.exit(main())

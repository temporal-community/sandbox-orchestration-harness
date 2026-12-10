"""Calculate a bounded synthetic report inside the native runtime."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys


def summarize(raw: bytes, job_id: str) -> dict:
    """Validate at most 16 KiB of order JSON and return attributable totals."""
    if len(raw) > 16384:
        raise ValueError("input exceeds 16 KiB")
    orders = json.loads(raw)["orders"]
    if not isinstance(orders, list) or len(orders) > 100:
        raise ValueError("orders must contain at most 100 rows")
    totals = {}
    for order in orders:
        category, amount = order["category"], order["amount"]
        if not isinstance(category, str) or not 1 <= len(category) <= 32:
            raise ValueError("category must contain 1 through 32 characters")
        if type(amount) is not int or not -(2**31) <= amount < 2**31:
            raise ValueError("amount must be a signed 32 bit integer")
        totals[category] = totals.get(category, 0) + amount
    return {"job_id": job_id, "input_sha256": hashlib.sha256(raw).hexdigest(),
            "rows": len(orders), "total": sum(totals.values()), "totals_by_category": totals}


def main() -> None:
    """Publish a real report atomically, or read it for a harmless second turn."""
    result = Path("result.json")
    if sys.argv[1:] == ["--show"]:
        print(result.read_text().strip())
        return
    if sys.argv[1:]:
        raise ValueError("unsupported helper argument")
    attempts = Path(".attempts")
    attempts.write_text(str(int(attempts.read_text()) + 1) if attempts.exists() else "1")
    effect = Path(".effect")
    if not effect.exists():
        effect.write_text("1")
    import time
    time.sleep(4)
    identity = json.loads(Path("/run/runtime-identity.json").read_text())
    report = summarize(Path("input.json").read_bytes(), identity["job_id"])
    if result.exists() and json.loads(result.read_bytes()) != report:
        raise ValueError("another report already occupies this runtime")
    temporary = result.with_suffix(".pending")
    temporary.write_text(json.dumps(report, sort_keys=True) + "\n")
    temporary.replace(result)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()

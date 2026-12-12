"""Produce and verify a deterministic report from actual synthetic workspace files."""

import csv
import hashlib
import json
from pathlib import Path
import sys


def build(root: Path) -> dict:
    """Bind stock calculations and the corrected plan to source bytes."""
    raw = (root / "inventory.csv").read_bytes()
    rows = list(csv.DictReader(raw.decode().splitlines()))
    prices = json.loads((root / "prices.json").read_text())
    plan = json.loads((root / "plan.json").read_text())
    if plan["lookup_sku"] != "BOLT":
        raise ValueError("plan must contain the corrected exact catalog SKU")
    quantities = {row["sku"]: int(row["quantity"]) for row in rows}
    values = {sku: quantity * prices[sku] for sku, quantity in quantities.items()}
    return {"synthetic": True, "currency": "USD", "rows": len(rows),
            "quantities": quantities, "values_by_sku": values, "total_cents": sum(values.values()),
            "input_sha256": hashlib.sha256(raw).hexdigest(),
            "plan_sha256": hashlib.sha256((root / "plan.json").read_bytes()).hexdigest(),
            "corrected_sku": plan["lookup_sku"]}


def main() -> None:
    """Write once or compare the existing artifact with independently recomputed values."""
    report = Path("showcase-report.json")
    expected = build(Path.cwd())
    if sys.argv[1:] == ["--verify"]:
        actual = json.loads(report.read_text())
        if actual != expected:
            raise ValueError("report differs from recomputed source values or hashes")
        print(json.dumps({"verified": True, "report": actual}, sort_keys=True))
    elif not sys.argv[1:]:
        report.write_text(json.dumps(expected, indent=2, sort_keys=True) + "\n")
        print(report.read_text(), end="")
    else:
        raise ValueError("supported option: --verify")


if __name__ == "__main__":
    main()

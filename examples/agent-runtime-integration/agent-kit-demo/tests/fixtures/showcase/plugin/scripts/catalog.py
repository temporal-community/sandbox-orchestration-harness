"""Serve synthetic catalog tools over local MCP stdio without a network listener."""

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

server = MCPServer("synthetic-catalog")
CATALOG = {"BOLT": {"unit_cents": 125, "category": "hardware"},
           "PANEL": {"unit_cents": 2400, "category": "assembly"},
           "CABLE": {"unit_cents": 750, "category": "electrical"}}


@server.tool()
def lookup(sku: str) -> dict:
    """Look up an exact synthetic SKU; unknown names produce a real tool error."""
    if sku not in CATALOG:
        raise ToolError("unknown synthetic SKU; valid SKUs: BOLT, PANEL, CABLE")
    return {"sku": sku, **CATALOG[sku]}


@server.tool()
def inventory_value() -> dict:
    """Calculate fixture stock value using integer cents and packaged catalog prices."""
    from pathlib import Path
    import csv
    with Path("inventory.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    values = {row["sku"]: int(row["quantity"]) * CATALOG[row["sku"]]["unit_cents"] for row in rows}
    return {"currency": "USD", "total_cents": sum(values.values()), "values_by_sku": values}


if __name__ == "__main__":
    server.run(transport="stdio")

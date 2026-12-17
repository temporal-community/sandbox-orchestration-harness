---
name: reconcile
description: Demonstrate native file tools, nested work, and a local synthetic MCP catalog.
---

# Synthetic reconciliation

This demonstration uses a scripted local model endpoint, real native tools, and invented data. The endpoint selects tool calls without inference or intermediate assistant narration. Intentional scheduling delays before tool inputs make the full two-turn demonstration take approximately four minutes. The native stream exposes the selected tool names while requests are pending. Only completed calculations appear in final answers.

Discover and read the workspace README, inventory CSV and plan. Use the plugin's catalog lookup with the initial lowercase `bolt`; its unknown-SKU error is expected. Correct the lookup to `BOLT`, and call the catalog inventory-value tool. Change `plan.json` to use the exact SKU through the native Edit tool. Start a foreground general-purpose Agent with `SHOWCASE_CHILD` to inspect the three CSV rows with parallel Bash calls and return the observed results. Write the report with `python /job/files/plugin/scripts/report.py`, verify it with `python /job/files/plugin/scripts/report.py --verify`, then read the actual artifact. The follow-up `SHOWCASE_READ_REPORT` turn reads and verifies the existing artifact without rewriting it.

Only the lowercase catalog error is expected. Stop on other tool errors. Do not invent prices, quantities, hashes or successful outcomes. The report helper computes values from the actual files and validates the corrected plan. The helper and mock catalog are independent calculations.

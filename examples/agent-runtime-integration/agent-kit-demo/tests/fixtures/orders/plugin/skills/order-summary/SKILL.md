---
name: order-summary
description: Summarize the staged synthetic orders and return their input-bound JSON report.
---

# Order summary

Run this exact helper inside the current runtime:

```text
python /job/files/plugin/skills/order-summary/scripts/summarize.py
```

The helper reads `input.json` and writes `result.json` in the current project directory. Return its JSON output unchanged. Report helper errors as failures. Do not calculate a substitute report.

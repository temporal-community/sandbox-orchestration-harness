---
name: order-summary
description: Summarize the staged synthetic orders and return their input-bound JSON report.
---

# Order summary

Run this exact helper inside the current runtime:

```text
python /opt/native-demo/plugin/skills/order-summary/scripts/summarize.py
```

The helper reads `/workspace/input.json` and writes `/workspace/result.json`. Return its JSON output unchanged. Report helper errors as failures. Do not calculate a substitute report.

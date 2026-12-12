---
name: terminal-flow
description: Exercise local nested tools and retained output without inference.
---

# Terminal flow

In the nested general-purpose Agent, use the prompt `NESTED_TERMINAL_PROBE`. Run parallel Bash calls to print 30 numbered lines and run `exit 7` for an expected tool error. Return a short completion response after both results.

In the parent, first request parallel Bash commands to write `complex.txt` and print a separate multiline response. The artifact command is `printf 'retained synthetic artifact\n' > complex.txt; cat complex.txt`. The multiline command is `printf 'parent first\nparent second\n'`. After both results, start the Agent with `run_in_background: false`. The next parent response requires the nested result. Return `Complex fixture complete.` after the nested work finishes. The tool failure is expected test data. Do not conceal it or replace it with a successful result.

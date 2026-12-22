---
name: reference_regress_runs_v3
description: regress/ drives QueryInterpreterV3, the only interpreter, over the wire; CI runs it, and a change that moves a query's type, rows or error can fail it while every unit test passes
metadata:
  type: reference
---

The `regress/` suite exercises the v3 MLIR engine end to end. `QueryInterpreterV3` is the
only interpreter (`db/TuringDB.cpp`), so every regress test, which starts a `turingdb`
server and drives it through the Python client, runs its queries through codegen, the
passes, lowering and the nl interpreter.

CI Build runs it on every PR to main, as its "Run regress" step, after the unit tests. On
a stack of PRs it ran on the bottom and the top PR (#1788 and #1858, 2026-12-19).

**Why:** Until 2026-12-22 this note said the opposite: regress drove the classic pipeline,
so an MLIR change did not need it. The classic pipeline is gone. On 2026-12-19 the unit
suite passed in every setting on PR #1858 and CI failed in `regress/value_types`:
`MATCH (n:T) WITH {id: n.i} AS m RETURN sum(m.id % 10)` was expected to come back as a
Cell column and came back as Int64, because a map literal had become a record.

**How to apply:**
- When a change moves the type, the rows or the error of a query, search `regress/` for
  the queries that pin it and update them in the same commit.
  `regress/value_types/main.py` pins the wire type of every column kind, through the
  Python client and through the embedded module.
- Read the "Run regress" step of a PR's CI Build before calling the PR green. `ctest` is
  not the whole verification.
- Running it locally (`ninja run_regress` from `build/`) has two costs. Each test's
  `run.sh` runs `pkill -9 turingdb` and takes port 6666, so it stops every other server
  on the machine: do not run it on a shared host while another server is up. And it
  installs the first wheel in `wheel/`, then `dist/`, unless `PYTURINGDB` names one: a
  wheel older than the tree tests an old client against the new server.

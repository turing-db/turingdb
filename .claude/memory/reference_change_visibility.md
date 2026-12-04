---
name: change-commit-visibility
description: Within a change, a statement reads every write an earlier statement of the change staged, with or without COMMIT; after SUBMIT you must checkout head
metadata:
  type: reference
---

Write/read visibility across TuringDB changes. This is engine behavior and can evolve; re-verify with a `CREATE`/`MATCH` sequence if it matters.

**Within an open change, a statement reads everything earlier statements of the change wrote, committed or not.** Statement writes stage in a `CommitWriteBuffer` (`storage/versioning/`), and the v3 readers (node and edge scans, hops, variable-length walks, SHORTESTPATH, lookups by `id()`, MERGE, SET, DELETE) read the whole buffer, as a transaction does in openCypher/Neo4j:
- `CREATE (:Rocket)` then `MATCH (r:Rocket) RETURN count(r)` in the same change → 1, with no `COMMIT` between (TUR-373, `test/query/ir/write/EarlierStatementWriteReadTest.cpp`).
- A statement does not read its own later writes: `MATCH (p:Person) CREATE (:Person)` copies each Person once. A scan reads the buffer up to the size it had when the scan started.
- Before TUR-373 a statement cut the buffer at its own first write, so a node an earlier statement created was invisible until `COMMIT`, and a `SET` on it was lost with no error.

**Not covered:** the `gnn.graphSAGE` sampler (`storage/samplers/GraphSAGESampler`) reads only the committed graph, so it samples no staged edge. A staged node is accepted as a seed.

**After `CHANGE SUBMIT` the change is gone.** Querying with the old change context still selected errors `CHANGE_NOT_FOUND`. `checkout()` (return to head/main) and the committed data is visible there.

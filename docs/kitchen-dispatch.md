# Kitchen Dispatch Optimizer

POST /kitchen/dispatch/preview with JSON:
```json
{"orders":[{"orderId":"table-12","tasks":[{"taskId":"steak","station":"Grill","preparationMinutes":18},{"taskId":"salad","station":"Salad","preparationMinutes":5}]}],"stations":[{"station":"Grill","parallelSlots":1},{"station":"Salad","parallelSlots":1}]}
```
Times are relative minutes from the supplied snapshot. Each task is one independently scheduled preparation operation. Supply tasks per portion or batch as appropriate. Each station has identical slots, all initially busy until its optional busyUntilMinute.

The coordinator partitions each FIFO order by station, schedules longest tasks first on earliest available slots, then shifts each lane to align its last completion with the order's latest completion. Baseline uses input order and no alignment. Both return task schedules and per-order completion/skew. This is a deterministic heuristic, not a globally optimal solver; delaying short tasks can increase later orders' waits. Compare both metrics before adopting.

Preview is side-effect free and does not alter existing fulfillment workflow, inventory or payments. No live queue, persistence, UI, automatic shadow traffic or ML integration yet. Production activation requires real preparation estimates, station snapshots, order mapping, freshness/version checks and measured evaluation. No performance improvement is claimed.

Run dotnet test to exercise the optimizer tests.

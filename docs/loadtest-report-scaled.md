## Load test report (2026-11-26T21:27:11+08:00)

dup re-delivery rate=10%, spam rate=5%, send phase=1m0s, total incl. drain=1m31s

### Ingestion (per stage)

| target rps | achieved rps | sent | 202 new | 200 dup | 429 | err | client-dropped | P50 | P95 | P99 | posts completed/s during stage |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 100 | 100.0 | 2000 | 1819 | 181 | 0 | 0 | 0 | 630µs | 1.63ms | 4.44ms | 87.5 |
| 200 | 198.1 | 3962 | 3541 | 421 | 0 | 0 | 0 | 520µs | 4.72ms | 109.06ms | 128.9 |
| 300 | 300.0 | 6000 | 5394 | 606 | 0 | 0 | 0 | 500µs | 3.83ms | 6.79ms | 137.5 |

### Pipeline outcome

- posts by status: `map[done:10195 rejected:559]`
- jobs: `map[interaction:map[done:50940] post:map[done:10754]]`
- actions: `map[comment:26402 ignore:3980 like:20558]`, comments=26402, degraded=0, **duplicate comments=0**
- end-to-end latency (ingest → last persona decision, all completed posts in DB): P50=7518ms P95=25060ms P99=29816ms max=46323ms
- breakers at end: `map[decide:closed moderation:closed understand:closed]`

### Cost (simulated vendor prices)

- provider calls this run: moderation=10879 understand=10398 llm=52027
- total=$23.6614 over 10754 completed posts → **$0.002200 / post**, $2200.24 per 1M posts

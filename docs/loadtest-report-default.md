## Load test report (2026-11-26T21:25:40+08:00)

dup re-delivery rate=10%, spam rate=5%, send phase=1m0s, total incl. drain=1m15s

### Ingestion (per stage)

| target rps | achieved rps | sent | 202 new | 200 dup | 429 | err | client-dropped | P50 | P95 | P99 | posts completed/s during stage |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 20 | 20.0 | 400 | 360 | 40 | 0 | 0 | 0 | 1.07ms | 4.27ms | 5.45ms | 17.4 |
| 60 | 60.0 | 1200 | 1074 | 126 | 0 | 0 | 0 | 780µs | 1.6ms | 4.22ms | 52.2 |
| 120 | 120.0 | 2400 | 2153 | 247 | 0 | 0 | 0 | 630µs | 1.48ms | 5.75ms | 65.4 |

### Pipeline outcome

- posts by status: `map[done:3392 rejected:195]`
- jobs: `map[interaction:map[done:16945] post:map[done:3587]]`
- actions: `map[comment:8888 ignore:1315 like:6742]`, comments=8888, degraded=0, **duplicate comments=0**
- end-to-end latency (ingest → last persona decision, all completed posts in DB): P50=2395ms P95=12888ms P99=18707ms max=21169ms
- breakers at end: `map[decide:closed moderation:closed understand:closed]`

### Cost (simulated vendor prices)

- provider calls this run: moderation=3624 understand=3460 llm=17282
- total=$7.4220 over 3587 completed posts → **$0.002069 / post**, $2069.15 per 1M posts

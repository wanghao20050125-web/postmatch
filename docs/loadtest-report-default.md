## Load test report (2026-11-26T22:25:21+08:00)

dup re-delivery rate=10%, spam rate=5%, send phase=1m0s, total incl. drain=1m17s

### Ingestion (per stage)

| target rps | achieved rps | sent | 202 new | 200 dup | 429 | err | client-dropped | P50 | P95 | P99 | posts completed/s during stage |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 20 | 20.0 | 400 | 367 | 33 | 0 | 0 | 0 | 1.02ms | 3.26ms | 4.43ms | 17.6 |
| 60 | 60.0 | 1200 | 1085 | 115 | 0 | 0 | 0 | 740µs | 1.6ms | 4.42ms | 52.9 |
| 120 | 120.0 | 2400 | 2157 | 243 | 0 | 0 | 0 | 570µs | 1.38ms | 5.38ms | 63.0 |

### Pipeline outcome

- posts by status: `map[done:3437 rejected:172]`
- jobs: `map[interaction:map[done:17170] post:map[done:3609]]`
- actions: `map[comment:4485 ignore:1458 like:11227]`, comments=4485, degraded=44, **duplicate comments=0**
- end-to-end latency (ingest → last persona decision, all completed posts in DB): P50=2548ms P95=13986ms P99=20809ms max=25587ms
- breakers at end: `map[decide:closed moderation:closed publish:closed understand:closed]`

### Cost (simulated vendor prices)

- provider calls this run: moderation=8162 understand=3489 llm=17561
- total=$7.2954 over 3609 completed posts → **$0.002021 / post**, $2021.45 per 1M posts

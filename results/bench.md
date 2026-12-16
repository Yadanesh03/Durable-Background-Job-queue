# Benchmark results

Measured 2026-12-16T19:53:56.220Z by `npm run bench` (took 651 s).

## Machine

- os: Windows_NT 10.0.26300 (win32 x64)
- cpu: Intel(R) Core(TM) i3-10110U CPU @ 2.10GHz
- logical_cpus: 4
- memory_gb: 11.8
- node: v24.11.1
- postgres: 17.12 (Debian 17.12-1.pgdg13+1)
- postgres_max_connections: 100
- postgres_shared_buffers: 128MB
- docker_server: 29.8.2
- database_host: 127.0.0.1:5433

## Method

- 3000 jobs per run, committed at once as a backlog; 5 runs per configuration; each value is the median of the 5 runs.
- jobs/sec = jobs / (last finished_at − run_at). Wait = started_at − run_at per job. Database clock throughout.
- Wait is time queued behind the backlog, so it scales with the backlog size; it is not the pickup latency of an idle queue.
- Worker concurrency 50, poll interval 50 ms, otherwise production defaults (pool 3 + 1, 30 s lease).
- Workers and PostgreSQL share one machine, so more workers also means more CPU contention.

## Results

| handler | workers | batch | jobs/sec (median) | jobs/sec (min–max) | p50 wait ms | p99 wait ms |
|---|---:|---:|---:|---:|---:|---:|
| noop | 1 | 1 | 134 | 95–172 | 10462.2 | 22153.3 |
| noop | 1 | 10 | 412 | 321–547 | 4456.8 | 7204.4 |
| noop | 1 | 50 | 412 | 370–568 | 3889 | 7108.6 |
| noop | 4 | 1 | 409 | 330–493 | 3898.1 | 7262.2 |
| noop | 4 | 10 | 895 | 714–1080 | 1657.2 | 3247.7 |
| noop | 4 | 50 | 780 | 517–1237 | 1987.3 | 3684.5 |
| noop | 16 | 1 | 705 | 463–764 | 2265.2 | 4170.4 |
| noop | 16 | 10 | 1485 | 894–1651 | 931.2 | 1876.2 |
| noop | 16 | 50 | 1662 | 1102–1825 | 604.3 | 1486.1 |
| sleep20 | 1 | 1 | 153 | 132–167 | 9346.5 | 19404.9 |
| sleep20 | 1 | 10 | 462 | 332–510 | 3372 | 6318.9 |
| sleep20 | 1 | 50 | 343 | 238–395 | 3818.7 | 8591.8 |
| sleep20 | 4 | 1 | 420 | 343–499 | 3467.6 | 7047.2 |
| sleep20 | 4 | 10 | 952 | 881–1012 | 1626.8 | 2941.3 |
| sleep20 | 4 | 50 | 1021 | 653–1122 | 1356.8 | 2748.7 |
| sleep20 | 16 | 1 | 683 | 570–743 | 2265.7 | 4313.8 |
| sleep20 | 16 | 10 | 1532 | 1202–1711 | 934 | 1820.6 |
| sleep20 | 16 | 50 | 1191 | 885–1623 | 701.6 | 1986.2 |

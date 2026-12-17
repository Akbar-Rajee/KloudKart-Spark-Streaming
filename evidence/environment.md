# Measurement environment

Every throughput and latency number in this repo was measured on this machine
unless a row explicitly says otherwise. Captured 2026-12-17 10:58 UTC.

## Host
| Item | Value |
|---|---|
| CPU | Intel Core i7-10510U @ 1.80 GHz, 4 cores / 8 logical processors (laptop-class) |
| RAM | 31.3 GB physical |
| OS | Windows 11 Pro 10.0.26300 |
| Docker | Docker Desktop 29.9.3, Compose v5.7.1, WSL2 backend (kernel 6.18.58.1-microsoft-standard-WSL2) |
| Docker VM | 8 CPUs, 15.3 GiB visible |

## Containers (pinned by docker-compose.yml / .env)
| Container | CPU limit | Memory limit | Verified by |
|---|---|---|---|
| Spark 4.1.3 (local mode, driver memory 2g) | **2 CPUs** | **4 GiB** | `docker inspect`: NanoCpus=2000000000, Memory=4294967296; Spark `defaultParallelism=2` |
| PostgreSQL 16.16 | unpinned (shares host) | unpinned | `docker stats` |
| Mailpit 1.31.3 | 0.5 CPU | 256 MiB | compose file |
| Redpanda (stretch only) | 1 CPU | 1.5 GiB | compose file |

Runtime inside Spark: OpenJDK 17.0.19, Python 3.10.12, timezone Etc/UTC.

## Feed
| Item | Value |
|---|---|
| Generator | `event_generator.py`, run as shipped |
| Cohort (seed) | `Cohort_1` |
| Generator host | Windows host, Python 3.15.2, writing to `./landing` (bind mount) unless stated |

## Notes affecting measurements
- `landing/` and `checkpoints/` are Windows bind mounts into a WSL2 VM. Listing them
  is slower than a native Linux filesystem; this is measured, not assumed, in
  `docs/reports/latency_report.md`.
- PostgreSQL is not CPU-pinned by the provided compose file. We keep it as shipped
  and state it, rather than changing the provided environment.
- Git Bash users: prefix `docker compose exec ...` with `MSYS_NO_PATHCONV=1`, or use
  PowerShell, otherwise `/opt/...` paths are rewritten to Windows paths.

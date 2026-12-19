# Course material: what was supplied and where it lives

Everything the lab supplied, and how this project uses it. Supplied files are kept **unmodified**; where the project needed changes, the file says what was adapted and why.

| Supplied file | Where it is | Changed? | How the project uses it |
|---|---|---|---|
| Lab brief (`Module 5B - Lab Brief.docx`) | `course/` | No | The requirements and rubric. Text version of the parts that matter: `docs/LAB_PLAN.md` §0 |
| Requirements register (`DE05_Lab_Requirements_Register_Updated.md`) | `course/` | No | Checklist of deliverables and evidence across the labs (section 5 is this lab) |
| Feed simulator `event_generator.py` | repo root | **No** (0 lines changed since it was supplied; the brief requires it run as shipped) | Every feed in this project: diagnosis, latency, load test, drills. Kept at the root because the brief's commands and the container mount (`docker-compose.yml`) use that path |
| `.env.example` | repo root | **Adapted** | Template for the local `.env` (never committed). Added `CLEAN_SOURCE=archive` with a comment (18 Dec); no secret values |
| `docker-compose.yml` | repo root | **Adapted** | Added: a `./logs` mount for job logs (ADR-001); the `freshness-monitor` service (ADR-004); the `checkout-watch` service (`docs/reports/improvement_checkout_watch.md`); every image pinned by digest (PostgreSQL, Redpanda, Mailpit); `CLEAN_SOURCE` and `ARCHIVE_DIR` on the `spark` service (archiving, 18 Dec); health checks on the two alert services (18 Dec). Everything else as supplied |
| `spark/Dockerfile` | `spark/` | **Adapted** | Base image pinned by digest; otherwise as supplied |

To see exactly what changed in an adapted file: `git diff 5cd74db -- docker-compose.yml .env.example` (5cd74db is the commit that brought the supplied files in).

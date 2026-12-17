# Decisions

The six major decisions of the Kloud Kart pipeline: the ones that shape the architecture, are expensive to reverse, or that the brief asks to see defended. Smaller decisions live in the document they belong to:
- data-handling rules: `docs/reports/data_findings.md` §3;
- the checkout-drop warning: `docs/reports/improvement_checkout_watch.md`;
- operating procedures: `docs/operations/runbook.md`.

| ADR | Question | Decision in one line |
|---|---|---|
| [ADR-001](ADR-001-writing-to-postgresql.md) | How does each batch reach PostgreSQL? | One psycopg transaction per batch (COPY into temp tables, one set-based merge), not Spark's JDBC writer |
| [ADR-002](ADR-002-duplicate-safety.md) | How do raw events **and** scoreboard counts stay duplicate-safe? | Batch ledger + `event_id` primary key + scoreboard fed only from rows actually inserted, all in that one transaction |
| [ADR-003](ADR-003-late-data.md) | What happens to late events? | Always counted in their own minute; a minute is settled after 30 min; later changes are logged |
| [ADR-004](ADR-004-freshness-alert.md) | How does a person hear that the numbers are stale? | Separate monitor; email data on-call after 2 checks over 30 s, remind every 15 min, clear after 3 good checks |
| [ADR-005](ADR-005-is-spark-justified.md) | Is Spark justified at this volume? | No: a plain-Python poller does the job to ×40 on a tenth of a core; move to it before traffic grows |
| [ADR-006](ADR-006-queue-swap.md) | Should the folder be swapped for a queue? | Built and proven (×40 at p95 7.6 s, replay-safe); not before the fashion sale; re-decide 2027-03-01 |

Every ADR has the same layout: a header table (status, the decision, evidence, the machine numbers were measured on), then **Context → Decision → Evidence → Alternatives considered → Consequences**.

# DE05 Lab Requirements Register

**Module:** DE05 --- Big Data and Processing Foundations\
**Programme:** AmaliTech/NSS 2026/27 Data Engineering & Analytics\
**Working document:** Consolidated register based on the DE05 Learning
Path and the official Lab 05A brief\
**Status:** Lab 05A requirements extracted from its official brief; Lab
05B still requires its official brief and rubric.

------------------------------------------------------------------------

## 1. Purpose

This document is the working checklist for DE05 Lab 05A and Lab 05B. It
records the requirements, technical constraints, evidence, tests, and
deliverables identified so far.

The goal is to avoid missing small requirements that may affect
implementation, assessment, reproducibility, or the lab defence.

> **Status note:** Lab 05A has now been checked against the official
> brief. The 05A-specific requirements below supersede any broader or
> less-specific Learning Path notes where they differ. Lab 05B remains a
> working checklist until its official brief is reviewed.

## 2. Module overview

DE05 focuses on big-data processing, batch ETL, table formats,
structured streaming, reliable database writes, performance measurement,
and evidence-based architecture decisions.

The module has two graded labs:

-   **Lab 05A:** Batch processing, Spark, performance measurement, and
    Apache Iceberg.
-   **Lab 05B:** Structured Streaming, event processing, PostgreSQL
    integration, and idempotency.

The Learning Path indicates that there is no separate Moodle quiz; the
two labs carry the module assessment.

### Learning outcomes captured

-   **LO1:** Compare single-machine processing with distributed Spark
    processing using evidence, including Spark UI observations.
-   **LO2:** Build PySpark ETL pipelines using built-in DataFrame
    transformations and tune partitions against a target.
-   **LO3:** Use Apache Iceberg features such as schema evolution and
    time travel.
-   **LO4:** Build an idempotent Structured Streaming pipeline, process
    events, write through `foreachBatch` to PostgreSQL, and test
    duplicate-batch behaviour.
-   **LO5:** Make and defend architecture decisions using Architecture
    Decision Records (ADRs).

------------------------------------------------------------------------

## 3. Requirements common to both labs

  ---------------------------------------------------------------------
  Area                               Requirement to demonstrate
  ---------------------------------- ----------------------------------
  Business understanding             Explain the business problem
                                     before choosing a technology.

  Data diagnosis                     Inspect the data, identify issues,
                                     quantify them, and reconcile
                                     counts.

  Reproducibility                    Provide a repeatable process that
                                     another person can run.

  Schema control                     Use explicit schemas rather than
                                     relying on automatic inference
                                     where the lab requires fixed
                                     schemas.

  Transformations                    Use Spark built-in functions in
                                     the processing hot path; the
                                     Learning Path states that Python
                                     and Pandas UDFs are not permitted
                                     in the relevant hot path.

  Performance                        Measure real execution time and
                                     resource use under the prescribed
                                     environment.

  Architecture decisions             Write evidence-based ADRs with
                                     realistic alternatives and honest
                                     consequences.

  Client communication               Explain the outcome and
                                     recommendation in a clear
                                     client-facing memo.

  Operations                         Prepare runbooks, perform failure
                                     drills, and write post-mortems.

  Evidence                           Keep command output, measurements,
                                     screenshots/logs, and test results
                                     needed to support claims.
  ---------------------------------------------------------------------

------------------------------------------------------------------------

## 4. Lab 05A --- Batch processing, Spark, and Iceberg

### 4.1 Objective

Evaluate whether Spark is justified at the current workload and at
higher volumes; build a reproducible batch ETL pipeline; measure and
tune performance; and demonstrate reliable analytical table management
using Iceberg.

### 4.2 Requirements checklist

-   [ ] Run the single-machine/Pandas baseline under the prescribed
    resource limits.
-   [ ] Record the largest workload the baseline completes successfully.
-   [ ] Record the failure evidence when the baseline fails, if it
    fails.
-   [ ] Capture peak memory and relevant container/system evidence.
-   [ ] Treat exit code 137 as a possible SIGKILL/OOM indicator, not
    proof of OOM by itself; corroborate with Docker/system evidence.
-   [ ] Run Spark against the relevant workload under the prescribed
    limits.
-   [ ] Compare engines fairly using documented dataset sizes and
    machine limits.
-   [ ] Record engine, data size, elapsed time, CPU, and memory for each
    measurement.
-   [ ] Inspect Spark UI jobs, stages, tasks, shuffle, spill, and
    task-duration differences.
-   [ ] Explain any observed skew or spill and the changes made in
    response.
-   [ ] Build the PySpark ETL using DataFrame transformations and
    built-in functions.
-   [ ] Use explicit schemas for sources where required; do not rely on
    schema inference.
-   [ ] Avoid Python UDFs and Pandas UDFs in the specified processing
    hot path.
-   [ ] Measure before tuning; change one tuning variable at a time and
    record before/after results.
-   [ ] Inspect partition counts and shuffle behaviour; account for
    Adaptive Query Execution (AQE).
-   [ ] Meet or report honestly against the full-rebuild target.
-   [ ] Meet or report honestly against the one-month reprocessing
    target.
-   [ ] Use Apache Iceberg for the analytical table as required by the
    lab stack.
-   [ ] Demonstrate schema evolution, including adding a column without
    rewriting all historical data.
-   [ ] Demonstrate time travel to an earlier snapshot/version.
-   [ ] Inspect Iceberg history and snapshot metadata.
-   [ ] Reconcile source, output, and rejected-record counts as
    applicable.
-   [ ] Explain the consequences of schema or partition evolution and
    any maintenance implications.
-   [ ] Write the required ADRs using measurements from the actual
    environment.
-   [ ] Prepare the client memo, runbook, and any required operational
    evidence.
-   [ ] Complete the failure drills and post-mortems required by the
    official brief.

### 4.3 Performance targets captured

  Measurement                Target from the Learning Path
  ------------------------ -------------------------------
  Full rebuild                            Under 20 minutes
  One-month reprocessing                   Under 3 minutes

These are targets, not results. Record the actual measured values,
including unsuccessful runs and relevant machine limits.

### 4.4 Spark UI evidence to understand

Inspect the following:

-   **Jobs:** identify the overall job and its duration.
-   **Stages:** locate the slow stage or stages.
-   **Tasks:** compare task durations and identify unusually slow tasks.
-   **Shuffle read/write:** understand data movement between stages.
-   **Spill (memory/disk):** identify intermediate data written out when
    memory is insufficient.
-   **Skew:** compare median and maximum task duration to identify
    uneven work.

The Spark UI does not prove that the output is correct. Correctness must
be established through validation and reconciliation.

### 4.5 Iceberg evidence to capture

-   [ ] Table creation and successful writes.
-   [ ] Snapshot/history inspection.
-   [ ] Schema evolution operation.
-   [ ] Query showing the expected behaviour of historical rows after a
    new column is added.
-   [ ] Time-travel query against an earlier snapshot or timestamp.
-   [ ] Evidence that old snapshots remain available for the test.
-   [ ] Reconciliation of counts after changes.
-   [ ] Explanation of snapshot expiration/retention implications where
    relevant.

------------------------------------------------------------------------

## 5. Lab 05B --- Structured Streaming and PostgreSQL

### 5.1 Objective

Build a streaming pipeline that processes incoming events and writes
reliable results to PostgreSQL. Demonstrate that retries, job failures,
and duplicate re-uploads do not corrupt raw records or business
aggregates.

### 5.2 Requirements checklist

-   [ ] Build the Structured Streaming pipeline using the supplied lab
    stack.
-   [ ] Define an explicit schema for incoming data.
-   [ ] Explain the file source and micro-batch processing model.
-   [ ] Configure and explain the trigger interval.
-   [ ] Configure checkpoints and demonstrate recovery behaviour.
-   [ ] Do not delete or rebuild checkpoints casually; document the
    recovery implications.
-   [ ] Configure and explain the watermark and late-data policy.
-   [ ] Preserve malformed records and route them to quarantine.
-   [ ] Retain original malformed content and a useful rejection reason.
-   [ ] Reconcile accepted and quarantined records against the input
    count.
-   [ ] Use `foreachBatch` to perform custom PostgreSQL writes.
-   [ ] Explain that `foreachBatch` is at-least-once and may invoke the
    same batch more than once.
-   [ ] Implement an idempotent raw-event sink.
-   [ ] Implement an idempotent aggregate/scoreboard update.
-   [ ] Use a batch sentinel to prevent the same Spark batch from being
    applied twice.
-   [ ] Use a stable business key to prevent the same event being
    inserted twice across different batches or re-uploads.
-   [ ] Use PostgreSQL conflict handling correctly.
-   [ ] Use `RETURNING` or an equivalent verified method so aggregates
    are updated only from newly inserted events.
-   [ ] Keep the batch claim, raw inserts, and aggregate update
    transactionally consistent.
-   [ ] Test the same input files re-uploaded under new filenames.
-   [ ] Demonstrate that duplicate uploads do not increase raw-event
    counts or business totals.
-   [ ] Kill the streaming job mid-batch and test restart/recovery.
-   [ ] Explain what happens if the query logic or aggregation changes
    and a checkpoint must be rebuilt.
-   [ ] Measure event rate and landed-to-queryable time.
-   [ ] Record the generator's maximum rate if it cannot produce enough
    events to stress the pipeline.
-   [ ] Write the required ADRs, client memo, runbook, and post-mortems.

### 5.3 Performance target captured

  Measurement                  Target from the Learning Path
  -------------------------- -------------------------------
  Landed-to-queryable time                  Under 30 seconds

If the event generator reaches its own limit before the pipeline does,
report the highest rate achieved and explain that the generator---not
the consumer---was the bottleneck. Do not claim to have found the
pipeline's breaking point if the test did not establish it.

### 5.4 Idempotency pattern

The Learning Path describes three important protections:

1.  **Batch sentinel:** records that a particular Spark batch has been
    processed, protecting against replay of the same batch ID.
2.  **Business key:** uniquely identifies an event and prevents the same
    event being inserted again, even if it arrives in a new file or
    batch.
3.  **Aggregate from newly inserted rows:** update the scoreboard only
    using rows actually inserted for the first time, for example by
    using PostgreSQL `ON CONFLICT ... DO NOTHING RETURNING`.

These protections solve different problems and are not interchangeable.

The database transaction should ensure that the batch claim, event
inserts, and aggregate update succeed or fail together.

### 5.5 Duplicate-upload test

The Learning Path gives an illustrative test with 600 events across
three micro-batches, followed by re-uploading the same events under new
filenames.

Expected interpretation:

  ---------------------------------------------------------------------
  Strategy                        Initial load          After re-upload
  ------------------- ------------------------ ------------------------
  Plain append                             600                    1,200

  Raw-table business                       600   Raw events remain 600,
  key only, aggregate                                but scoreboard can
  counts all incoming                                      become 1,200
  rows                                         

  Business key plus                        600           Raw events and
  aggregate from                                  scoreboard remain 600
  newly inserted rows                          
  ---------------------------------------------------------------------

Use the actual lab data and report the actual results; the figures above
explain the test pattern.

------------------------------------------------------------------------

## 6. Technical environment and constraints

The following values were captured from the DE05 Start Here material
shared so far. Confirm them against the current lab bundles and official
briefs before execution.

  ---------------------------------------------------------------------
  Item                               Captured requirement
  ---------------------------------- ----------------------------------
  Docker                             Docker Compose v2

  Spark                              4.1.3

  Iceberg runtime                    1.11.0

  Java                               17

  05A Spark allocation               4 CPUs, 6 GB RAM

  05A Pandas baseline allocation     2 CPUs, 2 GB RAM

  05B Spark allocation               2 CPUs, 4 GB RAM

  05B database                       PostgreSQL 16

  05B integrations                   JDBC driver and Kafka connector;
                                     optional Redpanda and mail catcher
                                     as described in Start Here

  05A free resources                 Approximately 8 GB free RAM and 12
                                     GB disk

  05B event generator                Python 3.9 or newer

  Credentials                        Keep passwords in ignored `.env`
                                     files

  Raw evidence                       Do not alter the original raw-feed
                                     evidence

  Cloud/paid services                The lab environment is designed
                                     for local use; no cloud or paid
                                     tools are required
  ---------------------------------------------------------------------

Additional setup notes:

-   Keep the two lab bundles in separate folders.
-   Each bundle should have its own `.env` file.
-   05A history generation may take approximately 20--40 minutes.
-   Use the supplied CPU and memory limits for fair comparisons.
-   Do not increase resource limits merely to make a test pass. If a
    change is permitted and made, document it and its effect on
    comparability.
-   Bind-mounted folders on Windows/macOS may be slower for workloads
    involving many small files; use the supplied Docker-volume
    arrangement where the lab provides it.

------------------------------------------------------------------------

## 7. Architecture Decision Records

Both briefs are expected to require approximately four to six ADRs.
Confirm the exact number, titles, locations, and format in each official
brief.

### 7.1 Required ADR structure

Use the five-section structure taught in the Learning Path:

1.  **Title**
2.  **Status**
3.  **Context**
4.  **Decision**
5.  **Consequences**

Include realistic alternatives and explain why they were rejected.

### 7.2 The "Is Spark justified?" ADR

This is explicitly named by both briefs.

It must be based on measurements from the actual lab environment, not
Spark's reputation or general claims about big data.

Include:

-   Today's measured data volume.
-   The target workload and growth scenario, including triple today's
    volume where required.
-   The machine and its CPU/memory limits.
-   The non-Spark alternative actually run.
-   The alternative's peak memory, largest successful scale, and
    failure/limit point.
-   Spark's measured results.
-   A comparison table containing data size, engine, execution time, and
    machine configuration.
-   The **flip point**: the workload volume at which the recommendation
    changes.
-   The decision and the costs of the decision, including operational
    complexity and small-data performance overhead.

For 05B, include the requested event rate, achieved rate, and
landed-to-queryable time at each load-test step. State whether the
generator or the pipeline reached its limit.

Either a Spark or no-Spark recommendation can earn full marks if the
measurements support it.

### 7.3 ADR quality checks

-   [ ] The decision is specific.
-   [ ] The context explains the business problem.
-   [ ] Alternatives are realistic.
-   [ ] The alternative was actually tested where the brief requires it.
-   [ ] Measurements include the machine/resource configuration.
-   [ ] The consequences include disadvantages and costs.
-   [ ] The flip point is stated with a workload volume.
-   [ ] Claims are supported by evidence.
-   [ ] The ADR is concise and understandable to a future maintainer.

------------------------------------------------------------------------

## 8. Failure drills, runbooks, and post-mortems

The Start Here material describes four surprise drills.

  -----------------------------------------------------------------------
  Lab                    Drill                    Evidence and response
  ---------------------- ------------------------ -----------------------
  05A                    Interrupted write        Demonstrate how the
                                                  pipeline handles an
                                                  interrupted write and
                                                  recovers safely.

  05A                    Schema change            Demonstrate safe schema
                                                  evolution and explain
                                                  the resulting table
                                                  state.

  05B                    Job killed mid-batch     Restart and prove that
                                                  the database does not
                                                  contain duplicate
                                                  business effects.

  05B                    Changed                  Explain the need for a
                         aggregation/checkpoint   planned recovery/replay
                         rebuild                  strategy when query
                                                  state or aggregation
                                                  logic changes.
  -----------------------------------------------------------------------

For each applicable drill:

-   [ ] Prepare the runbook before the drill.
-   [ ] Record the initial state and the failure introduced.
-   [ ] Capture logs, command output, database state, and relevant
    counts.
-   [ ] Record the recovery steps.
-   [ ] Reconcile data after recovery.
-   [ ] Write the post-mortem within one day, as stated in the Start
    Here material.
-   [ ] Identify corrective actions and owners where required by the
    brief.

------------------------------------------------------------------------

## 9. Deliverables to verify in the official briefs

The Learning Path and Start Here material indicate the following kinds
of deliverables. Exact filenames, directory structure, file formats, and
submission locations are **pending verification**.

-   [ ] Working source code and reproducible pipeline.
-   [ ] Configuration and dependency files required by the supplied lab
    bundle.
-   [ ] Data-quality and reconciliation evidence.
-   [ ] Performance measurement tables and supporting logs.
-   [ ] Spark UI evidence where required.
-   [ ] Iceberg schema-evolution and time-travel evidence for 05A.
-   [ ] Streaming, checkpoint, quarantine, and idempotency evidence for
    05B.
-   [ ] Required ADRs.
-   [ ] Client-facing memo.
-   [ ] Operational runbook(s).
-   [ ] Failure-drill evidence.
-   [ ] Post-mortem(s).
-   [ ] Any required README, setup instructions, or submission
    declaration.
-   [ ] Any required AI-use declaration or acknowledgement.

Do not assume a deliverable is complete merely because the code runs.
Check that the brief asks for the evidence and that the evidence is
included.

------------------------------------------------------------------------

## 10. Working method

Use this sequence for each lab:

1.  Read the complete official Evalu8 brief and rubric.
2.  Extract every requirement, constraint, deliverable, and assessment
    criterion.
3.  Update this register and mark any conflicts or missing details.
4.  Inspect the supplied starter files and expected folder structure.
5.  Create a task plan and measurement plan before implementation.
6.  Implement in small, verifiable stages.
7.  Run tests and preserve evidence as you go.
8.  Update ADRs using actual results.
9.  Complete the failure drills and post-mortems.
10. Review the final submission against the official rubric and this
    register.

### Evidence log template

  --------------------------------------------------------------------------
  Requirement/test   Command or Expected    Actual     Evidence   Status
                     method     result      result     location   
  ------------------ ---------- ----------- ---------- ---------- ----------
  Example: duplicate Pending    Counts      Pending    Pending    Not
  upload                        unchanged                         started
                                after                             
                                re-upload                         

  --------------------------------------------------------------------------

### Measurement log template

  ---------------------------------------------------------------------------------
    Dataset/event Engine    CPU limit    Memory Duration /      Peak Result/notes
           volume                         limit latency       memory 
  --------------- --------- --------- --------- ---------- --------- --------------
          Pending Pending     Pending   Pending Pending      Pending Pending

  ---------------------------------------------------------------------------------

------------------------------------------------------------------------

## 11. Official Lab 05A brief --- confirmed requirements

**Lab scenario:** Kloud Kart Promotion Analytics. Nana Adjei needs
evidence about the financial and commercial impact of promotions and a
curated history that can be queried and corrected without rebuilding
everything when requirements change.

### 11.1 Business context and data

-   Kloud Kart is a Ghana-based e-commerce retailer selling phones and
    accessories, appliances, fashion, and groceries.
-   Current volume is roughly 4,000 orders per day, up from about 2,600
    two years earlier; expected to roughly triple within a year.
-   Promotions include several two-hour flash sales each month and one
    Black Friday each year. A flash sale brings a large share of a
    normal day's traffic into its two-hour window.
-   History period: **1 October 2024 to 30 September 2026**.
-   History includes every shopper event (views, searches, cart adds,
    wishlists, purchases) and every order line, as exported by the
    storefront and order system.
-   The storefront moved to a new platform in mid-2025, so the history
    spans both platforms.
-   The generator also produces a product catalogue, marketing promotion
    calendar, and Finance correction list.
-   The cohort name is the generator seed. Use the assigned cohort to
    produce reproducible, cohort-specific history.
-   The exports intentionally contain undocumented problems. Finding,
    documenting, and proving the pipeline handles them is assessed. Some
    apparent anomalies are decoys and are actually valid.

### 11.2 Required business outputs

-   Curated, queryable history of every shopper event and order line,
    cleaned once and available for Adwoa to query with SQL.
-   For every promotion, report views, cart adds, purchases, orders, and
    revenue net of discount inside the promotion window.
-   Compare each promotion window with the same window on comparable
    ordinary days so the lift can be assessed rather than assumed.
-   Apply Finance's correction list.
-   Preserve the ability to show figures before and after corrections
    when an auditor asks.
-   Full curated-history rebuild in **under 20 minutes**, measured on
    the lab machine.
-   Reprocess one month in **under 3 minutes**, without touching other
    months.
-   Give a measured recommendation on whether distributed processing is
    needed at today's volume and at triple today's volume, and identify
    the cheaper alternative.
-   After the first working build, accommodate two requirement changes
    on existing tables without rebuilding two years of history:
    1.  Most questions now concern the last 90 days, grouped by day and
        category.
    2.  Finance wants every corrected line to record why it was
        corrected.

### 11.3 Resources and starter files

The brief names these resources:

-   `generate_history.py` --- generates the two-year export for the
    assigned cohort; `--scale` creates a small development copy.
-   `analyst_promo_report.py` --- Adwoa's original Pandas script,
    supplied as-is.
-   `docker-compose.yml` --- Jupyter, Spark 4.1 local mode, Iceberg
    runtime, Spark UI, History Server, and a 2 GB "laptop" service.
-   `spark-defaults.conf` --- configures the Iceberg catalog named
    `lake`.
-   `.env.example` --- template whose variables must be copied into a
    local `.env`.
-   `README.md` --- startup and history-generation instructions.
-   `Resources/templates.md` --- ADR, data-findings, memo, improvement,
    and measurement templates.

The brief says the instructor will tell the cohort name. Do not invent
or substitute the cohort seed.

### 11.4 Non-negotiable constraints

-   Use ordinary hardware and no cloud budget.
-   All measurements must be taken inside the provided containers with
    pinned limits:
    -   Spark: **4 CPUs and 6 GB RAM**.
    -   Pandas baseline: **2 CPUs and 2 GB RAM**.
-   Measurements taken after raising these limits do not count.
-   Use built-in DataFrame and Spark SQL functions on the hot path.
-   No Python UDFs or Pandas UDFs over shopper events or order lines.
-   Read every source with an explicit schema.
-   Do not use schema inference or schema merging on raw exports.
-   Treat raw exports as evidence: never modify, move, or delete
    generator-written files.
-   Put produced data in the Iceberg catalog `lake` or in folders you
    own.
-   Curated tables must be Apache Iceberg. Plain Parquet folders are
    permitted only for experiments, not as the queryable tables Adwoa
    uses.
-   Reconcile every raw row from exports to curated tables and record
    the reason for every row that does not pass through.
-   Back performance claims with reproducible real-run timings and Spark
    UI or History Server evidence, including stages, shuffle, spill, and
    task skew when explaining performance.
-   Secrets may be written only in the user's own `.env`; never commit
    that file.

### 11.5 Exact Lab 05A deliverables

1.  **`data_findings.md` --- data diagnosis**
    -   Every problem found.
    -   How each problem was detected.
    -   Effect on Nana's promotion numbers if it were not caught.
    -   Rank problems by danger to the business decision.
    -   Reconcile every row from exports to curated tables.
    -   List what appeared wrong but was not actually a problem.
2.  **Working pipeline**
    -   PySpark batch jobs that rebuild curated Iceberg tables end to
        end from generator output and `.env`.
    -   A command that reprocesses one month independently.
    -   The promotion-performance table requested by Nana.
    -   A table-maintenance job.
3.  **`decisions/` --- 4--6 ADRs**
    -   At minimum, decide whether distributed processing is justified
        at current volume and triple volume, tested against at least one
        single-machine alternative actually run.
    -   Decide the curated-table layout, including partitioning, file
        size, and compression.
    -   Decide how duplicates and corrections are applied.
    -   Decide how uneven task workloads are handled.
    -   Use the shared ADR template in `Resources/templates.md`.
4.  **`runtime_report.md` --- measurement report**
    -   Use the shared measurement template.
    -   Explain where and why the Pandas baseline fails.
    -   Include Pandas peak memory and largest scale it survives.
    -   Include the equivalent Spark job and Spark UI evidence.
    -   Show tuning steps for partitioning, shuffle settings, and
        Adaptive Query Execution (AQE) as before/after rows.
    -   Show file-layout experiments: file count, file size,
        compression, partitioning, runtime effect, and bytes scanned.
    -   State whether the 20-minute full rebuild and 3-minute one-month
        reprocessing targets were met.
5.  **One-page memo to Nana**
    -   Business language; no tool names.
    -   Explain what promotions actually did.
    -   Answer plainly whether she needs to pay for a cluster.
    -   Explain what Finance's corrections changed.
    -   State what could not be verified.
6.  **One improvement beyond the brief**
    -   Build it, not just propose it.
    -   Justify its value in terms of Nana, Adwoa, or the Module 5B
        pipeline that will read the tables.

### 11.6 Lab 05A incident drill and operations

Before the drill, create **`runbooks/recovery.md`** covering:

-   How to tell whether a run finished.
-   How to recover from a failed run.
-   How to re-run one month safely.
-   How to roll a table back to a known-good version.

The instructor will introduce two unannounced changes:

**Drill 1 --- interrupted Iceberg write** - A job will be stopped
part-way through a write to a curated table. - Use the table's own
history to show what state remained. - Show whether Adwoa could have
seen a half-written result. - Recover to the correct result using the
runbook. - Clean up anything left behind by the failed run.

**Drill 2 --- changed source column** - A new export with a changed
column will be placed beside the history. - The pipeline must either
handle the change correctly or stop loudly with a clear message. -
Silently producing incorrect numbers is a failure.

For each drill, create a blameless post-mortem under **`postmortems/`
within one day**, including:

-   Timeline.
-   Impact on Nana's numbers.
-   How the issue was detected.
-   What the runbook got right and wrong.
-   Contributing factors.
-   Follow-up actions actually taken.

Update `runbooks/recovery.md` with lessons from the drills.

### 11.7 Official Lab 05A rubric and weights

  ------------------------------------------------------------------------
  Criterion                                   Weight What strong evidence
                                                     must show
  --------------------- ---------------------------- ---------------------
  Analyze                                     14.26% Every real data
                                                     problem found,
                                                     quantified with
                                                     reconciling counts,
                                                     ranked by impact on
                                                     promotion numbers;
                                                     decoys recognised;
                                                     Pandas failure
                                                     supported by peak
                                                     memory and largest
                                                     successful scale;
                                                     Spark comparison
                                                     supported by UI
                                                     evidence.

  Apply / Create                              14.29% End-to-end rebuild
                                                     from exports and
                                                     `.env`; explicit
                                                     schemas; built-ins
                                                     only on hot path;
                                                     one-month
                                                     reprocessing matches
                                                     full rebuild;
                                                     measured before/after
                                                     tuning; targets met
                                                     or honestly reported.

  Apply                                       14.29% Iceberg curated
                                                     output; schema and
                                                     partition changes
                                                     applied to existing
                                                     tables without
                                                     rewriting history;
                                                     safe Finance
                                                     corrections including
                                                     awkward rows;
                                                     before/after figures
                                                     using time travel;
                                                     compaction, snapshot
                                                     expiry, and orphan
                                                     cleanup with effects
                                                     shown.

  Evaluate                                    14.29% Measured comparison
                                                     of small files,
                                                     compression, and
                                                     partitioning,
                                                     including file
                                                     counts, bytes
                                                     scanned, runtime, and
                                                     trade-offs; layout
                                                     supports Adwoa and
                                                     Module 5B.

  Evaluate                                    14.29% ADRs document
                                                     judgement calls and
                                                     consequences;
                                                     Spark/no-Spark
                                                     decision tested
                                                     against a real
                                                     single-machine
                                                     alternative at
                                                     current and triple
                                                     volume; realistic
                                                     rejected
                                                     alternatives.

  Evaluate / Create                           14.29% Actionable one-page
                                                     memo; promotion
                                                     results, cluster
                                                     recommendation,
                                                     correction impact,
                                                     unverified items, and
                                                     one justified
                                                     improvement.

  Operate                                     14.29% Runbook works or is
                                                     corrected;
                                                     interrupted write
                                                     leaves no visible
                                                     half-result; correct
                                                     recovery; schema
                                                     change caught;
                                                     specific blameless
                                                     post-mortems with
                                                     actions taken.
  ------------------------------------------------------------------------

### 11.8 Additional Iceberg operations explicitly assessed

The rubric explicitly expects evidence for:

-   Schema evolution.
-   Partition changes applied to existing tables without rewriting
    history.
-   Finance correction merges, including awkward rows.
-   Before/after correction figures demonstrated through time travel.
-   Compaction and its effect.
-   Snapshot expiration and its effect.
-   Orphan-file cleanup and its effect.

Do not treat "table writes successfully" or "time travel query works" as
sufficient evidence for these separate operations.

### 11.9 Lab 05A submission control checklist

-   [ ] `data_findings.md` exists and ranks issues by danger to Nana's
    decision.
-   [ ] Every export row is accounted for, including exclusions and
    reasons.
-   [ ] Valid-looking decoys are identified as valid with evidence.
-   [ ] End-to-end Iceberg rebuild works from generator output and
    `.env`.
-   [ ] One-month reprocessing command is documented and tested.
-   [ ] One-month result matches the corresponding month from a full
    rebuild.
-   [ ] Promotion-performance table includes all requested metrics and
    comparison windows.
-   [ ] Table-maintenance job exists and its actions are measured.
-   [ ] Four to six ADRs exist under `decisions/`.
-   [ ] `runtime_report.md` uses the supplied measurement template.
-   [ ] Pandas baseline peak memory and largest successful scale are
    measured.
-   [ ] Spark UI/History Server evidence supports performance
    explanations.
-   [ ] Tuning and file-layout experiments include before/after
    measurements.
-   [ ] Schema and partition changes are applied without rebuilding two
    years.
-   [ ] Finance correction reasons are recorded per corrected line.
-   [ ] Time travel demonstrates before/after correction values.
-   [ ] Compaction, snapshot expiry, and orphan cleanup are
    demonstrated.
-   [ ] One-page business memo contains no tool names.
-   [ ] One improvement beyond the brief is implemented and justified.
-   [ ] `runbooks/recovery.md` is prepared before the incident drill.
-   [ ] Both incident drills are completed and evidenced.
-   [ ] Both post-mortems are saved under `postmortems/` within one day.
-   [ ] Runbook is updated after the drills.
-   [ ] No raw exports were modified, moved, or deleted.
-   [ ] No secrets or `.env` files were committed.

## 12. Items still requiring official-brief verification

**Lab 05B remains unverified against its official Evalu8 brief.** Check
the following when that brief is supplied:

-   Exact business scenario, event schema, data volume, and generator
    settings.
-   Exact deliverables, filenames, directory layout, and submission
    format.
-   Exact rubric criteria and weights.
-   Exact required number and titles of ADRs.
-   Exact runbook, drill, and post-mortem requirements.
-   Exact commands, expected outputs, and performance targets.
-   Any brief-specific restrictions or additional requirements.

For Lab 05A, also inspect the supplied starter bundle and
`Resources/templates.md` before finalising implementation details. This
register captures the brief's stated requirements but does not replace
the starter README, template instructions, or instructor-provided cohort
assignment.

-   Exact performance test procedure and measurement rules.
-   Exact evidence screenshots/logs/tables required.
-   Exact runbook and post-mortem format.
-   Exact failure-drill instructions and acceptance criteria.
-   Whether the client memo has a required audience, length, or
    template.
-   Any README, AI declaration, or submission checklist requirements.
-   Any additional restrictions in the lab brief not covered by the
    Learning Path.

------------------------------------------------------------------------

## 12. Final submission readiness checklist

### Lab 05A

-   [ ] Official brief and rubric reviewed.
-   [ ] All required tasks implemented.
-   [ ] Baseline and Spark measurements captured.
-   [ ] Performance targets tested and reported honestly.
-   [ ] Spark UI evidence captured and interpreted.
-   [ ] ETL output validated and reconciled.
-   [ ] Iceberg schema evolution demonstrated.
-   [ ] Iceberg time travel demonstrated.
-   [ ] Required ADRs completed.
-   [ ] Failure drills, runbook, and post-mortems completed.
-   [ ] Client memo and documentation completed.
-   [ ] Submission structure and filenames verified.

### Lab 05B

-   [ ] Official brief and rubric reviewed.
-   [ ] Streaming pipeline implemented.
-   [ ] Explicit schema and quarantine tested.
-   [ ] Checkpoint and recovery behaviour tested.
-   [ ] Watermark and late-data behaviour tested.
-   [ ] PostgreSQL writes are idempotent.
-   [ ] Batch sentinel and business key both tested.
-   [ ] Duplicate re-upload test passed.
-   [ ] Mid-batch failure/restart test passed.
-   [ ] Event rate and freshness measured.
-   [ ] Required ADRs completed.
-   [ ] Failure drills, runbook, and post-mortems completed.
-   [ ] Client memo and documentation completed.
-   [ ] Submission structure and filenames verified.

------------------------------------------------------------------------

**Document status:** Draft working register. Update it whenever an
official brief, rubric, starter-file instruction, or lab-specific
requirement is reviewed. The official Evalu8 brief and rubric take
precedence if any detail in this draft conflicts with them.

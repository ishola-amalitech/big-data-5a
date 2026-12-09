# Kloud Kart Big Data Lab Brief

Before Kloud Kart watches its shoppers live, Nana Adjei needs to know what the last two years of promotions actually did. Her analyst's report script dies on the laptop long before it answers.

The work is not "port the script to Spark." It is finding out whether this job needs distributed processing at all, proving the answer with measurements rather than opinions, and leaving behind a curated history that can be corrected, queried and trusted after the project team leaves, on ordinary hardware with no cloud budget.

## Background

Kloud Kart is a Ghana-based e-commerce retailer selling phones and accessories, appliances, fashion and groceries. Two years of storefront activity sit on a shared drive as Parquet exports that nobody has queried end to end.

- Order volume: roughly 4,000 orders per day today, up from about 2,600 per day two years ago, and expected to roughly triple within a year.
- Promotions: several two-hour flash sales per month, plus Black Friday each year. A flash sale brings a large share of a normal day's traffic into its two-hour window.
- History period: 1 October 2024 to 30 September 2026.
  - Every shopper event (views, searches, cart adds, wishlists and purchases).
  - Every order line, as the storefront and order system exported them.
  - Both storefront platforms are represented: the storefront moved to a new platform in mid-2025.
- The live shopper pipeline (Module 5B) comes next and will read what you build. Nana has been burned by work redone from scratch and does not want a curated history that has to be rebuilt the first time something changes.

## Problem Statement

Marketing says flash sales pay for themselves. Finance says the discounts cost more than they bring in. Nana has to decide next quarter's promotion budget and wants evidence, not two confident departments.

Adwoa, her analyst, wrote a Pandas script that answers the question per promotion. It worked on a few months of data, but on the full history it is killed for running out of memory on her laptop before it prints a line. Someone has already suggested renting a cluster. Someone else says a bigger laptop would do.

Nana wants to know which, if either, is true.

She wants:

1. A curated, queryable history of every shopper event and order line, cleaned once and trusted by everyone, that Adwoa can query with SQL.
2. For every promotion:
   - Views, cart adds, purchases, orders and revenue net of discount inside its window.
   - Comparison with the same window on comparable ordinary days, so the lift is visible rather than assumed.
3. Finance's correction list applied, with the ability to show the numbers before and after the correction when an auditor asks.
4. A full rebuild of the curated history in under 20 minutes on the lab machine.
5. One month reprocessed in under 3 minutes without touching the other months.
6. A straight answer on whether Kloud Kart needs distributed processing at today's volume and at triple it, and what the cheaper alternative would have been.

Requirements move part-way through the project, as they do in practice:

- Once the first build is working, Adwoa will ask most questions about the last 90 days, grouped by day and category.
- Finance will require every corrected line to record why it was corrected.
- Both changes must be applied to the tables that already exist, without rebuilding two years of history.

## Resources Given

A `Resources` folder contains the environment and history generator:

- `generate_history.py`
  - Generates the two-year export.
  - Accepts `--scale` for a small development copy.
- `analyst_promo_report.py`
  - Adwoa's Pandas script, as is.
- `docker-compose.yml`
  - Jupyter and Spark 4.1 in local mode.
  - Iceberg runtime, Spark UI, history server and the 2 GB `laptop` service.
- `spark-defaults.conf`
  - Contains the Iceberg catalog `lake` setup.
- `.env.example`
  - Contains variables to copy into `.env`.
- `README.md`
  - Explains how to start the environment and generate the history.

You will be told which cohort to run the generator under. The cohort name is the seed, so your history is yours and reproducible.

The generator writes:

- Clickstream exports
- Order exports
- A product catalogue
- Marketing's promotion calendar
- Finance's correction list

The ADR, data-finding, memo, improvement and measurement templates are in shared `Resources/templates.md`.

The exports are messy on purpose and contain undocumented problems. Finding, documenting and proving that the pipeline handles them is graded. Not everything that looks wrong is actually wrong.

## Constraints

- **Ordinary hardware, no cloud budget:** Every measurement must be taken inside the provided containers with pinned limits:
  - Spark: 4 CPUs and 6 GB memory.
  - Pandas baseline: 2 CPUs and 2 GB memory.
  - Measurements taken with the limits raised do not count.
- **Code restrictions:**
  - Use built-in DataFrame and Spark SQL functions on the hot path.
  - Do not use Python UDFs, including Pandas UDFs, over events or order lines.
  - Read every source with an explicit schema.
  - Do not use schema inference or schema merging on raw exports.
- **Evidence and storage:**
  - Raw exports are evidence.
  - Never modify, move or delete anything the generator wrote.
  - Put everything you produce into the Iceberg catalog `lake` or your own folders.
- **Curated storage:**
  - Store the curated history as Apache Iceberg tables.
  - Plain Parquet folders are allowed only for experiments, not for tables Adwoa queries.
- **Reconciliation:**
  - Nana's numbers must reconcile.
  - Account for every raw row from the exports to the curated tables.
  - Record the reason for every row that does not make it through.
- **Secrets:**
  - Never write a secret anywhere except your own `.env`.
  - Never commit `.env`.
- **Performance evidence:**
  - Back claims about performance with results from real runs.
  - Record reproducible timings and Spark UI or history-server evidence covering stages, shuffle, spill and task skew for claims about why a job is slow or fast.

## Deliverables

### 1. Data Diagnosis

Create `data_findings.md` containing:

- Every problem found.
- How it was detected.
- Its effect on Nana's promotion numbers if not corrected.
- Problems ranked by danger to the decision.
- Reconciliation of every raw export row against the curated tables.
- Reasons for every rejected or excluded row.
- Recognition of values that looked wrong but were actually valid.

### 2. Working Pipeline

Create a working pipeline with PySpark batch jobs that:

- Rebuild the curated Iceberg tables end to end from the generator output and `.env`.
- Reprocess a single month by itself.
- Produce the promotion-performance table Nana requested.
- Maintain the curated tables.

Every source must use an explicit schema, and hot-path processing must use built-in functions only.

### 3. Decision Notes

Create 4-6 ADRs in `decisions/`, including at minimum:

- Whether distributed processing is justified at current volume and triple volume, tested against at least one single-machine alternative that was actually run.
- Curated-table layout, including partitioning, file size and compression.
- How duplicates and Finance corrections are applied.
- How uneven work across tasks is detected and handled.

### 4. Measurement Report

Create `runtime_report.md` using the shared measurement template. Include:

- Where and why the Pandas baseline fails.
- Peak memory and the largest scale it survives.
- The same job in Spark, with UI evidence.
- Partitioning, shuffle and adaptive-execution tuning as before/after rows.
- File-layout experiments comparing file count, file size, compression and partitioning.
- The effect of file-layout choices on runtime and bytes scanned.
- Whether the 20-minute and 3-minute targets held.

### 5. One-Page Memo

Create a one-page, business-language memo for Nana:

- What the promotions actually did.
- Whether she needs to pay for a cluster.
- What the corrections changed.
- What could not be verified.
- Do not use tool names.

### 6. Improvement

Build and justify one improvement beyond the brief. Explain its value to Nana, Adwoa or the Module 5B pipeline that will consume your tables.

## Incident Drill

Batch jobs fail in the middle of the night, and the person who wrote them is rarely the person who gets the call.

Before the drill, write `runbooks/recovery.md` covering:

- How to tell whether a run finished.
- How to recover from a failed run.
- How to safely re-run one month.
- How to roll a table back to a known-good version.

During the lab, the instructor will unexpectedly perform two tests:

1. **Stop a job part-way through a write to a curated table**
   - Show the table's state from its own history.
   - Show whether Adwoa could have seen a half-written result.
   - Recover the correct result using the runbook.
   - Clean up any files left behind by the failed run.
2. **Change a column in a new export dropped beside the history**
   - The pipeline must handle the change correctly or stop loudly with a clear message.
   - Silently producing wrong numbers is a failure.

For each drill, create a blameless post-mortem in `postmortems/` within one day. Each post-mortem must include:

- Timeline
- Impact on Nana's numbers
- How it was detected
- What the runbook got right and wrong
- Contributing factors
- Follow-up actions taken

Update the runbook with what you learn.

## Rubric

| Criterion | What's assessed | Weight |
|---|---|---:|
| **Analyze** | **Data diagnosis and the single-machine failure:** Find every real problem, quantify reconciling counts and rank it by effect on the promotion decision. Recognize decoys. Explain the Pandas failure with measured peak memory and the largest surviving scale. Compare it with Spark using UI evidence for stages, shuffle, spill and skew rather than assertion. | 14.26% |
| **Apply / Create** | **Batch-pipeline quality:** Rebuild end to end from the exports and `.env`. Use explicit schemas and built-in functions on the hot path. Verify that single-month reprocessing matches a full rebuild. Show partition, shuffle and adaptive-execution tuning as measured before/after steps. Meet both runtime targets or report honestly that they were missed. | 14.29% |
| **Apply** | **Open-table-format operations:** Use Iceberg. Apply mid-lab schema and partition changes to existing tables without rewriting history. Merge Finance corrections safely, including awkward rows. Show before/after figures through time travel. Run compaction, snapshot expiry and orphan cleanup, and show their effect. | 14.29% |
| **Evaluate** | **File layout:** Compare small files, compression and partitioning with real measurements of file count, bytes scanned and runtime. Choose a layout that matches Adwoa's and Module 5B's query patterns and state the trade-offs. | 14.29% |
| **Evaluate** | **Quality of reasoning:** ADRs must name every judgment call, make and defend a decision, and state the cost if it is wrong. Test the case for or against distributed processing against a single-machine alternative actually run at today's volume and triple volume. Rejected alternatives must be real options. | 14.29% |
| **Evaluate / Create** | **Quality of client-facing work:** Write a memo Nana can act on without a follow-up meeting. State what the promotions did, answer the cluster question plainly, describe the corrections, identify unverified work and build one justified improvement. | 14.29% |
| **Operate** | **Incident drills, runbook and post-mortems:** Make the runbook work under pressure or fix it where it does not. Leave no visible half-result after a killed job and recover the correct numbers. Catch changed columns instead of absorbing them. Write blameless, specific post-mortems ending in follow-up actions that were completed. | 14.29% |

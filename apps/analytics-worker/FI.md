# Financial intelligence, definition version 2

`intelligence::evaluate` reads a caller-authorized snapshot using fixed DataFusion projections. The result carries tenant and mode, query and snapshot IDs, as-of, completeness, source definition version and FI definition version. All amounts are INR minor units. Adding monetary values uses checked integers. Rates are integer basis points rounded down. Recommendations carry observations for human review.

## Snapshot and cohort contract

Pass a tenant/mode scope from authenticated session context and an immutable, published snapshot. Role checks, minting snapshot IDs, quota selection, and delivery belong to the adapter. A present dataset with no parts is a known empty source. An omitted dataset is unavailable. Descriptive observations from partial snapshots retain the partial marker. Routing, anomaly flags and recovery require a complete view. A malformed source, missing bytes, crossed tenant/mode or mismatched policy evidence fails closed. The suite shares a deadline and cumulative projected row and decoded-byte budgets across the fixed projections. FI consumes bounded Arrow batches inside the query worker. Public SQL results still use Arrow IPC. DataFusion's existing memory limits remain in force.

All timestamps are UTC microseconds. Current and immediately preceding baseline windows are equally sized, half-open intervals. The current window's end must be at or before the snapshot watermark. Intent, attempt and refund slices use the latest revision's `updated_at`. Settlement uses `created_at`. Evidence claims use immutable `claimed_at`. These are revision or claim cohorts. Creation, dispatch, transition timing and maturity-adjusted conversion require different source fields.

## Engine rules

| Engine | Metric and decision rules |
| --- | --- |
| FI-01 Payment Analytics | Count latest intent states and attempt states separately. Attempts split by rail, provider and account within the tenant/mode. Count each order touched in the window once, and count it as paid if any visible intent is paid. Report ambiguous orders separately and sum paid-order face value only for orders with one visible intent. Claim volume and signed amount come from exported payment claim rows. Successful refund amounts are separate. The current exporter uses one label for payment claims, including excess-credit evidence. Gross captured volume and failure-reason breakdown are unavailable. |
| FI-02 Intelligent Routing | Recommend for a fresh checkout with a complete snapshot younger than 15 minutes and a cohort ending less than 24 hours ago. Apply existing V1 eligibility, including tenant/mode, authenticated inquiry, enabled status, method/currency/amount, fee policy and health freshness. Require at least two eligible candidates and evidence for every candidate. Compare the same rail, account and exact order amount. Require at least 30 terminal samples per route, measured latency on every terminal sample, and at most 20% unresolved outcomes among terminal and unresolved attempts. Reused operation IDs or repeat observations for one provider/account/order withhold the recommendation. |
| FI-03 Reconciliation Intelligence | Summarize all 13 upstream case outcomes. Analyze already-allocated comparisons on payment-to-provider and settlement-to-bank legs. Report exact signed and absolute observed-minus-expected variance, missing observations, unexpected observations, and replay counts. |
| FI-04 Anomaly Detection | Compare claim count, successful refund count and amount, terminal attempt failure share, and terminal settlement failure share. Percentage changes in volume require a nonzero baseline and at least the configured baseline sample. Rate changes require that sample in both windows. The tenant threshold also sets a minimum relative volume change, rate delta, and absolute change in refund or fee amounts. Count changes must move by at least one fifth of the minimum sample. The fee signal uses FI-06 fee totals before tax. Replay in either comparison window suppresses the fee signal. Flags are review leads. |
| FI-05 Revenue Recovery | Require a complete snapshot younger than 15 minutes, intent/attempt/claim/refund datasets, and snapshot-bound consent and open-order expiry evidence. Include only in-window, unpaid or failed orders with positive face value. A failed intent needs a matching failed attempt. Suppress ambiguous orders, reused attempt operations, any unresolved or successful attempt, any claim or refund record, and committed or reserved refunds. Return consented order IDs and an exact eligible face-value ceiling. A projected recovery amount requires a separately validated model. |
| FI-06 Processing Cost Intelligence | Report processed value, observed fees, taxes, total cost, net after processing and effective cost basis points by rail, provider account and fee schedule version. Exclude every row for a duplicated operation within its provider/account namespace. Observed figures describe the exported cohort. Counterfactual pricing and conversion impact require historical fee schedules and eligible alternative routes. |
| FI-07 Settlement Intelligence | Report expected value by provider for the creation cohort. Where actual observations exist, report provider and bank values separately, two signed variance measures, gross-to-net, overdue exposure and delay buckets. Missing observations and a paid status without bank evidence have separate counts. |

### Routing evidence and score

The adapter may supply snapshot-bound final outcome latency in milliseconds keyed by attempt ID. Each measurement must belong to that attempt's dispatch-to-final-outcome interval. Missing measurements return an unavailable recommendation and leave V1 rules in force. The success ratio describes observed terminal states in the measured cohort. It carries no causal or forward-looking claim. Confidence is `Sampled` at 30 terminal observations and `Strong` at 100.

Version 1 weights are 60% terminal success share, 25% normalized current fee, and 15% normalized mean latency. The fee score is 10,000 less the fee-to-order ratio, capped at 10,000. The latency score is 10,000 less the ratio of mean milliseconds to 5,000, capped at 10,000. Highest score wins, then provider and account in lexical order. Reasons carry raw samples, unresolved count, success basis points, fee and fee schedule version, mean latency and confidence. Validity ends at the earliest order expiry, route health expiry, cohort expiry or snapshot freshness deadline. Any future operational use must go through the current V1 checks. Recovery outputs do not contact customers or initiate charges.

## Synthetic finance source contracts

Existing version 1 schemas stay compatible. These additive datasets use version 1 Arrow schemas and the existing scoped Parquet manifests. They are accepted in test mode. Antigravity's adapter must publish each dataset with the source completeness and watermark that cover its evidence. An absent table yields `DatasetMissing`. A present empty table declares zero source rows. FI-03, FI-06 and FI-07 withhold results from partial snapshots. Every source uses `tenant_id`, `mode`, INR and UTC microseconds. Monetary columns are exact Decimal128(28,0) minor units. The fixed schemas enumerate fields, types and nullability in `src/schema.rs`.

- **FI-03 case outcomes** use `fact_recon_case.opened_at` and the 13 labels defined in the PRD. Each case counts once. Amounts on duplicate and invalid-source cases are omitted from variance. Case-level totals describe cases and can overlap across cases.
- **FI-03 allocated comparisons** use `fact_recon_comparison.recorded_at` for the cohort, with legs `PAYMENT_TO_PROVIDER` and `SETTLEMENT_TO_BANK`. `comparison_id` identifies an already-allocated comparison within a leg/provider/account. `observed_ref` identifies one allocated observed contribution in that namespace. An observation requires an amount, reference and time together. It cannot occur after recording. An expected value with no observation is open through its due instant, missing after due, or undated if the due date is absent. An observed value without expected goes to unexpected observation. Paired amounts are compared exactly. Variance takes precedence over late equality. Duplicate comparison IDs or observed references quarantine their rows even across cohort windows.
- **FI-06 posted processing costs** use `fact_processing_cost.recorded_at`. One row represents observed processing charges for one operation within a provider/account. It carries a positive processed amount, separate fee and tax, rail, and the fee schedule version. Total cost is fee plus tax. Net is processed less total cost and can be negative. Effective basis points are total cost divided by processed amount, rounded down after multiplying by 10,000. The ratio is unavailable for an empty denominator.
- **FI-07 settlement observations** join `fact_settlement_observation.settlement_id` to the authorized `fact_settlement` row. The base `amount_minor` is expected net for this contract. An observation is recorded at or after creation. Actual credit is a positive amount paired with a bank-account-scoped reference and credit time between creation and recording. `credit_ref` identifies an allocated bank credit. Multiple rows per settlement or repeated allocated credits within a bank account are excluded. Any gross/fee/tax breakdown is all-present or all-absent, with gross less fee and tax equal to expected net. Provider reports are independent of bank credits. Paired variance is bank less expected or bank less provider. Missing observation rows and paid statuses without bank evidence are counted separately from outstanding exposure. Delay is measured from due time to credit, or from due time to snapshot as-of for outstanding observations. Buckets are on-time, up to one day, up to seven days, and over seven days. An undated row contributes no delay bucket.

The comparison and settlement contracts consume upstream allocations. Settlement splitting, reconciliation case decisions, ledger posting, and bank evidence verification belong to their authoritative modules. The analytical outputs carry no operational permissions.

## Reproduce the synthetic baseline

```sh
cargo run --locked --release -p analytics-worker --example fi_baseline -- 100000 1000000
```

The fixed generator uses equal numbers of intent, attempt, claim and refund rows. It asserts independently expected exact totals, route ranking, a failure-rate shift and one eligible order on each run. Query latency includes in-memory Parquet validation, DataFusion projections and FI calculations. The workload keeps the previous four source datasets for a like-for-like projection comparison. Finance fixture tests exercise the newer sources separately. The first evaluation uses already-encoded in-memory files. Seven subsequent evaluations report p50 and nearest-rank p95. PostgreSQL, object storage and delivery are outside these timings.

Version 1 baseline on ARM64 macOS using Rust 1.100.1 and the release profile. Peak RSS is for fixture generation plus all evaluations, measured separately for each row count with Python's `resource.getrusage(resource.RUSAGE_CHILDREN)` after running the compiled example.

| Total source rows | Parquet bytes | Generate and encode | First evaluation | Warm p50 | Warm p95 | Peak RSS |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 24,594,057 | 260 ms | 151 ms | 127 ms | 136 ms | 100.0 MiB |
| 1,000,000 | 245,914,575 | 2,571 ms | 1,545 ms | 1,483 ms | 1,584 ms | 750.3 MiB |

### Version 2 projection benchmark

The same four-source fixture and release build settings after switching FI to in-process Arrow batch consumption.

| Total source rows | Parquet bytes | Generate and encode | First evaluation | Warm p50 | Warm p95 | Peak RSS |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 24,594,057 | 252 ms | 133 ms | 116 ms | 118 ms | 94.4 MiB |
| 1,000,000 | 245,914,575 | 2,400 ms | 1,374 ms | 1,281 ms | 1,432 ms | 577.3 MiB |

Peak RSS fell about 23% at 1M rows, including fixture generation and all evaluations. Every run asserted the same independent exact totals and advisory outcomes as version 1. The new finance engines use independent synthetic expected-result tests.

PostgreSQL comparison requires an available local or CI database. The sandbox denied PostgreSQL shared memory and Docker socket access during this run. The 10M profile uses larger parts and a 10 GiB application memory budget. Run it on a host with sufficient available memory using `cargo run --locked --release -p analytics-worker --example fi_baseline -- 10000000`. The 16 GiB machine had about 5.6–7.0 GiB free during verification, so the 10M run was deferred.

# Financial intelligence, definition version 1

`intelligence::evaluate` reads a caller-authorized snapshot using fixed DataFusion projections. The result carries tenant and mode, query and snapshot IDs, as-of, completeness, source definition version and FI definition version. All amounts are INR minor units. Adding monetary values uses checked integers. Rates are integer basis points rounded down. Recommendations carry observations for human review.

## Snapshot and cohort contract

Pass a tenant/mode scope from authenticated session context and an immutable, published snapshot. Role checks, minting snapshot IDs, quota selection, and delivery belong to the adapter. A present dataset with no parts is a known empty source. An omitted dataset is unavailable. Descriptive observations from partial snapshots retain the partial marker. Routing, anomaly flags and recovery require a complete view. A malformed source, missing bytes, crossed tenant/mode or mismatched policy evidence fails closed. The suite shares a deadline and cumulative projected row and IPC-byte budgets across the fixed projections. DataFusion's existing memory limits remain in force.

All timestamps are UTC microseconds. Current and immediately preceding baseline windows are equally sized, half-open intervals. The current window's end must be at or before the snapshot watermark. Intent, attempt and refund slices use the latest revision's `updated_at`. Settlement uses `created_at`. Evidence claims use immutable `claimed_at`. These are revision or claim cohorts. Creation, dispatch, transition timing and maturity-adjusted conversion require different source fields.

## Engine rules

| Engine | Metric and decision rules |
| --- | --- |
| FI-01 Payment Analytics | Count latest intent states and attempt states separately. Attempts split by rail, provider and account within the tenant/mode. Count each order touched in the window once, and count it as paid if any visible intent is paid. Report ambiguous orders separately and sum paid-order face value only for orders with one visible intent. Claim volume and signed amount come from exported payment claim rows. Successful refund amounts are separate. The current exporter uses one label for payment claims, including excess-credit evidence. Gross captured volume and failure-reason breakdown are unavailable. |
| FI-02 Intelligent Routing | Recommend for a fresh checkout with a complete snapshot younger than 15 minutes and a cohort ending less than 24 hours ago. Apply existing V1 eligibility, including tenant/mode, authenticated inquiry, enabled status, method/currency/amount, fee policy and health freshness. Require at least two eligible candidates and evidence for every candidate. Compare the same rail, account and exact order amount. Require at least 30 terminal samples per route, measured latency on every terminal sample, and at most 20% unresolved outcomes among terminal and unresolved attempts. Reused operation IDs or repeat observations for one provider/account/order withhold the recommendation. |
| FI-04 Anomaly Detection | Compare claim count, successful refund count and amount, terminal attempt failure share, and terminal settlement failure share. Percentage changes in volume require a nonzero baseline and at least the configured baseline sample. Rate changes require that sample in both windows. The tenant threshold also sets a minimum relative volume change, rate delta, and absolute refund-amount change. Count changes must move by at least one fifth of the minimum sample. Fee signals require a source with observed fees. Flags are review leads. |
| FI-05 Revenue Recovery | Require a complete snapshot younger than 15 minutes, intent/attempt/claim/refund datasets, and snapshot-bound consent and open-order expiry evidence. Include only in-window, unpaid or failed orders with positive face value. A failed intent needs a matching failed attempt. Suppress ambiguous orders, reused attempt operations, any unresolved or successful attempt, any claim or refund record, and committed or reserved refunds. Return consented order IDs and an exact eligible face-value ceiling. A projected recovery amount requires a separately validated model. |

### Routing evidence and score

The adapter may supply snapshot-bound final outcome latency in milliseconds keyed by attempt ID. Each measurement must belong to that attempt's dispatch-to-final-outcome interval. Missing measurements return an unavailable recommendation and leave V1 rules in force. The success ratio describes observed terminal states in the measured cohort. It carries no causal or forward-looking claim. Confidence is `Sampled` at 30 terminal observations and `Strong` at 100.

Version 1 weights are 60% terminal success share, 25% normalized current fee, and 15% normalized mean latency. The fee score is 10,000 less the fee-to-order ratio, capped at 10,000. The latency score is 10,000 less the ratio of mean milliseconds to 5,000, capped at 10,000. Highest score wins, then provider and account in lexical order. Reasons carry raw samples, unresolved count, success basis points, fee and fee schedule version, mean latency and confidence. Validity ends at the earliest order expiry, route health expiry, cohort expiry or snapshot freshness deadline. Any future operational use must go through the current V1 checks. Recovery outputs do not contact customers or initiate charges.

## Reproduce the synthetic baseline

```sh
cargo run --locked --release -p analytics-worker --example fi_baseline -- 100000 1000000
```

The fixed generator uses equal numbers of intent, attempt, claim and refund rows. It asserts independently expected exact totals, route ranking, a failure-rate shift and one eligible order on each run. Query latency includes in-memory Parquet validation, DataFusion projections, IPC handling and FI calculations. The first evaluation uses already-encoded in-memory files. Seven subsequent evaluations report p50 and nearest-rank p95. PostgreSQL, object storage and delivery are outside these timings.

Measured on ARM64 macOS using Rust 1.100.1 and the release profile. Peak RSS is for fixture generation plus all evaluations, measured separately for each row count with Python's `resource.getrusage(resource.RUSAGE_CHILDREN)` after running the compiled example.

| Total source rows | Parquet bytes | Generate and encode | First evaluation | Warm p50 | Warm p95 | Peak RSS |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 24,594,057 | 260 ms | 151 ms | 127 ms | 136 ms | 100.0 MiB |
| 1,000,000 | 245,914,575 | 2,571 ms | 1,545 ms | 1,483 ms | 1,584 ms | 750.3 MiB |

The PostgreSQL comparison and 10M-row run remain part of the wider G2-I5 release gate. This run used the independent synthetic reference totals in the example.

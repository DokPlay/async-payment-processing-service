# ADR-0002: Evolving the Transactional Outbox toward WAL/CDC

**English** | [Русский](0002-outbox-evolution.md)

- Status: **Proposed**
- Date: 2026-07-12
- Decision scope: the path for publishing committed payment events from PostgreSQL to RabbitMQ

## Context

The current project contract explicitly requires:

- `payments` and `outbox` tables;
- a Transactional Outbox;
- RabbitMQ;
- exactly four long-running Compose services: `postgres`, `rabbitmq`, `api`, and `consumer`.

The current implementation atomically writes the payment and its outbox event in a single
PostgreSQL transaction. A relay running as a separate task inside the consumer process selects
pending rows with `FOR UPDATE SKIP LOCKED`, publishes a persistent RabbitMQ message with a
publisher confirm, and records `published_at` only after receiving that confirmation. The event ID
is stable. Consequently, a failure after the confirm but before the database update creates an
acceptable duplicate rather than a hidden loss.

A new research document proposes eliminating the table and instead invoking transactional
`pg_logical_emit_message`, reading the logical decoding stream through Debezium, and forwarding
messages directly to RabbitMQ. The approach is technically viable, but it changes the acceptance
contract, adds a runtime component, and shifts operational risks from polling and table maintenance
to replication slots, WAL retention, connector offsets, and CDC recovery.

## Decision at the current stage

1. Retain the table-backed Transactional Outbox for the current version and its acceptance.
2. Do not add Debezium to the mandatory four-service Compose deployment.
3. Do not perform a dual write of "commit to PostgreSQL, then publish to RabbitMQ" without a
   transactional boundary.
4. First bound the lifecycle of already-published outbox rows:
   - never delete rows where `published_at IS NULL`;
   - agree on an audit and disaster-recovery window;
   - delete published rows in small batches;
   - measure pending count, oldest pending age, published table/index size, and cleanup failures.
5. Keep WAL/CDC as a version 2 candidate. Migration is permitted only after satisfying this ADR's
   exit criteria and accepting a separate final ADR.

This ADR has **Proposed** status: it defines a validation plan but does not authorize a production
cutover.

## Considered version 2 architecture

The candidate path is as follows:

1. In the same transaction in which it creates a payment, the API invokes
   `pg_logical_emit_message(true, prefix, content)`.
2. The payload contains a versioned event envelope, a stable event ID, the payment ID, event type,
   occurred-at timestamp, and safe technical headers, including W3C Trace Context.
3. A Debezium PostgreSQL Connector using `pgoutput` reads committed logical messages from a
   dedicated replication slot. Messages from rolled-back transactions do not enter the stream.
4. Debezium's built-in logical message content decoder transforms the content. A custom SMT is
   added only if the built-in configuration cannot produce the approved envelope and routing.
5. The Debezium Server RabbitMQ sink publishes to an isolated exchange with publisher-side
   delivery guarantees compatible with the target operating environment.
6. The existing consumer retains the at-least-once model, stable IDs, terminal checkpoints,
   retries, and deduplication. CDC does not turn a distributed flow into exactly-once delivery.

Kafka is not a mandatory part of this candidate because Debezium Server provides a RabbitMQ sink.
Debezium itself nevertheless becomes an additional managed service.

## Benchmark prerequisites

The following inputs must be fixed before the comparison rather than selected after seeing the
results:

- target workload: average and peak POST request rates, burst profile, payload distribution, and
  the share of duplicate idempotency requests;
- SLOs: p95/p99 API commit latency, permitted outbox-to-RabbitMQ publish latency, and recovery
  time;
- resource budgets for PostgreSQL, RabbitMQ, and the connector;
- an acceptable audit window for published events;
- a policy for the maximum volume of retained WAL and corresponding alarm thresholds;
- identical PostgreSQL and RabbitMQ versions, identical schemas and payloads, and the same
  hardware class;
- statistical significance criteria and steady-state run duration;
- an accountable operator for Debezium and the replication slot, together with an approved
  runbook.

If these inputs have not been approved, the benchmark is considered research rather than a basis
for architectural migration.

## Benchmark plan

### Compared variants

- **A — baseline:** the current outbox table, pending-row index, batched relay, `SKIP LOCKED`,
  publisher confirms, and bounded retention of published rows;
- **B — candidate:** a transactional logical message, replication slot, Debezium Server, and
  RabbitMQ sink;
- **C — tuned baseline:** variant A after tuning batch size, polling cadence, the index, and
  cleanup. This variant prevents WAL/CDC from being compared with a deliberately untuned system.

### Load profiles

Each variant runs the same scenarios:

1. warm-up until cache and connection conditions stabilize;
2. steady state at the target load;
3. the agreed peak and burst;
4. RabbitMQ unavailable and then restored;
5. the relay or Debezium stopped and then restored;
6. PostgreSQL restart or failover within the capabilities of the test environment;
7. an extended consumer outage that accumulates a backlog;
8. a schema or event-envelope upgrade with a backward-compatible consumer;
9. clean shutdown and unclean process termination at critical checkpoints.

### Measured indicators

**API and end-to-end**

- p50/p95/p99 latency from the beginning of POST processing to the PostgreSQL commit;
- p50/p95/p99 latency from the commit to the RabbitMQ confirm;
- sustained throughput and error rate;
- age of the oldest committed event that has not yet been published;
- time required to drain the backlog after recovery.

**PostgreSQL**

- CPU, I/O, fsync activity, buffer hit ratio, and connection count;
- WAL bytes per committed event and the overall WAL generation rate;
- outbox table/index size, dead tuples, autovacuum work, and cleanup duration for the baseline;
- replication slot lag, retained WAL bytes, confirmed/restart LSN, and slot invalidation for the
  candidate;
- lock waits and transaction duration.

**RabbitMQ and connector**

- publish-confirm latency, NACK/return rate, queue depth, and redelivery count;
- Debezium source lag, connector restarts, offset-checkpoint age, and sink errors;
- duplicates by event ID, ordering violations for the same aggregate/payment, and malformed
  envelopes;
- recovery time after a RabbitMQ, connector, or PostgreSQL interruption.

**Operational cost**

- number of new runtime components and credentials;
- required alerts, dashboards, backup/restore procedures, and upgrade procedures;
- diagnosis and recovery time when following the runbook;
- storage amplification of the baseline table compared with the candidate's retained WAL and
  offset state.

## Fault matrix and correctness criteria

Migration is prohibited unless the candidate passes every scenario:

| Failure/boundary | Required observable property |
|---|---|
| Transaction commit | Every committed payment creates exactly one logical event ID before permissible transport duplicates. |
| Transaction rollback | No message from a rolled-back transaction reaches the production exchange. |
| Connector restart before/after an offset checkpoint | No committed event is lost; a possible duplicate has the same event ID. |
| RabbitMQ unavailable | API commits do not depend on the broker; the backlog is visible and is delivered after recovery. |
| Failure after RabbitMQ acceptance but before the connector checkpoint | The existing idempotent consumer/checkpoint suppresses the duplicate. |
| Replication slot lag approaches the WAL budget | An early alert and a tested operator action occur before continuation can be lost. |
| A required WAL segment is lost or the slot is invalidated | A tested rebuild/reconciliation path exists; silent resume is forbidden. |
| Schema/event version changes | The old consumer either reads the envelope correctly or the compatibility gate blocks the change. |
| PostgreSQL backup/restore or failover | Slot/offset ownership and reconciliation are documented and tested. |
| Target exchange/route is incorrect | The publish failure is visible; the event is not declared delivered without a confirmed sink outcome. |

Across all scenarios, the number of lost committed events must be **zero**. Duplicates are allowed
only with the original stable event ID and must be processed without repeating the business effect.

## Exit criteria for migrating from a table to WAL/CDC

A final ADR may accept WAL/CDC only when all of the following conditions are satisfied
simultaneously:

1. The product and architecture owners have provided written authorization to remove the
   mandatory outbox table and add a fifth runtime service, or Debezium is provided as an external
   platform capability.
2. Under the measured target and peak workload, the baseline still violates the approved publish-
   latency SLO or PostgreSQL resource budget after retention and tuning; the problem is
   reproducible and cannot reasonably be solved by tuning batches, indexes, or polling.
3. The candidate passes the complete fault matrix with zero lost committed events and no
   publication of events from rolled-back transactions.
4. API p99 commit latency does not regress beyond the pre-approved regression budget.
5. The candidate meets the approved publish-latency, recovery-time, and resource budgets, and its
   improvement over the tuned baseline is statistically significant and operationally material.
6. WAL/slot-lag alerts, a hard storage budget, and escalation before the dangerous threshold are
   in place; slot invalidation, rebuild, and event reconciliation have been tested.
7. A Debezium owner has been assigned, and runbooks have been prepared for upgrades, credential
   rotation, backup/restore, incidents, and capacity management.
8. The event envelope, routing, schema compatibility, trace propagation, and PII/redaction have
   passed security and architecture review.
9. Shadow/canary comparison has found no losses, unexplained payload discrepancies, or ordering
   violations.
10. Rollback to the table-backed path has been tested without loss or duplicate business effects.

If any condition is unmet, the table-backed Outbox remains the production architecture.

## Safe validation and migration plan

### Phase 0 — strengthen the baseline

- bounded retention of published rows is already implemented; retain its regression and
  integration tests and revise the retention window based on operating data;
- add backlog, table-size, and oldest-event metrics and alerts;
- establish the SLOs and target workload;
- run the tuned-baseline benchmark.

### Phase 1 — isolated shadow stream

- add logical-message emission to the same database transaction without disabling the table;
- publish the candidate stream only to an isolated shadow exchange with no production consumers;
- use the same semantic event ID for comparison, while preventing the shadow route from reaching
  the business handler;
- compare committed payments, outbox rows, and shadow events using a reconciliation job.

### Phase 2 — canary

- enable the candidate route only for a small, deterministic share of events;
- prevent simultaneous production delivery of the same event ID through both paths;
- retain the table-backed path and its data for the agreed rollback window;
- stop the canary automatically upon a loss, a lag/WAL alarm, a schema mismatch, or an SLO
  regression.

### Phase 3 — controlled cutover

- stop assigning new events to the baseline at a controlled point;
- wait for both paths to drain and reconcile;
- switch routing atomically according to the approved runbook;
- retain the reversible table-backed path and monitoring throughout the rollback window.

### Phase 4 — cleanup

- remove the legacy relay/write path only after signed acceptance;
- remove replication and shadow artifacts that are no longer required;
- update the public MVP contract, ADR-0001, runbooks, threat model, and disaster-recovery
  documentation.

## Alternatives

### Retain the Outbox table permanently

This is an acceptable and preferred option when the tuned baseline remains within the SLO and
resource budget. It has fewer moving parts and better fits the current team and MVP contract.

### Debezium Outbox Event Router over the table

This retains the table and replaces the custom relay with a CDC connector. It may help standardize
the platform, but it does not eliminate table retention and still adds connector and replication-
slot operations. If the organization already operates Debezium, this option is evaluated with the
same benchmark.

### Direct publish after the database commit

Rejected: a crash between commit and publish loses the event, while publishing before the commit
can announce data that is subsequently rolled back.

### PostgreSQL + RabbitMQ two-phase transaction

Rejected for this project: RabbitMQ and the application stack do not provide a simple shared XA
contract, and the operational complexity is disproportionate to the task.

### PostgreSQL `LISTEN/NOTIFY`

Rejected as a durable event transport: a notification does not replace a persisted backlog for a
disconnected consumer.

## Consequences of the decision

Positive:

- the current acceptance contract and four services remain unchanged;
- proven failure-path guarantees are not replaced by a hypothesis;
- WAL/CDC receives an objective benchmark and exit criteria;
- the immediate risk of outbox growth is addressed with a simpler retention mechanism.

Negative:

- the baseline continues polling and retaining published rows until cleanup;
- retention is already implemented and requires ongoing maintenance; table-size monitoring,
  alerts, and capacity planning still need to be introduced;
- a potential migration will require a temporary dual shadow path and additional infrastructure.

## Primary sources

- [PostgreSQL: `pg_logical_emit_message`](https://www.postgresql.org/docs/current/functions-admin.html)
- [PostgreSQL: replication slots, `max_slot_wal_keep_size`, and WAL retention](https://www.postgresql.org/docs/current/warm-standby.html)
- [Debezium PostgreSQL Connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [Debezium logical message content decoder](https://debezium.io/documentation/reference/3.4/transformations/decode-logical-decoding-message-content.html)
- [Debezium Server and RabbitMQ sink](https://debezium.io/documentation/reference/stable/operations/debezium-server.html)
- [RabbitMQ publisher confirms](https://www.rabbitmq.com/docs/confirms)

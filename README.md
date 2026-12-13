# ⚡ Serverless Event-Driven Patterns — a Duplicate-Delivery Study

![AWS](https://img.shields.io/badge/AWS-Serverless-orange?style=flat-square&logo=amazon-aws)
![Lambda](https://img.shields.io/badge/Lambda-Python%203.12-blue?style=flat-square&logo=awslambda)
![Pattern](https://img.shields.io/badge/Pattern-Event--Driven-purple?style=flat-square)
![Type](https://img.shields.io/badge/Type-Mini--research-green?style=flat-square)

> **TL;DR** — Queues like Amazon SQS promise to deliver every message *at least once*, which in plain words means: "we would rather hand you the same parcel twice than lose it." For payments that is dangerous twice over — a duplicate can charge a customer twice, and the obvious fix (remember every order ID before processing) quietly *loses* orders whose first attempt fails. This study simulates 10,000 orders under duplicate-heavy traffic and shows the design that gets both numbers to zero: **claim → process → mark completed, and release the claim on failure**, plus partial batch responses.

## 1. Research question

When a queue delivers messages at-least-once, which consumer design avoids **both** failure modes at the same time?

1. **Double-processing** — the same order charged twice because it was delivered twice.
2. **Silent loss** — an order never charged because its first attempt failed and the retry was mistaken for a duplicate.

Think of a restaurant kitchen with order tickets. The waiter sometimes pins the same ticket twice (duplicate delivery). A cook with no memory cooks it twice. A cook who crosses out every ticket the moment they *pick it up* never cooks a dish they dropped halfway — the re-pinned ticket looks "already done". The fix is to cross out the ticket only when the dish is served, and to un-cross it if you drop the pan.

## 2. Background

- **At-least-once delivery** is the default for SQS standard queues and most event sources. Exactly-once delivery across a network is not something a queue can honestly promise; the consumer must make *processing* idempotent instead.
- **Idempotent** means: doing it twice has the same effect as doing it once — like pressing an elevator button that is already lit.
- **Partial batch response** (`ReportBatchItemFailures`) lets a Lambda tell SQS exactly which messages in a batch failed, so only those are redelivered — instead of the whole batch of 10 going back into the queue because one message was bad.

## 3. Architecture

![Serverless event-driven architecture](architecture.svg)

An order event flows through the system:

1. **Ingest** — API Gateway (sync orders), S3 (file drops), or a partner webhook.
2. **Route** — EventBridge bus applies rules: `order.created` → payment, `order.created` → fulfillment (fan-out: one event, many independent listeners).
3. **Process** — Lambda functions scale from 0 upward in seconds; SQS queues absorb bursts like a waiting room absorbs a crowd.
4. **Persist** — DynamoDB (hot state, single-digit ms), S3 (cold/archive), DynamoDB Streams feeding a read model.
5. **Observe** — CloudWatch metrics/alarms, traces, and a dead-letter queue (DLQ — the "undeliverable mail" bin) per queue so poison messages never vanish silently.

### When serverless wins

| | AWS Lambda | AWS Fargate | EC2 / Auto Scaling |
|---|---|---|---|
| Billing granularity | Per-ms of execution | Per-second vCPU/RAM | Per-second instance |
| Scale to zero | ✅ Yes | ❌ Min 1 task | ❌ Min 1 instance |
| Cold starts | Yes (mitigate: SnapStart, provisioned concurrency) | None | None |
| Max execution time | 15 min | No limit | No limit |
| Best for | Event handlers, APIs, ETL bursts | Long-running services, batch jobs | Stateful apps, special hardware |
| Ops burden | Lowest | Medium | Highest |

**Rule of thumb:** if it responds to events and finishes in under 15 minutes, start with Lambda. Move up the stack only when Lambda's constraints actually bite.

### Event routing patterns

| Pattern | Use when | AWS building block |
|---|---|---|
| Point-to-point | One producer, one consumer | SQS queue → Lambda |
| Fan-out | One event, many independent consumers | SNS topic / EventBridge bus |
| Choreography | Services react to shared events, no orchestrator | EventBridge rules + DynamoDB Streams |
| Orchestration | Strict ordering, retries, compensation | Step Functions workflows |
| Request–reply | Synchronous response needed | API Gateway → Lambda (or ALB) |

## 4. Method

[`simulate_duplicates.py`](simulate_duplicates.py) models the queue and three consumer designs (deterministic, fixed seed — rerun it and you get the same numbers):

- **Traffic:** 10,000 orders, 5% extra duplicate deliveries (10,500 deliveries total), 2% of processing attempts fail transiently; failed messages are redelivered up to 3 attempts, then dead-lettered.
- **A. Naive** — process every delivery, remember nothing.
- **B. Claim-first** — write the order ID to the idempotency store *before* processing; skip anything already seen. (This is what the first version of this repo's `handler.py` did.)
- **C. Claim + release** — claim before processing, mark `COMPLETED` only after success, and *delete the claim* on failure so the retry runs. (The current [`handler.py`](handler.py).)

## 5. Findings

```text
orders=10000 deliveries=10500 duplicate_rate=5% failure_rate=2%
design                 double-charged  never charged
A naive                           489              0
B claim-first                       0            183
C claim + release                   0              0

batches with >=1 failure: 199 of 1000
redeliveries, whole-batch retry : 1990
redeliveries, partial batch     : 199
```

| Design | Double-charged | Never charged | Reading |
|---|---:|---:|---|
| A. Naive | 489 (4.9%) | 0 | Duplicates go straight through to the customer. |
| B. Claim-first | 0 | 183 (1.8%) | No doubles — but every order whose first attempt failed is lost, because its retry looks like a duplicate. |
| C. Claim + release | **0** | **0** | The state machine, not just the memory, is what makes it correct. |

Two more observations:

- **Partial batch response is a 10× lever.** With a 2% failure rate, ~20% of batches of 10 contain a failure. Retrying whole batches redelivers 1,990 messages; reporting only the failures redelivers 199. The other 1,791 redeliveries are pure waste — and each one is another chance to hit the duplicate problem.
- **The bug in design B is invisible in happy-path tests.** It only appears when a failure *and* a redelivery meet, which is exactly what production traffic provides daily.

## 6. The handler, piece by piece

Full code in [`handler.py`](handler.py). The core state machine:

```python
if not claim(order_id):        # atomic conditional write in DynamoDB
    continue                   # duplicate delivery, already handled
try:
    process_order(order)
except Exception:
    release(order_id)          # forget the claim -> retry can succeed
    batch_failures.append({"itemIdentifier": message_id})
else:
    complete(order_id)         # only now is it "done" forever
```

- `claim()` uses a DynamoDB **conditional write** (`attribute_not_exists`) — the database equivalent of "only one cook can grab this ticket", atomic even when two Lambda invocations race on the same redelivered message.
- Malformed messages are reported as batch failures (they redrive to the DLQ after `maxReceiveCount`) instead of raising, which would redeliver every good sibling in the batch too.
- Claims carry a **TTL** so the idempotency table never grows unbounded; 24 h comfortably outlives any queue redelivery window.

## 7. Best practices

- **Pass the order ID as the payment provider's idempotency key.** No local state machine can undo an external charge that succeeded just before your function crashed; the provider's own deduplication is the last line of defence.
- **Set a DLQ + alarm on every queue.** A message in the DLQ is a loud, debuggable failure; a silently dropped one is a support ticket next week.
- **Visibility timeout > function timeout** (AWS recommends at least 6× the Lambda timeout), or messages reappear mid-processing and manufacture duplicates.
- **Billing alarm at $5 on day one.** Lambda's free tier (1M requests + 400k GB-seconds/month) makes small pipelines cost ~$0; the real bill drivers are DynamoDB on-demand writes and data transfer.

## 8. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Customers charged twice | No idempotency, or claim checked but not atomic (read-then-write race) | Conditional write as in `claim()`; provider idempotency key |
| Orders vanish after a deploy/outage | Claim-first without release (design B) | Release claim on failure; mark completed only after success |
| Same messages redelivered in waves | Whole-batch retry, or visibility timeout too short | Enable `ReportBatchItemFailures`; raise visibility timeout |
| DLQ filling with one message type | Poison message: payload the code can never parse | Inspect, fix producer or add schema validation at ingest; redrive after fix |
| Idempotency table growing forever | No TTL on claim records | Set TTL attribute (24 h here) |

## 9. Limitations

- The simulation assumes independent failures and duplicates; real incidents correlate (an outage fails many attempts at once, and redeliveries cluster). Absolute numbers will differ; the ranking of designs does not.
- Design C still has a narrow crash window: charge succeeds externally, function dies before `complete()`. The retry then re-runs `process_order` — safe only because of the provider idempotency key in §7. Exactly-once *effects* always need cooperation from the downstream system.
- SQS FIFO queues offer deduplication and ordering, which change the trade-offs (throughput limits, message-group design); this study covers standard queues, the common default.

## 10. References

- AWS Lambda Developer Guide — *Using Lambda with Amazon SQS* (partial batch responses, visibility timeout guidance).
- Amazon SQS Developer Guide — *At-least-once delivery*, dead-letter queues and redrive policy.
- Amazon DynamoDB Developer Guide — conditional writes, TTL.
- [`simulate_duplicates.py`](simulate_duplicates.py) — reproduce every number in §5 with `python3 simulate_duplicates.py`.

---

*Mini-research study repo: question, method, measured findings, limitations. Corrections welcome.*

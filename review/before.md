# Well-Architected Review: CloudShift — live blue/green DynamoDB data-model migration

> **Classification: CONFIDENTIAL** — This report contains sensitive infrastructure details and unremediated security findings. Restrict distribution to authorized personnel. Do not post to broadly visible channels or ticketing systems without explicit approval.

## Coverage Audit
```
- BPs evaluated: 261 / 261
- Framework version source: live documentation via ACQUIRE_CORPUS
- Corpus provenance: https://docs.aws.amazon.com/wellarchitected/latest/framework/toc-contents.json retrieved 2026-11-26T12:05:43Z (read via the AWS MCP documentation reader and the same URL over HTTPS; both 34,791 bytes)
- Pillars: 7 · Questions: 57 · Best practices: 261
- Status distribution: 45 Implemented, 99 Partially Implemented, 59 Not Implemented, 21 Not Applicable, 37 Cannot Determine
- Note: the live framework now publishes a Cloud Foundations section (FND, account/organization level) beside the six workload pillars. It is assessed in full; most FND items are Cannot Determine from a single-workload repo and need account-level evidence.
```

## Executive Summary
- **Date**: 2026-11-26
- **Workload**: CloudShift — serverless order API (API Gateway HTTP API → Lambda → SQS FIFO → DynamoDB) with a Step Functions workflow that migrates orders from a V1 table (Blue) to a V2 key design (Green) under live traffic
- **Business Criticality**: High
- **Lens Applied**: General (framework pillars + Cloud Foundations). The Serverless Applications Lens is a natural follow-up; it was not applied here.
- **Packages Analyzed**: `template.yaml`, `statemachine/migration.asl.json`, `src/` (6 handlers, `cloudshift/` library, `ui/index.html`), `scripts/` (deploy, destroy, demo-run, loadgen, summarize, local_lab), `tests/` (read for evidence), `README.md`, baseline run `results/20261126T081918Z-v2/`
- **Runtime evidence (supplied, eu-west-1 baseline)**: 31 of 2,400 client requests returned HTTP 503 (1.3%). The account Lambda concurrency limit is 10. There were 164 Lambda throttles in 30 minutes. The run itself kept integrity: 0 missing, 0 duplicate and 0 never-applied operations, writes held for 3,326 ms, verdict PASS.
- **Questions Assessed**: 57/57 (per live documentation)
- **Findings**: 1 Critical, 5 High, 10 Medium, 4 Low (20 consolidated findings drawn from 158 at-risk BP rows)
- **Overall Maturity**: 3 / 5 — The data-correctness design is excellent (fence epoch, versioned copy, idempotent operations, validation gates, automatic abort). The production guardrails around it are missing: capacity headroom, authentication, backups, alerting and a delivery pipeline.

**Strengths, stated plainly.** The hard part is done well. A write that is already in flight cannot commit across a cutover: the epoch fence travels inside the same DynamoDB transaction as the order change (`src/cloudshift/writes.py:97-106`). Copy and stream sync race safely through a version-conditional put (`src/cloudshift/copy.py:5-23`). Every mutation is idempotent by `operationId` (`src/cloudshift/writes.py:30-44`). Validation compares normalized business content instead of row counts. Any failure before cutover returns users to Blue automatically (`statemachine/migration.asl.json:330-378`). The measured run backs this up: zero lost or duplicated orders through a live cutover. Everything is IaC, runs on Graviton, scales on demand and carries TTL/lifecycle hygiene.

**What would hurt in production**, in order:
1. **Anyone can read, change or delete any customer's orders.** The API has no authentication and customer IDs come from the URL (F-01).
2. **The Lambda concurrency limit of 10 is already exhausted at 10 req/s.** Migration workers, the SQS writer and the API share one pool with no shaping, and the 503s coincide with the throttling (F-02).
3. **There are no backups.** No table has PITR. A shared key can wipe Blue and the idempotency record, and after cutover there is no restore point if Green turns out to be wrong (F-03).
4. **A failed post-cutover step can silently stop every write.** The API keeps answering 202 and nobody is told (F-04, F-05).

## Architecture Overview

```plantuml
@startuml
!pragma layout smetana
skinparam componentStyle rectangle
actor "Client / Browser\n(unauthenticated)" as client
actor "Operator\n(x-demo-key)" as op
rectangle "AWS account (eu-west-1) — trust boundary" {
  rectangle "Public edge" {
    [API Gateway HTTP API\n(no auth, no throttling,\nno access logs)] as api
  }
  rectangle "Lambda (shared account concurrency = 10)" {
    [ApiFunction\nroutes, UI, control] as apifn
    [WriterFunction\nSQS FIFO consumer] as writer
    [SyncFunction\nBlue stream → Green] as sync
    [BackfillFunction\nMap x4 segments] as backfill
    [ValidateFunction\ncandidate/final] as validate
    [StepsFunction\npreflight/hold/cutover/abort/report] as steps
  }
  queue "orders.fifo\n(group = orderId)" as q
  queue "orders-dlq.fifo" as odlq
  queue "sync-dlq" as sdlq
  database "control\n(epoch, writes, phase,\nCOUNTERS)" as ctl
  database "operations\n(idempotency, TTL 7d)" as ops
  database "orders-v1 Blue\n(PK orderId, stream)" as blue
  database "orders-v2 Green\n(PK CUSTOMER#, SK ORDER#)" as green
  storage "Reports S3\n(30d expiry)" as s3
  [Step Functions\nMigrationStateMachine] as sfn
  [CloudWatch alarms x2\n(no actions)] as cw
}
client --> api : HTTPS
op --> api : HTTPS + x-demo-key
api --> apifn
apifn --> ops : put ACCEPTED
apifn --> q : SendMessage
apifn --> ctl : read (1s cache) / COUNTERS++
apifn --> blue : reads (active=blue)
apifn --> green : reads (active=green)
apifn --> sfn : StartExecution
apifn ..> s3 : presigned URL
q --> writer : ESM (no MaximumConcurrency)
q --> odlq : after 20 receives
writer --> ctl : fence ConditionCheck
writer --> ops : ACCEPTED→DONE
writer --> blue : txn (before cutover)
writer --> green : txn (after cutover)
blue --> sync : DynamoDB stream
sync --> green : versioned put
sync --> sdlq : on failure
sfn --> steps
sfn --> backfill
sfn --> validate
sfn ..> writer : UpdateEventSourceMapping\n(pause / resume)
backfill --> blue : parallel scan
backfill --> green : versioned put
validate --> blue : full scan
validate --> green : full scan + probes
steps --> ctl : hold / cutover / abort
steps --> s3 : report
sdlq --> cw
odlq --> cw
@enduml
```

**How it works.** Writes are accepted, not performed. `ApiFunction` records the operation as ACCEPTED, sends it to SQS FIFO (message group = `orderId`) and returns 202. `WriterFunction` applies each operation in one DynamoDB transaction: a fence check on the control record (`epoch` + `writes=OPEN`), the operation's ACCEPTED→DONE transition, and the order change in whichever table is active.

The migration (Step Functions) runs these steps:
1. Sets phase SYNCING, so the Blue stream is applied to Green.
2. Copies Blue in four parallel scan segments.
3. Validates the candidate under live traffic.
4. Holds writes by bumping the epoch and pausing the queue consumer.
5. Reconciles lag from the frozen Blue and requires an exact match.
6. Cuts over (`active=green`, epoch+1), resumes the consumer and writes an audit report to S3.

Reads follow the control record. The public URL never changes.

**Trust boundaries.** The order routes are fully public. Only `POST /migrations` and `POST /demo/*` check a shared static key. All AWS-side calls use role credentials.

**Concurrency picture (why the 503s happen).** During a migration, the following draw from the same 10-unit account pool at the same time:
- 4 Backfill invocations (Map `MaxConcurrency: 4`)
- Validate/Steps
- 1+ SyncFunction (one per stream shard)
- WriterFunction, which Lambda scales up toward the number of active FIFO message groups (one per order) with no `MaximumConcurrency`
- every API request (p50 336 ms → ~3–4 concurrent at 10 req/s, more during p95/max spikes)

Peak demand exceeds 10, so Lambda throttles. Throttled API invocations surface to clients as 5xx (observed as 503). Throttled writer/sync invocations are retried, which is why integrity held while availability did not.

## Pillar Scorecard
| Pillar | Score (1-5) | Questions Assessed | Key Strength | Key Gap |
|--------|-------------|-------------------|--------------|---------|
| Cloud Foundations | 2 | 7/7 | Workload identities are roles only; managed runtime | Quota management and backup standards absent (FND04-BP05/BP06) |
| Operational excellence | 3 | 7/7 | Clear KPIs, strong docs, 19 tests incl. interleaved-traffic migration | No pipeline; alarms without actions; no tracing (OPS03, OPS06) |
| Security | 2 | 11/11 | Role-based credentials, scoped IAM templates, S3 BPA, input validation | Unauthenticated public order API (SEC02-BP01, SEC08-BP04) |
| Reliability | 2 | 13/13 | Idempotent writes, epoch fence, versioned copy, auto-abort before cutover | Concurrency exhaustion, no backups, silent post-cutover stall (REL01, REL09, REL11-BP03) |
| Performance efficiency | 3 | 5/5 | Key redesign cuts list cost 59.5→7.6 RCU; Green p95 probe gate | Scaling capped at 10; hot COUNTERS item; full-scan validation |
| Cost optimization | 4 | 10/10 | On-demand everything, arm64, TTL and S3 expiry, data kept out of Step Functions | No tags/budgets; Blue never decommissioned; logs never expire |
| Sustainability | 4 | 4/4 | Graviton, elastic, Scan→Query, SQS peak flattening | Retired Blue and unbounded logs retained |

Unweighted mean 2.9/5. Risk-bearing BP rows per pillar (Critical/High/Medium/Low):
- Cloud Foundations: 0/2/5/12
- Operational excellence: 0/1/12/10
- Security: 1/3/16/13
- Reliability: 0/16/18/16
- Performance efficiency: 0/1/4/7
- Cost optimization: 0/0/1/15
- Sustainability: 0/0/0/5

## Per-Question Assessment
Question status is aggregated from its BPs: all Implemented → Implemented; all Not Applicable → Not Applicable; all Cannot Determine → Cannot Determine; no Implemented or Partially Implemented BP but at least one Not Implemented → Not Implemented; otherwise Partially Implemented. Risk is the highest BP risk in the question.

| ID | Question | Status | Risk Level | Key Evidence |
|----|----------|--------|------------|--------------|
| FND01 | Multi-account environment | Partially Implemented | Medium | FND01-BP03: Single stack parameterized by `Prefix` (template.yaml:8-11); README.md:53 targets "a test account"; no dev/prod separation exists. |
| FND02 | Identity and access management | Partially Implemented | Medium | FND02-BP05: Per-table SAM policy templates (template.yaml:119-130, 144-153); ApiFunction holds full CRUD on Blue, Green and Operations only so the demo reset can work (template.ya… |
| FND03 | Central observability management | Partially Implemented | Medium | FND03-BP03: Both alarms have no AlarmActions (template.yaml:248-276), so no event reaches anyone. |
| FND04 | Resource and inventory management | Partially Implemented | High | FND04-BP05: Runtime evidence: account Lambda concurrency limit is 10; 164 throttles in 30 min; 31/2400 requests returned 503. Nothing in the repo checks or requests quotas. |
| FND05 | Security and compliance | Partially Implemented | Low | FND05-BP01: No cfn-lint / cfn-guard / policy-as-code step for template.yaml. |
| FND06 | Cloud financial management | Not Implemented | Low | FND06-BP02: No cost allocation tags on resources (template.yaml). |
| FND07 | Networking and connectivity | Partially Implemented | Low | FND07-BP03: Clients use the generated execute-api hostname (template.yaml:279-281); no custom domain or Route 53 record. |
| OPS01 | Observe from multiple perspectives | Partially Implemented | Medium | OPS01-BP01: Structured JSON logs (template.yaml:25-26), per-operation outcome logs (src/handlers_writer.py:28), migration counters in the control table (src/cloudshift/control.py:… |
| OPS02 | Derive essential insights | Partially Implemented | Low | OPS02-BP02: Operator dashboard is the bespoke UI (src/ui/index.html); no CloudWatch dashboard. |
| OPS03 | Adopt change flow processes with quality gates | Partially Implemented | Medium | OPS03-BP01: No pipeline: "No pipeline: SAM builds and deploys one stack" (scripts/deploy.sh:2, 8-11). |
| OPS04 | Mitigate deployment risks | Partially Implemented | Medium | OPS04-BP01: Data cutover is a gated blue/green (statemachine/migration.asl.json); code deploys replace functions in place with no AutoPublishAlias/DeploymentPreference (template.y… |
| OPS05 | Establish workload supportability for production | Partially Implemented | Medium | OPS05-BP01: README "Things that will bite you" (README.md:98-106) and demo-run.sh document the happy path; no runbook for a stuck consumer, sync DLQ entries, or a stopped executio… |
| OPS06 | Create an effective event response | Partially Implemented | High | OPS06-BP01: Only two alarms, both on DLQ depth, both without AlarmActions (template.yaml:248-276); no alarm on API 5xx, Lambda errors/throttles, queue age, or execution failure. |
| OPS07 | Learn and evolve from events | Partially Implemented | Low | OPS07-BP01: Lessons captured in README.md:100-106 (scan order, status collision); no formal post-incident process. |
| SEC01 | Securely operate your workload | Partially Implemented | Medium | SEC01-BP02: No security control objectives; README.md:112 acknowledges the order API has no authentication. |
| SEC02 | Identity management | Partially Implemented | Critical | SEC02-BP01: End users are not identified: customer identity is taken from the URL path (src/handlers_api.py:242-246) and only POST /migrations and /demo/* check a shared key (src/… |
| SEC03 | Permissions management | Partially Implemented | Medium | SEC03-BP01: Execution roles are table-scoped (template.yaml:119-245), but ApiFunction can delete all orders via CRUD policies (template.yaml:120-123) and every anonymous caller ca… |
| SEC04 | Detection | Partially Implemented | Medium | SEC04-BP01: Lambda logs exist; no HTTP API access logs, no Step Functions execution logs (template.yaml:227-245); CloudTrail not visible. |
| SEC05 | Protecting networks | Not Implemented | Medium | SEC05-BP03: No AWS WAF; HTTP APIs cannot attach WAF directly. |
| SEC06 | Protecting compute | Partially Implemented | Low | SEC06-BP01: No dependency manifest or vulnerability scanning; runtime-provided boto3. |
| SEC07 | Data classification | Partially Implemented | Medium | SEC07-BP01: Orders hold customer IDs, purchases and totals; no data classification is documented. |
| SEC08 | Protecting data at rest | Partially Implemented | High | SEC08-BP04: IAM access to data stores is scoped, but the application enforces no data access control: anyone can read, change or delete any order (src/handlers_api.py:239-251). |
| SEC09 | Protecting data in transit | Partially Implemented | High | SEC09-BP03: Service-to-service calls are SigV4-authenticated; client-to-API calls are anonymous. |
| SEC10 | Incident response | Not Implemented | Medium | SEC10-BP02: No incident management plan. |
| SEC11 | Application security | Partially Implemented | Medium | SEC11-BP02: Good input validation on create/update (src/handlers_api.py:79-101) and HTML escaping in the report (src/handlers_steps.py:192-197); shared key compared with `!=` rath… |
| REL01 | Manage service quotas and constraints | Partially Implemented | High | REL01-BP01: Runtime: account concurrency limit 10. The design needs more at peak: Map MaxConcurrency 4 (statemachine/migration.asl.json:41) + ApiFunction + WriterFunction (one pol… |
| REL02 | Plan your network topology | Implemented | - | REL02-BP01: Regional HTTP API is a managed multi-AZ endpoint. |
| REL03 | Design your workload service architecture | Partially Implemented | Low | REL03-BP03: The 202 + operationId contract is clear (src/handlers_api.py:42-64), but there is no OpenAPI definition. |
| REL04 | Design interactions in a distributed system to prevent failures | Partially Implemented | Low | REL04-BP03: Per-operation writer work is constant; validation and report do full scans proportional to table size (src/handlers_validate.py:33-34; src/handlers_steps.py:123-124). |
| REL05 | Design interactions in a distributed system to mitigate or withstand failures | Partially Implemented | High | REL05-BP02: No request throttling anywhere: no HTTP API throttling settings, no ESM MaximumConcurrency. Throttling happens by accident at the Lambda layer (164 throttles, 31 HTTP … |
| REL06 | Monitor workload resources | Partially Implemented | High | REL06-BP01: Only DLQ depth is monitored (template.yaml:248-276). |
| REL07 | Design your workload to adapt to changes in demand | Partially Implemented | High | REL07-BP03: Scaling is automatic but capped by the 10-concurrency account limit (runtime: 164 throttles). |
| REL08 | Implement change | Partially Implemented | Medium | REL08-BP02: Green is functionally probed before cutover (src/handlers_validate.py:70-114); code deployments are not functionally tested. |
| REL09 | Back up data | Not Implemented | High | REL09-BP01: No PITR or backups for Blue, Green, Operations or Control (template.yaml:39-75); the operations table is the idempotency record. |
| REL10 | Use fault isolation to protect your workload | Partially Implemented | High | REL10-BP03: All functions share one 10-concurrency pool; migration workers compete with the customer API, which is the likely cause of the 503s. |
| REL11 | Design your workload to withstand component failures | Partially Implemented | High | REL11-BP01: Failures surface only via DLQ depth; 5xx and throttles are not detected. |
| REL12 | Test reliability | Partially Implemented | Medium | REL12-BP01: No investigation playbooks. |
| REL13 | Plan for Disaster Recovery (DR) | Not Implemented | High | REL13-BP01: No RTO/RPO defined for a high-criticality order service. |
| PERF01 | Validate workload performance requirements | Partially Implemented | Medium | PERF01-BP01: Green get p95 must be ≤ 250 ms (src/handlers_validate.py:25); no requirement for API accept latency (observed p50 336 ms, p95 794 ms, max 2.8 s). |
| PERF02 | Compute and hardware | Partially Implemented | High | PERF02-BP04: Dynamic scaling is capped by the account concurrency of 10 (runtime evidence). |
| PERF03 | Data management | Partially Implemented | Medium | PERF03-BP04: V2 uses Query, but every accepted write and every writer batch updates a single `COUNTERS` item (src/handlers_api.py:73-76; src/handlers_writer.py:56-68), a hot key; B… |
| PERF04 | Networking and content delivery | Partially Implemented | Low | PERF04-BP02: Dashboard HTML is served by Lambda on every GET / (src/handlers_api.py:240-241); no CDN. |
| PERF05 | Monitor, test, and improve workload performance | Partially Implemented | Medium | PERF05-BP01: Performance visible only during demo runs. |
| COST01 | Practice cloud financial management | Partially Implemented | Low | COST01-BP02: No cost targets (e.g. cost per 1k orders). |
| COST02 | Monitor cost and usage | Partially Implemented | Low | COST02-BP01: No tags. |
| COST03 | Manage the lifecycle of resources | Partially Implemented | Medium | COST03-BP02: After cutover Blue, its stream and SyncFunction stay deployed with no decommission step; the stream keeps invoking SyncFunction (src/handlers_sync.py:28-29). |
| COST04 | Plan for data transfer | Implemented | - | COST04-BP03: Step Functions carries only counts and resume keys, never orders (statemachine/migration.asl.json:39; src/handlers_backfill.py:1-3). |
| COST05 | Evaluate cost when selecting services | Partially Implemented | Low | COST05-BP01: "Costs close to nothing when idle" (README.md:62); no explicit cost requirement. |
| COST06 | Select the correct resource type, size, and number | Partially Implemented | Low | COST06-BP01: RCU measured; no cost model at scale. |
| COST07 | Select the best pricing model | Partially Implemented | Low | COST07-BP01: On-demand fits current volume; provisioned DynamoDB and Savings Plans not evaluated. |
| COST08 | Manage demand and supply resources | Partially Implemented | Low | COST08-BP01: Load modelled at 10 req/s only. |
| COST09 | Optimize over time | Partially Implemented | Low | COST09-BP01: This review; no cadence. |
| COST10 | Automate operations | Implemented | - | COST10-BP01: The migration is automated end-to-end with Step Functions. |
| SUS01 | Measure and monitor sustainability | Partially Implemented | Low | SUS01-BP01: Resource efficiency measured for reads (RCU/list). |
| SUS02 | Optimize resource provisioning | Partially Implemented | Low | SUS02-BP03: Blue and its stream remain after cutover. |
| SUS03 | Enhance workload efficiency | Partially Implemented | Low | SUS03-BP03: Full-table compare for validation (src/handlers_validate.py:33-34). |
| SUS04 | Optimize data and processing | Partially Implemented | Low | SUS04-BP01: TTL and S3 expiry exist; logs never expire; Blue retained. |

## Full BP Ledger (MANDATORY)

BPs in ledger: 261 (manifest total 261).

| BP ID | Pillar | Status | Risk Level | Evidence | Recommendation |
|-------|--------|--------|----------|----------|-----------------|
| FND01-BP01 | Cloud Foundations | Cannot Determine |  | Account/organization structure is outside the repo; README.md:53 only says "credentials for a test account". | Confirm the production stack lives in a member account under AWS Organizations, not a standalone or management account. |
| FND01-BP02 | Cloud Foundations | Cannot Determine |  | No ownership metadata in template.yaml or README.md. | Record billing, security and operations owners (account alternate contacts + an `owner` tag). |
| FND01-BP03 | Cloud Foundations | Partially Implemented | Medium | Single stack parameterized by `Prefix` (template.yaml:8-11); README.md:53 targets "a test account"; no dev/prod separation exists. | Deploy prod in its own account; use stage-specific parameter files (samconfig.toml environments). |
| FND01-BP04 | Cloud Foundations | Partially Implemented | Low | scripts/destroy.sh tears the stack down; no expiry or budget guardrail for experiment stacks. | Tag demo stacks with an expiry and add an account budget for sandbox use. |
| FND02-BP01 | Cloud Foundations | Cannot Determine |  | Account root protection is not visible from the repo. | Verify root MFA and alternate contacts on the hosting account. |
| FND02-BP02 | Cloud Foundations | Cannot Determine |  | Human sign-in method not visible; scripts use whatever CLI credentials exist (scripts/deploy.sh:8-11). | Use IAM Identity Center with MFA for deployers. |
| FND02-BP03 | Cloud Foundations | Cannot Determine |  | No identity provider configuration in scope. | Federate deployer access through IAM Identity Center. |
| FND02-BP04 | Cloud Foundations | Cannot Determine |  | Access lifecycle is account-level. | Review deployer access on joiner/mover/leaver events. |
| FND02-BP05 | Cloud Foundations | Partially Implemented | Medium | Per-table SAM policy templates (template.yaml:119-130, 144-153); ApiFunction holds full CRUD on Blue, Green and Operations only so the demo reset can work (template.yaml:120-123). | Remove CRUD from ApiFunction once /demo routes are removed; grant only GetItem/Query/Scan + PutItem on Operations. |
| FND02-BP06 | Cloud Foundations | Cannot Determine |  | SCPs/RCPs are organization-level. | Apply SCPs that deny disabling CloudTrail/GuardDuty and deleting PITR-protected tables in prod. |
| FND02-BP07 | Cloud Foundations | Not Implemented | Low | No bucket policy restricting the reports bucket to the account/org; presigned report URLs are handed to any caller of GET /status (src/handlers_api.py:161-164). | Add a bucket policy with `aws:SecureTransport` and org/account conditions; only issue presigned URLs to authenticated operators. |
| FND02-BP08 | Cloud Foundations | Not Implemented | Medium | DemoKey is generated once and never rotated (scripts/deploy.sh:7). | Move the key to Secrets Manager with rotation, or replace it with IAM/Cognito auth. |
| FND02-BP09 | Cloud Foundations | Cannot Determine |  | No evidence of periodic permission reviews. | Run IAM Access Analyzer unused-access findings on the stack roles quarterly. |
| FND02-BP10 | Cloud Foundations | Implemented |  | All workload identities are Lambda execution roles and the Step Functions role (template.yaml:111-245); no long-lived keys in code. | Keep it that way; also use OIDC role federation for CI when a pipeline is added. |
| FND03-BP01 | Cloud Foundations | Partially Implemented | Low | JSON log format set globally (template.yaml:25-26); no standard for metrics or traces. | Adopt one observability standard: JSON logs + EMF metrics + X-Ray/ADOT traces for every function. |
| FND03-BP02 | Cloud Foundations | Cannot Determine |  | Cross-account observability is account/org-level. | If an org monitoring account exists, link this account with CloudWatch cross-account observability. |
| FND03-BP03 | Cloud Foundations | Not Implemented | Medium | Both alarms have no AlarmActions (template.yaml:248-276), so no event reaches anyone. | Add an SNS topic (KMS-encrypted) as AlarmActions/OKActions and route it to on-call. |
| FND04-BP01 | Cloud Foundations | Not Implemented | Low | No `Tags` on any resource in template.yaml. | Add stack-level tags (workload, owner, environment, cost-center) via `sam deploy --tags`. |
| FND04-BP02 | Cloud Foundations | Cannot Determine |  | Organization inventory is outside scope. | Register the stack in AWS Config / Resource Explorer. |
| FND04-BP03 | Cloud Foundations | Partially Implemented | Low | The migration pattern is codified as a reusable SAM stack + README, but not published as a shared module. | Package the fence/versioned-copy library and state machine as an internal pattern. |
| FND04-BP04 | Cloud Foundations | Implemented |  | Managed runtime python3.12 on Lambda (template.yaml:20); no servers to patch. | Track the runtime deprecation calendar and bump before EOL. |
| FND04-BP05 | Cloud Foundations | Not Implemented | High | Runtime evidence: account Lambda concurrency limit is 10; 164 throttles in 30 min; 31/2400 requests returned 503. Nothing in the repo checks or requests quotas. | Request a Lambda concurrent-executions increase via Service Quotas before any production use; record required quotas in README. |
| FND04-BP06 | Cloud Foundations | Not Implemented | High | No PointInTimeRecoverySpecification and no AWS Backup plan for any table (template.yaml:39-75). | Enable PITR on all four tables and add an AWS Backup plan for the orders/operations tables. |
| FND04-BP07 | Cloud Foundations | Not Implemented | Medium | Single Region (eu-west-1); no Global Tables or cross-Region copy. | Decide RTO/RPO first (REL13-BP01); if needed, use DynamoDB Global Tables or cross-Region backup copies. |
| FND04-BP08 | Cloud Foundations | Partially Implemented | Low | Local moto lab and fault-injecting tests (scripts/local_lab.py, tests/sim.py); no AWS FIS. | Add FIS experiments (Lambda throttling, DynamoDB throttling) for the cutover path. |
| FND05-BP01 | Cloud Foundations | Not Implemented | Low | No cfn-lint / cfn-guard / policy-as-code step for template.yaml. | Run cfn-lint and cfn-guard in CI before deploy. |
| FND05-BP02 | Cloud Foundations | Cannot Determine |  | Break-glass access is account-level. | Document an emergency access role for the prod account. |
| FND05-BP03 | Cloud Foundations | Cannot Determine |  | CloudTrail is not defined in the stack (expected at account/org level). | Verify an org trail with log file validation covers this account. |
| FND05-BP04 | Cloud Foundations | Partially Implemented | Low | Lambda logs go to default /aws/lambda groups with no retention; Step Functions has no logging configuration (template.yaml:227-245). | Declare log groups with retention; enable Step Functions logging (level ERROR or ALL). |
| FND05-BP05 | Cloud Foundations | Cannot Determine |  | AWS Config usage not visible. | Enable AWS Config recording for the account. |
| FND05-BP06 | Cloud Foundations | Cannot Determine |  | No remediation mechanism visible. | Use Config rules (e.g. dynamodb-pitr-enabled) with auto-remediation. |
| FND05-BP07 | Cloud Foundations | Cannot Determine |  | GuardDuty status not visible. | Enable GuardDuty (incl. Lambda protection) account-wide. |
| FND05-BP08 | Cloud Foundations | Partially Implemented | Low | Managed runtime patched by AWS; no dependency manifest (boto3 comes from the runtime) and no scanning. | Pin dependencies in requirements.txt and enable Amazon Inspector Lambda scanning. |
| FND05-BP09 | Cloud Foundations | Cannot Determine |  | Incident investigation tooling is account-level. | Enable Detective/CloudTrail Lake if required by the security team. |
| FND05-BP10 | Cloud Foundations | Cannot Determine |  | Forensic capability is account-level. | Define log preservation for investigations (CloudTrail + Lambda logs retention). |
| FND05-BP11 | Cloud Foundations | Partially Implemented | Low | Relies on AWS-owned default encryption for DynamoDB/S3/SQS; nothing declared in template.yaml. | Declare SSE explicitly; use a customer managed KMS key where audit of key usage is required. |
| FND06-BP01 | Cloud Foundations | Cannot Determine |  | CUR/Data Exports configuration is payer-level. | Confirm CUR 2.0 is enabled at the payer. |
| FND06-BP02 | Cloud Foundations | Not Implemented | Low | No cost allocation tags on resources (template.yaml). | Add and activate cost allocation tags. |
| FND06-BP03 | Cloud Foundations | Cannot Determine |  | Budgets/Cost Explorer setup not visible. | Add an AWS Budget for the workload account. |
| FND06-BP04 | Cloud Foundations | Not Applicable |  | No licensed software in the workload. | - |
| FND06-BP05 | Cloud Foundations | Cannot Determine |  | Organizational optimization metrics are outside scope. | - |
| FND06-BP06 | Cloud Foundations | Cannot Determine |  | Commitment strategy is organization-level. | Evaluate Compute Savings Plans once Lambda usage is steady. |
| FND07-BP01 | Cloud Foundations | Not Applicable |  | No VPC; all components are regional managed services reached over public AWS endpoints. | - |
| FND07-BP02 | Cloud Foundations | Not Applicable |  | No VPC or network perimeter to centralize; edge protection is covered under SEC05-BP03. | - |
| FND07-BP03 | Cloud Foundations | Partially Implemented | Low | Clients use the generated execute-api hostname (template.yaml:279-281); no custom domain or Route 53 record. | Add a custom domain (ACM certificate + Route 53 alias) so the endpoint can move without client changes. |
| OPS01-BP01 | Operational excellence | Partially Implemented | Medium | Structured JSON logs (template.yaml:25-26), per-operation outcome logs (src/handlers_writer.py:28), migration counters in the control table (src/cloudshift/control.py:89-99); no CloudWatch custom metrics. | Emit EMF metrics: accepted, applied, rejected, held, accept-to-applied latency, sync lag. |
| OPS01-BP02 | Operational excellence | Partially Implemented | Medium | User experience is measured only by the test client (scripts/loadgen.py:76-80); no API access logs, no synthetic canary. | Enable HTTP API access logging and add a CloudWatch Synthetics canary on create+read order. |
| OPS01-BP03 | Operational excellence | Partially Implemented | Low | Queue depth is surfaced via /status (src/handlers_api.py:155-169); DLQ alarms exist; no Lambda throttle or DynamoDB throttle monitoring. | Alarm on Lambda Throttles/ConcurrentExecutions and DynamoDB ThrottledRequests. |
| OPS01-BP04 | Operational excellence | Not Implemented | Medium | No `Tracing: Active` in Globals (template.yaml:18-35) or on the state machine. | Enable X-Ray tracing on all functions and the state machine. |
| OPS02-BP01 | Operational excellence | Implemented |  | Clear KPIs: writesHeldMs, missing/duplicate creates, stranded ops, accept-to-applied latency (src/handlers_steps.py:136-163; results/20261126T081918Z-v2/SUMMARY.md). | Publish the same KPIs as CloudWatch metrics so they exist outside a demo run. |
| OPS02-BP02 | Operational excellence | Partially Implemented | Low | Operator dashboard is the bespoke UI (src/ui/index.html); no CloudWatch dashboard. | Add a CloudWatch dashboard (API 5xx, Lambda throttles, queue age, sync DLQ, migration phase). |
| OPS02-BP03 | Operational excellence | Cannot Determine |  | Metric review cadence is a process question. | Schedule a weekly metrics review. |
| OPS02-BP04 | Operational excellence | Partially Implemented | Low | JSON logs make Logs Insights possible; no saved queries. | Save Logs Insights queries for held writes, failed ops, sync failures. |
| OPS02-BP05 | Operational excellence | Not Implemented | Low | No traces exist to analyze (see OPS01-BP04). | After enabling X-Ray, review the trace map for the write path. |
| OPS02-BP06 | Operational excellence | Not Implemented | Low | No AI-assisted observability configured. | Optional: enable CloudWatch investigations for alarm triage. |
| OPS03-BP01 | Operational excellence | Not Implemented | Medium | No pipeline: "No pipeline: SAM builds and deploys one stack" (scripts/deploy.sh:2, 8-11). | Create a pipeline (GitHub Actions with OIDC or CodePipeline) running tests, cfn-lint, sam build, deploy. |
| OPS03-BP02 | Operational excellence | Partially Implemented | Medium | 19 tests incl. interleaved traffic, redeliveries, broken transform, stream gap (tests/test_migration.py, tests/test_units.py; README.md:49), but nothing enforces them before deploy. | Gate deployment on `pytest` passing. |
| OPS03-BP03 | Operational excellence | Partially Implemented | Low | Tests and thorough docstrings; no linter/type-checker configuration. | Add ruff and mypy to CI. |
| OPS03-BP04 | Operational excellence | Not Implemented | Medium | Deploys are run by hand from a laptop/CloudShell (README.md:51-58). | Automate integration and deployment from the main branch. |
| OPS03-BP05 | Operational excellence | Implemented |  | Serverless managed runtime; no OS patching (template.yaml:18-24). | - |
| OPS04-BP01 | Operational excellence | Partially Implemented | Medium | Data cutover is a gated blue/green (statemachine/migration.asl.json); code deploys replace functions in place with no AutoPublishAlias/DeploymentPreference (template.yaml:111-224). | Use `AutoPublishAlias` + `DeploymentPreference` (Canary10Percent5Minutes) for the API and writer functions. |
| OPS04-BP02 | Operational excellence | Partially Implemented | Medium | Automated abort/rollback before cutover (statemachine/migration.asl.json:330-378); code rollback only on CloudFormation failure, never on alarms. | Attach CloudWatch alarms to DeploymentPreference for automatic code rollback. |
| OPS04-BP03 | Operational excellence | Partially Implemented | Low | boto3 is taken from the Lambda runtime unpinned; runtime updates applied automatically. | Pin boto3 in a layer or requirements.txt; consider `RuntimeManagementConfig` for controlled updates. |
| OPS05-BP01 | Operational excellence | Partially Implemented | Medium | README "Things that will bite you" (README.md:98-106) and demo-run.sh document the happy path; no runbook for a stuck consumer, sync DLQ entries, or a stopped execution during HOLD. | Write runbooks: resume consumer, drain sync DLQ, recover from a stopped execution, decommission Blue. |
| OPS05-BP02 | Operational excellence | Not Implemented | Medium | Post-cutover failure path is only "fix forward on Green" (src/handlers_steps.py:103-106) with no documented procedure. | Write an incident playbook for FAILED_AFTER_CUTOVER and for 5xx spikes. |
| OPS05-BP03 | Operational excellence | Cannot Determine |  | Support plan is account-level. | Confirm Business/Enterprise Support for a high-criticality workload. |
| OPS05-BP04 | Operational excellence | Partially Implemented | Medium | README.md:108-112 states the API has no auth and demo helpers must be removed before real users; no operational readiness review. | Run an ORR checklist before production use. |
| OPS06-BP01 | Operational excellence | Partially Implemented | High | Only two alarms, both on DLQ depth, both without AlarmActions (template.yaml:248-276); no alarm on API 5xx, Lambda errors/throttles, queue age, or execution failure. | Add actionable alarms with SNS actions (see F-05). |
| OPS06-BP02 | Operational excellence | Partially Implemented | Low | Automated responses exist inside the workflow: cutover is refused when the sync DLQ is non-empty (src/handlers_validate.py:143-144, 158-159), and every failure before cutover aborts (statemachine/migration.asl.json:26-33). | Add EventBridge rule on state machine FAILED/TIMED_OUT to page and to re-enable the consumer. |
| OPS06-BP03 | Operational excellence | Not Implemented | Medium | No escalation path defined anywhere. | Define on-call and escalation in the runbook. |
| OPS07-BP01 | Operational excellence | Partially Implemented | Low | Lessons captured in README.md:100-106 (scan order, status collision); no formal post-incident process. | Adopt a lightweight post-incident template. |
| OPS07-BP02 | Operational excellence | Partially Implemented | Low | Lessons converted into regression tests (README.md:101). | Track improvement items from reviews like this one. |
| OPS07-BP03 | Operational excellence | Implemented |  | README, article, diagrams and detailed module docstrings (src/cloudshift/control.py:1-12, src/cloudshift/writes.py:1-11). | - |
| SEC01-BP01 | Security | Cannot Determine |  | README.md:53 suggests a test account; prod account separation not visible. | Run production in a dedicated account. |
| SEC01-BP02 | Security | Not Implemented | Medium | No security control objectives; README.md:112 acknowledges the order API has no authentication. | Define control objectives (authn, authz per customer, data protection, logging). |
| SEC01-BP03 | Security | Cannot Determine |  | Process question. | - |
| SEC01-BP04 | Security | Implemented |  | Fully managed serverless services; no instances, containers or VPC to secure. | - |
| SEC01-BP05 | Security | Partially Implemented | Low | S3 Block Public Access is set in IaC (template.yaml:102-106); no other standard controls deployed with the stack. | Add cfn-guard rules for PITR, encryption, log retention and API auth. |
| SEC01-BP06 | Security | Not Implemented | Medium | No threat model for the public API or the control endpoints. | Threat-model the API (STRIDE): enumeration of customer IDs, key leakage, abuse of /demo/reset. |
| SEC01-BP07 | Security | Cannot Determine |  | Process question. | - |
| SEC02-BP01 | Security | Not Implemented | Critical | End users are not identified: customer identity is taken from the URL path (src/handlers_api.py:242-246) and only POST /migrations and /demo/* check a shared key (src/handlers_api.py:262-265). | Put Cognito (JWT authorizer) or IAM auth on the HTTP API and derive customerId from the token, not the path. |
| SEC02-BP02 | Security | Implemented |  | Workload uses role-based temporary credentials; presigned URLs expire after 1 h (src/handlers_api.py:162-164). | - |
| SEC02-BP03 | Security | Partially Implemented | Medium | DemoKey is a NoEcho parameter (template.yaml:12-16) but is stored in plaintext as a Lambda environment variable (template.yaml:118) and in a local file (scripts/deploy.sh:6-7). | Store in Secrets Manager and fetch at runtime, or replace with IAM-authorized control routes. |
| SEC02-BP04 | Security | Not Implemented | High | No identity provider for API callers. | Use Amazon Cognito user pools (customers) and IAM Identity Center/IAM auth (operators). |
| SEC02-BP05 | Security | Not Implemented | Medium | DemoKey has no rotation (scripts/deploy.sh:7). | Rotate automatically or remove the shared key. |
| SEC03-BP01 | Security | Partially Implemented | Medium | Execution roles are table-scoped (template.yaml:119-245), but ApiFunction can delete all orders via CRUD policies (template.yaml:120-123) and every anonymous caller can mutate any order. | Split control routes into a separate function with its own role; remove delete permissions from the public API role. |
| SEC03-BP02 | Security | Partially Implemented | Low | SAM policy templates give consistent per-resource scoping; no permissions boundary. | Add a permissions boundary for roles created by the stack. |
| SEC03-BP03 | Security | Partially Implemented | Medium | S3 is private (template.yaml:102-106), but the API is publicly writable and GET /status returns a presigned report URL to anyone (src/handlers_api.py:153-170). | Require auth on /status and /operations; run IAM Access Analyzer. |
| SEC03-BP04 | Security | Not Applicable |  | No resources are shared across accounts. | - |
| SEC03-BP05 | Security | Not Applicable |  | No third-party access. | - |
| SEC04-BP01 | Security | Partially Implemented | Medium | Lambda logs exist; no HTTP API access logs, no Step Functions execution logs (template.yaml:227-245); CloudTrail not visible. | Enable API access logs and Step Functions logging; confirm CloudTrail. |
| SEC04-BP02 | Security | Partially Implemented | Medium | No security-relevant metrics or alarms (e.g. 403 spikes on control routes); existing alarms have no actions. | Add a metric filter + alarm on 403 responses for /migrations and /demo/*. |
| SEC05-BP01 | Security | Not Applicable |  | No VPC; the only ingress is the managed HTTP API. | - |
| SEC05-BP02 | Security | Not Applicable |  | No VPC traffic flows to control. | - |
| SEC05-BP03 | Security | Not Implemented | Medium | No AWS WAF; HTTP APIs cannot attach WAF directly. | Front the API with CloudFront + WAF (managed rules + rate-based rule) or move to a REST API with WAF. |
| SEC05-BP04 | Security | Not Implemented | Low | No automated edge protection. | Use WAF managed rule groups with automatic updates. |
| SEC06-BP01 | Security | Partially Implemented | Low | No dependency manifest or vulnerability scanning; runtime-provided boto3. | Enable Amazon Inspector Lambda scanning. |
| SEC06-BP02 | Security | Implemented |  | AWS-managed python3.12 arm64 runtime (template.yaml:20-21). | - |
| SEC06-BP03 | Security | Implemented |  | No interactive compute access; operations run through the API and state machine. | - |
| SEC06-BP04 | Security | Not Implemented | Low | No Lambda code signing configuration. | Add AWS Signer code signing for production functions. |
| SEC06-BP05 | Security | Partially Implemented | Low | Runtime patching is automatic; no automated scanning. | Enable Inspector and GuardDuty Lambda protection. |
| SEC07-BP01 | Security | Not Implemented | Medium | Orders hold customer IDs, purchases and totals; no data classification is documented. | Classify order data (likely confidential/PII when real customer IDs are used). |
| SEC07-BP02 | Security | Partially Implemented | Medium | Default encryption at rest applies, but any caller can read any customer's orders (src/handlers_api.py:112-143). | Enforce per-customer authorization on reads. |
| SEC07-BP03 | Security | Not Implemented | Low | No automated discovery of sensitive data in the reports bucket. | Enable Macie on the reports bucket if real data is used. |
| SEC07-BP04 | Security | Partially Implemented | Low | Operations expire after 7 days via TTL (src/handlers_api.py:24, 45; template.yaml:54) and reports after 30 days (template.yaml:107-108); no retention for orders or the retired Blue table. | Define order retention and a Blue decommission date. |
| SEC08-BP01 | Security | Partially Implemented | Low | AWS-owned keys only; no CMK and so no key-usage audit trail. | Use a customer managed KMS key for orders tables if required by classification. |
| SEC08-BP02 | Security | Implemented |  | DynamoDB is always encrypted at rest; S3 applies SSE-S3 by default; new SQS queues default to SSE-SQS. Not declared explicitly in template.yaml. | Declare SSESpecification / BucketEncryption / SqsManagedSseEnabled explicitly to prevent drift. |
| SEC08-BP03 | Security | Partially Implemented | Low | No automated detective control for encryption/backup settings. | Add Config rules for DynamoDB PITR and S3 encryption. |
| SEC08-BP04 | Security | Partially Implemented | High | IAM access to data stores is scoped, but the application enforces no data access control: anyone can read, change or delete any order (src/handlers_api.py:239-251). | Authorize every order route against the caller identity. |
| SEC09-BP01 | Security | Implemented |  | TLS on the execute-api endpoint uses AWS-managed certificates. | Use ACM when a custom domain is added. |
| SEC09-BP02 | Security | Partially Implemented | Low | API and presigned URLs are HTTPS only; the reports bucket has no `aws:SecureTransport` deny (template.yaml:99-108). | Add a bucket policy denying non-TLS requests. |
| SEC09-BP03 | Security | Partially Implemented | High | Service-to-service calls are SigV4-authenticated; client-to-API calls are anonymous. | Authenticate API clients (JWT/IAM). |
| SEC10-BP01 | Security | Cannot Determine |  | Not visible from the repo. | - |
| SEC10-BP02 | Security | Not Implemented | Medium | No incident management plan. | Create one covering key leakage and data tampering. |
| SEC10-BP03 | Security | Not Implemented | Medium | No playbook for a leaked DemoKey (which allows /demo/reset with wipe of Blue and operations: src/handlers_api.py:210-234). | Write a playbook: rotate key, redeploy, restore from PITR. |
| SEC10-BP04 | Security | Not Implemented | Low | No security simulations. | Run a tabletop for key leakage. |
| SEC10-BP05 | Security | Cannot Determine |  | Process question. | - |
| SEC11-BP01 | Security | Cannot Determine |  | Team practice question. | - |
| SEC11-BP02 | Security | Partially Implemented | Medium | Good input validation on create/update (src/handlers_api.py:79-101) and HTML escaping in the report (src/handlers_steps.py:192-197); shared key compared with `!=` rather than constant time (src/handlers_api.py:264); UI writes server data with innerHTML (src/ui/index.html:224, 250, 256). | Use `hmac.compare_digest`; use textContent in the UI; add security headers to the HTML response. |
| SEC11-BP03 | Security | Not Implemented | Medium | No SAST, dependency or IaC security scanning. | Add bandit, cfn-guard and dependency scanning to CI. |
| SEC11-BP04 | Security | Not Implemented | Low | No penetration testing. | Pen-test after authentication is added. |
| SEC11-BP05 | Security | Cannot Determine |  | History is a single upload commit; review practice cannot be determined. | Require PR review on main. |
| SEC11-BP06 | Security | Not Applicable |  | No third-party runtime packages; test tools only (pytest, moto). | - |
| SEC11-BP07 | Security | Partially Implemented | Medium | Infrastructure is fully IaC, but deployed manually with `--no-confirm-changeset` and CAPABILITY_IAM (scripts/deploy.sh:9-11). | Deploy through a pipeline with changeset review for IAM changes. |
| SEC11-BP08 | Security | Not Applicable |  | No pipeline exists yet (see OPS03-BP01). | Apply when a pipeline is introduced. |
| REL01-BP01 | Reliability | Not Implemented | High | Runtime: account concurrency limit 10. The design needs more at peak: Map MaxConcurrency 4 (statemachine/migration.asl.json:41) + ApiFunction + WriterFunction (one poller per active FIFO group, template.yaml:155-160) + SyncFunction + Steps/Validate. | Document required quotas; request a Lambda concurrency increase. |
| REL01-BP02 | Reliability | Not Implemented | Medium | No quota tracking per account/Region. | Track Lambda concurrency and API Gateway quotas per environment. |
| REL01-BP03 | Reliability | Partially Implemented | High | SQS FIFO decouples writes (src/handlers_api.py:57-62) and the copy Map is bounded at 4 (statemachine/migration.asl.json:41), but the writer ESM has no `ScalingConfig.MaximumConcurrency` (template.yaml:155-160) and the API has no stage throttling. | Set writer ESM MaximumConcurrency (e.g. 2), reduce Map MaxConcurrency to 2, and add HTTP API default route throttling. |
| REL01-BP04 | Reliability | Not Implemented | High | No alarm on Lambda ConcurrentExecutions or Throttles; the 164 throttles were not alerted. | Alarm on account ConcurrentExecutions >= 80% of limit and on Throttles > 0. |
| REL01-BP05 | Reliability | Not Implemented | Low | No automated quota management. | Use Service Quotas CloudWatch alarms/Quota Monitor. |
| REL01-BP06 | Reliability | Not Implemented | High | Zero headroom: throttling already occurs at 10 req/s baseline (31/2400 requests returned 503). | Size quotas for peak + migration + retry storm, with at least 2x headroom. |
| REL02-BP01 | Reliability | Implemented |  | Regional HTTP API is a managed multi-AZ endpoint. | - |
| REL02-BP02 | Reliability | Not Applicable |  | No private or on-premises connectivity. | - |
| REL03-BP01 | Reliability | Implemented |  | Clear segmentation: API, writer, sync, backfill, validate and steps functions plus a control plane (template.yaml:111-245). | - |
| REL03-BP02 | Reliability | Implemented |  | Order API and migration orchestrator are separate domains; the operations table belongs to the control plane (src/cloudshift/writes.py:9-10). | - |
| REL03-BP03 | Reliability | Partially Implemented | Low | The 202 + operationId contract is clear (src/handlers_api.py:42-64), but there is no OpenAPI definition. | Publish an OpenAPI spec including the retry/idempotency contract. |
| REL04-BP01 | Reliability | Implemented |  | At-least-once SQS, 24 h stream retention and transaction conflicts are explicitly designed for (README.md:98-106; src/handlers_steps.py:29-31). | - |
| REL04-BP02 | Reliability | Implemented |  | Writes are asynchronous through SQS FIFO; readers are isolated from the copy/sync path. | - |
| REL04-BP03 | Reliability | Partially Implemented | Low | Per-operation writer work is constant; validation and report do full scans proportional to table size (src/handlers_validate.py:33-34; src/handlers_steps.py:123-124). | Move to per-segment checksums (README.md:111). |
| REL04-BP04 | Reliability | Implemented |  | operationId-based idempotency in one transaction with the fence and the order change (src/cloudshift/writes.py:30-44, 97-117; src/handlers_api.py:42-52, 88-89). | - |
| REL05-BP01 | Reliability | Partially Implemented | Medium | Writes keep being accepted during the hold (202), but a failing non-critical counter update (`_count`, src/handlers_api.py:63, 73-76) runs after SQS send and turns an accepted operation into a 5xx response. | Make counters best-effort (try/except like src/handlers_writer.py:60-68) or emit EMF metrics instead. |
| REL05-BP02 | Reliability | Not Implemented | High | No request throttling anywhere: no HTTP API throttling settings, no ESM MaximumConcurrency. Throttling happens by accident at the Lambda layer (164 throttles, 31 HTTP 503). | Configure HTTP API stage/route throttling and writer ESM MaximumConcurrency so overload is shaped, not random. |
| REL05-BP03 | Reliability | Partially Implemented | Medium | Bounded retries exist (src/cloudshift/writes.py:79-119 linear backoff without jitter; src/handlers_steps.py:32-40; ASL Retry blocks); SQS maxReceiveCount 20 (template.yaml:84); the client does not retry 503 even though operations are idempotent (scripts/loadgen.py:26-37). | Add jitter; document client retry with the same operationId on 429/503. |
| REL05-BP04 | Reliability | Partially Implemented | Low | DLQs bound poison messages (template.yaml:84-97); no alarm on ApproximateAgeOfOldestMessage. | Alarm on orders queue age (e.g. > 60 s). |
| REL05-BP05 | Reliability | Partially Implemented | Low | Client timeout 10 s (scripts/loadgen.py:26); Lambda timeouts set per function; boto3 timeouts/retries left at defaults (src/cloudshift/config.py:24-27). | Set botocore Config connect/read timeouts and retry mode `adaptive`. |
| REL05-BP06 | Reliability | Implemented |  | Functions are stateless; only a 1-second control cache (src/cloudshift/control.py:55-61). | - |
| REL05-BP07 | Reliability | Partially Implemented | Medium | The workflow pauses the consumer and can abort, but stopping an execution manually during HOLD leaves writes=HELD and the consumer disabled with no lever to restore them (statemachine/migration.asl.json:162-213). | Add an authenticated "force abort" control action and document it. |
| REL06-BP01 | Reliability | Partially Implemented | High | Only DLQ depth is monitored (template.yaml:248-276). | Monitor API 5xx/latency, Lambda errors/throttles, queue age, iterator age, execution failures. |
| REL06-BP02 | Reliability | Partially Implemented | Medium | Rich migration metrics exist only in the S3 report (src/handlers_steps.py:136-163). | Publish them as CloudWatch metrics. |
| REL06-BP03 | Reliability | Not Implemented | High | Alarms have no actions; nobody is notified (template.yaml:248-276). | Add SNS AlarmActions. |
| REL06-BP04 | Reliability | Not Implemented | Low | No automated alarm responses. | EventBridge/Lambda to re-enable the consumer when the state machine fails after cutover. |
| REL06-BP05 | Reliability | Partially Implemented | Low | JSON logs, no analysis queries or metric filters. | Add metric filters on "operation failed" and "sync failed". |
| REL06-BP06 | Reliability | Cannot Determine |  | Process question. | - |
| REL06-BP07 | Reliability | Not Implemented | Medium | No tracing (template.yaml:18-35). | Enable X-Ray. |
| REL07-BP01 | Reliability | Implemented |  | Lambda, DynamoDB on-demand (template.yaml:43, 49, 59, 68) and SQS scale automatically. | - |
| REL07-BP02 | Reliability | Implemented |  | Managed services replace impaired capacity automatically. | - |
| REL07-BP03 | Reliability | Partially Implemented | High | Scaling is automatic but capped by the 10-concurrency account limit (runtime: 164 throttles). | Raise the quota; shape consumers with MaximumConcurrency. |
| REL07-BP04 | Reliability | Partially Implemented | Low | Load test with an outside witness at 10 req/s × 240 s (scripts/loadgen.py; results/20261126T081918Z-v2/SUMMARY.md); no peak or stress test. | Add a stepped load test (10→50→100 req/s) during migration. |
| REL08-BP01 | Reliability | Partially Implemented | Low | Deployment steps in README.md:51-58 and scripts/deploy.sh. | Fold into a pipeline. |
| REL08-BP02 | Reliability | Partially Implemented | Medium | Green is functionally probed before cutover (src/handlers_validate.py:70-114); code deployments are not functionally tested. | Run a post-deploy smoke test in the pipeline. |
| REL08-BP03 | Reliability | Partially Implemented | Low | Resilience cases exist in tests (tests/test_migration.py) but are not part of deployment. | Run them in CI. |
| REL08-BP04 | Reliability | Implemented |  | Green is built beside Blue and Blue is never mutated by the migration; Lambda code is replaced immutably. | - |
| REL08-BP05 | Reliability | Partially Implemented | Medium | SAM deploy is scripted but triggered by hand (scripts/deploy.sh:8-11). | Automate via pipeline. |
| REL09-BP01 | Reliability | Not Implemented | High | No PITR or backups for Blue, Green, Operations or Control (template.yaml:39-75); the operations table is the idempotency record. | Enable PITR on all tables. |
| REL09-BP02 | Reliability | Not Implemented | Medium | No backups exist to secure. | Use AWS Backup with an encrypted vault. |
| REL09-BP03 | Reliability | Not Implemented | High | No automatic backups. | AWS Backup daily plan + PITR. |
| REL09-BP04 | Reliability | Not Implemented | Medium | No restore testing. | Quarterly restore test of the orders table. |
| REL09-BP05 | Reliability | Not Implemented | Medium | A single shared key can wipe Blue and the operations table (src/handlers_api.py:210-234); no vault lock or air-gapped copy. | Remove /demo/reset in prod; use AWS Backup Vault Lock. |
| REL10-BP01 | Reliability | Partially Implemented | Medium | Multi-AZ through managed services; single Region. | Decide on multi-Region after RTO/RPO is defined. |
| REL10-BP02 | Reliability | Partially Implemented | Low | The control record self-initializes (src/cloudshift/control.py:64-69); no automated recovery for a Region failure. | Covered by DR plan. |
| REL10-BP03 | Reliability | Not Implemented | High | All functions share one 10-concurrency pool; migration workers compete with the customer API, which is the likely cause of the 503s. | Raise quota, then reserve concurrency for ApiFunction and cap migration consumers. |
| REL11-BP01 | Reliability | Partially Implemented | High | Failures surface only via DLQ depth; 5xx and throttles are not detected. | See REL06-BP01. |
| REL11-BP02 | Reliability | Partially Implemented | Low | Before cutover every failure returns users to Blue (statemachine/migration.asl.json:330-378). | - |
| REL11-BP03 | Reliability | Partially Implemented | High | ResumeQueueConsumer (statemachine/migration.asl.json:287-306) and Report (307-329) have no Catch. If resume fails after retries the execution fails with the writer ESM disabled, so accepted orders never apply and no alarm watches queue age. | Add Catch → a recovery state that re-enables the ESM; alarm on queue age. |
| REL11-BP04 | Reliability | Partially Implemented | Medium | Correctness relies on the DynamoDB fence (data plane), but write resumption relies on Lambda UpdateEventSourceMapping, a control-plane API (statemachine/migration.asl.json:185-213, 287-306). | Keep the ESM enabled and rely only on the fence plus the short HELD visibility (src/handlers_writer.py:17), or add a fallback. |
| REL11-BP05 | Reliability | Partially Implemented | Low | The control record is read on every write (needed for the fence) and cached 1 s for reads (src/cloudshift/control.py:55-61). | - |
| REL11-BP06 | Reliability | Not Implemented | High | No notification path for availability impact. | SNS + on-call integration. |
| REL11-BP07 | Reliability | Not Implemented | Medium | No availability target; the baseline already shows 1.3% of requests failing with 503. | Define an SLO (e.g. 99.9% 2xx on order acceptance) and alarm on burn rate. |
| REL12-BP01 | Reliability | Not Implemented | Medium | No investigation playbooks. | Write playbooks for 5xx spikes, stuck queue and sync DLQ. |
| REL12-BP02 | Reliability | Partially Implemented | Low | Lessons recorded in README.md:98-106. | Formalize. |
| REL12-BP03 | Reliability | Partially Implemented | Medium | Green p95 read limit 250 ms is enforced (src/handlers_validate.py:25, 101-113); load tested only at 10 req/s; no defined throughput requirement. | Define target throughput and test it with migration in flight. |
| REL12-BP04 | Reliability | Partially Implemented | Low | Fault injection in tests (tests/sim.py) and broken-transform runs; no FIS. | Add FIS experiments. |
| REL12-BP05 | Reliability | Partially Implemented | Low | `demo-run.sh v2-broken` is a repeatable game-day-style exercise (README.md:72, 78). | Schedule game days that include throttling and failed resume. |
| REL13-BP01 | Reliability | Not Implemented | High | No RTO/RPO defined for a high-criticality order service. | Define RTO/RPO with the business. |
| REL13-BP02 | Reliability | Not Implemented | High | No DR strategy (no backups, single Region). | Start with backup-and-restore (PITR + AWS Backup cross-Region copy); revisit Global Tables if RTO demands. |
| REL13-BP03 | Reliability | Not Implemented | Medium | No DR testing. | Test restore to a new stack. |
| REL13-BP04 | Reliability | Not Applicable |  | No DR site or second Region exists (gap captured under REL13-BP02). | - |
| REL13-BP05 | Reliability | Not Implemented | Medium | No automated recovery. | Script restore + stack redeploy. |
| PERF01-BP01 | Performance efficiency | Partially Implemented | Medium | Green get p95 must be ≤ 250 ms (src/handlers_validate.py:25); no requirement for API accept latency (observed p50 336 ms, p95 794 ms, max 2.8 s). | Set an accept-latency SLO. |
| PERF01-BP02 | Performance efficiency | Implemented |  | Trade-offs documented: async 202 writes, a short hold window, full-table validation (README.md:29-35, 108-112). | - |
| PERF01-BP03 | Performance efficiency | Partially Implemented | Low | KPIs measured by loadgen and report only during runs. | Emit as CloudWatch metrics. |
| PERF01-BP04 | Performance efficiency | Not Implemented | Medium | No performance degradation alarms. | Alarm on API p95 latency and accept-to-applied lag. |
| PERF02-BP01 | Performance efficiency | Implemented |  | Lambda + Step Functions fit a spiky, event-driven workload. | - |
| PERF02-BP02 | Performance efficiency | Partially Implemented | Low | Default Lambda metrics only. | Enable Lambda Insights for the API and writer. |
| PERF02-BP03 | Performance efficiency | Partially Implemented | Low | Memory 256/512/1024 MB chosen by hand (template.yaml:22, 189, 200, 215). | Run Lambda Power Tuning on API and writer. |
| PERF02-BP04 | Performance efficiency | Partially Implemented | High | Dynamic scaling is capped by the account concurrency of 10 (runtime evidence). | Raise quota; cap migration consumers. |
| PERF02-BP05 | Performance efficiency | Not Applicable |  | No accelerated compute needs. | - |
| PERF03-BP01 | Performance efficiency | Implemented |  | DynamoDB chosen and remodelled to fit "list my orders": 59.5 → 7.6 RCU per customer list (results/20261126T081918Z-v2/SUMMARY.md:32; src/cloudshift/models.py:1-11). | - |
| PERF03-BP02 | Performance efficiency | Implemented |  | On-demand capacity, streams, TTL and FIFO chosen deliberately (template.yaml:39-97). | - |
| PERF03-BP03 | Performance efficiency | Partially Implemented | Low | ReturnConsumedCapacity is exposed in headers (src/handlers_api.py:114-117, 127-137); no DynamoDB throttle alarms. | Alarm on ThrottledRequests per table. |
| PERF03-BP04 | Performance efficiency | Partially Implemented | Medium | V2 uses Query, but every accepted write and every writer batch updates a single `COUNTERS` item (src/handlers_api.py:73-76; src/handlers_writer.py:56-68), a hot key; Blue list is a full Scan (src/handlers_api.py:128-130). | Replace COUNTERS with EMF metrics or sharded counters. |
| PERF03-BP05 | Performance efficiency | Partially Implemented | Low | Control record cached for 1 s on reads (src/cloudshift/control.py:55-61). | - |
| PERF04-BP01 | Performance efficiency | Implemented |  | All components are in one Region with no VPC/NAT hops. | - |
| PERF04-BP02 | Performance efficiency | Partially Implemented | Low | Dashboard HTML is served by Lambda on every GET / (src/handlers_api.py:240-241); no CDN. | Serve the UI from S3 + CloudFront (also enables WAF). |
| PERF04-BP03 | Performance efficiency | Not Applicable |  | No dedicated connectivity needed. | - |
| PERF04-BP04 | Performance efficiency | Implemented |  | API Gateway distributes load across managed infrastructure. | - |
| PERF04-BP05 | Performance efficiency | Not Applicable |  | Protocol is fixed by HTTP API (HTTPS); nothing to tune. | - |
| PERF04-BP06 | Performance efficiency | Cannot Determine |  | eu-west-1 chosen; customer location unknown. | Confirm the Region is close to customers. |
| PERF04-BP07 | Performance efficiency | Not Applicable |  | No network configuration to tune. | - |
| PERF05-BP01 | Performance efficiency | Partially Implemented | Medium | Performance visible only during demo runs. | CloudWatch dashboard + alarms on latency and throttles. |
| PERF05-BP02 | Performance efficiency | Implemented |  | Measured runs and pre-cutover probes (results/; src/handlers_validate.py:70-114). | - |
| PERF05-BP03 | Performance efficiency | Partially Implemented | Low | Cutover is refused automatically if Green p95 > 250 ms (src/handlers_validate.py:141-142). | - |
| PERF05-BP04 | Performance efficiency | Implemented |  | Current runtime (python3.12), Graviton, HTTP API, JSON logging (template.yaml:18-26). | - |
| PERF05-BP05 | Performance efficiency | Cannot Determine |  | Process question. | - |
| COST01-BP01 | Cost optimization | Cannot Determine |  | Budgets are account-level; none in the stack. | Add an AWS Budget. |
| COST01-BP02 | Cost optimization | Not Implemented | Low | No cost targets (e.g. cost per 1k orders). | Define a unit-cost target. |
| COST01-BP03 | Cost optimization | Partially Implemented | Low | Lifecycle scripts exist (scripts/destroy.sh); no lifecycle tracking. | Tag with lifecycle stage. |
| COST01-BP04 | Cost optimization | Implemented |  | Uses arm64, HTTP API and on-demand (template.yaml:21, 43). | - |
| COST02-BP01 | Cost optimization | Not Implemented | Low | No tags. | Add cost allocation tags. |
| COST02-BP02 | Cost optimization | Partially Implemented | Low | RCU per customer list measured (results/20261126T081918Z-v2/SUMMARY.md:32); no cost per order. | Track cost per 1k orders. |
| COST02-BP03 | Cost optimization | Not Implemented | Low | No cost anomaly detection or budget alerts in scope. | Enable Cost Anomaly Detection. |
| COST03-BP01 | Cost optimization | Partially Implemented | Low | One stack contains all resources. | Tags + Resource Explorer. |
| COST03-BP02 | Cost optimization | Partially Implemented | Medium | After cutover Blue, its stream and SyncFunction stay deployed with no decommission step; the stream keeps invoking SyncFunction (src/handlers_sync.py:28-29). | Add a decommission stage: disable stream/ESM, back up and delete Blue after a hold period. |
| COST03-BP03 | Cost optimization | Partially Implemented | Low | TTL on operations and S3 expiry exist (template.yaml:54, 107-108); Lambda log groups never expire. | Declare log groups with RetentionInDays. |
| COST04-BP01 | Cost optimization | Not Applicable |  | Single Region; negligible egress. | - |
| COST04-BP02 | Cost optimization | Not Applicable |  | No significant data transfer. | - |
| COST04-BP03 | Cost optimization | Implemented |  | Step Functions carries only counts and resume keys, never orders (statemachine/migration.asl.json:39; src/handlers_backfill.py:1-3). | - |
| COST05-BP01 | Cost optimization | Partially Implemented | Low | "Costs close to nothing when idle" (README.md:62); no explicit cost requirement. | - |
| COST05-BP02 | Cost optimization | Partially Implemented | Low | Validation full scans cost RCUs proportional to table size, twice per migration (src/handlers_validate.py:33-34). | Model scan cost for production table size. |
| COST05-BP03 | Cost optimization | Implemented |  | Serverless: no patching or idle cost (README.md:62). | - |
| COST05-BP04 | Cost optimization | Not Applicable |  | No licensed software. | - |
| COST05-BP05 | Cost optimization | Implemented |  | The migration is justified by the read cost reduction (listRcuPerCustomer 59.5 → 7.6). | - |
| COST05-BP06 | Cost optimization | Not Implemented | Low | No continuous cost analysis. | Monthly Cost Explorer review by tag. |
| COST06-BP01 | Cost optimization | Partially Implemented | Low | RCU measured; no cost model at scale. | Model costs for 1M orders. |
| COST06-BP02 | Cost optimization | Partially Implemented | Low | Memory sizes not data-driven (template.yaml:22, 189, 200, 215). | Power-tune. |
| COST06-BP03 | Cost optimization | Implemented |  | On-demand everywhere. | - |
| COST06-BP04 | Cost optimization | Implemented |  | One HTTP API and one function serve all routes. | - |
| COST07-BP01 | Cost optimization | Partially Implemented | Low | On-demand fits current volume; provisioned DynamoDB and Savings Plans not evaluated. | Re-evaluate at steady volume. |
| COST07-BP02 | Cost optimization | Cannot Determine |  | Region choice rationale not documented. | - |
| COST07-BP03 | Cost optimization | Not Applicable |  | No third-party agreements. | - |
| COST08-BP01 | Cost optimization | Partially Implemented | Low | Load modelled at 10 req/s only. | Collect real demand data. |
| COST08-BP02 | Cost optimization | Implemented |  | SQS FIFO buffers write demand (src/handlers_api.py:57-62). | - |
| COST08-BP03 | Cost optimization | Implemented |  | Resources are provisioned on demand. | - |
| COST09-BP01 | Cost optimization | Partially Implemented | Low | This review; no cadence. | Review quarterly. |
| COST09-BP02 | Cost optimization | Cannot Determine |  | Process question. | - |
| COST10-BP01 | Cost optimization | Implemented |  | The migration is automated end-to-end with Step Functions. | - |
| COST10-BP02 | Cost optimization | Not Applicable |  | No generative AI use case. | - |
| SUS01-BP01 | Sustainability | Partially Implemented | Low | Resource efficiency measured for reads (RCU/list). | Track RCU and Lambda GB-s per order. |
| SUS01-BP02 | Sustainability | Not Implemented | Low | No efficiency/footprint dashboard. | Use the Customer Carbon Footprint Tool alongside CloudWatch. |
| SUS01-BP03 | Sustainability | Cannot Determine |  | Region choice rationale not documented. | - |
| SUS02-BP01 | Sustainability | Implemented |  | Fully elastic serverless. | - |
| SUS02-BP02 | Sustainability | Implemented |  | Local moto lab and destroy script for test environments (scripts/local_lab.py; scripts/destroy.sh). | - |
| SUS02-BP03 | Sustainability | Partially Implemented | Low | Blue and its stream remain after cutover. | Decommission Blue. |
| SUS02-BP04 | Sustainability | Not Applicable |  | No provisioned baseload. | - |
| SUS03-BP01 | Sustainability | Implemented |  | Remodelled keys turn a Scan into a Query (src/handlers_api.py:123-143). | - |
| SUS03-BP02 | Sustainability | Implemented |  | SQS buffers peaks. | - |
| SUS03-BP03 | Sustainability | Partially Implemented | Low | Full-table compare for validation (src/handlers_validate.py:33-34). | Per-segment checksums. |
| SUS03-BP04 | Sustainability | Implemented |  | Graviton arm64 (template.yaml:21). | - |
| SUS04-BP01 | Sustainability | Partially Implemented | Low | TTL and S3 expiry exist; logs never expire; Blue retained. | Log retention + Blue decommission. |
| SUS04-BP02 | Sustainability | Implemented |  | Compact items (integer cents) and only counts go through Step Functions. | - |
| SUS04-BP03 | Sustainability | Implemented |  | Asynchronous event-driven design. | - |

## Critical and High Risk Findings

### F-01 — Critical · Security — The order API is unauthenticated, so every customer's orders can be read, changed or deleted by anyone
- **BPs**: SEC02-BP01, SEC02-BP04, SEC08-BP04, SEC09-BP03, SEC03-BP03, SEC07-BP02
- **Description**: The customer identity comes from the URL path. There is no authorizer on the HTTP API (implicit `ServerlessHttpApi`, `template.yaml:131-137`). Only `POST /migrations` and `POST /demo/*` are key-protected (`src/handlers_api.py:21, 262-265`). `GET /customers/{cid}/orders` returns all of a customer's orders (`src/handlers_api.py:123-143`). PATCH/DELETE mutate any order (`src/handlers_api.py:245-246`). Customer IDs in the generated data are sequential (`c-000`…`c-019`, `src/handlers_api.py:202`; `scripts/loadgen.py:97`). `GET /status` and `GET /operations/{id}` are public too, and `/status` hands out a 1-hour presigned link to the migration report (`src/handlers_api.py:153-170`).
- **Evidence**: `src/handlers_api.py:239-270`; `template.yaml:131-137`; acknowledged in `README.md:112`.
- **Impact × Likelihood**: Severe (disclosure and tampering of all order data) × High (no skill required) → **Critical**. The README correctly labels this a demo limitation. For a high-criticality order service it is a release blocker.
- **Recommendation**:
  1. Add a Cognito user pool and an HTTP API JWT authorizer on every order route. Take `customerId` from the token's `sub`/custom claim, not from the path.
  2. Move `/migrations`, `/status` and the demo routes to an operator-only route set with IAM authorization (SigV4), or delete the demo routes in production.
  3. Keep `operationId` idempotency as is.
- **Effort**: Medium (1–2 weeks including client changes). **AWS services**: Amazon Cognito, API Gateway JWT/IAM authorizers.

### F-02 — High · Reliability — Lambda concurrency starvation: the 10-unit account pool is exhausted at baseline load, producing HTTP 503s
- **BPs**: REL01-BP01, REL01-BP03, REL01-BP04, REL01-BP06, REL05-BP02, REL07-BP03, REL10-BP03, PERF02-BP04, FND04-BP05
- **Description**: Runtime evidence shows 164 throttles in 30 minutes and 31/2,400 (1.3%) client requests rejected with 503 at only 10 req/s. Nothing shapes concurrency:
  - The writer's SQS event source mapping has no `ScalingConfig.MaximumConcurrency` (`template.yaml:155-160`). With `MessageGroupId=orderId` (`src/handlers_api.py:60`), Lambda can scale the writer toward one concurrent batch per active order group.
  - The copy Map runs 4 Backfill invocations at once (`statemachine/migration.asl.json:41`).
  - SyncFunction and Validate/Steps run in parallel with them.
  - There is no HTTP API throttling.

  Reserved concurrency cannot be used as a bulkhead at this limit, because Lambda requires a minimum unreserved pool. The quota has to be raised first. Integrity was unaffected because asynchronous consumers retry. The synchronous API path has no retry, so its throttles surface directly to customers.
- **Evidence**: `template.yaml:155-160, 170-182`; `statemachine/migration.asl.json:37-42`; runtime numbers supplied; `results/20261126T081918Z-v2/SUMMARY.md:8`.
- **Impact × Likelihood**: Moderate (a subset of order submissions fail) × High (observed on every baseline run) → **High**.
- **Recommendation** (in this order):
  1. Request a Lambda concurrent-executions increase through Service Quotas. New accounts start low, and the AWS default is 1,000.
  2. Set `ScalingConfig: { MaximumConcurrency: 2 }` on the writer SQS event (the minimum allowed). This caps the writer without reserving capacity.
  3. Lower the copy Map `MaxConcurrency` to 2 and set `ParallelizationFactor: 1` explicitly on the stream.
  4. After the quota increase, give `ApiFunction` reserved concurrency so customer traffic always has headroom.
  5. Add HTTP API default route throttling (`DefaultRouteSettings.ThrottlingBurstLimit/RateLimit`) so overload becomes a clean 429 instead of a random 503.
  6. Alarm on `ConcurrentExecutions` and `Throttles` (see F-05).
- **Effort**: Low (template changes + quota request). **AWS services**: Service Quotas, Lambda ESM scaling config, API Gateway throttling.

### F-03 — High · Reliability — No backups or point-in-time recovery for any table, plus an API path that wipes the data
- **BPs**: REL09-BP01, REL09-BP02, REL09-BP03, REL09-BP04, REL09-BP05, FND04-BP06
- **Description**: None of the four tables declares `PointInTimeRecoverySpecification`, `DeletionProtectionEnabled` or a `DeletionPolicy` (`template.yaml:39-75`). There is no AWS Backup plan. `POST /demo/reset` with `{"wipe": true}` deletes every item in Blue and in the operations (idempotency) table, guarded only by the shared key (`src/handlers_api.py:210-234`). `scripts/destroy.sh` deletes the stack and its tables. After cutover the design is explicitly "fix forward on Green" (`src/handlers_steps.py:103-106`). A transformation defect that passes validation, or a later bad write, therefore has no restore point.
- **Evidence**: `template.yaml:39-75`; `src/handlers_api.py:210-234`; `scripts/destroy.sh:7-8`.
- **Impact × Likelihood**: Severe (permanent order loss) × Medium (key leakage, accidental destroy, post-cutover data bug) → **High**.
- **Recommendation**:
  1. Enable PITR and `DeletionProtectionEnabled: true` on all four tables, and add `DeletionPolicy: Retain`/`UpdateReplacePolicy: Retain` on Blue, Green and Operations.
  2. Add an AWS Backup daily plan with a vault (Vault Lock for cyber resilience).
  3. Take an on-demand backup of Green right after cutover and of Blue before decommissioning.
  4. Remove `/demo/reset` and `/demo/seed` from production builds.
- **Effort**: Low. **AWS services**: DynamoDB PITR, AWS Backup.

### F-04 — High · Reliability — Several failure paths can leave writes stalled with the API still answering 202
- **BPs**: REL11-BP03, REL11-BP04, REL05-BP07, OPS05-BP01
- **Description**: There are three ways to end up here:
  - **Resume fails after cutover.** `ResumeQueueConsumer` (`statemachine/migration.asl.json:287-306`) retries five times and has no `Catch`. If the Lambda control-plane call keeps failing, the execution fails with the writer's event source mapping disabled. Phase stays CUTOVER, the API keeps accepting orders (202) and queueing them, and nothing applies them. `StuckOrdersAlarm` only watches the DLQ (`template.yaml:263-276`), so nothing fires. Messages eventually expire at the queue's default retention.
  - **Abort fails.** `Abort` (`:330-353`) has no `Catch`. If it fails during HOLD, `writes=HELD` persists.
  - **Manual stop.** Stopping the execution by hand while in HOLD leaves writes held and the consumer disabled. No "force-abort" lever exists.
- **Evidence**: `statemachine/migration.asl.json:185-213, 287-306, 330-353`; `src/handlers_writer.py:29-32`.
- **Impact × Likelihood**: Severe (all writes stop being applied, silently) × Low (needs a control-plane or step failure) → **High**.
- **Recommendation**:
  1. Add a `Catch` on `ResumeQueueConsumer` and `Report` that routes to a `RecoverConsumer` state. That state re-enables the event source mapping with long retries and then fails loudly.
  2. Add an EventBridge rule on state machine `FAILED`/`ABORTED`/`TIMED_OUT` that notifies on-call and invokes an idempotent "ensure consumer enabled + writes OPEN unless phase is HOLD by a running execution" function.
  3. Alarm on `ApproximateAgeOfOldestMessage` for `orders.fifo` (> 60 s).
  4. Consider never disabling the event source mapping. The fence already guarantees correctness, and the 2-second held visibility (`src/handlers_writer.py:17`) limits retry churn. That removes the control-plane dependency from the recovery path entirely.
- **Effort**: Low–Medium. **AWS services**: Step Functions, EventBridge, CloudWatch.

### F-05 — High · Operational Excellence — Alarms notify nobody, and the signals that matter are not monitored
- **BPs**: OPS06-BP01, OPS06-BP03, REL06-BP01, REL06-BP03, REL11-BP01, REL11-BP06, REL01-BP04, FND03-BP03, PERF01-BP04
- **Description**: The only two alarms (`template.yaml:248-276`) have no `AlarmActions`. None of the following is alarmed:
  - API 5xx or latency
  - Lambda Errors, Throttles or ConcurrentExecutions
  - queue age or DynamoDB stream iterator age
  - DynamoDB throttles
  - state machine failures

  The 164 throttles and 31 customer-facing 503s in the baseline were found by the load generator, not by monitoring.
- **Evidence**: `template.yaml:247-276`.
- **Impact × Likelihood**: Moderate × High → **High**.
- **Recommendation**:
  1. Add an SNS topic (SSE-KMS) wired to the on-call channel.
  2. Add these alarms with that topic as `AlarmActions` and `OKActions`:
     - HTTP API `5xx` > 0.5% over 5 min
     - Lambda `Throttles` > 0 (account and per function)
     - `ConcurrentExecutions` ≥ 8
     - `orders.fifo` `ApproximateAgeOfOldestMessage` > 60 s
     - SyncFunction `IteratorAge` > 60 s
     - Step Functions `ExecutionsFailed` > 0
     - DynamoDB `ThrottledRequests` > 0
  3. Add a CloudWatch dashboard.
- **Effort**: Low. **AWS services**: CloudWatch, SNS.

### F-06 — High · Reliability — No recovery objectives and no disaster recovery strategy for a high-criticality service
- **BPs**: REL13-BP01, REL13-BP02, REL13-BP03, REL13-BP05, REL10-BP01, FND04-BP07
- **Description**: The workload runs in one Region with no RTO/RPO, no backups (F-03) and no restore or redeploy procedure. Multi-AZ resilience comes from the managed services. Regional or data-corruption recovery is undefined.
- **Evidence**: `template.yaml` (no backup, replication or global table configuration); README has no DR section.
- **Impact × Likelihood**: Severe × Low → **High**.
- **Recommendation**:
  1. Agree RTO/RPO with the business.
  2. Start with backup and restore: PITR plus AWS Backup cross-Region copy, and a scripted `sam deploy` into a second Region followed by a table restore. Test it quarterly.
  3. Move to DynamoDB Global Tables only if the RTO requires it. The fence/epoch design assumes a single writer Region, so multi-Region active-active would need a redesign of the control record. Keep it a two-way door.
- **Effort**: Medium. **AWS services**: AWS Backup, DynamoDB PITR, (optionally) Global Tables.

## Medium Risk Findings

| ID | Pillar | Finding | Evidence | Recommendation | Ledger refs |
|----|--------|---------|----------|----------------|-------------|
| F-07 | Reliability | `MarkValidating`, `HoldWrites` and `Cutover` have no `Retry` for `Lambda.TooManyRequestsException`/`ServiceException`. With the 10-unit pool, a throttle sends the migration straight to `Abort`, a spurious refusal. `Report` failure has no Catch either. | `statemachine/migration.asl.json:96-118, 162-184, 264-286` | Add the same `Retry` block used by `Preflight` (with jitter) to every Lambda task. The steps are idempotent through their conditional updates. | REL05-BP03, REL11-BP03 |
| F-08 | Security | Shared DemoKey sits in plaintext in a Lambda env var, is compared with `!=` (not constant time), is never rotated and lives in a local file and browser memory. | `template.yaml:12-16, 118`; `src/handlers_api.py:264`; `scripts/deploy.sh:6-7`; `src/ui/index.html:140-145` | Replace with IAM-authorized operator routes (F-01). Until then, keep the key in Secrets Manager, use `hmac.compare_digest` and rotate it. | SEC02-BP03, SEC02-BP05, SEC11-BP02, FND02-BP08 |
| F-09 | Operational Excellence | No CI/CD. Manual laptop deploys with `--no-confirm-changeset` and `CAPABILITY_IAM`. No aliases or canary for function code. The 19 tests do not gate deploys. | `scripts/deploy.sh:2, 8-11`; `template.yaml:111-224` | Pipeline (GitHub Actions with OIDC or CodePipeline): pytest + cfn-lint + cfn-guard → `sam deploy` with `AutoPublishAlias` and `DeploymentPreference: Canary10Percent5Minutes` plus alarm rollback. | OPS03-BP01, OPS03-BP02, OPS03-BP04, OPS04-BP01, OPS04-BP02, SEC11-BP07, REL08-BP05 |
| F-10 | Operational Excellence | No X-Ray tracing, no Step Functions execution logging, no HTTP API access logs, and Lambda log groups never expire. | `template.yaml:18-35, 227-245` | `Tracing: Active` in Globals and on the state machine; `Logging` on the state machine; access logs on the API; explicit `AWS::Logs::LogGroup` per function with retention (e.g. 30 days). | OPS01-BP02, OPS01-BP04, SEC04-BP01, REL06-BP07, COST03-BP03, FND05-BP04 |
| F-11 | Security | No edge protection or rate limiting on a public, unauthenticated API. HTTP APIs cannot attach AWS WAF directly. | `template.yaml:131-137` | CloudFront in front of the API and UI with AWS WAF (managed rules + rate-based rule) and security response headers, plus HTTP API throttling (F-02). | SEC05-BP03, SEC05-BP04, REL05-BP02 |
| F-12 | Performance | Every accepted write and every writer batch increments one `COUNTERS` item. That is a single-partition hot key on the request path, and because `_count` runs after `send_message`, a counter failure turns an already-queued operation into a 5xx. | `src/handlers_api.py:63, 73-76`; `src/handlers_writer.py:56-68` | Emit EMF metrics instead of counters. If the counter stays, wrap it in try/except as the writer does. | PERF03-BP04, REL05-BP01 |
| F-13 | Reliability | Clients have no retry contract. The API is idempotent by `operationId`, but the client drops a 503 instead of retrying, so the 31 throttled requests became 31 lost operations. | `scripts/loadgen.py:26-37, 75-80`; `src/handlers_api.py:88` | Document and implement client retry with the same `operationId` on 429/503/5xx (exponential backoff + jitter, 3 attempts). Return 429 from API throttling. | REL05-BP03, REL03-BP03 |
| F-14 | Performance | Validation and report do full-table consistent scans inside a single Lambda (300 s / 180 s timeouts). This works for ~2k orders and will fail or cost heavily at production scale. | `src/handlers_validate.py:33-34`; `src/handlers_steps.py:123-124`; `template.yaml:199, 214`; `README.md:111` | Per-segment checksum validation fanned out with a Distributed Map, comparing segment digests. Keep the exact compare for mismatching segments only. | REL04-BP03, PERF03-BP04, COST05-BP02, SUS03-BP03 |
| F-15 | Cost | Blue is not decommissioned. After cutover Blue, its stream and the SyncFunction event source mapping stay deployed indefinitely. The table keeps accruing storage cost, the stream still invokes SyncFunction for any stray Blue change, and IAM still grants CRUD on Blue. | `template.yaml:56-63, 162-182`; `src/handlers_sync.py:28-29` | Add a decommission stage after a hold period: back up Blue, disable the stream ESM, revoke Blue permissions, delete the table. | COST03-BP02, SUS02-BP03, SUS04-BP01 |
| F-16 | Security | The public API function's role can delete every order and operation record. It needs CRUD only because the demo reset shares the function. | `template.yaml:119-130` | Split operator/demo routes into a separate function and role. Grant the public function read on the order tables, PutItem/GetItem on operations and SendMessage only. | SEC03-BP01, FND02-BP05 |

## Low Risk Findings

| ID | Pillar | Title | Recommendation |
|----|--------|-------|----------------|
| F-17 | Security | Reports bucket relies on defaults: no `aws:SecureTransport` deny, no explicit SSE, no versioning or access logging (`template.yaml:99-108`) | Add a bucket policy that denies non-TLS, explicit `BucketEncryption`, and server access logging or CloudTrail data events. Declare SSE on tables and queues explicitly. (SEC09-BP02, SEC08-BP02, FND05-BP11) |
| F-18 | Cost Optimization | No tags, budgets or cost targets (`template.yaml`) | Stack tags via `sam deploy --tags`, an AWS Budget, and a unit-cost KPI (cost per 1k orders). (COST02-BP01, COST01-BP02, FND04-BP01, FND06-BP02) |
| F-19 | Security | UI renders server data with `innerHTML` and the HTML response has no security headers (`src/ui/index.html:224, 250, 256`; `src/handlers_api.py:240-241`) | Use `textContent`. Add CSP, HSTS, X-Content-Type-Options, X-Frame-Options, Referrer-Policy and Permissions-Policy headers (or a CloudFront response headers policy). (SEC11-BP02) |
| F-20 | Reliability | A failed `Report` leaves phase = CUTOVER, which blocks every future migration with 409 until a manual reset (`statemachine/migration.asl.json:307-329`; `src/handlers_api.py:178-179`) | Catch on `Report` → mark COMPLETED with verdict UNKNOWN and alarm. The report can be re-run on demand. (REL11-BP03, OPS05-BP01) |

## Cross-Pillar Trade-offs

| Trade-off | Pillars | Resolution |
|-----------|---------|------------|
| Capping the writer with `MaximumConcurrency` increases accept→applied lag during bursts | Reliability ↔ Performance | Accept it. Writes are already asynchronous (202). Watch queue age and raise the cap after the quota increase. |
| Keeping the writer's event source mapping enabled during HOLD (removes the control-plane dependency, F-04) costs extra failed invocations while writes are held | Reliability ↔ Cost/Performance | The hold lasts ~3 s and the held visibility is 2 s, so the cost is negligible. It also simplifies recovery. Recommended. |
| PITR + AWS Backup add storage cost | Reliability ↔ Cost | PITR is a small fraction of table cost at this size. Mandatory for high criticality. |
| JWT authorizer + CloudFront/WAF add a hop and per-request cost | Security ↔ Performance/Cost | JWT authorizers validate locally (low latency). CloudFront also offloads the UI from Lambda (PERF04-BP02), partly offsetting cost. |
| Reserved concurrency for the API protects customers but reduces the pool for migration workers | Reliability ↔ Performance (migration speed) | Migration speed is not customer-facing. Prioritise the API and let the copy run slower. |
| X-Ray tracing and longer log retention add cost | Operational Excellence ↔ Cost | Sample traces (e.g. 5%) and set 30-day retention. |
| Per-segment checksum validation is cheaper but less exact than a full business compare | Performance/Cost ↔ Reliability | Use checksums to locate differences, then the exact compare on mismatching segments only. The correctness guarantee is preserved. |

## Prioritize Improvements — Eisenhower Matrix

Not all findings should be addressed at once. Focus on a selected number of issues that make the most business impact and are easiest to implement. Then iterate.

```
        HIGH IMPORTANCE
             │
   ┌─────────┼─────────┐
   │  DO     │  PLAN   │
   │  FIRST  │         │
   │         │         │
───┼─────────┼─────────┼───
   │         │         │
   │DELEGATE │  DEFER  │
   │         │         │
   └─────────┼─────────┘
             │
        LOW IMPORTANCE
   LOW EFFORT    HIGH EFFORT
```

| Quadrant | Action | Findings |
|----------|--------|----------|
| **Do First** (High Importance, Low Effort) | Implement immediately | F-02, F-03, F-04, F-05, F-07, F-13 |
| **Plan** (High Importance, High Effort) | Schedule in roadmap, break into phases | F-01, F-06, F-09, F-11, F-14 |
| **Delegate** (Low Importance, Low Effort) | Batch together, assign to available team member | F-08, F-10, F-12, F-15, F-16, F-17, F-18, F-19, F-20 |
| **Defer** (Low Importance, High Effort) | Revisit in next iteration | Multi-Region active/active (beyond the F-06 backup-and-restore baseline); AWS FIS chaos program (REL12-BP04, FND04-BP08) |

### Solution Characteristics

- **F-02 Concurrency shaping**: *SMART*: by 2026-12-04, the baseline `demo-run.sh` at 10 req/s with a migration in flight completes with 0 HTTP 5xx and 0 `Throttles` on ApiFunction. *Owner*: workload engineer + account admin (quota request). *Simple*: one quota request and three template properties. *Two-way door*: every value is a parameter that can be tuned. *Pattern*: SQS ESM maximum concurrency is a documented Lambda scaling control.
- **F-03 Backups**: *SMART*: by 2026-12-01, PITR and deletion protection are enabled on all four tables, verified by restoring Green to a scratch table and comparing item counts and a business-content sample. *Owner*: workload engineer. *Simple*: template properties only.
- **F-04 Recovery path**: *SMART*: by 2026-12-11, an injected failure of `ResumeQueueConsumer` (deny `lambda:UpdateEventSourceMapping` in a test stack) results in the consumer being re-enabled automatically and an alert within 5 minutes. *Owner*: workload engineer. *Pattern*: Catch → compensating state, plus an EventBridge safety net.
- **F-05 Alerting**: *SMART*: by 2026-12-04, the 7 alarms listed in F-05 exist with SNS actions, and a test throttle produces a page within 5 minutes. *Owner*: workload engineer / SRE.
- **F-07 Step retries**: *SMART*: by 2026-12-04, every Lambda task in the ASL has a throttling `Retry`, and a test run with an artificial concurrency of 1 completes without spurious abort. *Owner*: workload engineer.
- **F-13 Client retry contract**: *SMART*: by 2026-12-04, loadgen and the UI retry 429/503 with the same `operationId` (3 attempts, jittered), and a baseline run shows 0 lost operations. *Owner*: workload engineer.
- **F-01 Authentication**: *SMART*: by 2027-01-15, every order route requires a valid Cognito JWT and `customerId` is derived from the token. A negative test (reading another customer's order) returns 403 in CI. *Owner*: workload engineer + security reviewer. *Two-way door*: the JWT authorizer can be swapped for a Lambda authorizer later.
- **F-06 DR**: *SMART*: by 2027-02-28, RTO/RPO are signed off, and a restore into a second Region meets them in a documented test. *Owner*: service owner + engineer.
- **F-09 Pipeline**: *SMART*: by 2027-01-15, every merge to main runs tests, cfn-lint and cfn-guard and deploys with canary + alarm rollback. No manual `sam deploy` to prod. *Owner*: platform/DevOps.
- **F-11 Edge**: *SMART*: by 2027-01-31, all traffic enters through CloudFront + WAF with a rate-based rule, and direct execute-api access is blocked. *Owner*: platform/security.
- **F-14 Scalable validation**: *SMART*: by 2027-03-31, the migration validates a 1M-order table in < 10 minutes using segment checksums, with exact compare on mismatches only. *Owner*: workload engineer.

## Prioritized Remediation Plan

### Quick Wins (< 1 week) — "Do First" quadrant
| Finding | Action | SMART Goal | Owner Suggestion | Effort |
|---------|--------|-----------|-----------------|--------|
| F-02 | Request a Lambda concurrency increase. Set writer ESM `ScalingConfig.MaximumConcurrency: 2`, Map `MaxConcurrency: 2`, HTTP API default route throttling. After the increase, reserve concurrency for ApiFunction. | 0 HTTP 5xx and 0 API throttles on the baseline run by 2026-12-04 | Workload engineer + account admin | 0.5 day + quota lead time |
| F-03 | PITR, `DeletionProtectionEnabled`, `DeletionPolicy: Retain` on tables; on-demand backup at cutover | Restore test passes by 2026-12-01 | Workload engineer | 0.5 day |
| F-04 | Catch → `RecoverConsumer` on ResumeQueueConsumer/Report/Abort; EventBridge rule on execution failure; queue-age alarm | Injected resume failure self-heals and alerts within 5 min by 2026-12-11 | Workload engineer | 1–2 days |
| F-05 | SNS topic + 7 alarms + dashboard | Test throttle pages within 5 min by 2026-12-04 | Workload engineer / SRE | 1 day |
| F-07 | Throttling `Retry` with jitter on every Lambda task | No spurious abort at concurrency 1 by 2026-12-04 | Workload engineer | 1 hour |
| F-13 | Client retry with the same `operationId`; return 429 from throttling | 0 lost operations on the baseline run by 2026-12-04 | Workload engineer | 0.5 day |

### Foundation (1-4 weeks) — "Plan" quadrant
| Finding | Action | Phases | Effort | Dependencies |
|---------|--------|--------|--------|--------------|
| F-01 | Cognito + JWT authorizer; operator routes on IAM auth; remove demo routes in prod | 1) Operator routes to IAM auth 2) Cognito for customers 3) Derive customerId from the token 4) Negative authz tests | 1–2 weeks | Client/UI changes; F-16 |
| F-09 | CI/CD with tests, lint, guard, canary deploys | 1) CI tests 2) Deploy from main with OIDC 3) `AutoPublishAlias` + canary + alarm rollback | 1–2 weeks | F-05 alarms for rollback |
| F-11 | CloudFront + WAF in front of the API/UI | 1) CloudFront + response headers policy 2) WAF managed + rate rules 3) Block direct execute-api | 1 week | F-01 |

### Strategic (1-3 months) — "Plan" quadrant (complex)
| Finding | Action | Phases | Effort | Dependencies |
|---------|--------|--------|--------|--------------|
| F-06 | RTO/RPO and backup-and-restore DR, tested | 1) Objectives 2) Cross-Region backup copy 3) Scripted restore 4) Quarterly test | 3–4 weeks | F-03 |
| F-14 | Segment-checksum validation with Distributed Map | 1) Checksum per segment 2) Exact compare on mismatches 3) Scale test at 1M orders | 3–4 weeks | F-02 (concurrency headroom) |

### Delegate (batch & assign) — "Delegate" quadrant
| Finding | Action | Owner Suggestion | Effort |
|---------|--------|-----------------|--------|
| F-08 | Secrets Manager + `hmac.compare_digest` + rotation (until F-01 removes the key) | Any engineer | 0.5 day |
| F-10 | `Tracing: Active`, SFN logging, API access logs, log groups with retention | Any engineer | 0.5 day |
| F-12 | Replace COUNTERS with EMF metrics, or make them best-effort | Any engineer | 0.5 day |
| F-15 | Blue decommission stage + runbook | Any engineer | 1 day |
| F-16 | Split operator function/role; least-privilege public role | Any engineer | 0.5 day |
| F-17 | Bucket TLS policy, explicit SSE, access logging | Any engineer | 2 hours |
| F-18 | Tags, budget, unit-cost KPI | Any engineer | 2 hours |
| F-19 | textContent in UI; security headers | Any engineer | 2 hours |
| F-20 | Catch on Report → COMPLETED/UNKNOWN + alarm | Any engineer | 1 hour |

### Deferred — Revisit Next Iteration
- **Multi-Region active/active (Global Tables)**: the epoch fence assumes a single authoritative control record. Revisit only if the RTO agreed under F-06 cannot be met by backup and restore.
- **AWS FIS chaos program**: worthwhile after F-02, F-04 and F-05 land. The existing moto fault tests cover correctness meanwhile.

## Next Steps
1. **Today**: file the Service Quotas request for Lambda concurrent executions in eu-west-1. Every other capacity fix depends on it (F-02).
2. **This week**: ship one template PR with writer `MaximumConcurrency`, Map `MaxConcurrency: 2`, HTTP API throttling, PITR, deletion protection, and throttling `Retry` on every Lambda task (F-02, F-03, F-07).
3. **This week**: add the SNS topic, the seven alarms and the queue-age alarm, and re-run `demo-run.sh` to confirm 0 × 5xx and that a forced throttle pages (F-05).
4. **This week**: add Catch → `RecoverConsumer` on the post-cutover states and an EventBridge failure rule, then rehearse a failed resume in a test stack (F-04).
5. **This week**: make loadgen and the UI retry 503/429 with the same `operationId`, and start the Cognito/IAM authentication design (F-13, F-01).

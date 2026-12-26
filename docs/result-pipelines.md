# Signal result actions

A result action pipeline starts when Signal saves a processed result. It matches criteria on that result and runs an ordered list of steps. Each step maps named inputs from the original result, constants, or outputs from earlier steps. A workflow can therefore send a small payload to a service and include selected response fields in a later email or notification.

## Review the pipeline behavior

Run the example with Node 22 and the repository dependencies installed.

```sh
npm run preview:result-pipeline -- examples/result-pipeline.json
```

The example matches a result whose confidence is at least 0.8, prepares its title and summary, previews a call to a web service, and uses the service's sample response in the parameters for an email template. Lowering the confidence in `result` shows the result being skipped. Use `notify` for a notification step. By default an external step has no output in a dry run. Supply a `sampleOutputs` entry by step ID when later steps need fields from a notification, email, or web service. The preview prints the matching decisions, resolved step inputs, and computed or simulated outputs. It runs locally and makes no service calls.

Criteria support all or any of the conditions, equality, field presence, text or list membership, and numeric thresholds. A reference has a source and a path. Array paths use numeric string segments. Missing fields fail a comparison or produce an explicit error if a step needs them. Each step can reference any earlier step, so reordering steps can require changing their mappings. A pipeline can use a flat list of steps for the first UI. Conditional branches and additional triggers can be introduced through a versioned definition when there is a concrete use case.

## Signal integration

| Component | Responsibility |
| --- | --- |
| Research Processing | Persist the result and publish the existing `research.processing.succeeded` event using a transactional outbox. This event currently publishes after the result commits. Closing that gap prevents a restart between commit and publish from silently losing a workflow trigger. |
| Research Data Platform | Store project-scoped workflow drafts and immutable published versions, execution and step state under workspace row-level security, and bounded retention. Track usage in the existing quota accounting and cover workflow data in workspace cancellation cleanup. |
| Pipeline worker | Consume the saved-result event over Kafka, load the exact saved result within its workspace and project, match active workflows, and advance the ordered steps. Publish commands and handle results from other services over Kafka. Keep slow actions off collection and research answer workers. |
| Research API and shared GraphQL transport | Validate and save drafts, expose dry runs using a sample or a saved result, and surface saved run history. Route new asynchronous commands through the existing Kafka bridge and use the shell's shared WebSocket for live status. Restore saved progress after a refresh. |
| Signal MFE | Add Result actions at project scope. Provide a mobile-first list of editable steps, a field picker, Move up and Move down controls, sample previews, explicit activation and pause, and a run history view. Retain the ability to preview a draft while another version is active. |
| Notification service | Add a Kafka command intake that validates requests and passes them through the existing notification request path. Use approved notification templates and the existing email archive path. Route push using the user's saved device preference. |

### Execution rules

- Start with newly processed results for the selected project. Activating a workflow applies to subsequent results. Historical replay should be an explicit action with a preview.
- Create one run per published version and saved result. Keep the exact version on the run and key each action by run and step. Duplicate Kafka events must resume or find the existing run. Persist successful outputs so retrying a failed later step does not resend an earlier notification.
- Track queued, running, succeeded, failed and skipped steps. Notification acceptance means queued for delivery. A step that requires final delivery can wait for the notification delivery event. For destinations that cannot deduplicate a request, show an ambiguous outcome for manual review instead of automatically retrying after a timeout.
- Use typed action handlers with versioned input and output schemas. An email selects a template and maps parameters. The first live push and email actions address the workflow owner. A web-service step selects a registered HTTPS connection by ID and maps a permitted request and response shape.
- Enforce endpoint ownership, verified destinations, and an outbound network policy for web-service connections. Keep credentials as secret references, limit payload sizes and execution time, and redact sensitive inputs in run history. Never use a result field or service response as a new destination URL or authorization header.
- Pause stops dispatch of pending actions. Project removal or workspace cancellation prevents dispatch of future steps and leaves cleanup to the normal workspace lifecycle.
- Configure the same capabilities in preview and production with scoped data and destinations. Exercise live delivery with preview-owned connections and test recipients before enabling workflows for a production workspace.

The first live review should follow one newly saved result from matching through a templated push to the owner's selected device or all devices, with the run visible in Signal. Then add the email handler and web-service connector to the same action contract. This PR exercises matching and data mapping through a local dry run.


## Dataset workflows (stage graph)

The Dataset Workflow builder is a separate versioned execution contract, not a
replacement for the existing saved-result, saved-finding, or API workflow types.
A project owner configures an ordered graph in which every stage takes either the
project dataset or one previous stage's output. Stages can filter by all/any of
their own criteria, aggregate by one to five configurable JSON field paths in
SQL, and produce a dataset for multiple downstream stages. A grouped row has
`group` (named keys), `count` (number of input rows), and a bounded sample of
`evidenceIds` (source artifact IDs). Use a subsequent stage to filter counts.
The preview includes actual input, match, output counts and three row samples.
Unknown values fail numeric comparisons and cannot manufacture recurring groups.
The graph rejects forward references, cycles, duplicate identifiers and unsafe
paths; it is limited to 12 stages with 20 rules each. Repeat at daily/weekly
intervals, not through unbounded in-run cycles.

The starting dataset is workspace/project scoped and selects latest revisions
and current storefront listing metrics, then deduplicates repeated review
identities and same-product copies. Apple rating counts are not downloads, and
missing download counts remain null. The 2,000 distinct-record preview cap is
explicitly surfaced; this first evaluator is intended to validate small/medium
datasets, not claim whole-market coverage. At most one owner-scoped workflow
definition is saved per project/channel with optimistic revisions and its latest
scheduled evaluation. Scheduled evaluations persist a bounded summary and do not
send email, notifications, or API requests. Selecting output action types shows
the intended route and matching record count only. Existing live result actions
remain unchanged.

Next: durable immutable dataset versions and stage runs, cursor/window or
incremental scans for large datasets, reusable workflows by ID, typed AI
extraction and investigation stage handlers, and transactional delivery outbox
adapters for the existing platform notification/email and approved API
connections. A delivered API response must become a new typed dataset, never an
untrusted destination or executable rule. Preserve owner/channel authorization,
permissions rechecks, budgets, idempotency keys, error handling and independent
delivery attempts. No MFE registry or release-channel changes are required.

### Local AI processing in recursive dataset workflows

A stage can optionally enrich every matching record using an allowlisted local
model and a configurable instruction, selected field paths, batch size (1–8),
and up to six typed nullable output fields (enum, text, number, boolean).
AI outputs appear at `ai.<stage-id>.values.<field>`; the evidence quote, model,
truncation flag and success/failure status remain attached to the record.
A subsequent stage can filter those outputs and group them with SQL or run an
independent classifier. Use the local review analysis template as a starting
point, then adjust rules to the project.

AI calls go directly to the already authorized internal Ollama service, with
no retrieval, tools, chat history, cloud provider, or paid fallback. Each request
uses a JSON schema, record IDs and exact-quote checks. The quote check verifies
presence, not the correctness of the interpretation. The selected input is
bounded to 2,400 characters per record; missing/truncated evidence requires
review. A malformed response envelope is retried once. Valid records survive
a sibling with invalid ID, schema, or missing/ungrounded evidence. Before the
stage advances, each semantic failure (including legacy failed checkpoint rows
without error codes) is eligible for one single-record repair. Repair attempts
are checkpointed and bounded by the existing call budget with capacity reserved
for downstream AI stages. Remaining unsuccessful records remain explicitly
failed with null outputs; all-null validated rows remain unlabeled. Live progress
reports pending repair rows separately. Only group valid AI labels. Model
availability and inference quality must be verified on the live cluster.

Save the definition, then Run saved workflow (or schedule it). The worker
checkpoints a scoped input snapshot and progress after each batch, using an
expiring lease and rechecking membership before saving results. A failed
worker can resume without restarting the entire run; a replayed local call
does not create an external side effect. There is a 600-call, 24-hour and
30 MiB checkpoint budget per run with a 2,000-record input cap. Only the latest
run state is retained; stage results can be inspected in pages, and the
existing storage accounting includes the workflow row. No external outputs
are delivered by this runner. Pure SQL previews remain synchronous.

Deployment: apply migration 027 before rolling processing; then deploy the
GraphQL protected-operation routes and promote the MFE through the existing
production registry workflow. No OpenWebUI settings or registry changes
are required. Compare Qwen's outputs with independently adjudicated ChatGPT
labels on the same review IDs; use status coverage, stance/issue agreement,
payment precision and evidence correctness plus SQL recurrence counts. Do
not report synthetic transport tests as a live model benchmark.

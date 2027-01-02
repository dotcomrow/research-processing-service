# Research processing service

Kafka worker for versioned artifact analysis and evidence-grounded question
answering. It combines deterministic extraction with optional Ollama summaries,
embeddings, and answers while retaining processor, model, prompt, and evidence
provenance in Yugabyte.

The initial worker:

- creates a project-scoped built-in processing pipeline;
- summarizes artifacts and classifies complaints, feature requests, strengths,
  and workarounds;
- extracts reusable concepts and source backlinks;
- optionally stores Ollama embeddings;
- updates daily concept metrics;
- retrieves evidence for focused questions and groups reviews for opportunity research.

User-scoped generated questions and answers are persisted as OpenWebUI chats.
The chat variables retain workspace/project correlation, model confidence, and
the evidence citation payload used by the research MFE. Yugabyte remains the
processing ledger and durable research/evidence store, but it is not the GUI's
question-and-answer history source.

Any collection task can optionally define an OpenWebUI extraction prompt and
request text or schema-checked JSON output. Raw artifacts remain immutable; the
extracted output becomes the analysis input and the task extraction chat ID is
stored with the analysis provenance. Video tasks may also use user-scoped
OpenWebUI speech-to-text for direct public audio or video file URLs. Media
downloads are DNS-pinned, reject private addresses and redirects to them, and
are bounded by time and byte limits before upload to OpenWebUI.

AI calls are optional. Deterministic summaries, classifications, concepts, and
answers keep the pipeline usable when Ollama or a requested model is not ready.

Artifact processing can also be tuned through the generic `research-policy`
Drools container. Rules can choose AI/deterministic summarization, embeddings,
concept limits, observation thresholds, opportunity scores, priority, revisit
timing, and investigation promotion. Every result is recorded in
`research.decisions`; the worker executes the action plan and uses an audited
built-in policy when KIE is disabled or unavailable. The deployed configuration
enables KIE now that `research-policy` is published and STARTED.

```sh
cp .env.example .env
npm install
npm run dev
```

See [Signal result actions](docs/result-pipelines.md) for the pipeline preview and integration design.

Validation:

```sh
npm run typecheck
npm test
npm run build
kubectl apply --dry-run=client -f manifests/
```

## Testing paid software opportunities

1. Deploy the review-aware collector and processing worker, then the API and MFE. Create a new collection task with one review per record. Select **Review analysis** or send `{"enabled":true,"profile":"review-v1"}` as `queryDefinition.ai_extraction` to the API. The API supplies the prompt, schema and output format. Apple sources can pin a numeric string `track_id`.
2. Check the processing run's `ai_extraction_status`. Only successful, tagged JSON that passes field validation and contains a quote from the body is used as review evidence. The worker stores the result in `artifact_analyses.result.custom_extraction` and projects validated fields into `evidence_items.provenance.review_v1`. It skips the second AI summary for this profile. Failed or missing analyses stay unclassified. Recollect historical reviews on a new connection, since a policy reevaluation does not run extraction.
3. Ask “Which recurring software problems are people paying to solve? Rank three opportunities with evidence for and against each.” Both answer paths group all eligible records in the active project before choosing up to 12 examples. They exclude listings, retain the latest Apple review version and collapse identical content. The selector compares job keys, payment evidence, complaints and benefits. It reserves a second example where available for the top three jobs. Ordinary keyword questions use the existing evidence excerpts.
4. In Result actions, preview a condition such as `{"path":["paymentEvidence"],"operator":"equals","value":"yes"}`. The other available fields are `paidFor`, `stance`, `problemKey`, `problem`, `workaround`, `outcome`, `reason` and `evidenceQuote`. The confidence score is separate from payment evidence.

A quote check verifies text presence. Inspect the original when deciding whether the purchase is relevant. Job keys are generated independently and only identical keys are combined. Broad keys can combine several defects and synonyms can split related reports. Counts describe the collected sample and cannot establish unique buyers, demand for a proposed product or willingness to switch. Mixed reviews contribute to both problems and benefits. Older summaries can supply unclassified examples but do not contribute to purchase counts.

Run `npm test` to exercise SQL against embedded PostgreSQL and verify tenant isolation, review edits, missing extractions, citation limits, feedback mapping, and both result-action channels. No external database or model is needed for these regression tests.

## License

Original work in this repository is licensed under the
[GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).
Third-party materials and files with separate license notices retain their own terms.

## Dataset workflow integrations

Create an enabled HTTPS receiver in Signal's dataset workflow editor and attach
it to a stage with **Run Integration**. Integrations belong to the signed-in
owner, workspace, and release channel. Choose the output paths to send from
each record. The worker sends one JSON POST per record with `runId`, `stageId`,
and a `record` object keyed by the selected paths. Paths with no value are
sent as null. Previews only show how many records would be sent.

The receiver must make its write idempotent using the HTTPS `Idempotency-Key`
header, and return a successful HTTP response with JSON `{"accepted":true}`
only after the write has been committed. The worker pauses on an unsuccessful
delivery. Resume from Signal to replay from the last acknowledged record with
the same keys. A lease can expire before the worker checkpoints its last
receipts, so a receiver must acknowledge previously accepted keys again.
Editing or disabling an integration invalidates its selection in saved
workflows until the owner selects its current version.

The receiver owns its authorization and downstream database credentials. Signal
accepts public HTTPS URLs and does not accept credentials in URLs. When a
receiver writes to a database, it can use the stage ID to route
records and stable source identities to upsert across distinct runs. The existing
dataset input handles up to 2,000 project records per evaluation.

### Workflow starts, lists, and configuration

The editor can start runs manually, daily, weekly, or as a continuation of a
workflow in another project owned by the same user in the same workspace and
release channel. A stage consumes the original input, the processed output of
an earlier stage, or the original records that failed that earlier stage's
rules. A workflow can finish by starting another saved workflow with an input
or stage list, or by using the next workflow's own project data. The selected
revision must remain current. The worker queues the continuation in the same
database transaction as parent completion, waits for a busy target rather than
overwriting its pending run, and checks lineage for cycles.

Importable JSON uses `kind: "signal.dataset-workflow"`, `version: 1`, a name,
schedule, definition, and optional named integration bindings. Import validates
and loads a draft. A named binding resolves to an enabled integration in the
owner's workspace and release channel. Saving and running remain explicit.

### Map structured source fields

Set `definition.sourceFields` to a list of mappings such as
`[{ "path": "attributes.status", "as": "status" }]`. Signal makes the value
available as `record.status` for rules, AI inputs, grouping, and integrations.
The path addresses the stored inline JSON for each record in the project. The
structured input preserves distinct external identities even when bodies are
identical and chooses the latest capture of each identity. Missing paths
resolve to null. The combined projection for any record is limited to 16 KiB;
the run reports an initialization error if a projection exceeds that limit.

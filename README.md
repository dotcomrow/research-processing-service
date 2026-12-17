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
- performs keyword evidence retrieval and generates cited answers.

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

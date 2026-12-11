# Temporal Crash Course

Small Python examples that build from a direct PDF-processing script to durable Temporal workflows. The repository contains a plain S3-to-Markdown pipeline, the same pipeline split into Temporal activities, and an AI-assisted contract review flow with parallel PDF summaries and human review.

## Contents

| Path | What it demonstrates |
| --- | --- |
| `apps/pdf-extraction-01-plain/` | Download a PDF from S3-compatible storage, convert it to Markdown with PyMuPDF4LLM, then upload the Markdown. |
| `apps/pdf-extraction-02-temporal/` | Run the PDF pipeline as a Temporal workflow with separate download, extraction, and upload activities. |
| `apps/ai-contract-review/` | Summarize contract PDFs concurrently, synthesize a report with OpenAI, and wait for reviewer approval or revision. |
| `apps/client-app/` | FastAPI endpoints for starting workflows, checking status, reading reports, and sending human review decisions. |
| `setup/services/` | Example systemd unit files for a local Temporal deployment and a PDF worker. |
| `setup/temporal-server-operations/` | Optional Temporal server operations checkout. It is a separate Git repository and is not included in this repository's commits. |

## Requirements

- Python 3.12 or newer (`.python-version` specifies the project version).
- [`uv`](https://docs.astral.sh/uv/) for environment and dependency management, or another tool that can install the dependencies in `pyproject.toml`.
- A running Temporal server for the workflow examples. The client and workers must connect to the same namespace and task queue.
- S3 or S3-compatible object storage with credentials and a bucket containing the input PDFs.
- An OpenAI API key for the AI contract review workflow.
- Docker Compose if you use the optional local Temporal server setup.

## Install

From the repository root:

```bash
uv sync
```

This creates `.venv` and installs the dependencies from `pyproject.toml` and `uv.lock`. Activate the environment if you want to use `python` directly:

```bash
# macOS / Linux / Git Bash
source .venv/bin/activate

# Windows PowerShell
.venv\Scripts\Activate.ps1
```

Alternatively, prefix commands below with `uv run --` (for example, `uv run -- python worker.py`).

## Configuration

Each app calls `load_dotenv()` and reads its configuration from environment variables. Put a `.env` file in the app directory from which you run the command, or export the same variables in your shell. `.env` files are ignored by Git; never commit credentials.

### PDF storage settings

Both PDF pipelines and the contract review worker need S3-compatible storage settings:

```dotenv
AWS_ACCESS_KEY_ID=your-access-key
AWS_SECRET_ACCESS_KEY=your-secret-key
AWS_REGION=your-region
AWS_S3_ENDPOINT_URL=https://your-s3-endpoint
S3_BUCKET=your-bucket
TEMP_DIR=/tmp/temporal-crash-course
```

Use the endpoint required by your storage provider. For AWS S3, set the endpoint to the appropriate regional S3 endpoint. `TEMP_DIR` must be writable by the process.

### Temporal settings

The Temporal PDF worker and API client use these settings:

```dotenv
TEMPORAL_HOST=localhost:7233
TEMPORAL_NAMESPACE=default
TEMPORAL_PDF_PROCESS_TASK_QUEUE=pdf-process-queue
TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE=contract-review-queue
```

The contract review worker uses `TEMPORAL_TASK_QUEUE`; set it to the same value as `TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE`:

```dotenv
TEMPORAL_TASK_QUEUE=contract-review-queue
```

### OpenAI setting

The contract review activities also need:

```dotenv
OPENAI_API_KEY=your-openai-api-key
```

Create separate app-local `.env` files as needed. For example, the PDF worker needs storage and Temporal settings; the contract review worker needs storage, Temporal, and OpenAI settings; the API client needs Temporal settings only. These scripts expect required variables at startup and will fail if they are missing.

## Run the plain PDF pipeline

Create `apps/pdf-extraction-01-plain/.env` with the PDF storage settings. From that directory, run:

```bash
cd apps/pdf-extraction-01-plain
python process_pdf.py s3://your-bucket/path/to/document.pdf
```

The script downloads the input PDF, extracts Markdown, and uploads a sibling `.md` object to the same bucket. It prints the resulting S3 URI when finished.

## Run the Temporal PDF pipeline

1. Start a Temporal server and make sure the configured host and namespace are reachable.
2. Create `apps/pdf-extraction-02-temporal/.env` with the PDF storage and Temporal PDF settings.
3. In one terminal, start the worker:

   ```bash
   cd apps/pdf-extraction-02-temporal
   python worker.py
   ```

4. Start the API client in another terminal with its own `.env` containing the Temporal settings:

   ```bash
   cd apps/client-app
   uvicorn main:app --reload
   ```

5. Submit a PDF workflow. The API is available at `http://127.0.0.1:8000`, and interactive API documentation is at `http://127.0.0.1:8000/docs`.

   ```bash
   curl -X POST http://127.0.0.1:8000/process-pdf-execute \
     -H 'Content-Type: application/json' \
     -d '{"s3_path":"s3://your-bucket/path/to/document.pdf"}'
   ```

   `/process-pdf-execute` waits for completion and returns the workflow ID and result. `/process-pdf-start` starts the same workflow and returns the ID immediately; query `/workflow/status/{workflow_id}` to inspect it.

## Run contract review

Start the Temporal server, then start the review worker and API client in separate terminals. The review worker needs storage settings, `OPENAI_API_KEY`, `TEMPORAL_HOST`, `TEMPORAL_NAMESPACE`, and `TEMPORAL_TASK_QUEUE`. The API client needs the Temporal settings, including `TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE`.

```bash
cd apps/ai-contract-review
python worker.py
```

```bash
cd apps/client-app
uvicorn main:app --reload
```

Start a review with one or more PDF S3 URIs:

```bash
curl -X POST http://127.0.0.1:8000/contract-review/start \
  -H 'Content-Type: application/json' \
  -d '{"s3_paths":["s3://your-bucket/contracts/contract-a.pdf","s3://your-bucket/contracts/contract-b.pdf"],"max_revisions":2}'
```

The response contains a workflow ID. Use it with these endpoints:

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/contract-review/{workflow_id}/status` | Check execution status and, while running, workflow progress. |
| `GET` | `/contract-review/{workflow_id}/report` | Read the report while the workflow is running. |
| `POST` | `/contract-review/{workflow_id}/assign` | Assign a reviewer. JSON body: `{"name":"Reviewer Name"}`. |
| `POST` | `/contract-review/{workflow_id}/revise` | Request a revision. JSON body: `{"feedback":"Describe the changes needed"}`. |
| `POST` | `/contract-review/{workflow_id}/approve` | Approve the current report. |

The workflow fans out to a child workflow for each PDF, combines the summaries and risks, and asks the model to synthesize a report. It then waits for an `approve` or `revise` decision. The default review wait is up to three days per review cycle; `max_revisions` controls the number of revision cycles.

## Optional local Temporal server

`setup/temporal-server-operations/` is a separate checkout with its own Git history, not a submodule of this repository. Obtain and configure that checkout separately if you want to use its Docker Compose files. Its Compose configuration and environment file live under `setup/temporal-server-operations/compose/`; choose a Compose file there and provide the settings it expects before starting it.

The systemd examples in `setup/services/` contain machine-specific absolute paths. Review and edit those paths, the service user, and the selected Compose configuration before installing them. They are examples rather than portable installation scripts.

## Notes

- The PDF and contract inputs are S3 URIs in the form `s3://bucket/key/to/file.pdf`.
- The Temporal worker must poll the task queue used by the API client for that workflow type.
- The standalone PDF script and the Temporal worker are separate examples; running the worker alone does not expose an HTTP API.
- `requirements.txt` is a secondary pinned dependency list. The project definition and lockfile are the recommended source for setting up the complete environment.

## License

The repository includes the MIT License in [`LICENSE`](LICENSE).

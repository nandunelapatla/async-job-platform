# Elastic Asynchronous Task Execution & Dead-Letter Queue Orchestrator

A job platform on AWS. Clients submit work and get a tracking ID straight away. SQS buffers
the jobs, Lambda workers process them, and jobs that cannot succeed are kept in a dead-letter
queue (DLQ) where they can be inspected, corrected and replayed.

**Live demo:** http://15.134.8.107:8000 (needs an API key; interactive API docs are at `/docs`)

## Architecture

```mermaid
flowchart LR
    Client -->|POST /jobs| API[FastAPI on EC2]
    API -->|1. save job| DB[(DynamoDB)]
    API -->|2. queue job| Q[SQS job queue]
    Q --> W[Lambda workers]
    W -->|status, duration, errors| DB
    W -->|permanent failure| DLQ[SQS dead-letter queue]
    Q -->|5 failed deliveries| DLQ
    API -->|inspect and replay| DLQ
    R[Reconciler Lambda, every 2 min] -->|repair stuck jobs| DB
    R -->|re-send| Q
```

| Objective | Where |
|---|---|
| Async submission returning tracking IDs | `src/api/app.py` |
| Durable buffering with SQS | `template.yaml`, `src/shared/queue.py` |
| Stateless, idempotent Lambda workers | `src/worker/handler.py`, `claim()` in `src/shared/store.py` |
| Visibility timeout, retries, DLQ isolation | `template.yaml`, `src/worker/handler.py` |
| Lifecycle status, duration, failure reasons | `src/shared/store.py` |
| Synthetic burst load test | `loadtest/burst.py` |

## Job lifecycle

```
PENDING -> QUEUED -> RUNNING -> SUCCEEDED
                      |   ^
                      v   |
                    RETRYING
                      |
                      v
                 DEAD_LETTERED -> (replay) -> PENDING
```

## Design decisions

- **Duplicate deliveries:** SQS can deliver a message twice. A worker must claim the job with a
  conditional write before running it, so a finished or running job is skipped.
- **Crashed workers:** a claim is a 90-second lease. If a worker dies, the job can be claimed
  again, and the old worker can no longer write a result.
- **Visibility timeout is 360s**, six times the 60s worker timeout, as AWS recommends.
- **Retries:** each job sets `maxAttempts` (1-5) and `backoffSeconds` (1-60). The delay doubles
  every attempt, with jitter. Permanent errors skip retries and go straight to the DLQ.
- **Batches:** workers report failures per message, so one bad job does not retry the others.
- **Failed sends:** a job is saved before it is queued. If SQS is unavailable, the job stays
  `PENDING` and the reconciler sends it later.
- **Concurrency** is capped on the SQS trigger, so throttling cannot push healthy jobs into the DLQ.

**Known limits**

- If a worker crashes after doing its work but before saving the result, the job runs again. Job
  functions with outside side effects must be safe to repeat.
- The API uses plain HTTP, so the API key is not encrypted in transit. Use it for demos only, or
  put HTTPS in front.
- The API runs on one EC2 instance. If it is down, queued jobs still run but new ones are refused.

## API

Every route except `/`, `/docs` and `/health` needs an `X-API-Key` header. Try them at `/docs`.

| Method | Path | Purpose |
|---|---|---|
| POST | `/jobs` | Submit a job. Returns 202 and a `jobId`. Optional `Idempotency-Key` header |
| GET | `/jobs/{jobId}` | Status, attempts, duration, result and failure reason |
| GET | `/jobs?status=SUCCEEDED` | Recent jobs in one status |
| GET | `/stats` | Job counts and queue depths |
| GET | `/dlq` | Dead-lettered jobs and their reasons |
| POST | `/dlq/{jobId}/replay` | Run one again, optionally with `{"payload": {...}}` |
| POST | `/dlq/replay?limit=100` | Run many again |

```json
{"type": "flaky", "payload": {"failTimes": 2}, "retry": {"maxAttempts": 4, "backoffSeconds": 2}}
```

Job types: `word_count`, `slow_report`, `flaky` and `always_fail`. Add more in
`src/shared/job_types.py`.

## Run locally (no AWS account needed)

Needs Python 3.11 or newer. In PowerShell:

```powershell
py -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\python -m pytest
.venv\Scripts\python local/run.py
```

Open http://localhost:8000 and enter the key `local-development-key`. The local version uses an
in-memory imitation of AWS and does not run the scheduled reconciler.

## Deploy to AWS

1. Install the tools, then reopen the terminal:

   ```powershell
   winget install Amazon.AWSCLI
   winget install Amazon.SAM-CLI
   ```

2. Connect your AWS account by following the AWS CLI sign-in guide, and check it with
   `aws sts get-caller-identity`. Set a budget alert in the AWS console.
3. Push this project to a **public** GitHub repo. EC2 downloads the API code from it.
4. Make an API key and keep it somewhere safe, not in the repo:

   ```powershell
   [guid]::NewGuid().ToString("N")
   ```

5. Deploy. Enter the repo URL and API key when asked, and accept the other defaults:

   ```powershell
   sam deploy --guided
   ```

6. Open the `ApiUrl` shown at the end. The first start takes a few minutes.

The stack uses your region's default VPC.

**If the API does not open,** connect to the instance with Session Manager in the EC2 console and
read `/var/log/cloud-init-output.log`, then `sudo journalctl -u jobs-api`.

**After pushing API changes,** run this on the instance:

```bash
cd /opt/jobs && sudo git pull && sudo /opt/jobs-venv/bin/pip install -r src/api/requirements.txt && sudo systemctl restart jobs-api
```

For changes to workers or `template.yaml`, run `sam deploy` again.

## Burst test

```powershell
$env:JOBS_API_KEY = "your-api-key"
.venv\Scripts\python loadtest/burst.py --url http://YOUR-IP:8000 --jobs 1000
```

It sends a shuffled mix (85% succeed first time, 10% fail once or twice and then succeed, 5%
always fail), waits for the queue to drain, and checks the outcome of every job. It passes only if
no job is lost and only the always-failing jobs are dead-lettered. Run it while nothing else is
using the platform. The report and a queue-depth timeline (CSV) are saved in `results/`.

Dropped connections are retried with the same `Idempotency-Key`, so a retry cannot create a second job.

Results on AWS (Sydney, `t3.micro` API, 5 concurrent workers, 21 December 2026):

| Run | Jobs sent | Accepted | Succeeded | Dead-lettered | Peak waiting in SQS | Seconds to drain | Passed |
|---|---|---|---|---|---|---|---|
| 1 | 1,000 | 996 | 946 | 50 | 568 | 49.8 | No |
| 2 | 1,000 | 1,000 | 950 | 50 | 411 | 46.4 | Yes |

In run 1, four submissions failed on the client side and the script did not retry them. The API logged
no errors, and every accepted job finished as expected. Run 2 added the retries: 17 dropped
connections were retried and no job was lost or duplicated.

## Remove everything

This deletes all AWS resources in the stack, including job data:

```powershell
sam delete
```

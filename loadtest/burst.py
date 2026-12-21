"""Send a burst of mixed jobs, wait for the queue to drain and check every job's outcome.

    python loadtest/burst.py --url http://YOUR-IP:8000 --jobs 1000

The API key is read from the JOBS_API_KEY environment variable. Exits with 1 on failure.
"""
import argparse
import csv
import json
import os
import random
import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

ACTIVE = ("PENDING", "QUEUED", "RUNNING", "RETRYING")


def make_jobs(count: int) -> list[dict]:
    """85% succeed first time, 10% fail once or twice first, 5% always fail."""
    jobs = []
    for number in range(count):
        slot = number % 20
        if slot == 0:
            job = {"type": "always_fail"}
        elif slot <= 2:
            job = {"type": "flaky", "payload": {"failTimes": slot},
                   "retry": {"maxAttempts": 4, "backoffSeconds": 2}}
        elif slot <= 5:
            job = {"type": "slow_report", "payload": {"seconds": 0.5}}
        else:
            job = {"type": "word_count", "payload": {"text": f"synthetic burst job {number}"}}
        jobs.append(job)
    random.shuffle(jobs)
    return jobs


def expected_status(job: dict) -> str:
    return "DEAD_LETTERED" if job["type"] == "always_fail" else "SUCCEEDED"


def percentile(values: list[int], percent: int):
    values = sorted(values)
    return values[min(len(values) - 1, len(values) * percent // 100)] if values else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--jobs", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=40)
    parser.add_argument("--timeout", type=int, default=1800, help="seconds to wait for draining")
    parser.add_argument("--out", default="results")
    args = parser.parse_args()
    if not os.environ.get("JOBS_API_KEY"):
        parser.error("set the JOBS_API_KEY environment variable first")

    client = httpx.Client(
        base_url=args.url, timeout=30, headers={"X-API-Key": os.environ["JOBS_API_KEY"]},
        limits=httpx.Limits(max_connections=args.concurrency + 1))

    submit_errors = Counter()

    def submit(job):
        # Retrying with the same key is safe: the API returns the original job.
        headers = {"Idempotency-Key": str(uuid.uuid4())}
        for attempt in range(4):
            try:
                response = client.post("/jobs", json=job, headers=headers)
                response.raise_for_status()
                return response.json()["jobId"]
            except httpx.HTTPStatusError as error:
                submit_errors[f"HTTP {error.response.status_code}"] += 1
            except httpx.HTTPError as error:
                submit_errors[type(error).__name__] += 1
            time.sleep(2 ** attempt)
        return None

    def status_of(job_id):
        for attempt in range(3):
            try:
                response = client.get(f"/jobs/{job_id}")
                if response.status_code == 404:
                    return {"status": "MISSING"}
                response.raise_for_status()
                return response.json()
            except httpx.HTTPError:
                time.sleep(1 + attempt)
        return {"status": "UNKNOWN"}

    jobs = make_jobs(args.jobs)
    timeline = []
    with ThreadPoolExecutor(args.concurrency) as pool:
        print(f"Submitting {len(jobs)} jobs...", flush=True)
        start = time.monotonic()
        futures = [pool.submit(submit, job) for job in jobs]

        last_print = 0.0
        while True:
            submitted = all(f.done() for f in futures)
            try:
                stats = client.get("/stats").raise_for_status().json()
            except httpx.HTTPError as error:
                print(f"  stats unavailable: {error!r}", flush=True)
                stats = None
            elapsed = time.monotonic() - start
            if stats:
                timeline.append({"seconds": round(elapsed, 1), **stats["jobs"], **stats["queue"]})
                active = sum(stats["jobs"][name] for name in ACTIVE)
                if elapsed - last_print > 5:
                    waiting = stats["queue"]["waiting"]
                    print(f"  {elapsed:5.0f}s  active={active}  waiting={waiting}", flush=True)
                    last_print = elapsed
                if submitted and active == 0:
                    break
            if elapsed > args.timeout:
                print("Timed out waiting for the queue to drain")
                break
            time.sleep(1)
        drained_after = time.monotonic() - start

        ids = [f.result() for f in futures]
        accepted = [(job, job_id) for job, job_id in zip(jobs, ids) if isinstance(job_id, str)]
        print("Checking every job...", flush=True)
        views = list(pool.map(lambda pair: status_of(pair[1]), accepted))

    wrong = [{"jobId": job_id, "expected": expected_status(job), "actual": view["status"]}
             for (job, job_id), view in zip(accepted, views)
             if view["status"] != expected_status(job)]
    waits = [v["queueWaitMs"] for v in views if v.get("queueWaitMs") is not None]
    report = {
        "requested": len(jobs),
        "accepted": len(accepted),
        "rejected": len(jobs) - len(accepted),
        "submitErrorsRetried": dict(submit_errors),
        "outcomes": dict(Counter(v["status"] for v in views)),
        "unexpectedOutcomes": len(wrong),
        "secondsToDrain": round(drained_after, 1),
        "peakActiveJobs": max((sum(t[name] for name in ACTIVE) for t in timeline), default=0),
        "peakQueueWaiting": max((t["waiting"] for t in timeline), default=0),
        "queueWaitMsP50": percentile(waits, 50),
        "queueWaitMsP95": percentile(waits, 95),
        "passed": len(accepted) == len(jobs) and not wrong,
    }

    out = Path(args.out)
    out.mkdir(exist_ok=True)
    name = time.strftime("burst-%Y%m%d-%H%M%S")
    (out / f"{name}.json").write_text(json.dumps({**report, "wrong": wrong[:50]}, indent=2))
    if timeline:
        with open(out / f"{name}.csv", "w", newline="") as file:
            writer = csv.DictWriter(file, timeline[0].keys())
            writer.writeheader()
            writer.writerows(timeline)
    print(json.dumps(report, indent=2))
    print(f"Saved {out / name}.json and .csv")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())

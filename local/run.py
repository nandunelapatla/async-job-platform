"""Run the whole platform on this computer without an AWS account.

    python local/run.py

Data is kept in memory and disappears when you stop it.
"""
import os
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "src")]

import uvicorn
from moto import mock_aws
from moto.core.botocore_stubber import BotocoreStubber

from local import fake_aws

WORKERS = 5


def make_moto_thread_safe():
    """moto's in-memory data is not safe to use from several threads, unlike real AWS."""
    lock = threading.RLock()
    original = BotocoreStubber.__call__

    def locked(self, *args, **kwargs):
        with lock:
            return original(self, *args, **kwargs)

    BotocoreStubber.__call__ = locked


def poll():
    from worker.handler import lambda_handler
    while True:
        try:
            if not fake_aws.deliver_batch(lambda_handler):
                time.sleep(0.2)
        except Exception as error:
            print(f"local worker error: {error!r}", flush=True)
            time.sleep(1)


def main():
    make_moto_thread_safe()
    fake_aws.set_fake_credentials()
    os.environ.setdefault("API_KEY", "local-development-key")
    port = int(os.environ.get("PORT", "8000"))
    with mock_aws():
        fake_aws.create_resources()
        from api.app import app
        for _ in range(WORKERS):
            threading.Thread(target=poll, daemon=True).start()
        print(f"Open http://localhost:{port} and use API key: {os.environ['API_KEY']}", flush=True)
        uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()

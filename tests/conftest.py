import os

import pytest
from moto import mock_aws

from local import fake_aws

fake_aws.set_fake_credentials()
os.environ["API_KEY"] = "test-key-for-pytest"


@pytest.fixture(autouse=True)
def cloud():
    with mock_aws():
        fake_aws.create_resources()
        yield


@pytest.fixture
def client():
    from fastapi.testclient import TestClient

    from api.app import app
    return TestClient(app, headers={"X-API-Key": os.environ["API_KEY"]})


@pytest.fixture
def submit(client):
    def _submit(job_type, payload=None, headers=None, **retry):
        response = client.post("/jobs", headers=headers, json={
            "type": job_type, "payload": payload or {}, "retry": retry})
        assert response.status_code == 202, response.text
        return response.json()["jobId"]
    return _submit

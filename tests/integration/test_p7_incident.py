import json

from iss_fake import FakeResponse, HttpFake
from test_http_api import api_request, free_port, job_body, run_worker, running_server

from tradelab.storage.migrate import migrate


def test_moex_outage_can_be_reconstructed_from_job_events(tmp_path, contract_cases):
    database = tmp_path / "jobs.sqlite3"
    migrate(database)
    instrument = contract_cases["instrument"]
    port = free_port()
    api_logs = []
    with running_server(database, port, instrument["ticker"], logs=api_logs):
        created = api_request(port, "/jobs", method="POST", body=job_body(contract_cases), key="p7-fake-outage")
        assert created["status"] == 202
        job_id = created["body"]["id"]
        with HttpFake([FakeResponse(b"{}", status=503)]) as fake:
            executed = run_worker(database, job_id, instrument, fake.url)
        assert len(fake.requests) == 2 and fake.requests[0] == fake.requests[1]
        status = api_request(port, created["headers"]["Location"])
        assert status["status"] == 200
        assert status["body"]["state"] == "failed"
        assert status["body"]["error"]["code"] == "market_data_unavailable"
        assert status["body"]["snapshot_id"] is None

    created_event, state_event = map(json.loads, api_logs[0].splitlines())
    started_event, failed_event = map(json.loads, executed.stderr.splitlines())
    events = (created_event, started_event, failed_event, state_event)
    assert [event["event"] for event in events] == ["http.request", "job.started", "job.finished", "http.request"]
    assert {event["job_id"] for event in events} == {job_id}
    correlation_id = created["headers"]["X-Correlation-ID"]
    assert correlation_id != status["headers"]["X-Correlation-ID"]
    assert [event["correlation_id"] for event in events] == [
        correlation_id, correlation_id, correlation_id, status["headers"]["X-Correlation-ID"],
    ]
    assert (failed_event["outcome"], failed_event["error_code"]) == ("failed", "market_data_unavailable")

    for event in events:
        print(json.dumps(event))

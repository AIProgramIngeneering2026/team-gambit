from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

from tradelab.domain.job import Job, JobFailure
from tradelab.domain.job_analysis import (
    AnalysisTool,
    InvalidAnalysisProposal,
    MockAnalysisTool,
    generate_analysis_proposal,
)


@pytest.fixture
def failed_job():
    now = datetime.now(UTC)
    running = Job("job-id", now).enqueue(now).start(
        "worker", now, lease_expires_at=now + timedelta(seconds=30), deadline_at=now + timedelta(minutes=5)
    )
    return running.fail("worker", JobFailure("market_data_unavailable", "private provider message"), now)


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"decision": "accept"}, "invalid_shape"),
        ({"status": "completed"}, "invalid_shape"),
        ({"action": "run_again"}, "unsupported_action"),
        ({"reason": "  "}, "invalid_reason"),
        ({"evidence": []}, "invalid_evidence"),
        ({"evidence": [{"field": "state", "value": "completed"}]}, "invalid_evidence"),
        ({"evidence": [{"field": "job_id", "value": "job-id"}]}, "invalid_evidence"),
        ({"evidence": [{"field": "state", "value": "failed", "decision": "accept"}]}, "invalid_evidence"),
        (
            {"evidence": [{"field": "state", "value": "failed"}, {"field": "error_code", "value": "invented"}]},
            "invalid_evidence",
        ),
        ({"confidence": 1.1}, "invalid_confidence"),
        ({"confidence": -0.1}, "invalid_confidence"),
        ({"confidence": float("nan")}, "invalid_confidence"),
        ({"confidence": float("inf")}, "invalid_confidence"),
        ({"confidence": True}, "invalid_confidence"),
        ({"confidence": "1"}, "invalid_confidence"),
    ],
)
def test_analysis_rejects_bad_tool_response(failed_job, change, code):
    tool = Mock(spec=AnalysisTool)
    sample = MockAnalysisTool().analyze({"state": "failed", "error_code": "market_data_unavailable"})
    tool.analyze.return_value = {**sample, **change}

    with pytest.raises(InvalidAnalysisProposal, match=f"^{code}$"):
        generate_analysis_proposal(failed_job, tool)


@pytest.mark.parametrize("confidence", [0, 1])
def test_analysis_uses_only_allowed_fields_and_accepts_confidence_bounds(failed_job, confidence):
    tool = Mock(spec=AnalysisTool)
    context = {"state": "failed", "error_code": "market_data_unavailable"}
    sample = MockAnalysisTool().analyze(context)
    tool.analyze.return_value = {**sample, "confidence": confidence}

    assert generate_analysis_proposal(failed_job, tool) == tool.analyze.return_value
    tool.analyze.assert_called_once_with(context)


def test_failed_job_with_other_error_has_only_state_as_evidence():
    now = datetime.now(UTC)
    job = Job("job-id", now).enqueue(now).fail_to_start(JobFailure("strategy_unavailable", "internal message"), now)

    proposal = generate_analysis_proposal(job, MockAnalysisTool())

    assert proposal["action"] == "inspect_job_failure"
    assert proposal["evidence"] == [{"field": "state", "value": "failed"}]


def test_market_data_action_requires_market_data_evidence():
    now = datetime.now(UTC)
    job = Job("job-id", now).enqueue(now).fail_to_start(JobFailure("strategy_unavailable", "Fixture"), now)
    tool = Mock(spec=AnalysisTool)
    tool.analyze.return_value = {
        "action": "check_market_data_source",
        "reason": "Проверьте источник свечей.",
        "evidence": [{"field": "state", "value": "failed"}],
        "confidence": 0.8,
    }

    with pytest.raises(InvalidAnalysisProposal, match="^invalid_evidence$"):
        generate_analysis_proposal(job, tool)

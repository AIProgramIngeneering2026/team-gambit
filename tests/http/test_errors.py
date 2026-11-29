import json
from uuid import UUID

import pytest

from tradelab.domain.job import InvalidTransition, JobState
from tradelab.domain.strategy_tool import ToolError
from tradelab.http.errors import APIError, ErrorMiddleware, json_response


@pytest.mark.parametrize(("error", "status", "code"), [
    (ToolError("invalid_params", "Неверные параметры", "params.fast", "out_of_range"), 422, "invalid_params"),
    (ToolError("unknown_operation", "Неизвестная стратегия", "strategy", "not_found"), 422, "unknown_operation"),
    (InvalidTransition("job", JobState.COMPLETED, JobState.RUNNING), 409, "job_state_conflict"),
    (APIError("job_not_found", "Задание не найдено"), 404, "job_not_found"),
    (RuntimeError("SELECT secret FROM /private/database"), 500, "internal_error"),
])
def test_errors_have_contract_status_and_safe_body(send_request, error, status, code):
    def app(environ, start):
        raise error

    response = send_request(ErrorMiddleware(app))
    body = json.loads(response["body"])["error"]
    assert response["status"] == status
    assert body["code"] == code
    assert isinstance(body["details"], dict)
    assert body["message"]
    assert str(UUID(body["correlation_id"])) == response["headers"]["X-Correlation-ID"]
    assert b"SELECT" not in response["body"]
    assert b"/private" not in response["body"]


def test_success_preserves_body_and_supplied_correlation_id(send_request):
    correlation = "11111111-1111-4111-8111-111111111111"
    def app(environ, start):
        return json_response(start, 200, {"ok": True})

    response = send_request(ErrorMiddleware(app), headers={"HTTP_X_CORRELATION_ID": correlation})
    assert response["status"] == 200
    assert json.loads(response["body"]) == {"ok": True}
    assert response["headers"]["X-Correlation-ID"] == correlation


def test_exception_during_response_iteration_returns_single_error(send_request):
    def app(environ, start):
        start("200 OK", [])
        yield b"partial"
        raise RuntimeError("secret")

    response = send_request(ErrorMiddleware(app))
    assert response["status"] == 500
    assert json.loads(response["body"])["error"]["code"] == "internal_error"

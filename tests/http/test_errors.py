import json
import socket
from threading import Thread
from uuid import UUID
from wsgiref.simple_server import make_server

import pytest

from tradelab.domain.job import InvalidTransition, JobState
from tradelab.domain.strategy_tool import ToolError
from tradelab.http.__main__ import RequestHandler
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


def test_unknown_strategy_allowed_names_follow_openapi(send_request):
    def app(environ, start):
        raise ToolError("unknown_operation", "Нет стратегии", "strategy", "not_found",
                        allowed=("buy_and_hold", "sma_crossover"))

    response = send_request(ErrorMiddleware(app))
    assert response["status"] == 422
    assert json.loads(response["body"])["error"]["details"]["allowed"] == {
        "values": ["buy_and_hold", "sma_crossover"],
    }


def test_response_close_failure_uses_the_same_error_format(send_request):
    class Response:
        def __iter__(self):
            return iter([b"partial"])

        def close(self):
            raise RuntimeError("SELECT private SQL")

    def app(environ, start):
        start("200 OK", [])
        return Response()

    response = send_request(ErrorMiddleware(app))
    assert response["status"] == 500
    assert json.loads(response["body"])["error"]["code"] == "internal_error"
    assert b"SELECT" not in response["body"]


def test_http_error_log_does_not_expose_exception_or_request_data(send_request, caplog):
    secret = "artificial-secret-in-request-and-exception"

    def app(environ, start):
        raise RuntimeError(secret)

    response = send_request(
        ErrorMiddleware(app),
        path=f"/{secret}",
        body=secret.encode(),
        headers={"HTTP_X_API_KEY": secret, "HTTP_X_CORRELATION_ID": secret},
    )
    event = json.loads(caplog.records[-1].getMessage())
    assert response["status"] == 500
    assert event["error_code"] == "internal_error" and event["level"] == "ERROR"
    assert event["correlation_id"] == response["headers"]["X-Correlation-ID"]
    assert secret not in caplog.text


def test_http_outcome_uses_the_returned_status(send_request, caplog):
    def app(environ, start):
        return json_response(start, 503, {"ready": False})

    response = send_request(ErrorMiddleware(app))

    assert response["status"] == 503
    event = json.loads(caplog.records[-1].getMessage())
    assert (event["status"], event["outcome"], event["level"]) == (503, "failed", "ERROR")


def test_http_parser_does_not_log_raw_request_target(capsys):
    def app(environ, start):
        pytest.fail("The malformed request must never reach the application")

    secret = "artificial-secret-in-query"
    with make_server("127.0.0.1", 0, app, handler_class=RequestHandler) as server:
        handler = Thread(target=server.handle_request)
        handler.start()
        try:
            with socket.create_connection(("127.0.0.1", server.server_port), timeout=5) as client:
                client.sendall(f"GET /jobs?value={secret} extra HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
                assert b"400" in client.recv(4096).split(b"\r\n", 1)[0]
        finally:
            handler.join(timeout=5)
        assert not handler.is_alive()

    assert secret not in capsys.readouterr().err

import json
import logging
from http import HTTPStatus
from uuid import UUID, uuid4

from tradelab.diagnostics import log_event
from tradelab.domain.job import InvalidTransition
from tradelab.domain.strategy_tool import ToolError

_STATUS = {
    "malformed_request": 400, "missing_idempotency_key": 400, "invalid_idempotency_key": 400,
    "unauthorized": 401, "not_found": 404, "job_not_found": 404, "comparison_not_found": 404,
    "analysis_proposal_not_found": 404, "method_not_allowed": 405,
    "idempotency_key_reused": 409, "job_state_conflict": 409, "analysis_decision_conflict": 409,
    "result_not_ready": 409, "result_not_available": 409, "job_not_analyzable": 409,
    "payload_too_large": 413,
    "invalid_params": 422, "unknown_operation": 422, "too_many_active_jobs": 429,
    "internal_error": 500, "invalid_market_data": 502, "invalid_analysis_proposal": 502,
    "market_data_unavailable": 503, "analysis_tool_timeout": 504,
}


class APIError(Exception):
    def __init__(self, code: str, message: str, details=None, *, headers=()):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = dict(details or {})
        self.status = _STATUS[code]
        self.headers = list(headers)


def json_response(start_response, status: int, body, headers=()):
    encoded = json.dumps(body, ensure_ascii=True, allow_nan=False, default=dict).encode("utf-8")
    start_response(f"{status} {HTTPStatus(status).phrase}", [
        ("Content-Type", "application/json"), ("Content-Length", str(len(encoded))), *headers,
    ])
    return [encoded]


class ErrorMiddleware:
    """Обрабатывает ошибки до начала ответа и выдаёт идентификатор запроса."""

    def __init__(self, application):
        self.application = application

    def __call__(self, environ, start_response):
        try:
            correlation = str(UUID(environ.get("HTTP_X_CORRELATION_ID", "")))
        except (ValueError, AttributeError):
            correlation = str(uuid4())
        environ["tradelab.correlation_id"] = correlation
        pending = {}

        def record_response(status, error_code=None):
            level = logging.ERROR if status >= 500 else logging.WARNING if status >= 400 else logging.INFO
            log_event(
                "http.request",
                environ.get("tradelab.operation", "http.request"),
                correlation_id=correlation,
                job_id=environ.get("tradelab.job_id"),
                proposal_id=environ.get("tradelab.proposal_id"),
                status=status,
                outcome="failed" if status >= 400 else "success",
                error_code=error_code,
                level=level,
            )

        def capture(status, headers, exc_info=None):
            pending.update(status=status, headers=headers)

        try:
            # Материализация также перехватывает исключение при итерации ответа.
            response = self.application(environ, capture)
            try:
                chunks = list(response)
            finally:
                if hasattr(response, "close"):
                    response.close()
            if "status" not in pending:
                raise RuntimeError("Приложение не начало HTTP-ответ")
        except Exception as error:
            if isinstance(error, ToolError) and error.code in ("invalid_params", "unknown_operation"):
                details = dict(error.details)
                if isinstance(details.get("allowed"), (tuple, list)):
                    details["allowed"] = {"values": list(details["allowed"])}
                error = APIError(error.code, error.message, details)
            elif isinstance(error, InvalidTransition):
                error = APIError("job_state_conflict", error.message, {
                    "job_id": error.details["job_id"], "current_state": error.details["from_state"],
                })
            if not isinstance(error, APIError):
                error = APIError("internal_error", "Внутренняя ошибка сервера")
            record_response(error.status, error.code)
            return json_response(start_response, error.status, {"error": {
                "code": error.code, "message": error.message,
                "details": error.details, "correlation_id": correlation,
            }}, [*error.headers, ("X-Correlation-ID", correlation)])
        headers = [(name, value) for name, value in pending["headers"] if name.lower() != "x-correlation-id"]
        start_response(pending["status"], [*headers, ("X-Correlation-ID", correlation)])
        record_response(int(pending["status"].split()[0]))
        return chunks

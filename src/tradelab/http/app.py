import json
import math
import re
from uuid import UUID

from tradelab.domain.job import JobState

from .documents import job_document, result_document
from .errors import APIError, ErrorMiddleware, json_response
from .validation import invalid


def _bad_constant(value):
    raise ValueError("Неверное JSON-число")


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Число за пределами представимого диапазона")
    return number


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Повтор ключа JSON")
        result[key] = value
    return result


def _read_json_object(environ):
    try:
        length = int(environ.get("CONTENT_LENGTH") or "0")
    except ValueError:
        raise APIError("malformed_request", "Неверный размер тела") from None
    if length < 0:
        raise APIError("malformed_request", "Неверный размер тела")
    if length > 65536:
        raise APIError("payload_too_large", "Тело запроса превышает 64 КиБ", {"reason": "too_large"})
    if environ.get("CONTENT_TYPE", "").split(";")[0].strip().lower() != "application/json":
        raise APIError("malformed_request", "Нужен Content-Type application/json")
    try:
        raw = environ["wsgi.input"].read(length)
        if len(raw) != length:
            raise ValueError("Неполное тело запроса")
        body = json.loads(
            raw.decode("utf-8"), parse_constant=_bad_constant, parse_float=_finite_float, object_pairs_hook=_object
        )
        if not isinstance(body, dict):
            raise ValueError("Нужен JSON-объект")
    except (ValueError, UnicodeError, RecursionError):
        raise APIError("malformed_request", "Тело должно быть корректным JSON-объектом") from None
    return body


def _validate_job_id(job_id):
    try:
        UUID(job_id)
    except ValueError:
        raise APIError("job_not_found", "Задание не найдено") from None


def _decision_arguments(body):
    if body.keys() - {"choice", "comment"}:
        invalid("decision", "unknown_field")
    choice = body.get("choice")
    if choice not in ("accept", "reject"):
        invalid("choice", "invalid_format")
    comment = body.get("comment")
    if not isinstance(comment, str) or not comment.strip() or "\x00" in comment:
        invalid("comment", "invalid_format")
    try:
        comment.encode("utf-8")
    except UnicodeEncodeError:
        invalid("comment", "invalid_format")
    return choice, comment


class JobApplication:
    def __init__(self, gateway, api_keys):
        self.gateway = gateway
        self.api_keys = dict(api_keys)
        if not self.api_keys or any(not key or not value for key, value in self.api_keys.items()):
            raise ValueError("Нужны ключи API и идентификаторы клиентов")

    def __call__(self, environ, start_response):
        method, path = environ["REQUEST_METHOD"], environ["PATH_INFO"]
        if path in ("/health/live", "/health"):
            live = path == "/health/live"
            environ["tradelab.operation"] = "health.liveness" if live else "health.readiness"
            if method != "GET":
                raise APIError("method_not_allowed", "Метод не поддерживается", headers=[("Allow", "GET")])
            headers = [("Cache-Control", "no-store")]
            if live:
                return json_response(start_response, 200, {"status": "ok"}, headers)
            ready = self.gateway.is_ready()
            status = "ok" if ready else "unavailable"
            body = {"status": status, "checks": {"database": status}}
            return json_response(start_response, 200 if ready else 503, body, headers)

        client = self.api_keys.get(environ.get("HTTP_X_API_KEY", ""))
        if client is None:
            raise APIError("unauthorized", "Неверный или отсутствующий ключ клиента")
        if path == "/jobs":
            environ["tradelab.operation"] = "job.create"
            if method != "POST":
                raise APIError("method_not_allowed", "Метод не поддерживается", headers=[("Allow", "POST")])
            return self._create(environ, start_response, client)
        analysis = re.fullmatch(r"/jobs/([^/]+)/analysis(?:/([^/]+)/decision)?", path)
        if analysis is not None:
            return self._analysis(environ, start_response, client, method, *analysis.groups())
        match = re.fullmatch(r"/jobs/([^/]+)(/result)?", path)
        if match is None:
            raise APIError("not_found", "Путь не найден")
        environ["tradelab.operation"] = "job.read" if match[2] is None else "job.result"
        if method != "GET":
            raise APIError("method_not_allowed", "Метод не поддерживается", headers=[("Allow", "GET")])
        job_id = match[1]
        _validate_job_id(job_id)
        job = self.gateway.get_owned(client, job_id)
        environ["tradelab.job_id"] = job.id
        if match[2] is None:
            return json_response(start_response, 200, job_document(job))
        if job.state in (JobState.CREATED, JobState.QUEUED, JobState.RUNNING):
            raise APIError("result_not_ready", "Результат ещё не готов", {"reason": "job_not_finished"})
        if job.state is not JobState.COMPLETED:
            raise APIError("result_not_available", "Результат недоступен", {"current_state": job.state.value})
        return json_response(start_response, 200, result_document(job))

    def _analysis(self, environ, start_response, client, method, job_id, proposal_id):
        allowed = ("GET", "POST") if proposal_id is None else ("PUT",)
        if method not in allowed:
            raise APIError("method_not_allowed", "Метод не поддерживается", headers=[("Allow", ", ".join(allowed))])
        _validate_job_id(job_id)
        if proposal_id is not None:
            environ["tradelab.operation"] = "job.analysis.decide"
            choice, comment = _decision_arguments(_read_json_object(environ))
            current = self.gateway.read_analysis(client, job_id)
            environ["tradelab.job_id"] = current["job_id"]
            proposal = current.get("proposal")
            if proposal is not None and proposal["id"] == proposal_id:
                environ["tradelab.proposal_id"] = proposal_id
            document = self.gateway.decide_analysis(client, job_id, proposal_id, choice, comment)
        elif method == "POST":
            environ["tradelab.operation"] = "job.analysis.request"
            document = self.gateway.request_analysis(client, job_id)
        else:
            environ["tradelab.operation"] = "job.analysis.read"
            document = self.gateway.read_analysis(client, job_id)
        environ["tradelab.job_id"] = document["job_id"]
        proposal = document.get("proposal")
        if proposal is not None:
            environ["tradelab.proposal_id"] = proposal["id"]
        return json_response(start_response, 200, document, [("Cache-Control", "no-store")])

    def _create(self, environ, start_response, client):
        body = _read_json_object(environ)
        key = environ.get("HTTP_IDEMPOTENCY_KEY")
        if key is None:
            raise APIError(
                "missing_idempotency_key",
                "Заголовок Idempotency-Key обязателен",
                {
                    "field": "Idempotency-Key",
                    "reason": "required",
                },
            )
        if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", key) is None:
            raise APIError(
                "invalid_idempotency_key",
                "Неверный Idempotency-Key",
                {
                    "field": "Idempotency-Key",
                    "reason": "invalid_format",
                },
            )
        job, replayed = self.gateway.create(client, key, body, correlation_id=environ["tradelab.correlation_id"])
        environ["tradelab.job_id"] = job.id
        headers = [("Idempotent-Replayed", "true")] if replayed else [("Location", f"/jobs/{job.id}")]
        return json_response(start_response, 200 if replayed else 202, job_document(job), headers)


def create_app(gateway, api_keys):
    return ErrorMiddleware(JobApplication(gateway, api_keys))

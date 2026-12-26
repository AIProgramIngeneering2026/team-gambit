from collections.abc import Mapping
from types import MappingProxyType
from typing import Protocol, TypedDict

from .job import Job, JobState

_ACTION_EVIDENCE = {
    "review_backtest_result": ("state", "completed"),
    "check_market_data_source": ("error_code", "market_data_unavailable"),
    "inspect_job_failure": ("state", "failed"),
}
_RESPONSE_FIELDS = frozenset({"action", "reason", "evidence", "confidence"})


class AnalysisEvidence(TypedDict):
    field: str
    value: str


class AnalysisProposal(TypedDict):
    action: str
    reason: str
    evidence: list[AnalysisEvidence]
    confidence: int | float


class AnalysisTool(Protocol):
    def analyze(self, context: Mapping[str, str]) -> object: ...


class JobNotAnalyzable(ValueError):
    pass


class InvalidAnalysisProposal(ValueError):
    pass


class MockAnalysisTool:
    """Советы для тестового запуска с заранее подготовленными ответами."""

    def analyze(self, context: Mapping[str, str]) -> AnalysisProposal:
        field = "state"
        if context["state"] == JobState.COMPLETED:
            action = "review_backtest_result"
            reason = "Бэктест завершён. Сверьте его метрики и историю сделок."
        elif context.get("error_code") == "market_data_unavailable":
            field = "error_code"
            action = "check_market_data_source"
            reason = "Данные для бэктеста недоступны. Проверьте источник свечей MOEX ISS."
        else:
            action = "inspect_job_failure"
            reason = "Бэктест завершился ошибкой. Проверьте причину в журнале задания."
        return {
            "action": action,
            "reason": reason,
            "evidence": [{"field": field, "value": context[field]}],
            "confidence": 0.8,
        }


def generate_analysis_proposal(job: Job, tool: AnalysisTool) -> AnalysisProposal:
    if job.state not in (JobState.COMPLETED, JobState.FAILED):
        raise JobNotAnalyzable(job.state.value)
    context = {"state": job.state.value}
    if job.error is not None and job.error.code == "market_data_unavailable":
        context["error_code"] = job.error.code
    response = tool.analyze(MappingProxyType(context))
    return _validate_proposal(response, context)


def _validate_proposal(response: object, context: Mapping[str, str]) -> AnalysisProposal:
    if not isinstance(response, dict) or response.keys() != _RESPONSE_FIELDS:
        raise InvalidAnalysisProposal("invalid_shape")
    action = response["action"]
    if not isinstance(action, str) or action not in _ACTION_EVIDENCE:
        raise InvalidAnalysisProposal("unsupported_action")
    reason = response["reason"]
    if not isinstance(reason, str) or not reason.strip():
        raise InvalidAnalysisProposal("invalid_reason")
    confidence = response["confidence"]
    if type(confidence) not in (int, float) or not 0 <= confidence <= 1:
        raise InvalidAnalysisProposal("invalid_confidence")
    facts = response["evidence"]
    if not isinstance(facts, list) or not facts:
        raise InvalidAnalysisProposal("invalid_evidence")

    evidence: list[AnalysisEvidence] = []
    for fact in facts:
        if not isinstance(fact, dict) or fact.keys() != {"field", "value"}:
            raise InvalidAnalysisProposal("invalid_evidence")
        field, value = fact["field"], fact["value"]
        if not isinstance(field, str) or not isinstance(value, str) or context.get(field) != value:
            raise InvalidAnalysisProposal("invalid_evidence")
        evidence.append({"field": field, "value": value})

    required_field, required_value = _ACTION_EVIDENCE[action]
    if {"field": required_field, "value": required_value} not in evidence:
        raise InvalidAnalysisProposal("invalid_evidence")

    return {"action": action, "reason": reason, "evidence": evidence, "confidence": confidence}

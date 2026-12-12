"""Versioned JSON contracts shared by the Pi orchestrator and Forge.

The contracts live next to this module so they remain available when Forge is
installed as a Python package. Call :func:`validate_contract` at every service
or stage boundary before accepting an artifact.
"""
from __future__ import annotations

import json
from functools import lru_cache
from importlib.resources import files
from typing import Any

from jsonschema import FormatChecker, ValidationError
from jsonschema.validators import validator_for
from .artifact_semantics import (
    STRUCTURED_ARTIFACT_CONTRACTS, structured_artifact_format_checker, validate_artifact_semantics,
)

_CONTRACT_FILES = {
    "task_run": "task-run.schema.json",
    "clarification_artifact": "clarification-artifact.schema.json",
    "execution_plan_artifact": "execution-plan-artifact.schema.json",
    "chart_artifact": "chart-artifact.schema.json",
    "chart_artifact_v2": "chart-artifact-v2.schema.json",
    "technical_report_artifact": "technical-report-artifact.schema.json",
    "report_bundle_artifact": "report-bundle-artifact.schema.json",
    "publication_artifact": "publication-artifact.schema.json",
    "metric_definition_artifact": "metric-definition-artifact.schema.json",
    "query_result_artifact": "query-result-artifact.schema.json",
    "analysis_artifact": "analysis-artifact.schema.json",
    "advisory_artifact": "advisory-artifact.schema.json",
    "rendered_output_artifact": "rendered-output-artifact.schema.json",
    "resource_ref_v1": "resource-ref-v1.schema.json",
    "principal_context_v1": "principal-context-v1.schema.json",
    "delegated_mandate_v1": "delegated-mandate-v1.schema.json",
    "policy_decision_v1": "policy-decision-v1.schema.json",
    "datasource_binding_v1": "datasource-binding-v1.schema.json",
    "registry_binding_v1": "registry-binding-v1.schema.json",
    "governance_action_catalog_v1": "governance-action-catalog-v1.schema.json",
    "benchmark_failure_v1": "benchmark-failure-v1.schema.json",
    "query_candidate_v1": "query-candidate-v1.schema.json",
    "evaluation_suite_v1": "evaluation-suite-v1.schema.json",
    "evaluation_run_manifest_v1": "evaluation-run-manifest-v1.schema.json",
    "enforce_query_request_v1": "enforce-query-request-v1.schema.json",
    "enforce_query_approval_v1": "enforce-query-approval-v1.schema.json",
    "enforce_query_response_v1": "enforce-query-response-v1.schema.json",
    "explain_query_response_v1": "explain-query-response-v1.schema.json",
    "mandate_issue_v1": "mandate-issue-v1.schema.json",
    "issued_mandate_v1": "issued-mandate-v1.schema.json",
    "governance_bootstrap_v1": "governance-bootstrap-v1.schema.json",
    "enforce_query_request_v2": "enforce-query-request-v2.schema.json",
    "enforce_query_action_v2": "enforce-query-action-v2.schema.json",
    "enforce_query_response_v2": "enforce-query-response-v2.schema.json",
    "explain_query_response_v2": "explain-query-response-v2.schema.json",
    "product_projection_v1": "product-projection-v1.schema.json",
    "audit_summary_v1": "audit-summary-v1.schema.json",
}


def contract_names() -> tuple[str, ...]:
    """Return the stable public names of all available contracts."""
    return tuple(_CONTRACT_FILES)


@lru_cache(maxsize=None)
def load_contract(name: str) -> dict[str, Any]:
    """Load a contract by public name.

    Raises:
        ValueError: if ``name`` is not a registered contract.
    """
    try:
        filename = _CONTRACT_FILES[name]
    except KeyError as exc:
        available = ", ".join(_CONTRACT_FILES)
        raise ValueError(f"Unknown contract {name!r}; available: {available}") from exc

    resource = files(__package__).joinpath(filename)
    return json.loads(resource.read_text(encoding="utf-8"))


@lru_cache(maxsize=None)
def _compiled_validator(name: str) -> Any:
    schema = load_contract(name)
    validator_class = validator_for(schema)
    validator_class.check_schema(schema)
    checker = structured_artifact_format_checker if name in STRUCTURED_ARTIFACT_CONTRACTS else FormatChecker()
    return validator_class(schema, format_checker=checker)


def validate_contract(name: str, instance: Any) -> None:
    """Validate an instance against a versioned contract.

    ``jsonschema.ValidationError`` is intentionally allowed to propagate so API
    and orchestration layers can translate it into their own bounded error type.
    """
    _compiled_validator(name).validate(instance)
    if name in STRUCTURED_ARTIFACT_CONTRACTS:
        validate_artifact_semantics(name, instance)
    if name in {"mandate_issue_v1", "issued_mandate_v1"}:
        policy = instance if name == "mandate_issue_v1" else instance["policy"]
        allowed = policy["allowed_tables"]
        if not allowed or not set(policy["autonomous_tables"]).issubset(allowed):
            raise ValidationError("autonomous_tables must be a subset of nonempty allowed_tables")
    if name == "governance_bootstrap_v1":
        teams = {team["team_id"]: team for team in instance["teams"]}
        principals = {p["principal_id"]: p for p in instance["principals"]}
        bindings = {(b["channel"], b["external_user_id"]) for b in instance["channel_bindings"]}
        if (len(teams) != len(instance["teams"]) or
                len(principals) != len(instance["principals"]) or
                len(bindings) != len(instance["channel_bindings"])):
            raise ValidationError("governance manifest contains duplicate identifiers")
        for principal in instance["principals"]:
            if principal["team_id"] not in teams:
                raise ValidationError("principal references unknown team")
            if principal["principal_type"] != "human" and principal["role"] != "member":
                raise ValidationError("only human principals can be admin or reviewer")
        if any(binding["principal_id"] not in principals for binding in instance["channel_bindings"]):
            raise ValidationError("channel binding references unknown principal")

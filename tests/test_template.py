"""Pins the deploy-time settings that the code's behaviour depends on, read from service/template.yaml."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from agent_runs.config import Settings

TEMPLATE = Path(__file__).parent.parent / "service" / "template.yaml"


class _CfnLoader(yaml.SafeLoader):
    """SafeLoader that keeps CloudFormation short-form tags (!Ref, !Sub, ...) as their raw value."""


def _any_tag(loader: yaml.SafeLoader, _: str, node: yaml.Node) -> Any:
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    return loader.construct_mapping(node)  # type: ignore[arg-type]


_CfnLoader.add_multi_constructor("!", _any_tag)
CFN = yaml.load(TEMPLATE.read_text(), Loader=_CfnLoader)
RES, PARAMS = CFN["Resources"], CFN["Parameters"]


def test_api_function_outlives_every_stream() -> None:
    """A stream must end by itself (reader's cap) before Lambda kills the function mid-write."""
    settings = Settings(table="t", queue_url="q", openai_secret="s")
    assert RES["Fn"]["Properties"]["Timeout"] >= settings.max_stream_s + 30


def test_api_gateway_waits_as_long_as_the_api_function() -> None:
    integration = CFN["Resources"]["Api"]["Properties"]["Body"]["paths"]["/{proxy+}"]
    millis = integration["x-amazon-apigateway-any-method"]["x-amazon-apigateway-integration"][
        "timeoutInMillis"
    ]
    assert millis >= RES["Fn"]["Properties"]["Timeout"] * 1000


def test_worker_errors_fail_the_invocation_so_sqs_retries() -> None:
    """The Web Adapter reports any HTTP status as success unless listed here (off by default)."""
    codes = RES["WorkerFn"]["Properties"]["Environment"]["Variables"].get("AWS_LWA_ERROR_STATUS_CODES", "")
    assert codes == "500-599"


def test_visibility_timeout_is_six_worker_timeouts() -> None:
    assert PARAMS["QueueVisibilityS"]["Default"] >= 6 * RES["WorkerFn"]["Properties"]["Timeout"]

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


PATHS: dict[str, Any] = RES["Api"]["Properties"]["Body"]["paths"]


def _integration(path: str) -> dict[str, Any]:
    integration: dict[str, Any] = next(iter(PATHS[path].values()))["x-amazon-apigateway-integration"]
    return integration


def _route(method: str, url: str) -> str | None:
    """Which function API Gateway (REST) invokes, by its rule: at each level a literal or {param}
    resource wins over a greedy sibling, and the greedy one then never sees that subtree. None
    stands for API Gateway's 403 "Missing Authentication Token". One refinement observed on AWS
    (2026-12-03): a method the matched resource lacks falls to the greedy sibling at that level
    (POST /api/runs/r1/stream reached the API function's 405)."""
    tree = [p.strip("/").split("/") for p in PATHS]
    node: list[str] = []
    for seg in url.strip("/").split("/"):
        level = [p for p in tree if p[: len(node)] == node and len(p) > len(node)]
        children = {p[len(node)] for p in level}
        params = [c for c in children if c.startswith("{") and not c.endswith("+}")]
        exact = seg if seg in children else (params[0] if params else None)
        if exact is None:
            greedy = next((c for c in children if c.endswith("+}")), None)
            if greedy is None:
                return None
            node.append(greedy)
            break
        node.append(exact)
    path = "/" + "/".join(node)
    ops = PATHS.get(path, {})
    op = ops.get(method.lower()) or ops.get("x-amazon-apigateway-any-method")
    if op is None and node:
        siblings = [p for p in PATHS if p.rsplit("/", 1)[0] == path.rsplit("/", 1)[0] and p.endswith("+}")]
        op = PATHS[siblings[0]].get("x-amazon-apigateway-any-method") if siblings else None
    if op is None:
        return None
    uri: str = op["x-amazon-apigateway-integration"]["uri"]
    return "StreamFn" if "${StreamFn.Arn}" in uri else "Fn" if "${Fn.Arn}" in uri else None


def test_every_client_route_reaches_its_function() -> None:
    routes: dict[tuple[str, str], str | None] = {
        ("POST", "/api/chats/c1/runs"): "Fn",
        ("GET", "/api/runs/r1"): "Fn",
        ("GET", "/api/runs/r1/events"): "Fn",
        ("POST", "/api/runs/r1/cancel"): "Fn",
        ("POST", "/api/runs/r1/input"): "Fn",
        ("GET", "/api/runs/r1/stream"): "StreamFn",
        ("POST", "/api/runs/r1/stream"): "Fn",  # GET only on the stream resource; the app answers 405
        ("GET", "/docs"): "Fn",
    }
    assert {r: _route(*r) for r in routes} == routes


def test_stage_throttle_covers_idle_viewers_polling() -> None:
    """Every idle viewer polls status; the stage limit must not shed starts below that load."""
    viewers = PARAMS["StreamConcurrency"]["Default"]  # at least as many idle as streaming
    settings = Settings(table="t", queue_url="q", openai_secret="s")
    limit = RES["ApiStage"]["Properties"]["MethodSettings"][0]["ThrottlingRateLimit"]
    assert PARAMS[limit]["Default"] >= 10 * viewers / settings.idle_poll_s


def test_streams_run_on_their_own_function() -> None:
    """Viewers get their own function and reserved concurrency, so open streams can never use up
    the concurrency that starting, steering and cancelling runs need."""
    uri = _integration("/api/runs/{run_id}/stream")["uri"]
    assert "${StreamFn.Arn}" in uri and "${Fn.Arn}" not in uri
    stream = RES["StreamFn"]["Properties"]
    assert stream["ReservedConcurrentExecutions"] == "StreamConcurrency"
    assert stream["Environment"]["Variables"]["AWS_LWA_INVOKE_MODE"] == "RESPONSE_STREAM"
    assert "${StreamFn.Arn}" not in _integration("/{proxy+}")["uri"]


def test_stream_function_outlives_every_stream() -> None:
    """A stream must end by itself (reader's cap) before Lambda kills the function mid-write."""
    settings = Settings(table="t", queue_url="q", openai_secret="s")
    assert RES["StreamFn"]["Properties"]["Timeout"] >= settings.max_stream_s + 30


def test_api_gateway_waits_as_long_as_each_function() -> None:
    for path in PATHS:
        fn = "StreamFn" if path.endswith("/stream") else "Fn"
        assert _integration(path)["timeoutInMillis"] >= RES[fn]["Properties"]["Timeout"] * 1000, path


def test_active_runs_index_is_sparse_and_keys_only() -> None:
    (index,) = RES["Table"]["Properties"]["GlobalSecondaryIndexes"]
    assert index["IndexName"] == "active"
    assert index["KeySchema"] == [{"AttributeName": "active_owner", "KeyType": "HASH"}]
    assert index["Projection"] == {"ProjectionType": "KEYS_ONLY"}


def test_no_global_queue_shed() -> None:
    """New runs wait in SQS; the only refusal is the per-owner active-run cap."""
    assert "MaxQueued" not in PARAMS and "MAX_QUEUED" not in TEMPLATE.read_text()
    for fn in ("Fn", "StreamFn", "WorkerFn"):
        assert RES[fn]["Properties"]["Environment"]["Variables"]["MAX_ACTIVE_RUNS"] == "MaxActiveRuns"


def test_worker_errors_fail_the_invocation_so_sqs_retries() -> None:
    """The Web Adapter reports any HTTP status as success unless listed here (off by default)."""
    codes = RES["WorkerFn"]["Properties"]["Environment"]["Variables"].get("AWS_LWA_ERROR_STATUS_CODES", "")
    assert codes == "500-599"


def test_visibility_timeout_is_six_worker_timeouts() -> None:
    assert PARAMS["QueueVisibilityS"]["Default"] >= 6 * RES["WorkerFn"]["Properties"]["Timeout"]

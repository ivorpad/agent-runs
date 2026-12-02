"""Settings, parsed once from the environment. The only module that reads os.environ."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    table: str
    function_name: str
    openai_secret: str
    run_budget_s: float = 240.0  # per worker invocation; keep below the Lambda timeout
    max_hops: int = 5  # continuations before a run fails
    stale_s: float = 45.0  # heartbeat age that marks a worker as lost
    heartbeat_s: float = 10.0  # keep well below stale_s
    flush_s: float = 0.25  # worker: buffered events -> run log
    control_s: float = 1.0  # worker: cancel / input / budget check; bounds cancel latency
    poll_s: float = 0.25  # reader: delay while events flow
    poll_max_s: float = 2.0  # reader: delay cap in quiet stretches (worst-case added latency)
    ping_s: float = 15.0  # below the smallest idle timeout in the path (ALB default 60 s)
    stale_check_s: float = 5.0  # reader: how often it checks the worker's heartbeat
    max_stream_s: float = 14 * 60  # end each stream before API Gateway's 15-minute cap
    ttl_s: int = 7 * 86400  # run, event and checkpoint expiry
    test_hooks: bool = False  # crash injection for live tests; never in production

    @property
    def chat_lease_s(self) -> int:
        """Longest a run can legitimately hold its chat: every hop at full budget."""
        return int(self.run_budget_s * (self.max_hops + 1))

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Settings:
        def num(name: str, default: float) -> float:
            return float(env.get(name, default))

        defaults = cls(table="", function_name="", openai_secret="")
        return cls(
            table=env["TABLE"],
            function_name=env["AWS_LAMBDA_FUNCTION_NAME"],
            openai_secret=env["OPENAI_SECRET"],
            run_budget_s=num("RUN_BUDGET_S", defaults.run_budget_s),
            max_hops=int(num("MAX_HOPS", defaults.max_hops)),
            stale_s=num("STALE_S", defaults.stale_s),
            heartbeat_s=num("HEARTBEAT_S", defaults.heartbeat_s),
            flush_s=num("FLUSH_S", defaults.flush_s),
            control_s=num("CONTROL_S", defaults.control_s),
            poll_s=num("POLL_S", defaults.poll_s),
            poll_max_s=num("POLL_MAX_S", defaults.poll_max_s),
            ping_s=num("PING_S", defaults.ping_s),
            test_hooks=env.get("TEST_HOOKS") == "1",
        )

    def __post_init__(self) -> None:
        # heartbeat_at is stored in whole seconds, so a live worker can look up to heartbeat_s + 1 s
        # silent; a tighter stale window would report live workers as lost.
        if self.stale_s <= self.heartbeat_s + 1:
            raise ValueError("STALE_S must exceed HEARTBEAT_S + 1 s, or live workers look lost")
        if self.poll_s > self.poll_max_s:
            raise ValueError("POLL_S must not exceed POLL_MAX_S")

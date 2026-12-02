"""Dependency rules between packages, checked on every test run so the boundaries can't erode."""

from __future__ import annotations

import ast
from pathlib import Path

PKG = Path(__file__).parent.parent / "src" / "agent_runs"
CONTEXTS = {"runs", "chats", "run_log", "actions"}

# package -> internal packages/modules it may import (itself always allowed)
ALLOWED: dict[str, set[str]] = {
    "shared": set(),
    "infra": {"shared"},
    "runs": {"shared", "infra"},
    "chats": {"shared", "infra"},
    "actions": {"shared", "infra"},
    "run_log": {"shared", "infra", "runs.model"},
    "application": {"shared", "infra", "config", "adapters.agent", *CONTEXTS},
    "adapters": {"shared", "config", "application", *CONTEXTS},
}


def _imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("agent_runs."):
            found.add(node.module.removeprefix("agent_runs."))
        elif isinstance(node, ast.Import):
            found |= {
                a.name.removeprefix("agent_runs.") for a in node.names if a.name.startswith("agent_runs.")
            }
    return found


def _allowed(target: str, rules: set[str]) -> bool:
    return any(target == r or target.startswith(r + ".") for r in rules)


def test_packages_only_depend_inward() -> None:
    violations = []
    for package, rules in ALLOWED.items():
        for path in (PKG / package).glob("*.py"):
            for target in _imports(path):
                if not target.startswith(package) and not _allowed(target, rules):
                    violations.append(f"{path.relative_to(PKG)} imports agent_runs.{target}")
    assert violations == []


def test_every_package_has_a_rule() -> None:
    packages = {p.name for p in PKG.iterdir() if p.is_dir() and (p / "__init__.py").exists()}
    assert packages == set(ALLOWED)

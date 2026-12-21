import json
from pathlib import Path

import pytest

from nominal.core._utils.ai_agent import ai_agent_header_value, detect_ai_agent

# Both SDKs run the same cases. Keep the fixture in the crate so its tests also work after packaging.
_AGENT_CASES = Path(__file__).resolve().parents[3] / "streaming/nominal-streaming/tests/fixtures/ai_agent.json"


@pytest.mark.parametrize(("environ", "expected"), json.loads(_AGENT_CASES.read_text(encoding="utf-8")))
def test_detect_ai_agent(environ: dict[str, str], expected: str | None) -> None:
    """AI_AGENT wins, then an agent's own variable, then AGENT; None when nothing marks the process."""
    assert detect_ai_agent(environ) == expected


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({}, "none"),
        ({"AI_AGENT": "0", "CLAUDE_CODE_CHILD_SESSION": "1"}, "none"),
        ({"CLAUDE_CODE_CHILD_SESSION": "1"}, "claude-code"),
        ({"AI_AGENT": "devin@1"}, "devin_1"),
        ({"AI_AGENT": "my agent (v2)/x" + "a" * 100}, ("my_agent__v2__x" + "a" * 100)[:64]),
    ],
)
def test_ai_agent_header_value(environ: dict[str, str], expected: str) -> None:
    """The header carries a single bounded token, and "none" when no agent was found."""
    assert ai_agent_header_value(environ) == expected

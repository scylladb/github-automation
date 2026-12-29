"""pushed_by_bot() in backport-with-jira.yaml: the conflict resolver runs in the PR's files with
secrets, so it must take only a branch head that the backport bot pushed."""
import os
import re
import subprocess
from pathlib import Path

import pytest

WORKFLOW = Path(__file__).parent.parent / "workflows" / "backport-with-jira.yaml"
BOT = "scylladb-releng-agent[bot]"
SHA = "a" * 40
OTHER = "b" * 40


def _function(name):
    match = re.search(rf"^( +){name}\(\) \{{.*?^\1\}}$", WORKFLOW.read_text(), re.S | re.M)
    assert match, f"{name}() not found in {WORKFLOW.name}"
    return match.group(0)


def _pushed_by_bot(tmp_path, activity, gh_rc=0, bot=BOT):
    gh = tmp_path / "gh"
    gh.write_text(f'#!/bin/bash\nprintf "%s\\n" "$@" > "{tmp_path}/args"\ncat "{tmp_path}/activity"\nexit {gh_rc}\n')
    gh.chmod(0o755)
    (tmp_path / "activity").write_text(activity)
    script = "\n".join([_function("gh_retry"), _function("pushed_by_bot"),
                        f'pushed_by_bot scylladb/scylladb-backports backport/1/to-2026.1 {SHA}'])
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}"}
    if bot:
        env["BACKPORT_BOT_LOGIN"] = bot
    return subprocess.run(["bash", "-e", "-c", script], env=env, capture_output=True).returncode == 0


@pytest.mark.parametrize("activity, trusted", [
    (f"{BOT} {SHA}\n", True),
    (f"{BOT} {OTHER}\n{BOT} {SHA}\n", True),
    (f"dev {SHA}\n{BOT} {OTHER}\n", False),            # a developer pushed on top of the bot
    (f"dev {SHA}\n", False),
    (f"x{BOT} {SHA}\n", False),                        # a login that only ends with the bot's
    (f"scylladb-releng-agentb {SHA}\n", False),        # [bot] is not a pattern
    ("", False),
])
def test_only_a_head_the_bot_pushed_is_trusted(tmp_path, activity, trusted):
    assert _pushed_by_bot(tmp_path, activity) is trusted


def test_api_error_is_not_trusted(tmp_path):
    assert not _pushed_by_bot(tmp_path, f"{BOT} {SHA}\n", gh_rc=1)


def test_without_the_app_the_bot_is_scylladbbot(tmp_path):
    assert _pushed_by_bot(tmp_path, f"scylladbbot {SHA}\n", bot=None)
    assert not _pushed_by_bot(tmp_path, f"{BOT} {SHA}\n", bot=None)


def test_asks_for_the_pushes_to_the_branch(tmp_path):
    _pushed_by_bot(tmp_path, "")
    args = (tmp_path / "args").read_text().splitlines()
    assert "repos/scylladb/scylladb-backports/activity" in args
    assert "ref=refs/heads/backport/1/to-2026.1" in args


def test_the_check_runs_before_the_checkout():
    text = WORKFLOW.read_text()
    assert text.index("if ! pushed_by_bot ") < text.index('git checkout -B "${HEAD_BRANCH}"')

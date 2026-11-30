"""
Unit tests for the PR "unlabeled" Jira sync when the label name is empty.

Deleting a label from the repository strips it from every PR that has it, and
those "unlabeled" events carry no label name. _run_manage_unlabeled_gh_event
must skip them (exit 0, no Jira calls) instead of failing the check.

Network is fully mocked.
"""

import importlib
import os
import sys

import pytest

# The jira sync scripts live in the top-level scripts/ dir (stdlib-only, safe to import).
_SCRIPTS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "scripts"))
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

jsl = importlib.import_module("jira_sync_logic")


@pytest.fixture
def unlabeled_env(monkeypatch):
    """Set a valid unlabeled-event environment and record orchestrator calls."""
    for name, value in {
        "PR_TITLE": "PR title",
        "PR_BODY": "Fixes: STAG-1",
        "PR_NUMBER": "7",
        "REMOVED_LABEL": "backport/1.0",
        "OWNER_REPO": "scylladb/staging",
        "GITHUB_TOKEN": "gh-token",
        "JIRA_AUTH": "u:t",
    }.items():
        monkeypatch.setenv(name, value)
    calls = []
    monkeypatch.setattr(jsl, "manage_unlabeled_gh_event", lambda *a: calls.append(a))
    return calls


@pytest.mark.parametrize("removed_label", [None, ""])
def test_empty_removed_label_is_skipped(monkeypatch, capsys, unlabeled_env, removed_label):
    if removed_label is None:
        monkeypatch.delenv("REMOVED_LABEL")
    else:
        monkeypatch.setenv("REMOVED_LABEL", removed_label)

    jsl._run_manage_unlabeled_gh_event()  # must not raise SystemExit

    assert unlabeled_env == []
    assert "SKIPPED: REMOVED_LABEL is empty" in capsys.readouterr().out


def test_removed_label_is_passed_to_orchestrator(unlabeled_env):
    jsl._run_manage_unlabeled_gh_event()

    assert len(unlabeled_env) == 1
    assert unlabeled_env[0][3] == "backport/1.0"


def test_missing_pr_number_still_fails(monkeypatch, unlabeled_env):
    monkeypatch.setenv("REMOVED_LABEL", "")
    monkeypatch.delenv("PR_NUMBER")

    with pytest.raises(SystemExit) as exc:
        jsl._run_manage_unlabeled_gh_event()

    assert exc.value.code == 1
    assert unlabeled_env == []

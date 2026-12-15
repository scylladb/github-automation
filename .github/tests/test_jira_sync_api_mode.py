"""
Unit tests for RELENG-1292: the PR-events Jira sync reads the PR from the
GitHub API when the caller passes pr_number (API_PR_NUMBER), e.g. a
workflow_run caller with no pull_request event payload.

  - without API_PR_NUMBER the event-payload env vars are kept,
  - with it, PR_* come from the API, label events are skipped when the PR's
    labels no longer match, closed is skipped for an open PR,
  - a bad number or a failed read exits 1,
  - main() skips the handler for a skipped event.

Network is fully mocked.
"""

import importlib
import json
import os
import sys

import pytest

_SCRIPTS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "scripts"))
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

jsm = importlib.import_module("jira_sync_modules")
jsl = importlib.import_module("jira_sync_logic")

_PR = {
    "title": "API title",
    "body": "Fixes: STAG-1",
    "merged": True,
    "draft": False,
    "state": "closed",
    "base": {"ref": "branch-2026.1"},
    "labels": [{"name": "backport/2026.1"}, {"name": "P1"}],
    "head": {"repo": {"full_name": "someone/staging"}, "ref": "fix-x", "sha": "abc"},
}

_ENV_KEYS = (
    "API_PR_NUMBER", "API_LABEL", "API_REQUESTED_REVIEWER", "OWNER_REPO", "GITHUB_TOKEN", "CALLER_ACTION",
    "PR_NUMBER", "PR_TITLE", "PR_BODY", "PR_MERGED", "PR_DRAFT",
    "TRIGGERING_LABEL", "REMOVED_LABEL", "REQUESTED_REVIEWER", "GITHUB_BASE_REF",
    "RUN_EVENT_NAME", "RUN_HEAD_REPO", "RUN_HEAD_BRANCH", "RUN_HEAD_SHA",
)


@pytest.fixture
def env(monkeypatch):
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("OWNER_REPO", "scylladb/staging")
    monkeypatch.setenv("GITHUB_TOKEN", "gh-token")
    return monkeypatch


@pytest.fixture
def fetched(env):
    """Mock fetch_pr; returns the list of (owner_repo, number) it was called with."""
    calls = []

    def fake_fetch(owner_repo, number, token):
        calls.append((owner_repo, number))
        return dict(_PR)

    env.setattr(jsl, "fetch_pr", fake_fetch)
    return calls


def test_no_pr_number_keeps_event_payload(env, fetched):
    env.setenv("PR_TITLE", "event title")
    assert jsl._load_pr_from_api("manage_opened_gh_event") is True
    assert os.environ["PR_TITLE"] == "event title"
    assert fetched == []


def test_pr_fields_from_api(env, fetched):
    env.setenv("API_PR_NUMBER", " 42 ")
    env.setenv("PR_TITLE", "stale event title")
    assert jsl._load_pr_from_api("manage_closed_gh_event") is True
    assert fetched == [("scylladb/staging", 42)]
    assert os.environ["PR_NUMBER"] == "42"
    assert os.environ["PR_TITLE"] == "API title"
    assert os.environ["PR_BODY"] == "Fixes: STAG-1"
    assert os.environ["PR_MERGED"] == "true"
    assert os.environ["PR_DRAFT"] == "false"
    assert os.environ["GITHUB_BASE_REF"] == "branch-2026.1"


@pytest.mark.parametrize("event,run_repo,run_branch,run_sha,pr_repo,expected", [
    # Not a workflow_run event: trusted, no head check
    ("workflow_dispatch", "", "", "", "someone/staging", True),
    # Same head repo and branch; a push since the event (other commit) is fine
    ("workflow_run", "someone/staging", "fix-x", "abc", "someone/staging", True),
    ("workflow_run", "someone/staging", "fix-x", "newer", "someone/staging", True),
    # Another PR's recorder run
    ("workflow_run", "attacker/staging", "fix-x", "abc", "someone/staging", False),
    ("workflow_run", "someone/staging", "other", "abc", "someone/staging", False),
    # Deleted head repo: only the branch and the commit can tell PRs apart, whether
    # the run still names the repo (deleted after the run) or not
    ("workflow_run", "", "fix-x", "abc", None, True),
    ("workflow_run", "", "fix-x", "other", None, False),
    ("workflow_run", "someone/staging", "fix-x", "abc", None, True),
    ("workflow_run", "someone/staging", "fix-x", "other", None, False),
    ("workflow_run", "someone/staging", "other", "abc", None, False),
    # Accepted on purpose: with the head repo gone, another fork that pushes the
    # PR's exact head commit to a branch of the same name also matches. It can
    # only replay events that are checked against the PR's state and idempotent.
    ("workflow_run", "attacker/staging", "fix-x", "abc", None, True),
    # The PR still has its head repo, the run has none
    ("workflow_run", "", "fix-x", "abc", "someone/staging", False),
])
def test_workflow_run_head_must_match(env, monkeypatch, event, run_repo, run_branch, run_sha, pr_repo, expected):
    """On a workflow_run event the PR must be the one the recorder run was for."""
    pr = dict(_PR, head={"repo": {"full_name": pr_repo} if pr_repo else None, "ref": "fix-x", "sha": "abc"})
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: pr)
    env.setenv("API_PR_NUMBER", "42")
    env.setenv("RUN_EVENT_NAME", event)
    env.setenv("RUN_HEAD_REPO", run_repo)
    env.setenv("RUN_HEAD_BRANCH", run_branch)
    env.setenv("RUN_HEAD_SHA", run_sha)
    assert jsl._load_pr_from_api("manage_closed_gh_event") is expected


def test_null_body_and_missing_base(env, monkeypatch):
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: {"title": "t", "body": None, "draft": True, "state": "open"})
    env.setenv("API_PR_NUMBER", "7")
    assert jsl._load_pr_from_api("manage_review_gh_event") is True
    assert os.environ["PR_BODY"] == ""
    assert os.environ["PR_MERGED"] == "false"
    assert os.environ["PR_DRAFT"] == "true"
    assert os.environ["GITHUB_BASE_REF"] == ""


@pytest.mark.parametrize("action,label,last_event,expected", [
    ("manage_labeled_gh_event", "backport/2026.1", None, True),
    ("manage_labeled_gh_event", "promoted-to-master", None, False),
    ("manage_labeled_gh_event", "", None, False),
    ("manage_unlabeled_gh_event", "backport/2026.1", "unlabeled", False),
    ("manage_unlabeled_gh_event", "promoted-to-master", "unlabeled", True),
    ("manage_unlabeled_gh_event", "promoted-to-master", "labeled", False),
    ("manage_unlabeled_gh_event", "promoted-to-master", "", False),
    ("manage_unlabeled_gh_event", "", "unlabeled", False),
    ("manage_opened_gh_event", "", None, True),
])
def test_label_must_match_pr(env, fetched, action, label, last_event, expected):
    """A labeled event needs the label on the PR; an unlabeled one needs it off
    the PR and a last event for it that removed it."""
    env.setattr(jsl, "get_last_label_action", lambda *a: last_event)
    env.setenv("API_PR_NUMBER", "42")
    env.setenv("API_LABEL", label)
    assert jsl._load_pr_from_api(action) is expected
    if expected:
        assert os.environ["TRIGGERING_LABEL"] == label
        assert os.environ["REMOVED_LABEL"] == label


def test_closed_skipped_for_open_pr(env, monkeypatch):
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: dict(_PR, state="open"))
    env.setenv("API_PR_NUMBER", "42")
    assert jsl._load_pr_from_api("manage_closed_gh_event") is False


@pytest.mark.parametrize("action,caller_action,state,expected", [
    ("manage_opened_gh_event", "opened", "closed", False),
    ("manage_opened_gh_event", "opened", "open", True),
    ("manage_opened_gh_event", "edited", "closed", True),
    ("manage_opened_gh_event", "manage_opened_gh_event", "closed", False),
    ("manage_opened_gh_event", "manage_opened_gh_event", "open", True),
    ("manage_review_gh_event", "manage_review_gh_event", "closed", False),
    ("manage_review_gh_event", "review_requested", "closed", False),
    ("manage_review_gh_event", "ready_for_review", "open", True),
])
def test_open_pr_events_skipped_for_closed_pr(env, monkeypatch, action, caller_action, state, expected):
    """A stale or forged opened/review event must not move a merged PR's issues back."""
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: dict(_PR, state=state))
    env.setenv("API_PR_NUMBER", "42")
    env.setenv("CALLER_ACTION", caller_action)
    assert jsl._load_pr_from_api(action) is expected


def test_requested_reviewer_from_input(env, monkeypatch):
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: dict(_PR, state="open"))
    env.setenv("API_PR_NUMBER", "42")
    env.setenv("API_REQUESTED_REVIEWER", "someone")
    assert jsl._load_pr_from_api("manage_review_gh_event") is True
    assert os.environ["REQUESTED_REVIEWER"] == "someone"


@pytest.mark.parametrize("number", ["abc", "0", "-3", "1.5", "4\n2", "\u00b2"])
def test_bad_pr_number_exits(env, fetched, number):
    env.setenv("API_PR_NUMBER", number)
    with pytest.raises(SystemExit) as exc:
        jsl._load_pr_from_api("manage_opened_gh_event")
    assert exc.value.code == 1
    assert fetched == []


def test_unlabeled_event_read_failure_exits(env, fetched):
    env.setattr(jsl, "get_last_label_action", lambda *a: None)
    env.setenv("API_PR_NUMBER", "42")
    env.setenv("API_LABEL", "promoted-to-master")
    with pytest.raises(SystemExit) as exc:
        jsl._load_pr_from_api("manage_unlabeled_gh_event")
    assert exc.value.code == 1


def test_failed_read_exits(env, monkeypatch):
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: None)
    env.setenv("API_PR_NUMBER", "42")
    with pytest.raises(SystemExit) as exc:
        jsl._load_pr_from_api("manage_opened_gh_event")
    assert exc.value.code == 1


def test_main_skips_handler_for_skipped_event(env, monkeypatch):
    ran = []
    monkeypatch.setitem(jsl.ACTION_DISPATCH, "manage_labeled_gh_event", lambda: ran.append(1))
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a: dict(_PR))
    env.setenv("API_PR_NUMBER", "42")
    env.setenv("API_LABEL", "not-on-the-pr")
    monkeypatch.setattr(sys, "argv", ["jira_sync_logic.py", "--action", "labeled"])
    assert jsl.main() == 0
    assert ran == []


# ---------------------------------------------------------------------------
# get_last_label_action
# ---------------------------------------------------------------------------

def _ev(kind, name):
    return {"event": kind, "label": {"name": name}}


@pytest.fixture
def pages(monkeypatch):
    """Serve issue-event pages from a list; a non-list item is returned as (code, body)."""
    served = []

    def install(page_list):
        def fake_api(method, url, token, timeout=None):
            page = int(url.rsplit("page=", 1)[1])
            served.append(page)
            item = page_list[page - 1]
            return item if isinstance(item, tuple) else (200, json.dumps(item))
        monkeypatch.setattr(jsm, "_gh_api", fake_api)
        return served
    return install


def test_last_label_action_latest_event_wins(pages):
    pages([[_ev("labeled", "x"), _ev("unlabeled", "x"), _ev("labeled", "y"), {"event": "closed"}]])
    assert jsm.get_last_label_action("o/r", 1, "x", "t") == "unlabeled"
    assert jsm.get_last_label_action("o/r", 1, "y", "t") == "labeled"
    assert jsm.get_last_label_action("o/r", 1, "z", "t") == ""


def test_last_label_action_pages(pages):
    first = [_ev("unlabeled", "x")] + [{"event": "commented"}] * 99
    served = pages([first, [_ev("labeled", "x")]])
    assert jsm.get_last_label_action("o/r", 1, "x", "t") == "labeled"
    assert served == [1, 2]


@pytest.mark.parametrize("page", [(404, "Not Found"), (200, "{}"), (200, "not json")])
def test_last_label_action_read_failure(pages, page):
    pages([page])
    assert jsm.get_last_label_action("o/r", 1, "x", "t") is None


def test_last_label_action_too_many_events(pages, monkeypatch):
    monkeypatch.setattr(jsm, "_LABEL_EVENT_MAX_PAGES", 2)
    full = [{"event": "commented"}] * 100
    pages([full, full, full])
    assert jsm.get_last_label_action("o/r", 1, "x", "t") is None

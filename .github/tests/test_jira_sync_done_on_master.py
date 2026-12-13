"""
Unit tests for PM-365 in the PR-events Jira sync: in scylladb/scylladb, a
change that lands on master moves the linked Jira issues to "Done" instead of
"Merged". Backports and every other repository keep going to "Merged".

  - merged_transition_target: the (repo, branch) -> target rule,
  - resolve_merged_target: when the base branch is read from the GitHub API,
    and the "Merged" fallback when it can't be read (shared by the closed
    handler and the reconcile job),
  - manage_closed_gh_event: a PR merged into master vs. other base branches;
    the base branch is read only when some linked issue can still move,
  - manage_labeled_gh_event: promoted-to-master vs. promoted-to-branch-*,
  - _run_manage_closed_gh_event: passes GITHUB_BASE_REF on, with no API call,
  - get_pr_base_ref: reads base.ref and returns "" on any failure,
  - the real jira_status_transition POSTs transition 141 (Done), not 7,
  - reconcile_merged_prs.reconcile_pr: the nightly safety net uses the same
    target as the closed handler.

The scylladb.git master branch can't be exercised end to end from the staging
repo, so these tests drive the real handlers with the network mocked.
"""

import importlib
import json
import os
import sys
from urllib.error import URLError

import pytest

# The jira sync scripts live in the top-level scripts/ dir (stdlib-only, safe to import).
_SCRIPTS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "scripts"))
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

jsm = importlib.import_module("jira_sync_modules")
jsl = importlib.import_module("jira_sync_logic")
rmp = importlib.import_module("reconcile_merged_prs")

SCYLLADB = "scylladb/scylladb"
DONE = ("Done", "141")
MERGED = ("Merged", "7")


@pytest.fixture(autouse=True)
def _no_sleep_and_clean_failures(monkeypatch):
    """Skip the Jira rate-limit sleeps and start every test with no recorded failures."""
    monkeypatch.setattr(jsm.time, "sleep", lambda _s: None)
    jsm._SYNC_FAILURES.clear()
    yield
    jsm._SYNC_FAILURES.clear()


def _details_csv(*rows):
    """Build the issue-details CSV the sync reads, one (key, status) pair per row."""
    lines = [jsm._CSV_HEADER]
    for key, status in rows:
        lines.append(f'"{key}","{status}","","","","","","","",""')
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# merged_transition_target
# ---------------------------------------------------------------------------

class TestMergedTransitionTarget:
    def test_constants_match_the_jira_workflow(self):
        assert (jsm.DONE_STATUS_NAME, jsm.DONE_TRANSITION_ID) == DONE
        assert (jsm.MERGED_STATUS_NAME, jsm.MERGED_TRANSITION_ID) == MERGED
        assert jsm.DONE_ON_MASTER_REPOS == {SCYLLADB}

    @pytest.mark.parametrize("repo, branch", [
        (SCYLLADB, "master"),
        ("ScyllaDB/ScyllaDB", "master"),        # repo names are case-insensitive
        (" scylladb/scylladb ", " master "),
    ])
    def test_scylladb_master_goes_to_done(self, repo, branch):
        assert jsm.merged_transition_target(repo, branch) == DONE

    @pytest.mark.parametrize("repo, branch", [
        (SCYLLADB, "branch-2026.4"),            # backport
        (SCYLLADB, "next"),
        (SCYLLADB, "next-2026.4"),
        (SCYLLADB, "Master"),                   # branch names are case-sensitive
        (SCYLLADB, "master-old"),
        (SCYLLADB, ""),                         # base branch unknown
        (SCYLLADB, None),
        ("scylladb/staging", "master"),
        ("scylladb/scylla-manager", "master"),
        ("other/scylladb", "master"),
        ("", "master"),
    ])
    def test_everything_else_goes_to_merged(self, repo, branch):
        assert jsm.merged_transition_target(repo, branch) == MERGED


# ---------------------------------------------------------------------------
# resolve_merged_target: one rule for the closed handler and the reconcile job
# ---------------------------------------------------------------------------

@pytest.fixture
def base_ref_api(monkeypatch):
    """Mock jsm.get_pr_base_ref (the GitHub API read); record each lookup.

    Set ``base_ref_api.answer`` to the base branch the API returns ("" = failure).
    """
    def fake_get_pr_base_ref(owner_repo, pr_number, gh_token, pr=None):
        """Record the lookup and return the configured base branch."""
        fake_get_pr_base_ref.lookups.append((owner_repo, pr_number, gh_token))
        return fake_get_pr_base_ref.answer

    fake_get_pr_base_ref.lookups = []
    fake_get_pr_base_ref.answer = "master"
    monkeypatch.setattr(jsm, "get_pr_base_ref", fake_get_pr_base_ref)
    return fake_get_pr_base_ref


class TestResolveMergedTarget:
    def test_scylladb_reads_the_base_branch(self, base_ref_api):
        assert jsm.resolve_merged_target(SCYLLADB, 7, "gh") == DONE
        assert base_ref_api.lookups == [(SCYLLADB, 7, "gh")]

    def test_scylladb_backport_from_the_api_goes_to_merged(self, base_ref_api):
        base_ref_api.answer = "branch-2026.4"
        assert jsm.resolve_merged_target(SCYLLADB, 7, "gh") == MERGED

    @pytest.mark.parametrize("hint, expected", [("master", DONE), ("branch-2026.4", MERGED), (" master ", DONE)])
    def test_a_known_base_branch_needs_no_api_call(self, base_ref_api, hint, expected):
        assert jsm.resolve_merged_target(SCYLLADB, 7, "gh", base_ref_hint=hint) == expected
        assert base_ref_api.lookups == []

    @pytest.mark.parametrize("repo", ["scylladb/staging", "scylladb/scylla-cluster-tests", ""])
    def test_other_repos_go_to_merged_without_an_api_call(self, base_ref_api, repo):
        assert jsm.resolve_merged_target(repo, 7, "gh") == MERGED
        assert base_ref_api.lookups == []

    def test_unreadable_base_branch_falls_back_to_merged(self, base_ref_api, capsys):
        base_ref_api.answer = ""
        assert jsm.resolve_merged_target(SCYLLADB, 7, "gh") == MERGED
        assert "linked issues will move to 'Merged'" in capsys.readouterr().out
        assert jsm.get_sync_failures() == []


# ---------------------------------------------------------------------------
# Handler fixtures: mock every step and record the transition that is made
# ---------------------------------------------------------------------------

@pytest.fixture
def sync_steps(monkeypatch, base_ref_api):
    """Mock the Jira/GitHub steps of the closed and labeled handlers.

    ``sync_steps["status"]`` is the status of SCYLLADB-1 in the issue details;
    ``sync_steps["lookups"]`` lists the base-branch API reads.
    """
    calls = {"transitions": [], "comments": [], "status": "In Review", "lookups": base_ref_api.lookups,
             "api": base_ref_api}
    monkeypatch.setattr(jsl, "extract_closed_pr_jira_keys", lambda *a, **k: ["SCYLLADB-1"])
    monkeypatch.setattr(jsl, "extract_jira_keys", lambda *a, **k: ["SCYLLADB-1"])
    monkeypatch.setattr(jsl, "add_pr_weblink_to_jira", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "add_label_to_jira_issue", lambda *a, **k: [])
    monkeypatch.setattr(jsl, "extract_jira_issue_details",
                        lambda *a, **k: (_details_csv(("SCYLLADB-1", calls["status"])), "", []))
    monkeypatch.setattr(jsl, "apply_jira_labels_to_pr", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "add_comment_to_jira",
                        lambda keys, text, auth, **k: calls["comments"].append(text))
    monkeypatch.setattr(jsl, "get_pr_people", lambda *a, **k: ("", []))
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "jira_status_transition",
                        lambda csv_, name, tid, auth: calls["transitions"].append((name, tid)))
    return calls


def _closed(repo, merged=True, **kwargs):
    """Run the closed handler for PR #7 of *repo* that fixes SCYLLADB-1."""
    jsl.manage_closed_gh_event("PR title", "Fixes: SCYLLADB-1", 7, merged, repo, "gh", "u:t", **kwargs)


def _labeled(repo, label):
    """Run the labeled handler for PR #7 of *repo* with *label* as the triggering label."""
    jsl.manage_labeled_gh_event("PR title", "Fixes: SCYLLADB-1", 7, label, repo, "gh", "u:t")


class TestClosedEvent:
    def test_merged_into_scylladb_master_goes_to_done(self, sync_steps):
        _closed(SCYLLADB, base_ref="master")
        assert sync_steps["transitions"] == [DONE]

    def test_merge_comment_is_unchanged(self, sync_steps):
        _closed(SCYLLADB, base_ref="master")
        assert sync_steps["comments"] == ["Closed via PR merge "]

    @pytest.mark.parametrize("base_ref", ["branch-2026.4", "next"])
    def test_other_scylladb_branches_go_to_merged(self, sync_steps, base_ref):
        _closed(SCYLLADB, base_ref=base_ref)
        assert sync_steps["transitions"] == [MERGED]
        assert sync_steps["lookups"] == []

    @pytest.mark.parametrize("repo", ["scylladb/staging", "scylladb/scylla-manager"])
    def test_other_repos_merged_into_master_go_to_merged(self, sync_steps, repo):
        _closed(repo, base_ref="master")
        assert sync_steps["transitions"] == [MERGED]

    def test_closed_without_merge_makes_no_transition(self, sync_steps):
        _closed(SCYLLADB, merged=False, base_ref="master")
        assert sync_steps["transitions"] == []
        assert sync_steps["comments"] == ["PR closed without merge "]


class TestClosedEventLazyBaseRef:
    """Without a base branch, the API is read only when an issue can still move."""

    def test_missing_base_ref_is_read_from_the_api(self, sync_steps):
        _closed(SCYLLADB)  # callers that don't pass base_ref, or GITHUB_BASE_REF unset
        assert sync_steps["lookups"] == [(SCYLLADB, 7, "gh")]
        assert sync_steps["transitions"] == [DONE]

    def test_backport_read_from_the_api_goes_to_merged(self, sync_steps):
        sync_steps["api"].answer = "branch-2026.4"
        _closed(SCYLLADB)
        assert sync_steps["transitions"] == [MERGED]

    def test_unreadable_base_ref_falls_back_to_merged(self, sync_steps, capsys):
        sync_steps["api"].answer = ""
        _closed(SCYLLADB)
        assert sync_steps["transitions"] == [MERGED]
        assert "linked issues will move to 'Merged'" in capsys.readouterr().out

    @pytest.mark.parametrize("status", ["Merged", "Done", "Won't Fix", "Duplicate"])
    def test_no_lookup_when_every_issue_is_already_closed(self, sync_steps, status):
        sync_steps["status"] = status
        _closed(SCYLLADB)
        assert sync_steps["lookups"] == []
        assert sync_steps["transitions"] == []

    def test_no_lookup_without_jira_keys(self, monkeypatch, sync_steps):
        monkeypatch.setattr(jsl, "extract_closed_pr_jira_keys", lambda *a, **k: ["__NO_KEYS_FOUND__"])
        _closed(SCYLLADB)
        assert sync_steps["lookups"] == []
        assert sync_steps["transitions"] == []

    def test_no_lookup_for_a_pr_closed_without_merge(self, sync_steps):
        _closed(SCYLLADB, merged=False)
        assert sync_steps["lookups"] == []

    def test_no_lookup_in_other_repos(self, sync_steps):
        _closed("scylladb/scylla-manager")
        assert sync_steps["lookups"] == []
        assert sync_steps["transitions"] == [MERGED]


class TestLabeledEvent:
    def test_promoted_to_master_in_scylladb_goes_to_done(self, sync_steps):
        _labeled(SCYLLADB, "promoted-to-master")
        assert sync_steps["transitions"] == [DONE]
        assert sync_steps["comments"] == ["Closed via promoted-to-master label on PR "]

    @pytest.mark.parametrize("label", ["promoted-to-branch-2026.4", "promoted-to-next"])
    def test_other_promotions_in_scylladb_go_to_merged(self, sync_steps, label):
        _labeled(SCYLLADB, label)
        assert sync_steps["transitions"] == [MERGED]

    @pytest.mark.parametrize("repo", ["scylladb/staging", "scylladb/scylla-manager"])
    def test_promoted_to_master_elsewhere_goes_to_merged(self, sync_steps, repo):
        _labeled(repo, "promoted-to-master")
        assert sync_steps["transitions"] == [MERGED]

    def test_non_promoted_label_makes_no_transition(self, sync_steps):
        _labeled(SCYLLADB, "area/build")
        assert sync_steps["transitions"] == []
        assert sync_steps["comments"] == []

    @pytest.mark.parametrize("label", ["xpromoted-to-master", "promoted-master", "promoted_to_master"])
    def test_label_must_start_with_the_full_prefix(self, sync_steps, label):
        _labeled(SCYLLADB, label)
        assert sync_steps["transitions"] == []

    def test_labels_never_read_the_base_branch(self, sync_steps):
        _labeled(SCYLLADB, "promoted-to-master")
        assert sync_steps["lookups"] == []


# ---------------------------------------------------------------------------
# _run_manage_closed_gh_event: where the base branch comes from
# ---------------------------------------------------------------------------

@pytest.fixture
def closed_env(monkeypatch, base_ref_api):
    """Set the wrapper's env vars; capture the base_ref it passes and any API lookup."""
    for name, value in {
        "PR_TITLE": "PR title", "PR_BODY": "Fixes: SCYLLADB-1", "PR_NUMBER": "7",
        "PR_MERGED": "true", "OWNER_REPO": SCYLLADB,
        "GITHUB_TOKEN": "gh", "JIRA_AUTH": "u:t",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("GITHUB_BASE_REF", raising=False)

    seen = {"lookups": base_ref_api.lookups}
    monkeypatch.setattr(jsl, "manage_closed_gh_event",
                        lambda *a, **kw: seen.__setitem__("base_ref", kw.get("base_ref")))
    return seen


class TestRunManageClosedBaseRef:
    @pytest.mark.parametrize("env, expected", [("master", "master"), (" branch-2026.4 \n", "branch-2026.4")])
    def test_github_base_ref_is_passed_on(self, monkeypatch, closed_env, env, expected):
        monkeypatch.setenv("GITHUB_BASE_REF", env)
        jsl._run_manage_closed_gh_event()
        assert closed_env["base_ref"] == expected
        assert closed_env["lookups"] == []

    def test_missing_base_ref_is_left_to_the_handler(self, closed_env):
        # The wrapper makes no API call: the handler reads the branch only if
        # some issue can still move (TestClosedEventLazyBaseRef).
        jsl._run_manage_closed_gh_event()
        assert closed_env["base_ref"] == ""
        assert closed_env["lookups"] == []


# ---------------------------------------------------------------------------
# get_pr_base_ref
# ---------------------------------------------------------------------------

def _api(monkeypatch, result):
    """Mock _gh_api to return *result* (or raise it); return the list of calls."""
    calls = []

    def fake_gh_api(method, url, token, payload=None, **kwargs):
        """Record the call, then raise *result* if it is an exception, else return it."""
        calls.append((method, url, kwargs))
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(jsm, "_gh_api", fake_gh_api)
    return calls


class TestGetPrBaseRef:
    def test_reads_base_ref_with_a_timeout(self, monkeypatch):
        calls = _api(monkeypatch, (200, json.dumps({"base": {"ref": "master"}})))
        assert jsm.get_pr_base_ref(SCYLLADB, 7, "gh") == "master"
        assert calls == [("GET", "https://api.github.com/repos/scylladb/scylladb/pulls/7",
                          {"timeout": jsm._PR_LOOKUP_TIMEOUT})]

    def test_uses_a_pr_already_read_without_a_request(self, monkeypatch):
        calls = _api(monkeypatch, (500, "boom"))
        assert jsm.get_pr_base_ref(SCYLLADB, 7, "gh", pr={"base": {"ref": "branch-2026.4"}}) == "branch-2026.4"
        assert jsm.get_pr_base_ref(SCYLLADB, 7, "gh", pr=None) == ""   # a failed fetch_pr
        assert calls == []

    @pytest.mark.parametrize("result", [
        (404, '{"message": "Not Found"}'),
        (500, "boom"),
        (200, "not json"),
        (200, "null"),
        (200, json.dumps({"number": 7})),            # no base
        (200, json.dumps({"base": None})),
        (200, json.dumps({"base": "master"})),       # base is not an object
        (200, json.dumps({"base": {"ref": 5}})),     # ref is not a string
        URLError("connection reset"),
        TimeoutError("timed out"),
    ])
    def test_returns_empty_on_failure(self, monkeypatch, result):
        _api(monkeypatch, result)
        assert jsm.get_pr_base_ref(SCYLLADB, 7, "gh") == ""


# ---------------------------------------------------------------------------
# Through the real jira_status_transition: which transition id is POSTed
# ---------------------------------------------------------------------------

@pytest.fixture
def jira_posts(monkeypatch):
    """Run the closed handler with the real jira_status_transition; record POSTed ids."""
    posts = []
    monkeypatch.setattr(jsl, "extract_closed_pr_jira_keys", lambda *a, **k: ["SCYLLADB-1"])
    monkeypatch.setattr(jsl, "add_pr_weblink_to_jira", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "apply_jira_labels_to_pr", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "add_comment_to_jira", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "get_pr_people", lambda *a, **k: ("", []))
    monkeypatch.setattr(jsl, "fetch_pr", lambda *a, **k: None)
    monkeypatch.setattr(jsm, "_jira_put", lambda *a: (204, ""))
    monkeypatch.setattr(jsm, "_post_transition",
                        lambda key, tid, auth: posts.append((key, tid)) or (204, ""))

    def run(repo, base_ref, status="In Review"):
        """Merge PR #7 of *repo* into *base_ref*, SCYLLADB-1 in *status*; return the POSTs."""
        csv = _details_csv(("SCYLLADB-1", status))
        monkeypatch.setattr(jsl, "extract_jira_issue_details", lambda *a, **k: (csv, "", []))
        jsl.manage_closed_gh_event("PR title", "Fixes: SCYLLADB-1", 7, True, repo, "gh", "u:t",
                                   base_ref=base_ref)
        return posts

    return run


class TestRealTransition:
    def test_scylladb_master_posts_done(self, jira_posts):
        assert jira_posts(SCYLLADB, "master") == [("SCYLLADB-1", "141")]
        assert jsm.get_sync_failures() == []

    def test_scylladb_backport_posts_merged(self, jira_posts):
        assert jira_posts(SCYLLADB, "branch-2026.4") == [("SCYLLADB-1", "7")]

    def test_already_closed_issue_is_left_alone(self, jira_posts):
        assert jira_posts(SCYLLADB, "master", status="Merged") == []


# ---------------------------------------------------------------------------
# reconcile_merged_prs.reconcile_pr: the nightly safety net for missed merges
# ---------------------------------------------------------------------------

RECONCILE_PR = {
    "number": 7,
    "title": "PR title",
    "body": "Fixes: SCYLLADB-1",
    "html_url": "https://github.com/scylladb/scylladb/pull/7",
    "merged_at": "2026-11-01T10:00:00Z",
}


@pytest.fixture
def reconcile(monkeypatch, base_ref_api):
    """Mock the lookups of reconcile_pr: SCYLLADB-1 was missed by the sync.

    Returns a runner taking (repo, base_ref, status, dry_run, real_transition,
    edited); the PR carries *base_ref* like a listed PR does. It records the
    base-branch lookups, the transitions and the POSTed ids.
    """
    seen = {"lookups": base_ref_api.lookups, "transitions": [], "posts": []}
    monkeypatch.setattr(rmp, "extract_closed_pr_jira_keys", lambda *a: ["SCYLLADB-1"])
    monkeypatch.setattr(rmp, "get_issue_status_category", lambda key, auth: (200, "indeterminate"))
    monkeypatch.setattr(rmp, "status_changed_since", lambda *a, **kw: False)
    monkeypatch.setattr(rmp, "add_comment_to_jira", lambda *a, **kw: None)
    monkeypatch.setattr(jsm, "_jira_put", lambda *a: (204, ""))
    monkeypatch.setattr(jsm, "_post_transition",
                        lambda key, tid, auth: seen["posts"].append((key, tid)) or (204, ""))

    def run(repo, base_ref, status="In Review", dry_run=False, real_transition=False, edited=False):
        """Reconcile PR #7 of *repo*, merged into *base_ref*; return its result."""
        csv = _details_csv(("SCYLLADB-1", status))
        monkeypatch.setattr(rmp, "extract_jira_issue_details", lambda *a: (csv, "", []))
        monkeypatch.setattr(rmp, "_edited_after", lambda *a: edited)
        base_ref_api.answer = base_ref
        if not real_transition:
            def fake_transition(csv_text, name, tid, auth):
                """Record the transition and report every planned issue as moved."""
                seen["transitions"].append((name, tid))
                return [row[0] for row in jsm._plan_transitions(csv_text, name)[0]]

            monkeypatch.setattr(rmp, "jira_status_transition", fake_transition)
        pr = {**RECONCILE_PR, "base": {"ref": base_ref}}
        return rmp.reconcile_pr(repo, pr, "gh", "u:t", dry_run)

    run.seen = seen
    return run


class TestReconcile:
    def test_scylladb_master_merge_goes_to_done(self, reconcile):
        assert reconcile(SCYLLADB, "master") == ["SCYLLADB-1"]
        assert reconcile.seen["transitions"] == [DONE]
        # The listed PR carries its base branch: no API read.
        assert reconcile.seen["lookups"] == []
        assert jsm.get_sync_failures() == []

    def test_scylladb_backport_goes_to_merged(self, reconcile):
        assert reconcile(SCYLLADB, "branch-2026.4") == ["SCYLLADB-1"]
        assert reconcile.seen["transitions"] == [MERGED]
        assert reconcile.seen["lookups"] == []

    @pytest.mark.parametrize("repo", ["scylladb/staging", "scylladb/scylla-cluster-tests"])
    def test_other_repos_go_to_merged_without_an_api_call(self, reconcile, repo):
        assert reconcile(repo, "master") == ["SCYLLADB-1"]
        assert reconcile.seen["transitions"] == [MERGED]
        assert reconcile.seen["lookups"] == []

    def test_unknown_base_branch_falls_back_to_merged(self, reconcile, capsys):
        # Same policy as the closed handler (resolve_merged_target).
        assert reconcile(SCYLLADB, "") == ["SCYLLADB-1"]
        assert reconcile.seen["transitions"] == [MERGED]
        # No base branch on the listed PR: it is read from the API.
        assert reconcile.seen["lookups"] == [(SCYLLADB, 7, "gh")]
        assert "linked issues will move to 'Merged'" in capsys.readouterr().out
        assert jsm.get_sync_failures() == []

    def test_dry_run_reports_without_transition(self, reconcile, capsys):
        assert reconcile(SCYLLADB, "master", dry_run=True) == ["SCYLLADB-1"]
        assert reconcile.seen["transitions"] == []
        assert "-> Done" in capsys.readouterr().out

    def test_issue_already_merged_is_left_alone_without_a_lookup(self, reconcile):
        # The base branch is read only after the filtering that can drop every issue.
        assert reconcile(SCYLLADB, "master", status="Merged") == []
        assert reconcile.seen["transitions"] == []
        assert reconcile.seen["lookups"] == []

    def test_pr_edited_after_merge_makes_no_lookup(self, reconcile):
        assert reconcile(SCYLLADB, "master", edited=True) == []
        assert reconcile.seen["lookups"] == []
        assert reconcile.seen["transitions"] == []

    def test_real_transition_posts_done_for_master(self, reconcile):
        assert reconcile(SCYLLADB, "master", real_transition=True) == ["SCYLLADB-1"]
        assert reconcile.seen["posts"] == [("SCYLLADB-1", "141")]
        assert jsm.get_sync_failures() == []

    def test_real_transition_posts_merged_for_backport(self, reconcile):
        assert reconcile(SCYLLADB, "branch-2026.4", real_transition=True) == ["SCYLLADB-1"]
        assert reconcile.seen["posts"] == [("SCYLLADB-1", "7")]

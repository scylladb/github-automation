"""
Unit tests for PM-366 in the PR-events Jira sync: the comments the sync adds to
Jira name the PR's author and assignees, after the PR link:

    A new linked PR was created: <PR title>. Author: @alice. Assignees: @bob, @carol.

  - get_pr_people: reads user.login and assignees[].login, ("", []) on failure,
  - _build_adf_comment / add_comment_to_jira: the ADF nodes, each login linked
    to its GitHub page, and the comment unchanged when there is nobody to name,
  - the opened, closed and labeled (promoted-to-*) handlers and the reconcile
    job pass the people on; the opened handler and the reconcile job reuse the
    PR they already read, so naming the people costs no extra request.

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
rmp = importlib.import_module("reconcile_merged_prs")

PR = {"number": 7, "user": {"login": "alice"}, "assignees": [{"login": "bob"}, {"login": "carol"}]}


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


def _gh(monkeypatch, result):
    """Mock _gh_api to return *result* (or raise it); return the list of calls."""
    calls = []

    def fake(method, url, token, payload=None, **kwargs):
        calls.append((method, url, kwargs))
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(jsm, "_gh_api", fake)
    return calls


def _texts(payload):
    """The text of each ADF node of a one-paragraph comment payload."""
    return [n["text"] for n in payload["body"]["content"][0]["content"]]


def _plain(payload):
    """The comment as one string, as a Jira reader sees it."""
    return "".join(_texts(payload))


def _hrefs(payload):
    """{node text: link target} for the linked nodes of a comment payload."""
    return {n["text"]: n["marks"][0]["attrs"]["href"]
            for n in payload["body"]["content"][0]["content"] if n.get("marks")}


# ---------------------------------------------------------------------------
# get_pr_people
# ---------------------------------------------------------------------------

class TestGetPrPeople:
    def test_reads_author_and_assignees_with_a_timeout(self, monkeypatch):
        calls = _gh(monkeypatch, (200, json.dumps(PR)))
        assert jsm.get_pr_people("o/r", 7, "t") == ("alice", ["bob", "carol"])
        assert calls == [("GET", "https://api.github.com/repos/o/r/pulls/7",
                          {"timeout": jsm._PR_LOOKUP_TIMEOUT})]

    def test_no_assignees(self, monkeypatch):
        _gh(monkeypatch, (200, json.dumps({"user": {"login": "alice"}, "assignees": []})))
        assert jsm.get_pr_people("o/r", 7, "t") == ("alice", [])

    def test_uses_a_pr_already_read_without_a_request(self, monkeypatch):
        calls = _gh(monkeypatch, (500, "boom"))
        assert jsm.get_pr_people("o/r", 7, "t", pr=PR) == ("alice", ["bob", "carol"])
        assert calls == []

    def test_a_failed_read_passed_in_names_nobody(self, monkeypatch, capsys):
        calls = _gh(monkeypatch, (200, json.dumps(PR)))
        assert jsm.get_pr_people("o/r", 7, "t", pr=None) == ("", [])
        assert calls == []
        assert "will not name them" in capsys.readouterr().out

    @pytest.mark.parametrize("result", [
        (404, '{"message": "Not Found"}'),
        (500, "boom"),
        (200, "not json"),
        (200, "null"),
        TimeoutError("timed out"),
    ])
    def test_unreadable_pr_names_nobody(self, monkeypatch, result):
        _gh(monkeypatch, result)
        assert jsm.get_pr_people("o/r", 7, "t") == ("", [])

    @pytest.mark.parametrize("pr, expected", [
        ({}, ("", [])),
        ({"user": None, "assignees": None}, ("", [])),
        ({"user": "alice"}, ("", [])),                                   # user is not an object
        ({"user": {"login": 5}}, ("", [])),                              # login is not a string
        ({"user": {"login": "alice"}, "assignees": [None, {"login": ""}, {}, {"login": "bob"}]},
         ("alice", ["bob"])),
    ])
    def test_malformed_fields_are_skipped(self, pr, expected):
        assert jsm.get_pr_people("o/r", 7, "t", pr=pr) == expected


# ---------------------------------------------------------------------------
# _build_adf_comment
# ---------------------------------------------------------------------------

class TestBuildAdfComment:
    def test_without_people_the_comment_is_unchanged(self):
        assert jsm._build_adf_comment("A new linked PR was created: ", "Title", "https://x/pull/7") == {
            "body": {"type": "doc", "version": 1, "content": [{"type": "paragraph", "content": [
                {"type": "text", "text": "A new linked PR was created: "},
                {"type": "text", "text": "Title", "marks": [{"type": "link", "attrs": {"href": "https://x/pull/7"}}]},
            ]}]},
        }

    def test_author_and_assignees_follow_the_link(self):
        payload = jsm._build_adf_comment("A new linked PR was created: ", "Title", "https://x/pull/7",
                                         "alice", ["bob", "carol"])
        assert _plain(payload) == ("A new linked PR was created: Title. "
                                   "Author: @alice. Assignees: @bob, @carol.")
        assert _hrefs(payload) == {
            "Title": "https://x/pull/7",
            "@alice": "https://github.com/alice",
            "@bob": "https://github.com/bob",
            "@carol": "https://github.com/carol",
        }

    def test_one_assignee_is_singular(self):
        payload = jsm._build_adf_comment("Closed via PR merge ", "Title", "https://x/pull/7", "alice", ["bob"])
        assert _plain(payload) == "Closed via PR merge Title. Author: @alice. Assignee: @bob."

    def test_author_only(self):
        payload = jsm._build_adf_comment("Closed via PR merge ", "Title", "https://x/pull/7", "alice", [])
        assert _plain(payload) == "Closed via PR merge Title. Author: @alice."

    def test_assignees_only(self):
        payload = jsm._build_adf_comment("Closed via PR merge ", "Title", "https://x/pull/7", "", ["bob"])
        assert _plain(payload) == "Closed via PR merge Title. Assignee: @bob."

    def test_the_author_assigned_to_the_pr_is_named_in_both_parts(self):
        payload = jsm._build_adf_comment("Closed via PR merge ", "Title", "https://x/pull/7", "alice", ["alice"])
        assert _plain(payload) == "Closed via PR merge Title. Author: @alice. Assignee: @alice."

    def test_repeated_assignees_are_listed_once(self):
        payload = jsm._build_adf_comment("x ", "Title", "https://x/pull/7", "alice", ["bob", "bob", ""])
        assert _plain(payload) == "x Title. Author: @alice. Assignee: @bob."

    def test_a_bot_links_to_its_app_page(self):
        payload = jsm._build_adf_comment("x ", "Title", "https://x/pull/7", "dependabot[bot]", ["copilot[bot]"])
        assert _hrefs(payload)["@dependabot[bot]"] == "https://github.com/apps/dependabot"
        assert _hrefs(payload)["@copilot[bot]"] == "https://github.com/apps/copilot"

    def test_without_a_link_the_people_follow_the_text(self):
        payload = jsm._build_adf_comment("A new linked PR was created: ", "", "", "alice", [])
        assert _plain(payload) == "A new linked PR was created. Author: @alice."

    @pytest.mark.parametrize("title", ["Fix crash.", "Fix crash!", "Fix crash?"])
    def test_a_title_that_ends_a_sentence_gets_no_second_stop(self, title):
        payload = jsm._build_adf_comment("x ", title, "https://x/pull/7", "alice", ["bob"])
        assert _plain(payload) == f"x {title} Author: @alice. Assignee: @bob."

    def test_a_text_that_ends_a_sentence_gets_no_second_stop(self):
        payload = jsm._build_adf_comment("Done. ", "", "", "", ["bob"])
        assert _plain(payload) == "Done. Assignee: @bob."

    def test_without_a_link_or_people_the_text_is_unchanged(self):
        payload = jsm._build_adf_comment("hello ", "", "")
        assert _texts(payload) == ["hello "]


# ---------------------------------------------------------------------------
# add_comment_to_jira
# ---------------------------------------------------------------------------

class TestAddCommentToJira:
    @pytest.fixture
    def posts(self, monkeypatch):
        posts = []
        monkeypatch.setattr(jsm, "_jira_post", lambda url, payload, auth: posts.append((url, payload)) or (201, ""))
        return posts

    def test_posts_the_people(self, posts):
        jsm.add_comment_to_jira('["SCT-1"]', "Closed via PR merge ", "u:t",
                                link_text="Title", link_url="https://x/pull/7",
                                author="alice", assignees=["bob"])
        assert [url for url, _ in posts] == [f"{jsm.JIRA_BASE_URL}/rest/api/3/issue/SCT-1/comment"]
        assert _plain(posts[0][1]) == "Closed via PR merge Title. Author: @alice. Assignee: @bob."

    def test_callers_that_pass_no_people_are_unchanged(self, posts):
        jsm.add_comment_to_jira('["SCT-1"]', "Closed via PR merge ", "u:t",
                                link_text="Title", link_url="https://x/pull/7")
        assert _plain(posts[0][1]) == "Closed via PR merge Title"


# ---------------------------------------------------------------------------
# The handlers pass the people on
# ---------------------------------------------------------------------------

@pytest.fixture
def handler(monkeypatch):
    """Stub every external step of the handlers; record comments and PR reads.

    ``handler.pr`` is what a PR read returns (None: the read failed),
    ``handler.status`` the status of SCT-1 in the issue details.
    """
    state = {"comments": [], "reads": [], "pr": PR, "status": "In Review"}

    monkeypatch.setattr(jsl, "enforce_backport_fixes_on_body_change", lambda *a: False)
    monkeypatch.setattr(jsl, "extract_jira_keys", lambda *a, **k: ["SCT-1"])
    monkeypatch.setattr(jsl, "extract_closed_pr_jira_keys", lambda *a, **k: ["SCT-1"])
    monkeypatch.setattr(jsl, "add_pr_weblink_to_jira", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "add_label_to_jira_issue", lambda *a, **k: [])
    monkeypatch.setattr(jsl, "extract_jira_issue_details",
                        lambda *a, **k: (_details_csv(("SCT-1", state["status"])), "", []))
    monkeypatch.setattr(jsl, "apply_jira_labels_to_pr", lambda *a, **k: None)
    monkeypatch.setattr(jsl, "jira_status_transition", lambda *a, **k: [])
    monkeypatch.setattr(jsl, "get_pr_is_draft", lambda *a, **k: False)
    monkeypatch.setattr(jsl, "get_pr_requested_reviewers", lambda *a, **k: [])

    def fake_fetch_pr(owner_repo, pr_number, gh_token):
        state["reads"].append(pr_number)
        return state["pr"]

    # Both the opened handler's own read and get_pr_people's default read.
    monkeypatch.setattr(jsl, "fetch_pr", fake_fetch_pr)
    monkeypatch.setattr(jsm, "_fetch_pr", lambda o, n, t, **k: fake_fetch_pr(o, n, t))

    def fake_comment(keys_json, text, auth, link_text="", link_url="", author="", assignees=()):
        state["comments"].append({"keys": json.loads(keys_json), "text": text, "link": link_text,
                                  "author": author, "assignees": list(assignees)})

    monkeypatch.setattr(jsl, "add_comment_to_jira", fake_comment)
    return state


class TestOpenedHandler:
    def test_names_the_people_from_the_one_pr_read(self, monkeypatch, handler):
        monkeypatch.setenv("CALLER_ACTION", "opened")
        jsl.manage_opened_gh_event("Title", "Fixes: SCT-1", 7, "o/r", "t", "u:t")
        assert handler["comments"] == [{"keys": ["SCT-1"], "text": "A new linked PR was created: ",
                                        "link": "Title", "author": "alice", "assignees": ["bob", "carol"]}]
        assert handler["reads"] == [7]

    def test_unreadable_pr_still_comments(self, monkeypatch, handler):
        monkeypatch.setenv("CALLER_ACTION", "opened")
        handler["pr"] = None
        jsl.manage_opened_gh_event("Title", "Fixes: SCT-1", 7, "o/r", "t", "u:t")
        assert [(c["text"], c["author"], c["assignees"]) for c in handler["comments"]] == [
            ("A new linked PR was created: ", "", [])]
        assert handler["reads"] == [7]

    def test_edited_neither_comments_nor_reads_the_pr(self, monkeypatch, handler):
        monkeypatch.setenv("CALLER_ACTION", "edited")
        jsl.manage_opened_gh_event("Title", "Fixes: SCT-1", 7, "o/r", "t", "u:t")
        assert handler["comments"] == []
        assert handler["reads"] == []


class TestClosedHandler:
    @pytest.mark.parametrize("merged, text", [(True, "Closed via PR merge "), (False, "PR closed without merge ")])
    def test_names_the_people(self, handler, merged, text):
        jsl.manage_closed_gh_event("Title", "Fixes: SCT-1", 7, merged, "o/r", "t", "u:t", base_ref="master")
        assert handler["comments"] == [{"keys": ["SCT-1"], "text": text, "link": "Title",
                                        "author": "alice", "assignees": ["bob", "carol"]}]
        assert handler["reads"] == [7]

    def test_merge_without_a_base_ref_reads_the_pr_once(self, monkeypatch, handler):
        # The one read names the people and gives the base branch (PM-365).
        transitions = []
        monkeypatch.setattr(jsl, "jira_status_transition", lambda csv_, name, tid, auth: transitions.append(name))
        handler["pr"] = {**PR, "base": {"ref": "master"}}
        jsl.manage_closed_gh_event("Title", "Fixes: SCT-1", 7, True, "scylladb/scylladb", "t", "u:t", base_ref="")
        assert handler["comments"][0]["author"] == "alice"
        assert transitions == [jsm.DONE_STATUS_NAME]
        assert handler["reads"] == [7]

    def test_unreadable_pr_still_comments(self, handler):
        handler["pr"] = None
        jsl.manage_closed_gh_event("Title", "Fixes: SCT-1", 7, True, "o/r", "t", "u:t", base_ref="master")
        assert [(c["text"], c["author"]) for c in handler["comments"]] == [("Closed via PR merge ", "")]

    @pytest.mark.parametrize("status", ["Merged", "Done"])
    def test_no_read_when_there_is_nothing_to_comment_on(self, handler, status):
        handler["status"] = status
        jsl.manage_closed_gh_event("Title", "Fixes: SCT-1", 7, True, "o/r", "t", "u:t", base_ref="master")
        assert handler["comments"] == []
        assert handler["reads"] == []


class TestLabeledHandler:
    @pytest.mark.parametrize("label", ["promoted-to-master", "promoted-to-branch-2026.4"])
    def test_promoted_names_the_people(self, handler, label):
        jsl.manage_labeled_gh_event("Title", "Fixes: SCT-1", 7, label, "o/r", "t", "u:t")
        assert handler["comments"] == [{"keys": ["SCT-1"], "text": f"Closed via {label} label on PR ",
                                        "link": "Title", "author": "alice", "assignees": ["bob", "carol"]}]
        assert handler["reads"] == [7]

    def test_other_labels_neither_comment_nor_read_the_pr(self, handler):
        jsl.manage_labeled_gh_event("Title", "Fixes: SCT-1", 7, "area/build", "o/r", "t", "u:t")
        assert handler["comments"] == []
        assert handler["reads"] == []


# ---------------------------------------------------------------------------
# reconcile_merged_prs: the search result already carries the people
# ---------------------------------------------------------------------------

class TestReconcile:
    def test_names_the_people_from_the_search_result(self, monkeypatch):
        pr = {"number": 7, "title": "Title", "body": "Fixes: SCT-1",
              "html_url": "https://github.com/o/r/pull/7",
              "pull_request": {"merged_at": "2026-11-01T10:00:00Z"},
              "user": {"login": "alice"}, "assignees": [{"login": "bob"}]}
        comments = []
        monkeypatch.setattr(rmp, "extract_closed_pr_jira_keys", lambda *a, **k: ["SCT-1"])
        monkeypatch.setattr(rmp, "get_issue_status_category", lambda *a: (200, "indeterminate"))
        monkeypatch.setattr(rmp, "status_changed_since", lambda *a, **k: False)
        monkeypatch.setattr(rmp, "extract_jira_issue_details",
                            lambda *a: (_details_csv(("SCT-1", "In Review")), "", []))
        monkeypatch.setattr(rmp, "_edited_after", lambda *a: False)
        monkeypatch.setattr(rmp, "jira_status_transition", lambda *a: ["SCT-1"])
        monkeypatch.setattr(rmp, "add_comment_to_jira",
                            lambda keys_json, text, auth, **kw: comments.append(kw))
        calls = _gh(monkeypatch, (500, "no request expected"))

        assert rmp.reconcile_pr("o/r", pr, "gh", "u:t", False) == ["SCT-1"]
        assert [(c["author"], c["assignees"]) for c in comments] == [("alice", ["bob"])]
        assert calls == []

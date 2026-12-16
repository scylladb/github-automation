"""
Unit tests for where backport branches are pushed (RELENG-1173).

By default backport branches go to the scylladbbot fork. With
BACKPORT_SAME_REPO=true they go to the target repo itself, and the PR head
is '<repo owner>:backport/<pr>/to-<version>'.
"""

from unittest.mock import patch, MagicMock

import pytest


@pytest.fixture
def same_repo(bp_module):
    with patch.object(bp_module, "SAME_REPO_BRANCHES", True):
        yield


def _repo(make_repo):
    repo = make_repo(full_name="scylladb/scylla-pkg", name="scylla-pkg")
    repo.owner = MagicMock()
    repo.owner.login = "scylladb"
    return repo


class TestForkModeUnchanged:
    def test_head_owner(self, bp_module, make_repo):
        assert bp_module.backport_head_owner(_repo(make_repo)) == "scylladbbot"

    def test_urls(self, bp_module, make_repo):
        token = bp_module.github_token
        repo = _repo(make_repo)
        assert bp_module.backport_clone_url(repo) == \
            f"https://scylladbbot:{token}@github.com/scylladb/scylla-pkg.git"
        assert bp_module.backport_push_url(repo) == \
            f"https://scylladbbot:{token}@github.com/scylladbbot/scylla-pkg.git"

    def test_heads(self, bp_module, make_repo):
        assert bp_module.backport_heads(_repo(make_repo), "backport/10/to-2026.4") == \
            ["scylladbbot:backport/10/to-2026.4"]

    def test_default_bot_logins(self, bp_module):
        assert "scylladbbot" in bp_module.BOT_LOGINS


class TestSameRepoMode:
    def test_head_owner(self, bp_module, make_repo, same_repo):
        assert bp_module.backport_head_owner(_repo(make_repo)) == "scylladb"

    def test_urls_point_at_target_repo(self, bp_module, make_repo, same_repo):
        token = bp_module.github_token
        repo = _repo(make_repo)
        expected = f"https://x-access-token:{token}@github.com/scylladb/scylla-pkg.git"
        assert bp_module.backport_clone_url(repo) == expected
        assert bp_module.backport_push_url(repo) == expected

    def test_heads_include_old_fork_head(self, bp_module, make_repo, same_repo):
        assert bp_module.backport_heads(_repo(make_repo), "backport/10/to-2026.4") == \
            ["scylladb:backport/10/to-2026.4", "scylladbbot:backport/10/to-2026.4"]

    def test_create_pull_request_uses_repo_head(self, bp_module, make_pr, make_repo, same_repo):
        repo = _repo(make_repo)
        repo.create_pull.return_value = make_pr(number=42)
        pr = make_pr(number=10, labels=[])

        bp_module.create_pull_request(repo, "backport/10/to-2026.4", "branch-2026.4", pr,
                                      "[Backport 2026.4] Fix", ["abc123"])

        assert repo.create_pull.call_args.kwargs["head"] == "scylladb:backport/10/to-2026.4"

    def test_find_existing_checks_new_then_old_head(self, bp_module, make_pr, make_repo, same_repo):
        repo = _repo(make_repo)
        old_pr = make_pr(number=7)
        # open: new head, old head (found)
        repo.get_pulls.side_effect = [[], [old_pr]]

        result = bp_module.find_existing_backport_pr(repo, 10, "2026.4")

        assert result.number == 7
        heads = [c.kwargs["head"] for c in repo.get_pulls.call_args_list]
        assert heads == ["scylladb:backport/10/to-2026.4", "scylladbbot:backport/10/to-2026.4"]

    def test_find_existing_checks_all_states_for_both_heads(self, bp_module, make_pr, make_repo, same_repo):
        repo = _repo(make_repo)
        merged_pr = make_pr(number=8, state="closed")
        # open: new, old; all: new (found)
        repo.get_pulls.side_effect = [[], [], [merged_pr]]

        result = bp_module.find_existing_backport_pr(repo, 10, "2026.4")

        assert result.number == 8
        assert repo.get_pulls.call_args_list[2].kwargs["state"] == "all"


class TestAppBotLogin:
    def test_dedup_accepts_app_bot(self, bp_module, make_pr, make_repo):
        repo = _repo(make_repo)
        other_pr = make_pr(number=99)
        other_pr.head = MagicMock()
        other_pr.head.ref = "backport/20/to-2026.4"
        other_pr.title = "[Backport 2026.4] Fix bug"
        other_pr.user = MagicMock()
        other_pr.user.login = "scylladb-backport[bot]"
        repo.get_pulls.side_effect = [[], [], [other_pr]]

        with patch.object(bp_module, "BOT_LOGINS", {"scylladbbot", "scylladb-backport[bot]"}):
            result = bp_module.find_existing_backport_pr(repo, 10, "2026.4", "Fix bug")

        assert result.number == 99

    def test_dedup_ignores_app_bot_when_not_configured(self, bp_module, make_pr, make_repo):
        repo = _repo(make_repo)
        other_pr = make_pr(number=99)
        other_pr.head = MagicMock()
        other_pr.head.ref = "backport/20/to-2026.4"
        other_pr.title = "[Backport 2026.4] Fix bug"
        other_pr.user = MagicMock()
        other_pr.user.login = "scylladb-backport[bot]"
        repo.get_pulls.side_effect = [[], [], [other_pr]]

        with patch.object(bp_module, "BOT_LOGINS", {"scylladbbot"}):
            result = bp_module.find_existing_backport_pr(repo, 10, "2026.4", "Fix bug")

        assert result is None


class TestBackportPush:
    def _run_backport(self, bp_module, repo, make_pr, make_commit):
        pr = make_pr(number=10, title="Fix bug")
        repo.get_commit.return_value = make_commit(sha="abc123", parents=[MagicMock()])
        local = MagicMock()
        with patch.object(bp_module, "is_commit_in_branch", return_value=False), \
             patch("tempfile.TemporaryDirectory") as mock_tmp, \
             patch.object(bp_module.Repo, "clone_from", return_value=local) as mock_clone, \
             patch.object(bp_module, "create_pull_request", return_value=make_pr(number=42)):
            mock_tmp.return_value.__enter__ = MagicMock(return_value="/tmp/test")
            mock_tmp.return_value.__exit__ = MagicMock(return_value=False)
            bp_module.backport(repo, pr, "2026.4", ["abc123"], "branch-2026.4")
        return mock_clone.call_args[0][0], local.git.push.call_args[0]

    def test_fork_mode_pushes_to_fork(self, bp_module, make_pr, make_repo, make_commit):
        clone_url, push_args = self._run_backport(bp_module, _repo(make_repo), make_pr, make_commit)
        assert clone_url.endswith("@github.com/scylladb/scylla-pkg.git")
        assert push_args[0].endswith("@github.com/scylladbbot/scylla-pkg.git")
        assert push_args[1] == "backport/10/to-2026.4"

    def test_same_repo_mode_pushes_to_target_repo(self, bp_module, make_pr, make_repo, make_commit, same_repo):
        clone_url, push_args = self._run_backport(bp_module, _repo(make_repo), make_pr, make_commit)
        assert clone_url.startswith("https://x-access-token:")
        assert push_args[0] == clone_url
        assert push_args[1] == "backport/10/to-2026.4"


@pytest.fixture
def branch_repo(bp_module, monkeypatch):
    """Branches of scylladb/scylla-pkg go to the same-owner fork scylla-pkg-backports."""
    monkeypatch.setenv("GITHUB_REPOSITORY", "scylladb/scylla-pkg")
    with patch.object(bp_module, "SAME_REPO_BRANCHES", True), \
         patch.object(bp_module, "BRANCH_REPO", "scylla-pkg-backports"):
        yield


class TestBranchRepoMode:
    def test_head_owner_is_repo_owner(self, bp_module, make_repo, branch_repo):
        assert bp_module.backport_head_owner(_repo(make_repo)) == "scylladb"

    def test_clone_from_target_push_to_branch_repo(self, bp_module, make_repo, branch_repo):
        token = bp_module.github_token
        repo = _repo(make_repo)
        assert bp_module.backport_clone_url(repo) == \
            f"https://x-access-token:{token}@github.com/scylladb/scylla-pkg.git"
        assert bp_module.backport_push_url(repo) == \
            f"https://x-access-token:{token}@github.com/scylladb/scylla-pkg-backports.git"

    def test_heads_match_owner_and_old_fork(self, bp_module, make_repo, branch_repo):
        assert bp_module.backport_heads(_repo(make_repo), "backport/10/to-2026.4") == \
            ["scylladb:backport/10/to-2026.4", "scylladbbot:backport/10/to-2026.4"]

    def test_create_pull_request_passes_head_repo(self, bp_module, make_pr, make_repo, branch_repo):
        repo = _repo(make_repo)
        repo.create_pull.return_value = make_pr(number=42)
        pr = make_pr(number=10, labels=[])

        bp_module.create_pull_request(repo, "backport/10/to-2026.4", "branch-2026.4", pr,
                                      "[Backport 2026.4] Fix", ["abc123"])

        kwargs = repo.create_pull.call_args.kwargs
        assert kwargs["head"] == "scylladb:backport/10/to-2026.4"
        assert kwargs["head_repo"] == "scylladb/scylla-pkg-backports"

    def test_pushes_to_branch_repo(self, bp_module, make_pr, make_repo, make_commit, branch_repo):
        clone_url, push_args = TestBackportPush()._run_backport(bp_module, _repo(make_repo), make_pr, make_commit)
        assert clone_url.endswith("@github.com/scylladb/scylla-pkg.git")
        assert push_args[0].endswith("@github.com/scylladb/scylla-pkg-backports.git")
        assert push_args[1] == "backport/10/to-2026.4"

    @staticmethod
    def _fork_pr(make_pr, number, head_repo="scylladb/scylla-pkg-backports",
                 ref="backport/10/to-2026.4", state="open"):
        pr = make_pr(number=number, state=state)
        pr.head = MagicMock()
        pr.head.ref = ref
        pr.head.repo.full_name = head_repo
        return pr

    def test_find_existing_matches_open_fork_pr_by_head_repo(self, bp_module, make_pr, make_repo, branch_repo):
        """The head filter cannot name the branch repo, so PRs into the base are matched."""
        repo = _repo(make_repo)
        other_ref = self._fork_pr(make_pr, 17, ref="backport/11/to-2026.4")
        other_repo = self._fork_pr(make_pr, 16, head_repo="scylladb/scylla-pkg")
        fork_pr = self._fork_pr(make_pr, 15)
        # open: new head, old head, PRs into the base
        repo.get_pulls.side_effect = [[], [], [other_ref, other_repo, fork_pr]]

        result = bp_module.find_existing_backport_pr(repo, 10, "2026.4")

        assert result.number == 15
        assert repo.get_pulls.call_args_list[2].kwargs == {
            "state": "open", "base": "next-2026.4", "sort": "created", "direction": "desc"}

    def test_base_scan_stops_at_source_pr(self, bp_module, make_pr, make_repo, branch_repo):
        """PRs opened before the source PR can't be its backport, so the listing stops there."""
        repo = _repo(make_repo)

        def pulls():
            yield make_pr(number=10)
            raise AssertionError("listed past the source PR")

        repo.get_pulls.side_effect = [[], [], pulls()]

        assert list(bp_module.find_backport_pulls(repo, "backport/10/to-2026.4", "next-2026.4")) == []

    def test_find_existing_matches_merged_fork_pr(self, bp_module, make_pr, make_repo, branch_repo):
        repo = _repo(make_repo)
        merged = self._fork_pr(make_pr, 18, state="closed")
        # open: new head, old head, base; all: new head, old head, base
        repo.get_pulls.side_effect = [[], [], [], [], [], [merged]]

        result = bp_module.find_existing_backport_pr(repo, 10, "2026.4")

        assert result.number == 18
        assert repo.get_pulls.call_args_list[5].kwargs["state"] == "all"
        assert repo.get_pulls.call_args_list[5].kwargs["base"] == "next-2026.4"

    def test_create_pull_request_fallback_finds_fork_pr(self, bp_module, make_pr, make_repo, branch_repo):
        """'A pull request already exists' reuses the open PR from the branch repo."""
        repo = _repo(make_repo)
        repo.create_pull.side_effect = bp_module.GithubException(
            422, {"message": "A pull request already exists"}, None)
        fork_pr = self._fork_pr(make_pr, 17)
        repo.get_pulls.side_effect = [[], [], [fork_pr]]
        pr = make_pr(number=10, labels=[])

        result = bp_module.create_pull_request(repo, "backport/10/to-2026.4", "branch-2026.4", pr,
                                               "[Backport 2026.4] Fix", ["abc123"])

        assert result is fork_pr
        fork_pr.edit.assert_called()

    def test_other_repos_are_not_affected(self, bp_module, make_repo, branch_repo):
        """Submodule repos keep their branches in the repo itself."""
        token = bp_module.github_token
        seastar = make_repo(full_name="scylladb/scylla-seastar", name="scylla-seastar")
        seastar.owner = MagicMock()
        seastar.owner.login = "scylladb"
        assert bp_module.backport_branch_repo(seastar) is None
        assert bp_module.backport_push_url(seastar) == \
            f"https://x-access-token:{token}@github.com/scylladb/scylla-seastar.git"
        seastar.create_pull.return_value = MagicMock()
        bp_module.create_backport_pull(seastar, "backport/10/to-2026.4", base="branch-2026.4", title="t", body="b")
        assert "head_repo" not in seastar.create_pull.call_args.kwargs

    def test_branch_repo_without_app_skips_bot_fork(self, bp_module, make_repo, monkeypatch):
        """branch_repo works with a gh_token too: no scylladbbot fork is needed."""
        monkeypatch.setenv("GITHUB_REPOSITORY", "scylladb/scylla-pkg")
        with patch.object(bp_module, "SAME_REPO_BRANCHES", False), \
             patch.object(bp_module, "BRANCH_REPO", "scylla-pkg-backports"):
            repo = _repo(make_repo)
            assert bp_module.backport_head_owner(repo) == "scylladb"
            assert bp_module.backport_push_url(repo).endswith("@github.com/scylladb/scylla-pkg-backports.git")

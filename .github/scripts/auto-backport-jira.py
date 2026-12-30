#!/usr/bin/env python3

import argparse
import base64
import os
import re
import sys
import tempfile
import time
import logging
import requests
from typing import Optional, List, Dict, Tuple

from github import Github, GithubException, GithubRetry
from git import Repo, GitCommandError

from search_commits import is_null_sha

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# GitHub token
try:
    github_token = os.environ["GITHUB_TOKEN"]
except KeyError:
    print("Please set the 'GITHUB_TOKEN' environment variable")
    sys.exit(1)

# PyGithub's default GithubRetry only retries 403 (its secondary-rate-limit
# signature) and 5xx. GitHub sometimes signals the same secondary rate limit
# via a plain 429 instead, which the default forcelist misses, causing the
# whole run to abort on the first throttle. Add 429 and back off further.
GITHUB_RETRY = GithubRetry(
    total=5,
    backoff_factor=60,
    backoff_max=300,
    status_forcelist=list(range(500, 600)) + [403, 429],
)

# Jira credentials (optional - only needed for Jira integration)
# Supports USER_AND_KEY_FOR_JIRA_AUTOMATION in "user:token" format
JIRA_AUTH = os.environ.get("JIRA_AUTH", "")
if ":" in JIRA_AUTH:
    JIRA_USER, JIRA_API_TOKEN = JIRA_AUTH.split(":", 1)
else:
    JIRA_USER = None
    JIRA_API_TOKEN = None
JIRA_BASE_URL = "https://scylladb.atlassian.net"  # links only
# REST calls: a service account's API token only works through this gateway, not the site URL
JIRA_API_URL = "https://api.atlassian.com/ex/jira/440509d8-b7c6-4d6f-90cd-6912671b050c"


# Where backport branches live. By default they are pushed to the scylladbbot fork and
# the PR is opened from there. With BACKPORT_SAME_REPO=true they are pushed to the target
# repo itself, so a repo-scoped token (e.g. a GitHub App) is enough and developers can
# push conflict fixes to them.
SAME_REPO_BRANCHES = os.environ.get("BACKPORT_SAME_REPO", "").lower() == "true"
# With BACKPORT_BRANCH_REPO=<name> the calling repo's backport branches are pushed to that
# repo instead: a fork of the calling repo with the same owner, where developers may have
# write access without having it on the calling repo. Submodule repos are not affected.
BRANCH_REPO = os.environ.get("BACKPORT_BRANCH_REPO", "").strip()
FORK_OWNER = "scylladbbot"
# Logins that open backport PRs: scylladbbot, plus the GitHub App bot when one is used.
BOT_LOGINS = {FORK_OWNER} | ({os.environ["BACKPORT_BOT_LOGIN"]} if os.environ.get("BACKPORT_BOT_LOGIN") else set())


# Git failures (clone, commit, push) that stopped a backport branch from being
# created. They are collected here so the remaining versions are still processed,
# and the script exits non-zero at the end instead of reporting a failed backport
# as a success.
git_failures: List[str] = []


def record_git_failure(message: str):
    logging.error(message)
    git_failures.append(message)


def backport_branch_repo(repo) -> Optional[str]:
    """Full name ('owner/repo') of the same-owner repo the branches of repo are pushed to, if one is set."""
    if BRANCH_REPO and repo.full_name == os.environ.get("GITHUB_REPOSITORY"):
        return f'{repo.owner.login}/{BRANCH_REPO}'
    return None


def _owner_hosts_branches(repo) -> bool:
    return SAME_REPO_BRANCHES or backport_branch_repo(repo) is not None


def backport_head_owner(repo) -> str:
    """Owner of the backport branch, as used in a PR head ('owner:branch')."""
    return repo.owner.login if _owner_hosts_branches(repo) else FORK_OWNER


def backport_clone_url(repo) -> str:
    """Authenticated URL of the target repo."""
    user = "x-access-token" if _owner_hosts_branches(repo) else FORK_OWNER
    return f'https://{user}:{github_token}@github.com/{repo.full_name}.git'


def backport_push_url(repo) -> str:
    """Authenticated URL the backport branch is pushed to."""
    branch_repo = backport_branch_repo(repo)
    if branch_repo:
        return f'https://x-access-token:{github_token}@github.com/{branch_repo}.git'
    if SAME_REPO_BRANCHES:
        return backport_clone_url(repo)
    return f'https://{FORK_OWNER}:{github_token}@github.com/{FORK_OWNER}/{repo.name}.git'


def backport_heads(repo, branch: str) -> List[str]:
    """PR heads to look for when checking whether a backport PR already exists.

    PRs opened earlier from the scylladbbot fork are still matched. A branch repo's
    PRs are not reliably matched by these heads: use find_backport_pulls.
    """
    heads = [f'{backport_head_owner(repo)}:{branch}']
    if _owner_hosts_branches(repo):
        heads.append(f'{FORK_OWNER}:{branch}')
    return heads


def create_backport_pull(repo, branch: str, **kwargs):
    """Open the backport PR for branch, from the branch repo when one is set.

    A PR from a fork with the same owner needs head_repo, as 'owner/repo' (a
    bare repo name is rejected as an invalid head): 'owner:branch' alone
    would name the branch in repo itself.
    """
    branch_repo = backport_branch_repo(repo)
    if branch_repo:
        kwargs['head_repo'] = branch_repo
    return repo.create_pull(head=f'{backport_head_owner(repo)}:{branch}', **kwargs)


def find_backport_pulls(repo, branch: str, base: str, state: str = 'open', **kwargs):
    """Yield the PRs into repo whose head is the backport branch.

    The list API's head filter takes only 'owner:branch', so it cannot tell a
    same-owner branch repo apart from repo itself. With a branch repo, the PRs
    into base are also listed, newest first, and matched on their head repo and
    ref. The PR for 'backport/<N>/...' is opened after PR N, so the listing
    stops at PR N rather than paging through the base's whole history.
    """
    for head in backport_heads(repo, branch):
        yield from repo.get_pulls(state=state, head=head, **kwargs)
    branch_repo = backport_branch_repo(repo)
    if branch_repo:
        source = re.match(r'backport/(\d+)/', branch)
        oldest = int(source.group(1)) if source else 0
        newest_first = {**kwargs, 'sort': 'created', 'direction': 'desc'}
        for pull in repo.get_pulls(state=state, base=base, **newest_first):
            if pull.number <= oldest:
                break
            if pull.head.ref == branch and pull.head.repo and pull.head.repo.full_name == branch_repo:
                yield pull


# GitHub Actions run URL for error reporting
GITHUB_RUN_URL = os.environ.get("GITHUB_SERVER_URL", "https://github.com") + "/" + \
                 os.environ.get("GITHUB_REPOSITORY", "") + "/actions/runs/" + \
                 os.environ.get("GITHUB_RUN_ID", "")

# Label for Jira backport issue creation failure
JIRA_FAILURE_LABEL = "jira-sub-issue-creation-failed"
# Issue type used for newly created backport issues (linked to the original via BACKPORT_LINK_TYPE,
# instead of Jira's native sub-task hierarchy)
BACKPORT_ISSUE_TYPE = "Task"
BACKPORT_LINK_TYPE = "Relates"
# Custom field ids on scylladb.atlassian.net. Custom field ids are site-global in
# Jira Cloud, so these hold for every project the automation touches (RELENG,
# SCYLLADB, DTEST, ...), as long as the field is on that project's screen.
JIRA_TEAM_FIELD = "customfield_10001"
JIRA_SPRINT_FIELD = "customfield_10020"
JIRA_STORY_POINTS_FIELD = "customfield_10036"
# Problem Symptom (multi-select) and its "ci stability" option. Backport issues
# inherit only this option, so CI stability work keeps showing in CI stability filters.
JIRA_PROBLEM_SYMPTOM_FIELD = "customfield_11120"
CI_STABILITY_OPTION_ID = "12527"
# Backport issues carry no estimate of their own -- the work was estimated on the
# original issue -- so they land in the sprint with a zero estimate.
BACKPORT_STORY_POINTS = 0
# project key -> active sprint id (or None), resolved once per run
_active_sprint_cache = {}
SCYLLADB_REPO_NAME = "scylladb/scylladb"
SCYLLA_PKG_REPO_NAME = "scylladb/scylla-pkg"
SCYLLA_CLUSTER_TESTS_REPO_NAME = "scylladb/scylla-cluster-tests"
SCYLLA_DTEST_REPO_NAME = "scylladb/scylla-dtest"
MILESTONE_REPOS = {SCYLLADB_REPO_NAME, SCYLLA_PKG_REPO_NAME}
_scylladb_repo_cache = None

# Repositories whose backport PRs target the stable 'branch-X.Y' directly because
# they have no 'next-X.Y' gating branch (all merges go straight to master/branch-X.Y).
# Other repos (scylla-pkg, scylla-dtest, scylla-machine-image) gate via 'next-X.Y'.
BRANCH_TARGET_REPOS = {SCYLLADB_REPO_NAME, SCYLLA_CLUSTER_TESTS_REPO_NAME}

# Repositories that backport in parallel by default (create a PR for every version at
# once, rather than chaining highest->lowest). scylla-cluster-tests has independent
# branches with no chained gating, so backports go to all target branches simultaneously.
PARALLEL_BACKPORT_REPOS = {SCYLLA_CLUSTER_TESTS_REPO_NAME}

# Label that opts a parallel-by-default repo into chained (cascade) backports for a PR.
CASCADE_BACKPORT_LABEL = "cascade_backport"
# Label that opts a chained-by-default repo into parallel backports for a PR.
PARALLEL_BACKPORT_LABEL = "parallel_backport"

# Repositories where a PR with more than one backport/<version> label gets the
# 'parallel_backport' label added automatically before backporting starts, so it
# backports in parallel by default. A 'cascade_backport' label opts a PR out.
AUTO_PARALLEL_BACKPORT_REPOS = {SCYLLA_DTEST_REPO_NAME}

# A backport version token. Supported forms:
#   X.Y          -> regular release branch  (branch-X.Y / next-X.Y)
#   manager-X.Y  -> manager release branch  (manager-X.Y)
#   perf-v<N>    -> performance branch      (branch-perf-v<N>), used by scylla-cluster-tests
VERSION_TOKEN_RE = r'(?:manager-\d+\.\d+|perf-v\d+|\d+\.\d+)'
# backport/<version> label, e.g. backport/2025.4, backport/manager-3.4, backport/perf-v15
# Group 1 captures the version token (e.g. '2025.4', 'manager-3.4', 'perf-v15').
BACKPORT_LABEL_RE = re.compile(rf'^backport/({VERSION_TOKEN_RE})$')
# [Backport <version>] title prefix, capturing the version
BACKPORT_TITLE_RE = re.compile(rf'\[Backport ({VERSION_TOKEN_RE})\]')


def is_pull_request():
    return '--pull-request' in sys.argv[1:]


def is_chain_backport():
    return '--chain-backport' in sys.argv[1:]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--repo', type=str, required=True, help='Github repository name')
    parser.add_argument('--base-branch', type=str, default='refs/heads/next', help='Base branch')
    parser.add_argument('--commits', default=None, type=str, help='Range of promoted commits.')
    parser.add_argument('--pull-request', type=int, help='Pull request number to be backported')
    parser.add_argument('--head-commit', type=str, required=is_pull_request(), help='The HEAD of target branch after the pull request specified by --pull-request is merged')
    parser.add_argument('--label', type=str, required=is_pull_request(), help='Backport label name when --pull-request is defined')
    parser.add_argument('--chain-backport', action='store_true', help='Process chain backport from merged backport PR')
    parser.add_argument('--merged-pr', type=int, help='Merged backport PR number for chain processing')
    parser.add_argument('--promoted-to-branch', type=str, help='Branch name for push events to version branches (e.g., branch-2025.4)')
    return parser.parse_args()


# ============================================================================
# Branch naming helpers
# ============================================================================

def get_branch_prefix(repo_name: str) -> str:
    """
    Get the branch prefix based on repository.

    Repos in BRANCH_TARGET_REPOS (scylladb/scylladb, scylladb/scylla-cluster-tests):
                       Use 'branch-X.Y' as target for backport PRs (no next-X.Y gating).
                       - scylladb/scylladb gates master via 'next' but backports target branch-X.Y.
                       - scylla-cluster-tests has no gating at all: PRs merge straight to
                         master or branch-X.Y, and backports target branch-X.Y directly.

    Other repos: Use 'next-X.Y' as target for backport PRs.
                 Gating: PR → next-X.Y → branch-X.Y
    """
    if repo_name in BRANCH_TARGET_REPOS:
        return "branch-"
    return "next-"


def is_manager_version(version: str) -> bool:
    """
    Check if the version is a manager version (prefixed with 'manager-').
    Example: 'manager-3.4' returns True, '2025.4' returns False.
    """
    return version.startswith("manager-")


def is_perf_version(version: str) -> bool:
    """
    Check if the version is a performance version (e.g., 'perf-v15').
    These map to 'branch-perf-v<N>' branches in scylla-cluster-tests.
    """
    return bool(re.match(r'^perf-v\d+$', version))


def get_branch_name(repo_name: str, version: str) -> str:
    """
    Get the full branch name for a version.
    For manager versions (manager-X.Y), returns 'manager-X.Y'.
    For perf versions (perf-v<N>), returns 'branch-perf-v<N>'.
    For regular versions, returns 'branch-X.Y' or 'next-X.Y' based on repo.
    """
    if is_manager_version(version):
        # Manager versions use the version as-is for branch name
        return version
    if is_perf_version(version):
        # Perf branches are always named 'branch-perf-v<N>'
        return f"branch-{version}"
    prefix = get_branch_prefix(repo_name)
    return f"{prefix}{version}"


def parse_version(version_str: str) -> Tuple[int, int, int]:
    """
    Parse version string like '2025.4', 'manager-3.4', or 'perf-v15' into a tuple for sorting.
    Different kinds are sorted in separate tiers:
      - manager versions: lowest priority (tier 0)
      - regular versions: tier 1
      - perf versions:    highest priority (tier 2)
    """
    if is_perf_version(version_str):
        # perf-v15 -> tier 2, sort by the numeric suffix
        return (2, int(version_str.replace("perf-v", "")), 0)
    # Strip 'manager-' prefix if present for parsing
    clean_version = version_str.replace("manager-", "") if version_str.startswith("manager-") else version_str
    parts = clean_version.split('.')
    # Manager versions get a lower sort priority (0 prefix) vs regular versions (1 prefix)
    prefix = 0 if is_manager_version(version_str) else 1
    return (prefix, int(parts[0]), int(parts[1]))


def sort_versions_descending(versions: List[str]) -> List[str]:
    """
    Sort versions in descending order (highest first).
    Regular versions (2025.4, 2025.3) come before manager versions (manager-3.4);
    perf versions (perf-v15) sort in their own tier.
    """
    return sorted(versions, key=parse_version, reverse=True)


def version_from_branch(branch_name: str) -> Optional[str]:
    """
    Extract the backport version from a stable branch name.
      branch-2025.4   -> 2025.4
      manager-3.4     -> manager-3.4
      branch-perf-v15 -> perf-v15
      master/main/next -> None
    """
    if branch_name in ('master', 'main', 'next'):
        return None
    if branch_name.startswith('manager-'):
        return branch_name
    perf_match = re.search(r'(perf-v\d+)$', branch_name)
    if perf_match:
        return perf_match.group(1)
    version_match = re.search(r'(\d+\.\d+)$', branch_name)
    return version_match.group(1) if version_match else None


# ============================================================================
# Milestone helpers
# ============================================================================

def get_scylladb_repo():
    global _scylladb_repo_cache
    if _scylladb_repo_cache is None:
        g = Github(github_token, retry=GITHUB_RETRY)
        _scylladb_repo_cache = g.get_repo(SCYLLADB_REPO_NAME)
    return _scylladb_repo_cache


def parse_version_triplet(version_str: str) -> Optional[Tuple[int, int, int]]:
    try:
        major, minor, patch = version_str.split('.')
        return int(major), int(minor), int(patch)
    except ValueError:
        return None


def find_master_version_from_file() -> Optional[str]:
    """
    Fetch the VERSION from SCYLLA-VERSION-GEN file in scylladb/scylladb master branch.
    The file contains a line like: VERSION=2026.2.0-dev
    Returns the version without the -dev suffix (e.g., '2026.2.0').
    """
    try:
        url = "https://raw.githubusercontent.com/scylladb/scylladb/master/SCYLLA-VERSION-GEN"
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        
        # Look for VERSION=X.Y.Z-dev pattern
        match = re.search(r'^VERSION=(\d+\.\d+\.\d+)-dev\s*$', response.text, re.MULTILINE)
        if match:
            return match.group(1)
        
        logging.warning("Could not find VERSION=X.Y.Z-dev pattern in SCYLLA-VERSION-GEN")
        return None
    except Exception as e:
        logging.warning(f"Failed to fetch SCYLLA-VERSION-GEN: {e}")
        return None


def find_latest_patch_for_branch(repo, version: str) -> Optional[int]:
    """
    Find the latest patch number for a branch version by scanning tags.
    
    Looks for:
    - Released tags: scylla-X.Y.Z or scylla-X.Y.Z-candidate-...
    - RC tags: scylla-X.Y.Z-rcN or scylla-X.Y.Z-rcN-candidate-...
    
    For branches with only rc tags (no GA release yet), returns -1 so milestone becomes X.Y.0.
    """
    escaped_version = re.escape(version)
    
    # Pattern for released versions: scylla-X.Y.Z or scylla-X.Y.Z-candidate-...
    release_pattern = re.compile(rf'^scylla-{escaped_version}\.(\d+)(?:-candidate-[\w\.-]+)?$')
    # Pattern for rc versions: scylla-X.Y.Z-rcN or scylla-X.Y.Z-rcN-candidate-...
    rc_pattern = re.compile(rf'^scylla-{escaped_version}\.(\d+)-rc\d+(?:-candidate-[\w\.-]+)?$')
    
    latest_patch = None
    has_rc_tags = False
    
    for tag in repo.get_tags():
        # Check for released version first
        match = release_pattern.match(tag.name)
        if match:
            patch = int(match.group(1))
            if latest_patch is None or patch > latest_patch:
                latest_patch = patch
            continue
        
        # Check for rc version (branch exists but no GA release yet)
        rc_match = rc_pattern.match(tag.name)
        if rc_match:
            has_rc_tags = True
            patch = int(rc_match.group(1))
            # Track rc patch but don't override a real release
            if latest_patch is None:
                latest_patch = patch - 1  # Will result in patch+1 = the rc version
    
    # If we found rc tags but no releases, the first release will be X.Y.0
    if latest_patch is None and has_rc_tags:
        return -1  # Results in milestone X.Y.0
    
    return latest_patch


def resolve_master_milestone_title() -> Optional[str]:
    """
    Resolve milestone for master PRs from SCYLLA-VERSION-GEN file.
    E.g., if VERSION=2026.2.0-dev, milestone is '2026.2.0'.
    """
    try:
        master_version = find_master_version_from_file()
        if not master_version:
            logging.warning("Could not resolve master milestone from SCYLLA-VERSION-GEN")
            return None
        return master_version
    except Exception as e:
        logging.warning(f"Failed to resolve master milestone: {e}")
        return None


def resolve_backport_milestone_title(version: str) -> Optional[str]:
    if not version or is_manager_version(version) or is_perf_version(version):
        return None
    try:
        repo = get_scylladb_repo()
        latest_patch = find_latest_patch_for_branch(repo, version)
        if latest_patch is None:
            logging.warning(f"No tags found for backport version {version}")
            return None
        return f"{version}.{latest_patch + 1}"
    except Exception as e:
        logging.warning(f"Failed to resolve backport milestone for {version}: {e}")
        return None


def find_or_create_milestone(repo, title: str):
    for milestone in repo.get_milestones(state='all'):
        if milestone.title == title:
            return milestone
    try:
        return repo.create_milestone(title=title)
    except GithubException as e:
        logging.warning(f"Failed to create milestone '{title}': {e}")
        return None


def set_pr_milestone(pr, milestone_title: Optional[str]) -> bool:
    if not milestone_title:
        return False
    if pr.milestone and pr.milestone.title == milestone_title:
        return True
    milestone = find_or_create_milestone(pr.base.repo, milestone_title)
    if not milestone:
        return False
    try:
        # Use as_issue() since milestone is an Issue property, not a PullRequest property
        issue = pr.as_issue()
        issue.edit(milestone=milestone)
        logging.info(f"Set milestone '{milestone_title}' on PR #{pr.number}")
        return True
    except GithubException as e:
        logging.warning(f"Failed to set milestone '{milestone_title}' on PR #{pr.number}: {e}")
        return False


# ============================================================================
# Jira API functions
# ============================================================================

def jira_api_request(method: str, endpoint: str, data: dict = None,
                     api_base: str = "api/3", field_errors: Optional[dict] = None) -> Optional[dict]:
    """
    Make a request to Jira API.

    api_base selects the API family: 'api/3' for the platform REST API (the default)
    or 'agile/1.0' for the Jira Software (Agile) API, which owns boards and sprints.

    field_errors, when given, receives the per-field errors ({field id: message}) of
    a failed request, as Jira reports them for a rejected create or edit; it stays
    empty when the failure names no field (network error, a body without an 'errors' map).
    """
    if not JIRA_USER or not JIRA_API_TOKEN:
        logging.warning("Jira credentials not configured")
        return None

    url = f"{JIRA_API_URL}/rest/{api_base}/{endpoint}"
    auth_string = base64.b64encode(f"{JIRA_USER}:{JIRA_API_TOKEN}".encode()).decode()
    headers = {
        "Authorization": f"Basic {auth_string}",
        "Content-Type": "application/json",
        "Accept": "application/json"
    }
    
    try:
        if method == "GET":
            response = requests.get(url, headers=headers)
        elif method == "POST":
            response = requests.post(url, headers=headers, json=data)
        elif method == "PUT":
            response = requests.put(url, headers=headers, json=data)
        else:
            logging.error(f"Unsupported HTTP method: {method}")
            return None
        
        response.raise_for_status()
        return response.json() if response.text else {}
    except requests.exceptions.RequestException as e:
        logging.error(f"Jira API request failed: {e}")
        # Parsed (and logged) for every failure, so a failed retry still shows which field Jira rejected
        errors = _jira_field_errors(getattr(e, "response", None))
        if field_errors is not None:
            field_errors.update(errors)
        return None


def _jira_field_errors(response) -> dict:
    """Return the 'errors' map ({field id: message}) of a Jira error response, or {}."""
    if response is None:
        return {}
    try:
        body = response.json()
    except ValueError:
        return {}
    errors = body.get("errors") if isinstance(body, dict) else None
    if not isinstance(errors, dict):
        return {}
    if errors:
        logging.error(f"Jira field errors: {errors}")
    return errors


def get_jira_issue(issue_key: str) -> Optional[dict]:
    """Get a Jira issue by key."""
    return jira_api_request("GET", f"issue/{issue_key}")


def create_jira_issue_link(from_key: str, to_key: str, link_type: str = BACKPORT_LINK_TYPE) -> bool:
    """Create a Jira issue link between two issues (e.g. 'Relates to')."""
    link_data = {
        "type": {"name": link_type},
        "inwardIssue": {"key": from_key},
        "outwardIssue": {"key": to_key}
    }
    result = jira_api_request("POST", "issueLink", link_data)
    if result is not None:
        logging.info(f"Linked Jira issue {from_key} to {to_key} ({link_type})")
        return True

    logging.error(f"Failed to link Jira issue {from_key} to {to_key}")
    return False


def find_jira_user_by_email(email: str) -> Optional[str]:
    """
    Find a Jira user's accountId by their email address.
    Returns the accountId if found, None otherwise.
    """
    if not email or not JIRA_USER or not JIRA_API_TOKEN:
        return None
    
    try:
        # URL encode the email for the query parameter
        encoded_email = requests.utils.quote(email)
        result = jira_api_request("GET", f"user/search?query={encoded_email}")
        
        if result and len(result) > 0:
            # Return the first matching user's accountId
            account_id = result[0].get("accountId")
            if account_id:
                logging.info(f"Found Jira user for email {email}: {account_id}")
                return account_id
        
        logging.warning(f"No Jira user found for email: {email}")
    except Exception as e:
        logging.warning(f"Error searching for Jira user by email {email}: {e}")
    
    return None


def get_jira_user_from_github_user(github_user) -> Optional[str]:
    """
    Get Jira accountId from a GitHub user object.
    Tries to find the Jira user by:
    1. GitHub user's public email (if available)
    2. Constructed email using GitHub username @scylladb.com (as fallback)
    
    Args:
        github_user: PyGithub NamedUser object
        
    Returns:
        Jira accountId if found, None otherwise
    """
    if not github_user:
        return None
    
    try:
        # Try to get the user's email from GitHub
        email = github_user.email
        if email:
            account_id = find_jira_user_by_email(email)
            if account_id:
                return account_id
        
        # Fallback: try to find Jira user by constructed email using GitHub username
        # Many organizations use username@company.com pattern
        constructed_email = f"{github_user.login}@scylladb.com"
        logging.info(f"No public email for GitHub user {github_user.login}, trying constructed email: {constructed_email}")
        account_id = find_jira_user_by_email(constructed_email)
        if account_id:
            return account_id
        
        # Fallback: try firstname.lastname@scylladb.com from the user's display name
        if github_user.name:
            name_parts = github_user.name.lower().split()
            if len(name_parts) >= 2:
                name_email = f"{'.'.join(name_parts)}@scylladb.com"
                logging.info(f"Trying name-based email for GitHub user {github_user.login}: {name_email}")
                account_id = find_jira_user_by_email(name_email)
                if account_id:
                    return account_id
        
        logging.warning(f"Could not find Jira user for GitHub user {github_user.login} by email")
    except Exception as e:
        logging.warning(f"Error getting Jira user from GitHub user: {e}")
    
    return None


def assign_jira_issue(issue_key: str, account_id: str) -> bool:
    """
    Assign a Jira issue to a user by their accountId.
    
    Args:
        issue_key: The Jira issue key (e.g., 'PROJ-123')
        account_id: The Jira user's accountId
        
    Returns:
        True if assignment was successful, False otherwise
    """
    if not issue_key or not account_id:
        return False
    
    try:
        assign_data = {"accountId": account_id}
        result = jira_api_request("PUT", f"issue/{issue_key}/assignee", assign_data)
        if result is not None:  # PUT returns empty response on success
            logging.info(f"Assigned Jira issue {issue_key} to user {account_id}")
            return True
    except Exception as e:
        logging.warning(f"Error assigning Jira issue {issue_key}: {e}")
    
    return False


def extract_jira_key_from_pr_body(pr_body: str) -> Optional[str]:
    """Extract first Jira issue key from PR body 'Fixes:' line."""
    if not pr_body:
        return None
    
    # Match patterns like:
    #   "Fixes: PROJ-123"
    #   "Fixes:PROJ-123"
    #   "Fixes: https://scylladb.atlassian.net/browse/PROJ-123"
    #   "Fixes: [PROJ-123](https://scylladb.atlassian.net/browse/PROJ-123)"
    match = re.search(r'(?<![A-Za-z0-9-])[Ff]ixes:\s*(?:\[([A-Z]+-\d+)\]\([^)]*\)|(?:https?://[^\s/]+/browse/)?([A-Z]+-\d+))', pr_body)
    if match:
        return match.group(1) or match.group(2)
    return None


def extract_all_jira_keys_from_pr_body(pr_body: str) -> List[str]:
    """Extract ALL Jira issue keys from PR body 'Fixes:' lines."""
    if not pr_body:
        return []
    
    # Find all patterns like:
    #   "Fixes: PROJ-123"
    #   "Fixes:PROJ-123"
    #   "Fixes: https://scylladb.atlassian.net/browse/PROJ-123"
    #   "Fixes: [PROJ-123](https://scylladb.atlassian.net/browse/PROJ-123)"
    matches = re.findall(r'(?<![A-Za-z0-9-])[Ff]ixes(?::\s*|\s+)(?:\[([A-Z]+-\d+)\]\([^)]*\)|(?:https?://[^\s/]+/browse/)?([A-Z]+-\d+))', pr_body)
    # findall with groups returns list of tuples; pick the non-empty group from each
    return [m[0] or m[1] for m in matches]


def has_fixes_reference(pr_body: str) -> bool:
    """
    Check if PR body contains a valid Fixes reference.
    Supports Jira keys and GitHub issues/PRs.
    """
    if not pr_body:
        return False

    jira_match = re.search(r'(?<![A-Za-z0-9-])[Ff]ixes(?::\s*|\s+)(?:\[([A-Z]+-\d+)\]\([^)]*\)|(?:https?://[^\s/]+/browse/)?([A-Z]+-\d+))', pr_body)
    github_match = re.search(
        r'(?<![A-Za-z0-9-])[Ff]ixes(?::\s*|\s+)(?:https?://github\.com/[^\s/]+/[^\s/]+/(?:issues|pull)/\d+|[^#\s]+/[^#\s]+#\d+|#\d+)\b',
        pr_body
    )
    return bool(jira_match or github_match)


def extract_project_from_jira_key(jira_key: str) -> str:
    """Extract project key from Jira issue key (e.g., 'SCYLLADB-123' -> 'SCYLLADB')."""
    return jira_key.split('-')[0]


def _summary_matches_version(summary: str, version: str) -> bool:
    """Check if a backport issue summary matches a complete version number
    (avoids matching 2025.4 when looking for 2025.40)."""
    return (f"Backport {version}]" in summary or f"Backport {version} " in summary
            or summary.endswith(f"Backport {version}"))


def find_existing_linked_issue(parent_key: str, version: str) -> Optional[str]:
    """
    Search for an existing backport issue for a specific version.
    Returns the issue key if found, None otherwise.

    Checks two places:
      1. Legacy Jira sub-tasks under the (grand)parent -- for backward compatibility
         with backport issues created before the switch to issue links. Uses the
         parent's subtasks field (no JQL index delay).
      2. Issues linked to parent_key via a Jira issue link (current method), found
         via JQL. JQL has eventual consistency and may miss recently created issues.
    """
    if not JIRA_USER or not JIRA_API_TOKEN:
        return None

    try:
        parent_issue = get_jira_issue(parent_key)
        if parent_issue is None:
            logging.info(f"No existing backport issue found for {parent_key} version {version}")
            return None

        # Legacy sub-tasks live under the grandparent if parent_key is itself a sub-task
        # (Jira only allows 2 levels of sub-task hierarchy).
        grandparent_key = get_parent_key_if_subtask(parent_issue)
        legacy_parent_issue = get_jira_issue(grandparent_key) if grandparent_key else parent_issue

        if legacy_parent_issue:
            for subtask in legacy_parent_issue.get("fields", {}).get("subtasks", []):
                summary = subtask.get("fields", {}).get("summary", "")
                if _summary_matches_version(summary, version):
                    existing_key = subtask["key"]
                    logging.info(f"Found existing legacy Jira sub-task for {parent_key} version {version}: {existing_key}")
                    return existing_key

        # Current method: issues linked to parent_key
        # 'fields' must be requested explicitly: the search/jql endpoint returns only
        # 'id' and 'key' by default, which would make the summary lookup below fail.
        jql = f'issue in linkedIssues("{parent_key}") AND summary ~ "Backport {version}"'
        result = jira_api_request("POST", "search/jql",
                                  data={"jql": jql, "maxResults": 10, "fields": ["summary"]})

        if result and result.get("issues"):
            for issue in result["issues"]:
                summary = issue.get("fields", {}).get("summary", "")
                if _summary_matches_version(summary, version):
                    existing_key = issue["key"]
                    logging.info(f"Found existing linked Jira issue for {parent_key} version {version}: {existing_key} (via JQL)")
                    return existing_key

        logging.info(f"No existing backport issue found for {parent_key} version {version}")
    except Exception as e:
        logging.warning(f"Error searching for existing backport issue: {e}")

    return None


def is_subtask_issue(issue: dict) -> bool:
    """
    Check if a Jira issue is a sub-task.
    
    Args:
        issue: The Jira issue dict from get_jira_issue()
        
    Returns True if the issue is a sub-task, False otherwise.
    """
    try:
        issue_type = issue.get("fields", {}).get("issuetype", {})
        return issue_type.get("subtask", False)
    except Exception:
        return False


def get_parent_key_if_subtask(issue: dict) -> Optional[str]:
    """
    Get the parent issue key if the given issue is a sub-task.
    
    Args:
        issue: The Jira issue dict from get_jira_issue()
        
    Returns the parent issue key if this is a sub-task, None otherwise.
    """
    try:
        if is_subtask_issue(issue):
            parent = issue.get("fields", {}).get("parent", {})
            return parent.get("key")
    except Exception:
        pass
    return None


def get_issue_team_id(issue: dict) -> Optional[str]:
    """
    Read the Team field of a Jira issue.

    The 'atlassian-team' field reads back as an object ({'id': ..., 'name': ...})
    but is written as the bare team id.
    """
    try:
        team = issue.get("fields", {}).get(JIRA_TEAM_FIELD)
    except Exception:
        return None
    if isinstance(team, dict):
        return team.get("id")
    # Older/simpler configurations store the id directly
    return team if isinstance(team, str) else None


def has_ci_stability_symptom(issue: dict) -> Optional[bool]:
    """
    Read the Problem Symptom field of a Jira issue.

    Returns True if "ci stability" is one of its options, False if it is set to
    other options only, and None if it is not set at all.
    """
    try:
        options = issue.get("fields", {}).get(JIRA_PROBLEM_SYMPTOM_FIELD)
    except Exception:
        return None
    if not isinstance(options, list) or not options:
        return None
    return any(isinstance(o, dict) and str(o.get("id")) == CI_STABILITY_OPTION_ID for o in options)


def get_inherited_backport_fields(parent_key: str) -> dict:
    """
    Return the fields a backport issue copies from the issue it backports
    (falling back to that issue's parent when it is a legacy sub-task that
    carries none of its own): the Team, and the "ci stability" Problem Symptom.
    """
    fields = {}
    issue = get_jira_issue(parent_key)
    if not issue:
        return fields

    team_id = get_issue_team_id(issue)
    ci_stability = has_ci_stability_symptom(issue)

    grandparent_key = get_parent_key_if_subtask(issue)
    if grandparent_key and (not team_id or ci_stability is None):
        grandparent = get_jira_issue(grandparent_key)
        if grandparent:
            team_id = team_id or get_issue_team_id(grandparent)
            if ci_stability is None:
                ci_stability = has_ci_stability_symptom(grandparent)

    if team_id:
        fields[JIRA_TEAM_FIELD] = team_id
    if ci_stability:
        fields[JIRA_PROBLEM_SYMPTOM_FIELD] = [{"id": CI_STABILITY_OPTION_ID}]

    return fields


def create_jira_linked_issue(parent_key: str, version: str, original_title: str, assignee_account_id: str = None) -> Optional[str]:
    """
    Create a Jira issue for a backport, linked to the original via a
    "Relates" issue link (rather than Jira's native sub-task hierarchy).

    Unlike sub-tasks, linked issues aren't limited to 2 levels of hierarchy,
    so the new issue links directly to parent_key even if parent_key is itself
    a (legacy) sub-task.

    Args:
        parent_key: The original Jira issue key to link to (e.g., 'PROJ-123')
        version: The backport version (e.g., '2025.4')
        original_title: The original issue/PR title
        assignee_account_id: Optional Jira accountId to assign the new issue to

    Returns the new (or existing) issue key or None on failure.
    """
    # First check if a backport issue already exists (legacy sub-task or linked issue)
    existing_key = find_existing_linked_issue(parent_key, version)
    if existing_key:
        # If it exists but we have an assignee, try to assign it
        if assignee_account_id:
            assign_jira_issue(existing_key, assignee_account_id)
        return existing_key

    project_key = extract_project_from_jira_key(parent_key)

    issue_title = f"[Backport {version}] - {original_title}"

    description = {
        "type": "doc",
        "version": 1,
        "content": [
            {
                "type": "paragraph",
                "content": [
                    {
                        "type": "text",
                        "text": "Backporting of "
                    },
                    {
                        "type": "text",
                        "text": parent_key,
                        "marks": [
                            {
                                "type": "link",
                                "attrs": {
                                    "href": f"{JIRA_BASE_URL}/browse/{parent_key}"
                                }
                            }
                        ]
                    },
                    {
                        "type": "text",
                        "text": f" to version {version}"
                    }
                ]
            }
        ]
    }

    issue_data = {
        "fields": {
            "project": {"key": project_key},
            "summary": issue_title,
            "description": description,
            "issuetype": {"name": BACKPORT_ISSUE_TYPE}
        }
    }

    # Add assignee if provided
    if assignee_account_id:
        issue_data["fields"]["assignee"] = {"accountId": assignee_account_id}

    # Inherit the Team and the "ci stability" Problem Symptom from the issue being
    # backported. Backport issues used to be Jira sub-tasks, which inherited Team
    # implicitly; as standalone linked issues they no longer do, and drop out of
    # team-based and CI stability filters unless we copy these over.
    inherited = get_inherited_backport_fields(parent_key)
    issue_data["fields"].update(inherited)
    if inherited:
        described = []
        if JIRA_TEAM_FIELD in inherited:
            described.append(f"team {inherited[JIRA_TEAM_FIELD]}")
        if JIRA_PROBLEM_SYMPTOM_FIELD in inherited:
            described.append("ci stability Problem Symptom")
        logging.info(f"Backport issue for {parent_key} will inherit {' and '.join(described)}")
    else:
        logging.info(f"Nothing to inherit from {parent_key} (no Team or ci stability Problem Symptom, "
                     f"or the issue could not be read), backport issue will be created without them")

    field_errors = {}
    result = jira_api_request("POST", "issue", issue_data, field_errors=field_errors)
    # An inherited field may not be on this project's create screen; a backport issue
    # without it still beats no backport issue at all. Retry once without the inherited
    # fields Jira rejected, but only when they are all it rejected (Jira validates every
    # field at once, so a retry with any other rejected field would fail the same way).
    # Any other failure is not retried: creating an issue is not idempotent, and a retry
    # after e.g. a 5xx could create a duplicate.
    rejected = [f for f in inherited if f in field_errors]
    if (not result or "key" not in result) and rejected and len(rejected) == len(field_errors):
        logging.warning(f"Jira rejected {rejected} on the backport issue for {parent_key}, retrying without them")
        for field in rejected:
            del issue_data["fields"][field]
        result = jira_api_request("POST", "issue", issue_data)
    if not result or "key" not in result:
        logging.error(f"Failed to create Jira backport issue for {parent_key} version {version}")
        return None

    new_key = result["key"]
    logging.info(f"Created Jira backport issue: {new_key}")

    if not create_jira_issue_link(new_key, parent_key):
        logging.warning(f"Created {new_key} but failed to link it to {parent_key}")

    # Put the new issue in the parent's sprint now, not when its PR opens later:
    # an issue pulled into a sprint mid-way shows up there as unplanned work.
    schedule_backport_issue(new_key, parent_key)

    return new_key


def get_issue_sprint_id(issue: dict) -> Optional[int]:
    """
    Read the active sprint id from a Jira issue's Sprint field, if any.

    The field returns every sprint the issue has ever passed through; only the
    one currently marked 'active' reflects where the issue is right now.
    """
    try:
        sprints = issue.get("fields", {}).get(JIRA_SPRINT_FIELD)
    except Exception:
        return None
    if not sprints:
        return None
    for sprint in sprints:
        if isinstance(sprint, dict) and sprint.get("state") == "active":
            return sprint.get("id")
    return None


# Distinct from a real "the parent has no active sprint" result, so a transient
# API failure while reading the parent isn't mistaken for that and doesn't cause
# Distinct from a real "no active sprint" result, so a failure to look one up
# (a transient API error, or the request itself failing) isn't mistaken for
# that and doesn't cause schedule_backport_issue() to unschedule (move to
# backlog) a backport that's actually fine -- we just couldn't confirm it.
SPRINT_LOOKUP_FAILED = object()


def resolve_parent_sprint_id(parent_key: str):
    """
    Find the sprint a backport issue should inherit: the sprint parent_key is
    currently in. This keeps the backport on the same team's board instead of
    whichever other team's board happens to be first when searching by project
    key alone (see RELENG-827).

    Returns a sprint id, None if the parent has no active sprint, or
    SPRINT_LOOKUP_FAILED if the parent issue itself couldn't be read.
    """
    parent_issue = get_jira_issue(parent_key)
    if parent_issue is None:
        return SPRINT_LOOKUP_FAILED
    return get_issue_sprint_id(parent_issue)


def find_active_sprint_id(project_key: str):
    """
    Find the id of the sprint currently running for a project, by asking the Agile
    API for the project's boards and taking the first one with an active sprint.

    Returns None when the project has no scrum board or is between sprints -- both
    are normal, and simply mean the issue stays in the backlog. Returns
    SPRINT_LOOKUP_FAILED when the search couldn't be completed reliably: either
    the board lookup itself failed (a failed request returns None from
    jira_api_request, distinct from the {} a successful-but-empty response
    gives), or a per-board sprint request failed and no active sprint was found
    on any other board -- a per-board failure is usually just a Kanban board
    (which has no sprints and answers this with an error) and is otherwise
    harmless to skip, but if it's the reason we come up empty-handed we can't
    tell that apart from a real failure hiding the active sprint.
    """
    if project_key in _active_sprint_cache:
        return _active_sprint_cache[project_key]

    sprint_id = None
    lookup_failed = False
    any_board_sprint_failed = False
    try:
        boards = jira_api_request("GET", f"board?projectKeyOrId={project_key}", api_base="agile/1.0")
        if boards is None:
            lookup_failed = True
        else:
            for board in boards.get("values", []):
                board_id = board.get("id")
                if board_id is None:
                    continue
                sprints = jira_api_request("GET", f"board/{board_id}/sprint?state=active",
                                           api_base="agile/1.0")
                if sprints is None:
                    any_board_sprint_failed = True
                    continue
                for sprint in sprints.get("values", []):
                    sprint_id = sprint.get("id")
                    if sprint_id is not None:
                        logging.info(f"Active sprint for {project_key}: {sprint.get('name')} (id {sprint_id})")
                        break
                if sprint_id is not None:
                    break
            else:
                logging.info(f"No active sprint found for project {project_key}")
    except Exception as e:
        logging.warning(f"Error looking up the active sprint for {project_key}: {e}")
        lookup_failed = True

    if sprint_id is None and any_board_sprint_failed:
        lookup_failed = True

    if lookup_failed:
        # Don't cache a failure -- a later run should retry instead of being
        # stuck treating this project as having no active sprint forever.
        return SPRINT_LOOKUP_FAILED

    _active_sprint_cache[project_key] = sprint_id
    return sprint_id


def move_issue_to_backlog(issue_key: str) -> bool:
    """
    Move an issue out of whatever sprint it's currently in and into the backlog.

    Omitting the Sprint field from an issue-update PUT leaves an existing sprint
    untouched rather than clearing it, so removing an issue from a sprint needs
    this dedicated Agile endpoint instead.
    """
    result = jira_api_request("POST", "backlog/issue", {"issues": [issue_key]}, api_base="agile/1.0")
    return result is not None


def schedule_backport_issue(issue_key: str, parent_key: str = None) -> bool:
    """
    Put a backport issue into the current sprint with a zero estimate as soon as it is
    created, so it is planned work in that sprint rather than added to it later.

    Inherits the sprint the parent issue is currently in, which is guaranteed to be
    the right team's sprint. If the parent isn't in an active sprint, the backport
    is moved to the backlog too, rather than guessing an active sprint by searching
    the project's boards -- that search can land on an unrelated team's board (see
    RELENG-827) and schedules work the parent issue itself isn't scheduled for.

    The board search remains as a fallback only when no parent is known at all.

    Best-effort: a failure here must never break the backport itself.
    """
    sprint_id = resolve_parent_sprint_id(parent_key) if parent_key else \
        find_active_sprint_id(extract_project_from_jira_key(issue_key))

    if sprint_id is SPRINT_LOOKUP_FAILED:
        # We couldn't confirm the sprint one way or the other -- leave the
        # backport as-is rather than acting on what may be a transient API
        # failure (e.g. moving it to the backlog when it may not belong there).
        logging.warning(f"Could not determine the sprint to schedule {issue_key} into; leaving it as-is")
        return False

    fields = {JIRA_STORY_POINTS_FIELD: BACKPORT_STORY_POINTS}
    if sprint_id is not None:
        fields[JIRA_SPRINT_FIELD] = sprint_id
    else:
        # A prior run may have already put this issue in a sprint (e.g. while the
        # parent still had one) -- make sure it doesn't linger there. If we can't
        # confirm that, don't report success: the issue may still be misscheduled.
        if not move_issue_to_backlog(issue_key):
            logging.warning(f"Could not move {issue_key} to the backlog")
            return False

    result = jira_api_request("PUT", f"issue/{issue_key}", {"fields": fields})
    if result is None and sprint_id is not None:
        # Some board configurations reject a bare sprint id and want a list
        fields[JIRA_SPRINT_FIELD] = [sprint_id]
        result = jira_api_request("PUT", f"issue/{issue_key}", {"fields": fields})

    if result is None:
        logging.warning(f"Could not set sprint/story points on {issue_key}")
        return False

    logging.info(f"Set {issue_key} to sprint {sprint_id} with {BACKPORT_STORY_POINTS} story points")
    return True


def add_jira_comment(issue_key: str, comment: str) -> bool:
    """Add a comment to a Jira issue with Atlassian Document Format."""
    comment_data = {
        "body": {
            "type": "doc",
            "version": 1,
            "content": [
                {
                    "type": "paragraph",
                    "content": [
                        {
                            "type": "text",
                            "text": comment.split("[")[0].strip() if "[" in comment else comment
                        }
                    ]
                }
            ]
        }
    }
    
    # If there's a link in the comment, add it properly
    if "[" in comment and "|" in comment:
        # Parse Jira markup link: [text|url]
        link_match = re.search(r'\[([^\|]+)\|([^\]]+)\]', comment)
        if link_match:
            link_text = link_match.group(1)
            link_url = link_match.group(2)
            comment_data = {
                "body": {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "paragraph",
                            "content": [
                                {
                                    "type": "text",
                                    "text": comment.split("[")[0].strip() + " "
                                },
                                {
                                    "type": "text",
                                    "text": link_text,
                                    "marks": [
                                        {
                                            "type": "link",
                                            "attrs": {"href": link_url}
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
                }
            }
    
    result = jira_api_request("POST", f"issue/{issue_key}/comment", comment_data)
    return result is not None


def report_jira_failure(main_jira_key: str, version: str):
    """Report Jira backport issue creation failure by adding a comment to the main issue."""
    comment = f"Failed to create backport issue for version {version}. [View workflow run|{GITHUB_RUN_URL}]"
    if add_jira_comment(main_jira_key, comment):
        logging.info(f"Added failure comment to {main_jira_key}")
    else:
        logging.error(f"Failed to add comment to {main_jira_key}")


# ============================================================================
# PR body parsing for chain backports
# ============================================================================

def extract_main_pr_link_from_body(pr_body: str) -> Optional[str]:
    """Extract the main PR link from backport PR body.
    
    Supports both formats:
    - New format: "This PR is a backport of PR scylladb/repo#1234" or "backport of PR #1234"
    - Old format: "Parent PR: #1234"
    """
    if not pr_body:
        return None
    
    # Try new format first: "backport of PR ..."
    match = re.search(r'backport of PR\s+(\S+)', pr_body, re.IGNORECASE)
    if match:
        return match.group(1)
    
    # Try old format: "Parent PR: #1234"
    parent_match = re.search(r'Parent PR:\s*(#\d+)', pr_body, re.IGNORECASE)
    if parent_match:
        return parent_match.group(1)
    
    return None


def get_original_pr_from_backport(repo, backport_pr) -> Optional[object]:
    """
    Get the original PR object from a backport PR.
    Extracts the PR number from the backport PR body and fetches the PR.
    
    Supports formats:
    - "This PR is a backport of PR scylladb/scylla-pkg#1234"
    - "This PR is a backport of PR #1234"
    - "Parent PR: #1234"
    
    Returns the PR object or None if not found.
    """
    pr_body = backport_pr.body
    if not pr_body:
        return None
    
    # Try new format first: "backport of PR scylladb/repo#1234" or "backport of PR #1234"
    main_pr_link = extract_main_pr_link_from_body(pr_body)
    
    # Try old format: "Parent PR: #1234"
    if not main_pr_link:
        parent_match = re.search(r'Parent PR:\s*#(\d+)', pr_body, re.IGNORECASE)
        if parent_match:
            main_pr_link = f"#{parent_match.group(1)}"
    
    if not main_pr_link:
        return None
    
    # Extract PR number from link
    pr_number_match = re.search(r'#(\d+)', main_pr_link)
    if not pr_number_match:
        return None
    
    try:
        return repo.get_pull(int(pr_number_match.group(1)))
    except Exception as e:
        logging.warning(f"Could not fetch original PR from link '{main_pr_link}': {e}")
        return None


def extract_main_jira_from_body(pr_body: str) -> Optional[str]:
    """Extract the main Jira issue from backport PR body."""
    if not pr_body:
        return None
    
    match = re.search(r'main Jira issue is\s+([A-Z]+-\d+)', pr_body, re.IGNORECASE)
    if match:
        return match.group(1)
    return None


def is_backport_pr(pr_title: str, pr_body: str) -> bool:
    """Check if this PR is a backport PR created by automation."""
    # Check title format: [Backport X.Y], [Backport manager-X.Y], or [Backport perf-v<N>] ...
    if pr_title and BACKPORT_TITLE_RE.match(pr_title):
        return True
    
    # Check body for new format
    if pr_body and 'backport of PR' in pr_body.lower():
        return True
    
    # Check body for old format (Parent PR: #1234)
    if pr_body and 'parent pr:' in pr_body.lower():
        return True
    
    return False


def get_root_original_pr(repo, pr, max_depth: int = 10) -> Optional[object]:
    """
    Trace back through the backport chain to find the root original PR.
    This follows the chain of "backport of PR #X" links until we find a PR
    that is not itself a backport.
    
    Args:
        repo: PyGithub Repository object
        pr: Starting PR (can be a backport or original)
        max_depth: Maximum number of hops to prevent infinite loops
        
    Returns:
        The root original PR object, or the input PR if it's not a backport
    """
    current_pr = pr
    depth = 0
    
    while depth < max_depth:
        # If current PR is not a backport, we found the root
        if not is_backport_pr(current_pr.title, current_pr.body):
            logging.info(f"Found root original PR #{current_pr.number} (author: {current_pr.user.login})")
            return current_pr
        
        # Try to get the parent PR
        parent_pr = get_original_pr_from_backport(repo, current_pr)
        if not parent_pr:
            # Can't trace further, return current
            logging.warning(f"Could not trace parent of backport PR #{current_pr.number}, returning current")
            return current_pr
        
        logging.info(f"Tracing backport chain: PR #{current_pr.number} -> PR #{parent_pr.number}")
        current_pr = parent_pr
        depth += 1
    
    logging.warning(f"Max depth ({max_depth}) reached while tracing backport chain, returning last PR #{current_pr.number}")
    return current_pr


def extract_original_title(pr_title: str) -> str:
    """
    Extract the original PR title by stripping any [Backport X.Y], [Backport manager-X.Y],
    or [Backport perf-v<N>] prefixes.
    This prevents title stacking like '[Backport 2025.3] [Backport 2025.4] Original title'.

    Examples:
        '[Backport 2025.4] Fix bug' -> 'Fix bug'
        '[Backport manager-3.4] Fix bug' -> 'Fix bug'
        '[Backport perf-v15] Fix bug' -> 'Fix bug'
        '[Backport 2025.3] [Backport 2025.4] Fix bug' -> 'Fix bug'
        'Fix bug' -> 'Fix bug'
    """
    if not pr_title:
        return pr_title

    # Keep stripping [Backport <version>] prefixes until none remain
    result = pr_title
    while True:
        match = re.match(rf'\[Backport {VERSION_TOKEN_RE}\]\s*', result)
        if match:
            result = result[match.end():]
        else:
            break
    
    return result.strip() if result else pr_title


# ============================================================================
# PR body generation
# ============================================================================

def strip_cherry_pick_info(body: str) -> str:
    """
    Strip existing cherry-pick markers and Parent PR references from a PR body.
    This prevents stacking of cherry-pick info when doing chain backports.
    
    Removes lines like:
    - (cherry picked from commit <sha>)
    Parent PR: #1234
    """
    if not body:
        return body
    
    # Remove cherry-pick lines and Parent PR lines
    lines = body.split('\n')
    cleaned_lines = []
    for line in lines:
        stripped = line.strip()
        # Skip cherry-pick marker lines
        if re.match(r'^-?\s*\(?cherry picked from commit [0-9a-f]+\)?$', stripped):
            continue
        # Skip Parent PR reference lines
        if re.match(r'^Parent PR:\s*#\d+$', stripped):
            continue
        cleaned_lines.append(line)
    
    # Remove trailing blank lines that were left after stripping
    while cleaned_lines and cleaned_lines[-1].strip() == '':
        cleaned_lines.pop()
    
    return '\n'.join(cleaned_lines)


def replace_fixes_in_body(original_body: str, jira_mapping: Dict[str, str]) -> str:
    """
    Replace Fixes references in PR body with new Jira keys based on mapping.
    If no Fixes reference exists, returns the original body unchanged.
    
    Args:
        original_body: The original PR body
        jira_mapping: Dict mapping original Jira keys to their sub-task keys
                     e.g., {'SCYLLADB-123': 'SCYLLADB-9012', 'SCYLLADB-456': 'SCYLLADB-9013'}
    """
    if not original_body or not jira_mapping:
        return original_body
    
    # Match Jira Fixes patterns:
    #   "Fixes: PROJ-123"
    #   "Fixes PROJ-123"
    #   "Fixes: https://...browse/PROJ-123"
    #   "Fixes: [PROJ-123](https://...browse/PROJ-123)"
    jira_pattern = r'(?<![A-Za-z0-9-])([Ff]ixes(?::\s*|\s+))(?:\[([A-Z]+-\d+)\]\([^)]*\)|(?:https?://[^\s/]+/browse/)?([A-Z]+-\d+))'
    
    def replace_match(match):
        prefix = match.group(1)  # "Fixes: "
        original_key = match.group(2) or match.group(3)  # "PROJ-123"
        # Use the mapped sub-task key if available, otherwise keep original
        new_key = jira_mapping.get(original_key, original_key)
        return f"{prefix}{new_key}"
    
    # Replace all Jira keys with their corresponding sub-tasks
    new_body = re.sub(jira_pattern, replace_match, original_body)
    return new_body


def generate_backport_pr_body(
    original_pr_body: str,
    main_pr_link: str,
    jira_mapping: Dict[str, str],
    commits: List[str]
) -> str:
    """
    Generate the PR body for a backport PR.
    Uses the original PR body and replaces Fixes references with the sub-tasks.
    
    Args:
        original_pr_body: Original PR body text
        main_pr_link: Link to the parent PR (e.g., "scylladb/scylladb#5678")
        jira_mapping: Dict mapping original Jira keys to their sub-task keys
        commits: List of commit SHAs that were cherry-picked
    """
    body = ""
    
    # Add original PR body with modified Fixes references
    if original_pr_body:
        # Strip any existing cherry-pick markers and Parent PR lines to prevent
        # stacking in chain backports (e.g., master -> 2026.1 -> 2025.4)
        clean_body = strip_cherry_pick_info(original_pr_body)
        modified_body = replace_fixes_in_body(clean_body, jira_mapping)
        body += modified_body
        # Ensure there's spacing before cherry-pick info
        if not body.endswith('\n\n'):
            body += '\n\n' if body.endswith('\n') else '\n\n'
    
    # Add cherry-pick info
    for commit in commits:
        body += f"- (cherry picked from commit {commit})\n"
    
    # Add parent PR reference at the end
    # Extract just the PR number from the link (e.g., "scylladb/scylladb#5678" -> "5678")
    pr_number_match = re.search(r'#(\d+)', main_pr_link)
    if pr_number_match:
        body += f"\nParent PR: #{pr_number_match.group(1)}"
    
    return body


def create_pull_request(repo, new_branch_name, base_branch_name, pr, backport_pr_title, commits, 
                        is_draft=False, pr_body=None, jira_failed=False, remaining_backport_labels=None,
                        original_pr=None, warn_missing_fixes=False, backport_version: Optional[str] = None,
                        draft_reason: Optional[str] = None):
    """
    Create a backport pull request.
    
    Args:
        draft_reason: Open the PR as a draft for a reason other than conflicts, and
                      explain it in a comment (no 'conflicts' label).
        original_pr: The original PR from master (for assignment). If None, uses pr.
                     This ensures backport PRs are always assigned to the original author,
                     not to scylladbbot or intermediate backport PR authors.
    """
    if pr_body is None:
        # Fallback to original body format if no custom body provided
        pr_body = f'{pr.body}\n\n'
        for commit in commits:
            pr_body += f'- (cherry picked from commit {commit})\n\n'
        pr_body += f'Parent PR: #{pr.number}'
    
    # Determine who to assign the PR to - use the assignee of the source PR
    # (not the author, which may be scylladbbot for chain backports)
    assign_to_pr = original_pr if original_pr else pr
    assignee = None
    if assign_to_pr.assignees:
        assignee = assign_to_pr.assignees[0]
    else:
        assignee = assign_to_pr.user
    
    head = f'{backport_head_owner(repo)}:{new_branch_name}'
    try:
        backport_pr = create_backport_pull(
            repo, new_branch_name,
            title=backport_pr_title,
            body=pr_body,
            base=base_branch_name,
            draft=is_draft or bool(draft_reason)
        )
        logging.info(f"Pull request created: {backport_pr.html_url}")
    except GithubException as e:
        if 'A pull request already exists' in str(e):
            logging.warning(f'A pull request already exists for {head}')
            # Try to find and return the existing PR
            try:
                pulls = find_backport_pulls(repo, new_branch_name, base_branch_name)
                for existing_pr in pulls:
                    logging.info(f"Found existing PR: {existing_pr.html_url}")
                    # Update the body with the latest info
                    existing_pr.edit(body=pr_body)
                    backport_pr = existing_pr
                    break
                else:
                    logging.warning(f"Could not find existing PR for {head}")
                    return None
            except Exception as find_error:
                logging.warning(f"Could not find existing PR: {find_error}")
                return None
        else:
            logging.error(f'Failed to create PR: {e}')
            return None

    # All post-creation operations are done outside the create_pull try block.
    # This ensures that if any single operation fails, the others still proceed,
    # and the PR object is always returned.

    # Assign the PR to the original author with retry logic to handle
    # transient GitHub API failures (e.g., secondary rate limits).
    for attempt in range(3):
        try:
            backport_pr.add_to_assignees(assignee)
            logging.info(f"Assigned PR to: {assignee.login}")
            break
        except Exception as e:
            if attempt < 2:
                logging.warning(f"Failed to assign PR to {assignee.login} (attempt {attempt + 1}/3): {e}")
                time.sleep(2 ** attempt)  # Exponential backoff: 1s, 2s
            else:
                logging.error(f"Failed to assign PR to {assignee.login} after 3 attempts: {e}")

    if warn_missing_fixes:
        try:
            warning_comment = (f"@{assignee.login} This backport PR can't be merged without a valid Fixes reference ")
            backport_pr.create_issue_comment(warning_comment)
        except Exception as e:
            logging.warning(f"Failed to add missing-fixes warning comment: {e}")
    
    if draft_reason:
        try:
            backport_pr.create_issue_comment(f"@{assignee.login} {draft_reason}")
        except Exception as e:
            logging.warning(f"Failed to add draft reason comment: {e}")

    # Add labels to the backport PR
    labels_to_add = []
    
    # Check for priority labels (P0 or P1) in parent PR and add them to backport PR
    # Skip force_on_cloud for scylla-pkg and RELENG projects
    priority_labels = {"P0", "P1"}
    parent_pr_labels = [label.name for label in pr.labels]
    skip_force_on_cloud_repos = {"scylladb/scylla-pkg"}
    for label in priority_labels:
        if label in parent_pr_labels:
            labels_to_add.append(label)
            # Add force_on_cloud only for repos that need it (not scylla-pkg or RELENG)
            if repo.full_name not in skip_force_on_cloud_repos:
                labels_to_add.append("force_on_cloud")
                logging.info(f"Adding {label} and force_on_cloud labels from parent PR to backport PR")
            else:
                logging.info(f"Adding {label} label from parent PR to backport PR (skipping force_on_cloud for {repo.full_name})")
            break  # Only apply the highest priority label
    
    # Add conflicts label if PR is in draft mode
    if is_draft:
        labels_to_add.append("conflicts")
        try:
            pr_comment = f"@{assignee.login} - This PR has conflicts, therefore it was moved to `draft` \n"
            pr_comment += "Please resolve them and mark this PR as ready for review by removing the conflicts label"
            backport_pr.create_issue_comment(pr_comment)
        except Exception as e:
            logging.warning(f"Failed to add conflicts comment: {e}")
    
    
    # Note: promoted-to-<branch> label is NOT added here.
    # It will be added by the workflow when the commit is actually pushed/promoted to the branch.
    # This allows chain backports to trigger only after successful merge.
    
    # Add Jira failure label if sub-issue creation failed
    if jira_failed:
        labels_to_add.append(JIRA_FAILURE_LABEL)
        logging.info(f"Adding {JIRA_FAILURE_LABEL} label due to Jira sub-issue creation failure")
    
    # Add remaining backport labels for chain continuation
    if remaining_backport_labels:
        labels_to_add.extend(remaining_backport_labels)
        logging.info(f"Adding remaining backport labels for chain: {remaining_backport_labels}")
        
    # Apply all labels at once if we have any
    if labels_to_add:
        try:
            backport_pr.add_to_labels(*labels_to_add)
            logging.info(f"Added labels to backport PR: {labels_to_add}")
        except Exception as e:
            logging.error(f"Failed to add labels to backport PR: {e}")
        
    if backport_version:
        milestone_title = resolve_backport_milestone_title(backport_version)
        set_pr_milestone(backport_pr, milestone_title)
    return backport_pr


def _find_commit_on_stable_branch(repo, commit_sha: str, stable_branch: str) -> Optional[str]:
    """
    Validate that a commit exists on the stable branch, or find the equivalent commit by title.

    In repos with gating branches (e.g., scylladb/scylladb where PRs target 'next' and commits
    are cherry-picked to 'master'), the 'referenced' event on a PR may point to a commit on the
    gating branch rather than the stable branch. This function:
    1. Checks if the commit itself is reachable from the stable branch (returns it if so).
    2. If not, looks for a commit with the same title on the stable branch (cherry-pick match),
       using the original commit's date to narrow the search window.

    Returns the validated commit SHA on the stable branch, or None if not found.
    """
    try:
        commit_obj = repo.get_commit(commit_sha)
        commit_title = _commit_title(commit_obj)

        # Check if the commit is directly on the stable branch
        try:
            comparison = repo.compare(commit_sha, stable_branch)
            # If behind_by == 0, the commit is an ancestor of stable_branch
            if comparison.behind_by == 0:
                logging.info(f"Commit {commit_sha} is on stable branch {stable_branch}")
                return commit_sha
        except Exception:
            pass

        if not commit_title:
            # An empty title would match any other empty-message commit.
            logging.warning(f"Commit {commit_sha} has an empty title; not searching {stable_branch} by title")
            return None

        # Commit is not on the stable branch; search by title using a date-based window
        # around the original commit's date to handle old PRs efficiently.
        logging.info(f"Commit {commit_sha} not on {stable_branch}, searching by title: '{commit_title}'")
        commit_date = commit_obj.commit.committer.date
        # Search in a window: from 1 day before to 7 days after the original commit
        # (the cherry-pick to stable branch typically happens within a few days)
        from datetime import timedelta
        since_date = commit_date - timedelta(days=1)
        until_date = commit_date + timedelta(days=7)
        branch_commits = repo.get_commits(sha=stable_branch, since=since_date, until=until_date)
        for branch_commit in branch_commits:
            branch_title = _commit_title(branch_commit)
            if branch_title == commit_title:
                logging.info(f"Found matching commit on {stable_branch}: {branch_commit.sha} "
                             f"(original referenced: {commit_sha})")
                return branch_commit.sha
        logging.warning(f"No matching commit found on {stable_branch} for title: '{commit_title}' "
                        f"(searched {since_date.isoformat()} to {until_date.isoformat()})")
    except Exception as e:
        logging.warning(f"Error validating commit {commit_sha} on {stable_branch}: {e}")
    return None


def _commit_title(commit) -> str:
    return next(iter(commit.commit.message.splitlines()), '')


def _rebase_chain(repo, merge_commit, count):
    """The last `count` commits on the first-parent chain ending at merge_commit, oldest first."""
    chain = [merge_commit]
    while len(chain) < count and chain[-1].parents:
        chain.append(repo.get_commit(chain[-1].parents[0].sha))
    chain.reverse()
    return chain


def _titles_match(pr_titles, branch_titles) -> bool:
    """Same titles in any order (pr.get_commits() order is not guaranteed); an empty title never matches."""
    if any(not t for t in pr_titles) or any(not t for t in branch_titles):
        return False
    return sorted(pr_titles) == sorted(branch_titles)


def is_squash_merge(repo, merge_commit, pr_commits) -> bool:
    """
    True when a merged PR's merge_commit_sha is a squash commit.

    Squash and rebase merges both leave a single-parent merge_commit_sha. A rebase merge
    replays the PR commits, so the last len(pr_commits) commits on the base branch carry
    the PR commit titles (the last message may still be edited at merge time, e.g. a
    "Closes #N" line). A squash merge writes one new commit ("Title (#N)" plus a body
    listing the PR commits or the PR description by default), and the PR commits
    themselves never reach the base branch.
    So it is a squash only when the message differs from every PR commit AND the titles
    of the commits it would have replayed are not the PR commit titles. A PR commit with
    an empty title can't be told apart this way, so it is never reported as a squash.
    """
    if len(merge_commit.parents) != 1 or not pr_commits:
        return False
    if merge_commit.commit.message.strip() in {c.commit.message.strip() for c in pr_commits}:
        return False
    pr_titles = [_commit_title(c) for c in pr_commits]
    if any(not t for t in pr_titles):
        return False
    return not _titles_match(pr_titles, [_commit_title(c) for c in _rebase_chain(repo, merge_commit, len(pr_commits))])


def get_rebase_merged_commits(repo, merge_commit, pr_commits):
    """
    Return the SHAs a rebase merge put on the base branch, oldest first.

    A rebase merge rewrites every PR commit, so pr.get_commits() SHAs exist only on the
    PR head branch (often a deleted fork branch) and can't be cherry-picked from a clone
    of the base repo. The rewritten commits are the last len(pr_commits) commits on the
    first-parent chain ending at merge_commit_sha.
    """
    branch_commits = _rebase_chain(repo, merge_commit, len(pr_commits))
    pr_titles = [_commit_title(c) for c in pr_commits]
    branch_titles = [_commit_title(c) for c in branch_commits]
    if not _titles_match(pr_titles, branch_titles):
        # A rebase merge keeps every PR commit title, and squash merges are caught before
        # this by is_squash_merge(), so a mismatch means the chain could not be resolved
        # (e.g. GitHub dropped an empty commit, so the walk reached another PR's commit).
        # Backporting the chain would pick up other PRs' commits, and backporting only
        # merge_commit_sha would silently drop the rest of the PR, so return nothing.
        logging.error(f"Rebase-merged commits {[c.sha for c in branch_commits]} don't match PR commit titles: "
                      f"expected {pr_titles}, got {branch_titles}; not backporting, do it manually")
        return []
    return [c.sha for c in branch_commits]


def _find_squash_commit_on_stable_branch(repo, commit_sha: str, stable_branch: str, start_commit=None):
    """
    The squash commit on stable_branch: commit_sha itself, or its same-titled copy there
    if a promoter rewrote it. With start_commit, only the promoted range
    start_commit..stable_branch is searched.

    The ancestry check is made here, not in _find_commit_on_stable_branch(), so an API
    error on it fails the run instead of reading as "not on the branch".
    """
    if start_commit:
        if commit_sha == start_commit:
            return commit_sha  # compare() excludes start_commit itself
        title = _commit_title(repo.get_commit(commit_sha))
        for promoted_commit in repo.compare(start_commit, stable_branch).commits:
            if promoted_commit.sha == commit_sha or (title and _commit_title(promoted_commit) == title):
                return promoted_commit.sha
        return None
    if repo.compare(commit_sha, stable_branch).behind_by == 0:
        return commit_sha
    return _find_commit_on_stable_branch(repo, commit_sha, stable_branch)


def get_pr_commits(repo, pr, stable_branch, start_commit=None):
    commits = []
    squash_title = None
    logging.info(f"get_pr_commits: PR #{pr.number} state={pr.state}, merged={pr.merged}, "
                 f"merge_commit_sha={pr.merge_commit_sha}, stable_branch={stable_branch}, "
                 f"start_commit={start_commit}")
    if pr.merged:
        merge_commit = repo.get_commit(pr.merge_commit_sha)
        pr_commits_list = list(pr.get_commits())
        if len(merge_commit.parents) > 1:  # True merge commit (multi-parent)
            # Instead of cherry-picking the merge commit (which loses individual commit history),
            # collect the individual PR commits. With a true merge commit, the original
            # commit SHAs are preserved on the branch as-is.
            commits = [c.sha for c in pr_commits_list]
            logging.info(f"get_pr_commits: merge-commit PR #{pr.number} has {len(commits)} individual commits: {commits}")
        else:
            if is_squash_merge(repo, merge_commit, pr_commits_list):
                # Only the squash commit reaches the branch, not the PR commits. Backport it
                # once it is on stable_branch (or its same-titled copy there, if a promoter
                # rewrote it); otherwise fall through to the closed-PR fallback below, which
                # finds it from the PR's 'referenced' events.
                squash_title = _commit_title(merge_commit)
                on_branch = _find_squash_commit_on_stable_branch(repo, pr.merge_commit_sha, stable_branch, start_commit)
                if on_branch:
                    logging.info(f"get_pr_commits: PR #{pr.number} was squash-merged into "
                                 f"{pr.merge_commit_sha}; backporting {on_branch}")
                    return [on_branch]
                logging.warning(f"get_pr_commits: squash commit {pr.merge_commit_sha} of PR #{pr.number} "
                                f"not found on {stable_branch}; trying the close events")
            else:
                if start_commit:
                    promoted_commits = list(repo.compare(start_commit, stable_branch).commits)
                else:
                    promoted_commits = list(repo.get_commits(sha=stable_branch))

                if not promoted_commits:
                    # If compare returns no commits (e.g., start_commit IS the branch tip),
                    # fall back to using the merge_commit_sha directly.
                    logging.info(f"No promoted commits found between {start_commit} and {stable_branch}, "
                                 f"using merge_commit_sha {pr.merge_commit_sha} directly")
                    commits.append(pr.merge_commit_sha)
                else:
                    for commit in pr_commits_list:
                        for promoted_commit in promoted_commits:
                            commit_title = _commit_title(commit)
                            if not commit_title:
                                continue  # startswith('') would match every promoted commit
                            # In Scylla-pkg and scylla-dtest, for example,
                            # we don't create a merge commit for a PR with multiple commits,
                            # according to the GitHub API, the last commit will be the merge commit,
                            # which is not what we need when backporting (we need all the commits).
                            # So here, we are validating the correct SHA for each commit so we can cherry-pick
                            if promoted_commit.commit.message.startswith(commit_title):
                                commits.append(promoted_commit.sha)
                    if len(commits) != len(pr_commits_list):
                        logging.warning(f"get_pr_commits: PR #{pr.number} has {len(pr_commits_list)} commits "
                                        f"but only {len(commits)} were matched by title against promoted commits. "
                                        f"PR commit titles: {[_commit_title(c) for c in pr_commits_list]}")

    # For non-merged closed PRs, or as a fallback when the merged path found no commits,
    # look for the commit SHA from the close event. This handles PRs closed by direct push
    # (e.g., in scylladb/scylladb where commits are pushed directly to the branch).
    # commit.get_pulls() does not return such non-merged PRs.
    # We use the *last* referenced event because a PR may be queued (creating commit A),
    # dequeued, and re-queued (creating commit B that replaces A). The first referenced
    # event would point to commit A which may no longer exist on the branch.
    #
    # IMPORTANT: We must validate that the referenced commit actually belongs to this PR.
    # GitHub creates 'referenced' events on a PR whenever ANY commit mentions the PR number
    # (e.g., "#27929") in its message — including commits from unrelated PRs that merely
    # reference this PR in comments. Taking the last such event blindly can pick a commit
    # from a different PR entirely (see scylladb/scylladb#29777 for an example).
    # We validate by checking the commit title against the PR's own commit titles.
    if not commits and pr.state == 'closed':
        events = pr.get_issue_events()
        pr_commits_list = list(pr.get_commits())
        if squash_title:
            # A squash's PR commits never reach the branch; only the squash title identifies it.
            pr_commit_titles = {squash_title}
        else:
            pr_commit_titles = {_commit_title(c) for c in pr_commits_list} - {''}
        logging.info(f"get_pr_commits: PR #{pr.number} commit titles for validation: {pr_commit_titles}")

        # Collect all referenced commits (last one first) and pick the last one
        # whose title matches one of the PR's own commits.
        referenced_commits = []
        for event in events:
            if event.event == 'referenced' and event.commit_id:
                referenced_commits.append(event.commit_id)

        # Walk from last to first to find the most recent valid reference
        for ref_sha in reversed(referenced_commits):
            try:
                ref_commit = repo.get_commit(ref_sha)

                # The closing commit may be a merge commit (ScyllaDB promotion style:
                # the promoter rebases the PR and pushes a "Merge '...' from <author>"
                # commit directly to the branch, so GitHub reports the PR as closed but
                # not merged). In that case the PR's commits live on the merge's
                # second-parent chain, not in the merge commit's own title, so the
                # title-equality check below would never match. Resolve the commits
                # from the promoted range (first-parent..stable_branch) and match them
                # by title. We match by title rather than reusing pr.get_commits() SHAs
                # because the rebase gives the on-branch commits different SHAs, and we
                # need the SHAs that actually exist on the stable branch to cherry-pick.
                if len(ref_commit.parents) > 1:
                    base = start_commit or ref_commit.parents[0].sha
                    promoted_commits = list(repo.compare(base, stable_branch).commits)
                    for promoted_commit in promoted_commits:
                        if _commit_title(promoted_commit) in pr_commit_titles:
                            commits.append(promoted_commit.sha)
                    if commits:
                        logging.info(f"Resolved {len(commits)} commit(s) for PR #{pr.number} "
                                     f"from merge commit {ref_sha} via promoted range {base}..{stable_branch}")
                        break
                    logging.debug(f"Merge commit {ref_sha} for PR #{pr.number} introduced no commits "
                                  f"matching PR commit titles in range {base}..{stable_branch}")
                    continue

                ref_title = _commit_title(ref_commit)
                if ref_title in pr_commit_titles:
                    # Validate that the referenced commit actually exists on the stable branch.
                    # In repos with gating branches (e.g., scylladb/scylladb where PRs target 'next'),
                    # the referenced event may point to a commit on the gating branch, not the stable
                    # branch. If the commit is not on the stable branch, find the matching commit
                    # by title on the stable branch instead.
                    validated_commit = _find_commit_on_stable_branch(repo, ref_sha, stable_branch)
                    if validated_commit:
                        commits.append(validated_commit)
                        logging.info(f"Found close event commit for PR #{pr.number}: {validated_commit}")
                        break
                else:
                    logging.debug(f"Skipping referenced commit {ref_sha} for PR #{pr.number}: "
                                  f"title '{ref_title}' does not match any PR commit title")
            except Exception as e:
                logging.warning(f"Error checking referenced commit {ref_sha}: {e}")

        if not commits:
            logging.warning(f"No valid referenced commit found for PR #{pr.number} "
                            f"(checked {len(referenced_commits)} referenced events, "
                            f"none matched PR commit titles: {pr_commit_titles})")
    return commits


def is_commit_in_branch(repo, commit_sha: str, branch_name: str) -> bool:
    """Check if a commit (by SHA or exact title match) already exists in the target branch."""
    try:
        # Get the commit message to search for
        commit = repo.get_commit(commit_sha)
        commit_title = commit.commit.message.splitlines()[0].strip()
        
        # Search for commits in the target branch with the same title
        # This catches both the original commit and cherry-picks
        branch_commits = repo.get_commits(sha=branch_name)
        for branch_commit in branch_commits[:100]:  # Check last 100 commits
            # Check for exact SHA match
            if branch_commit.sha == commit_sha:
                logging.info(f"Commit {commit_sha} already exists in branch {branch_name}")
                return True
            branch_commit_title = branch_commit.commit.message.splitlines()[0].strip()
            # Check for exact title match (cherry-picks preserve the commit title)
            if commit_title == branch_commit_title:
                logging.info(f"Commit '{commit_title}' already exists in branch {branch_name} (exact title match)")
                return True
    except Exception as e:
        logging.warning(f"Error checking if commit exists in branch: {e}")
    return False


def replace_backport_label_with_done(repo, pr, version: str):
    """
    Replace backport/X.Y, backport/manager-X.Y, or backport/X.Y-pending label with backport/X.Y-done on the original PR.
    
    This handles three cases:
    1. backport/X.Y -> backport/X.Y-done (direct backport from master)
    2. backport/X.Y-pending -> backport/X.Y-done (chain backport completion)
    3. No label found (already done or never existed)
    """
    original_label = f"backport/{version}"
    pending_label = f"backport/{version}-pending"
    done_label = f"backport/{version}-done"
    
    try:
        # Get labels from the PR
        labels = [label.name for label in pr.labels]
        
        # Check for original label first
        if original_label in labels:
            pr.remove_from_labels(original_label)
            logging.info(f"Removed label '{original_label}' from PR #{pr.number}")
            pr.add_to_labels(done_label)
            logging.info(f"Added label '{done_label}' to PR #{pr.number}")
            return True
        
        # Check for pending label (from chain backport)
        if pending_label in labels:
            pr.remove_from_labels(pending_label)
            logging.info(f"Removed label '{pending_label}' from PR #{pr.number}")
            pr.add_to_labels(done_label)
            logging.info(f"Added label '{done_label}' to PR #{pr.number}")
            return True
        
        # If done label already exists, we're good
        if done_label in labels:
            logging.info(f"Label '{done_label}' already exists on PR #{pr.number}")
            return True
            
        logging.warning(f"No backport label found for version {version} on PR #{pr.number}")
    except Exception as e:
        logging.warning(f"Error replacing backport label: {e}")
    return False


# ============================================================================
# Submodule update helpers
# ============================================================================

SUBPROJECT_COMMIT_RE = re.compile(r'^-Subproject commit ([0-9a-f]{40})\n\+Subproject commit ([0-9a-f]{40})', re.M)


def get_submodule_updates(repo, commit_sha: str) -> List[Tuple[str, str, str]]:
    """Return (path, old_sha, new_sha) for every submodule pointer the commit moves."""
    updates = []
    for f in repo.get_commit(commit_sha).files:
        match = SUBPROJECT_COMMIT_RE.search(f.patch or '')
        if match:
            updates.append((f.filename, match.group(1), match.group(2)))
    return updates


def resolve_submodule_repo(repo, path: str, ref: str) -> Optional[str]:
    """
    Return the 'owner/name' of the submodule at path, as .gitmodules on ref defines it.

    Release branches may point a submodule to a different repo than master
    (e.g. seastar -> scylla-seastar), so ref matters.
    """
    try:
        gitmodules = repo.get_contents('.gitmodules', ref=ref).decoded_content.decode()
    except Exception as e:
        logging.warning(f"Failed to read .gitmodules on {ref}: {e}")
        return None
    for section in gitmodules.split('[submodule')[1:]:
        entries = dict(re.findall(r'^\s*(\w+)\s*=\s*(\S+)\s*$', section, re.M))
        if entries.get('path') != path or 'url' not in entries:
            continue
        url = entries['url']
        if url.startswith('../'):
            owner = repo.full_name.split('/')[0]
            return f"{owner}/{url[3:].removesuffix('.git')}"
        match = re.search(r'github\.com[/:]([^/]+)/([^/]+?)(?:\.git)?/?$', url)
        if match:
            return f"{match.group(1)}/{match.group(2)}"
    return None


def find_submodule_fix_commits(sub_repo, old_sha: str, new_sha: str, jira_keys: List[str]) -> list:
    """Return the non-merge commits in old_sha..new_sha of the submodule that reference any of jira_keys."""
    if not jira_keys:
        return []
    key_re = re.compile(r'\b(?:' + '|'.join(re.escape(key) for key in jira_keys) + r')\b')
    return [c for c in sub_repo.compare(old_sha, new_sha).commits
            if len(c.parents) == 1 and key_re.search(c.commit.message)]


def find_missing_commits(target_repo, branch: str, commits: list) -> list:
    """
    Return the commits whose title is not among the last 100 commits of branch.

    Unlike is_commit_in_branch(), this works when the commits come from another
    repo (e.g. seastar commits checked against scylla-seastar).
    """
    try:
        titles = {c.commit.message.splitlines()[0].strip() for c in target_repo.get_commits(sha=branch)[:100]}
    except Exception as e:
        logging.warning(f"Failed to list commits of {target_repo.full_name} {branch}: {e}")
        return commits
    return [c for c in commits if c.commit.message.splitlines()[0].strip() not in titles]


def get_bot_fork(g, target_repo):
    """Return scylladbbot's fork of target_repo, creating it if it doesn't exist yet."""
    try:
        return g.get_repo(f'scylladbbot/{target_repo.name}')
    except GithubException:
        logging.info(f"Forking {target_repo.full_name} to scylladbbot")
        return target_repo.create_fork()


def backport_submodule_commits(g, target_repo, branch: str, version: str, commits: list,
                               source_name: str, pr):
    """
    Cherry-pick submodule commits from source_name onto target_repo's branch and open a
    backport PR there (a draft if there were conflicts). Returns the PR, or None on failure.
    """
    new_branch_name = f'backport/{pr.number}/to-{version}'
    for existing in find_backport_pulls(target_repo, new_branch_name, branch, state='all'):
        logging.info(f"Submodule backport PR already exists: {existing.html_url}")
        return existing
    if not _owner_hosts_branches(target_repo):
        get_bot_fork(g, target_repo)
    with tempfile.TemporaryDirectory() as local_repo_path:
        try:
            repo_local = Repo.clone_from(backport_clone_url(target_repo), local_repo_path, branch=branch)
            repo_local.git.checkout(b=new_branch_name)
            repo_local.git.fetch(f'https://github.com/{source_name}.git', *[c.sha for c in commits])
            is_draft = False
            for c in commits:
                try:
                    repo_local.git.cherry_pick(c.sha, '-x')
                except GitCommandError as e:
                    logging.warning(f'Cherry-pick conflict on submodule commit {c.sha}: {e}')
                    is_draft = True
                    repo_local.git.add(A=True)
                    if repo_local.index.diff('HEAD'):
                        repo_local.git.cherry_pick('--continue')
                    else:
                        repo_local.git.commit('--allow-empty', '--no-edit')
            repo_local.git.push(backport_push_url(target_repo), new_branch_name, force=True)
        except GitCommandError as e:
            record_git_failure(f"Failed to backport {source_name} commits to {target_repo.full_name} {branch}: {e}")
            return None

    if len(commits) == 1:
        title, _, body = commits[0].commit.message.partition('\n')
        body = body.strip() + '\n\n'
    else:
        title, body = extract_original_title(pr.title), ''
        body += ''.join(f'- {c.commit.message.splitlines()[0]}\n' for c in commits) + '\n'
    body += ''.join(f'- (cherry picked from commit {c.sha})\n' for c in commits)
    body += f'\nNeeded for the backport of {pr.html_url}'
    try:
        sub_pr = create_backport_pull(target_repo, new_branch_name, title=f'[Backport {version}] {title}',
                                      body=body, base=branch, draft=is_draft)
    except GithubException as e:
        logging.error(f'Failed to create submodule backport PR: {e}')
        return None
    logging.info(f"Submodule backport PR created: {sub_pr.html_url}")
    assignee = pr.assignees[0] if pr.assignees else pr.user
    try:
        sub_pr.add_to_assignees(assignee)
    except Exception as e:
        logging.warning(f"Failed to assign {sub_pr.html_url} to {assignee.login}: {e}")
    if is_draft:
        try:
            sub_pr.create_issue_comment(f"@{assignee.login} - This PR has conflicts, therefore it was moved to `draft`.\n"
                                        "Please resolve them and mark this PR as ready for review")
        except Exception as e:
            logging.warning(f"Failed to add conflicts comment: {e}")
    return sub_pr


def create_submodule_bump_pr(repo, pr, version: str, branch: str, gitlinks: List[Tuple[str, str, str]],
                             fix_commits: list, jira_keys: List[str], pr_body: str, draft_reason: Optional[str],
                             **pr_kwargs):
    """
    Open the '[Backport X.Y]' PR that moves the submodule pointers on branch.

    gitlinks holds (path, current_sha, new_sha). Only the gitlinks are written, so the
    submodules are never checked out. The PR carries the remaining backport labels,
    so its promotion continues the chain like any other backport PR.
    """
    new_branch_name = f'backport/{pr.number}/to-{version}'
    message = f'{extract_original_title(pr.title)}\n\n'
    for path, current_sha, new_sha in gitlinks:
        message += f'* {path} {current_sha[:10]}...{new_sha[:10]}:\n'
    message += ''.join(f'  > {c.commit.message.splitlines()[0]}\n' for c in fix_commits)
    jira_mapping = pr_kwargs.pop('jira_mapping', None) or {}
    message += ''.join(f'\nFixes: {JIRA_BASE_URL}/browse/{jira_mapping.get(key, key)}' for key in jira_keys)
    repo_url = backport_clone_url(repo)
    fork_repo = backport_push_url(repo)
    with tempfile.TemporaryDirectory() as local_repo_path:
        try:
            repo_local = Repo.clone_from(repo_url, local_repo_path, branch=branch)
            repo_local.git.checkout(b=new_branch_name)
            for path, _, new_sha in gitlinks:
                repo_local.git.update_index('--cacheinfo', f'160000,{new_sha},{path}')
            repo_local.git.commit('-m', message, '--no-verify')
            repo_local.git.push(fork_repo, new_branch_name, force=True)
        except GitCommandError as e:
            record_git_failure(f"Failed to create submodule update on {branch}: {e}")
            return None
    return create_pull_request(repo, new_branch_name, branch, pr, f'[Backport {version}] {extract_original_title(pr.title)}',
                               [], pr_body=pr_body, draft_reason=draft_reason, backport_version=version, **pr_kwargs)


def backport_submodule_update(repo, pr, commit_sha: str, updates: List[Tuple[str, str, str]], version: str,
                              branch: str, original_pr=None, jira_mapping: Dict[str, str] = None, **pr_kwargs):
    """
    A submodule pointer update can't be cherry-picked to a release branch: it would
    pull in every submodule commit in the range, and git can't stage the conflicted
    gitlink without the submodule checked out. Instead, for this one version:

    1. find the submodule commits that reference the PR's Jira issues,
    2. open a backport PR for them in the repo the branch takes the submodule from
       (e.g. scylladb/seastar -> scylladb/scylla-seastar),
    3. open the '[Backport X.Y]' PR that moves the submodule pointer on branch, carrying
       the remaining backport labels.

    Backports are serial: the next version starts when the PR from step 3 is promoted,
    which calls backport() again with the submodule update now on branch.

    Returns the PR from step 3, or None.
    """
    root_pr = original_pr if original_pr else pr
    jira_keys = list(dict.fromkeys(extract_all_jira_keys_from_pr_body(root_pr.body) + list(jira_mapping or {})))
    g = Github(github_token, retry=GITHUB_RETRY)

    lines = [f"<!-- submodule-backport:{commit_sha}:{branch} -->",
             f"@{root_pr.user.login} Commit {commit_sha} updates a submodule, which can't be cherry-picked "
             f"to `{branch}`."]

    def report(line=None):
        if line:
            lines.append(line)
        if any(lines[0] in (c.body or '') for c in root_pr.get_issue_comments()):
            return
        root_pr.create_issue_comment('\n'.join(lines))
        logging.info(f"Posted submodule backport status on PR #{root_pr.number}")

    gitlinks, sub_prs, all_fix_commits = [], [], []
    for path, old_sha, new_sha in updates:
        source_name = resolve_submodule_repo(repo, path, commit_sha)
        if not source_name:
            report(f"\n:warning: Could not resolve the repository of submodule `{path}`; backport it manually.")
            return None
        sub_repo = g.get_repo(source_name)
        fix_commits = find_submodule_fix_commits(sub_repo, old_sha, new_sha, jira_keys)
        compare_url = f"https://github.com/{source_name}/compare/{old_sha[:10]}...{new_sha[:10]}"
        logging.info(f"Submodule {path} ({source_name}) {old_sha[:10]}..{new_sha[:10]}: "
                     f"commits referencing {jira_keys}: {[c.sha[:10] for c in fix_commits]}")
        if not fix_commits:
            report(f"\n:warning: No `{path}` commit in [{old_sha[:10]}...{new_sha[:10]}]({compare_url}) "
                   f"references {', '.join(jira_keys) or 'a Jira issue'}; backport the needed ones manually.")
            return None
        all_fix_commits += fix_commits
        lines.append(f"\n`{path}` commits in [{old_sha[:10]}...{new_sha[:10]}]({compare_url}) "
                     f"that reference {', '.join(jira_keys)}:")
        lines += [f"- [{c.sha[:10]}]({c.html_url}) {c.commit.message.splitlines()[0]}" for c in fix_commits]

        target_name = resolve_submodule_repo(repo, path, branch) or source_name
        target_repo = sub_repo if target_name == source_name else g.get_repo(target_name)
        current_sha = repo.get_contents(path, ref=branch).sha
        missing = find_missing_commits(target_repo, branch, fix_commits)
        if missing:
            sub_pr = backport_submodule_commits(g, target_repo, branch, version, missing, source_name, root_pr)
            if not sub_pr:
                report(f"\n:warning: Failed to open a `{target_name}` `{branch}` backport PR for "
                       f"{', '.join(c.sha[:10] for c in missing)}; backport it manually.")
                return None
            sub_prs.append(sub_pr)
            gitlinks.append((path, current_sha, sub_pr.head.sha))
        else:
            head_sha = target_repo.get_branch(branch).commit.sha
            if head_sha != current_sha:
                gitlinks.append((path, current_sha, head_sha))

    if not gitlinks:
        logging.info(f"Submodule commits are already on {branch}, nothing to backport for version {version}")
        replace_backport_label_with_done(repo, root_pr, version)
        return None

    draft_reason = None
    if sub_prs:
        draft_reason = (f"This PR points the submodule at the commit of "
                        f"{', '.join(p.html_url for p in sub_prs)}. Once it is merged, update the submodule "
                        f"to the head of `{branch}` there and mark this PR as ready for review.")
    bump_pr = create_submodule_bump_pr(repo, pr, version, branch, gitlinks, all_fix_commits, jira_keys,
                                       draft_reason=draft_reason, original_pr=original_pr,
                                       jira_mapping=jira_mapping, **pr_kwargs)
    if not bump_pr:
        report(f"\n:warning: Failed to open the submodule update PR for `{branch}`; open it manually.")
        return None
    lines.append(f"\nBackport to `{branch}`:")
    lines += [f"- {p.html_url}{' (draft, has conflicts)' if p.draft else ''}" for p in sub_prs]
    lines.append(f"- {bump_pr.html_url} (submodule update; its promotion continues the backport chain)")
    report()
    for sub_task in (jira_mapping or {}).values():
        add_jira_comment(sub_task, f"{root_pr.html_url} updates a submodule, so it is backported through the "
                                   f"submodule repository. See the PR comment for the backport PRs.")
    return bump_pr


def backport(repo, pr, version, commits, backport_base_branch, pr_body=None, jira_failed=False, original_pr=None, remaining_backport_labels=None, warn_missing_fixes=False, jira_mapping=None):
    """
    Create a backport PR.
    
    Args:
        pr: The PR to cherry-pick from (could be original or a backport PR in chain)
        original_pr: The original PR from master (for label updates and assignment).
                     If None, uses pr. This ensures backport PRs are always assigned
                     to the original author, not to scylladbbot.
        remaining_backport_labels: List of backport/X.Y labels to add for chain continuation
        jira_mapping: Dict mapping original Jira keys to their sub-task keys.
                     If provided, commit messages are amended to replace Fixes references
                     with the version-specific sub-task keys.
    """
    logging.info(f"Backporting commits {commits} to {backport_base_branch} for version {version}")
    # Submodule updates are checked first: their titles ("Update seastar submodule")
    # repeat on every branch, so the title-based check below would skip them.
    for commit in commits:
        updates = get_submodule_updates(repo, commit)
        if updates:
            logging.warning(f"Commit {commit} updates submodule(s) {[u[0] for u in updates]}, "
                            f"backporting through the submodule repository instead of cherry-picking")
            return backport_submodule_update(repo, pr, commit, updates, version, backport_base_branch,
                                             original_pr=original_pr, jira_mapping=jira_mapping, pr_body=pr_body,
                                             jira_failed=jira_failed, remaining_backport_labels=remaining_backport_labels,
                                             warn_missing_fixes=warn_missing_fixes)
    # Check if commits are already in the target branch
    for commit in commits:
        if is_commit_in_branch(repo, commit, backport_base_branch):
            logging.info(f"Commit {commit} already in {backport_base_branch}, skipping backport for version {version}")
            # Still mark the label as done since the backport exists
            target_pr = original_pr if original_pr else pr
            replace_backport_label_with_done(repo, target_pr, version)
            return None

    new_branch_name = f'backport/{pr.number}/to-{version}'
    # Extract original title to prevent stacking like '[Backport 2025.3] [Backport 2025.4] Title'
    original_title = extract_original_title(pr.title)
    backport_pr_title = f'[Backport {version}] {original_title}'
    repo_url = backport_clone_url(repo)
    fork_repo = backport_push_url(repo)
    with (tempfile.TemporaryDirectory() as local_repo_path):
        try:
            repo_local = Repo.clone_from(repo_url, local_repo_path, branch=backport_base_branch)
            repo_local.git.checkout(b=new_branch_name)
            is_draft = False
            # Use -x only when cherry-picking from master (direct backport).
            # Chain backports (branch-N → branch-{N-1}) omit -x to preserve the original cherry-pick marker.
            is_from_master = (original_pr is None) or (original_pr.number == pr.number)
            for commit in commits:
                try:
                    # Only use -m1 for merge commits (multiple parents).
                    # Non-merge commits (e.g. from closed-but-not-merged PRs) don't need -m1.
                    commit_obj = repo.get_commit(commit)
                    is_merge_commit = len(commit_obj.parents) > 1
                    cherry_pick_args = [commit]
                    if is_merge_commit:
                        cherry_pick_args.append('-m1')
                    if is_from_master:
                        cherry_pick_args.append('-x')
                    repo_local.git.cherry_pick(*cherry_pick_args)
                except GitCommandError as e:
                    logging.warning(f'Cherry-pick conflict on commit {commit}: {e}')
                    is_draft = True
                    repo_local.git.add(A=True)
                    if repo_local.index.diff('HEAD'):
                        repo_local.git.cherry_pick('--continue')
                    else:
                        # Nothing left to commit after staging the conflict (e.g. a
                        # modify/delete conflict, where `add -A` keeps our version of
                        # the file), so `--continue` would fail with "the previous
                        # cherry-pick is now empty". Keep the commit as an empty one
                        # so the draft PR still shows it and the reviewer can redo it.
                        logging.warning(f'Cherry-pick of {commit} is empty after conflict, committing it empty')
                        repo_local.git.commit('--allow-empty', '--no-edit')
                # Amend the just-cherry-picked commit to replace Fixes references
                # with the version-specific sub-task key
                if jira_mapping:
                    try:
                        old_msg = repo_local.git.log('-1', '--format=%B')
                        new_msg = replace_fixes_in_body(old_msg, jira_mapping)
                        if new_msg != old_msg:
                            repo_local.git.commit('--amend', '-m', new_msg, '--no-verify')
                            logging.info(f"Amended commit message to update Fixes reference with sub-task key")
                    except GitCommandError as e:
                        logging.warning(f"Failed to amend commit message: {e}")
            repo_local.git.push(fork_repo, new_branch_name, force=True)
            backport_pr = create_pull_request(repo, new_branch_name, backport_base_branch, pr, backport_pr_title, commits,
                                is_draft=is_draft, pr_body=pr_body, jira_failed=jira_failed,
                                remaining_backport_labels=remaining_backport_labels,
                                original_pr=original_pr, warn_missing_fixes=warn_missing_fixes,
                                backport_version=version)
            return backport_pr
        except GitCommandError as e:
            record_git_failure(f"Failed to create backport branch {new_branch_name} for PR #{pr.number}: {e}")
            return None


def find_existing_backport_pr(repo, original_pr_number: int, version: str, original_pr_title: str = None):
    """
    Find an existing backport PR for a specific version.
    
    Checks for:
    1. Open PRs with the exact backport branch pattern for this source PR
    2. Any PR (all states) with the exact backport branch pattern for this source PR
    3. Open PRs from ANY source PR targeting the same version that have the same
       original title (prevents duplicates when both chain backport and original PR
       label processing race, using different branch names)
    
    Returns the PR object if found, None otherwise.
    """
    # Search for PRs with the backport branch naming pattern for this specific source PR
    branch_pattern = f"backport/{original_pr_number}/to-{version}"
    target_branch = get_branch_name(repo.full_name, version)
    try:
        # Check open PRs first
        for pull in find_backport_pulls(repo, branch_pattern, target_branch):
            logging.info(f"Found existing open backport PR #{pull.number} for version {version}")
            return pull

        # Also check all PRs (including merged/closed) to prevent re-creating backports
        # This handles race conditions and cases where the PR was just merged
        for pull in find_backport_pulls(repo, branch_pattern, target_branch, state='all',
                                        sort='created', direction='desc'):
            logging.info(f"Found existing backport PR #{pull.number} (state: {pull.state}) for version {version}")
            return pull
    except Exception as e:
        logging.warning(f"Error searching for existing backport PR: {e}")

    # Check for backport PRs from ANY source PR targeting the same version.
    # This prevents duplicates when a chain backport (e.g., from PR #200) and the
    # original PR's label processing (from PR #100) both try to create a backport
    # to the same target version, using different branch names.
    # We verify the title matches to avoid false positives from unrelated backport PRs.
    if original_pr_title:
        try:
            pulls = repo.get_pulls(state='open', base=target_branch)
            expected_title = f'[Backport {version}] {extract_original_title(original_pr_title)}'
            for pull in pulls:
                if (pull.head.ref.startswith('backport/') and
                        pull.head.ref.endswith(f'/to-{version}') and
                        pull.title == expected_title and
                        pull.user.login in BOT_LOGINS):
                    logging.info(f"Found existing open backport PR #{pull.number} from different source "
                                 f"(branch: {pull.head.ref}) for version {version}")
                    return pull
        except Exception as e:
            logging.warning(f"Error searching for existing backport PR by target branch: {e}")

    return None


def _replace_labels_with_pending(pr, backport_labels: List[str]):
    """
    Replace backport/X.Y labels with backport/X.Y-pending on a PR.
    
    An external actor (e.g., github-actions[bot]) can race with us and re-add
    the original labels right after we remove them.  To defend against this we:
    1. Do a first pass: remove each label, add its -pending counterpart.
    2. Re-read labels from the API and remove any backport/X.Y labels that
       were re-added during the first pass.
    """
    labels_to_replace = set()
    for label in backport_labels:
        version = label.replace('backport/', '')
        labels_to_replace.add(label)
        pending_label = f"backport/{version}-pending"
        try:
            pr.remove_from_labels(label)
            pr.add_to_labels(pending_label)
            logging.info(f"Replaced '{label}' with '{pending_label}' on PR #{pr.number}")
        except Exception as e:
            logging.warning(f"Failed to replace label '{label}' on PR #{pr.number}: {e}")

    # Second pass: re-read labels and remove any that were re-added by a concurrent actor
    time.sleep(2)
    try:
        current_labels = {label.name for label in pr.get_labels()}
        for label in labels_to_replace:
            if label in current_labels:
                logging.warning(f"Label '{label}' was re-added to PR #{pr.number} by a concurrent actor, removing again")
                try:
                    pr.remove_from_labels(label)
                except Exception as e:
                    logging.warning(f"Failed to remove re-added label '{label}' on PR #{pr.number}: {e}")
    except Exception as e:
        logging.warning(f"Failed to verify label cleanup on PR #{pr.number}: {e}")


def is_parallel_backport(repo_name: str, label_names: List[str]) -> bool:
    """
    Decide whether backports are created in parallel (one PR per version at once)
    or chained (highest version first, remaining versions tracked via labels).

    - Repos in PARALLEL_BACKPORT_REPOS (e.g. scylla-cluster-tests) default to parallel;
      a 'cascade_backport' label opts a PR into chained backports instead.
    - All other repos default to chained; a 'parallel_backport' label opts a PR into
      parallel backports.
    """
    if repo_name in PARALLEL_BACKPORT_REPOS:
        return CASCADE_BACKPORT_LABEL not in label_names
    return PARALLEL_BACKPORT_LABEL in label_names


def add_auto_parallel_backport_label(repo_name: str, pr, label_names: List[str],
                                     backport_labels: List[str]) -> List[str]:
    """
    For repos in AUTO_PARALLEL_BACKPORT_REPOS, add the 'parallel_backport' label to a
    PR that targets more than one version, unless it already has 'parallel_backport'
    or opted out with 'cascade_backport'. Returns the PR's label names after the change.
    """
    if (repo_name not in AUTO_PARALLEL_BACKPORT_REPOS
            or len(backport_labels) < 2
            or PARALLEL_BACKPORT_LABEL in label_names
            or CASCADE_BACKPORT_LABEL in label_names):
        return label_names
    try:
        pr.add_to_labels(PARALLEL_BACKPORT_LABEL)
    except Exception as e:
        logging.warning(f"Failed to add '{PARALLEL_BACKPORT_LABEL}' label to PR #{pr.number}: {e}")
    logging.info(f"PR #{pr.number} has {len(backport_labels)} backport labels, "
                 f"backporting in parallel ('{PARALLEL_BACKPORT_LABEL}')")
    return label_names + [PARALLEL_BACKPORT_LABEL]


def backport_with_jira(repo, pr, versions: List[str], commits: List[str], main_jira_key: str, repo_name: str,
                       pr_labels: Optional[List[str]] = None):
    """
    Perform backport with Jira sub-issue creation.

    Backport mode is decided by is_parallel_backport():
    - Parallel mode creates backport PRs for ALL versions simultaneously (useful for
      security fixes that need to go to all branches at once). Repos in
      PARALLEL_BACKPORT_REPOS (e.g. scylla-cluster-tests) use this by default; other
      repos opt in via the 'parallel_backport' label.
    - Chained mode creates sub-issues for all versions, then creates a PR for the highest
      version only, with remaining versions tracked via backport labels on the created PR.
      Parallel-by-default repos can opt a PR into this mode with the 'cascade_backport' label.
    """
    if pr_labels is None:
        pr_labels = [label.name for label in pr.labels]
    parallel_backport = is_parallel_backport(repo_name, pr_labels)

    if parallel_backport:
        logging.info("Parallel backport mode - will create backport PRs for ALL versions simultaneously")
    else:
        logging.info("Chained backport mode - will create a PR for the highest version and chain the rest")
    
    # Sort versions descending (highest first)
    sorted_versions = sort_versions_descending(versions)
    logging.info(f"Processing backports for versions (sorted descending): {sorted_versions}")
    
    # Extract ALL Jira keys from PR body
    all_jira_keys = extract_all_jira_keys_from_pr_body(pr.body)
    if not all_jira_keys:
        # Fallback to main_jira_key if provided (for backward compatibility)
        all_jira_keys = [main_jira_key] if main_jira_key else []
    
    if all_jira_keys:
        logging.info(f"Found {len(all_jira_keys)} Jira issue(s) in PR body: {all_jira_keys}")
    
    # Use the PR title for backport issue naming (strip any existing [Backport X.Y] prefix)
    original_title = extract_original_title(pr.title)

    # Determine if we should warn about missing Fixes reference (scylladb/scylladb only)
    warn_missing_fixes = repo_name == "scylladb/scylladb" and not has_fixes_reference(pr.body)

    # Get Jira accountId for the original PR author to assign backport issues
    # Trace back to the root original PR to get the actual author (not a bot)
    root_pr = get_root_original_pr(repo, pr)
    root_author = root_pr.user if root_pr else pr.user
    assignee_account_id = get_jira_user_from_github_user(root_author)
    if assignee_account_id:
        logging.info(f"Will assign Jira backport issues to accountId: {assignee_account_id} (author: {root_author.login})")
    else:
        logging.warning(f"Could not find Jira user for GitHub user {root_author.login}, backport issues will be unassigned")

    # Create Jira backport issues for ALL parent issues and ALL versions, linked to the original
    # Structure: version_to_jira_mapping[version] = {original_key: linked_issue_key}
    version_to_jira_mapping = {}
    jira_failures = []
    
    for version in sorted_versions:
        version_to_jira_mapping[version] = {}
        
        for parent_jira_key in all_jira_keys:
            if JIRA_USER and JIRA_API_TOKEN:
                linked_issue_key = create_jira_linked_issue(parent_jira_key, version, original_title, assignee_account_id)
                if linked_issue_key:
                    version_to_jira_mapping[version][parent_jira_key] = linked_issue_key
                    logging.info(f"Created backport issue {linked_issue_key} for {parent_jira_key} version {version}")
                else:
                    jira_failures.append((version, parent_jira_key))
                    report_jira_failure(parent_jira_key, version)
                    # Use parent jira key as fallback
                    version_to_jira_mapping[version][parent_jira_key] = parent_jira_key
            else:
                # No Jira integration, use parent key as-is
                version_to_jira_mapping[version][parent_jira_key] = parent_jira_key
    
    # Create PR for highest version only (first in sorted list)
    if not sorted_versions:
        logging.warning("No versions to backport")
        return
    
    # Generate main PR link
    main_pr_link = f"{repo_name}#{pr.number}"
    
    # =========================================================================
    # PARALLEL BACKPORT MODE: Create PRs for ALL versions simultaneously
    # =========================================================================
    if parallel_backport:
        logging.info(f"Creating backport PRs for ALL {len(sorted_versions)} versions in parallel")
        created_prs = []
        
        for version in sorted_versions:
            jira_mapping = version_to_jira_mapping[version]
            jira_failed = any((version, key) in jira_failures for key in all_jira_keys)
            
            # Check if a backport PR already exists for this version
            existing_pr = find_existing_backport_pr(repo, pr.number, version, pr.title)
            if existing_pr:
                logging.info(f"Backport PR #{existing_pr.number} already exists for version {version}, skipping")
                if warn_missing_fixes:
                    warning_comment = (f"@{pr.user.login} This backport PR can't be merged without a valid Fixes reference ")
                    existing_pr.create_issue_comment(warning_comment)
                continue
            
            # Generate PR body for this version
            pr_body = generate_backport_pr_body(
                original_pr_body=pr.body,
                main_pr_link=main_pr_link,
                jira_mapping=jira_mapping,
                commits=commits
            )
            
            target_branch = get_branch_name(repo_name, version)
            logging.info(f"Creating parallel backport PR for version {version} to branch {target_branch}")
            
            # No remaining backport labels in parallel mode - each PR is independent
            backport_pr = backport(repo, pr, version, commits, target_branch, pr_body=pr_body, 
                                   jira_failed=jira_failed, original_pr=pr, 
                                   remaining_backport_labels=None, warn_missing_fixes=warn_missing_fixes,
                                   jira_mapping=jira_mapping)
            
            if backport_pr:
                created_prs.append(backport_pr)
        
        logging.info(f"Parallel backport complete: created {len(created_prs)} PRs")
        return created_prs[0] if created_prs else None
    
    # =========================================================================
    # CHAINED BACKPORT MODE (default): Create PR for highest version only
    # =========================================================================
    highest_version = sorted_versions[0]
    jira_mapping = version_to_jira_mapping[highest_version]
    jira_failed = any((highest_version, key) in jira_failures for key in all_jira_keys)
    
    # Build remaining backport labels for versions after the highest
    remaining_backport_labels = [f"backport/{v}" for v in sorted_versions[1:]]
    
    # Generate PR body
    pr_body = generate_backport_pr_body(
        original_pr_body=pr.body,
        main_pr_link=main_pr_link,
        jira_mapping=jira_mapping,
        commits=commits
    )
    
    # Check if a backport PR already exists for the highest version
    existing_pr = find_existing_backport_pr(repo, pr.number, highest_version, pr.title)
    if existing_pr:
        logging.info(f"Backport PR #{existing_pr.number} already exists for version {highest_version}, skipping")
        if warn_missing_fixes:
            warning_comment = (f"@{pr.user.login} This backport PR can't be merged without a valid Fixes reference ")
            existing_pr.create_issue_comment(warning_comment)
        return existing_pr
    
    # Create backport PR for highest version
    target_branch = get_branch_name(repo_name, highest_version)
    logging.info(f"Creating backport PR for version {highest_version} to branch {target_branch}")
    backport_pr = backport(repo, pr, highest_version, commits, target_branch, pr_body=pr_body, 
                           jira_failed=jira_failed, original_pr=pr, 
                           remaining_backport_labels=remaining_backport_labels, warn_missing_fixes=warn_missing_fixes,
                           jira_mapping=jira_mapping)
    
    # If backport PR was successfully created, replace remaining backport labels on the original PR
    # with "pending" labels. This:
    # 1. Prevents the 'labeled' event from triggering again (label name doesn't match backport/X.Y pattern)
    # 2. Keeps visibility on the original PR about what versions are still pending
    # 3. Allows tracking if the chain breaks mid-way
    # The actual backport labels are now on the backport PR for chain continuation.
    if backport_pr and remaining_backport_labels:
        _replace_labels_with_pending(pr, remaining_backport_labels)
    
    # Note: The highest version label is NOT marked as done here - it will be marked when 
    # the backport PR is merged/promoted. This happens in process_chain_backport or process_branch_push.
    
    return backport_pr


def process_chain_backport(repo, merged_pr, repo_name: str, promoted_commit_sha: str = None):
    """
    Process the next backport in the chain when a backport PR is merged.
    Uses backport labels on the merged PR to determine next versions.
    Also marks the backport label as done on the original PR.
    
    Label flow on merged backport PR:
    - backport/X.Y (next version) -> removed, transferred to new backport PR
    - backport/X.Y (remaining versions) -> backport/X.Y-pending (for tracking)
    """
    pr_body = merged_pr.body
    
    if not is_backport_pr(merged_pr.title, pr_body):
        logging.info("Merged PR is not a backport PR, skipping chain processing")
        return
    
    # Extract the version that was just merged from the PR title
    # Title format: "[Backport X.Y]", "[Backport manager-X.Y]", or "[Backport perf-v<N>] ..."
    merged_version_match = BACKPORT_TITLE_RE.search(merged_pr.title)
    merged_version = merged_version_match.group(1) if merged_version_match else None
    
    # Trace back to the root original PR (not just the immediate parent) for label updates
    original_pr = get_root_original_pr(repo, merged_pr)
    # If get_root_original_pr returned the merged_pr itself, it means we couldn't find the original
    if original_pr and original_pr.number == merged_pr.number:
        original_pr = None

    # Determine if we should warn about missing Fixes reference (scylladb/scylladb only)
    warn_missing_fixes = False
    if repo_name == "scylladb/scylladb" and original_pr:
        warn_missing_fixes = not has_fixes_reference(original_pr.body)
    
    # Mark the merged version's label as done on the root original PR
    # This changes backport/X.Y-pending -> backport/X.Y-done on the original PR
    if original_pr and merged_version:
        replace_backport_label_with_done(repo, original_pr, merged_version)
    
    # Get remaining backport versions from the merged PR's labels
    backport_label_pattern = BACKPORT_LABEL_RE
    merged_pr_labels = [label.name for label in merged_pr.labels]
    
    remaining_versions = []
    remaining_labels = []
    for label in merged_pr_labels:
        match = backport_label_pattern.match(label)
        if match:
            version = match.group(1)
            # Skip the version that was just merged -- it may have been
            # re-added by an external workflow (e.g. Jira label sync) and
            # must not be picked as the next backport target.
            if version == merged_version:
                logging.info(f"Skipping backport/{version} label on merged PR (same as just-merged version)")
                continue
            remaining_versions.append(version)
            remaining_labels.append(label)
    
    if not remaining_versions:
        logging.info("No more backport labels on merged PR, chain complete")
        return
    
    # Sort versions descending and get the highest (next in chain)
    remaining_versions = sort_versions_descending(remaining_versions)
    next_version = remaining_versions[0]
    
    logging.info(f"Processing chain backport: next version={next_version}, remaining={remaining_versions}")
    
    # Get Jira key for this version - try to create sub-issue or use main Jira
    main_jira_key = extract_main_jira_from_body(pr_body)
    # Backports are chained (waterfall): master -> 2026.3 -> 2026.2. The parent of the
    # PR we are about to create is the PR we just merged, NOT the root original PR --
    # that is also the branch the commit is cherry-picked from. Do not reuse the
    # 'Parent PR:' reference found in pr_body, which points one step further up the
    # chain. get_root_original_pr() walks the chain up whenever the root is needed.
    main_pr_link = f"#{merged_pr.number}"

    # Get Jira accountId for the original PR author to assign sub-issues
    # Trace back to the root original PR to get the actual author (not a bot)
    assignee_account_id = None
    root_pr = get_root_original_pr(repo, merged_pr)
    if root_pr:
        assignee_account_id = get_jira_user_from_github_user(root_pr.user)
        if assignee_account_id:
            logging.info(f"Will assign Jira sub-issue to root original PR author: {root_pr.user.login}")
        else:
            logging.warning(f"Could not find Jira user for root author {root_pr.user.login}")
    
    # Extract ALL Jira keys from the original PR body (or backport PR body if original not found)
    source_body = original_pr.body if original_pr else merged_pr.body
    all_jira_keys = extract_all_jira_keys_from_pr_body(source_body)
    if not all_jira_keys and main_jira_key:
        all_jira_keys = [main_jira_key]
    
    # Look up existing Jira backport issues (already created by the main PR flow)
    # Do NOT create new backport issues from backport PRs to avoid duplicates
    jira_mapping = {}
    if all_jira_keys:
        for parent_jira_key in all_jira_keys:
            if JIRA_USER and JIRA_API_TOKEN:
                existing_key = find_existing_linked_issue(parent_jira_key, next_version)
                if existing_key:
                    jira_mapping[parent_jira_key] = existing_key
                    logging.info(f"Found existing backport issue {existing_key} for {parent_jira_key} version {next_version}")
                    if assignee_account_id:
                        assign_jira_issue(existing_key, assignee_account_id)
                else:
                    # Backport issue not found - use parent key as fallback
                    jira_mapping[parent_jira_key] = parent_jira_key
                    logging.info(f"No existing backport issue found for {parent_jira_key} version {next_version}, using parent key")
            else:
                jira_mapping[parent_jira_key] = parent_jira_key
    
    # Get commits from the merged/closed PR
    # For superseded (closed, not merged) PRs, use the promoted commit SHA if provided.
    # This handles the case where a backport PR was closed because the promoter pushed
    # the commit directly to the branch (different SHA than the PR's commits).
    if promoted_commit_sha and not merged_pr.merged:
        commits = [promoted_commit_sha]
        logging.info(f"Using promoted commit SHA for superseded PR #{merged_pr.number}: {promoted_commit_sha}")
    elif merged_pr.merged:
        if merged_pr.merge_commit_sha:
            merge_commit = repo.get_commit(merged_pr.merge_commit_sha)
            if len(merge_commit.parents) > 1:
                # True merge commit (multi-parent): collect individual commits to preserve history
                pr_commits = list(merged_pr.get_commits())
                if len(pr_commits) > 1:
                    commits = [c.sha for c in pr_commits]
                    logging.info(f"Merge-commit PR #{merged_pr.number} has {len(commits)} individual commits: {commits}")
                else:
                    commits = [merged_pr.merge_commit_sha]
            else:
                # Squash merge: merge_commit_sha holds the whole PR; resolve it the same
                # way as get_pr_commits() does for the original PR.
                # Rebase merge (single-parent merge_commit_sha): this SHA is just the
                # LAST commit in the PR. For multi-commit PRs we must collect ALL commits.
                pr_commits = list(merged_pr.get_commits())
                if is_squash_merge(repo, merge_commit, pr_commits):
                    commits = get_pr_commits(repo, merged_pr, merged_pr.base.ref)
                    logging.info(f"Squash-merged PR #{merged_pr.number}: backporting {commits}")
                elif len(pr_commits) > 1:
                    commits = get_rebase_merged_commits(repo, merge_commit, pr_commits)
                    logging.info(f"Rebase-merged PR #{merged_pr.number} has {len(commits)} commits: {commits}")
                else:
                    commits = [merged_pr.merge_commit_sha]
        else:
            commits = []
    else:
        # For PRs closed by direct push (not merged through GitHub UI),
        # get the actual commit SHA from the close event
        commits = get_pr_commits(repo, merged_pr, merged_pr.base.ref)
    
    if not commits:
        logging.warning(f"No commits found for PR #{merged_pr.number}, skipping chain backport")
        try:
            merged_pr.create_issue_comment(
                f":warning: Could not work out which commits of this PR to backport to {next_version}, "
                f"so no backport PR was created and the backport labels were left as they are. "
                f"Please backport it manually.")
        except Exception as e:
            logging.warning(f"Failed to comment on PR #{merged_pr.number}: {e}")
        return
    
    # Build remaining backport labels for the NEW backport PR (exclude the one we're processing)
    remaining_backport_labels = [f"backport/{v}" for v in remaining_versions[1:]]
    
    # Update labels on the MERGED backport PR:
    # - Remove all backport/X.Y labels
    # - Add backport/X.Y-pending for versions after the next one (for tracking)
    # - The next version label will be on the new backport PR
    logging.info(f"Updating labels on merged backport PR #{merged_pr.number}")
    labels_to_make_pending = [label for label in remaining_labels if label.replace('backport/', '') != next_version]
    labels_to_just_remove = [label for label in remaining_labels if label.replace('backport/', '') == next_version]
    
    # Replace remaining labels with -pending (these are versions after the next one)
    if labels_to_make_pending:
        _replace_labels_with_pending(merged_pr, labels_to_make_pending)
    
    # Get the source branch - this is the branch the merged PR was merged into
    source_branch = merged_pr.base.ref
    
    logging.info(f"Processing chain backport: version={next_version}, source={source_branch}, jira_keys={list(jira_mapping.keys())}")
    
    # Get original PR body for the backport
    original_pr_body = original_pr.body if original_pr else merged_pr.body
    
    # Generate PR body for next backport
    new_pr_body = generate_backport_pr_body(
        original_pr_body=original_pr_body,
        main_pr_link=main_pr_link,
        jira_mapping=jira_mapping,
        commits=commits
    )
    
    # Create backport PR - cherry-pick from the source branch
    target_branch = get_branch_name(repo_name, next_version)
    # Create backport PR, passing original_pr for label updates if commit already exists
    backport_pr = backport(repo, merged_pr, next_version, commits, target_branch, pr_body=new_pr_body, 
                           jira_failed=False, original_pr=original_pr, 
                           remaining_backport_labels=remaining_backport_labels, warn_missing_fixes=warn_missing_fixes,
                           jira_mapping=jira_mapping)
    
    # Only remove the next version label AFTER the backport PR was successfully created.
    # This prevents losing track of pending backports when cherry-pick fails.
    if backport_pr:
        for label in labels_to_just_remove:
            try:
                merged_pr.remove_from_labels(label)
                logging.info(f"Removed '{label}' from merged PR #{merged_pr.number} (transferred to new backport PR)")
            except Exception as e:
                logging.warning(f"Failed to remove label '{label}' on merged PR #{merged_pr.number}: {e}")
    else:
        logging.warning(f"Backport PR creation failed for version {next_version}; keeping '{labels_to_just_remove}' on PR #{merged_pr.number} for retry")
    
    return backport_pr


def create_pr_comment_and_remove_label(pr):
    comment_body = f':warning:  @{pr.user.login} PR body does not contain a valid reference to an issue '
    comment_body += ' based on [linking-a-pull-request-to-an-issue](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue#linking-a-pull-request-to-an-issue-using-a-keyword)'
    comment_body += ' and can not be backported\n\n'
    comment_body += 'The following labels were removed:\n'
    labels = pr.get_labels()
    pattern = BACKPORT_LABEL_RE
    for label in labels:
        if pattern.match(label.name):
            print(f"Removing label: {label.name}")
            comment_body += f'- {label.name}\n'
            pr.remove_from_labels(label)
    comment_body += f'\nPlease add the relevant backport labels after PR body is fixed'
    pr.create_issue_comment(comment_body)


def get_promoted_label(base_branch: str) -> str:
    """
    Get the promoted label based on the base branch.
    For master/main/next: 'promoted-to-master'
    For branch-X.Y: 'promoted-to-branch-X.Y'
    For next-X.Y (gating): 'promoted-to-branch-X.Y' (maps to the stable branch label,
        since promotion from next-X.Y to branch-X.Y is what triggers backports)
    """
    if base_branch in ('master', 'main', 'next'):
        return 'promoted-to-master'
    # For gating branches (next-X.Y), map to the stable branch label (promoted-to-branch-X.Y)
    # since the promoted-to label is added when commits land on the stable branch
    if base_branch.startswith('next-'):
        stable_branch = base_branch.replace('next-', 'branch-', 1)
        return f'promoted-to-{stable_branch}'
    return f'promoted-to-{base_branch}'


def is_gating_branch(branch_name: str) -> bool:
    """
    Whether merging a PR into this branch is a merge only, not a promotion.

    - 'next'     gates master (scylladb/scylladb)
    - 'next-X.Y' gates branch-X.Y (scylla-pkg, scylla-dtest, scylla-machine-image)

    Stable branches (master, branch-X.Y, manager-X.Y) are not gated: landing there
    IS the promotion.
    """
    return branch_name == 'next' or branch_name.startswith('next-')


def is_promoted(pr) -> bool:
    """
    Whether the commits of a PR merged into a gating branch have already been
    promoted to the matching stable branch, i.e. the PR carries the
    'promoted-to-<stable branch>' label added by process_branch_push().
    """
    if not is_gating_branch(pr.base.ref):
        return True
    promoted_label = get_promoted_label(pr.base.ref)
    return promoted_label in {label.name for label in pr.labels}


def process_branch_push(repo, commits_range: str, branch_name: str, repo_name: str):
    """
    Process a push event to a stable branch (e.g., master, branch-2025.4, or manager-3.4).
    This handles:
    1. Finding backport PRs that were merged in this push
    2. Adding promoted-to-<branch> label to them
    3. Marking backport/X.Y or backport/manager-X.Y as done on the original PR
    4. Continuing the chain backport if there are more versions
    5. For original (non-backport) PRs on version branches: adding promoted label
       and initiating backport chain if backport labels are present
    
    For repos with version branch gating (scylla-pkg):
    - Push to next-X.Y: Ignored (PR merge event, not a promotion)
    - Push to branch-X.Y: Adds promoted-to-branch-X.Y label, marks done, continues chain
      For original PRs targeting next-X.Y directly: initiates backport chain
    
    For repos with master gating (scylladb/scylladb):
    - Push to next: Ignored (PR merge to gating branch, not a promotion)
    - Push to master: Adds promoted-to-master label, triggers backports
    - Push to branch-X.Y: Adds promoted-to-branch-X.Y label, marks done, continues chain
    
    Manager branches have no gating, so chain continues immediately.
    
    Args:
        repo: GitHub repo object
        commits_range: Commit range like 'abc123..def456'
        branch_name: Short branch name like 'master', 'branch-2025.4' or 'manager-3.4'
        repo_name: Full repo name like 'scylladb/scylla-pkg' or 'scylladb/scylladb'
    """
    # Skip gating branches:
    # - next-X.Y: version branch gating (scylla-pkg)
    # - next: master branch gating (scylladb/scylladb)
    # Only process stable branches: master, branch-X.Y, or manager-X.Y
    if branch_name.startswith('next-') or branch_name == 'next':
        logging.info(f"Skipping push to gating branch {branch_name} - waiting for promotion to stable branch")
        return
    
    promoted_label = f"promoted-to-{branch_name}"
    
    # Extract version from branch name
    # For manager branches (manager-X.Y), the version IS 'manager-X.Y'
    # For perf branches (branch-perf-v<N>), the version is 'perf-v<N>'
    # For regular branches (branch-X.Y), extract just 'X.Y'
    version = version_from_branch(branch_name)
    
    logging.info(f"Processing push to stable branch {branch_name}, version={version}, will add label '{promoted_label}' and continue chain")
    
    # Parse commit range
    start_commit, end_commit = commits_range.split('..')
    
    # Get commits in this push
    comparison = repo.compare(start_commit, end_commit)
    
    # Find PRs associated with these commits
    processed_prs = set()
    for commit in comparison.commits:
        # Get PRs from GitHub's commit-PR association (works for merged PRs)
        prs_for_commit = list(commit.get_pulls())
        seen_in_commit = {pr.number for pr in prs_for_commit}

        # Also find PRs referenced via "Closes #X" in commit messages.
        # This handles single-commit PRs that are closed (not merged) with a commit event
        # (e.g., in scylladb/scylladb), which commit.get_pulls() does not return.
        # IMPORTANT: Only include PRs whose base branch matches the branch being pushed to,
        # because promoter commits may contain Closes references to PRs from other branches
        # (e.g., a commit promoted to branch-2025.1 may reference backport PRs for 2026.1).
        for match in re.finditer(r'Closes\s+(?:[\w-]+/[\w-]+)?#(\d+)', commit.commit.message):
            pr_number = int(match.group(1))
            if pr_number not in seen_in_commit and pr_number not in processed_prs:
                try:
                    closed_pr = repo.get_pull(pr_number)
                    if closed_pr.state == 'closed':
                        # Only process PRs that target this branch to avoid adding
                        # wrong promoted-to labels to PRs from other branches
                        if closed_pr.base.ref != branch_name:
                            logging.info(f"Skipping PR #{pr_number} from 'Closes' reference: targets {closed_pr.base.ref}, not {branch_name}")
                            continue
                        prs_for_commit.append(closed_pr)
                        logging.info(f"Found closed-with-commit PR #{pr_number} via 'Closes' reference")
                except Exception as e:
                    logging.warning(f"Could not fetch PR #{pr_number} from 'Closes' reference: {e}")

        for pr in prs_for_commit:
            if pr.number in processed_prs:
                continue
            processed_prs.add(pr.number)
            
            # For non-backport (original) PRs, add the promoted label
            if not is_backport_pr(pr.title, pr.body):
                try:
                    pr.add_to_labels(promoted_label)
                    logging.info(f"Added '{promoted_label}' label to original PR #{pr.number}")
                except Exception as e:
                    logging.warning(f"Failed to add label to original PR #{pr.number}: {e}")
                
                # For PRs that originated directly on a version branch (not master),
                # check if they have backport labels and initiate the backport chain.
                # This handles the case where a PR targets next-X.Y (or branch-X.Y)
                # directly instead of going through master first.
                if branch_name not in ('master', 'main'):
                    backport_label_pattern = BACKPORT_LABEL_RE
                    pr_labels = [label.name for label in pr.labels]
                    backport_labels = [label for label in pr_labels if backport_label_pattern.match(label)]
                    if backport_labels:
                        logging.info(f"Original PR #{pr.number} on version branch {branch_name} has backport labels: {backport_labels}")
                        versions = [label.replace('backport/', '') for label in backport_labels]
                        stable_branch = branch_name
                        commits = get_pr_commits(repo, pr, stable_branch)
                        if commits:
                            main_jira_key = extract_jira_key_from_pr_body(pr.body)
                            pr_labels = add_auto_parallel_backport_label(repo_name, pr, pr_labels, backport_labels)
                            backport_with_jira(repo, pr, versions, commits, main_jira_key, repo_name,
                                               pr_labels=pr_labels)
                        else:
                            logging.warning(f"No commits found for PR #{pr.number} on branch {stable_branch}")
                continue
            
            logging.info(f"Found merged backport PR #{pr.number}: {pr.title}")
            
            # Add promoted-to-<branch> label to the backport PR
            try:
                pr.add_to_labels(promoted_label)
                logging.info(f"Added '{promoted_label}' label to PR #{pr.number}")
            except Exception as e:
                logging.warning(f"Failed to add label to PR #{pr.number}: {e}")
            
            # Mark backport/X.Y as done on the root original PR
            if version:
                original_pr = get_root_original_pr(repo, pr)
                # If get_root_original_pr returned the PR itself, it means we couldn't find the original
                if original_pr and original_pr.number != pr.number:
                    replace_backport_label_with_done(repo, original_pr, version)
                    logging.info(f"Marked backport/{version} as done on original PR #{original_pr.number}")
                else:
                    logging.warning(f"Could not find original PR for backport PR #{pr.number}")
            
            # Process chain backport (continue to next version if any)
            process_chain_backport(repo, pr, repo_name)

    # Find and close open backport PRs superseded by this push.
    # This handles the parallel backport case where the promoter cherry-picks the commit
    # directly to the branch (new SHA), so commit.get_pulls() can't find the backport PR,
    # and GitHub's "Closes #X" keyword only auto-closes on the default branch.
    _close_superseded_backport_prs(repo, comparison.commits, branch_name, version, promoted_label, processed_prs, repo_name)


def _close_superseded_backport_prs(repo, pushed_commits, branch_name: str, version: str,
                                   promoted_label: str, already_processed: set, repo_name: str):
    """
    Find and close open backport PRs whose commits have been promoted to the branch.
    Uses commit title matching and 'Closes' references from promoted commit messages.
    """
    # Build mappings of promoted commit titles and 'Closes' PR numbers to commit SHAs
    promoted_titles = {}  # title -> commit sha
    closes_pr_numbers = {}  # pr_number -> commit sha
    for commit in pushed_commits:
        message = commit.commit.message
        title = message.splitlines()[0].strip()
        promoted_titles[title] = commit.sha
        # Extract PR numbers from 'Closes' references (added by promoter)
        for match in re.finditer(r'Closes\s+(?:[\w-]+/[\w-]+)?#(\d+)', message):
            closes_pr_numbers[int(match.group(1))] = commit.sha

    # First, try directly via 'Closes' references (most efficient)
    for pr_number, commit_sha in closes_pr_numbers.items():
        if pr_number in already_processed:
            continue
        try:
            pr = repo.get_pull(pr_number)
            if pr.state != 'open':
                continue
            if not is_backport_pr(pr.title, pr.body):
                continue
            if pr.base.ref != branch_name:
                continue
            _close_promoted_backport_pr(repo, pr, branch_name, version, promoted_label, repo_name, commit_sha)
            already_processed.add(pr_number)
        except Exception as e:
            logging.warning(f"Error checking PR #{pr_number} from Closes reference: {e}")

    # Second, search for open backport PRs targeting this branch and match by commit title
    try:
        open_pulls = repo.get_pulls(state='open', base=branch_name)
        for pr in open_pulls:
            if pr.number in already_processed:
                continue
            if not is_backport_pr(pr.title, pr.body):
                continue
            # Compare the PR's latest commit title with promoted commit titles
            try:
                pr_commits = list(pr.get_commits())
                if not pr_commits:
                    continue
                pr_commit_title = pr_commits[-1].commit.message.splitlines()[0].strip()
                if pr_commit_title in promoted_titles:
                    commit_sha = promoted_titles[pr_commit_title]
                    _close_promoted_backport_pr(repo, pr, branch_name, version, promoted_label, repo_name, commit_sha)
                    already_processed.add(pr.number)
            except Exception as e:
                logging.warning(f"Error checking commits for PR #{pr.number}: {e}")
    except Exception as e:
        logging.warning(f"Error searching for open backport PRs on {branch_name}: {e}")


def _close_promoted_backport_pr(repo, pr, branch_name: str, version: str,
                                promoted_label: str, repo_name: str, commit_sha: str):
    """Close a backport PR that was superseded by a direct promotion to the branch."""
    logging.info(f"Found superseded backport PR #{pr.number}: {pr.title}")

    try:
        pr.add_to_labels(promoted_label)
        logging.info(f"Added '{promoted_label}' label to PR #{pr.number}")
    except Exception as e:
        logging.warning(f"Failed to add label to PR #{pr.number}: {e}")

    try:
        pr.create_issue_comment(
            f"Closed via {commit_sha}"
        )
        pr.edit(state='closed')
        logging.info(f"Closed superseded backport PR #{pr.number}")
    except Exception as e:
        logging.warning(f"Failed to close PR #{pr.number}: {e}")

    # Mark backport/X.Y as done on the root original PR
    if version:
        try:
            original_pr = get_root_original_pr(repo, pr)
            if original_pr and original_pr.number != pr.number:
                replace_backport_label_with_done(repo, original_pr, version)
                logging.info(f"Marked backport/{version} as done on original PR #{original_pr.number}")
            else:
                logging.warning(f"Could not find original PR for backport PR #{pr.number}")
        except Exception as e:
            logging.warning(f"Error marking backport as done for PR #{pr.number}: {e}")

    # Continue chain backport to remaining versions
    process_chain_backport(repo, pr, repo_name, promoted_commit_sha=commit_sha)


def main():
    args = parse_args()
    # A push that creates (or deletes) a branch has the null SHA on one side
    # of the range, which the compare API rejects with 404. There is no
    # base to compare against, and new branches are cut from commits that
    # already exist on another branch, so skip the push.
    if args.commits and any(is_null_sha(sha) for sha in args.commits.split('..')):
        logging.info(f"Branch creation/deletion push to {args.base_branch} ({args.commits}), nothing to process")
        return
    base_branch = args.base_branch.split('/')[2]
    promoted_label = get_promoted_label(base_branch)
    repo_name = args.repo

    # Determine branch prefix based on repository
    backport_branch = get_branch_prefix(repo_name)
    stable_branch = 'master' if base_branch in ('next', 'main') else base_branch.replace('next-', 'branch-', 1)
    backport_label_pattern = BACKPORT_LABEL_RE

    g = Github(github_token, retry=GITHUB_RETRY)
    repo = g.get_repo(repo_name)
    
    # Handle push to version branch (chain continuation)
    if args.promoted_to_branch and args.commits:
        process_branch_push(repo, args.commits, args.promoted_to_branch, repo_name)
        return
    
    # Handle chain backport mode (legacy - for PR merge events)
    if args.chain_backport and args.merged_pr:
        merged_pr = repo.get_pull(args.merged_pr)
        if not merged_pr.merged:
            logging.warning(f"PR #{args.merged_pr} is not merged, skipping chain processing")
            return
        # In gated repos a backport PR is first merged into next-X.Y and only later
        # promoted to branch-X.Y. Continuing the chain on the merge event would
        # backport a commit that has not been released yet, so wait for the
        # 'promoted-to-branch-X.Y' label. process_branch_push() picks the PR up again
        # when the promotion push lands and resumes the chain from there.
        if not is_promoted(merged_pr):
            logging.info(
                f"PR #{merged_pr.number} was merged into gating branch {merged_pr.base.ref} but is "
                f"not promoted yet (no '{get_promoted_label(merged_pr.base.ref)}' label); "
                f"waiting for promotion before continuing the chain"
            )
            return
        process_chain_backport(repo, merged_pr, repo_name)
        return
    
    closed_prs = []
    start_commit = None

    if args.commits:
        start_commit, end_commit = args.commits.split('..')
        commits = repo.compare(start_commit, end_commit).commits
        seen_pr_numbers = set()
        for commit in commits:
            for pr in commit.get_pulls():
                if pr.number not in seen_pr_numbers:
                    closed_prs.append(pr)
                    seen_pr_numbers.add(pr.number)

            # Also find PRs referenced via "Closes #X" in commit messages.
            # This handles PRs that are closed by direct push (not merged via
            # GitHub UI), e.g. in scylladb/scylladb where PRs target 'next'
            # and commits are promoted to master with a different flow.
            # commit.get_pulls() does not return such non-merged PRs.
            for match in re.finditer(r'Closes\s+(?:[\w-]+/[\w-]+)?#(\d+)', commit.commit.message):
                pr_number = int(match.group(1))
                if pr_number not in seen_pr_numbers:
                    try:
                        closed_pr = repo.get_pull(pr_number)
                        if closed_pr.state == 'closed':
                            closed_prs.append(closed_pr)
                            seen_pr_numbers.add(pr_number)
                            logging.info(f"Found closed-with-commit PR #{pr_number} via 'Closes' reference")
                    except Exception as e:
                        logging.warning(f"Could not fetch PR #{pr_number} from 'Closes' reference: {e}")
    if args.pull_request:
        start_commit = args.head_commit
        pr = repo.get_pull(args.pull_request)
        closed_prs = [pr]

    for pr in closed_prs:
        if args.commits and repo_name in MILESTONE_REPOS and base_branch in ('next', 'master'):
            master_milestone_title = resolve_master_milestone_title()
            set_pr_milestone(pr, master_milestone_title)

        labels = [label.name for label in pr.labels]
        # Always get all backport labels from the PR, not just the one that triggered the event
        backport_labels = [label for label in labels if backport_label_pattern.match(label)]
        
        if promoted_label not in labels:
            print(f'no {promoted_label} label: {pr.number}')
            continue
        if not backport_labels:
            print(f'no backport label: {pr.number}')
            continue
        
        # If triggered by a specific label, verify it's in the backport labels
        if args.label and args.label not in backport_labels:
            print(f'label {args.label} not found in PR labels')
            continue
        
        labels = add_auto_parallel_backport_label(repo_name, pr, labels, backport_labels)

        # Extract versions from backport labels
        versions = [label.replace('backport/', '') for label in backport_labels]
        
        # Check if this is triggered by a specific label and a backport already exists for the highest version
        # This prevents race conditions where the 'labeled' event triggers after chain backport has already started
        # Skip this check for parallel backports - they handle per-version dedup inside backport_with_jira
        sorted_versions = sort_versions_descending(versions)
        highest_version = sorted_versions[0] if sorted_versions else None
        is_parallel = is_parallel_backport(repo_name, labels)

        if highest_version and not is_parallel:
            existing_pr = find_existing_backport_pr(repo, pr.number, highest_version, pr.title)
            if existing_pr:
                logging.info(f"Backport PR #{existing_pr.number} already exists for highest version {highest_version}")
                logging.info(f"Skipping backport creation for PR #{pr.number} - chain is already in progress")
                continue
            
        commits = get_pr_commits(repo, pr, stable_branch, start_commit)
        logging.info(f"Found PR #{pr.number} with commit {commits} and the following labels: {backport_labels}")
        
        if not commits:
            logging.warning(f"No commits found for PR #{pr.number}, skipping backport. "
                            f"This may happen if the merge commit SHA could not be resolved "
                            f"against the stable branch '{stable_branch}'.")
            continue
        
        # Extract Jira key from PR body
        main_jira_key = extract_jira_key_from_pr_body(pr.body)
        if main_jira_key:
            logging.info(f"Found Jira issue in PR body: {main_jira_key}")
        else:
            logging.warning(f"No Jira issue found in PR #{pr.number} body")
        
        # Use the new Jira-aware backport function
        backport_with_jira(repo, pr, versions, commits, main_jira_key, repo_name, pr_labels=labels)


if __name__ == "__main__":
    main()
    if git_failures:
        logging.error(f"{len(git_failures)} backport(s) failed on a git error, see the errors above")
        sys.exit(1)

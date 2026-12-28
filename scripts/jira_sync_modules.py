#!/usr/bin/env python3
"""
jira_sync_modules.py - Shared constants, helpers, and action functions
for the Jira/GitHub sync workflows.

Contains:
  - All imports and shared constants
  - Private HTTP/utility helpers
  - Public action functions:
      extract_jira_keys
      add_label_to_jira_issue
      remove_label_from_jira_issue
      extract_jira_issue_details
      get_pr_requested_reviewers
      get_pr_people
      apply_jira_labels_to_pr
      jira_status_transition
      add_comment_to_jira
      add_pr_weblink_to_jira

The orchestrator functions and CLI dispatcher live in jira_sync_logic.py
which imports from this module.
"""

import base64
import csv
import io
import json
import os
import re
import sys
import time
from datetime import date, datetime
from urllib.parse import quote
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError



KNOWN_PROJECT_PREFIXES = {
    "ANSROLES", "ARGUS", "CE", "CLOUD", "CLOUDEVOPS", "COREPROD",
    "CUSTOMER", "CXTOOLS", "DOCTOR", "DRIVER", "DTEST",
    "FIELDAUTO", "FIELDCLOUD", "FIELDCLUS", "FIELDENG", "ILIAD",
    "OPERATOR", "PKG", "PKGDASH", "PM", "PT", "PUB",
    "QAINFRA", "QATOOLS", "RELENG", "SCT", "SCYLLADB", "SMI",
    "STAG", "TOOLS", "UX", "VECTOR", "WEBINSTALL",
}

# REST calls: a service account's API token only works through this gateway, not the site URL
JIRA_API_URL = "https://api.atlassian.com/ex/jira/440509d8-b7c6-4d6f-90cd-6912671b050c"
SCYLLA_COMPONENTS_FIELD = "customfield_10321"
SYMPTOM_FIELD = "customfield_11120"

# Terminal status a merged PR moves its linked issues to.
# Replaces the former "Done" (transition id 141) target (PM-334).
#
# This is the *transition* id, not the status id: jira_status_transition POSTs
# {"transition": {"id": MERGED_TRANSITION_ID}} to /issue/{key}/transitions.
# Transition 7 leads to the "Merged" status, whose own id is 10575 - passing
# the status id here makes Jira reject the request with a 400.
MERGED_STATUS_NAME = "Merged"
MERGED_TRANSITION_ID = "7"

# Backward-compatible fallback target (PM-359).
# Not every project workflow has been migrated to the "Merged" status yet, so
# transition 7 is simply absent from those issues and Jira answers the POST
# with a 400. For those issues the pre-PM-334 target is still correct, so the
# transition is retried with "Done" before it is reported as a failure.
DONE_STATUS_NAME = "Done"
DONE_TRANSITION_ID = "141"

# Fallback chain keyed by the transition id that was originally requested.
_TRANSITION_FALLBACKS: dict[str, tuple[str, str]] = {
    MERGED_TRANSITION_ID: (DONE_STATUS_NAME, DONE_TRANSITION_ID),
}

# Repositories whose changes landing on master close the linked issues as
# "Done" instead of "Merged" (PM-365). In scylladb.git a change on master is
# final, so there is no intermediate "Merged" state. Only master is affected:
# backports (branch-*, promoted-to-branch-*) still go to "Merged".
DONE_ON_MASTER_REPOS = {"scylladb/scylladb"}
_MASTER_BRANCH = "master"


def merged_transition_target(owner_repo: str, target_branch: str | None) -> tuple[str, str]:
    """Return the (status name, transition id) a merged/promoted PR moves its issues to.

    *target_branch* is the branch the change landed on: the PR's base branch
    for a merge, or the suffix of a ``promoted-to-<branch>`` label. Changes on
    master in DONE_ON_MASTER_REPOS go to "Done" (PM-365); everything else goes
    to "Merged" (with the PM-359 fallback to "Done" in jira_status_transition).
    """
    repo = (owner_repo or "").strip().lower()
    branch = (target_branch or "").strip()
    if repo in DONE_ON_MASTER_REPOS and branch == _MASTER_BRANCH:
        return DONE_STATUS_NAME, DONE_TRANSITION_ID
    return MERGED_STATUS_NAME, MERGED_TRANSITION_ID


# Default of the get_pr_* getters' *pr* argument: the PR has not been read yet,
# so the getter reads it. It can't be None, since None is what a failed
# fetch_pr returns, and that must reach the getter's fallback as is.
_PR_NOT_READ = object()


def resolve_merged_target(
    owner_repo: str, pr_number: int, gh_token: str, base_ref_hint: str = "",
    pr: object = _PR_NOT_READ,
) -> tuple[str, str]:
    """Return the (status name, transition id) the issues of a merged PR move to.

    The one place that decides when the PR's base branch is needed and what
    happens when it can't be read; used by the "closed" handler and by the
    reconcile job. Only repos in DONE_ON_MASTER_REPOS depend on the branch:
    every other repo gets "Merged" with no API call. For those repos
    *base_ref_hint* (e.g. GITHUB_BASE_REF) is used when it is set, otherwise
    the branch is read from the GitHub API. If that read fails the issues go
    to "Merged", with a warning: moving them on from "Merged" to "Done" is
    handled outside the sync.
    *pr* is the PR as read by fetch_pr; by default it is read here if needed.
    """
    if (owner_repo or "").strip().lower() not in DONE_ON_MASTER_REPOS:
        return MERGED_STATUS_NAME, MERGED_TRANSITION_ID
    base_ref = (base_ref_hint or "").strip() or get_pr_base_ref(owner_repo, pr_number, gh_token, pr=pr)
    if not base_ref:
        print(f"Warning: could not determine the base branch of PR #{pr_number}; "
              f"linked issues will move to '{MERGED_STATUS_NAME}'.")
    return merged_transition_target(owner_repo, base_ref)

# Jira answers a transition id that is absent from the issue's workflow with a
# 400 ("Transition id 'N' is not valid on issue X"). This is the only response
# the fallback above retries on.
_TRANSITION_REJECTED_CODE = 400

# Jira issue types that are excluded from the GitHub sync entirely (PM-334).
# Epics are planning containers managed by hand, so PR events must not
# label them, transition them, or copy their fields onto the PR.
_EXCLUDED_ISSUE_TYPES = {"epic"}

# Regex: any JIRA-style key (PROJECT-123) in any text
_JIRA_KEY_RE = re.compile(r'[A-Za-z]+-[0-9]+')

# Regex: closing keywords followed by a Jira key (optionally as a browse URL)
_CLOSING_KEYWORD_RE = re.compile(
    r'(?<![A-Za-z0-9-])(?:close|closes|closed|fix|fixes|fixed|resolve|resolves|resolved)'
    r'\s*[: ]\s*\[?\s*(?:https?://\S*/browse/)?([A-Za-z]+-[0-9]+)',
    re.IGNORECASE,
)

# Priority names recognised as Jira priority values
_PRIORITY_NAMES = {"P0", "P1", "P2", "P3", "P4"}

# Backport labels look like backport/2025.4 or backport/manager-3.4.
# backport/none (the opt-out label) deliberately does not match, so it is never
# enforced.
BACKPORT_LABEL_RE = re.compile(r"^backport/(?:manager-)?\d+\.\d+$")

# Message posted (verbatim, per RELENG-175) when a backport label is added to a
# PR whose body does not link a valid issue.
REQUIRED_FIXES_COMMENT = (
    "PR body do not contain a Fixes reference to an issue and can not be backported\n"
    "please update PR body with a valid ref to an issue and add the backport label again."
)


def required_fixes_comment(owner_repo: str) -> str:
    """The enforcement comment: REQUIRED_FIXES_COMMENT plus which references count.

    REQUIRED_FIXES_COMMENT stays verbatim at the top: it is also the marker
    _enforcement_comment_present looks for, so earlier comments still match.
    The hint says what is accepted, so a reference to an issue in another
    repository is not silently rejected.
    """
    return (
        f"{REQUIRED_FIXES_COMMENT}\n\n"
        f"The reference must point to an issue in `{owner_repo}` or to a Jira issue, for example "
        f"`Fixes #123`, `Fixes {owner_repo}#123`, "
        f"`Fixes https://github.com/{owner_repo}/issues/123` or `Fixes SCYLLADB-123`. "
        f"Issues in other repositories are not accepted."
    )


# Repositories where a backport label requires a valid 'Fixes:' reference in the
# PR body (RELENG-175 / RELENG-81). Everywhere else a PR can still be backported
# without one, so the enforcement is a no-op there.
FIXES_ENFORCEMENT_REPOS = {"scylladb/scylladb"}


# Jira writes that failed during this run. The failing step logs the details and
# the run carries on with its remaining steps; main() then exits non-zero, so the
# failure shows up as a red run instead of a green one (RELENG-1033).
_SYNC_FAILURES: list[str] = []


def record_sync_failure(description: str) -> None:
    """Remember a failed Jira write so the run fails once all steps have run."""
    _SYNC_FAILURES.append(description)
    print(f"ERROR: {description}. The run will fail after the remaining steps.")


def get_sync_failures() -> list[str]:
    """Return the Jira writes recorded as failed so far in this run."""
    return list(_SYNC_FAILURES)


def _fixes_enforcement_enabled(owner_repo: str) -> bool:
    """Whether the 'Fixes:' backport requirement applies to this repository."""
    return (owner_repo or "").strip().lower() in FIXES_ENFORCEMENT_REPOS


def _sanitize(text: str) -> str:
    """Remove carriage returns and backticks (matches the shell workflow)."""
    return text.replace('\r', '').replace('`', ' ')


def _extract_candidate_keys(text: str) -> list[str]:
    """
    Extract candidate Jira keys from arbitrary text (PR body, commit message).

    Only keys preceded by a closing keyword (Fixes, Closes, Resolves, etc.)
    are accepted. Bare key mentions are ignored.
    Returns a sorted, deduplicated list.
    """
    candidates: set[str] = set()

    body = _sanitize(text)

    # Closing-keyword keys (Fixes, Closes, Resolves, etc.)
    candidates.update(k.upper() for k in _CLOSING_KEYWORD_RE.findall(body))

    return sorted(candidates)


def _fetch_jira_project_keys(jira_auth: str) -> set[str]:
    """
    Query the Jira REST API for all project keys.

    jira_auth is expected as "email:api_token" (Basic auth).
    """
    url = f"{JIRA_API_URL}/rest/api/3/project/search?maxResults=1000"

    encoded = base64.b64encode(jira_auth.encode()).decode()

    req = Request(url)
    req.add_header("Accept", "application/json")
    req.add_header("Authorization", f"Basic {encoded}")

    try:
        with urlopen(req) as resp:
            data = json.loads(resp.read().decode())
            return {project["key"] for project in data.get("values", [])}
    except (HTTPError, URLError) as exc:
        print(f"Warning: Jira project lookup failed: {exc}")
        return set()


def _filter_out_excluded_issue_types(keys: list[str], jira_auth: str) -> list[str]:
    """Drop issues whose Jira issue type is excluded from the sync (PM-334).

    Currently this removes Epics: they are planning containers that must not be
    touched by PR-driven automation.  Keys whose type cannot be resolved are
    kept, so a transient Jira error never silently disables the sync.
    """
    if not keys:
        return keys

    if not jira_auth:
        print("Warning: jira_auth is not set; skipping issue-type filtering.")
        return keys

    kept: list[str] = []
    for key in keys:
        url = f"{JIRA_API_URL}/rest/api/3/issue/{key}?fields=issuetype"
        resp = _jira_get(url, jira_auth)

        if resp is None:
            print(f"Warning: could not resolve issue type for {key}; keeping it.")
            kept.append(key)
            continue

        issue_type = ((resp.get("fields") or {}).get("issuetype") or {}).get("name", "")
        if issue_type.lower() in _EXCLUDED_ISSUE_TYPES:
            print(f"Discarding {key} - issue type '{issue_type}' is excluded from sync.")
            continue

        print(f"Keeping {key} (issue type '{issue_type}').")
        kept.append(key)

    return kept


def _fetch_commits(
    owner_repo: str, pr_number: int, gh_token: str,
) -> list[tuple[str, str]]:
    """
    Fetch all commits for a PR via the GitHub REST API.

    Returns a list of (short_sha, message) tuples.
    Paginates automatically (up to 250 commits per PR).
    """
    results: list[tuple[str, str]] = []
    page = 1
    per_page = 100

    while True:
        url = (f"https://api.github.com/repos/{owner_repo}"
               f"/pulls/{pr_number}/commits"
               f"?per_page={per_page}&page={page}")

        req = Request(url)
        req.add_header("Accept", "application/vnd.github+json")
        req.add_header("Authorization", f"Bearer {gh_token}")

        try:
            with urlopen(req) as resp:
                commits = json.loads(resp.read().decode())
        except (HTTPError, URLError) as exc:
            print(f"Warning: failed to fetch PR commits (page {page}): {exc}")
            break

        if not commits:
            break

        for commit in commits:
            sha = commit.get("sha", "")[:10]
            msg = commit.get("commit", {}).get("message", "")
            if msg:
                results.append((sha, msg))

        if len(commits) < per_page:
            break
        page += 1

    print(f"Fetched {len(results)} commit(s) from {owner_repo}#{pr_number}")
    return results


def extract_jira_keys(
    pr_title: str,
    pr_body: str,
    jira_auth: str,
    owner_repo: str = "",
    pr_number: int = 0,
    gh_token: str = "",
) -> list[str]:
    """
    Replicate the extract_jira_keys.yml logic in pure Python.

    1. Extract candidate JIRA keys from the PR body and commit messages.
    2. Accept keys whose project prefix is in the hard-coded set.
    3. For remaining keys, query the Jira API and accept valid prefixes.
    4. Discard issue types excluded from the sync, such as Epics (PM-334).
    5. Return a sorted, deduplicated list (or ["__NO_KEYS_FOUND__"]).

    When owner_repo, pr_number, and gh_token are provided the function
    also fetches the PR's commit messages from the GitHub API and scans
    them for closing-keyword patterns (Fixes, Closes, Resolves, etc.).
    """
    print(f"PR body: {pr_body}")

    if not jira_auth:
        print("Warning: jira_auth is not set. "
              "Jira API fallback for unknown prefixes will be skipped.")

    candidates = _extract_candidate_keys(pr_body)

    # Track where each key was found for logging.
    key_origins: dict[str, list[str]] = {}
    for key in candidates:
        key_origins.setdefault(key, []).append("PR body")

    # Also scan commit messages for closing-keyword Jira keys (PM-279).
    if owner_repo and pr_number and gh_token:
        commits = _fetch_commits(owner_repo, pr_number, gh_token)
        for sha, msg in commits:
            commit_keys = _extract_candidate_keys(msg)
            for key in commit_keys:
                key_origins.setdefault(key, []).append(f"commit {sha}")
            candidates.extend(commit_keys)
        # Re-deduplicate after merging body + commit keys.
        candidates = sorted(set(candidates))
    else:
        print("Skipping commit-message scan "
              "(owner_repo/pr_number/gh_token not provided)")

    if not candidates:
        print("No Jira-like keys found in PR body or commit messages")
        return ["__NO_KEYS_FOUND__"]

    print("~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~")
    print("Candidate keys:")
    for key in candidates:
        origins = ", ".join(key_origins.get(key, ["unknown"]))
        print(f"  {key}  (found in: {origins})")
    print("~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~")

    accepted: list[str] = []
    unknown: list[str] = []

    # --- Pass 1: hard-coded prefixes ---
    print(f"Known project prefixes (hard-coded): {' '.join(sorted(KNOWN_PROJECT_PREFIXES))}")
    for key in candidates:
        prefix = key.split('-', 1)[0]
        if prefix in KNOWN_PROJECT_PREFIXES:
            print(f"Accepting {key} via hard-coded prefix '{prefix}'.")
            accepted.append(key)
        else:
            print(f"Deferring {key} - prefix '{prefix}' not in hard-coded list.")
            unknown.append(key)

    # --- Pass 2: Jira API for unknown prefixes ---
    if unknown:
        print("~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~")
        print("Some prefixes not in hard-coded list; querying Jira for project keys...")
        print("Unknown-prefix candidates:")
        for key in unknown:
            print(f"  {key}")

        api_keys = _fetch_jira_project_keys(jira_auth)

        if api_keys:
            print(f"Valid Jira project keys from API (first 20): {' '.join(sorted(api_keys)[:20])}")

        for key in unknown:
            prefix = key.split('-', 1)[0]
            if prefix in api_keys:
                print(f"Accepting {key} via Jira API (valid project prefix '{prefix}').")
                accepted.append(key)
            else:
                print(f"Skipping {key} - unknown project prefix '{prefix}' (not in Jira).")
    else:
        print("All prefixes resolved via hard-coded list; no Jira project lookup needed.")

    print("~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~")

    if not accepted:
        print("No valid Jira keys found after validation")
        return ["__NO_KEYS_FOUND__"]

    # --- Pass 3: discard issue types the automation must not touch (PM-334) ---
    result = _filter_out_excluded_issue_types(sorted(set(accepted)), jira_auth)

    if not result:
        print("All Jira keys were discarded by issue type (e.g. Epics)")
        return ["__NO_KEYS_FOUND__"]

    print("Final Jira keys:")
    for key in result:
        print(f"  {key}")

    return result


# ---------------------------------------------------------------------------
# add_label_to_jira_issue
# ---------------------------------------------------------------------------

def _parse_jira_keys_json(raw: str) -> list[str]:
    """Parse and deduplicate a JSON array of Jira keys.

    Returns an empty list when the input is empty, sentinel, or invalid.
    """
    raw = raw.strip()
    print(f"Incoming jira_keys_json: {raw}")

    if not raw or raw in ('[]', '[""]', '["__NO_KEYS_FOUND__"]'):
        print("No usable Jira keys in jira_keys_json; nothing to update.")
        return []

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        print(f"ERROR: jira_keys_json is not valid JSON: {exc}", file=sys.stderr)
        sys.exit(1)

    if not isinstance(data, list):
        print(f"ERROR: jira_keys_json must be a JSON array; got: {type(data)}", file=sys.stderr)
        sys.exit(1)

    keys: list[str] = []
    seen: set[str] = set()
    for item in data:
        if not isinstance(item, str):
            continue
        k = item.strip()
        if k and k != "__NO_KEYS_FOUND__" and k not in seen:
            seen.add(k)
            keys.append(k)

    print(f"Found {len(keys)} issue(s).")
    return keys


def _determine_mode(label: str) -> tuple[str, str | None, dict | None]:
    """Decide the update mode and build the appropriate JSON payload.

    Returns (mode, priority_name_or_none, payload_dict).
    Modes: "priority", "scylla_component", "symptom", "label".
    """
    label_upper = label.upper()
    print(f"Incoming label: '{label}'")

    # P0..P4 -> set priority field
    if label_upper in _PRIORITY_NAMES:
        payload = {"fields": {"priority": {"name": label_upper}}}
        return "priority", label_upper, payload

    # area/* -> add Scylla component
    if label.startswith("area/"):
        component_value = label[len("area/"):].replace("_", " ")
        print(f"Derived Scylla component value: '{component_value}' from label '{label}'")
        payload = {
            "update": {
                SCYLLA_COMPONENTS_FIELD: [{"add": {"value": component_value}}]
            }
        }
        return "scylla_component", None, payload

    # symptom/* -> add symptom custom field
    if label.startswith("symptom/"):
        symptom_value = label[len("symptom/"):].replace("_", " ")
        print(f"Derived symptom value: '{symptom_value}' from label '{label}'")
        payload = {
            "update": {
                SYMPTOM_FIELD: [{"add": {"value": symptom_value}}]
            }
        }
        return "symptom", None, payload

    # Fallback: normal Jira label
    payload = {"update": {"labels": [{"add": label}]}}
    return "label", None, payload


def _jira_put(url: str, payload: dict, jira_auth: str) -> tuple[int, str]:
    """PUT JSON to a Jira REST endpoint. Returns (http_code, response_body)."""
    encoded_auth = base64.b64encode(jira_auth.encode()).decode()
    body = json.dumps(payload).encode()

    req = Request(url, data=body, method="PUT")
    req.add_header("Accept", "application/json")
    req.add_header("Content-Type", "application/json")
    req.add_header("Authorization", f"Basic {encoded_auth}")

    try:
        with urlopen(req) as resp:
            return resp.getcode(), resp.read().decode()
    except HTTPError as exc:
        return exc.code, exc.read().decode() if exc.fp else str(exc)
    except URLError as exc:
        print(f"Warning: network error - {exc}")
        return 0, str(exc)


def add_label_to_jira_issue(jira_keys_json: str, label: str, jira_auth: str) -> list[str]:
    """Add a label, priority, or Scylla component to every Jira issue in *jira_keys_json*.

    Replicates the logic of add_label_to_jira_issue.yml in pure Python.

    Modes:
      - P0..P4           -> sets the issue priority field
      - area/<component>   -> adds a Scylla component (customfield_10321)
      - symptom/<symptom>  -> adds a symptom (customfield_11120)
      - anything else      -> adds a plain Jira label
    """
    print(f"jira_keys_json={jira_keys_json}")

    if not label:
        print("Error: label is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: jira_auth is not set or empty.")
        sys.exit(1)

    keys = _parse_jira_keys_json(jira_keys_json)
    if not keys:
        return []

    mode, priority_name, payload = _determine_mode(label)

    if mode == "priority":
        action_desc = "Set priority"
        print(f"Will set priority to: {priority_name}")
    elif mode == "scylla_component":
        action_desc = "Add Scylla component"
        print(f"Will add Scylla component derived from label: {label}")
    elif mode == "symptom":
        action_desc = "Add symptom"
        print(f"Will add symptom derived from label: {label}")
    else:
        action_desc = "Add label"
        print(f"Will add label: {label}")

    ok = 0
    skipped = 0
    failed = 0
    not_found_keys: list[str] = []

    for key in keys:
        issue_url = f"{JIRA_API_URL}/rest/api/3/issue/{key}"
        print(f"{action_desc} on {key} ...")

        code, body_text = _jira_put(issue_url, payload, jira_auth)

        if code in (200, 204):
            print(f"OK {key} ({code})")
            ok += 1

        elif code == 400 and mode == "label":
            print(f"SKIP {key} ({code}) likely already has the label. First 200 chars:")
            print(body_text[:200])
            skipped += 1

        elif mode in ("scylla_component", "symptom") and code not in (200, 204):
            print(f"WARN {key} ({code}) custom field update failed. First 200 chars:")
            print(body_text[:200])
            print(f"Falling back to adding '{label}' as a plain Jira label on {key} ...")
            fallback_payload = {"update": {"labels": [{"add": label}]}}
            fb_code, fb_body = _jira_put(issue_url, fallback_payload, jira_auth)
            if fb_code in (200, 204):
                print(f"OK {key} (fallback label, {fb_code})")
                ok += 1
            elif fb_code == 400:
                print(f"SKIP {key} (fallback label, {fb_code}) likely already has the label.")
                skipped += 1
            elif fb_code == 404:
                print(f"SKIP {key} (fallback label, {fb_code}) issue not found or no permission. Removing from further processing.")
                skipped += 1
                not_found_keys.append(key)
            else:
                print(f"FAIL {key} (fallback label, {fb_code}) First 400 chars:")
                print(fb_body[:400])
                failed += 1

        elif code == 404:
            print(f"SKIP {key} ({code}) issue not found or no permission. Removing from further processing.")
            skipped += 1
            not_found_keys.append(key)

        else:
            print(f"FAIL {key} ({code}) First 400 chars:")
            print(body_text[:400])
            failed += 1

        time.sleep(0.2)

    print(f"Summary: ok={ok} skipped={skipped} failed={failed}")
    if not_found_keys:
        print(f"Not-found keys (will be removed from further processing): {not_found_keys}")
    if failed > 0:
        sys.exit(1)
    return not_found_keys


def remove_label_from_jira_issue(jira_keys_json: str, label: str, jira_auth: str) -> list[str]:
    """Remove a label or Scylla component from every Jira issue in *jira_keys_json*.

    Replicates the logic of remove_label_from_jira_issue.yml in pure Python.

    Modes:
      - area/<component>  -> removes a Scylla component (customfield_10321)
      - symptom/<symptom> -> removes a Problem Symptom (customfield_11120)
      - anything else     -> removes a plain Jira label
    """
    print(f"jira_keys_json={jira_keys_json}")

    if not label:
        print("Error: label is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: jira_auth is not set or empty.")
        sys.exit(1)

    keys = _parse_jira_keys_json(jira_keys_json)
    if not keys:
        return []

    print(f"Incoming removed label: '{label}'")

    if label.startswith("area/"):
        mode = "scylla_component"
        component_value = label[len("area/"):].replace("_", " ")
        payload = {
            "update": {
                SCYLLA_COMPONENTS_FIELD: [{"remove": {"value": component_value}}]
            }
        }
        action_desc = "Remove Scylla component"
        print(f"Will remove Scylla component: '{component_value}'")
    elif label.startswith("symptom/"):
        mode = "symptom"
        symptom_value = label[len("symptom/"):].replace("_", " ")
        payload = {
            "update": {
                SYMPTOM_FIELD: [{"remove": {"value": symptom_value}}]
            }
        }
        action_desc = "Remove symptom"
        print(f"Will remove symptom: '{symptom_value}'")
    else:
        mode = "label"
        payload = {"update": {"labels": [{"remove": label}]}}
        action_desc = "Remove label"
        print(f"Will remove label: '{label}'")

    ok = 0
    skipped = 0
    failed = 0
    not_found_keys: list[str] = []

    for key in keys:
        issue_url = f"{JIRA_API_URL}/rest/api/3/issue/{key}"
        print(f"{action_desc} on {key} ...")

        code, body_text = _jira_put(issue_url, payload, jira_auth)

        if code in (200, 204):
            print(f"OK {key} ({code})")
            ok += 1

        elif code == 400 and mode == "label":
            print(f"SKIP {key} ({code}) value may not exist in Jira. First 200 chars:")
            print(body_text[:200])
            skipped += 1

        elif mode in ("scylla_component", "symptom") and code not in (200, 204):
            print(f"WARN {key} ({code}) custom field update failed. First 200 chars:")
            print(body_text[:200])
            print(f"Falling back to removing '{label}' as a plain Jira label on {key} ...")
            fallback_payload = {"update": {"labels": [{"remove": label}]}}
            fb_code, fb_body = _jira_put(issue_url, fallback_payload, jira_auth)
            if fb_code in (200, 204):
                print(f"OK {key} (fallback label, {fb_code})")
                ok += 1
            elif fb_code == 400:
                print(f"SKIP {key} (fallback label, {fb_code}) label may not exist.")
                skipped += 1
            elif fb_code == 404:
                print(f"SKIP {key} (fallback label, {fb_code}) issue not found or no permission. Removing from further processing.")
                skipped += 1
                not_found_keys.append(key)
            else:
                print(f"FAIL {key} (fallback label, {fb_code}) First 400 chars:")
                print(fb_body[:400])
                failed += 1

        elif code == 404:
            print(f"SKIP {key} ({code}) issue not found or no permission. Removing from further processing.")
            skipped += 1
            not_found_keys.append(key)

        else:
            print(f"FAIL {key} ({code}) First 400 chars:")
            print(body_text[:400])
            failed += 1

        time.sleep(0.2)

    print(f"Summary: ok={ok} skipped={skipped} failed={failed}")
    if not_found_keys:
        print(f"Not-found keys (will be removed from further processing): {not_found_keys}")
    if failed > 0:
        sys.exit(1)
    return not_found_keys


# ---------------------------------------------------------------------------
# extract_jira_issue_details
# ---------------------------------------------------------------------------

# CSV columns produced by this action
_CSV_HEADER = "key,status,labels,assignee,priority,fixVersions,scylla_components,symptoms,startDate,dueDate"
START_DATE_FIELD = "customfield_10015"
DUE_DATE_FIELD = "duedate"
_DETAIL_DELIM = ";"


def _jira_get(url: str, jira_auth: str) -> dict | list | None:
    """GET JSON from a Jira REST endpoint. Returns parsed JSON or None on failure."""
    encoded_auth = base64.b64encode(jira_auth.encode()).decode()

    req = Request(url)
    req.add_header("Accept", "application/json")
    req.add_header("Authorization", f"Basic {encoded_auth}")

    try:
        with urlopen(req) as resp:
            return json.loads(resp.read().decode())
    except (HTTPError, URLError) as exc:
        print(f"Warning: GET {url} failed: {exc}")
        return None


def get_issue_status_category(key: str, jira_auth: str) -> tuple[int, str]:
    """Return (http_code, status category key) for *key*, e.g. (200, "done").

    The category ("new", "indeterminate" or "done") covers every closed status,
    whatever its name in the issue's workflow. http_code is 0 on a network error.
    """
    encoded_auth = base64.b64encode(jira_auth.encode()).decode()
    req = Request(f"{JIRA_API_URL}/rest/api/3/issue/{key}?fields=status")
    req.add_header("Accept", "application/json")
    req.add_header("Authorization", f"Basic {encoded_auth}")
    try:
        with urlopen(req) as resp:
            data = json.loads(resp.read().decode())
    except HTTPError as exc:
        return exc.code, ""
    except URLError as exc:
        print(f"Warning: network error - {exc}")
        return 0, ""
    status = (data.get("fields") or {}).get("status") or {}
    return 200, (status.get("statusCategory") or {}).get("key", "")


def _parse_jira_time(value: str) -> datetime | None:
    """Parse a Jira timestamp such as 2026-10-07T15:04:12.345+0000."""
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%f%z")
    except (TypeError, ValueError):
        return None


def get_jira_account_id(jira_auth: str) -> str | None:
    """Return the accountId of the account *jira_auth* belongs to, or None on error."""
    resp = _jira_get(f"{JIRA_API_URL}/rest/api/3/myself", jira_auth)
    if not isinstance(resp, dict):
        return None
    return resp.get("accountId") or None


def status_changed_since(
    key: str, since: datetime, jira_auth: str, ignore_account_id: str = "",
) -> bool | None:
    """Whether *key*'s status changed after *since* (an aware datetime).

    Changes made by *ignore_account_id* (the sync's own account) are not
    counted, so only a person's decision after *since* counts as a change.
    Returns None when the changelog cannot be read or parsed, so the caller can
    tell "no change" apart from "unknown".
    """
    start_at = 0
    while True:
        url = (f"{JIRA_API_URL}/rest/api/3/issue/{key}/changelog"
               f"?startAt={start_at}&maxResults=100")
        resp = _jira_get(url, jira_auth)
        if not isinstance(resp, dict):
            return None
        values = resp.get("values") or []
        for entry in values:
            if not any(item.get("field") == "status" for item in entry.get("items") or []):
                continue
            if ignore_account_id and (entry.get("author") or {}).get("accountId") == ignore_account_id:
                continue
            created = _parse_jira_time(entry.get("created", ""))
            if created is None:
                return None
            if created > since:
                return True
        start_at += len(values)
        if resp.get("isLast", True) or not values:
            return False


def _csv_escape(value: str) -> str:
    """Wrap a value in double-quotes for CSV, escaping internal quotes."""
    return '"' + value.replace('"', '""') + '"'


def extract_jira_issue_details(jira_keys_json: str, jira_auth: str) -> tuple[str, str, list[str]]:
    """Fetch Jira issue details and produce a CSV plus a deduplicated labels string.

    Replicates the logic of extract_jira_issue_details.yml in pure Python.

    Returns (csv_content, labels_csv, not_found_keys).
    not_found_keys lists issue keys that returned 404 or other fetch errors.
    """
    print(f"jira_keys_json={jira_keys_json}")

    if not jira_auth:
        print("Error: jira_auth is not set or empty.")
        sys.exit(1)

    keys = _parse_jira_keys_json(jira_keys_json)

    if not keys:
        print("---------------------------------------------------")
        print("Generated CSV (empty-keys short-circuit):")
        print("---------------------------------------------------")
        print(_CSV_HEADER)
        print("---------------------------------------------------")
        return _CSV_HEADER + "\n", "", []

    fields_param = ",".join([
        "status", "labels", "assignee", "priority", "fixVersions",
        SCYLLA_COMPONENTS_FIELD, SYMPTOM_FIELD, START_DATE_FIELD, DUE_DATE_FIELD,
    ])

    csv_lines: list[str] = [_CSV_HEADER]
    all_labels: list[str] = []
    not_found_keys: list[str] = []

    for key in keys:
        url = f"{JIRA_API_URL}/rest/api/3/issue/{key}?fields={fields_param}"
        print(f"Fetching Jira issue: {key}")

        resp = _jira_get(url, jira_auth)
        if resp is None:
            print(f"Skipping {key} - fetch failed")
            not_found_keys.append(key)
            continue

        fields = resp.get("fields", {})

        status = (fields.get("status") or {}).get("name", "")
        assignee = (fields.get("assignee") or {}).get("displayName", "")
        priority = (fields.get("priority") or {}).get("name", "")

        labels_list = fields.get("labels") or []
        labels_str = _DETAIL_DELIM.join(labels_list)
        all_labels.extend(labels_list)

        fix_versions_raw = fields.get("fixVersions") or []
        fix_versions = _DETAIL_DELIM.join(
            v.get("name", "") for v in fix_versions_raw
        )

        components_raw = fields.get(SCYLLA_COMPONENTS_FIELD)
        if isinstance(components_raw, list):
            components = _DETAIL_DELIM.join(
                c.get("value", "") if isinstance(c, dict) else str(c)
                for c in components_raw
            )
        elif components_raw is not None:
            components = str(components_raw)
        else:
            components = ""

        symptoms_raw = fields.get(SYMPTOM_FIELD)
        if isinstance(symptoms_raw, list):
            symptoms = _DETAIL_DELIM.join(
                s.get("value", "") if isinstance(s, dict) else str(s)
                for s in symptoms_raw
            )
        elif symptoms_raw is not None:
            symptoms = str(symptoms_raw)
        else:
            symptoms = ""

        start_date = fields.get(START_DATE_FIELD) or ""
        due_date = fields.get(DUE_DATE_FIELD) or ""

        row = ",".join([
            _csv_escape(key),
            _csv_escape(status),
            _csv_escape(labels_str),
            _csv_escape(assignee),
            _csv_escape(priority),
            _csv_escape(fix_versions),
            _csv_escape(components),
            _csv_escape(symptoms),
            _csv_escape(start_date),
            _csv_escape(due_date),
        ])
        csv_lines.append(row)

    # Deduplicate labels
    if all_labels:
        labels_csv = _DETAIL_DELIM.join(sorted(set(all_labels)))
    else:
        labels_csv = ""

    csv_content = "\n".join(csv_lines) + "\n"

    print("---------------------------------------------------")
    print("Generated CSV (after fetching issues):")
    print("Showing first 20 lines:")
    print("---------------------------------------------------")
    for line in csv_lines[:20]:
        print(line)
    print("---------------------------------------------------")

    return csv_content, labels_csv, not_found_keys


# ---------------------------------------------------------------------------
# apply_jira_labels_to_pr
# ---------------------------------------------------------------------------

# Jira priority name -> P* rank mapping
_PRIORITY_RANK_MAP = {
    "p0": 0, "highest": 0, "blocker": 0,
    "p1": 1, "critical": 1, "high": 1,
    "p2": 2, "medium": 2, "major": 2,
    "p3": 3, "low": 3, "minor": 3,
    "p4": 4, "lowest": 4, "trivial": 4,
}

_GH_API_VERSION = "2022-11-28"


def _gh_api(
    method: str, url: str, gh_token: str, payload: dict | None = None, timeout: float | None = None,
) -> tuple[int, str]:
    """Make a GitHub REST API request. Returns (http_code, response_body).

    *timeout* (seconds) bounds the request; a timeout raises TimeoutError /
    URLError (both OSError). None keeps urlopen's default (no explicit limit).
    """
    body = json.dumps(payload).encode() if payload else None
    urlopen_kwargs = {} if timeout is None else {"timeout": timeout}

    req = Request(url, data=body, method=method)
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("Authorization", f"Bearer {gh_token}")
    req.add_header("X-GitHub-Api-Version", _GH_API_VERSION)
    if body:
        req.add_header("Content-Type", "application/json; charset=utf-8")

    try:
        with urlopen(req, **urlopen_kwargs) as resp:
            return resp.getcode(), resp.read().decode()
    except HTTPError as exc:
        return exc.code, exc.read().decode() if exc.fp else str(exc)


# Upper bound (seconds) for every read of a PR (_fetch_pr), so a stalled GitHub
# request makes the caller fall back instead of hanging the sync job.
_PR_LOOKUP_TIMEOUT = 15

def _fetch_pr(owner_repo: str, pr_number: int, gh_token: str, timeout: float = _PR_LOOKUP_TIMEOUT) -> dict | None:
    """Return the PR object from ``GET /repos/{owner_repo}/pulls/{pr_number}``.

    Returns None, after printing the reason, when the request fails: an HTTP
    error, a network error or timeout, or a body that is not a JSON object.
    """
    url = f"https://api.github.com/repos/{owner_repo}/pulls/{pr_number}"
    try:
        code, body = _gh_api("GET", url, gh_token, timeout=timeout)
        data = json.loads(body) if code == 200 else None
        reason = f"HTTP {code}" if code != 200 else "the response is not a JSON object"
    except (OSError, ValueError) as exc:  # URLError/TimeoutError are OSError; JSONDecodeError a ValueError
        data, reason = None, str(exc)
    if isinstance(data, dict):
        return data
    print(f"Warning: could not fetch PR #{pr_number} ({reason}).")
    return None


def fetch_pr(owner_repo: str, pr_number: int, gh_token: str) -> dict | None:
    """Read a PR once, to hand to several get_pr_* getters as their *pr* argument.

    A caller that needs more than one field of the same PR reads it here and
    passes the result to each getter, so the PR is fetched only once. A failed
    read (None) is passed on as is, and each getter applies its own fallback.
    """
    return _fetch_pr(owner_repo, pr_number, gh_token)


# Bound on the issue-event pages get_last_label_action reads (100 events each).
_LABEL_EVENT_MAX_PAGES = 20


def get_last_label_action(owner_repo: str, pr_number: int, label: str, gh_token: str) -> str | None:
    """Return the last "labeled" / "unlabeled" event of *label* on the PR (RELENG-1292).

    Reads ``GET /repos/{owner_repo}/issues/{pr_number}/events``, oldest first.
    Returns "" when the PR has no event for *label*, and None, after printing
    the reason, when a page can't be read or the PR has more events than the
    pages read, so the caller can fail closed.
    """
    last = ""
    for page in range(1, _LABEL_EVENT_MAX_PAGES + 1):
        url = (f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}/events"
               f"?per_page=100&page={page}")
        try:
            code, body = _gh_api("GET", url, gh_token, timeout=_PR_LOOKUP_TIMEOUT)
            events = json.loads(body) if code == 200 else None
            reason = f"HTTP {code}" if code != 200 else "the response is not a JSON list"
        except (OSError, ValueError) as exc:  # URLError/TimeoutError are OSError; JSONDecodeError a ValueError
            events, reason = None, str(exc)
        if not isinstance(events, list):
            print(f"Warning: could not read the events of PR #{pr_number} (page {page}: {reason}).")
            return None
        for event in events:
            if (isinstance(event, dict) and event.get("event") in ("labeled", "unlabeled")
                    and (event.get("label") or {}).get("name") == label):
                last = event["event"]
        if len(events) < 100:
            return last
    print(f"Warning: PR #{pr_number} has more than {_LABEL_EVENT_MAX_PAGES * 100} events; not reading further.")
    return None


def get_pr_base_ref(owner_repo: str, pr_number: int, gh_token: str, pr: object = _PR_NOT_READ) -> str:
    """Return the PR's base branch from the GitHub API, or "" if it can't be read (PM-365).

    *pr* is the PR as read by fetch_pr; by default it is read here.
    """
    if pr is _PR_NOT_READ:
        pr = _fetch_pr(owner_repo, pr_number, gh_token)
    base = (pr or {}).get("base")
    ref = base.get("ref") if isinstance(base, dict) else None
    return ref if isinstance(ref, str) else ""


def get_pr_is_draft(
    owner_repo: str, pr_number: int, gh_token: str, fallback: bool | None, pr: object = _PR_NOT_READ,
) -> bool:
    """Return the PR's current draft state from the GitHub API (PM-335).

    The event payload's ``draft`` value is the state at the moment the event
    fired, so a delayed or re-run job can see a stale value. Reading the PR when
    the job runs avoids that.

    If the lookup fails for any reason (see _fetch_pr, or a missing / non-bool
    ``draft`` field), *fallback* is returned: the event payload's value
    (PR_DRAFT), or None when the caller did not provide PR_DRAFT, in which case
    the PR is treated as not a draft. A GitHub hiccup never blocks the sync.

    *pr* is the PR as read by fetch_pr; by default it is read here.
    """
    if pr is _PR_NOT_READ:
        pr = _fetch_pr(owner_repo, pr_number, gh_token)
    draft = pr.get("draft") if pr is not None else None

    if not isinstance(draft, bool):
        if pr is not None:
            print(f"Warning: unexpected 'draft' value {draft!r} for PR #{pr_number}.")
        if fallback is None:
            print(f"Could not read the draft state of PR #{pr_number} and PR_DRAFT was not "
                  "provided: treating the PR as not a draft.")
            return False
        print(f"Could not read the draft state of PR #{pr_number}: "
              f"using the event payload's draft={fallback}.")
        return fallback

    if fallback is None:
        print(f"PR #{pr_number} current draft state: {draft} (PR_DRAFT not provided).")
    elif draft != fallback:
        print(f"PR #{pr_number} draft state differs from the event payload: "
              f"payload={fallback}, current={draft}. Using the current state.")
    return draft


def get_pr_requested_reviewers(
    owner_repo: str, pr_number: int, gh_token: str, pr: object = _PR_NOT_READ,
) -> list[str] | None:
    """Return the reviewers (user logins and team slugs) currently requested on a PR.

    Reads the PR from the API rather than the event payload, so the result is
    the state at the time the sync runs, not at the time the event fired.
    Returns None when the PR cannot be read; the caller decides what to do.
    *pr* is the PR as read by fetch_pr; by default it is read here.
    """
    if pr is _PR_NOT_READ:
        pr = _fetch_pr(owner_repo, pr_number, gh_token)
    if pr is None:
        return None
    users = [u.get("login", "") for u in pr.get("requested_reviewers") or []]
    teams = [t.get("slug", "") for t in pr.get("requested_teams") or []]
    return [r for r in users + teams if r]


def get_pr_people(
    owner_repo: str, pr_number: int, gh_token: str, pr: object = _PR_NOT_READ,
) -> tuple[str, list[str]]:
    """Return the PR's author login and its assignees' logins (PM-366).

    Used to name them in the comments the sync adds to Jira. Returns ("", [])
    when the PR cannot be read: the comment is then written without them,
    so a GitHub hiccup never blocks it.
    *pr* is the PR as read by fetch_pr; by default it is read here.
    """
    if pr is _PR_NOT_READ:
        pr = _fetch_pr(owner_repo, pr_number, gh_token)
    if not isinstance(pr, dict):
        print(f"Could not read the author and assignees of PR #{pr_number}; "
              "the Jira comment will not name them.")
        return "", []
    user = pr.get("user")
    author = user.get("login") if isinstance(user, dict) else None
    assignees = [a.get("login") for a in pr.get("assignees") or [] if isinstance(a, dict)]
    return (author if isinstance(author, str) else "",
            [a for a in assignees if isinstance(a, str) and a])


def _compute_labels(labels_csv: str, details_csv: str, new_priority_label: str) -> list[str]:
    """Compute the final list of labels to apply to a PR.

    1. Parse details_csv to derive the best Jira priority (P*) and area/* labels.
    2. If the triggering event label is P0..P4 it overrides the Jira priority.
    3. Append area/* labels.
    4. Append symptom/* labels.

    Note: Jira labels (from labels_csv) are intentionally NOT synced back
    to the PR (PM-304).  Only structured fields (priority, scylla_components,
    symptoms) produce PR labels.
    """
    # Jira labels are intentionally not synced to the PR (PM-304).
    # Start with an empty label list; only structured Jira fields
    # (priority, scylla_components, symptoms) produce PR labels.
    labels: list[str] = []

    # Parse details CSV for priority + scylla_components
    best_rank = None
    area_labels: list[str] = []
    area_seen: set[str] = set()
    symptom_labels: list[str] = []
    symptom_seen: set[str] = set()

    stripped_csv = details_csv.strip()
    if stripped_csv:
        reader = csv.DictReader(io.StringIO(stripped_csv))
        for row in reader:
            prio = (row.get("priority") or "").strip()
            if prio:
                rank = _PRIORITY_RANK_MAP.get(prio.lower())
                if rank is not None:
                    if best_rank is None or rank < best_rank:
                        best_rank = rank

            comp_raw = (row.get("scylla_components") or "").strip()
            if comp_raw:
                for part in comp_raw.split(";"):
                    comp = part.strip()
                    if not comp:
                        continue
                    safe = re.sub(r"\s+", "_", comp)
                    label = f"area/{safe}"
                    if label not in area_seen:
                        area_seen.add(label)
                        area_labels.append(label)

            symp_raw = (row.get("symptoms") or "").strip()
            if symp_raw:
                for part in symp_raw.split(";"):
                    symp = part.strip()
                    if not symp:
                        continue
                    safe = re.sub(r"\s+", "_", symp)
                    label = f"symptom/{safe}"
                    if label not in symptom_seen:
                        symptom_seen.add(label)
                        symptom_labels.append(label)

    # 4) Decide P* label
    priority_label = None
    if best_rank is not None:
        priority_label = f"P{best_rank}"

    new_p = (new_priority_label or "").strip()
    if new_p and re.match(r"(?i)^P[0-4]$", new_p):
        print(f"Overriding Jira priority with PR-added label: {new_p}")
        priority_label = new_p.upper()

    if priority_label:
        print(f"Effective priority label: {priority_label}")
        if priority_label not in labels:
            labels.insert(0, priority_label)
    else:
        print("No effective P* priority (from Jira or event); not adding P* label.")

    # 5) Append area/* labels
    for area in area_labels:
        if area not in labels:
            labels.append(area)

    # 6) Append symptom/* labels
    for symp in symptom_labels:
        if symp not in labels:
            labels.append(symp)

    print(f"Final labels to apply: {labels}")
    return labels


def _remove_stale_priority_labels(
    owner_repo: str,
    pr_number: int,
    desired_labels: list[str],
    gh_token: str,
) -> None:
    """Remove P0-P4 labels from a PR that are not in the desired set."""
    issue_api = f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}"

    desired_p = {lb for lb in desired_labels if re.match(r"^P[0-4]$", lb)}
    if not desired_p:
        print("No desired P* labels computed; keeping existing P* labels unchanged.")
        return

    print(f"Fetching existing labels for PR #{pr_number}...")
    code, body = _gh_api("GET", f"{issue_api}/labels", gh_token)
    if code != 200:
        print(f"Warning: failed to fetch existing labels (HTTP {code})")
        return

    existing = {item["name"] for item in json.loads(body)}
    existing_p = {lb for lb in existing if re.match(r"^P[0-4]$", lb)}

    for p in sorted(existing_p):
        if p in desired_p:
            print(f"Keeping existing priority label: {p} (also desired)")
        else:
            print(f"Removing existing priority label not desired anymore: {p}")
            del_code, _ = _gh_api("DELETE", f"{issue_api}/labels/{p}", gh_token)
            print(f"Delete {p} -> HTTP {del_code}")


def apply_jira_labels_to_pr(
    pr_number: int,
    labels_csv: str,
    details_csv: str,
    new_priority_label: str,
    owner_repo: str,
    gh_token: str,
) -> None:
    """Apply Jira-derived labels to a GitHub PR.

    Replicates the logic of apply_labels_to_pr.yml in pure Python.

    1. Compute the final label set (priority, area/*, plain labels).
    2. Remove stale P0-P4 labels from the PR.
    3. Add each computed label to the PR via the GitHub API.
    """
    if not owner_repo:
        print("Error: owner_repo is not set or empty.")
        sys.exit(1)

    if not gh_token:
        print("Error: gh_token is not set or empty.")
        sys.exit(1)

    print("======================================================")
    print(" Apply Labels to PR -- Input Parameters")
    print("======================================================")
    print(f"PR Number:       {pr_number}")
    print(f"labels_csv:      {labels_csv}")
    print(f"NEW_PRIORITY_LABEL (from event): {new_priority_label or '<none>'}")
    print("details_csv (first 5 lines):")
    print("------------------------------------------------------")
    for i, line in enumerate(details_csv.splitlines()):
        print(line)
        if i >= 4:
            break
    print("------------------------------------------------------\n")

    labels = _compute_labels(labels_csv, details_csv, new_priority_label)

    if not labels:
        print("No labels to apply. Skipping.")
        return

    _remove_stale_priority_labels(owner_repo, pr_number, labels, gh_token)

    issue_api = f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}/labels"

    ok = 0
    failed = 0
    for lb in labels:
        lb = lb.strip()
        if not lb:
            continue

        print("----------------------------------------")
        print(f"Applying label: '{lb}'")

        code, body_text = _gh_api("POST", issue_api, gh_token, {"labels": [lb]})

        if code in (200, 201):
            print(f"Result: success (HTTP {code}).")
            ok += 1
        else:
            print(f"Result: failed (HTTP {code}). Body (first 200 chars):")
            print(body_text[:200])
            failed += 1

    print(f"Summary: ok={ok} failed={failed}")


# ---------------------------------------------------------------------------
# jira_status_transition
# ---------------------------------------------------------------------------

# "Ready for Merge" was dropped from the workflow (PM-334).
_WORKING_STATES = {"in progress", "in review"}
# "Done" is kept so issues closed before the rename are still recognised.
_CLOSED_STATES = {"merged", "done", "won't fix", "duplicate"}


def _jira_post(url: str, payload: dict, jira_auth: str) -> tuple[int, str]:
    """POST JSON to a Jira REST endpoint. Returns (http_code, response_body)."""
    encoded_auth = base64.b64encode(jira_auth.encode()).decode()
    body = json.dumps(payload).encode()

    req = Request(url, data=body, method="POST")
    req.add_header("Accept", "application/json")
    req.add_header("Content-Type", "application/json")
    req.add_header("Authorization", f"Basic {encoded_auth}")

    try:
        with urlopen(req) as resp:
            return resp.getcode(), resp.read().decode()
    except HTTPError as exc:
        return exc.code, exc.read().decode() if exc.fp else str(exc)
    except URLError as exc:
        print(f"Warning: network error - {exc}")
        return 0, str(exc)


def _plan_transitions(
    details_csv: str, transition_name: str,
) -> tuple[list[tuple[str, str, str, str]], list[tuple[str, str]], list[tuple[str, str]]]:
    """Parse the details CSV and categorize issues.

    Returns (to_transition, already_ok, done_issues).
    Each to_transition item is (key, current_status, start_date, due_date).
    Each already_ok / done_issues item is (key, current_status).
    """
    to_transition: list[tuple[str, str, str, str]] = []
    already_ok: list[tuple[str, str]] = []
    done_issues: list[tuple[str, str]] = []

    stripped = details_csv.strip()
    if not stripped:
        return to_transition, already_ok, done_issues

    reader = csv.DictReader(io.StringIO(stripped))
    fieldmap = {(h or "").strip().lower(): h for h in reader.fieldnames or []}

    def get(row: dict, name: str) -> str:
        h = fieldmap.get(name.lower())
        return (row.get(h) or "").strip() if h else ""

    for row in reader:
        key = get(row, "key")
        status = get(row, "status")
        start_dt = get(row, "startdate") or get(row, "startDate")
        due_dt = get(row, "duedate") or get(row, "dueDate")
        if not key:
            continue

        if status.lower() == transition_name.lower():
            already_ok.append((key, status))
        elif status.lower() in _CLOSED_STATES:
            done_issues.append((key, status))
        else:
            to_transition.append((key, status, start_dt, due_dt))

    return to_transition, already_ok, done_issues

def _set_date_field(key: str, field_id: str, field_label: str, jira_auth: str) -> None:
    """Set a date field on a Jira issue to today's date (UTC)."""
    today = date.today().isoformat()
    print(f"Setting {field_label} to {today} for {key} (field: {field_id})")
    payload = {"fields": {field_id: today}}
    code, body_text = _jira_put(f"{JIRA_API_URL}/rest/api/3/issue/{key}", payload, jira_auth)
    if code not in (200, 204):
        print(f"Warning: Failed to set {field_label} for {key} (HTTP {code})")
        print(body_text[:200])
    time.sleep(0.2)


def _get_issue_status_name(key: str, jira_auth: str) -> str:
    """Return the live status name of *key*, or "" if it cannot be read."""
    data = _jira_get(f"{JIRA_API_URL}/rest/api/3/issue/{key}?fields=status", jira_auth)
    if not isinstance(data, dict):
        return ""
    status = (data.get("fields") or {}).get("status") or {}
    return (status.get("name") or "").strip()


def _post_transition(key: str, transition_id: str, jira_auth: str) -> tuple[int, str]:
    """POST a single status transition for *key*. Returns (http_code, body)."""
    url = f"{JIRA_API_URL}/rest/api/3/issue/{key}/transitions"
    payload = {"transition": {"id": transition_id}}
    return _jira_post(url, payload, jira_auth)


def jira_status_transition(
    details_csv: str,
    transition_name: str,
    transition_id: str,
    jira_auth: str,
) -> list[str]:
    """Transition Jira issues to a target status.

    Returns the keys that were transitioned successfully (to the target or its
    fallback).

    Replicates the logic of jira_transition.yml in pure Python.

    1. Parse the details CSV and categorize issues.
    2. For issues moving to a working state, set start date if empty.
    3. For issues moving to a closed state, set due date if empty.
    4. POST the transition for each issue that needs it.
    5. If the transition is rejected and a backward-compatible fallback is
       registered for it, retry once with the fallback (PM-359).
    """
    if not details_csv:
        print("Error: details_csv is not set or empty.")
        sys.exit(1)

    if not transition_name:
        print("Error: transition_name is not set or empty.")
        sys.exit(1)

    if not transition_id:
        print("Error: transition_id is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: jira_auth is not set or empty.")
        sys.exit(1)

    print("======================================================")
    print(" Jira Status Transition -- Input Parameters")
    print("======================================================")
    print(f"Transition name: {transition_name}")
    print(f"Transition ID:   {transition_id}")
    print("details_csv (first 5 lines):")
    print("------------------------------------------------------")
    for i, line in enumerate(details_csv.splitlines()):
        print(line)
        if i >= 4:
            break
    print("------------------------------------------------------\n")

    to_transition, already_ok, done_issues = _plan_transitions(details_csv, transition_name)

    print(f"Target status:           {transition_name}")
    print(f"Issues already at target: {len(already_ok)}")
    print(f"Issues in closed state:   {len(done_issues)}")
    print(f"Issues to transition:     {len(to_transition)}")

    if already_ok:
        print("----- Already OK (up to 10) -----")
        for key, status in already_ok[:10]:
            print(f"  {key} ({status})")

    if done_issues:
        print("----- Done / closed issues (up to 10) -----")
        for key, status in done_issues[:10]:
            print(f"  {key} ({status})")

    if not to_transition:
        print("No issues require transition. Done.")
        return []

    target_lower = transition_name.lower()
    is_working = target_lower in _WORKING_STATES
    is_closed = target_lower in _CLOSED_STATES

    fallback = _TRANSITION_FALLBACKS.get(transition_id)
    if fallback:
        print(f"Fallback target if '{transition_name}' is rejected: "
              f"'{fallback[0]}' (id={fallback[1]})")

    ok = 0
    failed = 0
    skipped = 0
    fell_back = 0
    transitioned: list[str] = []

    for key, current_status, start_dt, due_dt in to_transition:
        # Guard: do not regress issues that are further along in the workflow
        _FORBIDDEN_TRANSITIONS = {
            ('in review', 'in progress'),
            ('merged', 'merged'),
            ('done', 'done'),
        }
        if (current_status.lower(), target_lower) in _FORBIDDEN_TRANSITIONS:
            print(f"SKIP {key}: refusing to move from '{current_status}' to '{transition_name}'")
            skipped += 1
            continue
        print(f"Transitioning {key} from '{current_status}' -> '{transition_name}' (id={transition_id})")

        # Set start date for working states if empty
        if is_working and (not start_dt or start_dt == "null"):
            _set_date_field(key, START_DATE_FIELD, "start date", jira_auth)

        # Set due date for closed states if empty
        if is_closed and (not due_dt or due_dt == "null"):
            _set_date_field(key, DUE_DATE_FIELD, "due date", jira_auth)

        # POST the transition
        code, body_text = _post_transition(key, transition_id, jira_auth)

        # Backward compatibility (PM-359): the target status may not exist in
        # this issue's workflow, in which case Jira rejects the transition id
        # with a 400. Retry once with the fallback target before giving up.
        # Only 400 triggers the retry: a network error (0), a permission error
        # (403) or a missing issue (404) are not fixed by another target, and
        # falling back on them would move issues to the wrong status.
        used_fallback = False
        if fallback and code == _TRANSITION_REJECTED_CODE:
            fb_name, fb_id = fallback
            print(f"'{transition_name}' is not valid for {key} ({code}); "
                  f"retrying with '{fb_name}' (id={fb_id})")
            fb_code, fb_body = _post_transition(key, fb_id, jira_auth)
            if fb_code in (200, 204, 404):
                code, body_text, used_fallback = fb_code, fb_body, True
            else:
                print(f"Fallback '{fb_name}' also failed for {key} ({fb_code}). "
                      f"Reporting the original '{transition_name}' failure.")
            time.sleep(0.2)

        target_used = fallback[0] if used_fallback else transition_name

        # Another sync run for the same PR (e.g. review_requested and
        # ready_for_review fired together) may have moved the issue after our
        # details_csv snapshot was taken; Jira then rejects the transition
        # with a 400. Re-read the live status and accept it if it is already
        # the target (or its fallback).
        if code == _TRANSITION_REJECTED_CODE:
            live = _get_issue_status_name(key, jira_auth)
            accepted = {transition_name.lower()}
            if fallback:
                accepted.add(fallback[0].lower())
            if live and live.lower() in accepted:
                print(f"SKIP {key}: already in '{live}' (moved by a concurrent run)")
                skipped += 1
                time.sleep(0.2)
                continue

        if code in (200, 204):
            print(f"OK {key} ({code}) -> {target_used}")
            ok += 1
            transitioned.append(key)
            if used_fallback:
                fell_back += 1
        elif code == 404:
            print(f"SKIP {key} ({code}) issue not found or no permission. Continuing.")
            skipped += 1
        else:
            print(f"FAIL {key} ({code}) First 400 chars:")
            print(body_text[:400])
            failed += 1

        time.sleep(0.2)

    print(f"Summary: ok={ok} skipped={skipped} failed={failed} fell_back={fell_back}")
    if fell_back > 0:
        print(f"NOTE: {fell_back} issue(s) moved to '{fallback[0]}' because "
              f"'{transition_name}' is not available in their workflow.")
    if failed > 0:
        record_sync_failure(f"{failed} transition(s) to '{transition_name}' failed")
    return transitioned


# ---------------------------------------------------------------------------
# add_comment_to_jira
# ---------------------------------------------------------------------------


def _github_user_url(login: str) -> str:
    """Return the GitHub page of *login*; an app's bot account lives under /apps/."""
    if login.endswith("[bot]"):
        return f"https://github.com/apps/{login.removesuffix('[bot]')}"
    return f"https://github.com/{login}"


def _adf_people(author: str, assignees: list[str] | tuple[str, ...]) -> list[dict]:
    """ADF text nodes ". Author: @a. Assignees: @b, @c." naming a PR's people (PM-366).

    Each login links to its GitHub page. A missing author or an empty assignee
    list leaves its part out; with neither, no nodes are returned. Repeated
    assignees are listed once.
    """
    def user(login: str) -> dict:
        return {"type": "text", "text": f"@{login}",
                "marks": [{"type": "link", "attrs": {"href": _github_user_url(login)}}]}

    nodes: list[dict] = []
    if author:
        nodes += [{"type": "text", "text": ". Author: "}, user(author)]
    names = [a for a in dict.fromkeys(assignees) if a]
    if names:
        nodes.append({"type": "text", "text": ". Assignees: " if len(names) > 1 else ". Assignee: "})
        for i, login in enumerate(names):
            if i:
                nodes.append({"type": "text", "text": ", "})
            nodes.append(user(login))
    if nodes:
        nodes.append({"type": "text", "text": "."})
    return nodes


def _build_adf_comment(
    comment: str, link_text: str, link_url: str,
    author: str = "", assignees: list[str] | tuple[str, ...] = (),
) -> dict:
    """Build an Atlassian Document Format (ADF) comment payload.

    If *link_text* and *link_url* are provided the comment text is followed
    by a clickable link.  Otherwise the comment is rendered as plain text.
    *author* and *assignees* (GitHub logins) are named after it (PM-366).
    """
    if link_text and link_url:
        content = [
            {"type": "text", "text": comment},
            {
                "type": "text",
                "text": link_text,
                "marks": [
                    {"type": "link", "attrs": {"href": link_url}}
                ],
            },
        ]
    else:
        content = [{"type": "text", "text": comment}]
    people = _adf_people(author, assignees)
    if people and not (link_text and link_url):
        # The text alone ends with the space or ": " that preceded the link.
        content = [{"type": "text", "text": comment.rstrip(" :")}]
    if people and content[-1]["text"].rstrip().endswith((".", "!", "?")):
        # A title that ends a sentence already has its stop: no "..".
        people[0] = {**people[0], "text": people[0]["text"].removeprefix(".")}
    content += people

    return {
        "body": {
            "type": "doc",
            "version": 1,
            "content": [
                {"type": "paragraph", "content": content}
            ],
        }
    }


def add_comment_to_jira(
    jira_keys_json: str,
    comment: str,
    jira_auth: str,
    link_text: str = "",
    link_url: str = "",
    author: str = "",
    assignees: list[str] | tuple[str, ...] = (),
) -> None:
    """Add a comment to one or more Jira issues.

    Replicates the logic of add_comment_to_jira.yml in pure Python.

    Parameters
    ----------
    jira_keys_json : str
        JSON array of Jira issue keys, e.g. '["STAG-1","STAG-2"]'.
    comment : str
        The comment text (prefix before an optional link).
    jira_auth : str
        Jira auth credential "email:api_token".
    link_text : str, optional
        Display text for a clickable link appended to the comment.
    link_url : str, optional
        URL for the clickable link.
    author : str, optional
        GitHub login of the PR's author, named after the link (PM-366).
    assignees : list of str, optional
        GitHub logins of the PR's assignees, named after the author (PM-366).
    """
    print(f"jira_keys_json={jira_keys_json}")

    if not jira_auth:
        print("Error: jira_auth is not set or empty.")
        sys.exit(1)

    keys = _parse_jira_keys_json(jira_keys_json)
    if not keys:
        print("No Jira keys to comment on.")
        return

    if not comment:
        print("Comment text is empty; nothing to do.")
        return

    payload = _build_adf_comment(comment, link_text, link_url, author, assignees)

    print(f"Adding comment to {len(keys)} issue(s)")
    print(f"Comment: {comment}")
    if link_text:
        print(f"Link text: {link_text}")
    if link_url:
        print(f"Link URL: {link_url}")
    if author:
        print(f"Author: {author}")
    if assignees:
        print(f"Assignees: {', '.join(assignees)}")

    ok = 0
    skipped = 0
    failed = 0

    for key in keys:
        url = f"{JIRA_API_URL}/rest/api/3/issue/{key}/comment"
        print(f"Posting comment on {key} ...")

        code, body_text = _jira_post(url, payload, jira_auth)

        if code in (200, 201):
            print(f"OK {key} ({code})")
            ok += 1
        elif code == 404:
            print(f"SKIP {key} ({code}) issue not found or no permission. Continuing.")
            skipped += 1
        else:
            print(f"FAIL {key} ({code}) First 400 chars:")
            print(body_text[:400])
            failed += 1

        time.sleep(0.2)

    print(f"Summary: ok={ok} skipped={skipped} failed={failed}")
    if failed > 0:
        record_sync_failure(f"{failed} comment(s) failed")


def _normalize_url(url: str) -> str:
    """Normalize URL for stable comparisons."""
    if not url:
        return ""
    return url.strip().rstrip("/")


def add_pr_weblink_to_jira(
    jira_keys_json: str,
    pr_title: str,
    pr_url: str,
    jira_auth: str,
) -> None:
    """Ensure each Jira issue has a remote link to the PR URL (idempotent)."""
    if not jira_auth:
        print("Error: jira_auth is not set or empty.")
        sys.exit(1)

    keys = _parse_jira_keys_json(jira_keys_json)
    if not keys:
        print("No Jira keys to sync web links for.")
        return

    normalized_pr_url = _normalize_url(pr_url)
    if not normalized_pr_url:
        print("PR URL is empty; skipping Jira web-link sync.")
        return

    stripped_title = pr_title.strip() if pr_title else ""
    link_title = stripped_title or normalized_pr_url
    payload = {
        "object": {
            "url": normalized_pr_url,
            "title": link_title,
        }
    }

    ok = 0
    skipped = 0
    failed = 0

    for key in keys:
        get_url = f"{JIRA_API_URL}/rest/api/3/issue/{key}/remotelink"
        print(f"Fetching existing remote links for {key} ...")
        existing = _jira_get(get_url, jira_auth)
        if existing is None:
            print(f"SKIP {key}: failed to fetch existing remote links.")
            skipped += 1
            continue
        if not isinstance(existing, list):
            print(f"SKIP {key}: unexpected remotelink response format.")
            skipped += 1
            continue

        has_pr_link = False
        for item in existing:
            if not isinstance(item, dict):
                continue
            obj = item.get("object")
            if not isinstance(obj, dict):
                continue
            existing_url = _normalize_url(obj.get("url", ""))
            if existing_url and existing_url == normalized_pr_url:
                has_pr_link = True
                break

        if has_pr_link:
            print(f"SKIP {key}: PR web link already exists.")
            skipped += 1
            continue

        post_url = f"{JIRA_API_URL}/rest/api/3/issue/{key}/remotelink"
        code, body_text = _jira_post(post_url, payload, jira_auth)
        if code in (200, 201):
            print(f"OK {key} ({code}) web link added.")
            ok += 1
        elif code == 404:
            print(f"SKIP {key} ({code}) issue not found or no permission. Continuing.")
            skipped += 1
        else:
            print(f"FAIL {key} ({code}) First 400 chars:")
            print(body_text[:400])
            failed += 1

        time.sleep(0.2)

    print(f"Web-link sync summary: ok={ok} skipped={skipped} failed={failed}")
    if failed > 0:
        print(f"WARNING: {failed} web-link update(s) failed. Continuing.")


def get_done_issue_keys(details_csv: str) -> set[str]:
    """Parse the details CSV and return issue keys whose status is in a closed/done state.

    This is used to skip writing "PR closed" comments on issues that are
    already resolved (PM-315).
    """
    done_keys: set[str] = set()
    stripped = details_csv.strip()
    if not stripped:
        return done_keys

    reader = csv.DictReader(io.StringIO(stripped))
    for row in reader:
        key = (row.get("key") or "").strip()
        status = (row.get("status") or "").strip()
        if key and status.lower() in _CLOSED_STATES:
            done_keys.add(key)

    return done_keys


# ---------------------------------------------------------------------------
# enforce_backport_fixes_reference (RELENG-175)
# ---------------------------------------------------------------------------


def _jira_issue_exists(issue_key: str, jira_auth: str) -> bool | None:
    """Return whether a Jira issue exists.

    True  - the issue exists (HTTP 200).
    False - the issue does not exist (HTTP 404).
    None  - existence could not be determined (no credentials, or a transient
            error); callers should fail open.
    """
    if not jira_auth:
        return None
    url = f"{JIRA_API_URL}/rest/api/3/issue/{issue_key}?fields=key"
    encoded = base64.b64encode(jira_auth.encode()).decode()
    req = Request(url)
    req.add_header("Accept", "application/json")
    req.add_header("Authorization", f"Basic {encoded}")
    try:
        with urlopen(req) as resp:
            return resp.getcode() == 200
    except HTTPError as exc:
        if exc.code == 404:
            return False
        print(f"Warning: Jira issue lookup for {issue_key} failed: {exc}")
        return None
    except URLError as exc:
        print(f"Warning: Jira issue lookup for {issue_key} failed: {exc}")
        return None


def _github_fixes_issue_numbers(pr_body: str, owner_repo: str) -> list[int]:
    """Return the issue numbers of 'Fixes' references to a GitHub issue in owner_repo.

    Uses the same pattern as scylladb's backport-pr-fixes-validation.yaml and
    pr-require-backport-label.yaml, so a reference those checks accept is
    accepted here too: "Fixes #123", "Fixes: <owner_repo>#123" and
    "Fixes: https://github.com/<owner_repo>/issues/123".
    """
    owner_repo = (owner_repo or "").strip()
    if not pr_body or not owner_repo:
        return []
    repo = re.escape(owner_repo)
    pattern = rf"Fixes:? (?:#|{repo}#|https://github\.com/{repo}/issues/)(\d+)"
    return [int(n) for n in dict.fromkeys(re.findall(pattern, pr_body))]


def _github_issue_exists(owner_repo: str, number: int, gh_token: str) -> bool | None:
    """Return whether issue #number exists in owner_repo.

    True  - the issue exists (HTTP 200).
    False - it does not exist, was deleted (HTTP 404 / 410), or is a pull
            request: the issues endpoint also answers 200 for PR numbers, so
            "Fixes #<PR number>" must not count as linking an issue.
    None  - existence could not be determined; callers should fail open.
    """
    if not gh_token:
        return None
    try:
        code, body = _gh_api(
            "GET", f"https://api.github.com/repos/{owner_repo}/issues/{number}", gh_token
        )
    except (URLError, OSError) as exc:
        print(f"Warning: GitHub issue lookup for {owner_repo}#{number} failed: {exc}")
        return None
    if code == 200:
        try:
            issue = json.loads(body)
        except ValueError:
            return True
        if isinstance(issue, dict) and "pull_request" in issue:
            print(f"{owner_repo}#{number} is a pull request, not an issue.")
            return False
        return True
    if code in (404, 410):
        return False
    print(f"Warning: GitHub issue lookup for {owner_repo}#{number} failed (HTTP {code}): {body[:200]}")
    return None


def _pr_body_links_existing_issue(
    pr_title: str,
    pr_body: str,
    jira_auth: str,
    owner_repo: str = "",
    gh_token: str = "",
) -> bool:
    """True if the PR body links a closing-keyword reference to an existing issue.

    Builds on extract_jira_keys (closing-keyword detection + project-prefix
    validation) and additionally confirms the referenced issue actually exists,
    so a valid project with a bogus issue number (e.g. SCYLLADB-9898758758) is
    rejected, not just an unknown project (e.g. AAA-123). If existence can not be
    confirmed for any candidate key (Jira unreachable), fail open and treat the
    reference as valid so a real PR is not penalised for a transient outage.

    A 'Fixes' reference to an existing GitHub issue in owner_repo is valid too:
    the backport accepts it (auto-backport-jira.py has_fixes_reference), so
    only accepting Jira keys here stripped the backport labels of PRs the
    backport would have handled fine.
    """
    owner_repo = (owner_repo or "").strip()

    def statuses():
        for number in _github_fixes_issue_numbers(pr_body, owner_repo):
            yield _github_issue_exists(owner_repo, number, gh_token)
        keys = extract_jira_keys(pr_title, pr_body, jira_auth)
        if keys != ["__NO_KEYS_FOUND__"]:
            for key in keys:
                yield _jira_issue_exists(key, jira_auth)

    # One existing reference is enough, so stop at the first confirmed one
    # instead of looking up every candidate.
    unknown = False
    for status in statuses():
        if status is True:
            return True
        if status is None:
            unknown = True
    # Existence could not be determined for some candidate (e.g. Jira/GitHub
    # unreachable or a non-404 error from the API): fail open so a transient
    # outage never blocks a PR whose reference may well be valid. Otherwise
    # there was no candidate, or every one was definitively absent.
    return unknown


def _build_pr_mentions(pr: dict) -> str:
    """Build a '@author @assignee...' prefix, de-duplicated and order-preserving.

    The author comes first, then assignees; dict.fromkeys removes duplicates
    while keeping first-seen order (the author is frequently also an assignee).
    """
    logins: list[str] = []
    author = (pr.get("user") or {}).get("login")
    if author:
        logins.append(author)
    for assignee in pr.get("assignees") or []:
        login = assignee.get("login")
        if login:
            logins.append(login)
    return " ".join(f"@{login}" for login in dict.fromkeys(logins))


def _enforcement_comment_present(owner_repo: str, pr_number: int, gh_token: str) -> bool:
    """Return True if the RELENG-175 enforcement comment is already on the PR.

    Adding several backport labels at once fires one 'labeled' event each, so the
    comment must be posted only once. A freshly-labeled PR has very few comments,
    so the first 100 are enough to spot a prior enforcement comment.
    """
    code, body = _gh_api(
        "GET",
        f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}/comments?per_page=100",
        gh_token,
    )
    if code != 200:
        print(f"Warning: could not read comments on PR #{pr_number} (HTTP {code})")
        return False
    return any(REQUIRED_FIXES_COMMENT in (c.get("body") or "") for c in json.loads(body))


def _remove_backport_labels(owner_repo: str, pr_number: int, gh_token: str) -> None:
    """Remove every backport/<release> label currently on the PR."""
    issue_api = f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}"
    code, body = _gh_api("GET", f"{issue_api}/labels", gh_token)
    if code != 200:
        print(f"Warning: could not list labels on PR #{pr_number} (HTTP {code})")
        return
    for label in json.loads(body):
        name = label.get("name", "")
        if not BACKPORT_LABEL_RE.match(name):
            continue
        del_code, del_body = _gh_api(
            "DELETE", f"{issue_api}/labels/{quote(name, safe='')}", gh_token
        )
        if del_code in (200, 204):
            print(f"Removed backport label '{name}' from PR #{pr_number}")
        else:
            print(f"Warning: failed to remove '{name}' (HTTP {del_code}): {del_body[:200]}")


def enforce_backport_fixes_reference(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    triggering_label: str,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
) -> bool:
    """Enforce a valid 'Fixes:' issue reference when a backport label is added (RELENG-175).

    When a ``backport/<release>`` label is added to a PR whose body does not link
    a valid issue, comment once - mentioning the author and assignee(s) - and
    remove every backport label, so the PR can not be backported until its body
    is fixed and the label re-added.

    "Valid" reuses extract_jira_keys (closing-keyword reference to a Jira key
    whose project prefix is a real ScyllaDB project) and additionally confirms
    the referenced issue actually exists, so both an unknown project (AAA-123)
    and a bogus issue number in a real project (SCYLLADB-9898758758) are
    rejected. A 'Fixes' reference to an existing GitHub issue in the same
    repository is valid as well. backport/none does not match BACKPORT_LABEL_RE
    and is therefore never enforced.

    The requirement only applies to the repositories in FIXES_ENFORCEMENT_REPOS
    (scylladb/scylladb); in every other repo a PR is backported as before, even
    without a Fixes: reference.

    Returns True when an enforcement action was taken (comment and/or label
    removal), False otherwise.
    """
    if not _fixes_enforcement_enabled(owner_repo):
        print(f"Repository '{owner_repo}' does not require a Fixes: reference for backports; nothing to enforce.")
        return False

    if not BACKPORT_LABEL_RE.match(triggering_label):
        print(f"Label '{triggering_label}' is not a backport/<release> label; nothing to enforce.")
        return False

    # Body-only scan: the requirement is about the PR body linking an issue, so
    # commit messages are intentionally not scanned here.
    if _pr_body_links_existing_issue(pr_title, pr_body, jira_auth, owner_repo, gh_token):
        print(f"PR #{pr_number} links a valid, existing issue; backport label '{triggering_label}' is allowed.")
        return False

    print(f"PR #{pr_number} body has no valid Fixes: reference; commenting and removing the backport label.")

    pr = _fetch_pr(owner_repo, pr_number, gh_token)
    if pr is None:
        print("Commenting without mentions.")
        pr = {}

    mentions = _build_pr_mentions(pr)
    message = required_fixes_comment(owner_repo)
    comment = f"{mentions}\n\n{message}" if mentions else message

    if _enforcement_comment_present(owner_repo, pr_number, gh_token):
        print(f"Enforcement comment already present on PR #{pr_number}; not commenting again.")
    else:
        c_code, c_body = _gh_api(
            "POST",
            f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}/comments",
            gh_token,
            {"body": comment},
        )
        if c_code in (200, 201):
            print(f"Posted enforcement comment on PR #{pr_number}")
        else:
            print(f"Warning: failed to comment on PR #{pr_number} (HTTP {c_code}): {c_body[:200]}")

    _remove_backport_labels(owner_repo, pr_number, gh_token)
    return True


def enforce_backport_fixes_on_body_change(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
) -> bool:
    """Re-check the Fixes: reference when the PR body changes (RELENG-81).

    enforce_backport_fixes_reference only runs on the 'labeled' event, so a PR
    that was labelled while its body linked a valid issue keeps the label even
    if the reference is later edited away - and the missing 'Fixes:' only
    surfaces when the backport runs, long after the merge.

    On 'opened'/'edited' this reads the backport/<release> labels currently on
    the PR and, when there is at least one, applies the same enforcement. PRs
    with no backport label (or only backport/none) are never asked for a Fixes:
    reference, so plain feature or cleanup PRs are unaffected.

    Like enforce_backport_fixes_reference, this only applies to the repositories
    in FIXES_ENFORCEMENT_REPOS.

    Returns True when an enforcement action was taken, False otherwise.
    """
    if not _fixes_enforcement_enabled(owner_repo):
        print(f"Repository '{owner_repo}' does not require a Fixes: reference for backports; skipping re-check.")
        return False

    code, body = _gh_api(
        "GET",
        f"https://api.github.com/repos/{owner_repo}/issues/{pr_number}/labels",
        gh_token,
    )
    if code != 200:
        print(f"Warning: could not list labels on PR #{pr_number} (HTTP {code}); skipping Fixes: re-check.")
        return False

    backport_labels = [
        name for name in (label.get("name", "") for label in json.loads(body))
        if BACKPORT_LABEL_RE.match(name)
    ]
    if not backport_labels:
        print(f"PR #{pr_number} carries no backport/<release> label; no Fixes: reference required.")
        return False

    print(f"PR #{pr_number} carries backport label(s) {backport_labels}; re-checking the Fixes: reference.")
    return enforce_backport_fixes_reference(
        pr_title, pr_body, pr_number, backport_labels[0],
        owner_repo, gh_token, jira_auth,
    )

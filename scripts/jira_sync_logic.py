#!/usr/bin/env python3
"""
jira_sync_logic.py - Top-level orchestrator and CLI dispatcher for Jira sync.

Contains manage_labeled_gh_event, manage_unlabeled_gh_event, manage_review_gh_event (orchestration functions),
debug_sync_context, the ACTION_DISPATCH table, and main().

All helpers, constants, and individual action implementations live in
jira_sync_modules.py.
"""

import json
import os
import re
import sys
import argparse
from collections.abc import Callable

from jira_sync_modules import (
    merged_transition_target,
    resolve_merged_target,
    fetch_pr,
    extract_jira_keys,
    add_label_to_jira_issue,
    extract_jira_issue_details,
    get_pr_requested_reviewers,
    get_pr_people,
    apply_jira_labels_to_pr,
    jira_status_transition,
    add_comment_to_jira,
    add_pr_weblink_to_jira,
    remove_label_from_jira_issue,
    get_done_issue_keys,
    enforce_backport_fixes_reference,
    enforce_backport_fixes_on_body_change,
    get_sync_failures,
    get_pr_is_draft,
    get_last_label_action,
    BACKPORT_LABEL_RE,
)

# Sentinel value returned by extract_jira_keys when no keys are found.
_NO_KEYS = '["__NO_KEYS_FOUND__"]'

# Title prefix of a backport PR, e.g. "[Backport 2026.1] ...", "[Backport manager-3.4] ..."
# or "[Backport perf-v15] ..." (RELENG-464); same versions as auto-backport-jira.py.
_BACKPORT_TITLE_RE = re.compile(r'\[Backport (?:manager-\d+\.\d+|perf-v\d+|\d+\.\d+)\]')

# Labels that should be ignored by the labeled/unlabeled event handlers.
# When a PR label event fires for one of these labels the automation
# skips all Jira sync steps and exits early.
_EXCLUDED_LABELS: tuple[str, ...] = (
    "status/ci_in_progress",
    "backport/",
)

def _is_excluded_label(label: str) -> bool:
    """Return True if *label* should be excluded from Jira sync."""
    return label.startswith(_EXCLUDED_LABELS)

# A promoted-to-<branch> label closes the linked issues: the change landed on <branch>.
_PROMOTED_LABEL_PREFIX = "promoted-to-"

def manage_labeled_gh_event(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    triggering_label: str,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
) -> None:
    """Orchestrate every label-sync step in a single invocation.

    Replicates the full job graph of main_jira_sync_add_label.yml:

      1.  extract_jira_keys
      2.  add_label_to_jira_issue  (triggering label)
      3.  if label is status/release_blocker  -> also add P0
      4.  extract_jira_issue_details
      5.  apply_jira_labels_to_pr
      6.  if label starts with promoted-to-:
            a. add comment, naming the PR's author and assignees (PM-366)
            b. transition to Merged (falls back to Done
               for issues whose workflow has no "Merged" -- PM-359);
               promoted-to-master in scylladb/scylladb goes to Done (PM-365)
    """
    print("=" * 60)
    print(" manage_labeled_gh_event  input parameters")
    print("=" * 60)
    print(f"  pr_title         = {pr_title!r}")
    print(f"  pr_body          = {pr_body!r}")
    print(f"  pr_event         = {os.environ.get('CALLER_ACTION', 'N/A')!r}")
    print(f"  pr_number        = {pr_number!r}")
    print(f"  triggering_label = {triggering_label!r}")
    print(f"  owner_repo       = {owner_repo!r}")

    # --- Enforce a valid Fixes: reference on backport labels ---
    # backport/<release> labels are excluded from Jira sync (below), but when one
    # is added we first require the PR body to link a valid issue. If it does not,
    # this comments and strips the backport label(s); either way no Jira sync runs.
    if BACKPORT_LABEL_RE.match(triggering_label):
        print(f"Backport label '{triggering_label}' added: requiring a valid Fixes: reference in the PR body.")
        enforce_backport_fixes_reference(
            pr_title, pr_body, pr_number, triggering_label,
            owner_repo, gh_token, jira_auth,
        )
        return
    
    # --- Early exit: excluded labels ---
    if _is_excluded_label(triggering_label):
        print(f"SKIPPED: triggering_label '{triggering_label}' is in the exclusion list. "
              "No Jira sync will be performed.")
        return

    # --- Step 1: extract jira keys ---
    print("=" * 60)
    print(" Step 1 / extract_jira_keys")
    print("=" * 60)
    # For backport PRs with promoted-to-* labels, only extract keys from the PR body
    # (not commit messages). Backport PR bodies contain the correct sub-task key
    # (e.g., "Fixes: SCYLLADB-1171"), but the cherry-picked commits still reference
    # the parent issue (e.g., "Fixes: SCYLLADB-1114"). Scanning commits would cause
    # the parent issue to be incorrectly transitioned to Done. (RELENG-464)
    _is_backport_pr = bool(_BACKPORT_TITLE_RE.match(pr_title))
    if _is_backport_pr and triggering_label.startswith(_PROMOTED_LABEL_PREFIX):
        print("Backport PR with promoted-to-* label: scanning PR body only (skipping commit messages)")
        keys = extract_jira_keys(pr_title, pr_body, jira_auth)
    else:
        keys = extract_jira_keys(pr_title, pr_body, jira_auth,
                                 owner_repo=owner_repo,
                                 pr_number=pr_number,
                                 gh_token=gh_token)
    jira_keys_json = json.dumps(keys)
    print(f"jira-keys-json={jira_keys_json}")

    if jira_keys_json == _NO_KEYS:
        print("No Jira keys found. Nothing to do.")
        return

    # --- Step 1b: ensure PR URL is linked on Jira issues ---
    print("\n" + "=" * 60)
    print(" Step 1b / add_pr_weblink_to_jira")
    print("=" * 60)
    pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
    add_pr_weblink_to_jira(jira_keys_json, pr_title, pr_url, jira_auth)

    # --- Step 2: add the triggering label ---
    print("\n" + "=" * 60)
    print(" Step 2 / add_label_to_jira_issue")
    print("=" * 60)
    not_found = add_label_to_jira_issue(jira_keys_json, triggering_label, jira_auth)

    # Remove issues that were not found (404) from all subsequent steps
    if not_found:
        keys = [k for k in keys if k not in not_found]
        jira_keys_json = json.dumps(keys)
        print(f"Filtered jira-keys-json (removed {len(not_found)} not-found): {jira_keys_json}")
        if not keys:
            print("All Jira keys were not found. Nothing more to do.")
            return

    # --- Step 3: add P0 when status/release_blocker ---
    print("\n" + "=" * 60)
    print(" Step 3 / add P0 (release_blocker)")
    print("=" * 60)
    if triggering_label == "status/release_blocker":
        add_label_to_jira_issue(jira_keys_json, "P0", jira_auth)
    else:
        print(f"SKIPPED: triggering_label is '{triggering_label}', not 'status/release_blocker'")

    # --- Step 4: extract issue details ---
    print("\n" + "=" * 60)
    print(" Step 4 / extract_jira_issue_details")
    print("=" * 60)
    csv_content, labels_csv, details_not_found = extract_jira_issue_details(jira_keys_json, jira_auth)

    if details_not_found:
        keys = [k for k in keys if k not in details_not_found]
        jira_keys_json = json.dumps(keys)
        print(f"Filtered jira-keys-json after details (removed {len(details_not_found)} not-found): {jira_keys_json}")
        if not keys:
            print("All Jira keys were not found. Nothing more to do.")
            return

    # --- Step 5: apply labels to PR ---
    print("\n" + "=" * 60)
    print(" Step 5 / apply_jira_labels_to_pr")
    print("=" * 60)
    apply_jira_labels_to_pr(
        pr_number, labels_csv, csv_content, triggering_label, owner_repo, gh_token,
    )

    # --- Step 6: promoted-to-* label ---
    print("\n" + "=" * 60)
    print(" Step 6a / add_comment_to_jira (promoted-to-*)")
    print("=" * 60)
    if triggering_label.startswith(_PROMOTED_LABEL_PREFIX):
        pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
        author, assignees = get_pr_people(owner_repo, pr_number, gh_token)
        add_comment_to_jira(
            jira_keys_json,
            f"Closed via {triggering_label} label on PR ",
            jira_auth,
            link_text=pr_title,
            link_url=pr_url,
            author=author,
            assignees=assignees,
        )

        target_name, target_id = merged_transition_target(
            owner_repo, triggering_label.removeprefix(_PROMOTED_LABEL_PREFIX))
        print("\n" + "=" * 60)
        print(f" Step 6b / jira_status_transition -> {target_name}")
        print("=" * 60)
        jira_status_transition(csv_content, target_name, target_id, jira_auth)
    else:
        print(f"SKIPPED steps 6a and 6b: triggering_label is '{triggering_label}'"
              f" (requires label starting with '{_PROMOTED_LABEL_PREFIX}')")

    print("\n" + "=" * 60)
    print(" manage_labeled_gh_event completed successfully")
    print("=" * 60)


def _run_manage_labeled_gh_event() -> None:
    """CLI entry-point wrapper for manage_labeled_gh_event.

    Reads PR_TITLE, PR_BODY, PR_NUMBER, TRIGGERING_LABEL,
    OWNER_REPO, GITHUB_TOKEN, and JIRA_AUTH from environment variables.
    """
    pr_title = os.environ.get("PR_TITLE", "")
    pr_body = os.environ.get("PR_BODY", "")
    pr_number_str = os.environ.get("PR_NUMBER", "")
    triggering_label = os.environ.get("TRIGGERING_LABEL", "")
    owner_repo = os.environ.get("OWNER_REPO", "")
    gh_token = os.environ.get("GITHUB_TOKEN", "")
    jira_auth = os.environ.get("JIRA_AUTH", "")

    if not pr_number_str:
        print("Error: PR_NUMBER env var is not set or empty.")
        sys.exit(1)

    try:
        pr_number = int(pr_number_str)
    except ValueError:
        print(f"Error: PR_NUMBER '{pr_number_str}' is not a valid integer.")
        sys.exit(1)

    if not triggering_label:
        print("Error: TRIGGERING_LABEL env var is not set or empty.")
        sys.exit(1)

    if not owner_repo:
        print("Error: OWNER_REPO env var is not set or empty.")
        sys.exit(1)

    if not gh_token:
        print("Error: GITHUB_TOKEN env var is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: JIRA_AUTH env var is not set or empty.")
        sys.exit(1)

    manage_labeled_gh_event(
        pr_title, pr_body, pr_number, triggering_label,
        owner_repo, gh_token, jira_auth,
    )



def manage_review_gh_event(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    owner_repo: str,
    gh_token: str,
    requested_reviewer: str,
    jira_auth: str,
    pr_is_draft: bool | Callable[[], bool] = False,
) -> None:
    """Orchestrate the "In Review" sync in a single invocation.

    Replicates the full job graph of main_jira_sync_in_review.yml:

      1.  extract_jira_keys
      2.  extract_jira_issue_details
      3.  apply_jira_labels_to_pr
      4.  jira_status_transition -> "In Review" (id 121)
          Skipped while the PR is a draft (PM-335): a draft is not ready for
          review, so requesting a reviewer on it must not move the issue.
          Marking the PR ready for review fires 'ready_for_review' with
          draft=false, and that event performs the transition.

    *pr_is_draft* is a bool or a zero-argument callable returning one. A
    callable is evaluated only at Step 4, so a PR with no Jira keys never pays
    for it. The CLI wrapper passes a callable that reads the PR's current
    draft state from the GitHub API (the state when the job runs, not when
    the event fired).
    """
    print("=" * 60)
    print(" manage_review_gh_event  input parameters")
    print("=" * 60)
    print(f"  pr_title   = {pr_title!r}")
    print(f"  pr_body    = {pr_body!r}")
    print(f"  pr_event   = {os.environ.get('CALLER_ACTION', 'N/A')!r}")
    print(f"  pr_number  = {pr_number!r}")
    print(f"  owner_repo = {owner_repo!r}")
    print(f"  requested_reviewer = {requested_reviewer!r}")
    if callable(pr_is_draft):
        print("  pr_is_draft = <read from the GitHub API before Step 4>")
    else:
        print(f"  pr_is_draft = {pr_is_draft!r}")

    # --- Step 1: extract jira keys ---
    print("\n" + "=" * 60)
    print(" Step 1 / extract_jira_keys")
    print("=" * 60)
    keys = extract_jira_keys(pr_title, pr_body, jira_auth)
    jira_keys_json = json.dumps(keys)
    print(f"jira-keys-json={jira_keys_json}")

    if jira_keys_json == _NO_KEYS:
        print("No Jira keys found. Nothing to do.")
        return

    # --- Step 1b: ensure PR URL is linked on Jira issues ---
    print("\n" + "=" * 60)
    print(" Step 1b / add_pr_weblink_to_jira")
    print("=" * 60)
    pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
    add_pr_weblink_to_jira(jira_keys_json, pr_title, pr_url, jira_auth)

    # --- Step 2: extract issue details ---
    print("\n" + "=" * 60)
    print(" Step 2 / extract_jira_issue_details")
    print("=" * 60)
    csv_content, labels_csv, details_not_found = extract_jira_issue_details(jira_keys_json, jira_auth)

    if details_not_found:
        keys = [k for k in keys if k not in details_not_found]
        jira_keys_json = json.dumps(keys)
        print(f"Filtered jira-keys-json after details (removed {len(details_not_found)} not-found): {jira_keys_json}")
        if not keys:
            print("All Jira keys were not found. Nothing more to do.")
            return

    # --- Step 3: apply labels to PR ---
    print("\n" + "=" * 60)
    print(" Step 3 / apply_jira_labels_to_pr")
    print("=" * 60)
    apply_jira_labels_to_pr(
        pr_number, labels_csv, csv_content, "", owner_repo, gh_token,
    )

    # --- Step 4: transition to In Review (never for a draft PR - PM-335) ---
    print("\n" + "=" * 60)
    print(" Step 4 / jira_status_transition -> In Review")
    print("=" * 60)
    if callable(pr_is_draft):
        pr_is_draft = pr_is_draft()
    if pr_is_draft:
        print("PR is a draft: skipping the 'In Review' transition (PM-335). "
              "It will happen when the PR is marked ready for review.")
    else:
        jira_status_transition(csv_content, "In Review", "121", jira_auth)

    print("\n" + "=" * 60)
    print(" manage_review_gh_event completed successfully")
    print("=" * 60)


def _run_manage_review_gh_event() -> None:
    """CLI entry-point wrapper for manage_review_gh_event.

    Reads PR_TITLE, PR_BODY, PR_NUMBER, OWNER_REPO, REQUESTED_REVIEWER,
    PR_DRAFT, GITHUB_TOKEN, and JIRA_AUTH from environment variables.

    The draft state is read from the GitHub API (get_pr_is_draft), i.e. the
    PR's current state, and only when Step 4 is reached. PR_DRAFT
    (github.event.pull_request.draft, "true"/"false") is only the fallback if
    that call fails; when it is unset or empty the fallback is None and
    get_pr_is_draft treats the PR as not a draft.
    """
    pr_title = os.environ.get("PR_TITLE", "")
    pr_body = os.environ.get("PR_BODY", "")
    pr_number_str = os.environ.get("PR_NUMBER", "")
    owner_repo = os.environ.get("OWNER_REPO", "")
    gh_token = os.environ.get("GITHUB_TOKEN", "")
    requested_reviewer = os.environ.get("REQUESTED_REVIEWER", "")
    jira_auth = os.environ.get("JIRA_AUTH", "")
    pr_draft_env = os.environ.get("PR_DRAFT", "").strip().lower()
    payload_draft = (pr_draft_env == "true") if pr_draft_env else None

    if not pr_number_str:
        print("Error: PR_NUMBER env var is not set or empty.")
        sys.exit(1)

    try:
        pr_number = int(pr_number_str)
    except ValueError:
        print(f"Error: PR_NUMBER '{pr_number_str}' is not a valid integer.")
        sys.exit(1)

    if not owner_repo:
        print("Error: OWNER_REPO env var is not set or empty.")
        sys.exit(1)

    if not gh_token:
        print("Error: GITHUB_TOKEN env var is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: JIRA_AUTH env var is not set or empty.")
        sys.exit(1)

    manage_review_gh_event(
        pr_title, pr_body, pr_number,
        owner_repo, gh_token, requested_reviewer, jira_auth,
        pr_is_draft=lambda: get_pr_is_draft(owner_repo, pr_number, gh_token, fallback=payload_draft),
    )



def extract_closed_pr_jira_keys(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
) -> list[str]:
    """Return the Jira keys a closed PR resolves (shared with reconcile_merged_prs.py)."""
    # For backport PRs, only extract keys from the PR body (not commit messages).
    # Backport PR bodies contain the correct sub-task key (e.g., "Fixes: SCYLLADB-1171"),
    # but the cherry-picked commits still reference the parent issue
    # (e.g., "Fixes: SCYLLADB-1114"). Scanning commits would cause the parent issue
    # to be incorrectly transitioned to Done. (RELENG-464)
    if _BACKPORT_TITLE_RE.match(pr_title):
        print("Backport PR detected: scanning PR body only (skipping commit messages)")
        return extract_jira_keys(pr_title, pr_body, jira_auth)
    return extract_jira_keys(pr_title, pr_body, jira_auth,
                             owner_repo=owner_repo,
                             pr_number=pr_number,
                             gh_token=gh_token)


def manage_closed_gh_event(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    pr_merged: bool,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
    base_ref: str = "",
) -> None:
    """Orchestrate the "PR Closed" sync in a single invocation.

    Replicates the full job graph of main_jira_sync_pr_closed.yml:

      1.  extract_jira_keys
      2.  extract_jira_issue_details
      3.  apply_jira_labels_to_pr
      4.  add_comment_to_jira (merged: "Closed via PR merge"; not merged: "PR closed without merge"),
          naming the PR's author and assignees (PM-366)
      5.  if merged: jira_status_transition -> "Merged" (transition id 7),
          falling back to "Done" for issues whose workflow has no "Merged" (PM-359).
          A PR merged into master in scylladb/scylladb goes to "Done" (PM-365).
          *base_ref* is the PR's base branch when the caller knows it; for
          scylladb/scylladb an empty one is read from the GitHub API, and only
          when some linked issue is still open (see resolve_merged_target).
    """
    print("=" * 60)
    print(" manage_closed_gh_event  input parameters")
    print("=" * 60)
    print(f"  pr_title   = {pr_title!r}")
    print(f"  pr_body    = {pr_body!r}")
    print(f"  pr_event   = {os.environ.get('CALLER_ACTION', 'N/A')!r}")
    print(f"  pr_number  = {pr_number!r}")
    print(f"  pr_merged  = {pr_merged!r}")
    print(f"  owner_repo = {owner_repo!r}")
    print(f"  base_ref   = {base_ref!r}")

    # --- Step 1: extract jira keys ---
    print("\n" + "=" * 60)
    print(" Step 1 / extract_jira_keys")
    print("=" * 60)
    keys = extract_closed_pr_jira_keys(pr_title, pr_body, pr_number, owner_repo, gh_token, jira_auth)
    jira_keys_json = json.dumps(keys)
    print(f"jira-keys-json={jira_keys_json}")

    if jira_keys_json == _NO_KEYS:
        print("No Jira keys found. Nothing to do.")
        return

    # --- Step 1b: ensure PR URL is linked on Jira issues ---
    print("\n" + "=" * 60)
    print(" Step 1b / add_pr_weblink_to_jira")
    print("=" * 60)
    pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
    add_pr_weblink_to_jira(jira_keys_json, pr_title, pr_url, jira_auth)

    # --- Step 2: extract issue details ---
    print("\n" + "=" * 60)
    print(" Step 2 / extract_jira_issue_details")
    print("=" * 60)
    csv_content, labels_csv, details_not_found = extract_jira_issue_details(jira_keys_json, jira_auth)

    if details_not_found:
        keys = [k for k in keys if k not in details_not_found]
        jira_keys_json = json.dumps(keys)
        print(f"Filtered jira-keys-json after details (removed {len(details_not_found)} not-found): {jira_keys_json}")
        if not keys:
            print("All Jira keys were not found. Nothing more to do.")
            return

    # --- Step 3: apply labels to PR ---
    print("\n" + "=" * 60)
    print(" Step 3 / apply_jira_labels_to_pr")
    print("=" * 60)
    apply_jira_labels_to_pr(
        pr_number, labels_csv, csv_content, "", owner_repo, gh_token,
    )

    # --- Step 4: add "PR closed" comment ---
    # Skip comment for issues already in a closed state (Merged/Done/...) (PM-315).
    print("\n" + "=" * 60)
    print(" Step 4 / add_comment_to_jira (PR closed)")
    print("=" * 60)
    done_keys = get_done_issue_keys(csv_content)
    commentable_keys = [k for k in keys if k not in done_keys]
    if done_keys:
        print(f"Skipping 'PR closed' comment for issues already in a closed state: {sorted(done_keys)}")
    if not commentable_keys:
        print("All linked issues are already in a closed state. Skipping comment.")
    else:
        commentable_keys_json = json.dumps(commentable_keys)
        pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
        # One PR read names the people here and, if needed, gives step 5 the base branch.
        pr = fetch_pr(owner_repo, pr_number, gh_token)
        author, assignees = get_pr_people(owner_repo, pr_number, gh_token, pr=pr)
        add_comment_to_jira(
            commentable_keys_json,
            "Closed via PR merge " if pr_merged else "PR closed without merge ",
            jira_auth,
            link_text=pr_title,
            link_url=pr_url,
            author=author,
            assignees=assignees,
        )

    # --- Step 5: transition to Merged, or Done for scylladb master (merged PRs only) ---
    # The target is resolved only when something can move: resolving it may
    # read the base branch from the GitHub API.
    print("\n" + "=" * 60)
    print(" Step 5 / jira_status_transition")
    print("=" * 60)
    if not pr_merged:
        print("SKIPPED: PR was closed without merge")
    elif not commentable_keys:
        print("SKIPPED: all linked issues are already in a closed state")
    else:
        target_name, target_id = resolve_merged_target(owner_repo, pr_number, gh_token, base_ref, pr=pr)
        print(f"Target: {target_name}")
        jira_status_transition(csv_content, target_name, target_id, jira_auth)

    print("\n" + "=" * 60)
    print(" manage_closed_gh_event completed successfully")
    print("=" * 60)


def _run_manage_closed_gh_event() -> None:
    """CLI entry-point wrapper for manage_closed_gh_event.

    Reads PR_TITLE, PR_BODY, PR_NUMBER, PR_MERGED, OWNER_REPO,
    GITHUB_TOKEN, and JIRA_AUTH from environment variables.

    The base branch (PM-365) comes from GITHUB_BASE_REF, which the runner sets
    for pull_request / pull_request_target events, so no caller workflow needs
    a new input. If it is empty, manage_closed_gh_event reads it from the
    GitHub API only where it is needed (see resolve_merged_target).
    """
    pr_title = os.environ.get("PR_TITLE", "")
    pr_body = os.environ.get("PR_BODY", "")
    pr_number_str = os.environ.get("PR_NUMBER", "")
    pr_merged_str = os.environ.get("PR_MERGED", "false")
    owner_repo = os.environ.get("OWNER_REPO", "")
    gh_token = os.environ.get("GITHUB_TOKEN", "")
    jira_auth = os.environ.get("JIRA_AUTH", "")

    if not pr_number_str:
        print("Error: PR_NUMBER env var is not set or empty.")
        sys.exit(1)

    try:
        pr_number = int(pr_number_str)
    except ValueError:
        print(f"Error: PR_NUMBER '{pr_number_str}' is not a valid integer.")
        sys.exit(1)

    pr_merged = pr_merged_str.lower() == "true"

    if not owner_repo:
        print("Error: OWNER_REPO env var is not set or empty.")
        sys.exit(1)

    if not gh_token:
        print("Error: GITHUB_TOKEN env var is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: JIRA_AUTH env var is not set or empty.")
        sys.exit(1)

    base_ref = os.environ.get("GITHUB_BASE_REF", "").strip()

    manage_closed_gh_event(
        pr_title, pr_body, pr_number, pr_merged,
        owner_repo, gh_token, jira_auth,
        base_ref=base_ref,
    )


def manage_opened_gh_event(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
    pr_is_draft: bool | None = None,
) -> None:
    """Orchestrate the "PR Opened" sync in a single invocation.

    *pr_is_draft* is the event payload's draft value, used only as the
    fallback when the PR's current draft state cannot be read from the GitHub
    API in step 4 (see get_pr_is_draft, PM-335). None means the caller did not
    provide it.

    Replicates the full job graph of main_jira_sync_pr_opened.yml:

      0.  enforce_backport_fixes_on_body_change (RELENG-81)
      1.  extract_jira_keys
      2.  extract_jira_issue_details
      3.  apply_jira_labels_to_pr
      4.  jira_status_transition -> "In Progress" (id 111), or "In Review"
          (id 121) when a non-draft PR is opened with reviewers already
          requested (RELENG-808, see step 4)
      5.  add_comment_to_jira ("A new linked PR was created: <PR link>",
          followed by the PR's author and assignees, PM-366)
    """
    caller_action = os.environ.get("CALLER_ACTION", "")
    print("=" * 60)
    print(" manage_opened_gh_event  input parameters")
    print("=" * 60)
    print(f"  pr_title   = {pr_title!r}")
    print(f"  pr_body    = {pr_body!r}")
    print(f"  pr_event   = {caller_action or 'N/A'!r}")
    print(f"  pr_number  = {pr_number!r}")
    print(f"  owner_repo = {owner_repo!r}")
    print(f"  pr_is_draft = {pr_is_draft!r} (event payload; the current state is read in Step 4)")

    # --- Step 0: re-check the Fixes: reference while backport labels are set ---
    # The 'labeled' handler enforces this when a backport label is added, but the
    # body can be edited afterwards to drop the reference. Re-checking here (this
    # handler serves both 'opened' and 'edited') catches that early instead of at
    # backport time, after the merge. (RELENG-81)
    print("\n" + "=" * 60)
    print(" Step 0 / enforce_backport_fixes_on_body_change")
    print("=" * 60)
    if enforce_backport_fixes_on_body_change(
        pr_title, pr_body, pr_number, owner_repo, gh_token, jira_auth,
    ):
        print("Backport label(s) removed. Please add to the PR body a link ('Fixes:') to a valid Jira issue and only then re-label the PR for backport.")
        return

    # --- Step 1: extract jira keys ---
    print("\n" + "=" * 60)
    print(" Step 1 / extract_jira_keys")
    print("=" * 60)
    keys = extract_jira_keys(pr_title, pr_body, jira_auth)
    jira_keys_json = json.dumps(keys)
    print(f"jira-keys-json={jira_keys_json}")

    if jira_keys_json == _NO_KEYS:
        print("No Jira keys found. Nothing to do.")
        return

    # --- Step 1b: ensure PR URL is linked on Jira issues ---
    print("\n" + "=" * 60)
    print(" Step 1b / add_pr_weblink_to_jira")
    print("=" * 60)
    pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
    add_pr_weblink_to_jira(jira_keys_json, pr_title, pr_url, jira_auth)

    # --- Step 2: extract issue details ---
    print("\n" + "=" * 60)
    print(" Step 2 / extract_jira_issue_details")
    print("=" * 60)
    csv_content, labels_csv, details_not_found = extract_jira_issue_details(jira_keys_json, jira_auth)

    if details_not_found:
        keys = [k for k in keys if k not in details_not_found]
        jira_keys_json = json.dumps(keys)
        print(f"Filtered jira-keys-json after details (removed {len(details_not_found)} not-found): {jira_keys_json}")
        if not keys:
            print("All Jira keys were not found. Nothing more to do.")
            return

    # --- Step 3: apply labels to PR ---
    print("\n" + "=" * 60)
    print(" Step 3 / apply_jira_labels_to_pr")
    print("=" * 60)
    apply_jira_labels_to_pr(
        pr_number, labels_csv, csv_content, "", owner_repo, gh_token,
    )

    # --- Step 4: transition to In Progress (or In Review, RELENG-808) ---
    # Opening a PR with reviewers set fires 'opened' and one 'review_requested'
    # per reviewer at the same time, and the runs race: when 'opened' writes
    # last, its "In Progress" overwrites the "In Review" the other runs set.
    # The guard in jira_status_transition cannot catch this, since it compares
    # against the status read in step 2, before the other runs wrote. So a
    # non-draft PR that already has reviewers requested *now* is treated as
    # review-requested here too: both runs then target "In Review", whichever
    # finishes last. A draft is never moved to "In Review" (PM-335); the draft
    # state is read from the API, as in manage_review_gh_event, since the
    # payload's value can be stale by the time a delayed run gets here. And
    # 'edited' keeps the plain "In Progress" target, which the guard already
    # refuses to apply to an issue that is "In Review". The PR is read once and
    # both the draft state and the reviewers come from that one read.
    target_name, target_id = "In Progress", "111"
    pr = fetch_pr(owner_repo, pr_number, gh_token) if caller_action == "opened" else None
    if caller_action == "opened" and get_pr_is_draft(owner_repo, pr_number, gh_token,
                                                     fallback=pr_is_draft, pr=pr):
        print(f"PR #{pr_number} is a draft; keeping the 'In Progress' target (PM-335).")
    elif caller_action == "opened":
        reviewers = get_pr_requested_reviewers(owner_repo, pr_number, gh_token, pr=pr)
        if reviewers is None:
            print("::warning::Could not read the requested reviewers of "
                  f"PR #{pr_number}; keeping the 'In Progress' target. If a "
                  "'review_requested' run finishes before this one, the issue "
                  "may end up 'In Progress' instead of 'In Review'.")
        elif reviewers:
            print(f"Reviewers already requested on PR #{pr_number}: "
                  f"{', '.join(reviewers)}. Targeting 'In Review' instead of "
                  "'In Progress'.")
            target_name, target_id = "In Review", "121"
        else:
            print(f"No reviewers requested on PR #{pr_number} yet.")
    print("\n" + "=" * 60)
    print(f" Step 4 / jira_status_transition -> {target_name}")
    print("=" * 60)
    jira_status_transition(csv_content, target_name, target_id, jira_auth)

    # --- Step 5: add comment to Jira (only on PR creation, not edits) ---
    if caller_action == "opened":
        print("\n" + "=" * 60)
        print(" Step 5 / add_comment_to_jira (new PR created)")
        print("=" * 60)
        pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
        # The PR read in step 4 also names its author and assignees (PM-366).
        author, assignees = get_pr_people(owner_repo, pr_number, gh_token, pr=pr)
        add_comment_to_jira(
            jira_keys_json,
            "A new linked PR was created: ",
            jira_auth,
            link_text=pr_title,
            link_url=pr_url,
            author=author,
            assignees=assignees,
        )
    else:
        print(f"\n Skipping Step 5 (add PR-created comment): caller_action={caller_action!r}, not 'opened'")

    print("\n" + "=" * 60)
    print(" manage_opened_gh_event completed successfully")
    print("=" * 60)


def _run_manage_opened_gh_event() -> None:
    """CLI entry-point wrapper for manage_opened_gh_event.

    Reads PR_TITLE, PR_BODY, PR_NUMBER, OWNER_REPO, PR_DRAFT,
    GITHUB_TOKEN, and JIRA_AUTH from environment variables.
    PR_DRAFT is github.event.pull_request.draft ("true"/"false"); it is only
    the fallback for when the PR's current draft state cannot be read (see
    get_pr_is_draft). When it is unset (older callers) and the read fails,
    the PR is treated as not a draft.
    """
    pr_title = os.environ.get("PR_TITLE", "")
    pr_body = os.environ.get("PR_BODY", "")
    pr_number_str = os.environ.get("PR_NUMBER", "")
    owner_repo = os.environ.get("OWNER_REPO", "")
    gh_token = os.environ.get("GITHUB_TOKEN", "")
    jira_auth = os.environ.get("JIRA_AUTH", "")
    pr_draft_env = os.environ.get("PR_DRAFT", "").strip().lower()
    payload_draft = (pr_draft_env == "true") if pr_draft_env else None

    if not pr_number_str:
        print("Error: PR_NUMBER env var is not set or empty.")
        sys.exit(1)

    try:
        pr_number = int(pr_number_str)
    except ValueError:
        print(f"Error: PR_NUMBER '{pr_number_str}' is not a valid integer.")
        sys.exit(1)

    if not owner_repo:
        print("Error: OWNER_REPO env var is not set or empty.")
        sys.exit(1)

    if not gh_token:
        print("Error: GITHUB_TOKEN env var is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: JIRA_AUTH env var is not set or empty.")
        sys.exit(1)

    manage_opened_gh_event(
        pr_title, pr_body, pr_number,
        owner_repo, gh_token, jira_auth,
        pr_is_draft=payload_draft,
    )

def manage_unlabeled_gh_event(
    pr_title: str,
    pr_body: str,
    pr_number: int,
    removed_label: str,
    owner_repo: str,
    gh_token: str,
    jira_auth: str,
) -> None:
    """Orchestrate the "PR Unlabeled" sync in a single invocation.

    Replicates the full job graph of main_jira_sync_remove_label.yml:

      1.  extract_jira_keys
      2.  remove_label_from_jira_issue  (skip P0-P4 labels)
      3.  extract_jira_issue_details
      4.  apply_jira_labels_to_pr
    """
    print("=" * 60)
    print(" manage_unlabeled_gh_event  input parameters")
    print("=" * 60)
    print(f"  pr_title       = {pr_title!r}")
    print(f"  pr_body        = {pr_body!r}")
    print(f"  pr_event       = {os.environ.get('CALLER_ACTION', 'N/A')!r}")
    print(f"  pr_number      = {pr_number!r}")
    print(f"  removed_label  = {removed_label!r}")
    print(f"  owner_repo     = {owner_repo!r}")

    # --- Early exit: excluded labels ---
    if _is_excluded_label(removed_label):
        print(f"SKIPPED: removed_label '{removed_label}' is in the exclusion list. "
              "No Jira sync will be performed.")
        return

    # --- Step 1: extract jira keys ---
    print("\n" + "=" * 60)
    print(" Step 1 / extract_jira_keys")
    print("=" * 60)
    keys = extract_jira_keys(pr_title, pr_body, jira_auth)
    jira_keys_json = json.dumps(keys)
    print(f"jira-keys-json={jira_keys_json}")

    if jira_keys_json == _NO_KEYS:
        print("No Jira keys found. Nothing to do.")
        return

    # --- Step 1b: ensure PR URL is linked on Jira issues ---
    print("\n" + "=" * 60)
    print(" Step 1b / add_pr_weblink_to_jira")
    print("=" * 60)
    pr_url = f"https://github.com/{owner_repo}/pull/{pr_number}"
    add_pr_weblink_to_jira(jira_keys_json, pr_title, pr_url, jira_auth)

    # --- Step 2: remove label from Jira (skip priority labels) ---
    print("\n" + "=" * 60)
    print(" Step 2 / remove_label_from_jira_issue")
    print("=" * 60)
    _PRIORITY_LABELS = {"P0", "P1", "P2", "P3", "P4"}
    if removed_label in _PRIORITY_LABELS:
        print(f"SKIPPED: removed_label '{removed_label}' is a priority label (P0-P4)")
    else:
        not_found = remove_label_from_jira_issue(jira_keys_json, removed_label, jira_auth)

        # Remove issues that were not found (404) from subsequent steps
        if not_found:
            keys = [k for k in keys if k not in not_found]
            jira_keys_json = json.dumps(keys)
            print(f"Filtered jira-keys-json (removed {len(not_found)} not-found): {jira_keys_json}")
            if not keys:
                print("All Jira keys were not found. Nothing more to do.")
                return

    # --- Step 3: extract issue details ---
    print("\n" + "=" * 60)
    print(" Step 3 / extract_jira_issue_details")
    print("=" * 60)
    csv_content, labels_csv, details_not_found = extract_jira_issue_details(jira_keys_json, jira_auth)

    if details_not_found:
        keys = [k for k in keys if k not in details_not_found]
        jira_keys_json = json.dumps(keys)
        print(f"Filtered jira-keys-json after details (removed {len(details_not_found)} not-found): {jira_keys_json}")
        if not keys:
            print("All Jira keys were not found. Nothing more to do.")
            return

    # --- Step 4: apply labels to PR ---
    print("\n" + "=" * 60)
    print(" Step 4 / apply_jira_labels_to_pr")
    print("=" * 60)
    apply_jira_labels_to_pr(
        pr_number, labels_csv, csv_content, "", owner_repo, gh_token,
    )

    print("\n" + "=" * 60)
    print(" manage_unlabeled_gh_event completed successfully")
    print("=" * 60)


def _run_manage_unlabeled_gh_event() -> None:
    """CLI entry-point wrapper for manage_unlabeled_gh_event.

    Reads PR_TITLE, PR_BODY, PR_NUMBER, REMOVED_LABEL,
    OWNER_REPO, GITHUB_TOKEN, and JIRA_AUTH from environment variables.
    """
    pr_title = os.environ.get("PR_TITLE", "")
    pr_body = os.environ.get("PR_BODY", "")
    pr_number_str = os.environ.get("PR_NUMBER", "")
    removed_label = os.environ.get("REMOVED_LABEL", "")
    owner_repo = os.environ.get("OWNER_REPO", "")
    gh_token = os.environ.get("GITHUB_TOKEN", "")
    jira_auth = os.environ.get("JIRA_AUTH", "")

    if not pr_number_str:
        print("Error: PR_NUMBER env var is not set or empty.")
        sys.exit(1)

    try:
        pr_number = int(pr_number_str)
    except ValueError:
        print(f"Error: PR_NUMBER '{pr_number_str}' is not a valid integer.")
        sys.exit(1)

    if not removed_label:
        # Deleting a label from the repo strips it from every PR that has it,
        # and those "unlabeled" events carry no label name. There is nothing
        # to sync, so skip instead of failing the check on every such PR.
        print("SKIPPED: REMOVED_LABEL is empty (the label was most likely "
              "deleted from the repository). No Jira sync will be performed.")
        return

    if not owner_repo:
        print("Error: OWNER_REPO env var is not set or empty.")
        sys.exit(1)

    if not gh_token:
        print("Error: GITHUB_TOKEN env var is not set or empty.")
        sys.exit(1)

    if not jira_auth:
        print("Error: JIRA_AUTH env var is not set or empty.")
        sys.exit(1)

    manage_unlabeled_gh_event(
        pr_title, pr_body, pr_number, removed_label,
        owner_repo, gh_token, jira_auth,
    )


def debug_sync_context():
    """Log GitHub event context and label-specific transition hints."""
    event_name = os.environ.get('GITHUB_EVENT_NAME', '')
    action = os.environ.get('GITHUB_EVENT_ACTION', '')
    jira_keys_json = os.environ.get('JIRA_KEYS_JSON', '')
    label = os.environ.get('TRIGGERING_LABEL', '')
    repository = os.environ.get('GITHUB_REPOSITORY', '')
    github_context = os.environ.get('GITHUB_CONTEXT', '')

    print(f"event_name='{event_name}'")
    print(f"action='{action}'")
    print(f"jira-keys-json='{jira_keys_json}'")
    print(f"triggering-label='{label}'")
    print(f"repository='{repository}'")

    if label.startswith(_PROMOTED_LABEL_PREFIX):
        print(f"Try to close Jira issue ({label} label added)")

    print("~~~~~~~~~~~ GitHub Context ~~~~~~~~~~~")
    if github_context:
        try:
            parsed = json.loads(github_context)
            print(json.dumps(parsed, indent=2))
        except json.JSONDecodeError:
            print(github_context)
    else:
        print("(GITHUB_CONTEXT not set)")


ACTION_DISPATCH = {
    'debug': debug_sync_context,
    'manage_labeled_gh_event': _run_manage_labeled_gh_event,
    'manage_review_gh_event': _run_manage_review_gh_event,
    'manage_closed_gh_event': _run_manage_closed_gh_event,
    'manage_opened_gh_event': _run_manage_opened_gh_event,
    'manage_unlabeled_gh_event': _run_manage_unlabeled_gh_event,
}

# Map GitHub event actions to orchestrator function names.
# This allows the consolidated workflow to pass the raw github.event.action
# and have the script resolve the correct handler automatically.
EVENT_ACTION_MAP = {
    'opened': 'manage_opened_gh_event',
    'edited': 'manage_opened_gh_event',
    'ready_for_review': 'manage_review_gh_event',
    'review_requested': 'manage_review_gh_event',
    'labeled': 'manage_labeled_gh_event',
    'unlabeled': 'manage_unlabeled_gh_event',
    'closed': 'manage_closed_gh_event',
}


def _resolve_action(raw_action: str) -> str:
    """Resolve a raw --action value to an ACTION_DISPATCH key.

    Accepts either a direct ACTION_DISPATCH key (e.g. manage_labeled_gh_event)
    or a GitHub event action (e.g. labeled, closed, opened).
    """
    if raw_action in ACTION_DISPATCH:
        return raw_action
    resolved = EVENT_ACTION_MAP.get(raw_action)
    if resolved:
        return resolved
    return raw_action


def _run_head_matches(pr: dict) -> bool:
    """Whether the PR is the one the workflow_run event's recorder run was for.

    A fork PR can change its recorder and name any PR, so on a workflow_run
    event the PR's head repo and branch must be the run's (RUN_HEAD_REPO,
    RUN_HEAD_BRANCH). The commit may differ: the PR may have been pushed to
    since, and only its number is used. When the PR's head repo was deleted
    (even after the run, which then still names it), there is no repo to
    compare, so the commit (RUN_HEAD_SHA) must match instead. Any other event
    (e.g. workflow_dispatch) is trusted as is.
    """
    if os.environ.get("RUN_EVENT_NAME", "") != "workflow_run":
        return True
    head = pr.get("head") if isinstance(pr.get("head"), dict) else {}
    repo = head.get("repo") if isinstance(head.get("repo"), dict) else {}
    pr_repo = repo.get("full_name") or ""
    if (head.get("ref") or "") != os.environ.get("RUN_HEAD_BRANCH", ""):
        return False
    if pr_repo:
        return pr_repo == os.environ.get("RUN_HEAD_REPO", "")
    return (head.get("sha") or "") == os.environ.get("RUN_HEAD_SHA", "")


def _load_pr_from_api(action: str) -> bool:
    """Fill the PR_* env vars from the GitHub API when API_PR_NUMBER is set (RELENG-1292).

    A caller that does not run on a pull_request_target event (e.g. workflow_run
    on a pull_request recorder) has no PR in the event payload, so it passes the
    PR number, and the label or reviewer the event was about, as inputs. Those
    come from an untrusted recorder, so only the number is taken as is: the
    title, body, merged and draft state and base branch are read from the PR,
    and a label event is skipped when the PR no longer matches it: a labeled
    event for a label the PR does not have, or an unlabeled event for a label
    the PR still has or that was never removed from it (the PR's last event
    for that label must be "unlabeled"). A closed event is skipped for an open
    PR, and an opened, ready_for_review or review_requested event for a PR
    that is not open. On a workflow_run event, the event is also skipped when
    the PR is not the one the recorder run was for (see _run_head_matches).

    Returns False when the event must be skipped. Without API_PR_NUMBER, the
    env vars from the event payload are kept and this returns True.
    """
    number_str = os.environ.get("API_PR_NUMBER", "").strip()
    if not number_str:
        return True
    # isascii: str.isdigit also accepts digits such as "\u00b2" that int() rejects
    if not (number_str.isascii() and number_str.isdigit()) or int(number_str) <= 0:
        print(f"Error: pr_number '{number_str}' is not a positive integer.")
        sys.exit(1)
    pr_number = int(number_str)
    owner_repo = os.environ.get("OWNER_REPO", "")
    gh_token = os.environ.get("GITHUB_TOKEN", "")
    pr = fetch_pr(owner_repo, pr_number, gh_token) if owner_repo and gh_token else None
    if pr is None:
        print(f"Error: could not read PR #{pr_number} of {owner_repo!r} from the GitHub API.")
        sys.exit(1)

    if not _run_head_matches(pr):
        print(f"PR #{pr_number} is not the PR the recorder run was for: skipping the event.")
        return False

    label = os.environ.get("API_LABEL", "")
    pr_labels = {lbl.get("name") for lbl in pr.get("labels") or [] if isinstance(lbl, dict)}
    if action in ("manage_labeled_gh_event", "manage_unlabeled_gh_event"):
        if not label:
            print(f"No label given for the {action} event of PR #{pr_number}: skipping it.")
            return False
        if action == "manage_labeled_gh_event" and label not in pr_labels:
            print(f"PR #{pr_number} does not have the label {label!r} (anymore): skipping the labeled event.")
            return False
        if action == "manage_unlabeled_gh_event":
            if label in pr_labels:
                print(f"PR #{pr_number} still has the label {label!r}: skipping the unlabeled event.")
                return False
            last = get_last_label_action(owner_repo, pr_number, label, gh_token)
            if last is None:
                print(f"Error: could not check that the label {label!r} was removed from PR #{pr_number}.")
                sys.exit(1)
            if last != "unlabeled":
                print(f"The label {label!r} was never removed from PR #{pr_number}: skipping the unlabeled event.")
                return False
    if action == "manage_closed_gh_event" and pr.get("state") != "closed":
        print(f"PR #{pr_number} is {pr.get('state')!r}, not closed: skipping the closed event.")
        return False
    # opened, ready_for_review and review_requested only fire on an open PR. For a
    # closed one the event is stale or forged, and would move a Merged/Done issue
    # back to In Progress / In Review. 'edited' also fires on closed PRs, so it is kept.
    # The handler name, accepted as --action too, cannot tell the two apart: guard it.
    is_opened = (action == "manage_opened_gh_event"
                 and os.environ.get("CALLER_ACTION", "") in ("opened", "manage_opened_gh_event"))
    if (is_opened or action == "manage_review_gh_event") and pr.get("state") != "open":
        print(f"PR #{pr_number} is {pr.get('state')!r}, not open: skipping the {action} event.")
        return False

    base = pr.get("base")
    os.environ.update({
        "PR_NUMBER": str(pr_number),
        "PR_TITLE": pr.get("title") or "",
        "PR_BODY": pr.get("body") or "",
        "PR_MERGED": "true" if pr.get("merged") is True else "false",
        "PR_DRAFT": "true" if pr.get("draft") is True else "false",
        "TRIGGERING_LABEL": label,
        "REMOVED_LABEL": label,
        "REQUESTED_REVIEWER": os.environ.get("API_REQUESTED_REVIEWER", ""),
        # Set by the runner only for pull_request(_target) events (see _run_manage_closed_gh_event)
        "GITHUB_BASE_REF": (base.get("ref") or "") if isinstance(base, dict) else "",
    })
    print(f"Read PR #{pr_number} from the GitHub API (pr_number input).")
    return True


def main():
    parser = argparse.ArgumentParser(
        description='Jira sync logic for GitHub Actions workflows'
    )
    parser.add_argument(
        '--action',
        required=True,
        help='The action to execute (orchestrator name or GitHub event action)'
    )
    args = parser.parse_args()

    action = _resolve_action(args.action)
    print(f"=== Jira Sync: {action} (raw input: {args.action}) ===")
    os.environ['CALLER_ACTION'] = args.action

    handler = ACTION_DISPATCH.get(action)
    if not handler:
        valid = ', '.join(list(ACTION_DISPATCH.keys()) + list(EVENT_ACTION_MAP.keys()))
        print(f"Error: Unknown action '{args.action}'. Valid values: {valid}")
        sys.exit(1)

    if not _load_pr_from_api(action):
        return 0

    handler()

    failures = get_sync_failures()
    if failures:
        for failure in failures:
            print(f"::error::Jira sync: {failure}")
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())


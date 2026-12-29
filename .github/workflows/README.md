# GitHub Automation – Reusable Workflows for Jira + PR Synchronization

This repository contains reusable workflows that provide automation between GitHub Pull Requests and Jira issues.  
They allow repositories to consistently synchronize labels, metadata, and status transitions between the two systems.

All workflows are located under:

```
.github/workflows/
```

This document describes what each workflow does, how they relate to one another, and how the orchestration layer in product repositories calls them.

---

## 1. Jira Key Extraction Workflows

### `extract_jira_keys.yml`

**Purpose:**  
Extract Jira issue keys from a Pull Request title or body. The extractor supports patterns such as:

- `ABC-123` - only in the PR title 
- `Fixes: ABC-123`  
- `Closes: [ABC-123](...)`
- `Resolve: ABC-123`

**Output:**  
A JSON array containing the detected Jira keys, for example:

```
["ABC-123", "ABC-777"]
```

---

## 2. Jira Sync on PR Events

### `main_pr_events_jira_sync.yml`

**Purpose:**  
Keep Jira in sync with a PR: labels, status transitions and comments. The logic is in `scripts/jira_sync_logic.py`, which picks what to do from `caller_action` (opened, labeled, unlabeled, closed, ...).

See `.github/README.md` for how to call it.

---

## 3. Summary

These automation workflows provide a complete integration layer between GitHub and Jira:

- Extract Jira keys from PRs  
- Synchronize labels between systems  
- Compute normalized priority and area labels  
- Write PR information into Jira  
- Transition Jira issues based on PR workflow  

They ensure consistent project tracking and reduce manual Jira updates.

---

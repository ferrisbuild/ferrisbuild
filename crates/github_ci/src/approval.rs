//! Pull-request `fork_policy` evaluation, idempotent `ci-approvals/` state
//! machine, 1-click Check Run `"FerrisBuild / approval"`, and `ferris:run` label
//! helpers.

use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use rbe_bes::{GitHubStatusService, NATIVE_CI_APPROVAL_ACTION_ID, NATIVE_CI_APPROVAL_LABEL};
use rbe_core::github_oidc::ForkPolicy;

/// Exact Check Run name used for pull-request approval gates.
pub const APPROVAL_CHECK_RUN_NAME: &str = "FerrisBuild / approval";
/// Check Run action button label (`<= 20` chars per GitHub API limit).
pub const APPROVAL_ACTION_LABEL: &str = "Approve and run";
/// Check Run action button description (`<= 40` chars per GitHub API limit).
pub const APPROVAL_ACTION_DESCRIPTION: &str = "Run FerrisBuild CI on this commit";
const APPROVAL_EXTERNAL_ID_PREFIX: &str = "ferris-approval:pr:";

/// Idempotent approval state persisted at `ci-approvals/<tenant>/pr-<n>.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ApprovalState {
    Pending {
        head_sha: String,
        check_run_id: u64,
        created_at: DateTime<Utc>,
    },
    Approved {
        head_sha: String,
        run_id: u64,
        approved_by: String,
        approved_at: DateTime<Utc>,
        #[serde(default)]
        check_run_id: Option<u64>,
    },
    Superseded {
        head_sha: String,
        updated_at: DateTime<Utc>,
    },
    Closed {
        head_sha: String,
        updated_at: DateTime<Utc>,
    },
}

impl ApprovalState {
    pub fn is_approved_for(&self, head_sha: &str) -> Option<u64> {
        match self {
            Self::Approved {
                head_sha: approved_sha,
                run_id,
                ..
            } if approved_sha.eq_ignore_ascii_case(head_sha) => Some(*run_id),
            _ => None,
        }
    }

    pub fn pending_check_run_id(&self) -> Option<u64> {
        match self {
            Self::Pending { check_run_id, .. } => Some(*check_run_id),
            _ => None,
        }
    }
}

/// Encodes `(pr_number, head_sha)` into `check_run.external_id` so fork PRs
/// (where GitHub sends `check_run.pull_requests = []`) still resolve their PR.
pub fn format_approval_external_id(pr_number: u64, head_sha: &str) -> String {
    format!(
        "{APPROVAL_EXTERNAL_ID_PREFIX}{pr_number}:{}",
        head_sha.to_ascii_lowercase()
    )
}

/// Parses `(pr_number, head_sha)` from `check_run.external_id`.
pub fn parse_approval_external_id(external_id: &str) -> Option<(u64, String)> {
    let rest = external_id.strip_prefix(APPROVAL_EXTERNAL_ID_PREFIX)?;
    let (pr_str, sha) = rest.split_once(':')?;
    let pr_number = pr_str.parse::<u64>().ok().filter(|n| *n > 0)?;
    if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some((pr_number, sha.to_ascii_lowercase()))
}

/// Whether a live GitHub collaborator permission grants `write+` authority.
pub fn has_write_permission(permission: &str) -> bool {
    matches!(permission, "write" | "maintain" | "admin")
}

/// Whether a live GitHub collaborator permission grants `triage+` authority.
pub fn has_triage_permission(permission: &str) -> bool {
    matches!(permission, "triage" | "write" | "maintain" | "admin")
}

/// Evaluates whether a pull request may run automatically under `policy`.
///
/// Under [`ForkPolicy::TrustedOnly`] (the default), ONLY live `write+`
/// collaborator permission is trusted; `author_association` is ignored.
pub fn allows_auto_run(
    policy: ForkPolicy,
    live_permission: Option<&str>,
    author_association: Option<&str>,
) -> bool {
    match policy {
        ForkPolicy::Always => true,
        ForkPolicy::TrustedOnly => live_permission.is_some_and(has_write_permission),
        ForkPolicy::FirstTimeOnly => {
            live_permission.is_some_and(has_write_permission)
                || matches!(
                    author_association,
                    Some("CONTRIBUTOR" | "COLLABORATOR" | "MEMBER" | "OWNER")
                )
        }
    }
}

/// Queries live collaborator permission (`GET /repos/{owner}/{repo}/collaborators/{login}/permission`).
/// Returns `Ok(None)` when the user is not a collaborator (`404`) or login is invalid.
pub async fn fetch_collaborator_permission(
    github: &GitHubStatusService,
    repository: &str,
    login: &str,
) -> Result<Option<String>> {
    if !is_valid_github_login(login) {
        return Ok(None);
    }
    let response = github
        .github_repo_request(
            repository,
            reqwest::Method::GET,
            &format!("/collaborators/{login}/permission"),
            None,
        )
        .await?;
    if response.status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&response.status) {
        return Err(anyhow!(
            "GET collaborators/{login}/permission returned HTTP {}",
            response.status
        ));
    }
    Ok(response.body["permission"].as_str().map(str::to_string))
}

/// Live pull request head metadata fetched from `GET /repos/{owner}/{repo}/pulls/{pr_number}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivePullRequest {
    pub state: String,
    pub head_sha: String,
}

pub async fn fetch_live_pull_request(
    github: &GitHubStatusService,
    repository: &str,
    pr_number: u64,
) -> Result<LivePullRequest> {
    let response = github
        .github_repo_request(
            repository,
            reqwest::Method::GET,
            &format!("/pulls/{pr_number}"),
            None,
        )
        .await?;
    if !(200..300).contains(&response.status) {
        return Err(anyhow!(
            "GET /pulls/{pr_number} returned HTTP {}",
            response.status
        ));
    }
    let state = response.body["state"]
        .as_str()
        .ok_or_else(|| anyhow!("pull request #{pr_number} missing state"))?
        .to_string();
    let head_sha = response.body["head"]["sha"]
        .as_str()
        .ok_or_else(|| anyhow!("pull request #{pr_number} missing head.sha"))?
        .to_ascii_lowercase();
    Ok(LivePullRequest { state, head_sha })
}

/// Creates the single `"FerrisBuild / approval"` Check Run with the 1-click
/// `"Approve and run"` action button.
pub async fn create_approval_check_run(
    github: &GitHubStatusService,
    repository: &str,
    pr_number: u64,
    head_sha: &str,
    author_login: &str,
    touched_ci_yaml: bool,
) -> Result<u64> {
    let ci_yaml_warning = if touched_ci_yaml {
        "\n\nWarning: this pull request modifies `.ferris/ci.yaml`. Review the workflow changes carefully before approving."
    } else {
        ""
    };
    let summary = format!(
        "Pull request #{pr_number} by @{author_login} requires maintainer approval before FerrisBuild runs Linux CI on `{}`.{ci_yaml_warning}\n\nClick **Approve and run** (requires `write` permission) or apply the `{NATIVE_CI_APPROVAL_LABEL}` label (`triage`+).",
        &head_sha[..head_sha.len().min(12)]
    );
    let body = json!({
        "name": APPROVAL_CHECK_RUN_NAME,
        "head_sha": head_sha,
        "status": "completed",
        "conclusion": "action_required",
        "completed_at": Utc::now().to_rfc3339(),
        "external_id": format_approval_external_id(pr_number, head_sha),
        "output": {
            "title": "Approval required to run FerrisBuild CI",
            "summary": summary,
        },
        "actions": [{
            "label": APPROVAL_ACTION_LABEL,
            "description": APPROVAL_ACTION_DESCRIPTION,
            "identifier": NATIVE_CI_APPROVAL_ACTION_ID,
        }],
    });
    let response = github
        .github_repo_request(repository, reqwest::Method::POST, "/check-runs", Some(body))
        .await?;
    if !(200..300).contains(&response.status) {
        return Err(anyhow!(
            "POST /check-runs failed with HTTP {}",
            response.status
        ));
    }
    response.body["id"]
        .as_u64()
        .ok_or_else(|| anyhow!("POST /check-runs response missing check_run id"))
}

/// Updates an approval Check Run to `conclusion: "success"` and clears `actions`.
pub async fn patch_approval_check_run_approved(
    github: &GitHubStatusService,
    repository: &str,
    check_run_id: u64,
    approved_by: &str,
) -> Result<()> {
    let body = json!({
        "status": "completed",
        "conclusion": "success",
        "completed_at": Utc::now().to_rfc3339(),
        "output": {
            "title": "FerrisBuild CI approved",
            "summary": format!("Approved by @{approved_by}"),
        },
        "actions": [],
    });
    let response = github
        .github_repo_request(
            repository,
            reqwest::Method::PATCH,
            &format!("/check-runs/{check_run_id}"),
            Some(body),
        )
        .await?;
    if !(200..300).contains(&response.status) && response.status != 404 {
        return Err(anyhow!(
            "PATCH /check-runs/{check_run_id} failed with HTTP {}",
            response.status
        ));
    }
    Ok(())
}

/// Cancels an obsolete approval Check Run (`conclusion: "cancelled"`, `actions: []`)
/// so stale buttons cannot remain active on superseded commits or closed PRs.
pub async fn patch_approval_check_run_cancelled(
    github: &GitHubStatusService,
    repository: &str,
    check_run_id: u64,
    reason: &str,
) -> Result<()> {
    let body = json!({
        "status": "completed",
        "conclusion": "cancelled",
        "completed_at": Utc::now().to_rfc3339(),
        "output": {
            "title": "Approval superseded",
            "summary": reason,
        },
        "actions": [],
    });
    let response = github
        .github_repo_request(
            repository,
            reqwest::Method::PATCH,
            &format!("/check-runs/{check_run_id}"),
            Some(body),
        )
        .await?;
    if !(200..300).contains(&response.status) && response.status != 404 {
        return Err(anyhow!(
            "PATCH /check-runs/{check_run_id} cancel failed with HTTP {}",
            response.status
        ));
    }
    Ok(())
}

/// Best-effort deletion of the `ferris:run` label (ignoring `404`).
pub async fn delete_approval_label(
    github: &GitHubStatusService,
    repository: &str,
    pr_number: u64,
) -> Result<()> {
    let encoded_label = NATIVE_CI_APPROVAL_LABEL.replace(':', "%3A");
    let response = github
        .github_repo_request(
            repository,
            reqwest::Method::DELETE,
            &format!("/issues/{pr_number}/labels/{encoded_label}"),
            None,
        )
        .await?;
    if !(200..300).contains(&response.status) && response.status != 404 {
        return Err(anyhow!(
            "DELETE /issues/{pr_number}/labels/{NATIVE_CI_APPROVAL_LABEL} failed with HTTP {}",
            response.status
        ));
    }
    Ok(())
}

/// Checks whether `.ferris/ci.yaml` appears in the PR's changed files list.
pub async fn pr_touches_ci_yaml(
    github: &GitHubStatusService,
    repository: &str,
    pr_number: u64,
) -> bool {
    let Ok(response) = github
        .github_repo_request(
            repository,
            reqwest::Method::GET,
            &format!("/pulls/{pr_number}/files?per_page=100"),
            None,
        )
        .await
    else {
        return false;
    };
    if !(200..300).contains(&response.status) {
        return false;
    }
    response
        .body
        .as_array()
        .into_iter()
        .flatten()
        .any(|file| file["filename"].as_str() == Some(".ferris/ci.yaml"))
}

fn is_valid_github_login(login: &str) -> bool {
    !login.is_empty()
        && login.len() <= 64
        && login
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'[' | b']'))
}

/// Extracts the optional rerun target (`all` or `<job-slug>`) from a validated
/// `/ferris rerun` comment body.
pub fn parse_rerun_target(body: &str) -> Option<String> {
    let trimmed = body.trim();
    let rest = trimmed.strip_prefix("/ferris")?.trim_start();
    let after_cmd = rest.strip_prefix("rerun")?.trim_start();
    let token = after_cmd.split_whitespace().next()?;
    (!token.is_empty()).then(|| token.to_string())
}

/// Checks whether `payload` carries a `pull_request` object and returns its
/// `(pr_number, head_sha, author_login, author_association)`.
pub fn extract_pr_fields(payload: &Value) -> Option<(u64, String, String, Option<String>)> {
    let pr = payload.get("pull_request")?;
    let number = pr["number"].as_u64().filter(|n| *n > 0)?;
    let head_sha = pr["head"]["sha"]
        .as_str()
        .filter(|sha| sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()))?
        .to_ascii_lowercase();
    let author = pr["user"]["login"].as_str()?.to_string();
    let association = pr["author_association"].as_str().map(str::to_string);
    Some((number, head_sha, author, association))
}

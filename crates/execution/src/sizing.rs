//! Leader in-memory memory-sizing cache for remote actions.
//!
//! Learns observed cgroup `memory.peak` values and OOM-elevated scheduling
//! floors keyed by `(tenant, target_id, action_mnemonic)` inside a bounded
//! [`moka::future::Cache`]. Hints are purely advisory scheduling floors: they
//! never reduce an explicit `Memory` property, never tighten `memory.max` on
//! actions without an explicit limit, and rebuild cleanly after a restart or
//! leader failover.

use std::time::Duration;

use moka::future::Cache;

use crate::scheduler::ExecutableAction;

/// Maximum number of `(tenant, target_id, action_mnemonic)` entries retained
/// in the leader's memory.
const MAX_ENTRIES: u64 = 10_000;

/// Time to live for each learned sizing entry.
const ENTRY_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Rounding step for recommended memory floors: 256 MiB.
const ROUND_STEP_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SizingKey {
    tenant: String,
    target_id: String,
    action_mnemonic: String,
}

/// Bounded in-memory cache of recommended minimum worker memory per action.
#[derive(Clone)]
pub struct ActionSizingCache {
    entries: Cache<SizingKey, u64>,
}

impl ActionSizingCache {
    pub fn new() -> Self {
        Self {
            entries: Cache::builder()
                .max_capacity(MAX_ENTRIES)
                .time_to_live(ENTRY_TTL)
                .build(),
        }
    }

    /// Recommended minimum worker memory in bytes for `action`, if known.
    pub async fn hint(&self, action: &ExecutableAction) -> Option<u64> {
        let key = sizing_key(action)?;
        self.entries.get(&key).await
    }

    /// Records the observed peak memory of a clean, non-OOM successful run.
    pub async fn record_success(&self, action: &ExecutableAction, peak_bytes: u64) {
        let recommended = recommended_from_peak(peak_bytes);
        if recommended == 0 {
            return;
        }
        if let Some(key) = sizing_key(action) {
            self.entries.insert(key, recommended).await;
        }
    }

    /// Raises the remembered scheduling floor after an OOM kill.
    pub async fn record_oom(&self, action: &ExecutableAction, floor_bytes: u64) {
        if floor_bytes == 0 {
            return;
        }
        if let Some(key) = sizing_key(action) {
            let next = self
                .entries
                .get(&key)
                .await
                .map_or(floor_bytes, |prev| prev.max(floor_bytes));
            self.entries.insert(key, next).await;
        }
    }
}

impl Default for ActionSizingCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Rounds `bytes` up to the next multiple of 256 MiB (`0` stays `0`).
pub fn ceil_256mi(bytes: u64) -> u64 {
    if bytes == 0 {
        return 0;
    }
    bytes
        .saturating_add(ROUND_STEP_BYTES - 1)
        .checked_div(ROUND_STEP_BYTES)
        .unwrap_or(0)
        .saturating_mul(ROUND_STEP_BYTES)
}

/// Recommended scheduling floor from an observed peak: `ceil_256mi(peak * 1.25)`.
pub fn recommended_from_peak(peak_bytes: u64) -> u64 {
    if peak_bytes == 0 {
        return 0;
    }
    ceil_256mi(peak_bytes.saturating_add(peak_bytes / 4))
}

fn sizing_key(action: &ExecutableAction) -> Option<SizingKey> {
    let metadata = action.metadata.as_ref()?;
    let target_id = metadata.target_id.trim();
    let action_mnemonic = metadata.action_mnemonic.trim();
    if target_id.is_empty() || action_mnemonic.is_empty() {
        return None;
    }
    Some(SizingKey {
        tenant: action.tenant.as_str().to_string(),
        target_id: target_id.to_string(),
        action_mnemonic: action_mnemonic.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::QueuePriority;
    use crate::state_machine::OperationId;
    use rbe_core::tenant::Tenant;
    use rbe_core::types::DigestInfo;
    use rbe_fleet::{NetworkPolicy, ResourceLimits, WorkerRequirements};
    use rbe_proto::build::bazel::remote::execution::v2::RequestMetadata;

    fn sample_action(target: &str, mnemonic: &str, tenant: Option<&str>) -> ExecutableAction {
        ExecutableAction {
            operation_id: OperationId::generate(),
            action_digest: DigestInfo::new(&"a".repeat(64), 10).unwrap(),
            command: vec!["/bin/true".to_string()],
            timeout: Duration::from_secs(60),
            priority: QueuePriority::Medium,
            output_files: vec![],
            output_directories: vec![],
            working_directory: None,
            input_root_digest: None,
            environment_variables: vec![],
            do_not_cache: false,
            requirements: WorkerRequirements::default(),
            network: NetworkPolicy::default(),
            limits: ResourceLimits::default(),
            worker_losses: 0,
            oom_retries: 0,
            execution_priority: 0,
            metadata: Some(RequestMetadata {
                target_id: target.to_string(),
                action_mnemonic: mnemonic.to_string(),
                ..Default::default()
            }),
            tenant: tenant.and_then(Tenant::parse).unwrap_or_default(),
        }
    }

    #[test]
    fn rounding_and_headroom_follow_256mi_steps() {
        let mib = 1024_u64 * 1024;
        assert_eq!(ceil_256mi(0), 0);
        assert_eq!(ceil_256mi(1), 256 * mib);
        assert_eq!(ceil_256mi(256 * mib), 256 * mib);
        assert_eq!(ceil_256mi(256 * mib + 1), 512 * mib);
        assert_eq!(recommended_from_peak(1024 * mib), 1280 * mib);
        assert_eq!(recommended_from_peak(500 * mib), 768 * mib);
    }

    #[tokio::test]
    async fn cache_keys_by_tenant_target_and_mnemonic_and_requires_non_empty_metadata() {
        let cache = ActionSizingCache::new();
        let mib = 1024_u64 * 1024;

        let unnamed = sample_action("", "Rustc", Some("acme"));
        cache.record_success(&unnamed, 1024 * mib).await;
        assert_eq!(cache.hint(&unnamed).await, None);

        let acme = sample_action("//pkg:app", "Rustc", Some("acme"));
        let beta = sample_action("//pkg:app", "Rustc", Some("beta"));
        cache.record_success(&acme, 2048 * mib).await;
        assert_eq!(cache.hint(&acme).await, Some(2560 * mib));
        assert_eq!(cache.hint(&beta).await, None);

        cache.record_oom(&acme, 4096 * mib).await;
        assert_eq!(cache.hint(&acme).await, Some(4096 * mib));
        cache.record_oom(&acme, 3072 * mib).await;
        assert_eq!(cache.hint(&acme).await, Some(4096 * mib));
    }
}

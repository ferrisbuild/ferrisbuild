//! Per-tenant daily UTC CPU-minute quota enforced on the leader.
//!
//! Usage is tracked in the leader's memory and resets at UTC midnight (or on a
//! leader failover): this is a soft cost bound backed in HA by the hard worker
//! node cap and [`rbe_core::tenant::TenantCaps`]. The shared namespace
//! ([`Tenant::shared`]) is never throttled.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use rbe_core::tenant::{Tenant, TenantCpuLimits};

/// Seconds in one UTC calendar day.
const SECS_PER_DAY: u64 = 86_400;

/// CPU-milliseconds in one CPU-minute.
const CPU_MILLIS_PER_MINUTE: u128 = 60_000;

/// Default CPU allocation assumed when an action sets no `CPU` platform
/// property (1 vCPU = 1000 millicores).
const DEFAULT_CPU_MILLICORES: u32 = 1000;

/// Why a tenant's execution was refused for exhausting its daily CPU budget.
#[derive(Debug, Clone, PartialEq)]
pub struct CpuQuotaExceeded {
    pub tenant: String,
    pub used_cpu_minutes: f64,
    pub limit_cpu_minutes: u64,
}

impl std::fmt::Display for CpuQuotaExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "tenant {} exceeded daily CPU quota ({:.2}/{} CPU-min/day)",
            self.tenant, self.used_cpu_minutes, self.limit_cpu_minutes
        )
    }
}

type DynamicLimitFn = Arc<dyn Fn(&Tenant) -> Option<u64> + Send + Sync>;
type ClockFn = Arc<dyn Fn() -> u64 + Send + Sync>;

struct DailyUsage {
    utc_day: u64,
    used_cpu_ms: HashMap<Tenant, u128>,
}

/// Tracks worker CPU consumption per tenant within the current UTC day and
/// enforces configured daily CPU-minute limits.
pub struct TenantCpuQuota {
    limits: TenantCpuLimits,
    dynamic_limit: Option<DynamicLimitFn>,
    clock: ClockFn,
    usage: Mutex<DailyUsage>,
}

fn system_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// CPU-milliseconds consumed by an action running for `duration` with
/// `cpu_millicores` (defaulting to 1 CPU when `0`).
pub fn action_cpu_millis(duration: Duration, cpu_millicores: u32) -> u128 {
    let millicores = if cpu_millicores > 0 {
        u128::from(cpu_millicores)
    } else {
        u128::from(DEFAULT_CPU_MILLICORES)
    };
    duration
        .as_millis()
        .saturating_mul(millicores)
        .div_ceil(1000)
}

impl TenantCpuQuota {
    /// Creates a quota tracker from static env limits (`FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY`).
    pub fn new(limits: TenantCpuLimits) -> Self {
        Self::with_clock(limits, Arc::new(system_unix_secs))
    }

    fn with_clock(limits: TenantCpuLimits, clock: ClockFn) -> Self {
        let utc_day = clock() / SECS_PER_DAY;
        Self {
            limits,
            dynamic_limit: None,
            clock,
            usage: Mutex::new(DailyUsage {
                utc_day,
                used_cpu_ms: HashMap::new(),
            }),
        }
    }

    /// Attaches a live per-tenant override (for example from a reloadable
    /// `FERRIS_GITHUB_OIDC_CONFIG` file) checked before the env defaults.
    pub fn with_dynamic_limit(mut self, lookup: DynamicLimitFn) -> Self {
        self.dynamic_limit = Some(lookup);
        self
    }

    fn limit_minutes(&self, tenant: &Tenant) -> Option<u64> {
        if tenant.is_shared() {
            return None;
        }
        self.dynamic_limit
            .as_ref()
            .and_then(|lookup| lookup(tenant))
            .or_else(|| self.limits.limit_minutes(tenant))
    }

    fn current_day(&self) -> u64 {
        (self.clock)() / SECS_PER_DAY
    }

    /// Checks whether `tenant` still has daily CPU budget left for a new
    /// execution.
    pub fn check(&self, tenant: &Tenant) -> Result<(), CpuQuotaExceeded> {
        let Some(limit_minutes) = self.limit_minutes(tenant) else {
            return Ok(());
        };
        let today = self.current_day();
        let mut usage = self.usage.lock();
        if usage.utc_day != today {
            usage.used_cpu_ms.clear();
            usage.utc_day = today;
        }
        let used_ms = usage.used_cpu_ms.get(tenant).copied().unwrap_or(0);
        let limit_ms = u128::from(limit_minutes).saturating_mul(CPU_MILLIS_PER_MINUTE);
        if used_ms >= limit_ms {
            return Err(CpuQuotaExceeded {
                tenant: tenant.as_str().to_string(),
                used_cpu_minutes: used_ms as f64 / CPU_MILLIS_PER_MINUTE as f64,
                limit_cpu_minutes: limit_minutes,
            });
        }
        Ok(())
    }

    /// Records a completed worker execution for `tenant`, returning the
    /// CPU-seconds consumed for Prometheus metrics.
    pub fn record(&self, tenant: &Tenant, duration: Duration, cpu_millicores: u32) -> f64 {
        let cpu_ms = action_cpu_millis(duration, cpu_millicores);
        if cpu_ms == 0 {
            return 0.0;
        }
        if !tenant.is_shared() {
            let today = self.current_day();
            let mut usage = self.usage.lock();
            if usage.utc_day != today {
                usage.used_cpu_ms.clear();
                usage.utc_day = today;
            }
            let entry = usage.used_cpu_ms.entry(tenant.clone()).or_default();
            *entry = entry.saturating_add(cpu_ms);
        }
        cpu_ms as f64 / 1000.0
    }
}

impl Default for TenantCpuQuota {
    fn default() -> Self {
        Self::new(TenantCpuLimits::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn quota_rejects_exhausted_tenant_without_affecting_others_or_shared() {
        let now = Arc::new(AtomicU64::new(100 * SECS_PER_DAY + 60));
        let clock_ref = now.clone();
        let (limits, invalid) = TenantCpuLimits::parse("gh-rules-vite=1,gh-other=5");
        assert!(invalid.is_empty());
        let quota =
            TenantCpuQuota::with_clock(limits, Arc::new(move || clock_ref.load(Ordering::Relaxed)));

        let vite = Tenant::parse("gh-rules-vite").unwrap();
        let other = Tenant::parse("gh-other").unwrap();
        let shared = Tenant::shared();

        assert!(quota.check(&vite).is_ok());
        let cpu_secs = quota.record(&vite, Duration::from_secs(30), 2000);
        assert!((cpu_secs - 60.0).abs() < 1e-6);

        let err = quota.check(&vite).unwrap_err();
        assert_eq!(err.tenant, "gh-rules-vite");
        assert_eq!(err.limit_cpu_minutes, 1);

        assert!(quota.check(&other).is_ok());
        assert!(quota.check(&shared).is_ok());

        now.store(101 * SECS_PER_DAY + 1, Ordering::Relaxed);
        assert!(
            quota.check(&vite).is_ok(),
            "daily budget resets on the next UTC day"
        );
    }

    #[test]
    fn dynamic_limit_overrides_env_defaults() {
        let quota = TenantCpuQuota::default().with_dynamic_limit(Arc::new(|tenant| {
            (tenant.as_str() == "gh-rules-vite").then_some(1)
        }));
        let vite = Tenant::parse("gh-rules-vite").unwrap();
        quota.record(&vite, Duration::from_secs(60), 0);
        assert!(quota.check(&vite).is_err());
        assert!(quota.check(&Tenant::shared()).is_ok());
    }
}

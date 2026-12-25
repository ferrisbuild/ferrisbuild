//! REAPI `Execution` service: schedules actions on remote workers and
//! streams their long-running operations back to Bazel.
//!
//! `Execute` answers a cache hit with a completed operation right away.
//! Otherwise it enqueues the action, streams `done: false` updates every
//! [`OPERATION_POLL_INTERVAL`], and finishes with the `ExecuteResponse` as
//! soon as the operation's state machine reaches a terminal state. An
//! identical action already in flight is joined rather than run twice.
//! `WaitExecution` attaches to an operation that is already running and
//! finishes with the same response.
//!
//! The response and the Action Cache entry are produced once per execution
//! by [`ActionRecorder`], which the execution engine runs before it
//! publishes the result, so they do not depend on any client still
//! listening.
//!
//! The response status is `OK` for every action that ran to completion,
//! whatever its exit code (which travels in the `ActionResult`). It is
//! `DEADLINE_EXCEEDED` when the worker killed the action at its timeout, and
//! `INTERNAL` when the action could not run at all. A successful result is written to the Action
//! Cache unless the action is `do_not_cache`.

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::{debug, info, warn};

use crate::server::action_cache_service::{saved_execution_duration, ResultVerifier};
use crate::server::capabilities_service::PRIORITY_RANGE;
use crate::server::critical_actions::CriticalActions;
use crate::server::request_metadata::request_metadata;
use rbe_core::exec_path;
use rbe_core::role::Role;
use rbe_core::tenant::{request_membership, request_tenant, Tenant};
use rbe_core::types::DigestInfo;
use rbe_execution::engine::ResultRecorder;
use rbe_execution::output_handler::{OutputHandler, OutputResult};
use rbe_execution::quota::TenantCpuQuota;
use rbe_execution::results::ResultsStore;
use rbe_execution::scheduler::{ExecutableAction, MultiLevelScheduler, QueuePriority};
use rbe_execution::state_machine::{
    ExecutionStage, ExecutionStateMachine, OperationId, StateMachineManager,
};
use rbe_fleet::{
    ExecutionResult, InputStats, NetworkPolicy, OutputDirectory as WorkerOutputDirectory,
    OutputFile as WorkerOutputFile, OutputSymlink as WorkerOutputSymlink, PhaseTimestamps,
    ResourceLimits, WorkerRequirements,
};
use rbe_metrics::Metrics;
use rbe_proto::build::bazel::remote::execution::v2::{
    execution_server::{Execution, ExecutionServer},
    Action, ActionResult, Command, Digest, ExecuteRequest, ExecuteResponse, ExecutedActionMetadata,
    OutputDirectory, OutputFile, OutputSymlink, Platform, RequestMetadata, WaitExecutionRequest,
};
use rbe_proto::google::longrunning::{operation::Result as OpResult, Operation};
use rbe_proto::google::rpc::Status as RpcStatus;
use rbe_storage::cache::action_cache::{ActionCacheStore, CacheActionResult};
use rbe_storage::cache::action_cache_log::{ActionCacheLog, ActionInputs};
use rbe_storage::cas::{CasError, CasResult, CasStore, SharedCasBackend};

use prost::Message as ProstMessage;
use prost_types::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How often a running operation is polled and a progress update streamed.
const OPERATION_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Timeout applied to actions that declare none (or a non-positive one),
/// overridable with `FERRIS_DEFAULT_ACTION_TIMEOUT_SECS`. Bazel sets
/// `Action.timeout` only for tests, so this caps every remote build action;
/// it stays below `STALE_ACTION_AGE` so the action is killed, not dropped.
const DEFAULT_ACTION_TIMEOUT: Duration = Duration::from_secs(1800);

/// Operation updates buffered per client stream.
const OPERATION_CHANNEL_DEPTH: usize = 10;

/// Default gRPC message limit in both directions, overridable with
/// `FERRIS_MAX_GRPC_MSG_SIZE` (bytes).
const DEFAULT_MAX_GRPC_MSG_SIZE: usize = 100 * 1024 * 1024;

const EXECUTE_RESPONSE_TYPE_URL: &str =
    "type.googleapis.com/build.bazel.remote.execution.v2.ExecuteResponse";

/// `google.rpc.Code.DEADLINE_EXCEEDED`.
const RPC_DEADLINE_EXCEEDED: i32 = 4;

/// `google.rpc.Code.INTERNAL`.
const RPC_INTERNAL: i32 = 13;

/// `google.rpc.Code.NOT_FOUND`: how a missing blob is reported. REAPI asks
/// for `FAILED_PRECONDITION`, but Bazel retries Execute, uploading its inputs
/// again, only on `NOT_FOUND` (`RemoteRetrier.RETRIABLE_GRPC_EXEC_ERRORS`, still
/// so in 8.8.2), and on `FAILED_PRECONDITION` fails the action with exit 34. An
/// input Bazel only holds remotely then becomes a lost input it rebuilds.
const RPC_NOT_FOUND: i32 = 5;

const PRECONDITION_FAILURE_TYPE_URL: &str = "type.googleapis.com/google.rpc.PreconditionFailure";

/// `google.rpc.PreconditionFailure`, the detail REAPI asks for when inputs are
/// missing: one `MISSING` violation per blob, subject `blobs/<hash>/<size>`.
#[derive(Clone, PartialEq, prost::Message)]
struct PreconditionFailure {
    #[prost(message, repeated, tag = "1")]
    violations: Vec<Violation>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Violation {
    #[prost(string, tag = "1")]
    r#type: String,
    #[prost(string, tag = "2")]
    subject: String,
    #[prost(string, tag = "3")]
    description: String,
}

/// The `OK` status of an action that ran; the exit code is not a status.
fn ok_status() -> Option<RpcStatus> {
    Some(RpcStatus {
        code: 0,
        message: String::new(),
        details: vec![],
    })
}

/// The `MISSING` violations for `blobs`, subject `blobs/<hash>/<size>`.
fn missing_blobs_failure(blobs: &[DigestInfo]) -> PreconditionFailure {
    PreconditionFailure {
        violations: blobs
            .iter()
            .map(|blob| Violation {
                r#type: "MISSING".to_string(),
                subject: format!("blobs/{}/{}", blob.hash_to_string(), blob.size),
                description: String::new(),
            })
            .collect(),
    }
}

/// The [`RPC_NOT_FOUND`] an Execute call fails with when the Action or
/// Command it names is not in the CAS, with the `MISSING` violation in the
/// status details, so the client uploads it again and retries instead of
/// aborting.
fn missing_blob_error(message: String, blob: &DigestInfo) -> Status {
    let status = RpcStatus {
        code: RPC_NOT_FOUND,
        message: message.clone(),
        details: vec![Any {
            type_url: PRECONDITION_FAILURE_TYPE_URL.to_string(),
            value: missing_blobs_failure(std::slice::from_ref(blob)).encode_to_vec(),
        }],
    };
    Status::with_details(
        tonic::Code::NotFound,
        message,
        status.encode_to_vec().into(),
    )
}

/// The status of a worker result: [`RPC_NOT_FOUND`] with a `MISSING`
/// violation per blob when inputs were gone from the CAS, so Bazel uploads
/// them again or rebuilds them; `INTERNAL` with the worker's reason when the
/// action could not run otherwise; `DEADLINE_EXCEEDED` when it was killed at
/// its timeout; `OK` otherwise.
fn result_status(result: &ExecutionResult) -> Option<RpcStatus> {
    if !result.missing_blobs.is_empty() {
        let failure = missing_blobs_failure(&result.missing_blobs);
        return Some(RpcStatus {
            code: RPC_NOT_FOUND,
            message: result.error.clone().unwrap_or_default(),
            details: vec![Any {
                type_url: PRECONDITION_FAILURE_TYPE_URL.to_string(),
                value: failure.encode_to_vec(),
            }],
        });
    }
    let (code, message) = match (&result.error, result.timed_out) {
        (Some(error), _) => (RPC_INTERNAL, error.clone()),
        (None, true) => (
            RPC_DEADLINE_EXCEEDED,
            "action timed out and was killed".to_string(),
        ),
        (None, false) => return ok_status(),
    };
    Some(RpcStatus {
        code,
        message,
        details: vec![],
    })
}

/// An `ExecuteResponse` packed as the operation's result.
fn pack_response(response: &ExecuteResponse) -> OpResult {
    OpResult::Response(Any {
        type_url: EXECUTE_RESPONSE_TYPE_URL.to_string(),
        value: response.encode_to_vec(),
    })
}

fn operation(name: String, result: Option<OpResult>) -> Operation {
    Operation {
        name,
        metadata: None,
        done: result.is_some(),
        result,
    }
}

fn proto_output_files(files: &[WorkerOutputFile]) -> Vec<OutputFile> {
    files
        .iter()
        .map(|f| OutputFile {
            path: f.path.clone(),
            digest: Some(Digest {
                hash: f.digest.clone(),
                size_bytes: f.size_bytes,
            }),
            is_executable: f.is_executable,
            contents: vec![],
            node_properties: None,
        })
        .collect()
}

fn proto_output_directories(directories: &[WorkerOutputDirectory]) -> Vec<OutputDirectory> {
    directories
        .iter()
        .map(|d| OutputDirectory {
            path: d.path.clone(),
            tree_digest: Some(Digest {
                hash: d.digest.clone(),
                size_bytes: d.size_bytes,
            }),
            is_topologically_sorted: false,
            root_directory_digest: None,
        })
        .collect()
}

/// Symlink outputs in `output_symlinks`, the field for clients that send
/// `output_paths` (Bazel 7+); the deprecated per-kind fields stay empty.
fn proto_output_symlinks(symlinks: &[WorkerOutputSymlink]) -> Vec<OutputSymlink> {
    symlinks
        .iter()
        .map(|s| OutputSymlink {
            path: s.path.clone(),
            target: s.target.clone(),
            node_properties: None,
        })
        .collect()
}

/// A protobuf timestamp for Unix milliseconds; `None` for `0`, a phase that
/// did not happen.
fn timestamp_ms(ms: i64) -> Option<prost_types::Timestamp> {
    (ms > 0).then(|| prost_types::Timestamp {
        seconds: ms.div_euclid(1000),
        nanos: (ms.rem_euclid(1000) * 1_000_000) as i32,
    })
}

/// Records a cache hit served by `Execute` like one served by
/// `GetActionResult`; a request without invocation or target is not
/// attributed.
async fn record_cache_hit(log: &ActionCacheLog, caller: &RequestMetadata) {
    if caller.tool_invocation_id.is_empty() || caller.target_id.is_empty() {
        return;
    }
    log.record(
        &caller.tool_invocation_id,
        &caller.target_id,
        &caller.action_mnemonic,
        true,
    )
    .await;
}

/// Records what an execution materialized against the target of its
/// caller; a request without invocation or target is not attributed.
async fn record_inputs(log: &ActionCacheLog, caller: &RequestMetadata, stats: &InputStats) {
    if caller.tool_invocation_id.is_empty() || caller.target_id.is_empty() {
        return;
    }
    let inputs = ActionInputs {
        mnemonic: caller.action_mnemonic.clone(),
        files: stats.files,
        bytes: stats.bytes,
        groups: stats.groups.clone(),
    };
    log.record_inputs(&caller.tool_invocation_id, &caller.target_id, inputs)
        .await;
}

/// Records which worker produced the outputs of an execution, by exec path,
/// for the caller's invocation; a joined execution counts for each caller.
async fn record_placement(
    log: &ActionCacheLog,
    caller: &RequestMetadata,
    working_directory: &str,
    result: &ExecutionResult,
) {
    if caller.tool_invocation_id.is_empty() || result.worker_id.is_empty() {
        return;
    }
    let exec_path = |path: &str| match working_directory {
        "" => path.to_string(),
        dir => format!("{}/{}", dir.trim_end_matches('/'), path),
    };
    let outputs: Vec<String> = result
        .output_files
        .iter()
        .map(|f| exec_path(&f.path))
        .chain(result.output_directories.iter().map(|d| exec_path(&d.path)))
        .chain(result.output_symlinks.iter().map(|s| exec_path(&s.path)))
        .collect();
    log.record_placement(
        &caller.tool_invocation_id,
        &result.worker_id,
        outputs.iter().map(String::as_str),
    )
    .await;
}

/// The REAPI metadata of an execution: the worker, its phase timestamps and
/// `queued_at`, when the operation was created.
fn execution_metadata(
    result: &ExecutionResult,
    queued_at: Option<SystemTime>,
) -> ExecutedActionMetadata {
    let t: &PhaseTimestamps = &result.timestamps;
    ExecutedActionMetadata {
        worker: result.worker_id.clone(),
        queued_timestamp: queued_at.map(prost_types::Timestamp::from),
        worker_start_timestamp: timestamp_ms(t.worker_start_ms),
        worker_completed_timestamp: timestamp_ms(t.worker_completed_ms),
        input_fetch_start_timestamp: timestamp_ms(t.input_fetch_start_ms),
        input_fetch_completed_timestamp: timestamp_ms(t.input_fetch_completed_ms),
        execution_start_timestamp: timestamp_ms(t.execution_start_ms),
        execution_completed_timestamp: timestamp_ms(t.execution_completed_ms),
        output_upload_start_timestamp: timestamp_ms(t.output_upload_start_ms),
        output_upload_completed_timestamp: timestamp_ms(t.output_upload_completed_ms),
        ..Default::default()
    }
}

/// How long an execution spent in each phase it went through, from the
/// worker's timestamps and `queued_at`; a phase missing either end, or
/// running backwards across clocks, is left out.
fn phase_durations(
    result: &ExecutionResult,
    queued_at: Option<SystemTime>,
) -> Vec<(&'static str, Duration)> {
    let t = &result.timestamps;
    let queued_ms = queued_at
        .and_then(|q| q.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_millis() as i64);
    [
        ("queued", queued_ms, t.worker_start_ms),
        (
            "input_fetch",
            t.input_fetch_start_ms,
            t.input_fetch_completed_ms,
        ),
        ("setup", t.input_fetch_completed_ms, t.execution_start_ms),
        ("execution", t.execution_start_ms, t.execution_completed_ms),
        (
            "output_upload",
            t.output_upload_start_ms,
            t.output_upload_completed_ms,
        ),
        (
            "cleanup",
            t.output_upload_completed_ms,
            t.worker_completed_ms,
        ),
    ]
    .into_iter()
    .filter(|&(_, start, end)| start > 0 && end >= start)
    .map(|(phase, start, end)| (phase, Duration::from_millis((end - start) as u64)))
    .collect()
}

/// When the operation behind `sm` was created, on the wall clock.
fn queued_at(sm: &ExecutionStateMachine) -> Option<SystemTime> {
    SystemTime::now()
        .checked_sub(sm.elapsed())
        .filter(|t| *t > UNIX_EPOCH)
}

/// The `ActionResult` of a worker execution with the given stdout/stderr
/// representation (inline bytes or CAS digests).
#[allow(deprecated)]
fn worker_action_result(
    result: &ExecutionResult,
    queued_at: Option<SystemTime>,
    stdout_raw: Vec<u8>,
    stdout_digest: Option<Digest>,
    stderr_raw: Vec<u8>,
    stderr_digest: Option<Digest>,
) -> ActionResult {
    ActionResult {
        output_files: proto_output_files(&result.output_files),
        output_directories: proto_output_directories(&result.output_directories),
        exit_code: result.exit_code,
        stdout_raw,
        stdout_digest,
        stderr_raw,
        stderr_digest,
        execution_metadata: Some(execution_metadata(result, queued_at)),
        output_file_symlinks: vec![],
        output_symlinks: proto_output_symlinks(&result.output_symlinks),
        output_directory_symlinks: vec![],
    }
}

fn completed_response(action_result: ActionResult, result: &ExecutionResult) -> ExecuteResponse {
    let status = result_status(result);
    ExecuteResponse {
        result: Some(action_result),
        cached_result: false,
        message: status
            .as_ref()
            .map(|s| s.message.clone())
            .unwrap_or_default(),
        status,
        server_logs: HashMap::new(),
    }
}

/// The response for an operation that reached a terminal state without a
/// recorded result.
fn missing_result_response() -> ExecuteResponse {
    ExecuteResponse {
        result: None,
        cached_result: false,
        status: Some(RpcStatus {
            code: 2,
            message: "Execution result not found".to_string(),
            details: vec![],
        }),
        message: "Execution result not found".to_string(),
        server_logs: HashMap::new(),
    }
}

/// Inline bytes when `output` stayed inline, empty otherwise.
fn inline_bytes(output: &OutputResult) -> Vec<u8> {
    if output.is_inline() {
        output.raw.clone().unwrap_or_default()
    } else {
        Vec::new()
    }
}

fn output_digest(output: &OutputResult) -> Option<Digest> {
    output.digest.map(|d| Digest {
        hash: d.hash_to_string(),
        size_bytes: d.size,
    })
}

/// The non-empty names of a comma-separated list, trimmed.
fn parse_property_names(names: &str) -> Vec<String> {
    names
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect()
}

/// The `(name, value)` pairs of a REAPI platform, empty when there is none.
fn platform_properties(platform: Option<&Platform>) -> Vec<(String, String)> {
    platform
        .map(|p| {
            p.properties
                .iter()
                .map(|property| (property.name.clone(), property.value.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// The action digest of a request, or `INVALID_ARGUMENT`.
fn action_digest_of(digest: Option<Digest>) -> Result<DigestInfo, Status> {
    let digest = digest.ok_or_else(|| Status::invalid_argument("Missing action_digest"))?;
    DigestInfo::new(&digest.hash, digest.size_bytes)
        .map_err(|e| Status::invalid_argument(format!("Invalid action_digest: {}", e)))
}

/// Writes the result of an action that ran and exited `0` to the Action
/// Cache, so the next `Execute` or `GetActionResult` of the same digest hits.
async fn cache_success(
    action_cache: &dyn ActionCacheStore,
    digest: DigestInfo,
    result: &ExecutionResult,
    response: &ExecuteResponse,
) {
    if result.exit_code != 0 || result.error.is_some() || result.timed_out || result.oom_kills > 0 {
        return;
    }
    if let Some(action_result) = &response.result {
        action_cache
            .put(
                digest,
                CacheActionResult::new(digest, action_result.clone()),
            )
            .await;
        debug!("Cached result of {}", digest);
    }
}

/// The [`ResultRecorder`] of the server. For each finished execution it
/// builds the `ExecuteResponse` (stdout and stderr inline, or in the CAS when
/// large), writes a clean success to the Action Cache unless the action is
/// `do_not_cache`, and records the execution's phases and inputs.
pub struct ActionRecorder {
    action_cache: Arc<dyn ActionCacheStore>,
    cas: Arc<CasStore>,
    metrics: Option<Arc<Metrics>>,
    /// Where the inputs of each execution are recorded per target.
    action_cache_log: Option<Arc<ActionCacheLog>>,
}

impl ActionRecorder {
    pub fn new(action_cache: Arc<dyn ActionCacheStore>, cas_backend: SharedCasBackend) -> Self {
        Self::with_store(action_cache, Arc::new(CasStore::shared_only(cas_backend)))
    }

    /// Recorder storing large stdout/stderr blobs in each execution's own
    /// [`CasStore`] tenant namespace.
    pub fn with_store(action_cache: Arc<dyn ActionCacheStore>, cas: Arc<CasStore>) -> Self {
        Self {
            action_cache,
            cas,
            metrics: None,
            action_cache_log: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Records the inputs each execution materialized against the target and
    /// invocation of the `RequestMetadata` that enqueued it.
    pub fn with_action_cache_log(mut self, log: Arc<ActionCacheLog>) -> Self {
        self.action_cache_log = Some(log);
        self
    }

    #[cfg(test)]
    async fn response(
        &self,
        result: &ExecutionResult,
        queued_at: Option<SystemTime>,
    ) -> ExecuteResponse {
        self.response_for(&Tenant::shared(), result, queued_at)
            .await
    }

    /// The `ExecuteResponse` for a finished worker execution. Large stdout
    /// and stderr are stored in `tenant`'s CAS namespace and referenced by
    /// digest, small ones are inlined; if storing fails the output is inlined
    /// instead.
    async fn response_for(
        &self,
        tenant: &Tenant,
        result: &ExecutionResult,
        queued_at: Option<SystemTime>,
    ) -> ExecuteResponse {
        let stdout_result = self
            .output(tenant, "stdout", &result.stdout, result.stdout_digest)
            .await;
        let stderr_result = self
            .output(tenant, "stderr", &result.stderr, result.stderr_digest)
            .await;

        debug!(
            "Output handling: stdout_inline={}, stdout_stored={}, stderr_inline={}, stderr_stored={}",
            stdout_result.is_inline(),
            stdout_result.is_stored(),
            stderr_result.is_inline(),
            stderr_result.is_stored()
        );

        let action_result = worker_action_result(
            result,
            queued_at,
            inline_bytes(&stdout_result),
            output_digest(&stdout_result),
            inline_bytes(&stderr_result),
            output_digest(&stderr_result),
        );
        completed_response(action_result, result)
    }

    /// One stream of the response: the CAS digest the worker stored it
    /// under, or its inline bytes through the [`OutputHandler`] of `tenant`.
    async fn output(
        &self,
        tenant: &Tenant,
        name: &str,
        bytes: &[u8],
        stored: Option<DigestInfo>,
    ) -> OutputResult {
        if let Some(digest) = stored {
            return OutputResult::stored(digest);
        }
        let cas = match self.cas.for_tenant(tenant).await {
            Ok(cas) => cas,
            Err(e) => {
                warn!(
                    "Failed to open CAS namespace for {}: {}, using inline {}",
                    tenant, e, name
                );
                return OutputResult::inline(bytes.to_vec());
            }
        };
        OutputHandler::new(cas)
            .process_output(name, bytes.to_vec())
            .await
            .unwrap_or_else(|e| {
                warn!("Failed to process {}: {}, using inline", name, e);
                OutputResult::inline(bytes.to_vec())
            })
    }
}

#[async_trait::async_trait]
impl ResultRecorder for ActionRecorder {
    async fn record(
        &self,
        action: Option<&ExecutableAction>,
        state_machine: &ExecutionStateMachine,
        result: &ExecutionResult,
    ) -> ExecuteResponse {
        let queued_at = queued_at(state_machine);
        let response = self
            .response_for(&state_machine.tenant, result, queued_at)
            .await;
        if let Some(metrics) = &self.metrics {
            let outcome = match (&result.error, result.exit_code) {
                (Some(_), _) => "failed",
                (None, 0) => "success",
                (None, _) => "nonzero",
            };
            metrics.record_tenant_execution(
                &state_machine.tenant,
                outcome,
                result.execution_duration,
            );
        }
        if let Some(action) = action.filter(|action| !action.do_not_cache) {
            cache_success(&*self.action_cache, action.key(), result, &response).await;
        }
        let caller = action.and_then(|action| action.metadata.as_ref());
        if let Some(metrics) = &self.metrics {
            let mnemonic = caller.map_or("", |m| m.action_mnemonic.as_str());
            for (phase, duration) in phase_durations(result, queued_at) {
                metrics.record_execution_phase(phase, mnemonic, duration);
            }
            if let Some(stats) = &result.input_stats {
                metrics.record_execution_inputs(mnemonic, stats.files, stats.bytes);
                metrics.record_input_sources(stats);
            }
            metrics.record_execution_memory(mnemonic, result.oom_kills, result.memory_peak_bytes);
        }
        if let (Some(log), Some(caller), Some(stats)) =
            (&self.action_cache_log, caller, &result.input_stats)
        {
            record_inputs(log, caller, stats).await;
        }
        response
    }
}

/// Sends `done: false` updates of `name` every [`OPERATION_POLL_INTERVAL`]
/// until the operation behind `sm` reaches a terminal stage, and returns
/// whether the client is still there to receive its outcome.
async fn until_finished(
    sm: &ExecutionStateMachine,
    name: &str,
    tx: &mpsc::Sender<Result<Operation, Status>>,
    role: &Role,
) -> bool {
    let _watch = sm.watch();
    let mut keepalive = tokio::time::interval(OPERATION_POLL_INTERVAL);
    keepalive.tick().await;
    loop {
        tokio::select! {
            () = sm.wait_terminal() => return true,
            () = tx.closed() => return false,
            () = role.closed() => {
                let _ = tx.send(Err(Role::closed_status())).await;
                return false;
            }
            _ = keepalive.tick() => {
                if tx.send(Ok(operation(name.to_string(), None))).await.is_err() {
                    return false;
                }
            }
        }
    }
}

/// `Execution` over the scheduler, worker results and the Action Cache.
pub struct ExecutionService {
    scheduler: Arc<MultiLevelScheduler>,
    state_manager: Arc<StateMachineManager>,
    l1_cache: Arc<dyn ActionCacheStore>,
    results_store: Arc<ResultsStore>,
    cas: Arc<CasStore>,
    critical_actions: CriticalActions,
    default_action_timeout: Duration,
    metrics: Option<Arc<Metrics>>,
    /// Where the worker of each execution is recorded per invocation.
    action_cache_log: Option<Arc<ActionCacheLog>>,
    /// Checks a cache hit's outputs before `Execute` serves it.
    verifier: Arc<ResultVerifier>,
    /// Platform properties accepted beyond the known ones, from
    /// `FERRIS_EXTRA_PLATFORM_PROPERTIES` (comma-separated names); see
    /// [`WorkerRequirements::from_platform_with`].
    extra_platform_properties: Vec<String>,
    /// Executions are taken only while this replica leads and is not
    /// draining; operation streams end when it closes.
    role: Role,
    /// Optional per-tenant daily UTC CPU-minute quota enforced before queuing.
    cpu_quota: Option<Arc<TenantCpuQuota>>,
    /// Optional live kill switch rejecting disabled tenants.
    tenant_disabled: Option<super::auth::TenantDisabledFn>,
    /// Optional predicate identifying public (GitHub OIDC) tenants that must
    /// execute in the isolated public worker pool without network access.
    public_tenant: Option<super::auth::PublicTenantFn>,
}

impl ExecutionService {
    pub fn new(
        scheduler: Arc<MultiLevelScheduler>,
        state_manager: Arc<StateMachineManager>,
        l1_cache: Arc<dyn ActionCacheStore>,
        results_store: Arc<ResultsStore>,
        cas_backend: SharedCasBackend,
    ) -> Self {
        Self::with_store(
            scheduler,
            state_manager,
            l1_cache,
            results_store,
            Arc::new(CasStore::shared_only(cas_backend)),
        )
    }

    /// `Execution` backed by a tenant-partitioned [`CasStore`] with explicit
    /// local defaults, never reading `FERRIS_*` process environment variables.
    pub fn local_with_store(
        scheduler: Arc<MultiLevelScheduler>,
        state_manager: Arc<StateMachineManager>,
        l1_cache: Arc<dyn ActionCacheStore>,
        results_store: Arc<ResultsStore>,
        cas: Arc<CasStore>,
    ) -> Self {
        Self {
            scheduler,
            state_manager,
            l1_cache,
            results_store,
            verifier: Arc::new(ResultVerifier::with_store(cas.clone())),
            cas,
            critical_actions: CriticalActions::default(),
            default_action_timeout: DEFAULT_ACTION_TIMEOUT,
            metrics: None,
            action_cache_log: None,
            extra_platform_properties: Vec::new(),
            role: Role::standalone(),
            cpu_quota: None,
            tenant_disabled: None,
            public_tenant: None,
        }
    }

    /// `Execution` backed by a tenant-partitioned [`CasStore`].
    pub fn with_store(
        scheduler: Arc<MultiLevelScheduler>,
        state_manager: Arc<StateMachineManager>,
        l1_cache: Arc<dyn ActionCacheStore>,
        results_store: Arc<ResultsStore>,
        cas: Arc<CasStore>,
    ) -> Self {
        Self {
            scheduler,
            state_manager,
            l1_cache,
            results_store,
            verifier: Arc::new(ResultVerifier::with_store(cas.clone())),
            cas,
            critical_actions: CriticalActions::default(),
            default_action_timeout: rbe_core::env::parsed("FERRIS_DEFAULT_ACTION_TIMEOUT_SECS")
                .filter(|&secs| secs > 0)
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_ACTION_TIMEOUT),
            metrics: None,
            action_cache_log: None,
            extra_platform_properties: rbe_core::env::var("FERRIS_EXTRA_PLATFORM_PROPERTIES")
                .map(|names| parse_property_names(&names))
                .unwrap_or_default(),
            role: Role::standalone(),
            cpu_quota: None,
            tenant_disabled: None,
            public_tenant: None,
        }
    }

    /// Enforces daily UTC CPU-minute limits per tenant before enqueuing.
    pub fn with_cpu_quota(mut self, quota: Arc<TenantCpuQuota>) -> Self {
        self.cpu_quota = Some(quota);
        self
    }

    /// Rejects `Execute` calls for any tenant disabled by the live kill switch.
    pub fn with_tenant_disabled(mut self, check: super::auth::TenantDisabledFn) -> Self {
        self.tenant_disabled = Some(check);
        self
    }

    /// Forces matching public tenants onto `WorkerPool::public()` and denies
    /// `Network=on` regardless of client platform properties.
    pub fn with_public_tenant(mut self, check: super::auth::PublicTenantFn) -> Self {
        self.public_tenant = Some(check);
        self
    }

    /// Serves executions only while `role` leads and is not draining.
    pub fn with_role(mut self, role: Role) -> Self {
        self.role = role;
        self
    }

    /// Accepts the platform properties `names` beyond the known ones.
    pub fn with_extra_platform_properties(mut self, names: Vec<String>) -> Self {
        self.extra_platform_properties = names;
        self
    }

    /// Records which worker produced the outputs of each execution, per
    /// invocation of every caller, joined ones included.
    pub fn with_action_cache_log(mut self, log: Arc<ActionCacheLog>) -> Self {
        self.action_cache_log = Some(log);
        self
    }

    /// Shares the cache-hit verifier (and its verified trees) with the
    /// `ActionCache` service.
    pub fn with_verifier(mut self, verifier: Arc<ResultVerifier>) -> Self {
        self.verifier = verifier;
        self
    }

    /// Counts the cache hits `Execute` drops because their outputs left the
    /// CAS in `metrics`.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Promotes the `critical_actions` to the critical path by their
    /// `RequestMetadata` (see [`CriticalActions::properties_for`]).
    pub fn with_critical_actions(mut self, critical_actions: CriticalActions) -> Self {
        self.critical_actions = critical_actions;
        self
    }

    /// The tonic server for this service, with message limits of
    /// [`DEFAULT_MAX_GRPC_MSG_SIZE`] unless `FERRIS_MAX_GRPC_MSG_SIZE` is set.
    pub fn into_service(self) -> ExecutionServer<Self> {
        let max_msg_size =
            rbe_core::env::parsed_or("FERRIS_MAX_GRPC_MSG_SIZE", DEFAULT_MAX_GRPC_MSG_SIZE);
        self.into_service_with_max_msg_size(max_msg_size)
    }

    /// The tonic server for local mode using [`DEFAULT_MAX_GRPC_MSG_SIZE`]
    /// without reading `FERRIS_MAX_GRPC_MSG_SIZE`.
    pub fn into_local_service(self) -> ExecutionServer<Self> {
        self.into_service_with_max_msg_size(DEFAULT_MAX_GRPC_MSG_SIZE)
    }

    fn into_service_with_max_msg_size(self, max_msg_size: usize) -> ExecutionServer<Self> {
        ExecutionServer::new(self)
            .max_decoding_message_size(max_msg_size)
            .max_encoding_message_size(max_msg_size)
    }

    /// The schedulable form of a request: its `Action` and `Command` are read
    /// from the CAS, which must already hold both (`NOT_FOUND` otherwise).
    ///
    /// Outputs come from `Command.output_paths` when set, and from the
    /// deprecated `output_files`/`output_directories` otherwise. The worker
    /// requirements come from `Action.platform`, or from the deprecated
    /// `Command.platform` when the action has none, plus whatever the
    /// configured critical actions add for its `metadata`; an unsupported
    /// platform is `INVALID_ARGUMENT`.
    async fn create_executable_action(
        &self,
        req: ExecuteRequest,
        metadata: Option<&RequestMetadata>,
        operation_id: OperationId,
        tenant: Tenant,
        is_public: bool,
    ) -> Result<ExecutableAction, Status> {
        let action_digest = action_digest_of(req.action_digest.clone())?;
        let execution_priority = req.execution_policy.as_ref().map_or(0, |policy| {
            policy
                .priority
                .clamp(PRIORITY_RANGE.min_priority, PRIORITY_RANGE.max_priority)
        });
        let cas = self
            .cas
            .for_tenant(&tenant)
            .await
            .map_err(|e| Status::internal(format!("Failed to open tenant CAS: {e}")))?;

        let action = match Self::fetch_action(&cas, &action_digest).await {
            Ok(Some(action)) => action,
            Ok(None) => {
                warn!(
                    "Action not found in CAS: {}",
                    action_digest.hash_to_string()
                );
                return Err(missing_blob_error(
                    format!("Action not found: {}", action_digest.hash_to_string()),
                    &action_digest,
                ));
            }
            Err(e) => {
                warn!("Failed to fetch action from CAS: {}", e);
                return Err(Status::internal("Failed to fetch action"));
            }
        };

        let command_digest = action
            .command_digest
            .ok_or_else(|| Status::invalid_argument("Action missing command_digest"))?;
        let command_digest_info = DigestInfo::new(&command_digest.hash, command_digest.size_bytes)
            .map_err(|e| Status::invalid_argument(format!("Invalid command_digest: {}", e)))?;

        let command = match Self::fetch_command(&cas, &command_digest_info).await {
            Ok(Some(cmd)) => cmd,
            Ok(None) => {
                warn!(
                    "Command not found in CAS: {}",
                    command_digest_info.hash_to_string()
                );
                return Err(missing_blob_error(
                    format!(
                        "Command not found: {}",
                        command_digest_info.hash_to_string()
                    ),
                    &command_digest_info,
                ));
            }
            Err(e) => {
                warn!("Failed to fetch command from CAS: {}", e);
                return Err(Status::internal("Failed to fetch command"));
            }
        };

        let input_root_digest = action
            .input_root_digest
            .map(|d| DigestInfo::new(&d.hash, d.size_bytes))
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("Invalid input_root_digest: {}", e)))?;

        let (output_files, output_directories) = if !command.output_paths.is_empty() {
            (command.output_paths.clone(), vec![])
        } else {
            #[allow(deprecated)]
            (command.output_files, command.output_directories)
        };
        if let Some(path) = std::iter::once(&command.working_directory)
            .filter(|dir| !dir.is_empty())
            .chain(&output_files)
            .chain(&output_directories)
            .find(|path| !exec_path::is_clean_relative(path))
        {
            return Err(Status::invalid_argument(format!(
                "Invalid path {path:?} in the command: the working directory and \
                 output paths must be relative paths of plain names"
            )));
        }

        #[allow(deprecated)]
        let platform = action
            .platform
            .as_ref()
            .filter(|p| !p.properties.is_empty())
            .or(command.platform.as_ref());
        let mut properties = platform_properties(platform);
        if is_public {
            if let Some((_, requested_pool)) = properties
                .iter()
                .find(|(name, value)| name == "Pool" && value != rbe_fleet::WorkerPool::PUBLIC)
            {
                return Err(Status::permission_denied(format!(
                    "public tenants may only execute in pool {:?}, not {:?}",
                    rbe_fleet::WorkerPool::PUBLIC,
                    requested_pool
                )));
            }
            properties.retain(|(name, _)| name != "Pool");
        } else {
            let critical = self.critical_actions.properties_for(metadata, &properties);
            if !critical.is_empty() {
                debug!("Critical action {}: adding {:?}", action_digest, critical);
                properties.extend(critical);
            }
        }
        let mut requirements =
            WorkerRequirements::from_platform_with(&properties, &self.extra_platform_properties)
                .map_err(|e| Status::invalid_argument(format!("Unsupported platform: {e}")))?;
        requirements.tenant = tenant.clone();
        if is_public {
            requirements.pool = rbe_fleet::WorkerPool::public();
        }
        let priority = QueuePriority::from_platform(&properties)
            .map_err(|e| Status::invalid_argument(format!("Unsupported platform: {e}")))?;
        let mut network = NetworkPolicy::from_platform(&properties)
            .map_err(|e| Status::invalid_argument(format!("Unsupported platform: {e}")))?;
        if is_public {
            if network == NetworkPolicy::On {
                return Err(Status::permission_denied(
                    "Network=on is not permitted for public tenants",
                ));
            }
            network = NetworkPolicy::Off;
        }
        let limits = ResourceLimits::from_platform(&properties)
            .map_err(|e| Status::invalid_argument(format!("Unsupported platform: {e}")))?;

        let timeout = action
            .timeout
            .filter(|d| d.seconds > 0)
            .map(|d| Duration::from_secs(d.seconds as u64))
            .unwrap_or(self.default_action_timeout);

        Ok(ExecutableAction {
            operation_id,
            action_digest,
            command: command.arguments,
            timeout,
            priority,
            output_files,
            output_directories,
            working_directory: Some(command.working_directory).filter(|w| !w.is_empty()),
            input_root_digest,
            environment_variables: command
                .environment_variables
                .into_iter()
                .map(|v| (v.name, v.value))
                .collect(),
            do_not_cache: action.do_not_cache,
            requirements,
            network,
            limits,
            worker_losses: 0,
            oom_retries: 0,
            metadata: metadata.cloned(),
            execution_priority,
            tenant,
        })
    }

    async fn fetch_action(
        cas: &SharedCasBackend,
        digest: &DigestInfo,
    ) -> CasResult<Option<Action>> {
        let Some(bytes) = cas.read(digest).await? else {
            return Ok(None);
        };
        Action::decode(bytes)
            .map(Some)
            .map_err(|e| CasError::InvalidData(format!("Failed to decode Action: {}", e)))
    }

    async fn fetch_command(
        cas: &SharedCasBackend,
        digest: &DigestInfo,
    ) -> CasResult<Option<Command>> {
        let Some(bytes) = cas.read(digest).await? else {
            return Ok(None);
        };
        Command::decode(bytes)
            .map(Some)
            .map_err(|e| CasError::InvalidData(format!("Failed to decode Command: {}", e)))
    }

    /// The completed operation for a cached `ActionResult`.
    fn cached_operation(digest: &DigestInfo, cached: ActionResult) -> Operation {
        let response = ExecuteResponse {
            result: Some(cached),
            cached_result: true,
            status: ok_status(),
            message: String::new(),
            server_logs: HashMap::new(),
        };
        operation(
            format!("operations/{}", digest),
            Some(pack_response(&response)),
        )
    }
}

#[tonic::async_trait]
impl Execution for ExecutionService {
    type ExecuteStream = ReceiverStream<Result<Operation, Status>>;

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<ReceiverStream<Result<Operation, Status>>>, Status> {
        let metadata = request_metadata(&request);
        let tenant = request_tenant(&request, &request.get_ref().instance_name)?;
        let is_public = request
            .extensions()
            .get::<rbe_core::principal::Principal>()
            .is_some_and(|p| p.issuer.is_github())
            || self
                .public_tenant
                .as_ref()
                .is_some_and(|check| check(&tenant));
        let req = request.into_inner();
        let digest_info = action_digest_of(req.action_digest.clone())?;
        let key = tenant.scope(&digest_info);

        info!(
            "Execution::Execute digest={} tenant={}",
            digest_info, tenant
        );
        self.role.require_executions()?;
        if self
            .tenant_disabled
            .as_ref()
            .is_some_and(|disabled| disabled(&tenant))
        {
            return Err(Status::permission_denied(format!(
                "tenant {tenant} is disabled by kill switch"
            )));
        }

        let (tx, rx) = tokio::sync::mpsc::channel(OPERATION_CHANNEL_DEPTH);

        if !req.skip_cache_lookup {
            if let Some(cached_result) = self.l1_cache.get(&key).await {
                match self
                    .verifier
                    .missing_blobs_for(&tenant, &cached_result.proto)
                    .await
                {
                    Ok(0) => {
                        info!("Cache hit for action {}", digest_info);
                        if let (Some(metrics), Some(saved)) = (
                            &self.metrics,
                            saved_execution_duration(&cached_result.proto),
                        ) {
                            metrics.record_action_cache_saved_execution(saved);
                        }
                        if let (Some(log), Some(caller)) = (&self.action_cache_log, &metadata) {
                            record_cache_hit(log, caller).await;
                        }
                        let op = Self::cached_operation(&digest_info, cached_result.proto);
                        let _ = tx.send(Ok(op)).await;
                        return Ok(Response::new(ReceiverStream::new(rx)));
                    }
                    Ok(missing) => {
                        warn!(
                            "Cache hit for action {} references {} blob(s) no longer in the CAS; executing it",
                            digest_info, missing
                        );
                        if let Some(metrics) = &self.metrics {
                            metrics.record_action_cache_stale_hit();
                        }
                        self.l1_cache.remove(&key).await;
                    }
                    Err(e) => warn!(
                        "Could not verify the cache hit for action {}: {}; executing it",
                        digest_info, e
                    ),
                }
            }
        }

        if let Some(quota) = &self.cpu_quota {
            if let Err(exceeded) = quota.check(&tenant) {
                warn!("Execution::Execute refused: {exceeded}");
                return Err(Status::resource_exhausted(exceeded.to_string()));
            }
        }

        let operation_id = OperationId::generate();
        let sm = self
            .state_manager
            .create_machine_for(operation_id, key, tenant.clone());
        let action = match self
            .create_executable_action(req, metadata.as_ref(), operation_id, tenant, is_public)
            .await
        {
            Ok(action) => action,
            Err(e) => {
                self.state_manager.remove_machine(operation_id);
                let _ = tx.send(Err(e)).await;
                return Ok(Response::new(ReceiverStream::new(rx)));
            }
        };
        if let Err(e) = sm.transition_to(ExecutionStage::Queued).await {
            self.state_manager.remove_machine(operation_id);
            warn!("Operation {} cannot be queued: {}", operation_id, e);
            let _ = tx
                .send(Err(Status::internal("Failed to queue action")))
                .await;
            return Ok(Response::new(ReceiverStream::new(rx)));
        }

        let working_directory = action.working_directory.clone().unwrap_or_default();
        let owner = match self.scheduler.enqueue(action, sm.clone()) {
            Ok(owner) => owner,
            Err(e) => {
                self.state_manager.remove_machine(operation_id);
                warn!("Failed to enqueue action: {}", e);
                let _ = tx
                    .send(Err(Status::internal("Failed to enqueue action")))
                    .await;
                return Ok(Response::new(ReceiverStream::new(rx)));
            }
        };
        let (operation_id, sm) = if owner == operation_id {
            info!("Enqueued operation {}", operation_id);
            (operation_id, sm)
        } else {
            self.state_manager.remove_machine(operation_id);
            match self.state_manager.get_machine(owner) {
                Some(existing) => {
                    info!("Joined in-flight operation {} for {}", owner, digest_info);
                    (owner, existing)
                }
                None => {
                    warn!("In-flight operation {} has no state machine", owner);
                    let _ = tx
                        .send(Err(Status::internal("In-flight operation lost")))
                        .await;
                    return Ok(Response::new(ReceiverStream::new(rx)));
                }
            }
        };

        let name = format!("operations/{}", operation_id.0);
        let _ = tx.send(Ok(operation(name.clone(), None))).await;

        let results_store = self.results_store.clone();
        let placement_log = self.action_cache_log.clone();
        let role = self.role.clone();
        tokio::spawn(async move {
            if !until_finished(&sm, &name, &tx, &role).await {
                return;
            }
            let response = match results_store.get(operation_id) {
                Some(finished) => {
                    if let (Some(log), Some(caller)) = (&placement_log, &metadata) {
                        record_placement(log, caller, &working_directory, &finished.result).await;
                    }
                    finished.response
                }
                None => {
                    warn!("No result found for operation {}", operation_id.0);
                    missing_result_response()
                }
            };
            let _ = tx
                .send(Ok(operation(name, Some(pack_response(&response)))))
                .await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type WaitExecutionStream = ReceiverStream<Result<Operation, Status>>;

    /// Streams updates of an operation started by `Execute`, named
    /// `operations/<id>`, and finishes with the same `ExecuteResponse`
    /// `Execute` sends; `NOT_FOUND` when no such operation is tracked, or
    /// when it runs for a tenant the caller does not belong to.
    async fn wait_execution(
        &self,
        request: Request<WaitExecutionRequest>,
    ) -> Result<Response<ReceiverStream<Result<Operation, Status>>>, Status> {
        let membership = request_membership(&request);
        let req = request.into_inner();
        info!("Execution::WaitExecution name={}", req.name);
        self.role.require_leader()?;

        let (tx, rx) = tokio::sync::mpsc::channel(OPERATION_CHANNEL_DEPTH);

        let op_id: u64 = req
            .name
            .trim_start_matches("operations/")
            .parse()
            .map_err(|_| Status::invalid_argument("Invalid operation name"))?;
        let op_id = OperationId(op_id);
        let results_store = self.results_store.clone();
        let role = self.role.clone();

        let Some(sm) = self
            .state_manager
            .get_machine(op_id)
            .filter(|sm| membership.includes(&sm.tenant))
        else {
            let _ = tx.send(Err(Status::not_found("Operation not found"))).await;
            return Ok(Response::new(ReceiverStream::new(rx)));
        };

        tokio::spawn(async move {
            if !until_finished(&sm, &req.name, &tx, &role).await {
                return;
            }
            let response = match results_store.get(op_id) {
                Some(finished) => finished.response,
                None => {
                    warn!("No result found for operation {}", op_id.0);
                    missing_result_response()
                }
            };
            let _ = tx
                .send(Ok(operation(req.name, Some(pack_response(&response)))))
                .await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rbe_proto::build::bazel::remote::execution::v2::command::EnvironmentVariable;
    use rbe_storage::cache::action_cache::L1ActionCache;
    use rbe_storage::cas::backends::DiskBackend;
    use rbe_storage::cas::CasBackend;
    use tempfile::TempDir;
    use tokio_stream::StreamExt;

    fn digest_of(data: &[u8]) -> (DigestInfo, Digest) {
        use sha2::{Digest as _, Sha256};
        let hash = hex::encode(Sha256::digest(data));
        let info = DigestInfo::new(&hash, data.len() as i64).unwrap();
        (
            info,
            Digest {
                hash,
                size_bytes: data.len() as i64,
            },
        )
    }

    struct Fixture {
        _temp: TempDir,
        cas: Arc<DiskBackend>,
        action_cache: Arc<L1ActionCache>,
        service: ExecutionService,
    }

    async fn fixture() -> Fixture {
        let temp = TempDir::new().unwrap();
        let cas = Arc::new(DiskBackend::new(temp.path()).await.unwrap());
        let action_cache = Arc::new(L1ActionCache::default());
        let service = ExecutionService::new(
            Arc::new(MultiLevelScheduler::new()),
            Arc::new(StateMachineManager::new()),
            action_cache.clone(),
            Arc::new(ResultsStore::new()),
            cas.clone(),
        );
        Fixture {
            _temp: temp,
            cas,
            action_cache,
            service,
        }
    }

    #[tokio::test]
    async fn an_operation_is_followed_only_by_callers_of_its_tenant() {
        use rbe_core::principal::{Principal, Role as CredentialRole};
        use rbe_core::tenant::Membership;
        let f = fixture().await;
        let digest = DigestInfo::new(&"a".repeat(64), 1).unwrap();
        let acme = Tenant::parse("acme").unwrap();
        f.service
            .state_manager
            .create_machine_for(OperationId(7), acme.scope(&digest), acme);
        let wait = |tenant: &str| {
            let mut request = Request::new(WaitExecutionRequest {
                name: "operations/7".to_string(),
            });
            request.extensions_mut().insert(Principal {
                role: CredentialRole::Client,
                name: "static:test".to_string(),
                membership: Membership::Of(vec![Tenant::parse(tenant).unwrap()]),
                sandboxes: false,
                readonly: false,
                issuer: rbe_core::principal::IssuerKind::Primary,
                worker_pool: rbe_fleet::WorkerPool::default_pool(),
                native_ci: None,
            });
            request
        };

        let mut foreign = f
            .service
            .wait_execution(wait("globex"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            foreign.next().await.unwrap().unwrap_err().code(),
            tonic::Code::NotFound
        );
        let mut own = f
            .service
            .wait_execution(wait("acme"))
            .await
            .unwrap()
            .into_inner();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), own.next())
                .await
                .is_err(),
            "its own tenant follows the running operation"
        );
    }

    /// Stores a `Command` and an `Action` pointing at it, and returns the
    /// action digest.
    async fn store_action(cas: &DiskBackend, command: Command, do_not_cache: bool) -> Digest {
        store_action_on(cas, command, do_not_cache, None).await
    }

    async fn store_action_on(
        cas: &DiskBackend,
        command: Command,
        do_not_cache: bool,
        platform: Option<Platform>,
    ) -> Digest {
        let command_bytes = command.encode_to_vec();
        let (command_info, command_digest) = digest_of(&command_bytes);
        cas.write(&command_info, Bytes::from(command_bytes))
            .await
            .unwrap();
        let action = Action {
            command_digest: Some(command_digest),
            do_not_cache,
            platform,
            ..Default::default()
        };
        let action_bytes = action.encode_to_vec();
        let (action_info, action_digest) = digest_of(&action_bytes);
        cas.write(&action_info, Bytes::from(action_bytes))
            .await
            .unwrap();
        action_digest
    }

    fn execute_request(action_digest: Digest) -> ExecuteRequest {
        ExecuteRequest {
            action_digest: Some(action_digest),
            ..Default::default()
        }
    }

    fn worker_result(exit_code: i32, error: Option<&str>) -> ExecutionResult {
        ExecutionResult {
            execution_id: "exec-1".to_string(),
            exit_code,
            stdout: vec![],
            stderr: vec![],
            stdout_digest: None,
            stderr_digest: None,
            output_files: vec![],
            output_directories: vec![],
            output_symlinks: vec![],
            execution_duration: Duration::ZERO,
            error: error.map(str::to_string),
            missing_blobs: vec![],
            timed_out: false,
            worker_id: String::new(),
            timestamps: PhaseTimestamps::default(),
            input_stats: None,
            oom_kills: 0,
            memory_peak_bytes: None,
        }
    }

    #[tokio::test]
    async fn a_command_with_an_absolute_or_climbing_path_is_invalid() {
        let f = fixture().await;
        #[allow(deprecated)]
        let commands = [
            Command {
                working_directory: "../other".into(),
                ..Default::default()
            },
            Command {
                output_paths: vec!["bazel-out/ok".into(), "/etc/passwd".into()],
                ..Default::default()
            },
            Command {
                output_files: vec!["out/../../exec-2/secret".into()],
                ..Default::default()
            },
            Command {
                output_directories: vec!["./gen".into()],
                ..Default::default()
            },
        ];
        for command in commands {
            let shown = format!("{command:?}");
            let command = Command {
                arguments: vec!["/bin/true".into()],
                ..command
            };
            let digest = store_action(&f.cas, command, true).await;
            let refused = f
                .service
                .create_executable_action(
                    execute_request(digest),
                    None,
                    OperationId::generate(),
                    Tenant::shared(),
                    false,
                )
                .await
                .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{shown}");
        }
    }

    #[tokio::test]
    async fn the_command_environment_working_directory_and_do_not_cache_reach_the_action() {
        let f = fixture().await;
        let command = Command {
            arguments: vec!["/bin/bash".into(), "-c".into(), "true".into()],
            environment_variables: vec![
                EnvironmentVariable {
                    name: "LANG".into(),
                    value: "C.UTF-8".into(),
                },
                EnvironmentVariable {
                    name: "PATH".into(),
                    value: "/bin".into(),
                },
            ],
            working_directory: "pkg/sub".into(),
            ..Default::default()
        };
        let digest = store_action(&f.cas, command, true).await;

        let action = f
            .service
            .create_executable_action(
                execute_request(digest),
                None,
                OperationId::generate(),
                Tenant::shared(),
                false,
            )
            .await
            .unwrap();

        assert_eq!(action.working_directory.as_deref(), Some("pkg/sub"));
        assert_eq!(
            action.environment_variables,
            vec![
                ("LANG".to_string(), "C.UTF-8".to_string()),
                ("PATH".to_string(), "/bin".to_string()),
            ]
        );
        assert!(action.do_not_cache);
    }

    #[tokio::test]
    async fn an_action_without_timeout_gets_the_default_one() {
        let f = fixture().await;
        let digest = store_action(&f.cas, Command::default(), false).await;
        let action = f
            .service
            .create_executable_action(
                execute_request(digest),
                None,
                OperationId::generate(),
                Tenant::shared(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(action.timeout, DEFAULT_ACTION_TIMEOUT);
    }

    #[tokio::test]
    async fn an_empty_working_directory_means_the_input_root() {
        let f = fixture().await;
        let digest = store_action(&f.cas, Command::default(), false).await;
        let action = f
            .service
            .create_executable_action(
                execute_request(digest),
                None,
                OperationId::generate(),
                Tenant::shared(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(action.working_directory, None);
        assert!(!action.do_not_cache);
    }

    fn platform(pairs: &[(&str, &str)]) -> Platform {
        use rbe_proto::build::bazel::remote::execution::v2::platform::Property;
        Platform {
            properties: pairs
                .iter()
                .map(|(name, value)| Property {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
        }
    }

    async fn requirements_for(
        f: &Fixture,
        action_platform: Option<Platform>,
        command_platform: Option<Platform>,
    ) -> Result<WorkerRequirements, Status> {
        #[allow(deprecated)]
        let command = Command {
            platform: command_platform,
            ..Default::default()
        };
        let digest = store_action_on(&f.cas, command, false, action_platform).await;
        f.service
            .create_executable_action(
                execute_request(digest),
                None,
                OperationId::generate(),
                Tenant::shared(),
                false,
            )
            .await
            .map(|action| action.requirements)
    }

    #[tokio::test]
    async fn the_action_platform_becomes_the_worker_requirements() {
        let f = fixture().await;
        let requirements = requirements_for(
            &f,
            Some(platform(&[("OSFamily", "linux"), ("ISA", "arm-a64")])),
            Some(platform(&[("OSFamily", "windows")])),
        )
        .await
        .unwrap();
        assert_eq!(requirements.labels, vec!["os=linux", "arch=arm64"]);
    }

    #[tokio::test]
    async fn the_command_platform_applies_when_the_action_has_none() {
        let f = fixture().await;
        let requirements = requirements_for(&f, None, Some(platform(&[("OSFamily", "linux")])))
            .await
            .unwrap();
        assert_eq!(requirements.labels, vec!["os=linux"]);
    }

    #[tokio::test]
    async fn priority_critical_queues_first_and_pool_becomes_a_requirement() {
        let f = fixture().await;
        let digest = store_action_on(
            &f.cas,
            Command::default(),
            false,
            Some(platform(&[("Pool", "fast"), ("Priority", "critical")])),
        )
        .await;
        let action = f
            .service
            .create_executable_action(
                execute_request(digest),
                None,
                OperationId::generate(),
                Tenant::shared(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(action.priority, QueuePriority::Critical);
        assert_eq!(action.requirements.labels, vec!["pool=fast"]);
    }

    #[tokio::test]
    async fn a_critical_action_by_metadata_queues_first_on_its_pool() {
        let mut f = fixture().await;
        f.service = f.service.with_critical_actions(
            CriticalActions::parse("Webpack://web:dist", Some("fast")).unwrap(),
        );
        let digest = store_action_on(
            &f.cas,
            Command::default(),
            false,
            Some(platform(&[("OSFamily", "linux")])),
        )
        .await;
        let metadata = RequestMetadata {
            action_mnemonic: "Webpack".into(),
            target_id: "//web:dist".into(),
            ..Default::default()
        };
        let action = f
            .service
            .create_executable_action(
                execute_request(digest),
                Some(&metadata),
                OperationId::generate(),
                Tenant::shared(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(action.priority, QueuePriority::Critical);
        assert_eq!(action.requirements.labels, vec!["os=linux", "pool=fast"]);
    }

    #[tokio::test]
    async fn the_remote_apis_testing_platform_needs_chroot_as_an_extra_property() {
        let mut f = fixture().await;
        let matrix = || Some(platform(&[("OSFamily", "linux"), ("CHROOT", "false")]));
        let error = requirements_for(&f, matrix(), None).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);

        f.service = f
            .service
            .with_extra_platform_properties(parse_property_names(" CHROOT, ,"));
        let requirements = requirements_for(&f, matrix(), None).await.unwrap();
        assert_eq!(requirements.labels, vec!["os=linux", "CHROOT=false"]);
    }

    #[tokio::test]
    async fn the_execution_policy_priority_reaches_the_action_within_the_advertised_range() {
        use rbe_proto::build::bazel::remote::execution::v2::ExecutionPolicy;
        let f = fixture().await;
        let digest = store_action(&f.cas, Command::default(), false).await;
        for (sent, kept) in [
            (None, 0),
            (Some(250), 250),
            (Some(5000), 1000),
            (Some(-5), 0),
        ] {
            let request = ExecuteRequest {
                execution_policy: sent.map(|priority| ExecutionPolicy { priority }),
                ..execute_request(digest.clone())
            };
            let action = f
                .service
                .create_executable_action(
                    request,
                    None,
                    OperationId::generate(),
                    Tenant::shared(),
                    false,
                )
                .await
                .unwrap();
            assert_eq!(action.execution_priority, kept, "{sent:?}");
        }
    }

    #[tokio::test]
    async fn an_unsupported_platform_is_invalid_argument() {
        let f = fixture().await;
        let error = requirements_for(&f, Some(platform(&[("container-image", "x")])), None)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_missing_action_or_command_fails_execute_with_a_missing_violation() {
        let command = DigestInfo::new(&"cd".repeat(32), 167).unwrap();
        let error = missing_blob_error(format!("Command not found: {}", "cd".repeat(32)), &command);
        assert_eq!(error.code(), tonic::Code::NotFound);
        let status = RpcStatus::decode(error.details()).unwrap();
        assert_eq!(status.code, RPC_NOT_FOUND);
        assert_eq!(status.details[0].type_url, PRECONDITION_FAILURE_TYPE_URL);
        let failure = PreconditionFailure::decode(status.details[0].value.as_slice()).unwrap();
        assert_eq!(failure.violations.len(), 1);
        assert_eq!(failure.violations[0].r#type, "MISSING");
        assert_eq!(
            failure.violations[0].subject,
            format!("blobs/{}/167", "cd".repeat(32))
        );
    }

    #[test]
    fn missing_inputs_are_not_found_naming_each_blob() {
        let mut result =
            worker_result(-1, Some("Failed to materialize input root: Blob not found"));
        result.missing_blobs = vec![DigestInfo::new(&"ab".repeat(32), 244).unwrap()];
        let status = result_status(&result).unwrap();
        assert_eq!(status.code, RPC_NOT_FOUND);
        assert_eq!(
            status.message,
            "Failed to materialize input root: Blob not found"
        );
        assert_eq!(status.details.len(), 1);
        assert_eq!(status.details[0].type_url, PRECONDITION_FAILURE_TYPE_URL);
        let failure = PreconditionFailure::decode(status.details[0].value.as_slice()).unwrap();
        assert_eq!(
            failure.violations,
            vec![Violation {
                r#type: "MISSING".to_string(),
                subject: format!("blobs/{}/244", "ab".repeat(32)),
                description: String::new(),
            }]
        );

        let other = result_status(&worker_result(-1, Some("Failed to create workdir"))).unwrap();
        assert_eq!(other.code, RPC_INTERNAL);
        assert!(other.details.is_empty());
    }

    #[test]
    fn phase_durations_cover_the_phases_that_ran_and_skip_the_rest() {
        let mut result = worker_result(0, None);
        result.timestamps = PhaseTimestamps {
            worker_start_ms: 1_000_000_500,
            execution_start_ms: 1_000_000_600,
            execution_completed_ms: 1_000_002_600,
            output_upload_start_ms: 1_000_002_700,
            output_upload_completed_ms: 1_000_002_650,
            ..Default::default()
        };
        let queued = UNIX_EPOCH + Duration::from_millis(1_000_000_000);
        assert_eq!(
            phase_durations(&result, Some(queued)),
            vec![
                ("queued", Duration::from_millis(500)),
                ("execution", Duration::from_secs(2)),
            ]
        );
        assert_eq!(phase_durations(&result, None).len(), 1);
    }

    #[test]
    fn handing_the_execroot_over_before_running_is_a_phase_of_its_own() {
        let mut result = worker_result(0, None);
        result.timestamps = PhaseTimestamps {
            input_fetch_start_ms: 1_000_000_000,
            input_fetch_completed_ms: 1_000_000_300,
            execution_start_ms: 1_000_001_300,
            execution_completed_ms: 1_000_001_400,
            ..Default::default()
        };
        assert_eq!(
            phase_durations(&result, None),
            vec![
                ("input_fetch", Duration::from_millis(300)),
                ("setup", Duration::from_secs(1)),
                ("execution", Duration::from_millis(100)),
            ]
        );
    }

    #[test]
    fn the_execroot_cleanup_after_the_upload_is_a_phase_of_its_own() {
        let mut result = worker_result(0, None);
        result.timestamps = PhaseTimestamps {
            output_upload_start_ms: 1_000_000_000,
            output_upload_completed_ms: 1_000_000_100,
            worker_completed_ms: 1_000_001_100,
            ..Default::default()
        };
        assert_eq!(
            phase_durations(&result, None),
            vec![
                ("output_upload", Duration::from_millis(100)),
                ("cleanup", Duration::from_secs(1)),
            ]
        );
    }

    #[test]
    fn the_worker_phases_and_queue_time_become_the_execution_metadata() {
        let mut result = worker_result(0, None);
        result.worker_id = "rbe-worker-fast-0".into();
        result.timestamps = PhaseTimestamps {
            worker_start_ms: 1_000_001_500,
            execution_start_ms: 1_000_002_000,
            execution_completed_ms: 1_000_003_250,
            ..Default::default()
        };
        let queued = UNIX_EPOCH + Duration::from_millis(1_000_000_000);
        let metadata = execution_metadata(&result, Some(queued));
        assert_eq!(metadata.worker, "rbe-worker-fast-0");
        assert_eq!(metadata.queued_timestamp.unwrap().seconds, 1_000_000);
        let completed = metadata.execution_completed_timestamp.unwrap();
        assert_eq!(
            (completed.seconds, completed.nanos),
            (1_000_003, 250_000_000)
        );
        assert!(metadata.input_fetch_start_timestamp.is_none());
    }

    #[tokio::test]
    async fn a_nonzero_exit_is_an_ok_status_with_the_exit_code_in_the_result() {
        let f = fixture().await;
        let response = recorder(&f).response(&worker_result(3, None), None).await;
        assert_eq!(response.status.unwrap().code, 0);
        assert_eq!(response.result.unwrap().exit_code, 3);
    }

    #[tokio::test]
    async fn an_action_that_could_not_run_is_an_internal_status() {
        let f = fixture().await;
        let response = recorder(&f)
            .response(&worker_result(-1, Some("inputs missing")), None)
            .await;
        let status = response.status.unwrap();
        assert_eq!(status.code, RPC_INTERNAL);
        assert_eq!(status.message, "inputs missing");
    }

    #[tokio::test]
    async fn a_timed_out_action_is_deadline_exceeded_with_its_partial_result() {
        let f = fixture().await;
        let mut result = worker_result(-1, None);
        result.timed_out = true;
        let response = recorder(&f).response(&result, None).await;
        assert_eq!(response.status.unwrap().code, RPC_DEADLINE_EXCEEDED);
        assert!(response.result.is_some());
    }

    fn recorder(f: &Fixture) -> ActionRecorder {
        ActionRecorder::new(f.action_cache.clone(), f.cas.clone())
    }

    #[tokio::test]
    async fn the_recorder_caches_a_success_without_any_client_and_respects_do_not_cache() {
        let f = fixture().await;
        for do_not_cache in [false, true] {
            let digest = store_action(&f.cas, Command::default(), do_not_cache).await;
            let action = f
                .service
                .create_executable_action(
                    execute_request(digest),
                    None,
                    OperationId::generate(),
                    Tenant::shared(),
                    false,
                )
                .await
                .unwrap();
            let sm = ExecutionStateMachine::new(action.operation_id, action.action_digest);

            let response = recorder(&f)
                .record(Some(&action), &sm, &worker_result(0, None))
                .await;

            assert_eq!(response.result.unwrap().exit_code, 0);
            assert_eq!(
                ActionCacheStore::get(&*f.action_cache, &action.action_digest)
                    .await
                    .is_some(),
                !do_not_cache,
                "do_not_cache={do_not_cache}"
            );
        }
    }

    async fn cached_hit(f: &Fixture, output: &[u8], store_output: bool) -> Digest {
        use rbe_proto::build::bazel::remote::execution::v2::OutputFile;
        use rbe_storage::cache::action_cache::CacheActionResult;
        let action = store_action(&f.cas, Command::default(), false).await;
        let (output_info, output_digest) = digest_of(output);
        if store_output {
            f.cas
                .write(&output_info, Bytes::from(output.to_vec()))
                .await
                .unwrap();
        }
        let action_info = DigestInfo::new(&action.hash, action.size_bytes).unwrap();
        let proto = ActionResult {
            output_files: vec![OutputFile {
                path: "out.txt".to_string(),
                digest: Some(output_digest),
                ..Default::default()
            }],
            ..Default::default()
        };
        f.action_cache
            .put(action_info, CacheActionResult::new(action_info, proto));
        action
    }

    async fn first_operation(f: &Fixture, action: Digest) -> Operation {
        let mut stream = f
            .service
            .execute(Request::new(execute_request(action)))
            .await
            .unwrap()
            .into_inner();
        stream.next().await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn execute_serves_a_cache_hit_whose_outputs_are_in_the_cas() {
        let f = fixture().await;
        let action = cached_hit(&f, b"present output", true).await;
        let op = first_operation(&f, action).await;
        assert!(op.done, "a verified hit completes the operation at once");
    }

    #[tokio::test]
    async fn a_cache_hit_served_by_execute_counts_for_its_target() {
        use crate::server::request_metadata::HEADER;
        use prost::Message;
        use tonic::metadata::MetadataValue;

        let f = fixture().await;
        let action = cached_hit(&f, b"logged output", true).await;
        let log = Arc::new(ActionCacheLog::new());
        let service = f.service.with_action_cache_log(log.clone());
        let caller = RequestMetadata {
            tool_invocation_id: "inv-1".into(),
            target_id: "//pkg:target".into(),
            action_mnemonic: "GoCompilePkg".into(),
            ..Default::default()
        };
        let mut request = Request::new(execute_request(action));
        request
            .metadata_mut()
            .insert_bin(HEADER, MetadataValue::from_bytes(&caller.encode_to_vec()));

        let op = service
            .execute(request)
            .await
            .unwrap()
            .into_inner()
            .next()
            .await
            .unwrap()
            .unwrap();

        assert!(op.done);
        let stats = log.snapshot("inv-1").await;
        assert_eq!(stats["//pkg:target"].hits, 1);
        assert_eq!(stats["//pkg:target"].misses, 0);
    }

    #[tokio::test]
    async fn execute_drops_a_cache_hit_whose_outputs_were_evicted() {
        let f = fixture().await;
        let action = cached_hit(&f, b"evicted output", false).await;
        let action_info = DigestInfo::new(&action.hash, action.size_bytes).unwrap();
        let op = first_operation(&f, action).await;
        assert!(!op.done, "the action is queued for execution, not served");
        assert!(f.action_cache.get(&action_info).is_none());
    }

    #[tokio::test]
    async fn execute_cache_hit_records_saved_execution_time_only_when_verified() {
        use prost_types::Timestamp;
        use rbe_proto::build::bazel::remote::execution::v2::OutputFile;
        use rbe_storage::cache::action_cache::CacheActionResult;

        let f = fixture().await;
        let metrics = Arc::new(Metrics::new());
        let service = f.service.with_metrics(metrics.clone());

        let action = store_action(&f.cas, Command::default(), false).await;
        let (output_info, output_digest) = digest_of(b"present");
        f.cas
            .write(&output_info, Bytes::from_static(b"present"))
            .await
            .unwrap();
        let action_info = DigestInfo::new(&action.hash, action.size_bytes).unwrap();
        f.action_cache.put(
            action_info,
            CacheActionResult::new(
                action_info,
                ActionResult {
                    output_files: vec![OutputFile {
                        path: "out.txt".to_string(),
                        digest: Some(output_digest),
                        ..Default::default()
                    }],
                    execution_metadata: Some(ExecutedActionMetadata {
                        execution_start_timestamp: Some(Timestamp {
                            seconds: 1_700_000_000,
                            nanos: 0,
                        }),
                        execution_completed_timestamp: Some(Timestamp {
                            seconds: 1_700_000_003,
                            nanos: 0,
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        );

        let mut stream = service
            .execute(Request::new(execute_request(action)))
            .await
            .unwrap()
            .into_inner();
        let op = stream.next().await.unwrap().unwrap();
        assert!(op.done);

        let stale_action = store_action(
            &f.cas,
            Command {
                arguments: vec!["stale".to_string()],
                ..Default::default()
            },
            false,
        )
        .await;
        let (_, missing_digest) = digest_of(b"missing");
        let stale_info = DigestInfo::new(&stale_action.hash, stale_action.size_bytes).unwrap();
        f.action_cache.put(
            stale_info,
            CacheActionResult::new(
                stale_info,
                ActionResult {
                    output_files: vec![OutputFile {
                        path: "out.txt".to_string(),
                        digest: Some(missing_digest),
                        ..Default::default()
                    }],
                    execution_metadata: Some(ExecutedActionMetadata {
                        execution_start_timestamp: Some(Timestamp {
                            seconds: 1_700_000_000,
                            nanos: 0,
                        }),
                        execution_completed_timestamp: Some(Timestamp {
                            seconds: 1_700_000_050,
                            nanos: 0,
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        );
        let mut stale_stream = service
            .execute(Request::new(execute_request(stale_action)))
            .await
            .unwrap()
            .into_inner();
        let stale_op = stale_stream.next().await.unwrap().unwrap();
        assert!(!stale_op.done);

        let exported = metrics.gather();
        assert!(
            exported.contains("rbe_action_cache_saved_execution_seconds_total 3"),
            "{exported}"
        );
        assert!(
            exported.contains("rbe_action_cache_saved_execution_hits_total 1"),
            "{exported}"
        );
    }

    #[tokio::test]
    async fn only_a_clean_success_is_written_to_the_action_cache() {
        let f = fixture().await;
        let mut oom = worker_result(0, None);
        oom.oom_kills = 1;
        let cases = [
            ("success", worker_result(0, None), true),
            ("nonzero", worker_result(1, None), false),
            ("error", worker_result(-1, Some("spawn failed")), false),
            ("oom", oom, false),
        ];
        for (name, result, cached) in cases {
            let (digest, _) = digest_of(name.as_bytes());
            let response = recorder(&f).response(&result, None).await;
            cache_success(&*f.action_cache, digest, &result, &response).await;
            assert_eq!(
                ActionCacheStore::get(&*f.action_cache, &digest)
                    .await
                    .is_some(),
                cached,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn an_identical_action_in_flight_is_joined_instead_of_run_twice() {
        let f = fixture().await;
        let digest = store_action(&f.cas, Command::default(), false).await;

        let mut names = Vec::new();
        for _ in 0..2 {
            let mut stream = f
                .service
                .execute(Request::new(execute_request(digest.clone())))
                .await
                .unwrap()
                .into_inner();
            let first = stream.next().await.unwrap().unwrap();
            assert!(!first.done);
            names.push(first.name);
        }

        assert_eq!(
            names[0], names[1],
            "the second Execute follows the first operation"
        );
        assert!(
            f.service.scheduler.dequeue().is_some(),
            "the action is queued"
        );
        assert!(
            f.service.scheduler.dequeue().is_none(),
            "and queued only once"
        );
    }

    fn tenant_execute_request(tenant: &str, action: Digest) -> Request<ExecuteRequest> {
        use rbe_core::principal::{IssuerKind, Principal, Role};
        use rbe_core::tenant::Membership;

        let mut req = execute_request(action);
        req.instance_name = tenant.to_string();
        let mut request = Request::new(req);
        request.extensions_mut().insert(Principal {
            role: Role::Client,
            name: format!("github:{tenant}"),
            membership: Membership::Of(vec![Tenant::parse(tenant).unwrap()]),
            sandboxes: false,
            readonly: false,
            issuer: IssuerKind::GitHub {
                default_branch: true,
            },
            worker_pool: rbe_fleet::WorkerPool::default_pool(),
            native_ci: None,
        });
        request
    }

    #[tokio::test]
    async fn execute_returns_resource_exhausted_when_tenant_cpu_quota_is_exceeded() {
        use rbe_core::tenant::TenantCpuLimits;
        use rbe_storage::cache::action_cache::CacheActionResult;

        let f = fixture().await;
        let (limits, invalid) = TenantCpuLimits::parse("gh-rules-vite=1");
        assert!(invalid.is_empty());
        let quota = Arc::new(TenantCpuQuota::new(limits));
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        quota.record(&tenant, Duration::from_secs(60), 1000);

        let service = f.service.with_cpu_quota(quota);

        let miss_digest = store_action(
            &f.cas,
            Command {
                arguments: vec!["miss".to_string()],
                ..Default::default()
            },
            false,
        )
        .await;
        let err = service
            .execute(tenant_execute_request("gh-rules-vite", miss_digest.clone()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);

        let mut shared_stream = service
            .execute(Request::new(execute_request(miss_digest.clone())))
            .await
            .expect("shared namespace must not be affected by tenant CPU quota")
            .into_inner();
        assert!(!shared_stream.next().await.unwrap().unwrap().done);

        let mut other_stream = service
            .execute(tenant_execute_request("gh-other", miss_digest))
            .await
            .expect("another tenant must not be affected by gh-rules-vite quota")
            .into_inner();
        assert!(!other_stream.next().await.unwrap().unwrap().done);

        let hit_digest = store_action(
            &f.cas,
            Command {
                arguments: vec!["hit".to_string()],
                ..Default::default()
            },
            false,
        )
        .await;
        let hit_info = DigestInfo::new(&hit_digest.hash, hit_digest.size_bytes).unwrap();
        let scoped = tenant.scope(&hit_info);
        f.action_cache.put(
            scoped,
            CacheActionResult::new(scoped, ActionResult::default()),
        );
        let mut hit_stream = service
            .execute(tenant_execute_request("gh-rules-vite", hit_digest))
            .await
            .expect("action cache hits must still be served after CPU quota is exhausted")
            .into_inner();
        let op = hit_stream.next().await.unwrap().unwrap();
        assert!(op.done);
    }

    #[tokio::test]
    async fn execute_returns_permission_denied_when_tenant_is_disabled() {
        let f = fixture().await;
        let disabled = Tenant::parse("gh-rules-vite").unwrap();
        let service = f
            .service
            .with_tenant_disabled(Arc::new(move |tenant| tenant == &disabled));

        let digest = store_action(&f.cas, Command::default(), false).await;
        let err = service
            .execute(tenant_execute_request("gh-rules-vite", digest.clone()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let mut other_stream = service
            .execute(tenant_execute_request("gh-other", digest))
            .await
            .expect("enabled tenant must still execute")
            .into_inner();
        assert!(!other_stream.next().await.unwrap().unwrap().done);
    }

    #[tokio::test]
    async fn public_tenants_are_forced_onto_public_pool_and_cannot_enable_network_or_override_pool()
    {
        let f = fixture().await;
        let scheduler = f.service.scheduler.clone();
        let service = f.service;
        let cas = f.cas;

        let default_cmd = Command {
            arguments: vec!["/bin/true".to_string()],
            ..Default::default()
        };
        let default_digest = store_action(&cas, default_cmd, false).await;
        let mut stream = service
            .execute(tenant_execute_request("gh-rules-vite", default_digest))
            .await
            .unwrap()
            .into_inner();
        assert!(!stream.next().await.unwrap().unwrap().done);
        let (queued, _) = scheduler.dequeue().unwrap();
        assert_eq!(queued.requirements.pool, rbe_fleet::WorkerPool::public());
        assert_eq!(queued.network, NetworkPolicy::Off);
        assert!(queued.requirements.labels.is_empty());

        let pub_pool_digest = store_action_on(
            &cas,
            Command {
                arguments: vec!["/bin/true".to_string(), "explicit-public".to_string()],
                ..Default::default()
            },
            false,
            Some(platform(&[("Pool", "public"), ("OSFamily", "linux")])),
        )
        .await;
        let mut stream = service
            .execute(tenant_execute_request("gh-rules-vite", pub_pool_digest))
            .await
            .unwrap()
            .into_inner();
        assert!(!stream.next().await.unwrap().unwrap().done);
        let (queued, _) = scheduler.dequeue().unwrap();
        assert_eq!(queued.requirements.pool, rbe_fleet::WorkerPool::public());
        assert_eq!(queued.requirements.labels, vec!["os=linux"]);
        assert_eq!(queued.network, NetworkPolicy::Off);

        let bad_pool_digest = store_action_on(
            &cas,
            Command {
                arguments: vec!["/bin/true".to_string(), "bad-pool".to_string()],
                ..Default::default()
            },
            false,
            Some(platform(&[("Pool", "fast")])),
        )
        .await;
        let mut stream = service
            .execute(tenant_execute_request("gh-rules-vite", bad_pool_digest))
            .await
            .unwrap()
            .into_inner();
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let net_on_digest = store_action_on(
            &cas,
            Command {
                arguments: vec!["/bin/true".to_string(), "net-on".to_string()],
                ..Default::default()
            },
            false,
            Some(platform(&[("Network", "on")])),
        )
        .await;
        let mut stream = service
            .execute(tenant_execute_request("gh-rules-vite", net_on_digest))
            .await
            .unwrap()
            .into_inner();
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }
}

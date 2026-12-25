//! BES (Build Event Service) backend module.
//!
//! Provides a gRPC `PublishBuildEvent` service, persistent JSONL event storage,
//! derived per-invocation summaries, a REST API and the embedded UI.

pub mod api;
pub mod archive;
pub mod build_graph;
pub mod config;
pub mod console;
pub mod github_status;
pub mod graph_api;
pub mod graph_store;
pub mod journal;
pub mod lease;
pub mod live;
pub mod models;
pub mod profile;
pub mod redact;
pub mod service;
pub mod storage;
pub mod ui;
pub mod warm;

pub use api::BesApi;
pub use config::BesConfig;
pub use github_status::{
    is_ferris_rerun_comment, native_ci_context, CiWebhookDelivery, CommitState, GitHubResponse,
    GitHubStatusConfig, GitHubStatusDependencies, GitHubStatusService, GitHubTransport,
    NativeCiTargetFn, NativeCiTenantTarget, NativeStatusUpdate, RepoTenantFn, StatusSource,
    NATIVE_CI_APPROVAL_ACTION_ID, NATIVE_CI_APPROVAL_LABEL, NATIVE_CI_RUN_ID_MIN,
    NATIVE_CI_SOURCE_KEY, NATIVE_CI_SOURCE_VALUE,
};
pub use graph_store::{
    GraphLookup, GraphMeta, GraphRemote, GraphStore, GraphStoreConfig, GraphStoreError,
    GraphStoreStats, WorkspaceState, WorkspaceStatus,
};
pub use live::{LiveBus, LiveEvent};
pub use service::BesService;
pub use storage::BesStorage;
pub use ui::{with_embedded_ui, with_embedded_ui_config, with_embedded_ui_env, EmbeddedUiEnv};

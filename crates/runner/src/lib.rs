//! Unprivileged CI run engine over FerrisBuild's `/api/sandboxes` HTTP API.
//!
//! Provides typed authentication ([`Auth`]), sandbox API client with live log
//! consumption ([`SandboxClient`], [`LogChunk`], [`LogStream`]), streaming
//! secret masking ([`SecretMasker`]), cooperative cancellation
//! ([`CancelToken`]), restart adoption and retry orchestration
//! ([`RunExecutor`], [`RunSpec`]).

pub mod auth;
pub mod cancel;
pub mod client;
pub mod executor;
pub mod masker;

pub use auth::Auth;
pub use cancel::CancelToken;
pub use client::{
    ClientConfig, LogChunk, LogStream, RunRequest, RunResources, SandboxClient, SandboxInfo,
    TTL_SLACK,
};
pub use executor::{
    elapsed, label, Ended, FnObserver, Interrupted, Interruption, NoopObserver, Outcome, Progress,
    Retry, RunExecutor, RunObserver, RunSpec, Timeouts, ATTEMPTS, ATTEMPT_WAITS,
};
pub use masker::{SecretMasker, MASK};

#[cfg(test)]
mod dependency_tests {
    #[test]
    fn runner_has_no_privileged_or_criu_dependencies() {
        let graph_path = std::env::var("RUNNER_DEPS_GRAPH")
            .expect("RUNNER_DEPS_GRAPH must be injected by Bazel");
        let graph = std::fs::read_to_string(&graph_path)
            .unwrap_or_else(|e| panic!("reading {graph_path}: {e}"));
        assert!(
            !graph.trim().is_empty(),
            "RUNNER_DEPS_GRAPH at {graph_path} must not be empty"
        );
        let forbidden_transitive = [
            "criu",
            "bubblewrap",
            "//crates/kube",
            "//crates/storage",
            "//crates/sandbox",
            "//crates/server",
            "//crates/worker",
            "rbe_crates__nix",
            "dm-thin",
            "nbd",
        ];
        for line in graph.lines() {
            let trimmed = line.trim();
            for forbidden in forbidden_transitive {
                assert!(
                    !trimmed.contains(forbidden),
                    "crates/runner transitively pulled forbidden privileged/server dependency `{forbidden}` via `{trimmed}`"
                );
            }
        }

        let build_path = std::env::var("RUNNER_BUILD_FILE")
            .expect("RUNNER_BUILD_FILE must be injected by Bazel");
        let build_text = std::fs::read_to_string(&build_path)
            .unwrap_or_else(|e| panic!("reading {build_path}: {e}"));
        let forbidden_direct = [
            "@rbe_crates//:libc",
            "@rbe_crates//:nix",
            "@criu",
            "//crates/kube",
            "//crates/storage",
            "//crates/sandbox",
            "//crates/server",
            "//crates/worker",
        ];
        for forbidden in forbidden_direct {
            assert!(
                !build_text.contains(forbidden),
                "crates/runner/BUILD.bazel directly depends on forbidden target `{forbidden}`"
            );
        }
    }
}

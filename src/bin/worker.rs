//! Standalone FerrisBuild execution worker binary.

use rbe_worker::cgroup;

fn main() -> anyhow::Result<()> {
    if std::env::args().nth(1).as_deref() == Some(cgroup::DELEGATE_ARG) {
        return cgroup::delegate_main().map_err(|e| anyhow::anyhow!("cgroup helper: {e}"));
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(ferris_worker::run_worker_from_env())
}

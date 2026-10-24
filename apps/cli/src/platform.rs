//! Platform defaults and the macOS Cocoa main-thread entry point.

pub const DEFAULT_PUBLISH_CONFIG: &str = if cfg!(target_os = "macos") {
    "apps/cli/config/publish_macos.toml"
} else {
    "apps/cli/config/publish.toml"
};

pub const DEFAULT_WATCH_CONFIG: &str = if cfg!(target_os = "macos") {
    "apps/cli/config/watch_macos.toml"
} else {
    "apps/cli/config/watch.toml"
};

#[cfg(target_os = "linux")]
pub fn run(app: impl FnOnce() -> anyhow::Result<()>) -> anyhow::Result<()> {
    app()
}

/// Keep Cocoa on the process main thread; GStreamer invokes the application on
/// a secondary thread. The application owns its Tokio runtime and media cleanup.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub fn run<F>(app: F) -> anyhow::Result<()>
where
    F: FnOnce() -> anyhow::Result<()> + Send + 'static,
{
    use std::panic::{catch_unwind, AssertUnwindSafe};
    gstreamer::macos_main(move || {
        // Prevent unwinding through GStreamer's C callback boundary.
        catch_unwind(AssertUnwindSafe(app))
            .unwrap_or_else(|_| Err(anyhow::anyhow!("macOS media application panicked")))
    })
}

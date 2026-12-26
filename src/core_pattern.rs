//! Installing and restoring the kernel's `core_pattern` so faults route to our
//! handler.
//!
//! The daemon writes `/proc/sys/kernel/core_pattern` at startup and restores
//! the previous value on shutdown. While it runs, it checks that the pattern
//! still routes to the handler: another tool (systemd-coredump, apport) can
//! overwrite it, and then captures stop. It also raises `core_pipe_limit`:
//! with the default `0` the kernel does not wait for the pipe handler and may
//! reap the faulting process before the handler reads `/proc/<pid>` - which
//! would defeat the pre-reap snapshot. A non-zero limit bounds how many
//! crashes may have `/proc/<pid>` held open for their handler at once.
//!
//! The previous values are also saved to files next to the handler config. A
//! daemon that is killed (out of memory, a node problem) does not restore
//! them; the next daemon, or the chart's cleanup worker, then does it from the
//! files. `/run` and the sysctls both start fresh at a reboot.
//!
//! The sysctl paths are injectable so the save -> set -> restore logic is
//! unit-testable against temp files instead of the real `/proc/sys`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use tracing::{info, warn};

use crate::host::write_private_file;

/// Max crashes concurrently held open for a handler.
pub const DEFAULT_PIPE_LIMIT: u32 = 128;

/// Kernel sysctl holding the pattern cores are routed through.
pub const CORE_PATTERN_PATH: &str = "/proc/sys/kernel/core_pattern";

/// Kernel sysctl bounding how many dumps may be held open for a handler.
pub const CORE_PIPE_LIMIT_PATH: &str = "/proc/sys/kernel/core_pipe_limit";

/// The kernel's own `core_pattern` default.
const KERNEL_DEFAULT_PATTERN: &str = "core";

/// The kernel's own `core_pipe_limit` default.
const KERNEL_DEFAULT_PIPE_LIMIT: &str = "0";

/// Holds the node's own `core_pattern` while ours is installed. The chart's
/// cleanup worker reads it too (`_helpers.tpl`).
pub const SAVED_PATTERN_FILE: &str = "core_pattern.orig";

/// Holds the node's own `core_pipe_limit` while ours is installed.
pub const SAVED_PIPE_LIMIT_FILE: &str = "core_pipe_limit.orig";

/// The handler's arguments in `core_pattern`.
const HANDLER_ARGS: &str = " capture %P %s %t %E";

/// The kernel keeps at most this many bytes of `core_pattern`
/// (`CORENAME_MAX_SIZE`, with the terminating NUL) and cuts the rest.
const MAX_PATTERN_LEN: usize = 127;

/// Build the `core_pattern` value routing cores to our handler:
/// `|<handler> capture %P %s %t %E`.
#[must_use]
pub fn build_pattern(handler_path: &Path) -> String {
    format!("|{}{HANDLER_ARGS}", handler_path.display())
}

/// Whether `pattern` routes to a coredrop handler, at any path: the handler
/// path can change between the daemon that was killed and this one.
fn is_our_pattern(pattern: &str) -> bool {
    pattern.starts_with('|') && pattern.trim_end().ends_with(HANDLER_ARGS)
}

/// Installs our `core_pattern` + `core_pipe_limit` on construction and
/// restores the prior values on drop.
pub struct CorePatternGuard {
    pattern: String,
    pattern_path: PathBuf,
    pipe_limit_path: PathBuf,
    prev_pattern: String,
    prev_pipe_limit: String,
    state_dir: PathBuf,
}

impl CorePatternGuard {
    /// Install against caller-supplied sysctl paths. The daemon passes the real
    /// `/proc/sys/kernel/*` paths; tests pass temp files. The previous values
    /// are saved in `state_dir` until they are restored.
    ///
    /// # Errors
    ///
    /// Fails when `handler_path` is not absolute, contains whitespace or `%`,
    /// or makes the pattern too long (the kernel would not run it), or when the pattern file cannot be read (to
    /// save the previous value) or written. A failed `core_pipe_limit` write,
    /// or a failure to save the previous values in `state_dir`, only warns.
    pub fn install_at(
        handler_path: &Path,
        pipe_limit: u32,
        pattern_path: PathBuf,
        pipe_limit_path: PathBuf,
        state_dir: &Path,
    ) -> Result<Self> {
        // The kernel splits core_pattern on whitespace, expands `%`
        // specifiers, cuts it at MAX_PATTERN_LEN, and runs the first word as
        // an absolute path. Any other value installs fine but loses every
        // crash.
        let handler = handler_path.to_string_lossy();
        ensure!(
            handler_path.is_absolute()
                && !handler.contains(char::is_whitespace)
                && !handler.contains('%'),
            "handler path {handler:?} must be absolute and contain no whitespace or `%`"
        );
        let pattern = build_pattern(handler_path);
        ensure!(
            pattern.len() <= MAX_PATTERN_LEN,
            "handler path {handler:?} is too long: core_pattern {pattern:?} is {} bytes, the kernel keeps {MAX_PATTERN_LEN}",
            pattern.len()
        );
        let mut prev_pattern = std::fs::read_to_string(&pattern_path)
            .with_context(|| format!("reading {}", pattern_path.display()))?;
        let mut prev_pipe_limit = std::fs::read_to_string(&pipe_limit_path).unwrap_or_default();
        // A daemon killed without a clean shutdown leaves our pattern and
        // pipe limit in place. Saving them as the previous values would keep
        // the node on our settings after we stop.
        if is_our_pattern(&prev_pattern) {
            let had_pipe_limit = !prev_pipe_limit.is_empty();
            (prev_pattern, prev_pipe_limit) = read_saved(state_dir);
            if !had_pipe_limit {
                prev_pipe_limit.clear();
            }
        } else if let Err(e) = save(state_dir, &prev_pattern, &prev_pipe_limit) {
            warn!(error = %e, dir = %state_dir.display(), "could not save the node's core_pattern; if this daemon is killed, the kernel defaults are restored instead");
        }

        std::fs::write(&pattern_path, &pattern)
            .with_context(|| format!("writing {}", pattern_path.display()))?;
        if let Err(e) = std::fs::write(&pipe_limit_path, pipe_limit.to_string()) {
            warn!(error = %e, "could not raise core_pipe_limit; /proc snapshot may race the reaper");
        }

        Ok(Self {
            pattern,
            pattern_path,
            pipe_limit_path,
            prev_pattern,
            prev_pipe_limit,
            state_dir: state_dir.to_path_buf(),
        })
    }

    /// A check of the installed pattern that a task can own. The guard
    /// stays the only owner of the restore.
    #[must_use]
    pub fn checker(&self) -> CorePatternCheck {
        CorePatternCheck {
            pattern: self.pattern.clone(),
            pattern_path: self.pattern_path.clone(),
        }
    }

    /// Restore the previous `core_pattern`/pipe-limit sysctl values. A write
    /// failure is logged, not fatal. A pattern that another tool wrote after
    /// the install stays: restoring over it would undo that tool's change.
    pub fn restore(&self) {
        let mut restored = true;
        match self.checker().check() {
            Ok(Some(current)) => warn!(
                core_pattern = current,
                "core_pattern was changed by another tool; leaving it in place"
            ),
            // Unreadable: try the write anyway, the handler may still be set.
            Ok(None) | Err(_) => {
                if let Err(e) = std::fs::write(&self.pattern_path, &self.prev_pattern) {
                    warn!(error = %e, "failed to restore core_pattern");
                    restored = false;
                }
            }
        }
        if !self.prev_pipe_limit.is_empty()
            && let Err(e) = std::fs::write(&self.pipe_limit_path, &self.prev_pipe_limit)
        {
            warn!(error = %e, "failed to restore core_pipe_limit");
            restored = false;
        }
        // Keep the files after a failure: the cleanup worker can still use them.
        if restored {
            for file in [SAVED_PATTERN_FILE, SAVED_PIPE_LIMIT_FILE] {
                let _ = std::fs::remove_file(self.state_dir.join(file));
            }
        }
    }
}

/// Save the node's own values, the pattern last: [`read_saved`] uses the
/// files only when the pattern is there.
fn save(state_dir: &Path, pattern: &str, pipe_limit: &str) -> std::io::Result<()> {
    // An older pattern must not be paired with the new pipe limit.
    let _ = std::fs::remove_file(state_dir.join(SAVED_PATTERN_FILE));
    write_private_file(
        &state_dir.join(SAVED_PIPE_LIMIT_FILE),
        pipe_limit.as_bytes(),
    )?;
    write_private_file(&state_dir.join(SAVED_PATTERN_FILE), pattern.as_bytes())
}

/// The values a killed daemon saved, or the kernel defaults.
fn read_saved(state_dir: &Path) -> (String, String) {
    let read = |file| {
        std::fs::read_to_string(state_dir.join(file))
            .ok()
            .filter(|value| !value.trim().is_empty())
    };
    let default_pipe_limit = || KERNEL_DEFAULT_PIPE_LIMIT.to_string();
    if let Some(pattern) = read(SAVED_PATTERN_FILE) {
        info!(
            core_pattern = pattern.trim_end(),
            "the previous daemon did not restore core_pattern; using the value it saved"
        );
        let pipe_limit = read(SAVED_PIPE_LIMIT_FILE).unwrap_or_else(default_pipe_limit);
        (pattern, pipe_limit)
    } else {
        warn!(
            "core_pattern already routes to our handler, and no original value is saved; will restore the kernel defaults"
        );
        (KERNEL_DEFAULT_PATTERN.to_string(), default_pipe_limit())
    }
}

/// Checks that the `core_pattern` sysctl still routes to the handler.
#[derive(Debug, Clone)]
pub struct CorePatternCheck {
    pattern: String,
    pattern_path: PathBuf,
}

impl CorePatternCheck {
    /// Read the `core_pattern` sysctl now. `Ok(None)` when it routes to the
    /// handler, else `Ok(Some(value))` with the value that replaced it.
    ///
    /// # Errors
    ///
    /// Fails when the sysctl cannot be read.
    pub fn check(&self) -> Result<Option<String>> {
        let current = std::fs::read_to_string(&self.pattern_path)
            .with_context(|| format!("reading {}", self.pattern_path.display()))?;
        let current = current.trim_end();
        Ok((current != self.pattern).then(|| current.to_string()))
    }
}

impl Drop for CorePatternGuard {
    fn drop(&mut self) {
        self.restore();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn pattern_pipes_to_the_handler() {
        assert_eq!(
            build_pattern(Path::new("/opt/coredrop/bin/coredrop")),
            "|/opt/coredrop/bin/coredrop capture %P %s %t %E"
        );
    }

    #[test]
    fn install_sets_then_restores_both_sysctls() {
        let dir = TempDir::new().unwrap();
        let pattern = dir.path().join("core_pattern");
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(&pattern, "core\n").unwrap();
        std::fs::write(&pipe, "0\n").unwrap();

        {
            let _guard = CorePatternGuard::install_at(
                Path::new("/h/coredrop"),
                16,
                pattern.clone(),
                pipe.clone(),
                dir.path(),
            )
            .unwrap();
            assert_eq!(
                std::fs::read_to_string(&pattern).unwrap(),
                "|/h/coredrop capture %P %s %t %E"
            );
            assert_eq!(std::fs::read_to_string(&pipe).unwrap(), "16");
        }

        assert_eq!(std::fs::read_to_string(&pattern).unwrap(), "core\n");
        assert_eq!(std::fs::read_to_string(&pipe).unwrap(), "0\n");
    }

    #[test]
    fn check_sees_another_tool_overwrite_the_pattern() {
        let dir = TempDir::new().unwrap();
        let pattern = dir.path().join("core_pattern");
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(&pattern, "core\n").unwrap();
        std::fs::write(&pipe, "0\n").unwrap();
        let guard = CorePatternGuard::install_at(
            Path::new("/h/coredrop"),
            16,
            pattern.clone(),
            pipe,
            dir.path(),
        )
        .unwrap();
        let guard = guard.checker();
        assert_eq!(guard.check().unwrap(), None);

        // The kernel shows the value with a trailing newline.
        std::fs::write(&pattern, "|/usr/lib/systemd/systemd-coredump %P\n").unwrap();
        assert_eq!(
            guard.check().unwrap().as_deref(),
            Some("|/usr/lib/systemd/systemd-coredump %P")
        );

        std::fs::write(&pattern, "|/h/coredrop capture %P %s %t %E\n").unwrap();
        assert_eq!(guard.check().unwrap(), None);

        std::fs::remove_file(&pattern).unwrap();
        assert!(guard.check().is_err());
    }

    #[test]
    fn restore_keeps_a_pattern_another_tool_installed() {
        let dir = TempDir::new().unwrap();
        let pattern = dir.path().join("core_pattern");
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(&pattern, "core\n").unwrap();
        std::fs::write(&pipe, "0\n").unwrap();
        let guard = CorePatternGuard::install_at(
            Path::new("/h/coredrop"),
            16,
            pattern.clone(),
            pipe,
            dir.path(),
        )
        .unwrap();

        std::fs::write(&pattern, "|/usr/lib/systemd/systemd-coredump %P\n").unwrap();
        drop(guard);

        assert_eq!(
            std::fs::read_to_string(&pattern).unwrap(),
            "|/usr/lib/systemd/systemd-coredump %P\n"
        );
    }

    #[test]
    fn install_rejects_a_handler_path_the_kernel_cannot_run() {
        let dir = TempDir::new().unwrap();
        let pattern = dir.path().join("core_pattern");
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(&pattern, "core\n").unwrap();
        let too_long = format!("/{}/coredrop", "d".repeat(100));
        for bad in [
            "bin/coredrop",
            "/opt/core drop/coredrop",
            "/opt/%p/coredrop",
            &too_long,
        ] {
            let result = CorePatternGuard::install_at(
                Path::new(bad),
                16,
                pattern.clone(),
                pipe.clone(),
                dir.path(),
            );
            assert!(result.is_err(), "{bad}");
        }
        assert_eq!(std::fs::read_to_string(&pattern).unwrap(), "core\n");
    }

    #[test]
    fn install_fails_when_the_pattern_sysctl_is_unreadable() {
        // The previous value has to be saved before anything is written, or a
        // restore on shutdown would install garbage.
        let dir = TempDir::new().unwrap();
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(&pipe, "0\n").unwrap();

        // `unwrap_err` would need `CorePatternGuard: Debug`; match instead so
        // the guard type stays free of a derive it has no other use for.
        let result = CorePatternGuard::install_at(
            Path::new("/h/coredrop"),
            16,
            dir.path().join("missing/core_pattern"),
            pipe.clone(),
            dir.path(),
        );
        let Err(err) = result else {
            panic!("installing against a missing sysctl must fail");
        };
        assert!(format!("{err:#}").contains("core_pattern"), "{err:#}");
        // Nothing was installed, so core_pipe_limit must be untouched too.
        assert_eq!(std::fs::read_to_string(&pipe).unwrap(), "0\n");
    }

    #[test]
    fn install_over_our_own_pattern_restores_the_kernel_default() {
        // A previous daemon was killed and left the handler installed.
        let dir = TempDir::new().unwrap();
        let pattern = dir.path().join("core_pattern");
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(
            &pattern,
            format!("{}\n", build_pattern(Path::new("/h/coredrop"))),
        )
        .unwrap();
        std::fs::write(&pipe, "128\n").unwrap();

        drop(
            CorePatternGuard::install_at(
                Path::new("/h/coredrop"),
                16,
                pattern.clone(),
                pipe.clone(),
                dir.path(),
            )
            .unwrap(),
        );

        assert_eq!(std::fs::read_to_string(&pattern).unwrap(), "core");
        assert_eq!(std::fs::read_to_string(&pipe).unwrap(), "0");
    }

    /// A daemon that was killed: the guard is never dropped.
    fn install_and_get_killed(handler: &str, dir: &Path) {
        let guard = CorePatternGuard::install_at(
            Path::new(handler),
            16,
            dir.join("core_pattern"),
            dir.join("core_pipe_limit"),
            dir,
        )
        .unwrap();
        std::mem::forget(guard);
    }

    #[test]
    fn a_killed_daemon_does_not_lose_the_nodes_own_values() {
        const OWN: &str = "|/usr/lib/systemd/systemd-coredump %P %u %g\n";
        let dir = TempDir::new().unwrap();
        let (pattern, pipe) = (
            dir.path().join("core_pattern"),
            dir.path().join("core_pipe_limit"),
        );
        std::fs::write(&pattern, OWN).unwrap();
        std::fs::write(&pipe, "16\n").unwrap();

        // Killed twice, the second time with another handler path.
        install_and_get_killed("/h/coredrop", dir.path());
        install_and_get_killed("/other/coredrop", dir.path());
        assert!(is_our_pattern(&std::fs::read_to_string(&pattern).unwrap()));

        drop(
            CorePatternGuard::install_at(
                Path::new("/h/coredrop"),
                128,
                pattern.clone(),
                pipe.clone(),
                dir.path(),
            )
            .unwrap(),
        );
        assert_eq!(std::fs::read_to_string(&pattern).unwrap(), OWN);
        assert_eq!(std::fs::read_to_string(&pipe).unwrap(), "16\n");
        for file in [SAVED_PATTERN_FILE, SAVED_PIPE_LIMIT_FILE] {
            assert!(!dir.path().join(file).exists(), "{file} is removed");
        }
    }

    #[test]
    fn install_works_when_the_values_cannot_be_saved() {
        let dir = TempDir::new().unwrap();
        let pattern = dir.path().join("core_pattern");
        let pipe = dir.path().join("core_pipe_limit");
        std::fs::write(&pattern, "core\n").unwrap();
        std::fs::write(&pipe, "0\n").unwrap();
        drop(
            CorePatternGuard::install_at(
                Path::new("/h/coredrop"),
                16,
                pattern.clone(),
                pipe,
                &dir.path().join("missing"),
            )
            .unwrap(),
        );
        assert_eq!(std::fs::read_to_string(&pattern).unwrap(), "core\n");
    }
}

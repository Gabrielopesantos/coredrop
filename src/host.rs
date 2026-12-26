//! Host facts and files that the handler and the daemon both use.

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// The UTS hostname: the node name for the handler, which the kernel runs in
/// the host namespaces. The daemon pod prefers `--node-name`. Reads
/// `/proc/sys/kernel/hostname`; falls back to `localhost`.
#[must_use]
pub fn node_hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

/// Create `dir` (and missing parents, with the umask mode) and set `dir`
/// itself to mode `0700`, also when it exists: `create_dir_all` does not
/// touch the mode of an existing dir.
///
/// # Errors
///
/// Fails when the directory cannot be created or its mode cannot be set.
pub(crate) fn ensure_private_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
}

/// Write `bytes` to `path`, mode `0600`, through a temp file that is renamed
/// over it: a reader sees the old file or the new one, never a half-written
/// one. `create_new` (`O_EXCL`) also means the file is always a new inode, so
/// the mode always applies, and a planted file or symlink at either path is
/// replaced, never written through.
///
/// # Errors
///
/// Fails when the temp file cannot be written or renamed.
pub(crate) fn write_private_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    match std::fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)
}

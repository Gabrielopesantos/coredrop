//! The core drain: the kernel's core stream goes through zstd and sha256
//! into the bundle's core file in one pass, so the uncompressed core never
//! lands on disk or in memory. The drain stops at the size cap or when the
//! spool budget is used up; the closed pipe then ends the dump.
//!
//! The kernel holds the crashed process during the drain, so reading and
//! compressing overlap:
//!
//! ```text
//! pipe --> async reader ==[full chunks]==> thread: zstd -> sha256 -> file
//!          (deadline)   <=[empty chunks]==
//! ```
//!
//! The reader never blocks, so the deadline also ends a drain whose kernel or
//! disk hangs. The thread is then left behind; it ends with the process.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};
use tracing::warn;

use crate::handler::buildid::hex;
use crate::handler::elf::CoreSizeProbe;
use crate::manifest::TruncatedReason;
use crate::spool::SpoolBudget;

/// Input handed to the compressor at a time. With a limit on the stored bytes
/// the encoder is flushed after each chunk: zstd holds input back until it has
/// a full window, so without a flush the compressed size the check reads can
/// trail the input by megabytes. A flush ends the current block but keeps the
/// window, so it costs almost no ratio.
const CHUNK_BYTES: usize = 1024 * 1024;

/// Chunks between the reader and the compressor. This bounds the handler's
/// memory: the kernel waits when all of them are full.
const CHUNKS: usize = 4;

/// The zstd level of stored cores. Compression sets the speed of the drain.
/// On heap images of Rust, Python and Node.js programs, level 1 took 21-33%
/// less time than level 3, and the cores were 1-8% larger.
const ZSTD_LEVEL: i32 = 1;

/// Integrity stats for a drained core. The default value describes a core
/// that was not read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoreStats {
    /// Uncompressed bytes drained from the kernel's core pipe.
    pub bytes: u64,
    /// The core's full uncompressed size from its ELF headers. `None` when
    /// they do not give it.
    pub declared_bytes: Option<u64>,
    /// Bytes stored (zstd-compressed).
    pub stored_bytes: u64,
    /// sha256 (hex) of the *stored* bytes - the zstd-compressed core.
    /// `None` when nothing was stored.
    pub sha256: Option<String>,
    /// Why the stored core is incomplete; `None` when it is complete.
    pub truncated: Option<TruncatedReason>,
}

impl CoreStats {
    /// The core's full uncompressed size, as far as it is known: a truncated
    /// core is not read to its end.
    #[must_use]
    pub fn full_size(&self) -> u64 {
        self.declared_bytes.unwrap_or(0).max(self.bytes)
    }
}

/// The drain passed its deadline before the core stream ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreWriteTimeout {
    /// Bytes drained before the deadline.
    pub bytes: u64,
}

impl std::fmt::Display for CoreWriteTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("core drain exceeded the deadline")
    }
}

impl std::error::Error for CoreWriteTimeout {}

/// Where and how much of a core is stored: the core goes through zstd into
/// the bundle's [`CORE_FILE`](crate::spool::CORE_FILE). A core that is not
/// kept is never read: the handler closes the pipe, and the kernel stops the
/// dump.
pub struct CoreDrain {
    path: PathBuf,
    /// Max uncompressed bytes stored per core; `0` = unlimited.
    max_core_bytes: u64,
    /// Max compressed bytes stored, from [`crate::spool::Spool::core_budget`].
    max_stored_bytes: u64,
    /// The spool cap, checked again during the write.
    budget: Option<SpoolBudget>,
}

impl CoreDrain {
    /// A drain that writes the core to `path`, capped at
    /// `max_core_bytes` uncompressed (`0` = unlimited) and about
    /// `max_stored_bytes` compressed. With a `budget`, it also stops storing
    /// once the spool as a whole is full.
    #[must_use]
    pub fn new(
        path: PathBuf,
        max_core_bytes: u64,
        max_stored_bytes: u64,
        budget: Option<SpoolBudget>,
    ) -> Self {
        Self {
            path,
            max_core_bytes,
            max_stored_bytes,
            budget,
        }
    }

    /// Drain `reader` to its end, or to a size limit, and store the core. The
    /// caller then closes the pipe. `deadline`, when set, bounds the whole drain: the handler holds a `core_pipe_limit` slot
    /// while this call runs.
    ///
    /// # Errors
    ///
    /// [`CoreWriteTimeout`] when `deadline` passes before the core is stored,
    /// and otherwise only when the core file cannot be created or written.
    pub async fn drain_core<R>(
        &self,
        reader: &mut R,
        deadline: Option<Duration>,
    ) -> Result<CoreStats>
    where
        R: AsyncRead + Unpin + ?Sized,
    {
        let deadline_at = deadline.map(|d| Instant::now() + d);
        // The caller syncs the file once it has released the core pipe: a
        // slow fsync must not hold the kernel's `core_pipe_limit` slot.
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&self.path)
            .with_context(|| format!("creating {}", self.path.display()))?;
        let (full_tx, full_rx) = mpsc::channel(CHUNKS);
        let (empty_tx, mut empty_rx) = mpsc::unbounded_channel();
        for _ in 0..CHUNKS {
            let _ = empty_tx.send(vec![0u8; CHUNK_BYTES]);
        }
        let mut writer = CoreWriter::new(file, self.max_stored_bytes, self.budget.clone())
            .context("starting the zstd stream")?;
        let (done_tx, done_rx) = oneshot::channel();
        // Not `spawn_blocking`: the runtime waits for such a task when it
        // stops, so a hung disk would keep the handler alive.
        std::thread::Builder::new()
            .name("core-writer".into())
            .spawn(move || {
                let _ = done_tx.send(
                    writer
                        .run(full_rx, &empty_tx)
                        .and_then(|()| writer.finish()),
                );
            })
            .context("starting the core writer thread")?;

        let read = read_core(
            reader,
            self.max_core_bytes,
            deadline_at,
            &mut empty_rx,
            full_tx,
        )
        .await?;
        let Ok(stored) = race(done_rx, deadline_at).await else {
            warn!(
                drained = read.bytes,
                "core drain exceeded the deadline while writing"
            );
            return Err(CoreWriteTimeout { bytes: read.bytes }.into());
        };
        let stored = stored
            .map_err(|_| anyhow!("the core writer thread failed"))?
            .context("writing the core")?;
        Ok(CoreStats {
            bytes: read.bytes,
            declared_bytes: read.declared_bytes,
            stored_bytes: stored.bytes,
            sha256: Some(stored.sha256),
            // The writer's reason comes first: it stopped the reader.
            truncated: stored.truncated.or(read.truncated),
        })
    }
}

/// Put `deadline_at` on one await.
async fn race<T>(
    fut: impl std::future::Future<Output = T>,
    deadline_at: Option<Instant>,
) -> Result<T, tokio::time::error::Elapsed> {
    match deadline_at {
        Some(dl) => timeout_at(dl, fut).await,
        None => Ok(fut.await),
    }
}

/// What the reader saw of a core.
struct ReadCore {
    bytes: u64,
    declared_bytes: Option<u64>,
    truncated: Option<TruncatedReason>,
}

/// Read `core` into chunks from `empty` and send them to `full`, until EOF,
/// `max_core_bytes` (`0` = unlimited), or until the writer stops. An EOF before
/// the size that the core's ELF headers declare is a truncated core: the
/// kernel ends an interrupted dump with a normal EOF. `full` closes on return,
/// which makes the writer finish.
async fn read_core<R>(
    core: &mut R,
    max_core_bytes: u64,
    deadline_at: Option<Instant>,
    empty: &mut mpsc::UnboundedReceiver<Vec<u8>>,
    full: mpsc::Sender<Vec<u8>>,
) -> Result<ReadCore>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let cap = if max_core_bytes == 0 {
        u64::MAX
    } else {
        max_core_bytes
    };
    let mut probe = CoreSizeProbe::default();
    let mut drained = 0u64;
    let timed_out = |bytes: u64, what: &str| {
        warn!(
            drained = bytes,
            "core drain exceeded the deadline while {what}"
        );
        anyhow::Error::from(CoreWriteTimeout { bytes })
    };
    let truncated = loop {
        let mut chunk = match race(empty.recv(), deadline_at).await {
            Ok(Some(chunk)) => chunk,
            // The writer stopped: a full spool or a write error.
            Ok(None) => break None,
            Err(_elapsed) => return Err(timed_out(drained, "writing")),
        };
        let mut len = 0;
        let mut end = None;
        while len < CHUNK_BYTES && end.is_none() {
            let n = match race(core.read(&mut chunk[len..]), deadline_at).await {
                Ok(Ok(0)) => {
                    end = Some(if probe.is_cut_off(drained) {
                        warn!(
                            drained,
                            declared = probe.size(),
                            "core stream ended early - finalizing partial core as truncated"
                        );
                        Some(TruncatedReason::Interrupted)
                    } else {
                        None
                    });
                    0
                }
                Ok(Ok(n)) => n,
                Ok(Err(e)) => {
                    warn!(error = %e, drained, "core stream read error - finalizing partial core as truncated");
                    end = Some(Some(TruncatedReason::StreamError));
                    0
                }
                Err(_elapsed) => return Err(timed_out(drained, "reading")),
            };
            probe.push(&chunk[len..len + n]);
            drained += n as u64;
            len += n;
            if drained > cap {
                warn!(cap, "core exceeds size cap - storing first {cap} bytes");
                // The bytes past the cap are all from this read, so this
                // fits a usize and is at most `len`.
                len -= usize::try_from(drained - cap).unwrap_or(len);
                end = Some(Some(TruncatedReason::SizeCap));
            } else if drained == cap && probe.is_cut_off(drained) {
                // The declared size tells that more follows. Do not wait for
                // it: the dump can stall.
                warn!(cap, "core exceeds size cap - storing first {cap} bytes");
                end = Some(Some(TruncatedReason::SizeCap));
            }
        }
        chunk.truncate(len);
        // There are as many slots as chunks, so this never waits.
        if len > 0 && full.send(chunk).await.is_err() {
            break None;
        }
        if let Some(truncated) = end {
            break truncated;
        }
    };
    Ok(ReadCore {
        bytes: drained,
        declared_bytes: probe.size(),
        truncated,
    })
}

/// What the writer stored of a core.
struct StoredCore {
    bytes: u64,
    sha256: String,
    truncated: Option<TruncatedReason>,
}

/// Compresses, hashes and writes chunks of a core, on its own thread.
struct CoreWriter {
    /// `None` once finished.
    encoder: Option<zstd::stream::write::Encoder<'static, HashingWriter>>,
    max_stored_bytes: u64,
    budget: Option<SpoolBudget>,
    /// Stored bytes at the last check of `budget`.
    checked_at: u64,
    full: bool,
    truncated: Option<TruncatedReason>,
}

impl CoreWriter {
    fn new(
        file: File,
        max_stored_bytes: u64,
        budget: Option<SpoolBudget>,
    ) -> std::io::Result<Self> {
        let sink = HashingWriter {
            file,
            hasher: Sha256::new(),
            bytes: 0,
        };
        Ok(Self {
            encoder: Some(zstd::stream::write::Encoder::new(sink, ZSTD_LEVEL)?),
            max_stored_bytes,
            budget,
            checked_at: 0,
            full: false,
            truncated: None,
        })
    }

    /// Store the chunks from `full` and give them back through `empty`, until
    /// the reader is done or the spool is full.
    fn run(
        &mut self,
        mut full: mpsc::Receiver<Vec<u8>>,
        empty: &mpsc::UnboundedSender<Vec<u8>>,
    ) -> std::io::Result<()> {
        while let Some(mut chunk) = full.blocking_recv() {
            // Checked only when more of the core arrives: a core that ends
            // exactly at the limit is complete.
            if self.full {
                self.truncated = Some(TruncatedReason::SpoolFull);
                return Ok(());
            }
            self.store(&chunk)?;
            chunk.resize(CHUNK_BYTES, 0);
            let _ = empty.send(chunk);
        }
        Ok(())
    }

    fn store(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        let Some(encoder) = &mut self.encoder else {
            return Ok(());
        };
        encoder.write_all(chunk)?;
        if self.max_stored_bytes == u64::MAX {
            return Ok(());
        }
        // The flush puts the stored bytes on disk, so the spool's usage
        // includes them.
        encoder.flush()?;
        let stored = encoder.get_ref().bytes;
        if stored >= self.max_stored_bytes {
            warn!(
                max_stored_bytes = self.max_stored_bytes,
                "spool budget used up - keeping the core so far"
            );
            self.full = true;
        } else if let Some(budget) = &self.budget
            && stored - self.checked_at >= budget.recheck_every
        {
            self.checked_at = stored;
            if !budget.has_room() {
                warn!(stored, "spool is full - keeping the core so far");
                self.full = true;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> std::io::Result<StoredCore> {
        let encoder = self
            .encoder
            .take()
            .ok_or_else(|| std::io::Error::other("the zstd stream is finished already"))?;
        let sink = encoder.finish()?;
        Ok(StoredCore {
            bytes: sink.bytes,
            sha256: hex(&sink.hasher.finalize()),
            truncated: self.truncated,
        })
    }
}

struct HashingWriter {
    file: File,
    hasher: Sha256,
    bytes: u64,
}

impl Write for HashingWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.bytes += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::io;
    use std::os::unix::fs::MetadataExt;

    use async_compression::tokio::bufread::ZstdDecoder;
    use tempfile::TempDir;

    use super::*;
    use crate::handler::elf::tests::synthetic_core;
    use crate::testutil::{FlakyReader, StallReader};

    use crate::spool::{Bundle, CORE_FILE, Spool};

    /// A spool in a temp dir with one fresh bundle.
    fn bundle() -> (TempDir, Spool, Bundle) {
        let dir = TempDir::new().unwrap();
        let spool = Spool::new(dir.path().join("spool"));
        let bundle = spool.create_bundle("1-2-pod-cid").unwrap();
        (dir, spool, bundle)
    }

    async fn unzstd(bytes: &[u8]) -> Vec<u8> {
        let mut dec = ZstdDecoder::new(io::Cursor::new(bytes.to_vec()));
        let mut out = Vec::new();
        dec.read_to_end(&mut out).await.unwrap();
        out
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        hex(&Sha256::digest(bytes))
    }

    async fn drain(
        bundle: &Bundle,
        reader: &mut (dyn AsyncRead + Unpin + Send),
        max_core_bytes: u64,
        max_stored_bytes: u64,
        deadline: Option<Duration>,
    ) -> Result<CoreStats> {
        CoreDrain::new(
            bundle.path(CORE_FILE),
            max_core_bytes,
            max_stored_bytes,
            None,
        )
        .drain_core(reader, deadline)
        .await
    }

    #[tokio::test]
    async fn streams_zstd_with_integrity_and_round_trips() {
        let core: Vec<u8> = (0..200_000u32).map(|i| (i % 7) as u8).collect();
        let (_dir, _spool, bundle) = bundle();

        let mut reader: &[u8] = &core;
        let stats = drain(&bundle, &mut reader, 0, u64::MAX, None)
            .await
            .unwrap();

        let stored = std::fs::read(bundle.path(CORE_FILE)).unwrap();
        assert_eq!(stats.truncated, None);
        assert_eq!(stats.bytes, core.len() as u64);
        assert_eq!(stats.stored_bytes, stored.len() as u64);
        assert!(
            stats.stored_bytes < stats.bytes,
            "zstd should compress this"
        );
        assert_eq!(stats.sha256.as_deref(), Some(sha256_hex(&stored).as_str()));
        assert_eq!(unzstd(&stored).await, core);
        let mode = std::fs::metadata(bundle.path(CORE_FILE)).unwrap().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[tokio::test]
    async fn marks_truncated_on_a_short_read_but_finalizes_the_partial() {
        let chunk = vec![0x5Au8; 50_000];
        let (_dir, _spool, bundle) = bundle();

        let mut reader = FlakyReader {
            chunk: chunk.clone(),
            sent: false,
        };
        let stats = drain(&bundle, &mut reader, 0, u64::MAX, None)
            .await
            .unwrap();

        assert_eq!(stats.truncated, Some(TruncatedReason::StreamError));
        assert_eq!(stats.bytes, chunk.len() as u64);
        let stored = std::fs::read(bundle.path(CORE_FILE)).unwrap();
        assert_eq!(unzstd(&stored).await, chunk);
    }

    /// The kernel ends an interrupted dump with a normal EOF, so only the
    /// ELF headers show that the core is incomplete.
    #[tokio::test]
    async fn an_eof_before_the_declared_size_is_a_truncated_core() {
        let core = synthetic_core(3_000_000);
        for (sent, truncated) in [
            (core.len(), None),
            (core.len() - 1, Some(TruncatedReason::Interrupted)),
            (1_000_000, Some(TruncatedReason::Interrupted)),
        ] {
            let (_dir, _spool, bundle) = bundle();
            let mut reader = &core[..sent];
            let stats = drain(&bundle, &mut reader, 0, u64::MAX, None)
                .await
                .unwrap();

            assert_eq!(stats.truncated, truncated, "{sent} bytes sent");
            assert_eq!(stats.bytes, sent as u64);
            assert_eq!(stats.full_size(), core.len() as u64);
            let stored = std::fs::read(bundle.path(CORE_FILE)).unwrap();
            assert_eq!(unzstd(&stored).await, &core[..sent]);
        }
    }

    #[tokio::test]
    async fn stops_reading_at_the_size_cap_and_still_knows_the_full_size() {
        let core = synthetic_core(4_000_000);
        let (_dir, _spool, bundle) = bundle();

        let mut reader: &[u8] = &core;
        let stats = drain(&bundle, &mut reader, 1_000_000, u64::MAX, None)
            .await
            .unwrap();

        assert_eq!(stats.truncated, Some(TruncatedReason::SizeCap));
        assert!(
            stats.bytes <= 1_000_000 + CHUNK_BYTES as u64,
            "read {} bytes",
            stats.bytes
        );
        assert_eq!(stats.bytes, (core.len() - reader.len()) as u64);
        assert_eq!(stats.full_size(), 4_000_000);
        let stored = std::fs::read(bundle.path(CORE_FILE)).unwrap();
        assert_eq!(unzstd(&stored).await, &core[..1_000_000]);
    }

    #[tokio::test]
    async fn a_stall_at_exactly_the_cap_keeps_the_core() {
        let core = synthetic_core(4 << 20);
        let (_dir, _spool, bundle) = bundle();
        let mut reader = (&core[..1 << 20]).chain(StallReader);
        let deadline = Some(Duration::from_secs(5));
        let stats = drain(&bundle, &mut reader, 1 << 20, u64::MAX, deadline)
            .await
            .unwrap();
        assert_eq!(stats.truncated, Some(TruncatedReason::SizeCap));
        assert_eq!(stats.bytes, 1 << 20);
    }

    #[tokio::test]
    async fn a_core_of_exactly_the_cap_is_complete() {
        let core = synthetic_core(1_000_000);
        let (_dir, _spool, bundle) = bundle();
        let mut reader: &[u8] = &core;
        let stats = drain(&bundle, &mut reader, 1_000_000, u64::MAX, None)
            .await
            .unwrap();
        assert_eq!(stats.truncated, None);
    }

    /// `len` bytes of xorshift output. It is incompressible, so compressed
    /// bytes track the input closely.
    fn incompressible(len: usize) -> Vec<u8> {
        let mut xorshift = 0x2545_f491_4f6c_dd1du64;
        (0..len)
            .map(|_| {
                xorshift ^= xorshift << 13;
                xorshift ^= xorshift >> 7;
                xorshift ^= xorshift << 17;
                xorshift.to_le_bytes()[0]
            })
            .collect()
    }

    #[tokio::test]
    async fn stops_storing_when_the_spool_budget_is_used_up() {
        let core = incompressible(12 * CHUNK_BYTES);
        let (_dir, _spool, bundle) = bundle();

        let mut reader: &[u8] = &core;
        let stats = drain(&bundle, &mut reader, 0, 300_000, None).await.unwrap();

        assert!(!reader.is_empty(), "the rest is not read");
        assert_eq!(stats.truncated, Some(TruncatedReason::SpoolFull));
        assert!(
            stats.stored_bytes < 300_000 + 2 * CHUNK_BYTES as u64,
            "stored {} bytes",
            stats.stored_bytes
        );
        let stored = std::fs::read(bundle.path(CORE_FILE)).unwrap();
        let prefix = unzstd(&stored).await;
        assert_eq!(prefix, &core[..prefix.len()], "stored core is a prefix");
    }

    /// Two captures start with the same budget, from the same spool usage.
    /// The recheck during the write counts each other's bytes, so together
    /// they stay near the cap instead of each filling it.
    #[tokio::test]
    async fn concurrent_drains_share_the_spool_cap() {
        const MAX: u64 = 4 * 1024 * 1024;
        let core = incompressible(12 * 1024 * 1024);
        let dir = TempDir::new().unwrap();
        let spool = Spool::new(dir.path().join("spool"));
        let a = spool.create_bundle("1-1-pod-a").unwrap();
        let b = spool.create_bundle("1-2-pod-b").unwrap();
        let budget = spool.core_budget(MAX, 0);
        assert_eq!(budget, MAX);
        let drain_for = |bundle: &Bundle| {
            let mut spool_budget = SpoolBudget::new(spool.clone(), MAX, 0);
            spool_budget.recheck_every = 0;
            CoreDrain::new(bundle.path(CORE_FILE), 0, budget, Some(spool_budget))
        };
        let (drain_a, drain_b) = (drain_for(&a), drain_for(&b));

        let (mut reader_a, mut reader_b): (&[u8], &[u8]) = (&core, &core);
        let (stats_a, stats_b) = tokio::join!(
            drain_a.drain_core(&mut reader_a, None),
            drain_b.drain_core(&mut reader_b, None),
        );
        let (stats_a, stats_b) = (stats_a.unwrap(), stats_b.unwrap());

        for stats in [&stats_a, &stats_b] {
            assert_eq!(stats.truncated, Some(TruncatedReason::SpoolFull));
        }
        // Each capture can pass the cap by about one chunk before its check.
        let slack = 2 * 2 * CHUNK_BYTES as u64;
        assert!(
            spool.usage_bytes() <= MAX + slack,
            "spool holds {} bytes, cap {MAX}",
            spool.usage_bytes()
        );
    }

    #[tokio::test]
    async fn a_stall_after_the_size_cap_does_not_delay_the_core() {
        let core: Vec<u8> = (0..50_000u32).map(|i| (i % 251) as u8).collect();
        let (_dir, _spool, bundle) = bundle();
        // The kernel sends more than the cap, then stalls.
        let mut reader = (&core[..]).chain(StallReader);

        let stats = drain(
            &bundle,
            &mut reader,
            10_000,
            u64::MAX,
            Some(Duration::from_secs(1)),
        )
        .await
        .unwrap();

        assert_eq!(stats.truncated, Some(TruncatedReason::SizeCap));
        let stored = std::fs::read(bundle.path(CORE_FILE)).unwrap();
        assert_eq!(unzstd(&stored).await, &core[..10_000]);
    }

    #[tokio::test]
    async fn drain_errors_on_deadline_before_any_bytes_arrive() {
        let (_dir, _spool, bundle) = bundle();
        let mut reader = StallReader;
        let result = drain(
            &bundle,
            &mut reader,
            0,
            u64::MAX,
            Some(Duration::from_secs(1)),
        )
        .await;
        let err = result.unwrap_err();
        assert_eq!(
            err.downcast_ref::<CoreWriteTimeout>(),
            Some(&CoreWriteTimeout { bytes: 0 }),
            "{err:#}"
        );
    }
}

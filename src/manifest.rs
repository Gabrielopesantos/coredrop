//! The JSON manifest sidecar written next to each captured core.
//!
//! After core drain + `/proc` snapshot + crictl enrichment, the handler
//! assembles a `Manifest` and writes it into the capture's spool bundle. The
//! daemon uploads it to
//! `[{clusterName}/]{podUID}/{containerID}/{ts}-{hostPid}-manifest.json` - sibling
//! to the core at `...-core.zst`. The manifest is the "record": a manifest pointing at a
//! missing core is a real bug; an orphan core with no manifest is GC-able.
//!
//! Upload ordering: core -> proc snapshot -> manifest.

use serde::{Deserialize, Serialize};

/// The top-level manifest written next to each captured core.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)] // DTO: fields are self-explanatory.
pub struct Manifest {
    pub schema_version: u32,
    /// RFC3339 timestamp of the crash (from the kernel's `%t` specifier).
    pub captured_at: String,
    /// The configured cluster name; absent when none is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_name: Option<String>,
    /// Node hostname.
    pub node: String,
    pub signal: i32,
    pub signal_name: Option<String>,
    /// Slash-mangled executable path (the kernel's `%E` specifier).
    pub exe: String,
    /// GNU build-id of the main executable, if readable.
    pub build_id: Option<String>,
    /// Container identity (cgroup-derived + crictl-enriched).
    pub identity: ManifestIdentity,
    pub core: CoreRef,
    pub proc_snapshot: Option<ProcSnapshotRef>,
}

/// Container identity in the manifest. `pod_uid` and `container_id` are always
/// present (cgroup-derived); the remaining fields are best-effort from crictl.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)] // DTO: fields are self-explanatory.
pub struct ManifestIdentity {
    pub pod_uid: String,
    pub container_id: String,
    pub namespace: Option<String>,
    pub pod_name: Option<String>,
    pub container_name: Option<String>,
    pub image: Option<String>,
    pub image_digest: Option<String>,
    /// Restart count analog from `crictl inspect` (`status.metadata.attempt`).
    /// Best-effort: `None` when crictl was unavailable or returned no attempt.
    pub restart_count: Option<u32>,
}

/// Why a stored core is incomplete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TruncatedReason {
    /// The core is larger than `--max-core-size`.
    SizeCap,
    /// The spool filled up while the core was written.
    SpoolFull,
    /// The core stream failed during the dump.
    StreamError,
    /// The kernel stopped the dump early, for example because the process got
    /// SIGKILL when its pod was deleted.
    Interrupted,
}

/// Reference to the captured core object.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)] // DTO: fields are self-explanatory.
pub struct CoreRef {
    /// Whether a core was stored (`false` when the core was skipped or
    /// dropped). Without a store, no manifest is written.
    pub present: bool,
    pub object_key: Option<String>,
    pub sha256: Option<String>,
    /// Full uncompressed size of the core in bytes, also when the stored core
    /// is truncated. The core's ELF headers give it; when they do not, it is
    /// the number of bytes read.
    pub size_bytes: Option<u64>,
    /// Compressed size in bytes (what's stored in the object store).
    pub stored_bytes: Option<u64>,
    pub truncated: bool,
    /// Why the core is truncated. Absent when not truncated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated_reason: Option<TruncatedReason>,
    /// Why no core was stored despite a configured store: `rate_limit` |
    /// `spool_full` | `core_write_timeout`. Absent when a core is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped_reason: Option<String>,
    /// Compression codec applied to the stored object.
    pub codec: String,
}

/// Reference to the `/proc` snapshot tar uploaded alongside the core.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)] // DTO: fields are self-explanatory.
pub struct ProcSnapshotRef {
    pub object_key: String,
    pub truncated: bool,
    pub file_count: usize,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        Manifest {
            schema_version: 1,
            captured_at: "2026-06-27T12:00:00+00:00".into(),
            cluster_name: Some("prod".into()),
            node: "node-a".into(),
            signal: 11,
            signal_name: Some("SIGSEGV".into()),
            exe: "!usr!bin!app".into(),
            build_id: Some("deadbeef0123".into()),
            identity: ManifestIdentity {
                pod_uid: "abc-123".into(),
                container_id: "def456".into(),
                namespace: Some("default".into()),
                pod_name: Some("my-pod".into()),
                container_name: Some("app".into()),
                image: Some("ubuntu:latest".into()),
                image_digest: Some("sha256:cafebabe".into()),
                restart_count: Some(2),
            },
            core: CoreRef {
                present: true,
                object_key: Some("prod/abc-123/def456/1234567890-core.zst".into()),
                sha256: Some("aaaa".into()),
                size_bytes: Some(1_000_000),
                stored_bytes: Some(200_000),
                truncated: false,
                truncated_reason: None,
                skipped_reason: None,
                codec: "zstd".into(),
            },
            proc_snapshot: Some(ProcSnapshotRef {
                object_key: "prod/abc-123/def456/1234567890-procsnapshot.tar".into(),
                truncated: false,
                file_count: 7,
            }),
        }
    }

    #[test]
    fn round_trips_through_json() {
        let m = sample();
        let json = serde_json::to_string(&m).unwrap();
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.schema_version, 1);
        assert_eq!(back.identity.namespace.as_deref(), Some("default"));
        assert_eq!(back.identity.restart_count, Some(2));
        assert!(back.core.present);
        assert_eq!(back.proc_snapshot.as_ref().unwrap().file_count, 7);
    }

    #[test]
    fn reason_fields_are_omitted_rather_than_null() {
        // `truncated_reason` and `skipped_reason` are `skip_serializing_if`:
        // a consumer distinguishes "no reason" by the key's absence, so an
        // explicit `null` would be a schema change.
        let json = serde_json::to_string(&sample()).unwrap();
        assert!(!json.contains("truncated_reason"), "{json}");
        assert!(!json.contains("skipped_reason"), "{json}");

        let mut m = sample();
        m.core.truncated = true;
        m.core.truncated_reason = Some(TruncatedReason::SizeCap);
        m.core.skipped_reason = Some("rate_limit".into());
        let json = serde_json::to_string(&m).unwrap();
        assert!(json.contains(r#""truncated_reason":"size_cap""#), "{json}");
        assert!(json.contains(r#""skipped_reason":"rate_limit""#), "{json}");

        // Both still round-trip, and an absent key deserializes to None.
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.core.truncated_reason, Some(TruncatedReason::SizeCap));
    }

    #[test]
    fn no_core_manifest_is_valid() {
        // Rate-limited and no-store captures still write a manifest; it must
        // deserialize with every core field empty.
        let mut m = sample();
        m.core.present = false;
        m.core.object_key = None;
        m.core.sha256 = None;
        m.core.size_bytes = None;
        m.core.stored_bytes = None;
        m.proc_snapshot = None;
        let json = serde_json::to_string(&m).unwrap();
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert!(!back.core.present);
        assert!(back.proc_snapshot.is_none());
    }
}

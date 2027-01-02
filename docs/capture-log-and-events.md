# Capture log and Events

The kernel gives the handler no stdout, so the handler reports every capture
to the daemon over a unix datagram socket (`/run/coredrop/events.sock`).
The daemon logs `capture spooled` when a capture reaches the spool,
and one `capture complete` line per capture once it is done - uploaded, or
ended without an upload. Failures, non-pod crashes and crashes the
[capture filter](configuration.md#capture-filter) drops
(`outcome="filtered"`, no Event) are included:

```sh
$ kubectl -n <namespace> logs ds/coredrop | grep 'capture complete'
INFO coredrop::daemon::k8s_events::log: capture complete outcome="uploaded" namespace="default" pod="my-app-7f8b9c" container="app" ... manifest_key="<podUID>/<containerID>/1717000000-4242-manifest.json"
WARN coredrop::daemon::k8s_events::log: capture complete outcome="failed" ... error="draining core stream: ..."
```

The first failed upload of a capture is logged as a warning, `bundle upload
failed; will retry`, with the store's error. Its later retries log at debug
level; `coredrop_upload_attempts_total{result="error"}` counts all of them
(see [Metrics](metrics.md)). The uploader retries with exponential backoff,
so a transient failure (a network fault, a short store outage) recovers on a
later attempt. A bundle that is still not uploaded when it is older than
`--spool-max-age-secs` (default 7 days) is deleted, logged as `bundle is past
the spool max age; deleting it`, and its capture completes as
`outcome="failed"`. The core is then lost.

A crash the handler never sees, for example because the handler binary is
missing, shows up only in the node's kernel log (`dmesg`: `coredump: ...
pipe failed`).

## Kubernetes Events

Most people debugging a pod start at `kubectl`, so coredrop also reports each
capture as a Kubernetes Event on the crashing pod.
`kubectl describe pod`/`kubectl get events` then surfaces the crash directly:

```sh
$ kubectl get events --field-selector reason=CoreDumped
LAST SEEN   TYPE      REASON       OBJECT              MESSAGE
2m          Warning   CoreDumped   pod/my-app-7f8b9c   core dumped (signal SIGSEGV); artifacts at <podUID>/<containerID>/1717000000-4242-manifest.json
```

| Outcome | Event reason |
| --- | --- |
| Core uploaded | `CoreDumped` |
| Rate-limit budget exhausted | `CoreDumpSuppressed` |
| Spool full, core dropped | `CoreDumpSpoolFull` |
| Core write timeout passed, core dropped | `CoreDumpWriteTimeout` |
| No object store configured | `CoreDiscardedNoStore` |

A spooled capture gets its Event once it is uploaded, so the manifest key in
the message always exists in the store. An Event without a key has no manifest:
the disk was below its free-space floor, or no store is configured. After 60
crashes of a pod in an hour, further ones are logged as `suppressed-rate-limit`
with no `manifest_key`, and get no Event. Keys in Events, log lines and
manifests are relative to the store URL: with `s3://bucket/coredumps`, the
key `<podUID>/...` is the object `coredumps/<podUID>/...` in the bucket.

Only the daemon touches the API server, so the ServiceAccount token never
reaches the handler. A crash-looping pod bumps one Event's `series.count`
instead of creating a new object per crash. Events require crictl-enriched
identity (namespace + pod name) - a cgroup-only identity has no pod object to
target and is skipped.

Disable Events with `--no-events`, or the chart's
`events.enabled: false` (also skips rendering the events RBAC). The capture
log stays on.

# Retrieving artifacts

coredrop has no retrieval command - artifacts are plain objects at a
predictable key, so any object-store CLI works. Given a manifest key (from a
k8s Event's message, or listing the bucket) or its
`[{clusterName}/]{podUID}/{containerID}/{timestamp}-{hostPID}` prefix, set it once
and use it in the commands below:

```sh
prefix='<podUID>/<containerID>/1717000000-4242'
```

## S3/S3-compatible (MinIO, etc.)

```sh
aws s3 cp "s3://crash-artifacts/${prefix}-manifest.json" - | jq .
aws s3 cp "s3://crash-artifacts/${prefix}-core.zst" core.zst && zstd -d core.zst
```

## GCS

```sh
gsutil cat "gs://crash-artifacts/${prefix}-manifest.json" | jq .
gsutil cp "gs://crash-artifacts/${prefix}-core.zst" core.zst && zstd -d core.zst
```

## Azure

```sh
az storage blob download --container-name crash-artifacts \
  --name "${prefix}-manifest.json" --auth-mode login -f - | jq .
az storage blob download --container-name crash-artifacts \
  --name "${prefix}-core.zst" --auth-mode login -f core.zst
```

## Debugging the core

Check `core.truncated` in the manifest first. `core.truncated_reason` says why
the core is incomplete:

| Reason | Meaning |
| --- | --- |
| `size_cap` | The core is larger than `capture.maxCoreSize` |
| `spool_full` | The spool filled up while the core was written |
| `interrupted` | The kernel stopped the dump early, for example because the pod was deleted during the dump |
| `stream_error` | Reading the core failed |

`core.size_bytes` is the full size of the core, also when it is truncated. If the
handler cannot determine the size from the ELF headers, it reports the bytes
read as a lower bound. This includes a cap inside the program-header table. gdb can open a truncated core, but some memory is missing.

Run `zstd -d core.zst`, then `gdb <binary> core`. Match the manifest's
`build_id` against your symbol store.

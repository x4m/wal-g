# WAL-G storage configuration

WAL-G can store backups in S3, Google Cloud Storage, Azure, Alicloud, Swift, remote host (via SSH) or local file system. 

S3
-----------

To connect to Amazon S3, WAL-G requires that this variable be set:

* `WALG_S3_PREFIX`
(e.g. `s3://bucket/path/to/folder`) (alternative form `WALE_S3_PREFIX`)

WAL-G determines AWS credentials [like other AWS tools](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html). You can set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (optionally with `AWS_SESSION_TOKEN`), or `~/.aws/credentials` (optionally with `AWS_PROFILE`), or you can set nothing to fetch credentials from the EC2 metadata service automatically.

**Optional variables**

* `AWS_ROLE_ARN`
(e.g. `arn:aws:iam::123123123123:role/s3_access`)

Set this variable along with `AWS_ROLE_SESSION_NAME` if you are using [AWS IAM](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-role.html#cli-configure-role-oidc) roles to access S3 buckets.

* `AWS_ROLE_SESSION_NAME`

Specifies the name to attach to the role session. Useful only when `AWS_ROLE_ARN` is set.

* `AWS_REGION`
(e.g. `us-west-2`)

WAL-G can automatically determine the S3 bucket's region using `s3:GetBucketLocation`, but if you wish to avoid this API call or forbid it from the applicable IAM policy, specify this variable.

* `AWS_ENDPOINT`

Overrides the default hostname to connect to an S3-compatible service. i.e, `http://s3-like-service:9000`

* `S3_ENDPOINT_SOURCE`

Use to bypass balancer and connect directly to host. In the balancer-bypass mode we replace the request host with the address of a specific node returned by the endpoint source.

* `S3_ENDPOINT_PORT`

Sets port to use for s3 connection. By default 443 is used.

* `S3_ENDPOINT_PROTOCOL`

When `S3_ENDPOINT_SOURCE` is set, use this option to specify protocol (http, https). By default will use protocol from  `AWS_ENDPOINT`

* `AWS_S3_FORCE_PATH_STYLE`

To enable path-style addressing (i.e., `http://s3.amazonaws.com/BUCKET/KEY`) when connecting to an S3-compatible service that lack of support for sub-domain style bucket URLs (i.e., `http://BUCKET.s3.amazonaws.com/KEY`). Defaults to `false`.

* `WALG_S3_STORAGE_CLASS`

To configure the S3 storage class used for backup files, use `WALG_S3_STORAGE_CLASS`. By default, WAL-G uses the "STANDARD" storage class. Other supported values include "STANDARD_IA" for Infrequent Access and "REDUCED_REDUNDANCY" for Reduced Redundancy.

* `WALG_S3_SSE`

To enable S3 server-side encryption, set to the algorithm to use when storing the objects in S3 (i.e., `AES256`, `aws:kms`).

* `WALG_S3_SSE_KMS_ID`

If using S3 server-side encryption with `aws:kms`, the KMS Key ID to use for object encryption.

* `WALG_CSE_KMS_ID`

To configure AWS KMS key for client-side encryption and decryption. By default, no encryption is used. (AWS_REGION or WALG_CSE_KMS_REGION required to be set when using AWS KMS key client-side encryption)

* `WALG_CSE_KMS_REGION`

To configure AWS KMS key for client-side encryption and decryption. By default, no encryption is used. (AWS_REGION or WALG_CSE_KMS_REGION required to be set when using AWS KMS key client-side encryption)

* `WALG_S3_RANGE_BATCH_ENABLED`

Set to TRUE to allow wal-g in case of network problems to continue downloading from the point that was already downloaded using HTTP Range query. This option is useful when download big files more than few hours.

* `WALG_S3_RANGE_MAX_RETRIES`

If `WALG_S3_RANGE_BATCH_ENABLED` enabled, wal-g will try to reconnect N times, by default 10 times

* `WALG_S3_USE_LIST_OBJECTS_V1`

By default, WAL-G uses [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html) to fetch S3 storage folder listings.
However, some S3-compatible storages may not support it.
Set this setting to `true` to use [ListObjects](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjects.html) instead.

* `WALG_S3_MAX_RETRIES`

Overrides the default request retry limit while interacting with S3. Default is 15.

* `S3_MIN_THROTTLING_RETRY_DELAY`

Overrides the default minimum time between retries when throttled in milliseconds. Default is 500ms.

* `S3_MAX_THROTTLING_RETRY_DELAY`

Overrides the default minimum time between retries when throttled in milliseconds. Default is 300000ms.

* `S3_RETENTION_PERIOD`

Sets retention period in seconds to files, uploaded to s3. Default is disabled with value -1.

* `S3_RETENTION_MODE`

Sets mode of retention (GOVERNANCE/COMPLIANCE). Default is GOVERNANCE, which means, that files can still be deleted if user has special permissions.
COMPLIANCE mode prohibits deletion for everyone before retention period is over.

* `S3_SKIP_VALIDATION`

By default wal-g validates s3 credentials before work. If you want to disable validation, set this setting to true.

* `S3_ENABLE_VERSIONING`

By default, WAL-G checks whether versioning is enabled on the bucket. When the user already knows the bucket’s versioning state, this setting allows them to specify `enabled` or `disabled`, avoiding an unnecessary round trip to the server.

* `S3_DELETE_BATCH_SIZE`

Sets batch size for object deletion. By default is set to 1000.

GCS
-----------
To store backups in Google Cloud Storage, WAL-G requires that this variable be set:

* `WALG_GS_PREFIX`
to specify where to store backups (e.g. `gs://x4m-test-bucket/walg-folder`)

WAL-G determines Google Cloud credentials using [application-default credentials](https://cloud.google.com/docs/authentication/production) like other GCP tools. You can set `GOOGLE_APPLICATION_CREDENTIALS` to point to a service account json key from GCP. If you set nothing, WAL-G will attempt to fetch credentials from the GCE/GKE metadata service.

**Optional variables**

* `GCS_CONTEXT_TIMEOUT`

Default: 1 hour.

* `GCS_NORMALIZE_PREFIX`

Controls the trimming of extra slashes in paths. The default is `true`. To allow restoring from WAL-E archives on GCS, set it to `false` and keep double slashes in `WALG_GS_PREFIX` values.

* `GCS_ENCRYPTION_KEY`

To configure GCS Customer Supplied Encryption Key (CSEK) for client-side encryption and decryption. By default, Google-managed keys are used. CSEK must be a 32-byte AES-256 key, encoded in standard Base64.

* `GCS_MAX_CHUNK_SIZE`
(e.g. `16777216`)

Overrides the default `maximum chunk size` of 52428800 bytes (50 MiB). The size of the chunk must be specified in bytes. This parameter could be useful for different types of uploading (e.g. `16777216` (16MiB) would be perfect for `wal-push`, `52428800` (50MiB) is suitable for `backup-push`).

* `GCS_MAX_RETRIES`
(e.g. `1`)

Overrides the default upload and download retry limit while interacting with GCS.  Default: 16.

Azure
-----------
To store backups in Azure Storage, WAL-G requires that these variables be set:

* `WALG_AZ_PREFIX`
to specify where to store backups in Azure storage (e.g. `azure://test-container/walg-folder`)

* `AZURE_STORAGE_ACCOUNT`
to specify the storage account of your backups

WAL-G determines Azure Storage credentials using the [azure default credential chain](https://docs.microsoft.com/en-us/azure/developer/go/azure-sdk-authentication). You can set the standard `AZURE_CLIENT_ID`/`AZURE_TENANT_ID`/`AZURE_CLIENT_SECRET` environment variables to authenticate, or exclude them all if you are using a Managed Identity.

Alternatively, you can set `AZURE_STORAGE_ACCESS_KEY` to authenticate using the storage account's [access keys](https://docs.microsoft.com/en-us/azure/storage/common/storage-account-keys-manage), or set `AZURE_STORAGE_SAS_TOKEN` to make use of [SAS tokens](https://docs.microsoft.com/en-us/azure/storage/common/storage-sas-overview).

For deployments where Azure Storage is not under AzurePuplicCloud environment, WAL-G need to use different Azure Storage endpoint. You can use optional setting `AZURE_ENVIRONMENT_NAME` to select the correct Azure Environment, which will set the right Storage endpoint. Available setting values:  `"AzurePublicCloud"`, `"AzureUSGovernmentCloud"`, `"AzureChinaCloud"`, `"AzureGermanCloud"`. If setting is omitted or has a value different to the ones defined here, WAL-G will default to AzurePublicCloud.

WAL-G sets default upload buffer size to 64 Megabytes and uses 3 buffers by default. However, users can choose to override these values by setting optional environment variables.

* `WALG_AZURE_BUFFER_SIZE`
  (e.g. `33554432`)

Overrides the default `upload buffer size` of 8388608 bytes (8 MB). Note that the size of the buffer must be specified in bytes. Therefore, to use 32 MB sized buffers, this variable should be set to 33554432 bytes.

* `WALG_AZURE_MAX_BUFFERS`
  (e.g. `5`)

Overrides the default `maximum number of upload buffers`. By default, at most 4 buffers are used concurrently.

Alicloud OSS
-----------

To connect to Alicloud OSS, WAL-G requires that this variable be set:

* `WALG_OSS_PREFIX`
  (e.g. `oss://bucket/path/to/folder`)

You can set `OSS_ACCESS_KEY_ID` and `OSS_ACCESS_KEY_SECRET` (optionally with `OSS_SESSION_TOKEN`) to access the OSS.

* `OSS_REGION`

Set the region for the OSS bucket.

**Optional variables**

* `OSS_ROLE_ARN`

Set the RAM role ARN for the OSS bucket. This role must have permissions to access the bucket. RAM user should be allowed to assume this role. Set `OSS_ROLE_SESSION_NAME` to specify the session name for the role assumption.

* `OSS_SKIP_VALIDATION`

Whether to skip OSS client validation during initialization. Default is set to `false`, which means it will validate the client by making list request to OSS.

* `OSS_ENDPOINT`

Set the endpoint for the OSS bucket. For instance, if you want to connect to internal OSS endpoint, you may specify `https://oss-ap-southeast-5-internal.aliyuncs.com`.

* `OSS_UPLOAD_PART_SIZE`

Size of the part to upload when uploading large files to OSS. Alicloud OSS default is 6,291,456 bytes (6 MiB).

* `OSS_COPY_PART_SIZE`

Size of the part to copy when copying large files within OSS. Default OSS is 67,108,864 bytes (64 MiB).

Swift
-----------
To store backups in Swift object storage, WAL-G requires that this variable be set:

* `WALG_SWIFT_PREFIX`
to specify where to store backups in Swift object storage (e.g. `swift://test-container/walg-folder`)

WAL-G determines Swift object storage credentials using [openStack default credentials](https://www.swiftstack.com/docs/cookbooks/swift_usage/auth.html). You can use any of V1, V2, V3 of the SwiftStack Auth middleware to provide Swift object storage credentials.

File system
-----------
To store backups on files system, WAL-G requires that these variables be set:

* `WALG_FILE_PREFIX`
(e.g. `/tmp/wal-g-test-data`)

Please, keep in mind that by default storing backups on disk along with database is not safe. Do not use it as a disaster recovery plan.
If this is used with nfs networked storage, the backend should provide standard file system semantics (no async).

PolarDB File System
-----------
Direct access to PolarDB File System through `pfsdaemon` is available only in
Linux binaries built with the `pfs` build tag and CGO enabled. The PFS SDK must
be installed in `/usr/local/polarstore/pfsd` when WAL-G is linked:

```console
CGO_ENABLED=1 go build -tags pfs -o wal-g-pg-pfs ./main/pg
```

A native Go implementation is also available for Linux/amd64. It provides the
same WAL-G storage operations without linking the PFS C SDK:

```console
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -tags pfsnative -o wal-g-pg-pfsnative ./main/pg
```

The `pfs` and `pfsnative` tags are alternative implementations and should not
be enabled together.

The storage prefix starts with the PFS block-device name:

```console
export WALG_PFS_PREFIX=/nvme1n1/wal-g
export WALG_PFS_HOST_ID=1
wal-g-pg-pfs backup-push "$PGDATA"
```

The following optional settings are supported:

* `WALG_PFS_CLUSTER` (default: `polarstore`)
* `WALG_PFS_HOST_ID` (default: `1`)
* `WALG_PFSD_SERVER_ADDR` (default: `/var/run/pfsd/` from the SDK)
* `WALG_PFSD_TIMEOUT` (default: `5s`)

For the native Go socket transport only:

* `WALG_PFSD_CONNECTIONS` (default: `1`, range: `1..254`) requests a pool
  for each PFS repository and direct PolarDB backup or restore. It does not
  increase the number of WAL-G workers or split individual files.
* `WALG_PFSD_HOST_ID_MIN` is the lowest ID a writer can use. If unset, writes
  use only `WALG_PFS_HOST_ID`, even when multiple connections are requested.
  Reserve a disjoint range per concurrent writer on the device. For example,
  with `WALG_PFS_HOST_ID=29`, `WALG_PFSD_HOST_ID_MIN=26` and
  `WALG_PFSD_CONNECTIONS=4`, a repository or restore uses 29, 28, 27 and 26.
  Host ID zero is exclusive and cannot be extended into a range.

When overriding `WALG_PFS_HOST_ID` from a shared configuration, also override
`WALG_PFSD_HOST_ID_MIN` to keep each writer's range valid and disjoint.
Waiting for a free socket respects the caller's deadline. The per-request
`WALG_PFSD_TIMEOUT` starts once a socket is available and includes waiting
for space in the daemon's queue.

The first connection is required. If the range is too small or an additional
mount fails, WAL-G warns and uses the connections already established.
After an abrupt exit, a new writer may have to wait for the previous lease
to expire. A local host-ID lock cannot detect reservations on other nodes.
The C SDK and legacy pidfile transport do not use this pool.

Connection failures are classified as temporary, but the process-global C SDK
cannot be safely re-entered after every failed mount. Retry by starting a fresh
WAL-G process; PostgreSQL does this naturally for failed archive commands.
WAL-G does not blindly retry writes because their result may be ambiguous after
a lost connection.

WAL-G connects to an already running `pfsdaemon`; it does not start or stop the
daemon and does not require a FUSE mount.

PFSD allows one live process for each PBD/host-ID pair. Concurrent WAL-G
processes must use different host IDs. For PostgreSQL restore, use `wal-g
daemon` with `walg-daemon-client` so expected probes for missing WAL/history
files do not repeatedly mount and unmount PFSD.

The underlying [`pkg/pfsclient`](../pkg/pfsclient/README.md) C SDK wrapper and
[`pkg/pfsnative`](../pkg/pfsnative/README.md) native client are independent of
WAL-G storage interfaces and can be reused by other Go projects.

SSH
-----------
To store backups via ssh, WAL-G requires that these variables be set:
* `WALG_SSH_PREFIX` (e.g. `ssh://localhost/walg-folder`)
* `SSH_PORT` ssh connection port
* `SSH_USERNAME` connect with username
* `SSH_PASSWORD` connect with password
* `SSH_PRIVATE_KEY_PATH` or connect with a SSH KEY by specifying its full path

Examples
-----------
***Example: Using Minio.io S3-compatible storage***

```bash
AWS_ACCESS_KEY_ID: "<minio-key>"
AWS_SECRET_ACCESS_KEY: "<minio-secret>"
WALG_S3_PREFIX: "s3://my-minio-bucket/sub-dir"
AWS_ENDPOINT: "http://minio:9000"
AWS_S3_FORCE_PATH_STYLE: "true"
AWS_REGION: us-east-1
WALG_S3_CA_CERT_FILE: "/path/to/custom/ca/file"
```

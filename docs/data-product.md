# Data Products

A **data product** is a dataset registered with Airavata: one file or one directory, at a known path on a known storage host. It is how Airavata refers to data. An [application](application.md) run names its data inputs and outputs by data product id rather than by path, and Airavata uses the product to know where to copy the data from or to.

A product records *where* the data is, not the data itself. Registering one does not contact the host, and an output product's path need not exist yet.

```
SSH credential  ◀──  Data storage  ◀──  Data product  ◀──  Process input / output mapping
 (key pair)          host, port,        path, file or
                     login user         directory
```

Setting up data takes two steps:

1. Register a **data storage**. This is the host and account the data is reached through. You need one per host and account, and you can reuse it for many products.
2. Register a **data product** on that storage for each file or directory.

---

## Data storage

A data storage says where data lives and how to reach it. Two kinds are supported:

- **SCP**: files on an SSH host, copied over SSH. Registered below, or through `/api/v1/data-storages` with `kind: "SCP"`.
- **S3**: objects in an S3 or S3-compatible bucket (AWS, Ceph RGW, Cloudflare R2, Wasabi, Backblaze B2, Open Storage Network and others). See [S3 storage](#s3-storage).

| Field | Required | Meaning |
|---|---|---|
| `dataName` | yes | A name for the storage, e.g. `lab-sequences` or `hpc-scratch`. |
| `hostName` | yes | The host the data sits on. |
| `port` | no | The SSH port (default `22`). |
| `loginUser` | yes | The account to log in as. |
| `sshCredentialId` | yes | An [SSH credential](api.md#ssh-credentials) **you own**, whose public key is authorised for `loginUser` on the host. |

A product names no credential of its own. The host, the account and the key all come from its storage, so many products can be registered on one storage without repeating any of them. One SSH credential can be reused by several storages when its public key is installed for several accounts.

An SCP storage created through `/api/v1/data-storages` can also set `rootPath` in its config. Every product path is then relative to that directory, and a path that leaves it with `..` is refused. That confinement is lexical only. Airavata follows symbolic links, as `scp` does, when it reads a file and when it lists, browses or stages a directory, so a link under `rootPath` reaches whatever it points to that the login user can read. Link loops are skipped and dangling links are not listed. `rootPath` is not a security boundary; the login user's permissions on the host are (see [SECURITY.md](https://github.com/apache/airavata/blob/master/SECURITY.md#data-product-sharing-and-credential-isolation)).

Airavata runs its file operations on an SCP host as shell commands, run through `sh` whatever the account's login shell is (csh and tcsh work too), so the host needs `sh` and the usual tools: `scp`, `stat`, `tail`, `mv` and `sha256sum` or `shasum` for files, and **GNU findutils** (`find -printf`), `sort -z` and `awk` to browse the storage and stage directories. Every Linux distribution has them. On a host whose `find` lacks `-printf` (BSD, macOS, busybox), files can still be uploaded, downloaded and staged, but listing a directory there is unsupported: browsing answers `409`, verify reports `UNSUPPORTED`, and a directory cannot be staged from that host. The same applies to a cluster's head node, which holds runs' work directories.

```bash
STORAGE_ID=$(curl -s -X POST localhost:9095/api/v1/scp-data-storages \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "dataName": "lab-sequences",
    "hostName": "data.lab.example.edu",
    "port": 22,
    "loginUser": "labuser",
    "sshCredentialId": "'"$SSH_CREDENTIAL_ID"'"
  }' | jq -r '.dataId')
```

A storage cannot be deleted while products are still registered on it (`409 Conflict`).

### S3 storage

An S3 storage is a bucket, optionally confined to a key prefix. Register an `AWS_ACCESS_KEY` [credential](api.md#credentials) first, then the storage:

```bash
STORAGE_ID=$(curl -s -X POST localhost:9095/api/v1/data-storages \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{
    "dataName": "lab-bucket",
    "kind": "S3",
    "config": { "bucket": "lab-data", "region": "us-east-2", "prefix": "sequencing" },
    "credentialId": "'"$CREDENTIAL_ID"'"
  }' | jq -r '.dataId')
```

| `config` field | Required | Meaning |
|---|---|---|
| `bucket` | yes | The bucket name. |
| `region` | yes, unless `endpoint` is set | The bucket's region. Defaults to `us-east-1` with a custom endpoint. |
| `prefix` | no | Every product path is a key under this prefix, and nothing outside it is reachable. Share a storage confined to the data you mean to share. |
| `endpoint` | no | An S3-compatible server, e.g. `https://s3.example.org`. Omit for AWS. `http://` is accepted for local servers; data then travels unencrypted. |
| `forcePathStyle` | no | `true` for servers that need path-style addressing (most self-hosted ones). |
| `caBundle` | no | PEM certificates for a server with a private CA, trusted in addition to the system roots. TLS is always verified. |
| `sse` | no | Server-side encryption for writes: `{"mode": "AES256"}` (S3-managed keys), `{"mode": "aws:kms", "kmsKeyId": "…"}` (a KMS key), or `{"mode": "aws:kms:dsse", "kmsKeyId": "…"}` (dual-layer encryption with a KMS key). `kmsKeyId` is optional with either KMS mode; without it S3 uses the bucket's default KMS key, or the AWS managed `aws/s3` key. |
| `requesterPays` | no | `true` to read and write a requester-pays bucket, billed to the credential's account. |

Instead of `credentialId`, `"anonymous": true` reads a public bucket with no credential. The config never holds a secret, and the server never uses its own cloud identity (environment variables, shared config files, instance or pod roles) for a user's storage.

On an S3 storage a product's `path` is a key relative to the prefix, with no leading `/`; a directory product's path ends in `/`. Paths may not contain `..` or `.` segments, empty segments, control characters or `../`.

**Minimum permissions.** Give the storage's credential only what Airavata uses, on that bucket and prefix:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::lab-data",
      "Condition": { "StringLike": { "s3:prefix": "sequencing/*" } } },
    { "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::lab-data/sequencing/*" }
  ]
}
```

With `sse` mode `aws:kms` or `aws:kms:dsse` and a customer managed key, the credential also needs that key: `kms:GenerateDataKey` to write (single and multipart uploads) and `kms:Decrypt` to read and to upload in parts. Objects already encrypted with such a key need `kms:Decrypt` even on a read-only storage. The key's own policy must not deny them.

```json
{ "Effect": "Allow", "Action": ["kms:GenerateDataKey", "kms:Decrypt"],
  "Resource": "arn:aws:kms:us-east-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab" }
```

Signed download and upload URLs ([api.md](api.md#signed-urls-and-direct-uploads)) act with these same permissions, so they need nothing more; a client that uploads directly in parts also needs the bucket's CORS rules to allow `PUT` and expose `ETag` if it runs in a browser. An anonymous storage hands out its plain object URLs for downloads and relays uploads. Use `POST /api/v1/data-storages/{id}/verify` after registering to check the credential, and `GET …/objects` to pick a product's path.

Drop `s3:PutObject`, `s3:DeleteObject` and `s3:AbortMultipartUpload` for a read-only storage. Only the storage's owner can change its bucket, endpoint, prefix or credential; a `WRITE` grantee can rename it only.

**Incomplete uploads.** Large objects go up in parts. Airavata aborts an upload whose transfer fails, but one interrupted by a stopped server, or an [upload plan](api.md#signed-urls-and-direct-uploads) a client never completes or aborts, stays in the bucket, and its parts are stored and billed until something aborts it. Give the bucket a lifecycle rule that does (the bucket's owner sets it; the storage's credential needs no extra permission):

```bash
aws s3api put-bucket-lifecycle-configuration --bucket lab-data --lifecycle-configuration '{
  "Rules": [{ "ID": "abort-incomplete-uploads", "Status": "Enabled", "Filter": {},
              "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 7 } }]
}'
```

Most S3-compatible servers accept the same rule; one that has no lifecycle rules needs its incomplete uploads listed and aborted by other means.

---

## Data product

| Field | Required | Meaning |
|---|---|---|
| `dataName` | yes | A name for the dataset. |
| `dataDescription` | no | Free text. |
| `isFile` | yes | `true` for a single file, `false` for a directory. |
| `path` | yes | Where the file or directory is on the storage. On an SCP storage, an absolute path on the host, or, when the storage has a `rootPath`, a path relative to it. On an S3 storage, a key relative to the storage's `prefix`, ending in `/` for a directory. |
| `dataStorageId` | yes | The storage it lives on. You must be able to read that storage. |
| `dataStorageType` | no | Taken from the storage's kind; if given, it must match. |

The server sets the remaining fields: `dataId`, `ownerId` (taken from your token), `provisionStatus` and `createdAt`.

```bash
DATA_ID=$(curl -s -X POST localhost:9095/api/v1/data-products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "dataName": "T1050-sequence",
    "dataDescription": "Target protein sequence in FASTA format",
    "isFile": true,
    "path": "/data/sequences/T1050.fasta",
    "dataStorageId": "'"$STORAGE_ID"'"
  }' | jq -r '.dataId')
```

### Files and directories

`isFile` decides which application inputs and outputs a product can be used for:

| Product | Can be used as |
|---|---|
| file (`isFile: true`) | a `FILE` input, an element of a `FILE_LIST` input, or a `FILE` output |
| directory (`isFile: false`) | a `DIRECTORY` input, a `DIRECTORY` output, or a `FILE_LIST` output (the files are collected into it) |

### Provision status

`provisionStatus` tracks whether the data the product describes is actually at its path:

| Status | Meaning |
|---|---|
| `REGISTERD` | Registered. The data may or may not be there yet. This is the initial state. |
| `PROVISIONING` | The data is being written. |
| `PROVISIONED` | The data is at its path: after a successful upload, or after a run staged an output to it or found an output tracked in place. |
| `DEPROVISIONING` / `DEPROVISIONED` | The data is being removed or has been removed. |
| `FAILED` | Provisioning failed. |

The server moves this status. A request cannot set it.

---

## Moving content

A data product's content gets to its path in one of three ways:

- **It is already there.** Register the product against the existing path.
- **Upload it through Airavata.** `PUT /api/v1/data-products/{dataId}/content` sends the bytes to the product's path on its storage. You can send a raw body or a multipart part named `file`. Missing parent directories are created. The bytes are streamed, not staged on the server; a multipart upload (whose size is not known up front) is buffered up to `AIRAVATA_RELAY_SPOOL_MAX_BYTES`, 5 GiB by default. Uploads through this route are capped by `AIRAVATA_UPLOAD_MAX_BYTES`, also 5 GiB by default. A successful upload marks the product `PROVISIONED` and records its `sizeBytes`, and its `checksum` when the storage proved one (a transfer verified by size only records none). `GET .../content` downloads it. Both work for file products only.
- **A run writes it.** When a product is mapped as an application output, Airavata copies the job's result to the product's path after the job finishes.

Transfers use the storage's credential on the user's behalf. A user who has been shared a product can download it without having access to the storage or seeing the key.

---

## Ownership and sharing

A product belongs to whoever registered it. Others reach it through a share, granted to a user or a [group](api.md#groups):

| Standing | May do |
|---|---|
| `READ` | read the product and download its content |
| `WRITE` | the above, edit the product and upload content |
| Owner (or admin) | the above, delete it and manage its shares |

Storages are shared the same way. `READ` on a storage lets another user register products on it. See [sharing.md](sharing.md) for the request format.

Listings never expose products you cannot reach. `/api/v1/data-products/me` lists what you own, and `/shared-with-me` lists what has been shared with you.

---

## Using data products in an application run

A run's `inputMappings` and `outputMappings` carry product ids for data-typed declarations:

```json
"inputMappings": [
  { "templateInputId": "<FILE input>",      "value": "<file dataId>" },
  { "templateInputId": "<FILE_LIST input>", "value": "{\"values\":[\"<file dataId>\",\"<file dataId>\"]}" },
  { "templateInputId": "<DIRECTORY input>", "value": "<directory dataId>" }
],
"outputMappings": [
  { "templateOutputId": "<FILE output>",      "value": "<file dataId>" },
  { "templateOutputId": "<DIRECTORY output>", "value": "<directory dataId>" }
]
```

At launch, Airavata copies each input product from its storage into the run's work directory on the cluster — a directory product as a whole tree, and each file of a `FILE_LIST` as `<name>/<index>-<basename>`. After the job finishes, it copies each output from the work directory to its product's storage and path, and records the output's size on the product, and its checksum when the storage proved one (for a directory, a checksum over its file list, when every file was proven by checksum). Transfers stream through the server, are verified, and a retried transfer skips files it already delivered. A directory that does not exist on an SCP storage or the cluster fails its staging task; an existing empty directory stages as empty. (An S3 prefix that holds nothing cannot be told from a missing one, so it stages as empty.) The input and output products can be on different storages. For example, inputs can come from a lab data server and results can go to the cluster's scratch filesystem. See [application.md](application.md) for how the run section sees these paths.

To arrange products from different storages into one browsable folder tree, see [virtual-data.md](virtual-data.md).

Full request and response bodies are in [api.md](api.md#data-products) and [api.md](api.md#scp-data-storages).

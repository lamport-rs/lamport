# Tiered storage

Tiered storage moves the bodies of old events from PostgreSQL to object storage, such as Amazon S3 or Azure Blob
Storage. Recent bodies stay in PostgreSQL. Lamport copies whole segments to object storage as they age and verifies the
copies. If eviction is enabled, Lamport later removes the bodies from PostgreSQL. Clients read archived events through
the same API as recent events.

By default, Lamport stores all events in PostgreSQL only.

<img src="../_assets/tiered-storage.svg">

## Concepts

### Archive segment

An archive segment is a contiguous range of positions within one context and one history. On this page, "segment"
always means an archive segment, which is unrelated to the [segments of a subscription](./subscriptions.md#segment).

A background worker groups committed events into segments in position order. It closes a segment near the target size
(`segment_size`), or when the segment has been open for the maximum age (`segment_max_age`, one day by default). The
age is measured with the database clock from the time at which the worker opened the segment. Event timestamps don't
affect it, so an import of old events doesn't create small segments. A segment ends between two appends, never inside
one. An append larger than the target size gets its own segment.

> #### TODO
> The event rows don't contain the append boundaries. Where the boundaries are stored is not decided.

`sealed_at` is the database time at which the segment closed, after its events were committed.

### History identifier

The history identifier is a random, durable value assigned to a context at its creation. A context that is deleted and
created again with the same name gets a new history identifier. The new context therefore never exposes the older
history.

The [context identifier](./contexts.md#name-and-identifier) alone isn't sufficient. After the database is restored to
an earlier time, a new context can get an identifier that was already assigned after that time. Objects of the earlier
context can still exist under this identifier.

The history identifier is not the [revision](./contexts.md#revision). Published segments stay valid when
the revision changes.

### Manifest

The manifest is the PostgreSQL record of the published segments. For each segment, it contains the range, the object
key and version, the block locations, the checksums and the publication time. Published ranges of a context never
overlap.

### Local retention and grace period

Local retention is the minimum time that event bodies stay in PostgreSQL after their segment closes. The grace period
is the minimum time between the publication of a segment and its eviction.

### Restore window

The restore window (`restore_window`) is the period for which the operator keeps database backups that can be restored.
Lamport can't read the backup schedule of the database, so the operator sets the value. Lamport keeps each unreferenced
object for at least this period:

| Object | Start of the period |
| --- | --- |
| Object of a deleted context | Deletion of the context |
| Orphan | Upload. An object whose claim is still active isn't an orphan |

The setting has no default. Without a value, Lamport deletes no objects. The setting applies to all contexts, because a
backup contains the whole database.

> [!WARNING]
> If the restore window is shorter than the actual retention of the backups, a restored older backup can reference
> objects that were deleted. The events in these objects are lost.

## Data placement

| PostgreSQL | Object storage |
| --- | --- |
| Context and history identifiers, positions, head | Immutable objects with consecutive ranges of committed event bodies |
| Event identifiers, names, timestamps, tags, indexes | Original serialized bytes, embedded metadata included |
| Recent bodies, snapshots, append receipts | Versioned directory of positions, byte offsets, lengths and checksums |
| Manifest and archive progress of each context | Exact object version referenced by the manifest |

Every retained event has at least one durable, readable body at all times. Archival, eviction and recovery don't change
which event a published position identifies. The positions of [lost commits](../admin/postgresql.md#durability) are
reused.

Appends keep their ordering and acknowledgement rules. The leader checks [conditions](./event-store.md#condition) and
reports conflicts from the metadata in PostgreSQL. No append or condition check waits for object storage.

## Object storage providers

The storage format and the segment lifecycle are the same for every provider. A provider must support:

- Reads of a byte range from a specific object version
- Object versions with an identifier that never changes
- Immediate reads of every archived object, without a restore step

| Provider | Container | Object version | Byte range read |
| --- | --- | --- | --- |
| Amazon S3 | Bucket | [Version ID](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html) | [`GetObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), one contiguous range per request |
| Azure Blob Storage | Container | [Version ID](https://learn.microsoft.com/en-us/azure/storage/blobs/versioning-overview) | [Get Blob](https://learn.microsoft.com/en-us/rest/api/storageservices/get-blob) with a `Range` header |
| Google Cloud Storage | Bucket | [Generation number](https://cloud.google.com/storage/docs/object-versioning) | [`objects.get`](https://cloud.google.com/storage/docs/json_api/v1/objects/get) with a `Range` header |

This page uses "bucket" for the container of every provider.

> #### TODO
> Moving published segments to another provider or bucket is not decided.

## Segment lifecycle

```mermaid
stateDiagram-v2

[*] --> Open: first committed event
Open --> Closed: target size<br>or maximum age reached
Closed --> Claimed: local retention over,<br>worker takes the lease
Claimed --> Closed: lease expired,<br>or verification failed
Claimed --> Published: copy verified,<br>manifest entry committed
Published --> Evicted: grace period over,<br>eviction enabled
```

| State | Bodies in PostgreSQL | Bodies in object storage |
| --- | --- | --- |
| Open, Closed, Claimed | Yes | No published copy |
| Published | Yes | Yes |
| Evicted | No | Yes |

Client timestamps, backdated imports and the frequency of reads don't affect the local retention. Events in a segment
that fills slowly stay in PostgreSQL for longer than the local retention, by up to the maximum age of a segment.

A read never changes the state of a segment. Tiered storage never expires history. Only the [deletion of the
context](#deletion-of-a-context) removes it.

### Timeline

The following chart shows a segment that closes on day 0, with a local retention of 30 days and a grace period of 7
days. The segment is copied, verified and published on day 30, and evicted on day 37.

```mermaid
gantt
    dateFormat x
    axisFormat Day %Q
    tickInterval 10millisecond
    todayMarker off

    section PostgreSQL
    Bodies, local retention :active, 0, 30
    Bodies, grace period    :30, 37
    Positions, tags :done, 0, 60
    Archive locations :done, 30, 60
    section Objects
    Bodies                  :active, 30, 60
```

If the segment is published on day 34, the earliest eviction is on day 41.

## Archival and eviction

The nodes with the [role](./node-roles.md) `archiver` share the work. A worker claims a segment in PostgreSQL
with a lease of limited duration. If the lease expires, another worker can claim the segment.

```mermaid
sequenceDiagram

participant worker as Archive worker
participant db as PostgreSQL
participant store as Object storage

worker->>db: claim a closed segment
db-->>worker: lease, generation
loop pages of limited size
    worker->>db: read original records
    db-->>worker: records
end
worker->>store: upload under a new key
store-->>worker: object version
worker->>store: read the object version back
store-->>worker: bytes
worker->>worker: compare with the source
worker->>db: check the claim, add to the manifest
db-->>worker: published
note over worker,db: grace period
worker->>db: check again, remove bodies
```

1. **Select**: the worker selects a closed segment that is older than the current local retention of its context.
2. **Copy**: the worker reads the original records in pages of limited size and uploads them. Each upload uses a new
   object key, so a retry never overwrites an object. The worker releases its PostgreSQL connection before each call
   to object storage.
3. **Verify**: the worker reads the uploaded object version back, and compares the event identities, their order, the
   lengths and the checksums with the source. Upload checksums of the provider, such as those of [Amazon
   S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html), are an additional
   check.
4. **Publish**: one short transaction checks the context, the history, the source identities and the generation of the
   claim again, and adds the segment to the manifest. Work from an expired claim is rejected.
5. **Evict**: eviction is off by default (`eviction_enabled`). If it is enabled for the context, the worker checks the
   current local retention, the grace period, the verified object coverage and the recovery protection again. It then
   removes the bodies in transactions of limited size. Positions and index entries are not changed.

Object keys are scoped by deployment, context identifier and history identifier.

An uploaded object that has neither a manifest entry nor an active claim is an orphan. It never permits eviction. An
object is deleted only after Lamport has established that no live history and no restore point within the [restore
window](#restore-window) references it.

### Object format

An object is divided into blocks that can be verified independently, so a read doesn't need the whole segment.

```mermaid
flowchart LR
    subgraph db["PostgreSQL"]
        M["Manifest entry<br>range, object key, version"]
    end
    subgraph object["Object"]
        D["Directory<br>positions, offsets, lengths, checksums"]
        B1["Block 1"]
        B2["Block 2"]
        Bn["Block n"]
    end
    M -->|object version| D
    M -->|block locations| B1 & B2 & Bn
```

The initial segment target is 4 MiB before compression, and blocks are up to 64 KiB. Both values are provisional. A
block is stored uncompressed if compression doesn't make it smaller.

## Reading archived events

```mermaid
flowchart TD
    A["Select matching positions in PostgreSQL"] --> B{"Body in PostgreSQL?"}
    B -->|Yes| C["Read body from PostgreSQL"]
    B -->|No| D["Read byte range of the mapped object version"]
    D --> E{"Checksum valid?"}
    E -->|Yes| F["Return events in requested order"]
    C --> F
    E -->|No| G["Stop at the unresolved position and return an error"]
```

The node selects the metadata and the body locations in one consistent database view, and releases the database
session before it reads from object storage. If a body is evicted in the meantime, the node looks up its location
again.

The node combines adjacent ranges and limits the number of concurrent requests.

A projection can start at position 0, read the archived history, continue with recent events and follow new appends in
one stream. Filters, page limits, reverse reads and subscription positions work as for events in PostgreSQL. Neither
the next position of a read nor a subscription position advances past a matching event whose body can't be read.

### Resource limits

The load of replays and the load of archival are limited for each context. Archival has separate [database
connections](./persistence.md#connections-to-postgresql). Background work slows down when the latency of live calls or
the replica lag rises.

> #### TODO
> The limits for each context, for latency and for replica lag are not decided.

## Deletion of a context

The [deletion of a context](./contexts.md#deletion) also deletes its archived objects, in the background:

```mermaid
flowchart TD
    A["Context deleted, name released"] --> B["Delete rows, keep manifest and context row"]
    B --> C{"Restore window over?"}
    C -->|No| W["Wait"]
    W --> C
    C -->|Yes| D["Delete object version"]
    D --> E["Delete manifest entry"]
    E --> F["After the last entry, delete context row"]
```

- Clients can't read the archived events after the name is released.
- The manifest is kept until the objects are deleted, because it is the only record of their keys and versions.
- Lamport deletes each object by its version identifier. In a versioned bucket, a delete request without a version
  keeps the data as an older version.
- A context that waits for the end of its restore window doesn't delay the deletion of other contexts.
- If a worker uploads a segment while its context is deleted, the publication is rejected. The object is an orphan and
  is deleted as such.

## Configuration

The following example archives to Amazon S3. It copies and verifies segments, but doesn't evict them:

```yaml
storage:
  archive:
    enabled: true
    eviction_enabled: false
    local_retention: 30d
    eviction_grace_period: 7d
    restore_window: 35d
    segment_size: 4MiB
    segment_max_age: 1d
    provider: s3
    s3:
      bucket: example-lamport-history
      region: eu-west-1
      storage_class: STANDARD  # or INTELLIGENT_TIERING

contexts:
  payments:
    local_retention: 90d
```

`provider` selects the object storage. Each provider has a section of its own for its location and storage class. For
Azure Blob Storage, the last five lines of `archive` are replaced with:

```yaml
    provider: azure_blob
    azure_blob:
      account: examplelamport
      container: lamport-history
      access_tier: Hot
```

Segments of the context `payments` become eligible for archival after 90 days, and segments of all other contexts after
30 days.

- `local_retention` and `eviction_enabled` can be set for each context. The value of a context replaces the value in
  `archive`.
- A longer local retention applies to the bodies that are still in PostgreSQL. Evicted bodies stay in object storage.
- With `enabled: false`, no new segments are archived. Archived events remain readable.

### Storage class

Automatic tiering can reduce the cost of a history that is read unpredictably.

| Provider | Standard class | Automatic tiering | Not supported |
| --- | --- | --- | --- |
| Amazon S3 | S3 Standard | [Intelligent-Tiering](https://docs.aws.amazon.com/AmazonS3/latest/userguide/intelligent-tiering-overview.html) | Archive Access and Deep Archive Access tiers |
| Azure Blob Storage | Hot | [Smart tier](https://learn.microsoft.com/en-us/azure/storage/blobs/access-tiers-overview) (hot, cool and cold) | Archive tier |
| Google Cloud Storage | Standard | [Autoclass](https://cloud.google.com/storage/docs/autoclass) | None: all classes can be read immediately |

A provider measures the time since the last access per object, independently of the age of the segment. On Amazon S3,
a read of a byte range can return the entire object to Frequent Access. With Autoclass, a read returns the object to
Standard storage. A full replay can therefore change the cost of many segments.

Automatic tiering excludes small objects. Objects smaller than 128 KB stay in Frequent Access on Amazon S3, and have
no monitoring fee. Objects smaller than 128 KiB stay in Standard storage with Autoclass, and in the hot tier with
[smart tier](https://learn.microsoft.com/en-us/azure/storage/blobs/access-tiers-smart). Smart tier requires a storage
account with zone redundancy.

### Bucket and access

The operator configures the bucket and its access as follows:

- **Bucket**: private and versioned, with public access blocked
- **Encryption**: TLS in transit, and encryption at rest
- **Credentials**: short-lived, separate for reading, uploading and cleanup, each with only the permissions it needs.
  See [Node roles](./node-roles.md#access-to-object-storage) for the credentials of each node
- **Lifecycle rules**: no expiration of referenced objects or versions
- **Monitoring**: access logs, stored encrypted, and metrics of the provider

On Amazon S3, a bucket policy that grants access to an AWS service, such as log delivery, must restrict the access with
`aws:SourceAccount` or `aws:SourceArn`. Monitoring consists of access logs, CloudTrail data events and CloudWatch
metrics. See [S3 security
practices](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html) and [S3
monitoring](https://docs.aws.amazon.com/AmazonS3/latest/userguide/monitoring-overview.html).

## Failure handling

| Failure | Behavior |
| --- | --- |
| Object storage unavailable | Appends and reads from PostgreSQL continue. Eviction paused. Retryable error for reads of archived events |
| Worker crashed or lease lost | Segment claimed again after the lease expires. Publication by the old owner rejected |
| Object missing or corrupt | Verified body in PostgreSQL used, if there is one. Otherwise, read stopped at that position and alert raised. Object recovery required |
| PostgreSQL failover | Segments with a lost manifest entry archived again, incomplete work retried. Published segments unaffected by a change of [context leader](./leadership.md) |
| Database restored to an earlier time | Object versions of that time used. Eviction and object deletion disabled by the operator until the coverage is verified. See [Restored databases](#restored-databases) |

### Backups

> [!WARNING]
> After eviction, object storage holds the only live copy of the evicted bodies. A PostgreSQL
> backup taken after the eviction doesn't contain them.

A deployment with eviction needs:

- PostgreSQL base backups and write-ahead logs for [point-in-time
  recovery](https://www.postgresql.org/docs/18/continuous-archiving.html)
- Independent protection of the object versions and encryption keys that each supported restore point requires
- A [restore window](#restore-window) at least as long as the backup retention
- Restore tests that cover both stores together

### Restored databases

Lamport can detect that its database lost commits, but not whether the database was restored or copied. To the
restored database, objects that were uploaded after the backup are orphans.

> [!WARNING]
> A copy of the database, such as a test environment, must have no credentials that can delete objects in the bucket of
> the original deployment. Otherwise, the copy deletes objects that the original deployment still needs, and the evicted
> events in them are lost.

To restore the database of a deployment:

1. Disable eviction for all contexts, and remove `restore_window` from the configuration, so that no object is deleted.
2. Restore the database and start the nodes.
3. Verify that every object in the manifest exists.
4. Enable eviction and set `restore_window` again.

## Enabling eviction

Eviction is enabled in stages:

| Stage | Required evidence |
| --- | --- |
| 1. Copy and verify | All bodies still in PostgreSQL. Conflict replies answered from metadata only. Byte-for-byte equality, complete coverage, safe retries after a worker failure |
| 2. Test archive reads | Replay results and subscription positions equal to a PostgreSQL-only baseline. Filters, page boundaries, corruption, outages and context recreation tested |
| 3. Evict one context, with a long local retention to limit the range | Both stores restored successfully. p99 latency of live calls and of quiet contexts, archive lag, replay speed, WAL volume and cost measured |
| 4. Expand by context | Agreed targets for latency, recovery and cost met under sustained traffic. Rollback demonstrated before each expansion |

To roll back, disable eviction first, and pause archival if necessary. Archived events are still read from object
storage. To return to PostgreSQL only:

1. Restore every evicted body to PostgreSQL.
2. Verify that the coverage is complete.
3. Remove the `archive` section from the configuration. The objects stay in the bucket.

> #### TODO
> How evicted bodies are restored to PostgreSQL is not decided.

## Design decisions

### Object storage of any provider

- **Benefit**: a deployment can use the object storage of the cloud it runs in.
- **Cost**: Lamport relies only on functions that every supported provider has. Each provider needs its own settings,
  credentials and tests.
- **Alternative**: Amazon S3 only. Rejected, because it ties tiered storage to one provider.

### Metadata stays in PostgreSQL

- **Reason**: appends, conditions and conflict replies never depend on the availability of object
  storage.
- **Cost**: PostgreSQL still grows with the number of events, because it stores the metadata and indexes of all events.

### Eviction by age

- **Benefit**: the time that a body stays in PostgreSQL follows from the configuration, not from the read pattern.
- **Cost**: a read of an archived event needs object storage, unless the node has the body
  [cached](./reading-events.md#memory). A read never moves a body back to PostgreSQL.
- **Alternative**: access counters per event with automatic promotion to PostgreSQL, eviction under storage pressure,
  or a cache on local NVMe disks. Not included unless production measurements show an unmet requirement.

### Small segments closed after one day

- **Reason**: segments are never merged. With a maximum age of one hour, a context with one event per hour would need
  about one object and one manifest entry per event.
- **Cost**: the events of a quiet context are archived up to a day later. Such a context still creates one small object
  per day with events.

### Eviction enabled per context

- **Reason**: eviction can be tested on one context before the others depend on object storage.
- **Cost**: one more setting for each context. Whether the old events of a context depend on object storage is visible
  only in its settings.

### Objects deleted with their context

- **Reason**: otherwise, the events of a deleted context would remain readable in the bucket.
- **Cost**: deleted events remain in the bucket for the length of the restore window, and indefinitely if
  `restore_window` isn't set.

### Restore window set by the operator

- **Reason**: Lamport has no access to the backup schedule, and deleting an object too early loses events.
- **Cost**: Lamport can't detect a value that is too short.

### Restore window as the only waiting period

- **Reason**: no node has a list of the reads that run on other nodes. A read is far shorter than a restore
  window of several days.
- **Cost**: with a very short restore window, a running read of a deleted context can fail.

### Verification by reading back

- **Reason**: eviction removes the PostgreSQL copy, so the stored object must be proven equal to the source first.
- **Cost**: each uploaded segment is also downloaded once.

### Archival as a node role

- **Benefit**: no additional service to deploy.
- **Cost**: on a node with several roles, archival shares the CPU, memory and network of the node.
- **Alternative**: a separate archive service. Not needed, because a node with only the role `archiver` does the same
  work.

### Bodies removed from existing rows

- **Cost**: the freed space is reused by PostgreSQL, but [ordinary
  vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html) generally doesn't return it to the operating
  system.

## Related reading

- [Event store](./event-store.md): positions, conditions and appends
- [Reading events](./reading-events.md): pages and streams
- [Contexts](./contexts.md): identifiers and revision
- [PostgreSQL](../admin/postgresql.md): durability and data loss on failover

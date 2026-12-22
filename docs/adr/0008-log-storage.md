# ADR 0008: Log storage

Status: accepted

## Context

Every job's output reaches Thresh as gzip-compressed chunks, `POST /jobs/{id}/chunks?sequence=n&offset=o&size=s` (`docs/specs/008-job-logs.md`). Three upload workers send them concurrently, so they arrive out of order. A chunk that fails with a 5xx is resent unchanged up to 12 times, so the same sequence can arrive more than once. A 4xx abandons it, leaving a gap the agent counts in `chunks_failed_count` at `job.finish`. All uploads, retries included, end before the agent calls `job.finish`. The server sets the chunking through two fields of the job payload, both of which must be positive (`docs/specs/003-agent-lifecycle.md` "Zero or invalid intervals", `docs/specs/008-job-logs.md`): `chunks_max_size_bytes` caps a chunk's uncompressed `size`, and `chunks_interval_seconds` sets how often the agent cuts one.

Log upload is the busiest write path Thresh has. The store has to do the following:

- **Deduplicate.** Keep a sequence once, and order by `offset` (R10).
- **Read by byte offset.** `LogService.GetLog` reads a bounded byte range from an offset (R32, `docs/adr/0006-ingress-and-native-api.md`).
- **Tail a live job.** `LogService.WatchLog` follows a running job's log with a resumable cursor (R33).
- **Cost nothing idle but storage** (R17, ADR 0001).

Candidates:

1. **DynamoDB chunk items, compacted to S3.** One item per chunk holds its bytes, at most 400 KB. After the job ends, a compactor writes the log to one S3 object, and TTL removes the items.
2. **Firehose to S3.** Chunks go to a Firehose Direct PUT stream, which delivers batches of them to S3.
3. **An S3 object per chunk,** with a small DynamoDB item per chunk recording its offset, size and object.
4. **DynamoDB for small chunks and S3 for large ones.** Candidates 1 and 3 together, split by chunk size, and compacted as in 1. This came out of the cost model.

## Decision

Thresh stores logs as candidate 4.

### Write

- **Small chunks: candidate 1.** Every non-empty chunk gets an item, `LOG#<jobID>` / `CHUNK#<n10 sequence>`, holding its `offset`, `size` and `expires_at`. When the gzip body as received is at most 7 KiB, the item holds it in `data`. The limit is the whole KiB at or below the cost model's crossover of 7.75 KiB, so the split never sends a chunk to DynamoDB that S3 would store for less.
- **Large chunks: candidate 3.** A larger body is written first to the S3 object `logs/<jobID>/chunks/<n10 sequence>.gz`, with `If-None-Match: *`. The item then records the object's key in place of `data`.
- **Store the body as received.** The edge checks that it decompresses to `size` bytes. A gzip body of text is usually several times smaller than the text, and DynamoDB bills by the kilobyte.
- **Set the expiry once, at upload.** A chunk is written with `expires_at` at its upload time, plus the longest a job may run, plus two days. Nothing updates it afterwards: an update is billed on the larger of the item's sizes before and after it (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html>), so expiring items after compaction would cost a second write per chunk. A lifecycle rule expires chunk objects, which costs nothing (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html>). A rule counts whole days from an object's creation, so its days are derived from the same setting as the items' expiry, the longest a job may run plus two days, rounded up, and change with it; an object must never expire before the item that points to it. S3 filters a rule by key prefix or tag, and a chunk's key holds the job ID before `chunks/`, so each chunk object is written with the tag `thresh-object=log-chunk`, which the rule matches. The two days are the compactor's window: a log not compacted by then is lost, so a failing compaction raises an alarm.
- **A repeated upload loses, and the edge still answers 2xx.** The item is put with `attribute_not_exists(sk)`, and holds the SHA-256 of the uncompressed bytes. A repeat whose offset, size and sum match the stored chunk's is answered 2xx; other bytes under a stored sequence are answered `409`, which the agent doesn't retry. A repeat of a large chunk gets `412 Precondition Failed` from S3, and then finds the item, or writes it if the first attempt stopped between the two writes. Either way the first upload's bytes are kept. The agent resends a chunk unchanged, so the first upload and a repeat hold the same bytes.
- **Empty chunks are acknowledged and not stored.** `core.JobController.WriteLog` can send `size` 0 (`docs/specs/008-job-logs.md`), and such a chunk adds no bytes.
- **The reactor never sees chunk items.** Chunk items are on the table's stream like every write (ADR 0003). The reactor's event-source mapping has a filter that passes only records whose new image's `sk` is the sort key of an entity the reactor decodes (`BUILD`, `JOB`, `ENV`, `AGENT`, `PIPELINE`, `QUEUE`, `UPLOAD`, `CONFIG`), an exact match on an image's attribute that Lambda's DynamoDB filtering documents (<https://docs.aws.amazon.com/lambda/latest/dg/with-ddb-filtering.html>); a removal's record, a TTL deletion's included, has no new image, so it never passes, and no handler in `internal/reactor/handlers` acts on one; and Lambda drops a record no filter matches (<https://docs.aws.amazon.com/lambda/latest/dg/invocation-eventfiltering.html>). A chunk's `CHUNK#…` sort key never matches. DynamoDB doesn't charge for stream reads made by a Lambda trigger (<https://aws.amazon.com/dynamodb/pricing/>). AWS doesn't say outright that a filtered record costs no invocation, only that filtering "helps reduce function invocations" (<https://aws.amazon.com/about-aws/whats-new/2021/11/aws-lambda-event-filtering-amazon-sqs-dynamodb-kinesis-sources/>), so the deployment epic confirms it from the bill.

### Compaction

- **When.** The reactor sees the job item's record of the transition that ends the job, and sends the compaction to an SQS queue, `thresh-log-compaction`, with a `DelaySeconds` equal to the edge function's timeout. A compaction that fails five times goes to a dead-letter queue, whose depth alarms. That is a plain delay on a message, not a deadline, so ADR 0003's rule that deadlines are timers doesn't apply. The edge function's timeout is set to at most the HTTP API's 30-second integration timeout (ADR 0006), so the delay is at most 30 s.
- **Why the delay.** The edge checks that the job is still running, then writes the chunk. A chunk it accepted just before the job ended can still be in flight when the job ends, and its write lands within the edge function's timeout. Once the delay has passed, every accepted chunk is stored. The agent sends nothing after `job.finish`. The edge takes chunks while the job is `running`, `canceling` or `timing_out`, and refuses one for a job in any other state with `422`, as the agent's own test server does (Q-008-05).
- **What it writes.** The compactor reads the items in sequence order, eventually consistent, and fetches the large chunks' objects. It writes the bodies one after another, in sequence order, as `logs/<jobID>.log.gz`. The agent assigns offsets in sequence order, so this is also offset order. Should two chunks claim overlapping bytes, the earlier sequence keeps them and the later one's overlap is dropped, as a repeat of a sequence loses to the first. A series of gzip members is itself a valid gzip file (RFC 1952 section 2.2), so the object reads as the whole log. Beside it, it writes `logs/<jobID>.index`: for each chunk, the uncompressed offset and size, and where its member starts and ends in the object. That table is enough to fetch any byte range with one ranged GET.
- **What it records.** It writes the log item, `LOG#<jobID>` / `LOG`, with `state = compacted`, both keys, the log's length and its gaps. A log with no such item is live. A log with no chunks, such as a job that never ran, is not compacted and gets no log item; it reads as empty. A gap is a byte range that no chunk covers. It removes nothing: the chunks expire on their own.
- **One compaction at a time.** The reactor can enqueue a job's compaction twice, as it handles a record at least once, and both messages arrive after the same delay. Before writing, a compaction claims the log: it writes the log item with `state = compacting`, its own claim token and when the claim lapses, unless the log is compacted or another claim hasn't lapsed. It records the log as compacted only while its claim holds. A claim lasts a minute past the compactor's timeout, so it never lapses under a running compaction, and the object, its offset table and the log item always come from the same compaction. A log claimed but not compacted reads as live.
- **Bounded memory.** The compactor never holds the log. It reads the chunk items a page at a time and writes the object with a multipart upload of 8 MiB parts, so what it holds grows with the number of chunks, not their bytes. The agent's chunks come in sequence order with rising offsets, and those are read once, as the cost model assumes. A chunk that starts before an earlier one ends abandons that upload, and the compaction reads the items twice: once to lay out which bytes each keeps, and again for the bodies.
- **Abandoned uploads.** A compactor killed by its timeout leaves its multipart upload's parts, which S3 bills until they are aborted. The bucket's second lifecycle rule aborts an upload two days after it started (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html>).

### Read and tail

- **`GetLog` on a compacted log.** It reads the offset table, which is cached by job, and fetches the members covering `[offset, offset + max_bytes)` with one ranged GET.
- **`GetLog` on a live log.** It walks the chunk items from a starting sequence, reading 4 at first and twice as many each time after, up to 100, and stops at the first chunk that starts past the range. A `cursor` names that sequence and the offset the read stopped at. An offset alone is found by binary search over sequences: the agent's log streamer assigns sequences and offsets in the same order, so both grow together. Each probe is a strongly consistent `Query` for `sk >= CHUNK#<mid>` with `Limit 1`, which lands on the next chunk that exists. A sequence can be missing, because its upload failed, it was empty, or it is still in flight, so a `GetItem` miss would say nothing. A cursor whose chunk is gone, or starts past the cursor's offset, is searched for as a bare offset would be.
- **A log out of offset order.** The search is right only when offsets rise with sequences, which nothing but the agent's behaviour promises. So each upload, once its item is stored, reads the chunks either side of it in sequence order, strongly consistent, and puts a marker item, `LOG#<jobID>` / `UNORDERED`, when its bytes don't lie between theirs. Of two neighbours stored at once, the one that checks later sees the other, so every pair of neighbours is checked by one of them. A read of a marked log reads every chunk item and lays them out as the compactor does, the earlier sequence keeping bytes two chunks claim. A repeated upload checks again, so a chunk stored by an upload that failed before checking is checked when the agent retries it. The check is best effort: a chunk whose upload stopped between storing it and checking, and that the agent never retried, leaves the log unmarked, as does a read made between those two steps. Such a read can lay out that job's bytes wrongly, and the compacted log, laid out from every chunk, is still right. The marker expires with the chunks.
- **Gaps.** A response reports a gap as a range, from the offsets: a chunk whose `offset` isn't the previous chunk's `offset + size` follows a gap (R10).
- **`WatchLog`.** It polls the job's chunk items once every `chunks_interval_seconds`, strongly consistent, and emits bytes in offset order. It emits only the contiguous run from its cursor, which encodes the next offset, and holds at a hole: the chunk that fills it may still be in flight. A hole still open once the log is compacted, or once the edge function's timeout has passed since the job ended, is a gap: the next message's `offset` starts past it, which is how the tail reports it, and `GetLog` lists it. A tail that emitted past a hole would never emit the late chunk. It ends at the end of the log of a job that has ended.

### Defaults

The organization config carries the two values, which operators can change (ADR 0006).

- **`chunks_interval_seconds = 1`.** A tail is never more than about two intervals behind (`docs/specs/008-job-logs.md` "Interval"). A longer interval cuts fewer chunks from a job that writes all the time. At small chunks, the edge is a large part of the cost per chunk: $783 a month at 200 chunks a second of 2 KiB, against $1,110 for storing them. Two seconds would save at most half of that, and only for jobs that write every second, while doubling the tail's lag. One second is also what the agent falls back to for a value that isn't positive.
- **Sequences up to 2¹⁸.** Unlike the two settings, this limit is fixed in code. The edge refuses a chunk whose sequence is above 262,144 with `413`, where any sequence up to the largest that keys in order was taken before. Sequences are unique and start at 0, so a log holds at most 262,145 chunks, and a binary search over them takes at most 18 probes. The agent cuts a chunk every interval, or sooner at the maximum size, so the limit allows about 18 chunks a second for the four hours a job may run: 18 MiB a second of output at the maximum size.
- **`chunks_max_size_bytes = 1048576` (1 MiB).** The edge receives the body whole, and an HTTP API request is metered in 512 KB steps (<https://aws.amazon.com/api-gateway/pricing/>, Example 2). A gzip body of 1 MiB of text is well under 512 KB, so one such chunk is one request; output that doesn't compress, over 512 KB, is billed as two. Larger chunks mean fewer of them for a job that writes heavily, and past 7 KiB each chunk is an S3 object priced per request, not per byte. A body of at most a little over 1 MiB fits the HTTP API's 10 MB and Lambda's 6 MB payload limits.

## Cost

`go run ./internal/tools/logcost` computes every figure below, and a `unit` spec in that package fails if this section and its output differ. The model's assumptions:

- **A chunk's stored size is its gzip body.** The work order's headline is 100 KiB, and the tables add 2 KiB, 10 KiB and 1 MiB. What a deployment sees depends on how much its jobs write each second and how well it compresses, and is unknown until one measures it. Job output is bursty: a quiet second cuts a chunk of a few hundred bytes, and a test suite dumping output cuts chunks at the 1 MiB limit.
- **600 chunks a job,** ten minutes at one a second. This sets the number of compactions.
- **Items carry 200 bytes besides the body.** Live chunks stay stored for seven days: the expiry they are written with, for a job that may run up to a few days, plus TTL's lag of "within a few days" (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html>).
- **Compacted logs are kept 30 days** in S3 Standard. The idle column prices 100 GB of them.
- **The edge handler** runs on Arm with 256 MB for 100 ms a chunk, covering an S3 PUT, a DynamoDB put and the gzip check. **The compactor** runs with 512 MB for 2 s a job.
- **Firehose bills each record in 5 KB steps,** 5,120 bytes (<https://docs.aws.amazon.com/firehose/latest/dev/limits.html>), and delivers 5 MiB objects. Candidate 2 is priced alone, though it can't serve a live log (see below).
- **Reads aren't modelled,** past the compactor's. A tail is one strongly consistent query per watcher per second, about $0.33 a month for a watcher left open all month. A ranged GET of a compacted log is $0.0004 per 1,000.
- **Costs are list prices in us-east-1, with no free tier.** The workload's request volumes and storage would exhaust any free tier within hours.

<!-- logcost: the output of go run ./internal/tools/logcost -->

#### Monthly cost, chunks of 100 KiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $38,049 | $190,047 |
| 2. Firehose to S3, alone | $2.30 | $2,642 | $13,014 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $4,591 | $22,754 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | $2.30 | $4,591 | $22,754 |
| Edge, paid by every candidate | $0 | $783 | $3,797 |

#### Sensitivity: chunks of 2 KiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $1,110 | $5,551 |
| 2. Firehose to S3, alone | $2.30 | $96.45 | $482 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $3,217 | $16,085 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | $2.30 | $1,110 | $5,551 |
| Edge, paid by every candidate | $0 | $783 | $3,797 |

#### Sensitivity: chunks of 10 KiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $4,126 | $20,628 |
| 2. Firehose to S3, alone | $2.30 | $264 | $1,321 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $3,329 | $16,646 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | $2.30 | $3,329 | $16,646 |
| Edge, paid by every candidate | $0 | $783 | $3,797 |

#### Sensitivity: chunks of 1 MiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $386,213 | $1,928,840 |
| 2. Firehose to S3, alone | $2.30 | $26,670 | $120,264 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $17,028 | $82,631 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | $2.30 | $17,028 | $82,631 |
| Edge, paid by every candidate | $0 | $1,256 | $6,162 |

#### Itemized, 200 chunks per second of 100 KiB

| Candidate | Charge | Per month |
|---|---|---:|
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB writes, chunk items | $33,178 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB reads, compaction (eventually consistent) | $823 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB storage, live chunks | $2,890 |
| 1. DynamoDB chunk items, compacted to S3 | S3 PUT, compacted log and its offset table | $8.76 |
| 1. DynamoDB chunk items, compacted to S3 | Lambda, compactor | $11.86 |
| 1. DynamoDB chunk items, compacted to S3 | S3 storage, compacted logs | $1,137 |
| 2. Firehose to S3, alone | Firehose ingestion | $1,454 |
| 2. Firehose to S3, alone | S3 PUT, Firehose deliveries | $51.33 |
| 2. Firehose to S3, alone | S3 storage, delivered objects | $1,137 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, chunk objects | $2,628 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB writes, index items | $328 |
| 3. S3 object per chunk, with a DynamoDB index | S3 GET, compaction | $210 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB reads, compaction | $1.60 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, live chunk objects | $265 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, compacted log and its offset table | $8.76 |
| 3. S3 object per chunk, with a DynamoDB index | Lambda, compactor | $11.86 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, compacted logs | $1,137 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 PUT, chunk objects | $2,628 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | DynamoDB writes, index items | $328 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 GET, compaction | $210 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | DynamoDB reads, compaction | $1.60 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 storage, live chunk objects | $265 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 PUT, compacted log and its offset table | $8.76 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | Lambda, compactor | $11.86 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 storage, compacted logs | $1,137 |
| Edge | API Gateway HTTP API requests | $503 |
| Edge | Lambda requests | $105 |
| Edge | Lambda duration | $175 |

#### Itemized, 1,000 chunks per second of 100 KiB

| Candidate | Charge | Per month |
|---|---|---:|
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB writes, chunk items | $165,892 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB reads, compaction (eventually consistent) | $4,114 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB storage, live chunks | $14,448 |
| 1. DynamoDB chunk items, compacted to S3 | S3 PUT, compacted log and its offset table | $43.80 |
| 1. DynamoDB chunk items, compacted to S3 | Lambda, compactor | $59.28 |
| 1. DynamoDB chunk items, compacted to S3 | S3 storage, compacted logs | $5,489 |
| 2. Firehose to S3, alone | Firehose ingestion | $7,268 |
| 2. Firehose to S3, alone | S3 PUT, Firehose deliveries | $257 |
| 2. Firehose to S3, alone | S3 storage, delivered objects | $5,489 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, chunk objects | $13,140 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB writes, index items | $1,643 |
| 3. S3 object per chunk, with a DynamoDB index | S3 GET, compaction | $1,051 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB reads, compaction | $8.02 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, live chunk objects | $1,320 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, compacted log and its offset table | $43.80 |
| 3. S3 object per chunk, with a DynamoDB index | Lambda, compactor | $59.28 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, compacted logs | $5,489 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 PUT, chunk objects | $13,140 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | DynamoDB writes, index items | $1,643 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 GET, compaction | $1,051 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | DynamoDB reads, compaction | $8.02 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 storage, live chunk objects | $1,320 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 PUT, compacted log and its offset table | $43.80 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | Lambda, compactor | $59.28 |
| 4. DynamoDB up to 7 KiB, S3 above, compacted to S3 | S3 storage, compacted logs | $5,489 |
| Edge | API Gateway HTTP API requests | $2,395 |
| Edge | Lambda requests | $526 |
| Edge | Lambda duration | $876 |

#### Where DynamoDB items stop being cheaper than S3 objects

At any rate, a chunk of up to 7.75 KiB costs less as a DynamoDB item than as an S3 object with an index item.

#### Prices, us-east-1, checked 2026-12-03

| Charge | Price | Source |
|---|---|---|
| DynamoDB write request unit | $0.625 per million | <https://aws.amazon.com/dynamodb/pricing/on-demand/> |
| DynamoDB read request unit | $0.125 per million | <https://aws.amazon.com/dynamodb/pricing/on-demand/> |
| DynamoDB storage | $0.25 per GB-month | <https://aws.amazon.com/dynamodb/pricing/on-demand/> |
| S3 PUT request | $0.005 per 1,000 | <https://aws.amazon.com/s3/pricing/> |
| S3 GET request | $0.0004 per 1,000 | <https://aws.amazon.com/s3/pricing/> |
| S3 Standard storage | $0.023 per GB-month, first 50 TB | <https://aws.amazon.com/s3/pricing/> |
| Firehose Direct PUT ingestion | $0.029 per GB, first 500 TB, records rounded up to 5 KB | <https://aws.amazon.com/firehose/pricing/> |
| Lambda request (Arm) | $0.20 per million | <https://aws.amazon.com/lambda/pricing/> |
| Lambda duration (Arm) | $0.0000133334 per GB-second | <https://aws.amazon.com/lambda/pricing/> |
| API Gateway HTTP API request | $1.00 per million, first 300 million, per 512 KB | <https://aws.amazon.com/api-gateway/pricing/> |
<!-- end of logcost output -->

### What the figures show

- **Candidate 1 costs the most at every size but the smallest.** A DynamoDB write unit covers 1 KB, so its cost follows the bytes: about $0.66 per GB, against S3's $0.005 per PUT of any size. It is the cheaper of the two functional stores only below the crossover.
- **Candidate 3 costs the same at every size.** It is the cheaper functional store above the crossover, but costs three times candidate 1 at 2 KiB.
- **Candidate 4 matches the cheaper of the two at every size in the tables.** It costs candidate 1's $1,110 a month at 2 KiB and 200 chunks a second, $2,107 less than candidate 3. At 100 KiB it costs candidate 3's $4,591, $33,458 less than candidate 1. Between the 7 KiB limit and the crossover, it pays S3's price where an item would cost a little less.
- **Candidate 2 is the cheapest at 2, 10 and 100 KiB, but can't do the job.** At 1 MiB, candidate 3 is cheaper, since S3 charges per request and Firehose per byte.
  - `PutRecord` returns only a record ID, never the S3 object a record will land in (<https://docs.aws.amazon.com/firehose/latest/APIReference/API_PutRecord.html>). Until the next delivery and a scan of it, no reader can find a chunk, so neither `GetLog` nor `WatchLog` works on a live job without a second store holding the chunks. That second store is candidate 1 or 3, at its full price.
  - Zero buffering is unavailable with dynamic partitioning, which needs at least 60 s (<https://docs.aws.amazon.com/firehose/latest/dev/buffering.html>). Without dynamic partitioning, every delivered object mixes many jobs.
  - A Direct PUT stream takes 5 MiB/s by default in us-east-1 (<https://docs.aws.amazon.com/firehose/latest/dev/limits.html>). That covers 2 KiB chunks at either rate, but 200 chunks a second of 100 KiB is nearly 20 MiB/s.
- **Candidate 1 also meets a quota at the headline load.** 1,000 chunks a second of 100 KiB is about 100,000 write units a second, above an on-demand table's default 40,000 (ADR 0001). Candidate 4 writes such chunks to S3, and their items take one unit each.
- **The edge costs a large share at small chunk sizes.** At 2 KiB and 200 chunks a second, it is $783 a month against $1,110 for storing the chunks, which makes the interval a lever (see Defaults).
- **Idle is storage alone for every candidate.** Nothing runs between jobs: no stream, no instance, no buffer (R17). With no uploads, every request and write charge is zero, and what remains is S3 storage of kept logs, $2.30 a month for 100 GB.

## Consequences

- **The data model changes.** The chunk item in `docs/data-model.md` holds either the body or an S3 key, and a log item, `LOG#<jobID>` / `LOG`, records each log's compaction state, keys, length and gaps.
- **`t-logs-ingest` builds the core.** It builds the write path, the delayed compaction, the compactor, and the reads by offset with their gaps. The reactor enqueues the compaction when a job's item enters a terminal state, and the compaction queue retries a compaction that fails, then holds it in a dead-letter queue. The stream filter, the lifecycle rules, the streaming compactor and the wiring into the edge, the reactor and `cmd/compactor` follow it.
- **Two paths to test.** The 7 KiB split means two write paths and two read paths. Each is exercised by the chunk sizes a spec picks, and both meet in one item format.
- **Reads that cost more.** A live log read by a bare offset costs a binary search of about log₂(n) one-item queries. A paging client avoids it by passing the `cursor`.
- **Uploads that cost more.** The order check reads two items a chunk, strongly consistent: one read unit each up to 4 KB, two for an inline item between 4 and 7 KiB. At 200 chunks a second, that is about $130 a month, against $1,110 for storing 2 KiB chunks.
- **A compaction deadline.** The chunk expiry gives the compactor two days after the longest job, so a compaction stuck longer than that loses its log. Its failures need an alarm, not just retries.
- **What this doesn't decide.** How long logs are kept is a retention setting for the node that adds retention. The model's 30 days is only its assumption.
- **What runs only on AWS.** The measurement below is the emulator's, and `docs/local-limitations.md` says why it predicts nothing about AWS latency. On 2026-12-19 the `load` label ran against the sandbox's table in `us-east-1`: 2,325 jobs' agents made 298,861 chunk upload requests at p50 107 ms as the agents saw them, and the run's DynamoDB units and Lambda requests cost $1.641 in all, $0.00071 a job, with write units 1.13 times what the local units predict (`docs/load/report-aws.md`, `docs/load/cloudwatch-aws.md`). The `aws && dataplane` spec checks the reactor's stream filter on the deployed mapping (`test/aws/dataplane_test.go`); the S3 conditional write is still to be confirmed on AWS.

## Alternatives rejected

- **Candidate 1 alone.** It costs 8 times candidate 4 at 100 KiB and 23 times at 1 MiB, and it meets the table's write quota at the headline load.
- **Candidate 2, Firehose.** It is the cheapest at most sizes, but it can't serve a live job's log, and at 100 KiB it needs a quota increase at either rate.
- **Candidate 3 alone.** S3 charges $0.005 per PUT whatever the size. At 2 KiB, that costs three times an item.
- **Expiring chunks after compaction.** Updating `expires_at` costs a write per chunk, and a 2 KiB chunk item twice over, for storage that costs less.
- **An index by offset.** A global secondary index on `offset` would find a chunk by offset in one query, with no order check. It writes every chunk item a second time, at least one more write unit a chunk, 2.5 times the cost of the order check's two read units, and an index is only eventually consistent, so a read could miss a chunk just stored.
- **Storing the decompressed text.** This would let a ranged GET read a compacted log without an offset table. It would also cost several times the write units and the storage, for a table of a few kilobytes per log.

## Appendix: local measurement

`go test ./... --ginkgo.label-filter=load --ginkgo.focus=log-storage`, against `mise run dev:up`, writes this section. It writes candidate 4's inline path, the same as candidate 1's, at both rates for 60 s, then reads every job back and checks each job's sequences, offsets and sizes. The emulator is ExtendDB on SQLite (ADR 0007). Its latency and throughput describe one SQLite file on this machine, not DynamoDB (`docs/local-limitations.md`). The measurement shows only that the key scheme stores, deduplicates and orders chunks under concurrent load. Where Achieved falls short of Offered, the emulator was the limit: each writer waits for its last write, writes fall behind schedule, and the write latencies at that rate measure that backlog, not the store's latency for one write.

<!-- log-storage measurements: written by the load spec in internal/store -->

Measured 2026-12-04: 60 s at each rate, chunks of 2048 bytes, 128 concurrent writers, one job per chunk a second, every hundredth upload repeated with other bytes. Write latency runs from when a write was due, so time queued behind the store counts. Read latency is one job's whole log, read consistently.

| Offered | Achieved | Written | Repeats refused | Write p50 | Write p99 | Read p50 | Read p99 | Errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 200/s | 200/s | 12000 | 120 | 2.4 ms | 18.5 ms | 1.6 ms | 4.7 ms | 0 |
| 1000/s | 808/s | 60000 | 600 | 7135.9 ms | 14089.2 ms | 7.6 ms | 14.3 ms | 0 |

<!-- end of log-storage measurements -->

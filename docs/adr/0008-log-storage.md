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

- **Small chunks: candidate 1.** Every non-empty chunk gets an item, `LOG#<jobID>` / `CHUNK#<n10 sequence>`, holding its `offset`, `size` and `expires_at`. When the gzip body as received is at most 8 KiB, the item holds it in `data`.
- **Large chunks: candidate 3.** A larger body is written first to the S3 object `logs/<jobID>/chunks/<n10 sequence>.gz`, with `If-None-Match: *`. The item then records the object's key in place of `data`.
- **Store the body as received.** The edge checks that it decompresses to `size` bytes. A gzip body of text is usually several times smaller than the text, and DynamoDB bills by the kilobyte.
- **A repeated upload loses, and the edge still answers 2xx.** The item is put with `attribute_not_exists(sk)`. A repeat of a large chunk gets `412 Precondition Failed` from S3, and then finds the item, or writes it if the first attempt stopped between the two writes. Either way the first upload's bytes are kept. The agent resends a chunk unchanged, so the first upload and a repeat hold the same bytes.
- **Empty chunks are acknowledged and not stored.** `core.JobController.WriteLog` can send `size` 0 (`docs/specs/008-job-logs.md`), and such a chunk adds no bytes.
- **The reactor never sees chunk items.** Chunk items are on the table's stream like every write (ADR 0003). The reactor's event-source mapping gains a filter that discards records whose `pk` begins with `LOG#`, and Lambda drops a record no filter matches (<https://docs.aws.amazon.com/lambda/latest/dg/invocation-eventfiltering.html>). DynamoDB doesn't charge for stream reads made by a Lambda trigger (<https://aws.amazon.com/dynamodb/pricing/>). AWS doesn't say outright that a filtered record costs no invocation, only that filtering "helps reduce function invocations" (<https://aws.amazon.com/about-aws/whats-new/2021/11/aws-lambda-event-filtering-amazon-sqs-dynamodb-kinesis-sources/>), so the deployment epic confirms it from the bill.

### Compaction

- **When.** The transition that ends a job also writes its log item, `LOG#<jobID>` / `LOG`, with `state = live`. The reactor sees that item and queues the compaction. The agent's uploads all end before `job.finish`, so a compaction started after `finished` sees every chunk. A chunk sent for a job that has ended is refused with a 4xx, so the agent gives it up.
- **What it writes.** The compactor reads the items in sequence order, eventually consistent, and fetches the large chunks' objects. It writes the bodies one after another as `logs/<jobID>.log.gz`. A series of gzip members is itself a valid gzip file (RFC 1952 section 2.2), so the object reads as the whole log. Beside it, it writes `logs/<jobID>.index`: for each chunk, the uncompressed offset and size, and where its member starts and ends in the object. That table is enough to fetch one chunk with a ranged GET.
- **What it records.** It sets the log item to `state = compacted`, with both keys, the log's length and its gaps. A gap is a byte range that no chunk covers.
- **What it removes.** It sets `expires_at` to the present on every chunk item, so TTL removes them at no write cost. A lifecycle rule on `logs/*/chunks/` expires the per-chunk objects after two days, which is also free (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html>).

### Read and tail

- **`GetLog` on a compacted log.** It reads the offset table, which is cached by job, and fetches the members covering `[offset, offset + max_bytes)` with one ranged GET.
- **`GetLog` on a live log.** It walks the chunk items from a starting sequence. A `cursor` names that sequence. An offset alone is found by binary search over sequences with `GetItem`: the agent's log streamer assigns sequences and offsets in the same order, so both grow together.
- **Gaps.** Each response reports a gap as a range, from the offsets: a chunk whose `offset` isn't the previous chunk's `offset + size` follows a gap (R10).
- **`WatchLog`.** It queries the job's chunk items after the cursor's sequence, strongly consistent, once every `chunks_interval_seconds`. It ends once the job has ended and a query after the end finds nothing new.

### Defaults

The organization config carries the two values, which operators can change (ADR 0006).

- **`chunks_interval_seconds = 1`.** A tail is never more than about two intervals behind (`docs/specs/008-job-logs.md` "Interval"). A longer interval cuts fewer chunks from a job that writes all the time, and the cost per chunk is mostly the edge's: $652 a month at 200 chunks a second, against $1,080 for everything else at 2 KiB. Two seconds would save at most half of that, and only for jobs that write every second, while doubling the tail's lag. One second is also what the agent falls back to for a value that isn't positive.
- **`chunks_max_size_bytes = 1048576` (1 MiB).** The edge receives the body whole, and an HTTP API request is metered in 512 KB steps (<https://aws.amazon.com/api-gateway/pricing/>, Example 2). A gzip body of 1 MiB of text stays well under 512 KB, so one chunk is one request. Larger chunks mean fewer of them for a job that writes heavily, and past 8 KiB each one is an S3 object priced per request, not per byte. A body of incompressible output, at most a little over 1 MiB, still fits the HTTP API's 10 MB and Lambda's 6 MB payload limits.

## Cost

`go run ./internal/tools/logcost` computes every figure below, and a `unit` spec in that package fails if this section and its output differ. The model's assumptions:

- **A chunk's stored size is its gzip body.** The headline is 100 KiB. A second of typical CI output, compressed, is nearer 2 KiB, and the load measurement uses that.
- **600 chunks a job,** ten minutes at one a second. This sets the number of compactions.
- **Items carry 200 bytes besides the body.** Live chunks stay stored for two days, the job plus TTL's lag of "within a few days" (<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html>).
- **Compacted logs are kept 30 days** in S3 Standard. The idle column prices 100 GB of them.
- **The edge handler** runs on Arm with 256 MB for 25 ms a chunk, and **the compactor** with 512 MB for 2 s a job.
- **Firehose delivers 5 MiB objects.**
- **Costs are list prices in us-east-1, with no free tier.** The workload's request volumes and storage would exhaust any free tier within hours.

<!-- logcost: the output of go run ./internal/tools/logcost -->

#### Monthly cost, chunks of 100 KiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $36,016 | $179,883 |
| 2. Firehose to S3, with a DynamoDB index | $2.30 | $2,971 | $14,657 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $4,433 | $21,969 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | $2.30 | $4,433 | $21,969 |
| Edge, paid by every candidate | $0 | $652 | $3,140 |

#### Sensitivity: chunks of 10 KiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $3,930 | $19,652 |
| 2. Firehose to S3, with a DynamoDB index | $2.30 | $593 | $2,964 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $3,341 | $16,707 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | $2.30 | $3,341 | $16,707 |
| Edge, paid by every candidate | $0 | $652 | $3,140 |

#### Sensitivity: chunks of 1 MiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $365,168 | $1,823,616 |
| 2. Firehose to S3, with a DynamoDB index | $2.30 | $26,998 | $121,907 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $15,185 | $73,584 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | $2.30 | $15,185 | $73,584 |
| Edge, paid by every candidate | $0 | $1,125 | $5,505 |

#### Sensitivity: chunks of 2 KiB

| Candidate | Idle, 100 GB kept | 200/s | 1,000/s |
|---|---:|---:|---:|
| 1. DynamoDB chunk items, compacted to S3 | $2.30 | $1,080 | $5,399 |
| 2. Firehose to S3, with a DynamoDB index | $2.30 | $425 | $2,125 |
| 3. S3 object per chunk, with a DynamoDB index | $2.30 | $3,244 | $16,222 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | $2.30 | $1,080 | $5,399 |
| Edge, paid by every candidate | $0 | $652 | $3,140 |

#### Itemized, 200 chunks per second of 100 KiB

| Candidate | Charge | Per month |
|---|---|---:|
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB writes, chunk items | $33,178 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB reads, compaction (eventually consistent) | $854 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB storage, live chunks | $826 |
| 1. DynamoDB chunk items, compacted to S3 | S3 PUT, compacted log and its offset table | $8.76 |
| 1. DynamoDB chunk items, compacted to S3 | Lambda, compactor | $11.86 |
| 1. DynamoDB chunk items, compacted to S3 | S3 storage, compacted logs | $1,137 |
| 2. Firehose to S3, with a DynamoDB index | Firehose ingestion | $1,454 |
| 2. Firehose to S3, with a DynamoDB index | S3 PUT, Firehose deliveries | $51.33 |
| 2. Firehose to S3, with a DynamoDB index | DynamoDB writes, index items | $328 |
| 2. Firehose to S3, with a DynamoDB index | S3 storage, delivered objects | $1,137 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, chunk objects | $2,628 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB writes, index items | $328 |
| 3. S3 object per chunk, with a DynamoDB index | S3 GET, compaction | $210 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB reads, compaction | $32.85 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, live chunk objects | $75.81 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, compacted log and its offset table | $8.76 |
| 3. S3 object per chunk, with a DynamoDB index | Lambda, compactor | $11.86 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, compacted logs | $1,137 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 PUT, chunk objects | $2,628 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | DynamoDB writes, index items | $328 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 GET, compaction | $210 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | DynamoDB reads, compaction | $32.85 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 storage, live chunk objects | $75.81 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 PUT, compacted log and its offset table | $8.76 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | Lambda, compactor | $11.86 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 storage, compacted logs | $1,137 |
| Edge | API Gateway HTTP API requests | $503 |
| Edge | Lambda requests | $105 |
| Edge | Lambda duration | $43.80 |

#### Itemized, 1,000 chunks per second of 100 KiB

| Candidate | Charge | Per month |
|---|---|---:|
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB writes, chunk items | $165,892 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB reads, compaction (eventually consistent) | $4,270 |
| 1. DynamoDB chunk items, compacted to S3 | DynamoDB storage, live chunks | $4,128 |
| 1. DynamoDB chunk items, compacted to S3 | S3 PUT, compacted log and its offset table | $43.80 |
| 1. DynamoDB chunk items, compacted to S3 | Lambda, compactor | $59.28 |
| 1. DynamoDB chunk items, compacted to S3 | S3 storage, compacted logs | $5,489 |
| 2. Firehose to S3, with a DynamoDB index | Firehose ingestion | $7,268 |
| 2. Firehose to S3, with a DynamoDB index | S3 PUT, Firehose deliveries | $257 |
| 2. Firehose to S3, with a DynamoDB index | DynamoDB writes, index items | $1,643 |
| 2. Firehose to S3, with a DynamoDB index | S3 storage, delivered objects | $5,489 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, chunk objects | $13,140 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB writes, index items | $1,643 |
| 3. S3 object per chunk, with a DynamoDB index | S3 GET, compaction | $1,051 |
| 3. S3 object per chunk, with a DynamoDB index | DynamoDB reads, compaction | $164 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, live chunk objects | $379 |
| 3. S3 object per chunk, with a DynamoDB index | S3 PUT, compacted log and its offset table | $43.80 |
| 3. S3 object per chunk, with a DynamoDB index | Lambda, compactor | $59.28 |
| 3. S3 object per chunk, with a DynamoDB index | S3 storage, compacted logs | $5,489 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 PUT, chunk objects | $13,140 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | DynamoDB writes, index items | $1,643 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 GET, compaction | $1,051 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | DynamoDB reads, compaction | $164 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 storage, live chunk objects | $379 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 PUT, compacted log and its offset table | $43.80 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | Lambda, compactor | $59.28 |
| 4. DynamoDB up to 8 KiB, S3 above, compacted to S3 | S3 storage, compacted logs | $5,489 |
| Edge | API Gateway HTTP API requests | $2,395 |
| Edge | Lambda requests | $526 |
| Edge | Lambda duration | $219 |

#### Where DynamoDB items stop being cheaper than S3 objects

At any rate, a chunk of up to 8.75 KiB costs less as a DynamoDB item than as an S3 object with an index item.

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

- **Candidate 1 is the dearest at every size but the smallest.** A DynamoDB write unit covers 1 KB, so its cost follows the bytes: about $0.66 per GB, against S3's $0.005 per PUT of any size. It is the cheapest functional store only below 8.75 KiB.
- **Candidate 3 costs the same at every size.** It is the cheapest functional store from 8.75 KiB up, but costs three times candidate 1 at 2 KiB.
- **Candidate 4 matches the cheaper of the two at every size.** It is never more than either.
- **Candidate 2 is the cheapest in every column, and can't do the job:**
  - `PutRecord` returns only a record ID, never the S3 object a record will land in (<https://docs.aws.amazon.com/firehose/latest/APIReference/API_PutRecord.html>). Until the next delivery and a scan of it, no reader can find a chunk, so neither `GetLog` nor `WatchLog` works on a live job without a second store holding the chunks. That second store is candidate 1 or 3.
  - Zero buffering is unavailable with dynamic partitioning, which needs at least 60 s (<https://docs.aws.amazon.com/firehose/latest/dev/buffering.html>). Without dynamic partitioning, every delivered object mixes many jobs.
  - A Direct PUT stream takes 5 MiB/s by default in us-east-1 (<https://docs.aws.amazon.com/firehose/latest/dev/limits.html>). 200 chunks a second of 100 KiB is nearly 20 MiB/s.
- **Candidate 1 also meets a quota at the headline load.** 1,000 chunks a second of 100 KiB is about 100,000 write units a second, above an on-demand table's default 40,000 (ADR 0001). Candidate 4 writes such chunks to S3, and their items take one unit each.
- **The edge costs more than storage at small chunk sizes.** At 2 KiB and 200 chunks a second, it is $652 a month against $1,080 for everything else, which makes the interval the lever (see Defaults).
- **Idle is storage alone for every candidate.** Nothing runs between jobs: no stream, no instance, no buffer (R17).

## Consequences

- **The data model changes.** The chunk index item in `docs/data-model.md` holds either the body or an S3 key, and a log item, `LOG#<jobID>` / `LOG`, records each log's compaction state, keys, length and gaps.
- **`t-logs-ingest` builds this.** It builds the write path, the stream filter (in `internal/infra/defs` and the streams shim), the compactor, the lifecycle rule and the readers. The compactor runs from the reactor on the log item, so a compaction that fails is retried like any stream handler (ADR 0003).
- **Two paths to test.** The 8 KiB split means two write paths and two read paths. Each is exercised by the chunk sizes a spec picks, and both meet in one item format.
- **Reads that cost more.** A live log read by a bare offset costs a binary search of about log₂(n) `GetItem` calls. A paging client avoids it by passing the `cursor`.
- **What this doesn't decide.** How long logs are kept is a retention setting for the node that adds retention. The model's 30 days is only its assumption.
- **What runs only on AWS.** The measurement below is the emulator's, and `docs/local-limitations.md` says why it predicts nothing about AWS latency. The deployment epic runs the `load` label against a real table, and confirms both the stream filter and the S3 conditional write.

## Alternatives rejected

- **Candidate 1 alone.** It costs 8 times candidate 4 at 100 KiB and 24 times at 1 MiB, and it meets the table's write quota at the headline load.
- **Candidate 2, Firehose.** It is cheapest, but it can't serve a live job's log, and it needs quota increases at either rate.
- **Candidate 3 alone.** S3 charges $0.005 per PUT whatever the size. At the small chunks most jobs send, that costs three times an item.
- **Storing the decompressed text.** This would let a ranged GET read a compacted log without an offset table. It would also cost several times the write units and the storage, for a table of a few kilobytes per log.

## Appendix: local measurement

`go test ./... --ginkgo.label-filter=load --ginkgo.focus=log-storage`, against `mise run dev:up`, writes this section. It writes candidate 4's inline path, the same as candidate 1's, at both rates for 60 s, then reads every job back and checks each job's sequences, offsets and sizes. The emulator is ExtendDB on SQLite (ADR 0007). Its latency and throughput describe one SQLite file on this machine, not DynamoDB (`docs/local-limitations.md`). The measurement shows only that the key scheme stores, deduplicates and orders chunks under concurrent load. Where Achieved falls short of Offered, the emulator was the limit: each writer waits for its last write, and the write latency at that rate is the emulator queueing them.

<!-- log-storage measurements: written by the load spec in internal/store -->

Measured 2026-12-03: 60 s at each rate, chunks of 2048 bytes, 128 concurrent writers, one job per chunk a second, every hundredth upload repeated. Read latency is one job's whole log, read consistently.

| Offered | Achieved | Written | Repeats refused | Write p50 | Write p99 | Read p50 | Read p99 | Errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 200/s | 200/s | 12000 | 120 | 1.7 ms | 12.5 ms | 1.8 ms | 7.9 ms | 0 |
| 1000/s | 793/s | 60000 | 600 | 154.8 ms | 203.8 ms | 7.7 ms | 16.9 ms | 0 |

<!-- end of log-storage measurements -->

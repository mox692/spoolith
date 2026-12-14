# spoolith design: a ring buffer with disk persistence

Status: Draft / created 2026-10-31, revised 2026-12-11

Revision history:

- 2026-11-01: The ring thread now assumes tokio's `LocalRuntime`, and `Ring::open` returns `(Ring, RingDriver)` (the user runs the driver with `spawn_local`; §2, §7.2). Flushes are triggered by a deadline instead of a periodic tick (§7.1). Flush retries, the `Failed` state and the shutdown API were also decided (§13).
- 2026-11-01: The ring on disk (up to about 256 GB) is now assumed not to fit in memory. Memory holds only a window of the most recent data, and a reader that has fallen behind reads from disk (cold read, §9.4). I/O optimizations for Linux (sync_file_range / O_DIRECT / io_uring) were added in §12. The confirmed assumptions are collected in §1.2.
- 2026-11-28: `LagPolicy` now selects where a Lossy reader resumes after it becomes Lagged. The default is not exactly `tail` but a position some slack ahead of it, so that cold reads near the tail do not keep failing the I6 check and spin without progress (§9.9).
- 2026-11-29: Introducing loom and verifying the commit notification became a separate item, done before Step 6 (L1 in §16.2). loom confirmed a bug in which the commit notification lost a wake, and it was fixed (§9.8). Descriptions that no longer matched the implementation of Step 4 and Step 5 were corrected as well.
- 2026-11-30: The end of the guard and the resume position of `LagPolicy::Oldest` are now determined by "the tail once the writer has advanced k more segments" (`tail_after(k)`) rather than by a fixed distance from the tail. Before the ring has wrapped, the tail does not move, yet data that was not about to be overwritten was being skipped (§9.4, §9.9).
- 2026-11-30: Added an option (`retain_uncommitted`) for named Blocking readers that keeps uncommitted records from being overwritten, also across restarts. The setting is stored in an area of the header that used to be 0 (§9.10).
- 2026-12-11: Updated the text to match the implementation of Step 6 (`SharedSlice`, leases, `Delivery::Shared`). The writer is woken through a list of wakers instead of an `AtomicWaker`: several tasks can wait in `append`, and any of them can be cancelled, so waking only the last waker would leave the others asleep (§6.4).

---

## 0. Summary (TL;DR)

- **Threads**: producer threads →(bounded mpsc)→ **ring thread** (tokio's `LocalRuntime`; a current_thread runtime + `LocalSet` also works) →(job)→ **I/O backend** (a dedicated `std::thread` in Phase 1, to be replaced by O_DIRECT / io_uring on Linux). Readers run as local tasks on the ring thread and pass data to other runtimes over a channel if needed. The library does not create a runtime. The user spawns the `RingDriver` returned by `Ring::open` as a local task.
- **The ring thread is the sole owner of all ring state** (`Rc` + `Cell`). Updating the write and read positions needs no lock and no atomic RMW.
- **Two tiers**: the ring itself is on disk (`D·S`, up to about 256 GB). The ring in memory (`M·S`, e.g. 1 GiB) is a window that holds only its most recent part, and serves as both the write buffer and the hot cache. A reader inside the window reads from memory with zero copies; a reader behind it reads from disk (**cold read**). A slow reader neither stops the writer nor increases memory use.
- **Persistence is lock-free because ranges are lent out**: the ring thread *lends* the range that is not yet persisted to the I/O backend, which writes it directly from the ring's memory (no copy into an intermediate buffer). An invariant on the positions guarantees that the writer does not overwrite a range while it is lent out, so **no Mutex is needed**.
- **Incremental flush**: the ring is append-only, so the dirty area is always the contiguous range `[durable, write)`. One flush writes only this difference and a 4 KiB header, and its size is capped.
- **Crash consistency**: the header has two slots, A/B, each with a CRC. Data and header are written first, followed by a single fdatasync. The header holds the CRC of the range covered by the last flush, which recovery verifies. A **runway (reserved segments)** keeps data being written from overwriting the area that is considered valid on disk. Recovery reads only the range of the last flush and the current segment, not the whole 256 GB.
- **Segments**: the ring is divided into fixed-size segments, and a record never crosses a segment boundary. Advancing the tail, checking zero-copy leases and the writer's slow path all work per segment, so the per-record hot path is just "one comparison + an 8B header write + a memcpy".
- **Correctness of cold reads**: a segment on disk is overwritten when the writer comes around again. When a cold read completes, the ring thread checks whether the segment it read is still at or after the tail, and discards data that may have raced with an overwrite (the same idea as a seqlock, without a lock).
- **Recommended for production on Linux**: O_DIRECT (DMA straight from the ring's memory, bypassing the page cache) + a file that was zero-filled in advance (or a raw block device). io_uring is introduced step by step by replacing the inside of the I/O backend (§12).

---

## 1. Requirements and assumptions

### 1.1 Requirements

| # | Requirement |
|---|---|
| R1 | Write the data of the ring buffer to disk periodically (buffering in memory is fine) |
| R2 | Input arrives from other threads over a channel |
| R3 | Store in the header how far the data has been written to disk, and persist the header too |
| R4 | Track read positions as well as the write position (so that reader tasks can read) |
| R5 | Take as few locks as possible when reading. All ring operations run on the same thread, on a tokio local runtime |
| R6 | Persisting to disk must not block other tasks |
| R7 | Performance comes first. Avoid unnecessary memcpy and keep flushes short (incremental flush). The write and read positions are lock-free |
| R8 | Data read by a reader can be passed to another runtime over a channel. CPU-heavy work does not go into the ring |
| R9 | The ring on disk can be as large as about 256 GB and does not fit in memory. Readers can fall far behind |

### 1.2 Assumptions (confirmed)

- **A1**: When the ring is full, the oldest data is overwritten (ring buffer semantics). A reader that has fallen too far behind gets `Lagged`. A queue-like reader, whose data is not overwritten until it has been read, is available as an option.
- **A2**: A record is a variable-length byte string, and its maximum size is less than the segment size.
- **A3**: The whole ring on disk does not fit in memory. Memory holds only a window of the most recent data, and a slow reader reads from disk.
- **A4**: Production runs on Linux. Development must also work on macOS (Linux-only optimizations are switched by cfg and configuration).
- **A5**: The goal is to survive power loss.
- **A6**: The read position that is persisted is the commit (the position up to which downstream processing has finished).

### 1.3 Non-goals

- Concurrent access to the same file from several processes
- CPU-heavy work on the ring thread (decoding and aggregation belong in a downstream runtime)
- Replication

---

## 2. Overall architecture

```
 ┌─────────────┐
 │ producer th │──┐  tokio::sync::mpsc (bounded)
 └─────────────┘  │  * when it is full, producers wait = backpressure
 ┌─────────────┐  │
 │ producer th │──┤
 └─────────────┘  ▼
 ┌──────────────── Ring thread (LocalRuntime) ─────────────────────────────────────┐
 │                                                                                 │
 │  ingest task (user) ─append─▶ RingCore (Rc, !Send) ◀──read── reader task(s) ─┐  │
 │                               memory window (M·S)                            │  │
 │  flush driver ── FlushJob (lends a range + header snapshot)                  │  │
 │  reader ──────── ReadJob (cold read: data older than the window)             │  │
 │  control task (subscribe / stats / shutdown)                                 │  │
 └──────┼──────────────────────────────▲────────────────────────────────────────┼──┘
        ▼                              │ completion                             ▼
 ┌──────────────── I/O backend ─────────────────────────┐          mpsc → other runtimes
 │ flush:     write directly from ring memory           │          (CPU-heavy work)
 │            → header → sync                           │
 │ cold read: disk → read buffer                        │
 └──────────────────────────┬───────────────────────────┘
                            ▼
     file / block device: [header A][header B][data region: D·S (up to about 256 GB)]
```

| Component | What it is | Role |
|---|---|---|
| producer | Any thread / runtime | Sends records over the user's channel (the channel is outside the crate, §6.1) |
| ring thread | `std::thread` + tokio's `LocalRuntime` (`Builder::new_current_thread().enable_time().build_local(..)`, one worker). A current_thread runtime + `LocalSet` also works. The user creates the runtime | Sole owner of the ring's state. Handles ingest, directing flushes, readers (hot reads and issuing cold reads) and control |
| I/O backend | Phase 1: one `std::thread` for flushes (`ring-flush`; started by `Ring::open`, joined when the ring closes) + a few `std::thread`s for cold reads. On Linux it can be replaced by io_uring (§12.4) | Does blocking I/O outside the ring thread. Flushes and cold reads use separate queues, so a flush does not wait even if cold reads are backed up |
| consumer | Any runtime | Receives data from a reader over a channel and does the CPU-heavy work |

Starting the ring thread looks like this:

```rust
std::thread::Builder::new().name("ring".into()).spawn(move || -> io::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()                                  // RingDriver uses timers
        .build_local(tokio::runtime::LocalOptions::default())?;
    // Recovers and starts the I/O threads. Blocks on file I/O, so call it before the runtime starts running
    let (ring, driver) = Ring::open(cfg)?;
    rt.block_on(async move {
        let driver = tokio::task::spawn_local(driver.run());     // takes care of flushing
        let mut batch = Vec::with_capacity(256);
        while rx.recv_many(&mut batch, 256).await > 0 {
            for msg in batch.drain(..) {
                ring.append(&msg).await.map_err(io::Error::other)?;  // waits only when the runway is full
            }
        }
        ring.shutdown().await?;   // flushes the rest, writes CLEAN_SHUTDOWN, joins the I/O threads
        driver.await.unwrap()
    })
})?;
```

- `Ring` is a `!Send` handle around an `Rc`. It can be cloned and shared by several local tasks (ingest, readers, monitoring and so on). When the last handle is dropped, the ring closes by the same steps as `shutdown`.
- `RingDriver` is a future in the same spirit as tokio-postgres's `Connection`; `Ring::open` does not spawn a task (only for `RingHandle::subscribe` does the driver run a pump task with `spawn_local`; §9.7). The user decides which runtime (`LocalRuntime` or `LocalSet`) runs it. No flush happens unless the driver is polled, so if it is dropped before the ring is closed, the ring becomes `Failed` (§13).
- The input channel and the ingest loop are the user's code, which calls `Ring::append` (§6.1). The crate has no channel of its own.
- Working examples: `examples/local_runtime.rs` (a producer thread sends CAN-like frames) and `tests/local_runtime.rs`.

---

## 3. Position model

### 3.1 Logical positions

- Every position is a **monotonically increasing logical byte offset, a `u64`** (it does not wrap). Writing at 1 GB/s without a break, it takes about 584 years for the u64 to overflow.
- The physical position is computed separately for memory and disk (`pos & (M·S − 1)` for memory, §5.1 for disk).
- Advantages of this scheme:
  - A comparison is just `a < b`, and there is no ABA problem
  - The lag of a reader is `write - reader.pos`
  - A position can be used directly as a record ID / offset (it is used for commits)

### 3.2 Parameters

| Symbol | Meaning | Constraint |
|---|---|---|
| `S` | segment size | A power of two and a multiple of 4 KiB |
| `M` | memory segments (number of segments in the memory window) | A power of two. Not stored in the header, and may change on restart |
| `D` | disk segments (number of segments in the ring on disk) | Any integer (need not be a power of two). Fixed at creation and stored in the header |
| `R` | runway segments (maximum amount of data not yet persisted, in segments) | `1 ≤ R ≤ M − 1` |
| `H` | `D − 1 − R` (number of segments guaranteed to be readable as history on disk) | `H ≥ M − 1` |

Example: `S = 1 MiB`, `M = 1024` (1 GiB of memory), `D = 262 144` (256 GiB of disk), `R = 64`.

- `D` is not restricted to powers of two so that the disk capacity can be used in full. The physical position on disk (a modulo) is computed only once per flush range or cold read job, not per record, so its cost is negligible.
- `R ≤ M − 1` is needed for memory safety, and `H = D − 1 − R` for crash consistency (§8.2).

### 3.3 Kinds of positions

| Name | Meaning | Owner / type |
|---|---|---|
| `write` | Where the next write goes | ring thread / `Cell<u64>` |
| `durable` | Synced up to here (= `head` of the header on disk) | ring thread / `Cell<u64>` (updated on the completion notice) |
| `inflight_end` | End of the range lent to the I/O backend | ring thread / `Cell<Option<u64>>` |
| `tail` | The oldest readable position (on disk; always a segment boundary) | ring thread / `Cell<u64>` |
| `mem_low` | Lower end of the memory window (a segment boundary). Anything older is a cold read | ring thread / `Cell<u64>` (updated when moving to another segment) |
| `limit` | How far the fast path may write (a cached value) | ring thread / `Cell<u64>` |
| `reader[i].pos` | Read position of each reader | ring thread / `Cell<u64>` |
| `reader[i].committed` | Processed downstream up to here (this is what gets persisted) | any thread / `AtomicU64` |

```
 logical position →
 tail                          mem_low               durable   inflight_end     write    durable+R·S
  │◀──── cold (read from disk) ──────▶│◀──────────── hot (read from memory) ────────────▶│
  │                                   │                    │◀── I/O ───▶│◀─ unflushed ─▶│
  │                                   │                    │◀────────── runway (≤ R·S) ─────────▶│
  │◀──────────────────── readable with Visibility::Written ─────────────────────────────▶│
  │◀───────────── readable with Visibility::Durable ──────▶│
      up to ≒ H·S (e.g. 256 GiB)        up to (M − 1)·S (e.g. 1 GiB)
```

### 3.4 Rules for tail and mem_low

```
tail(p) = max(tail_floor, seg_start(p) − H·S)                    // saturating
mem_low = max(mem_valid_low, seg_start(write) − (M − 1)·S)        // saturating
```

**tail**

- The H segments before the start of the segment containing position `p` count as history. The value is a segment boundary, so it is always a record boundary too.
- The same rule applies to the writer and to the header on disk. For the writer, `seg_start(p)` is replaced by "the start of the segment the writer is in"; for the header, by "the start of the segment containing the byte just before `head`" (`last_seg_start(head) = seg_start(head − 1)`).
  - When a record exactly fills a segment, `write` equals the start of the next segment, but the writer has not entered that segment yet (§6.3). With `seg_start(head)`, the tail in the header would be one segment ahead of the writer's when `head` is at this position.
  - With the replacement above, the tail in the header is never ahead of the writer's. In other words, **durable data that a reader could see does not disappear on restart**.
- In exchange, R segments of the disk cannot be read (they serve as the runway). The effective history is `H·S`.
- `tail_floor` is the tail read from the header during recovery (it keeps the tail monotonic).

**mem_low**

- When the writer enters segment g, logical segment `g − M`, which was in memory slot `g mod M`, disappears. So memory holds the M segments `g − M + 1 .. g`, and `mem_low` is where they start.
- `mem_valid_low` is the lower end of the data loaded into memory right after recovery (§8.3). It stops mattering once the writer has advanced M segments.
- From `R ≤ M − 1` and I2, `durable ≥ write − R·S ≥ seg_start(write) − (M − 1)·S`, so **`mem_low ≤ durable` always holds**. That is, data that disappears from memory is always durable on disk. The range that cold reads cover, `[tail, mem_low)`, always consists only of complete, durable segments.
- Since `H ≥ M − 1`, `tail ≤ mem_low` always holds too.

### 3.5 Invariants

| # | Invariant |
|---|---|
| I1 | `tail ≤ mem_low ≤ durable ≤ inflight_end ≤ write` |
| I2 (runway) | `write − durable ≤ R·S`: data not yet persisted always fits in the runway |
| I3 | When the writer enters segment g, memory slot `g mod M` has 0 leases, and the `pos` of every blocking reader and the committed position of every retained name (§9.10) are at or after `tail(g·S)` |
| I4 | `head` / `prev_head` in the header are always record boundaries |
| I5 | At most one FlushJob is in flight at a time |
| I6 (cold read) | The result of a cold read may be used only if "start of the segment read ≥ tail" holds when the ring thread receives the completion |

I2 alone guarantees both that "the writer does not overwrite memory the I/O backend is reading" (memory safety, an argument about M) and that "a flush does not destroy valid data on disk" (crash consistency, an argument about D) (§8.2). I6 guarantees that a cold read does not race with an overwrite by the writer (§9.4).

---

## 4. Memory layout and record format

### 4.1 RingMemory

```rust
/// M·S bytes, 2 MiB aligned. Shared by the ring thread / the I/O backend / holders of a SharedSlice.
pub(crate) struct RingMemory { ptr: NonNull<u8>, len: usize }
unsafe impl Send for RingMemory {}
unsafe impl Sync for RingMemory {}
// SAFETY: relies on the range being written and the ranges other threads refer to being disjoint (the invariants in §3.5).
```

- Allocation: on Linux, an anonymous mmap + `MADV_HUGEPAGE` (THP), aligned to 2 MiB. This keeps TLB misses down even under constant memcpy into an area of several GB, and makes pinning pages for O_DIRECT cheaper. Other OSes use `std::alloc` (align 4096).
- All pages are touched at startup to prefault them (`MAP_POPULATE` also works on Linux), so that no page fault happens on the hot path. `mlock` can be used as well if needed.
- It is already aligned, so it can be used as is as the source of O_DIRECT writes or as an io_uring fixed buffer (§12).
- **Never create a `&mut [u8]` over the whole buffer.** Other threads refer to parts of it as `&[u8]`, so that would be aliasing UB. Writes use `ptr::copy_nonoverlapping` on just the range being written.
- It is shared as an `Arc<RingMemory>`.

### 4.2 Frame

```
 0         4         8                         8+len     align 8
 ┌─────────┬─────────┬─────────────────────────┬────────┐
 │ len u32 │ crc u32 │ payload (len bytes)     │ pad    │
 └─────────┴─────────┴─────────────────────────┴────────┘
```

- Frames are aligned to 8 bytes. The payload is 8B aligned too, which makes zero-copy decoding easy for consumers.
- `len == u32::MAX` is the **end-of-segment marker**; a reader jumps from there to the start of the next segment. Because of the alignment, the space left is always 0 or at least 8, so the marker always fits.
- `crc` is used only with `ChecksumMode::PerRecord` (§8.4). It is 0 by default. Recovery verifies `range_crc` in the header instead, which keeps the CRC computation off the hot path.
- A record never crosses a segment boundary, so the maximum payload length is `S − 8`. Padding wastes at most one record's worth of space per segment.
- The format is the same in memory and on disk, so hot and cold reads share the parsing code.
- If only fixed-length records are needed, a specialization without the frame header is possible (a future extension).

---

## 5. Disk layout and header

### 5.1 File layout

```
 file offset
 0x0000   Header slot A (4 KiB)
 0x1000   Header slot B (4 KiB)
 0x2000   Data region (D·S bytes, e.g. 256 GiB)

 disk_off(pos) = 0x2000 + (seg(pos) mod D)·S + (pos & (S − 1))
```

- The modulo is computed once per flush range or cold read job, not per record.
- A dedicated partition or block device can be used directly instead of a regular file (point `path` at the block device). No file system metadata is involved at all, so its behavior is the most predictable (§12.3).
- The file size is fixed at creation and does not change in operation, so that fdatasync never involves updating the file size (a journal write of metadata).

**Preallocation** (at around 256 GB, the choice of method matters):

| Method | Time to create | Behavior in operation |
|---|---|---|
| `ZeroFill`: actually write zeros (default) | Long (256 GB ÷ write bandwidth; a little over 2 minutes at 2 GB/s) | From the first lap, every write overwrites an extent that has already been written. fdatasync involves no metadata update, and the FUA optimization of O_DIRECT + DSYNC also applies (§12.3) |
| `Fallocate`: fallocate only | Almost instant | The first lap writes to unwritten extents, and converting them goes through the journal, so fdatasync is expensive. From the second lap on, the same as ZeroFill |
| `WriteZeroes`: `FALLOC_FL_WRITE_ZEROES` (Linux 6.17+, also needs support in the FS such as ext4, §12.3) | Short if the device handles write zeroes quickly | Same as ZeroFill |
| block device | Not needed | Always constant |

- `Fallocate` can be selected to shorten creation. macOS uses `F_PREALLOCATE`.
- With every method, nothing outside `[tail, head)`, which the header declares valid, is ever read, so an uninitialized area is never misinterpreted.

### 5.2 Header

```rust
/// 4096 bytes. Encoded/decoded explicitly as little endian; the in-memory representation is never transmuted.
struct Header {
    magic: [u8; 8],            // b"RBUFV2\0\0"
    version: u32,
    header_size: u32,          // 4096
    instance_id: [u8; 16],     // random, set at creation. Detects mixed-up files
    seq: u64,                  // generation of the header. Written to slot = seq % 2
    segment_size: u32,         // S (fixed at creation)
    disk_segments: u32,        // D (fixed at creation)
    runway_segments: u32,      // R
    flags: u32,                // CLEAN_SHUTDOWN, CHECKSUM_PER_RECORD, ...
    head: u64,                 // the persisted write position (a record boundary)
    prev_head: u64,            // where this flush started (= head of the previous header)
    tail: u64,                 // the oldest valid position (monotonically increasing)
    range_crc: u32,            // crc32c of data[prev_head, head)
    reader_count: u32,
    readers: [ReaderSlot; MAX_READERS],   // { name: [u8; 32], committed: u64 } × 64 ≒ 2.5 KiB
    retained: u64,             // bit i: do not overwrite anything after the commit of readers[i] (§9.10)
    header_crc: u32,           // crc32c of everything up to here
}
```

- **Two slots, A/B**: headers are written alternately to slot `seq % 2`. If a header write is cut off and the slot is corrupted, the other slot remains.
- On open, both slots are read, and of those with a correct magic / version / `header_crc`, the one with the largest `seq` is used. The next header is written with `seq + 1`, which overwrites the slot that was not used (the old or corrupted one).
- M is not stored in the header. The amount of memory may change on restart.
- When R changes, one header-only flush is done before any data is written, to settle the tail computed with the new R. With a larger R, a new flush could overwrite a range that a header written with the old R considers valid.

---

## 6. Write path (ingest)

### 6.1 The user writes the ingest loop

The input channel and the ingest loop are not the crate's responsibility. The user writes them as a local task on the ring thread that calls `Ring::append` / `Ring::flush` (example: `examples/local_runtime.rs`).

- **Why**: the kind of channel (tokio mpsc, crossbeam, straight from a socket, ...), the message type, the batch size and the form of backpressure (wait / drop) differ by use case. If the crate decided them, users would have to repack their types into the crate's types. With `append` / `flush` as the boundary, the crate's API stays small.
- **Copies**: the one memcpy into the ring is the minimum cost that cannot be avoided as long as data goes through a channel. The crate makes no other copy.
- **Backpressure**: when the runway is full (`Stall::Durability`), `append` hurries the flush and then waits for it to complete. The ingest loop is stopped meanwhile, so the bounded channel fills up and producers wait. To drop records instead, the user drops them on seeing `Full` from `try_append`.

The typical form:

```rust
let mut batch = Vec::with_capacity(256);
while rx.recv_many(&mut batch, 256).await > 0 {   // recv_many amortizes channel operations and wakes
    for msg in batch.drain(..) {
        ring.append(&msg).await?;                 // waits only when the runway is full
    }
}
ring.shutdown().await?;                           // every producer has been dropped → close
```

### 6.2 Ordering of the flush barrier

`Ring::flush()` covers **`write` at the time of the call** (§7.1). If a producer wants to "send, then flush" and asks for the `flush` from its own thread by another route, the position of the barrier is fixed before the records still in the channel.

If the order matters, the user sends the barrier through the same channel as the data and calls `flush` inside the ingest loop:

```rust
enum Msg { Data(Vec<u8>), Barrier(oneshot::Sender<io::Result<u64>>) }

match msg {
    Msg::Data(buf) => { ring.append(&buf).await?; }
    // Every record sent earlier has been appended. Another task does the waiting, so ingest does not stop
    Msg::Barrier(tx) => { let f = ring.flush(); spawn_local(async move { let _ = tx.send(f.await); }); }
}
```

- If needed, the `Vec`s sent from producer to ring can be returned over a return channel and reused (this avoids cross-thread frees, where the producer allocates and the ring thread frees). This, too, is up to the user.
- **Waking readers**: ingest is outside the crate, so waking a waiting reader is the crate's responsibility. `Written` readers are woken by an append, and `Durable` readers by the completion of a flush. The append side only reads a flag, "is any reader waiting?", once. After the first append has woken the readers, later appends do nothing until a reader waits again (a reader reads everything available when it wakes up). Once the ring is closed or has failed, `ready()` returns `Err(Closed)` for a reader that has read everything, and `Err(Unreachable)` for a reader with unread records that exist only on disk.

### 6.3 Fast path / slow path

```rust
#[inline]
fn try_append(&self, payload: &[u8]) -> Result<u64, Stall> {
    let need = align8(FRAME_HDR + payload.len()) as u64;
    if self.write.get() + need > self.limit.get() {
        self.slow_path(need)?;              // move to another segment, or Stall
    }
    let pos = self.write.get();
    unsafe { self.mem.write_frame(pos, payload) };   // 8B header + memcpy
    self.write.set(pos + need);
    Ok(pos)
}
```

- The end of the segment the writer is in, `seg_end`, is stored explicitly. If it were derived as `seg_end(write)`, the case where a record exactly fills the segment (`write` equals the start of the next segment) could not be told apart from "has entered the next segment". `write == seg_end` means "this segment is used up, but the next one has not been entered yet"; the next append enters it on the slow path.
- `limit = min(seg_end, durable + R·S)` is cached, so the per-record check is a single comparison.
- `slow_path` is called at most a few times per segment:
  1. If the record fits in the current segment (`write + need ≤ seg_end`): return `Stall::Durability` if `write + need > durable + R·S` (and kick a flush immediately)
  2. If it does not fit, check whether the next segment g can be entered, **before moving**:
     - `Stall::Durability` unless `seg_start(g) ≤ durable + R·S` (judged by the position after the move, so that I2 does not break at the moment of the move)
     - `Stall::Lease` unless `leases[g mod M] == 0` (Acquire load)
     - `Stall::Reader` unless `tail(seg_start(g)) ≤ min(pos of the blocking readers, committed of the retained names (§9.10))`
     - If all of them hold, write the end marker at the current position (when `write < seg_end`), set `write = seg_start(g)`, and update `tail` and `mem_low`
     - After the move, `Stall::Durability` if `seg_start(g) + need > durable + R·S`. If the condition for moving were `seg_start(g) + need ≤ durable + R·S`, then with R = 1 and `write == durable` there would be nothing to flush and no progress, ever. By moving first, `durable = seg_start(g)` once everything up to the end marker has been flushed, and the record is certain to fit.
  3. Recompute `limit`
- `limit` is also recomputed when a flush completes (when `durable` advances).
- Reusing a memory slot does not require readers to have finished reading its segment. The contents are durable on disk (§3.4), so a slow reader just switches to cold reads. Only leases, and a blocking reader that is a full lap of the disk behind, can stop the writer.

### 6.4 Waiting on a Stall (lock-free)

| Stall | Waits for | How it is woken |
|---|---|---|
| `Durability` | A flush to complete | The flush driver wakes the local waker while handling the completion |
| `Lease(slot)` | A `SharedSlice` to be dropped on another thread | A list of wakers (`Mutex<Vec<Waker>>`) and `armed` (`AtomicBool`). When `fetch_sub` goes from 1 to 0, the list is taken and every waker in it is woken, but only if `armed.swap(false)` returns true. The writer registers its waker, does `armed.swap(true)`, and checks the number of leases again **after that**, so that no wake is lost. Several tasks can wait in `append`, and any of them can be cancelled, so an `AtomicWaker`, which holds only one waker, is not enough |
| `Reader` | A blocking reader to advance (happens only when it is a full lap of the disk behind) | The reader wakes the local waker when it updates its pos |

During a stall the user's ingest loop is stopped, so the channel fills up and producers wait in `send().await`. This is natural backpressure.
(To drop incoming records instead, the user drops them on seeing `Full` from `try_append`. Escaping by dropping old data is not possible, because of the constraints of memory safety.)

---

## 7. Persistence path (flush)

### 7.1 Triggers

- **Time**: unflushed data must not stay around longer than `flush_interval` (e.g. 5 to 50 ms). This uses a deadline, not a periodic tick, so nothing wakes up while there is no data. The deadline is "the time the first unflushed data arrived + `flush_interval`", and after a flush completes, "the time that flush started + `flush_interval`" (data that arrived during the flush arrived after its start, so the limit still holds).
- **Amount**: once `write − durable ≥ flush_threshold`, flush without waiting for the deadline. With `flush_threshold = 0`, flush every time data arrives (data that arrives while a flush is in flight is combined into the next one, so this becomes a group commit at the speed of the disk).
- **Explicit**: `Ring::flush()` (a barrier). It resolves once `write` at the time of the call has become durable (not at the time the future is first polled).
- **Urgent**: when an append has stopped because the runway is full (`Stall::Durability`), and on shutdown. Flush immediately (except that the final header of a shutdown waits for the commits of named readers; §13).
- **Commit only**: when only the committed position of a reader has changed, the driver does a header-only flush (no data) `flush_interval` after noticing the change. If a data flush comes first, the commit goes into its header. §9.8 describes the notification.
- (Optional) **write-behind**: write out just the data early, without waiting for a flush (§12.2).

### 7.2 The flush driver task

The outline of `RingDriver::run`:

```rust
loop {
    kicked = false;
    commit_wake.arm();                                // call before reading the commits (§9.8)
    match state {
        Failed => return Err(failure),
        Closing if core.clean_shutdown_written() => { finish_close(); return Ok(()) }  // joins the I/O threads
        _ => {}
    }
    if state == Closing && !clean_requested {         // the final header waits for the commits of named readers (§13)
        if commits_settled() || close_deadline <= now { request_clean_shutdown() } else { close_wait = Some(close_deadline) }
    }
    // Read after commits_settled(). Commits only increase, so the values it checked are sure to be in the header
    if refresh_commits() && commit_deadline.is_none() { commit_deadline = Some(now + flush_interval) }
    let pending = write - durable;
    if pending == 0 { deadline = None } else if deadline.is_none() { deadline = Some(now + flush_interval) }
    let due = state == Closing && (pending > 0 || clean_requested)
        || flush_target > durable                                          // urgent, explicit
        || pending > 0 && (pending >= flush_threshold || deadline <= now)  // amount, time
        || commit_deadline <= now;                                         // commit only
    if due && !backoff {
        if let Some(job) = core.prepare_flush() {
            kick_at = u64::MAX;                       // appends do not kick during a flush
            // Waits on a oneshot. Ingest and readers keep running meanwhile, and subscribe requests are served too
            let res = io.submit_flush(job).await;
            match core.complete_flush(res) {          // updates durable, recomputes limit
                Ok(_) => { deadline = Some(now + flush_interval); commit_deadline = None }
                Err(e) if failures > max_flush_retries => { fail(e); return Err(..) }
                Err(_) => retry_at = Some(now + flush_interval),
            }
            waiters.wake_all();                       // stalled appends, barriers, shutdown
            continue;                                 // flush again if more has accumulated (group commit)
        }
    }
    // Set the conditions for the next wake, then wait
    kick_at = if backoff { u64::MAX } else if pending == 0 { durable + 1 } else { durable + flush_threshold };
    // On a subscribe request, create the reader and start the pump task (§9.7)
    wait(kicked || commit_wake.notified() || control.recv()
        || sleep_until(if backoff { retry_at } else { min(deadline, commit_deadline, close_wait) })).await;
}
```

- **The check on the append side is a single comparison**: the driver sets `kick_at` before waiting, and an append wakes the driver only when `write >= kick_at`. It is `durable + 1` when there is no data (so that the first record starts the deadline), `durable + flush_threshold` when there is, and `u64::MAX` during a flush or while waiting to retry. A kick sets `kick_at = u64::MAX`, so there is at most one wake per wait.
- **Barriers / stalls / shutdown** raise `flush_target` or change the state, and then kick. The driver re-evaluates every condition at the top of the loop, so a kick that arrives while it is waiting is not lost.
- **Subscribe requests are served during a flush too**: on a slow disk (one flush takes longer than `flush_interval`), flushes can follow each other without a gap. If requests were served only between flushes, `subscribe` would not return during that time.
- **How waking works**: wakes inside the ring thread do not use `tokio::sync::Notify`. It is used only to notify the driver of commits from other threads (§9.8). The driver's waker is a `Cell<Option<Waker>>` + a `kicked` flag, and tasks waiting for a flush to complete are woken through a waker list inside the ring thread (§7.4).

What `prepare_flush` does:

```
start  = durable
end    = min(write, seg_start(start) + max_flush_bytes)   // max_flush_bytes is a multiple of S
         // cut at write or at a segment boundary → a record boundary either way (I4)
pieces = [start, end) split into "ranges that are contiguous both in memory and on disk"
         // memory wraps every M·S and the disk every D·S. The length is < M·S ≤ D·S, so there are
         // at most 2 cuts → at most 3 pieces (at most 2 if D is a multiple of M, as both wrap at the same place)
header = Header { seq: next_seq, head: end, prev_head: start,
                  tail: max(prev_tail, tail(end)), readers: snapshot of the commits, .. }
inflight_end = Some(end)
```

### 7.3 I/O backend (Phase 1: thread)

```rust
fn flush_thread(storage: impl Storage, mem: Arc<RingMemory>, rx: std::sync::mpsc::Receiver<FlushJob>) {
    let mut hdr_buf = AlignedBuf::new(4096);                // reused
    while let Ok(mut job) = rx.recv() {
        let res = (|| {
            let mut crc = 0u32;
            for p in job.pieces() {                         // at most 3 pieces
                // SAFETY: [durable, inflight_end) is lent out, and the writer does not touch it (I2)
                let src = unsafe { mem.slice(p.mem_off, p.len) };   // refers to ring memory directly (no copy)
                storage.write_at(src, p.disk_off)?;
                crc = crc32c::crc32c_append(crc, src);
            }
            job.header.range_crc = crc;
            job.header.encode_into(&mut hdr_buf);
            storage.write_at(&hdr_buf, slot_offset(job.header.seq))?;
            storage.sync()?;                                 // a single fdatasync
            Ok(job.header.head)
        })();
        let _ = job.done.send(res);                          // wakes the ring thread through a tokio oneshot
    }
}
```

- **`tokio::fs` is not used.** It uses spawn_blocking internally and also copies into an internal buffer.
- **A dedicated thread is used, not `spawn_blocking`.** It can keep the fd, there is no handoff to a thread pool per job, and the processing order is obvious. CPU affinity can be set too.
- The threads for cold reads (`ring-read-N`, `IoConfig::cold_read_threads` of them) are separate from the flush thread, and ReadJobs are handed out through an `Arc<Mutex<std::sync::mpsc::Receiver>>` (§9.4). Only read threads take this Mutex; the ring thread does not. Even when cold reads are using the disk's bandwidth, a flush job does not have to queue behind them.
- I/O is hidden behind per-job traits (they take a job and report its completion), split into `IoBackend` for flushes (FlushJob) and `ColdReads` for cold reads (ReadJob):
  - `ThreadBackend` (flush) and `ReadThreads` (cold read): pwrite / pread / fdatasync. Works on every OS
  - `UringBackend`: Linux only (not implemented; §12.4)
  - For tests: flushes inject crashes and I/O errors at the Storage layer with `SimStorage`. Cold reads use `HeldReads` to hold back completions and run or fail them in any order. `SimBackend`, which would inject flush delays, is not implemented
- `rustix` is used for pwrite / pread / fdatasync / fcntl / sync_file_range. §12.3 covers alignment and the bounce buffer for O_DIRECT.

### 7.4 Why no Mutex is needed

What could be shared, and how each case is solved:

1. **Ring memory (between the writer and the I/O backend)**: ranges are lent out. The I/O backend reads only `[durable, inflight_end)`, and the writer writes only after `write` and in segments it newly enters. By I2 the two never overlap (§8.2). The happens-before relation holds because sending the job (channel) and the completion oneshot are release/acquire.
2. **Header**: the ring thread builds a snapshot as a value and moves it into the job. There is no shared mutable header.
3. **Positions**: `Cell`s on the ring thread. Other threads see `AtomicU64` mirrors, published with Relaxed stores (`RingMonitor`. It is for observation only: it guarantees neither consistency between the values nor safe access to ring memory).
4. **Commits**: updated from any thread with `AtomicU64::fetch_max`; the ring thread does an Acquire load when it takes a snapshot. The driver is notified through `armed` (`AtomicBool`) and a `Notify` (§9.8).
5. **Leases**: counted in one `AtomicU32` per memory slot. Only the ring thread takes them, and any thread returns them (§9.6).
6. **Cold read buffers**: moved into the ReadJob and passed to the I/O backend, and returned with the completion. Two parties never touch one at the same time.

→ **Zero** Mutexes are taken on the append and hot read paths.

A Mutex is used only in these places, all off the hot path:

- When the read threads share the queue of ReadJobs (§7.3)
- For `RingMonitor`'s list of named readers (only when a name is used for the first time, and when `readers()` is called)
- Inside `tokio::sync::Notify`, which is used to notify the driver of commits. Because of `armed`, there is at most one notification each time the driver waits (§9.8)
- For the list of wakers waiting for a lease to be returned. Only an `append` that starts waiting on `Stall::Lease`, and the thread that returns the last lease while `armed`, take it (§6.4)

Wakes inside the ring thread use a hand-written, single-threaded `Cell<Option<Waker>>`.

### 7.5 Keeping flushes short

- **Write only the difference**: the dirty area is one contiguous range. The header is a single 4 KiB write.
- **Cap the size**: one flush covers at most `max_flush_bytes`, so the maximum time of one flush can be estimated (`max_flush_bytes / write bandwidth + time to sync`).
- **Group commit**: whatever accumulates while a flush is in flight is written together in the next one. The number of fsyncs automatically follows the speed of the disk.
- **One fdatasync per flush** (§8.1 explains why it is not two).
- **Fix the file size and preallocate**, so that fdatasync involves no metadata update (§5.1).
- **Use separate queues for flushes and cold reads**, so that a flush does not wait even when there are slow readers.
- On Linux, write-behind, O_DIRECT and io_uring can shorten it further (§12).

### 7.6 SyncMode

```rust
pub enum SyncMode {
    /// Write only. Reaches the page cache if buffered, the device if O_DIRECT.
    /// Survives a process crash but not an OS crash / power loss. Fastest
    None,
    /// fdatasync. The recommended default
    Data,
    /// fsync. F_FULLFSYNC on macOS
    Full,
    /// (Linux) adds RWF_DSYNC to each write. Can be faster than Data on devices where FUA works (§12.3)
    Dsync,
}
```

- If a process crash is all you need to survive, `None` is enough. The page cache outlives the process.
- **Caution on macOS**: `fsync(2)` does not flush the drive's cache. Also, `File::sync_data()` in Rust's std uses `F_FULLFSYNC` on Apple platforms, so it is very slow. Benchmarks on a development Mac can differ from Linux by orders of magnitude. A choice of `F_BARRIERFSYNC` for development could be added.

---

## 8. Crash consistency and recovery

### 8.1 Write order

The steps of flush n:

1. Write data `[h_{n−1}, h_n)`
2. Write header n (to slot `n % 2`, with `prev_head = h_{n−1}` and `range_crc`)
3. fdatasync
4. Report completion to the ring thread, which sets `durable = h_n`

With a single fdatasync, there is no guarantee whether 1 or 2 is persisted first. It is possible that only header n survives and data n is missing; `range_crc` detects this, and recovery falls back to `prev_head`. Up to `h_{n−1}`, the fdatasync of flush n−1 has completed (only one flush is in flight, by I5), so the fallback is safe.
(With two syncs, data → fdatasync → header → fdatasync, `range_crc` would not be needed, but the number of fsyncs would double. On Linux, DSYNC writes can sometimes achieve the same order cheaply; §12.3.)

### 8.2 What the runway guarantees

**Claim 1 (crash consistency, an argument about D)**: no matter when a crash happens, the range `[tail(h), h)` that a header on disk which may be chosen (n or n−1) declares valid has not been overwritten by a flush.

Sketch of the proof:

- Flush n writes `[h_{n−1}, h_n)`, and by I2 `h_n − h_{n−1} ≤ R·S`. So it touches only logical segments `k .. k+R` (`k = seg(h_{n−1})`).
- The old data at the same place on disk is logical segments `k−D .. k+R−D = k−H−1`.
- The valid range of header n−1, on the other hand, starts at segment `k−H`. So the two do not overlap.
- `[seg_start(k), h_{n−1})` in segment k is not touched (buffered writes are byte-granular, so they do not touch it at all. With O_DIRECT, where the write is rounded down to a block boundary, the same contents are written again, so nothing is destroyed; §12.3).
- For header n, `h_n ≥ h_{n−1}`, so its valid range is even newer and the same argument holds.

**Claim 2 (memory safety, an argument about M)**: when the writer enters logical segment j, the slow path has checked that `durable ≥ seg_start(j) − R·S`, so the range in flight lies within logical segments `j−R` and later. The segment that collides with j in memory is `j−M`, which is not among them because `M > R`.

**Claim 3 (cold read)**: §9.4.

### 8.3 Recovery steps

1. Read both slots, and of those with a correct magic / version / `header_crc`, use the one with the largest `seq` (if there is none, treat the file as new or return an error).
2. Read data `[prev_head, head)` and verify `range_crc`. On a mismatch, set `head = prev_head` (and report the lost part in logs and metrics).
   - The verification is not skipped even if the `CLEAN_SHUTDOWN` flag is set. It reads at most R·S, so skipping it gains little. If the flag were set in the same flush as data, the single sync could leave only the header with the flag. To skip the verification, the flag has to be set in a header-only flush (§13).
   - The verification uses a temporary buffer, not ring memory. It works even if M is reduced to the previous R or less on restart.
   - If `head − prev_head` exceeds `R·S` for the R recorded in the header, the header is considered corrupted.
   - If the CRC matches and `CLEAN_SHUTDOWN` is not set, `[prev_head, head)` and the header are written again with the same contents and synced (if this fails, open returns an error). If a sync failed in the previous process, this range may exist only in the page cache, and Linux treats it as clean, so it would never be written to disk. Being readable does not mean being durable, so it is rewritten and persisted before it is trusted. Only the range of the last flush needs rewriting: a failed flush advances neither `durable` nor `seq`, so everything before that range has been synced successfully (§13).
3. Set `tail = min(header.tail, head)` (`tail_floor` uses this value too).
4. Load `[last_seg_start(head), head)`, the part of the segment containing the byte just before `head`, into its memory slot, and set `mem_valid_low = max(tail, last_seg_start(head))`.
   - If `head` is a segment boundary, this loads the whole previous segment. Shutdown needs it to tell whether there is only padding after a commit (§13).
   - The writer continues appending to this segment, so it is always loaded. The contents must also be in memory when O_DIRECT rewrites a block (§12.3).
   - Option `warm_segments = W`: also load the W segments before it (`W ≤ M − 1`) and lower `mem_valid_low` accordingly. Readers can then be hot right after a restart.
   - **The whole 256 GB is not read.** Older data is read when a cold read needs it.
5. Set `write = durable = head` and `next_seq = seq of the chosen header + 1`.
6. Restore the committed position of each reader as `min(committed, head)` (when `head` goes back to `prev_head`, committed can be ahead of it). A position older than `tail` is not raised. If it were, uncommitted records that have been overwritten would cause neither `NotFound` nor `Lagged`, and the loss would go unnoticed (§9.8).

Recovery takes roughly `(max_flush_bytes + (W + 1)·S) / read bandwidth + rewriting the last flush (a write of max_flush_bytes and one sync)`, which does not depend on the disk capacity D·S.

After a fallback (to `prev_head`), one header-only flush (header n+1, `head = prev_head`) is done before any data is written. Header n is still the newest valid header on disk, so writing data right away would be dangerous. If there is another crash while new data is being written to `[prev_head, head_n)`, torn writes mix old and new data sector by sector. As a result, the contents of the range can happen to match exactly what they were when header n was written (for example, the record body that made it to disk last time, plus an end marker with the same bytes that made it in the new flush). Then the `range_crc` of header n matches, a record that was already discarded comes back, and head goes past the writer's position (found by `crash_sim`). If header n+1 is persisted first, any later crash uses header n+1 or newer, so header n is never used.

### 8.4 Per-record CRC (option)

For detecting bit rot, or for salvaging individual records after `prev_head` when `range_crc` does not match. The logical position is mixed into the initial value of the CRC, so leftovers from an earlier lap are not mistaken for valid records. It also adds a second line of defense for cold reads (§9.4). It makes the hot path more expensive, so it is off by default.

---

## 9. Read path

### 9.1 Reader state

```rust
pub struct Reader {                  // !Send (ring thread only)
    inner: Rc<Inner>,
    pos: Rc<Cell<u64>>,              // shared with the writer only if Blocking (the writer holds a Weak)
    kind: ReaderKind,                // Lossy | Blocking
    visibility: Visibility,          // Written | Durable
    lag_policy: LagPolicy,           // Lossy only (§9.9)
    commit: Option<Claim>,           // Some only if named (§9.8)
    cold: Option<ColdCursor>,        // Some only during cold reads (§9.4)
}
```

- `pos` is a `Cell` on the ring thread, so synchronizing with the writer or other readers needs neither locks nor atomics.
- A named reader mirrors `pos` to an `AtomicU64` (Relaxed) each time it changes. It can be observed through `RingMonitor::readers()` (for lag metrics).
- A `RefCell` borrow is never held across an await. `Waker::wake` only schedules the task and does not run it synchronously, so there is no re-entrancy.

### 9.2 Kind and visibility

| | Behavior |
|---|---|
| `ReaderKind::Lossy` (default) | Does not stop the writer. Once `pos < tail`, the next read returns `Err(Lagged { skipped_bytes })` and moves to the position given by `LagPolicy` (by default, a segment boundary some slack ahead of the tail; §9.9). A segment boundary is a record boundary, so the reader can resynchronize there. Merely falling out of the memory window does not cause Lagged; the reader switches to cold reads |
| `ReaderKind::Blocking` | The writer does not advance the tail past this reader's pos (queue semantics). The writer stops only when this reader is a full lap of the disk behind (about H·S); the reader never holds on to the memory window. One blocking reader + persisted commits make a "persistent queue" |
| `Visibility::Written` | Can read up to `write`. Latency is low, but downstream may see data that a crash then loses |
| `Visibility::Durable` | Can read up to `durable`. Whatever was passed downstream is certain to exist after recovery. Woken when a flush completes |

### 9.3 Hot and cold reads

```
 mem_low ≤ pos           → hot:  read from memory with zero copies
 tail ≤ pos < mem_low    → cold: read from disk in chunks (§9.4)
 pos < tail              → Lossy: Lagged (to the position of LagPolicy, §9.9) / Blocking: cannot happen, by I3
```

- The decision takes 1 or 2 comparisons per read. `mem_low` and `tail` change only when the writer moves to another segment.
- The API is the same for hot and cold (§9.5). The frame format is the same too, so the parsing code is shared.

### 9.4 Cold read

**Unit of reading**

- chunk = one whole segment. It is read from the start even if the reader's position is in the middle of the segment. Records never cross a segment boundary, so a chunk is self-contained.
- `[tail, mem_low)` consists only of complete, durable segments (§3.4), so everything in a chunk is valid records and an end marker.
- (Option, not implemented) If S is large, a segment could be split into `cold_chunk`s (< S). A record cut off at the end of a chunk is read again in the next chunk, from (the block containing) its start. This requires `cold_chunk ≥ maximum record length + block size`.

**Readahead and bandwidth**

- Each reader keeps `cold_readahead` chunks in flight. Reads are sequential, so it is easy to use the disk's full bandwidth.
- Only segments before `mem_low` at the time of issue may be issued. `mem_low` is monotonically increasing, so an issued segment stays "complete and durable" until the read completes. Anything from `mem_low` on can be read from memory, so it needs no cold read either.
- For a Lossy reader, a segment c with `seg_start(c) < tail_after(cold_guard_segments)` at the time of issue is not issued, because the tail is likely to pass it before the read completes and it would be discarded. `tail_after(k) = max(tail_floor, start of the segment the writer is in + k·S − H·S)` (saturating) is the tail once the writer has advanced k more segments. After the first lap it equals `tail + k·S`. Before the first lap, or right after reopening with a smaller R, the tail does not move yet, so the value is smaller than that and grows one segment at a time before the tail starts to move. Instead of issuing the read, the reader is treated as `Lagged` right then and moves to the position given by `LagPolicy` (§9.9). This does not apply to Blocking readers (the tail does not pass them, by I3).
- The total number in flight is capped by `cold_max_inflight`, so that cold reads do not eat up the bandwidth for flushes. While some reader is waiting for a free slot, readers that already have chunks in flight do not issue more (otherwise they would fill each freed slot at once and starve the waiting reader).
- If several readers cold-read the same segment, a `ColdCache` (segment → `Weak<ColdChunk>`) could share the result (option).

**Buffers and handover**

```rust
struct ReadJob {
    disk_off: u64,
    buf: Box<[u8]>,                                   // taken from the pool (S bytes). Moved to the read thread
    done: oneshot::Sender<io::Result<Box<[u8]>>>,     // on success, the buffer comes back with it
}

struct ColdCursor {
    inflight: VecDeque<Inflight>,                     // consumed in segment order (not completion order)
    next_issue: u64,                                  // start of the next segment to issue (logical position)
    current: Option<Arc<ColdChunk>>,                  // the chunk being parsed. A SharedSlice can hold it too
    ..
}

struct ColdChunk { seg: u64, buf: Box<[u8]>, pool: Arc<BufPool> }   // returns the buffer to the pool on drop
```

- Buffers have a fixed size (S) and are reused through a pool (`BufPool`). A chunk is shared with cold `SharedSlice`s (§9.6) through an `Arc`, so any thread may drop the last reference. The pool is therefore a lock-free queue (`crossbeam-queue::ArrayQueue`), which keeps up to `cold_max_inflight` free buffers. Any beyond that are freed.
- Nothing ever waits for the pool (if it is empty, a new buffer is allocated). It is therefore not tested with loom.
- Buffer alignment comes with O_DIRECT (Step 7).
- Handling a completion (ring thread):
  1. **The I6 check**: unless `seg_start(chunk.start) ≥ tail`, discard the chunk and the readahead after it. A Lossy reader returns `Lagged` and starts reading again from the position given by `LagPolicy` (§9.9).
  2. If the check passes, the reader parses the chunk.
- Once a chunk has passed the check, its contents never change (it has its own buffer), so it can be read to the end even if the tail passes it later.

**Returning to hot**

- When reading through the chunks reaches `pos ≥ mem_low`, the reader switches to hot and discards the extra readahead.
- `mem_low` keeps advancing too, so a reader catches up to hot only if the cold read bandwidth and the downstream processing speed exceed the write rate. A Lossy reader that cannot catch up eventually becomes Lagged.

**Correctness (I6)**

- The only thing that overwrites the place of segment c on disk is a flush of logical segment `c + D`.
- That flush is issued only after the writer has entered segment `c + D`. At that point `tail ≥ seg_start(c + D) − H·S = (c + 1 + R)·S > c·S`.
- The tail is monotonically increasing, and updating the tail, issuing flushes and handling cold read completions all happen in sequence on the ring thread.
- So if `tail ≤ c·S` when the completion is handled, no write that overwrites c has been issued up to then. The read has already finished, so the data it read did not race with an overwrite.
- A chunk that fails the check may be torn, so none of its contents are used. Enabling the per-record CRC (§8.4) adds a second line of defense.
- For a Blocking reader the tail does not pass it, by I3, so this check always passes.

**The page cache**

- With buffered I/O (Phase 1), recently flushed data is often still in the page cache, so cold reads are fast. In exchange, scanning a lot of old data pollutes the page cache.
- With O_DIRECT every read goes to the device, but the page cache is not polluted, and DMA goes straight into the buffer, so there is no copy either (§12.3).

### 9.5 Local reader API (on the ring thread)

```rust
impl Ring {
    pub fn reader(&self, opts: ReaderOptions) -> io::Result<Reader>;
}

impl Reader {                                    // !Send
    /// Waits until there is data to read (registers a local waker). If cold, also waits for a chunk to complete
    pub async fn ready(&mut self) -> Result<(), ReadError>;

    /// A zero-copy borrow. The closure is synchronous, so it cannot await.
    /// Appending inside the closure panics
    pub fn read_with<R>(&mut self, f: impl FnOnce(Record<'_>) -> R) -> Result<Option<R>, ReadError>;

    /// Processes records together until their payloads add up to max_bytes (at least 1 record)
    pub fn read_batch_with(&mut self, max_bytes: usize, f: impl FnMut(Record<'_>)) -> Result<usize, ReadError>;

    /// A slice that can be passed to another thread with zero copies (consecutive records in one segment; at least 1)
    pub fn next_shared(&mut self, max_bytes: usize) -> Result<Option<SharedSlice>, ReadError>;

    pub fn position(&self) -> u64;
    pub fn seek(&mut self, pos: u64) -> Result<(), ReadError>;    // record boundaries only (such as a commit value)
    pub fn commit_handle(&self) -> Option<CommitHandle>;          // Some only if named. Send + Clone
}

pub struct Record<'a> { pub pos: u64, pub data: &'a [u8] }
impl Record<'_> { pub fn next_pos(&self) -> u64; }               // use this value to commit
```

- The main `ReadError`s: `Lagged { skipped_bytes }` (Lossy only), `Io` (a cold read failed even after retries), `Closed` (the ring is closed and everything has been read), `Unreachable { pos }` (the ring is closed, and records from `pos` on, which exist only on disk, were left unread).
- `read_with` borrows from memory if hot, and from the chunk held by the reader if cold. The caller sees no difference.
- Why there is no API that returns a `&[u8]`: the borrow could be held across an await, and if the writer reused the segment meanwhile, the data would be corrupted. The closure form confines the borrow to a synchronous section.

### 9.6 Passing data to other runtimes

| Method | Copies | Effect on the writer | Good for |
|---|---|---|---|
| Copy into a buffer inside `read_batch_with` and send it over a channel | 1 | None | Small records, slow downstream, Lossy |
| Send a `SharedSlice` (hot: with a lease) over a channel | 0 | While the lease is held, reuse of that memory slot has to wait | Large data, high throughput |
| Send a `SharedSlice` (cold: shares the read buffer) over a channel | 0 (no copy after disk → buffer) | None (the buffer is independent of ring memory) | A slow reader catching up |
| Process it locally (light work only) | 0 | None | Filtering, routing |

```rust
pub struct SharedSlice {            // Send + Sync. Stays valid after the ring is closed
    backing: Backing,
    off: usize,                     // offset of start within the backing
    start: u64,                     // logical positions (in the same segment, at record boundaries)
    end: u64,
}
enum Backing {
    Hot { mem: Arc<RingMemory>, _lease: Lease },   // holds a lease on the memory slot
    Cold(Arc<ColdChunk>),                          // only shares the buffer
}
impl SharedSlice {
    pub fn records(&self) -> impl Iterator<Item = Record<'_>>;
    pub fn start_pos(&self) -> u64;
    pub fn end_pos(&self) -> u64;   // for commits
}

struct Lease { leases: Arc<Leases>, slot: usize }
impl Drop for Lease {
    fn drop(&mut self) {
        if self.leases.counts[self.slot].fetch_sub(1, Ordering::Release) == 1 {
            self.leases.wake_waiting();     // takes no lock unless armed (§6.4)
        }
    }
}
```

- The ring thread takes a lease once per slice (`fetch_add`, Relaxed), so the cost is amortized over the batch. Only one lease count per memory slot (M of them) is needed.
- The writer checks `counts[slot].load(Acquire) == 0` **only when it enters a segment**. Within the same segment, leased bytes are always before `write` and are not rewritten until the slot is reused.
- Release / Acquire establishes the happens-before relation "the consumer's read → the writer's overwrite".
- `next_shared` returns a hot slice if the data is in the memory window, and a cold one during cold reads. As with `read_with`, the caller does not see the switch between hot and cold.
- Do not hold hot leases for long. Whatever the kind of reader (even Lossy), the memory slot cannot be reused while the lease is held, and the writer eventually stops. Downstream should drop the slice as soon as it is done, and copy the data if it wants to keep it for long. (Not implemented) Turn the time leases are held into a metric.
- A cold `SharedSlice` does not affect the writer. However, even a small slice holds a buffer of one whole segment, and `cold_max_inflight` does not limit the number of chunks being held.

### 9.7 Remote reader (pump pattern)

```rust
// Called on a RingHandle (Send), created with `Ring::handle()`
let mut sub = handle.subscribe(SubscribeOptions {
    reader: ReaderOptions {
        name: Some("indexer".into()),
        kind: ReaderKind::Lossy,
        visibility: Visibility::Durable,
        start: StartAt::Committed,
        lag_policy: LagPolicy::Oldest { slack_segments: 32 },    // Lossy only (§9.9)
        ..Default::default()
    },
    delivery: Delivery::Copy,                                    // the default. Shared does not copy
    max_batch_bytes: 256 << 10,
    capacity: 4,                                                 // number of Events buffered between pump and consumer
}).await?;

// Runs on any runtime
while let Some(ev) = sub.recv().await {
    match ev {
        Event::Data(batch) => {
            for r in batch.records() { /* CPU-heavy work */ }
            sub.commit(batch.end_pos());
        }
        Event::Lagged { skipped_bytes } => { /* ... */ }
        Event::Error(e) => { /* the subscription ends after this */ }
    }
}
```

- `Delivery` selects how data is delivered. Either way, a `Batch` is read with `records()` / `end_pos()`.
  - `Copy` (default): the pump copies records into a `Batch`. The batch does not affect the ring.
  - `Shared`: the pump sends the `SharedSlice` from `next_shared` as is. A batch contains only records of one segment. **A slow consumer can stop the writer even if the reader is Lossy**, because a batch of records in memory, including one still waiting in the channel, prevents its memory slot from being reused until it is dropped (§9.6). Drop it before waiting for the next batch. Dropping the subscription releases them too. A batch read from disk does not stop the writer.
- The stream ends with `None` and no error only when the ring has closed and every record has been delivered. If undelivered records remain on disk, `Event::Error(ReadError::Unreachable)` is sent before it ends.
- Internally: a registration request goes to the ring thread over the control channel → a pump task is started on the ring thread with `spawn_local` → `Event`s flow through a bounded mpsc. When downstream is backed up, the pump stops in an await. A Lossy reader then falls back to cold, and becomes `Lagged` once it is a full lap of the disk behind. With Blocking, the writer stops when the reader is a full lap of the disk behind.
- (Not implemented) `handle.spawn_local(|ctx| async move { .. })`, to start a local reader from outside (the closure is Send, the future it creates may be !Send; the same form as `tokio_util::task::LocalPoolHandle::spawn_pinned`).

### 9.8 Persisting read positions

- `CommitHandle::commit(pos)` does `fetch_max(pos, Release)` on an `AtomicU64` per name, and notifies the driver if the value advanced. It can be called from any thread.
- Commit values are part of the header snapshot taken at a flush. If a commit changed, a header-only flush is done even without data.
- After recovery, `StartAt::Committed` resumes from the committed position (at-least-once). If it is older than the memory window, reading starts with cold reads. If it is older than the tail, a Lossy reader becomes `Lagged`, and creating a Blocking reader fails (`NotFound`).
  - This can happen to a Blocking reader too. Without `retain_uncommitted` (§9.10), what holds back the tail is the reader's read position, not its commit.
  - `NotFound` can occur even when no record was lost (when there is only padding after the commit and the tail is right after that padding). An overwritten segment cannot be read, so the two cases cannot be told apart.
  - `NotFound` persists across restarts. To read what is left, create the reader again under the same name with `StartAt::Oldest`. Once that reader commits, `StartAt::Committed` works again from then on.
- The mapping of reader names to slots is stored in the header (up to `MAX_READERS`).
- To keep records after the commit position from being overwritten, use `retain_uncommitted` (§9.10).

**Notifying the driver**

- At the top of its loop, the driver does `armed.swap(true, AcqRel)` and then reads `handles` (the number of live `CommitHandle`s) and `committed`.
- A commit, or dropping the last handle, updates the value, then does `armed.swap(false, AcqRel)`, and calls `Notify::notify_one` only if that returned true. Later commits can skip the notification until the driver waits again.
- Two properties must hold:
  1. **Nothing is lost**: even if a commit or the drop of the last handle coincides with the driver starting to wait, the driver either reads the updated value or is woken by the notification.
  2. **The last commit is in the header**: if `commits_settled()` returned true, the `refresh_commits()` after it always reads the commits that result was based on (if it was based on handles reaching 0, it reads every commit made before the drops).
- **Why the driver also uses a swap, not a store**: the order between a store (Release) and a later load (Acquire) is not guaranteed. With a store, the driver can read the old value while the commit side reads the old value of `armed` (false) and does not notify. An earlier implementation did this, and loom confirmed the lost wake (a deadlock). With a swap, if the commit side's swap comes first, the driver reads its value and synchronizes with it, so it sees the updated value. If the driver's swap comes first, the first commit-side swap after it reads true and notifies.
- **Verification**: `src/tests/loom_commit.rs` checks the production `CommitHandle` / `CommitSlot` / `CommitWake` with loom. The test reproduces the driver's order, "`arm` → read the values → wait". `RingDriver::run` itself is not checked, so `src/tests/shutdown.rs` (also run under Miri) covers the order in which `commits_settled()` is called before `refresh_commits()`.

### 9.9 Where to resume after Lagged (LagPolicy)

```rust
pub enum LagPolicy {
    /// Resumes at the segment boundary slack_segments ahead of the tail (capped at mem_low). Default
    Oldest { slack_segments: u32 },
    /// Resumes at mem_low (hot reads)
    Hot,
    /// Resumes at write (reads only records written from then on)
    Latest,
}
```

- An option for Lossy readers only (`ReaderOptions::lag_policy`). Blocking readers never become Lagged, so they do not use it.
- `skipped_bytes` is the length from the old `pos` to the resume position. It includes the slack, so downstream knows exactly which range was skipped: `[old pos, old pos + skipped_bytes)`.

**Premise: the policy does not change how much is lost**

- As long as a reader's processing rate `Rd < W`, the write rate, about `(W − Rd) × time` of data is lost under any policy.
- A policy only decides **which part is skipped** (small gaps often, or large gaps rarely) and how efficient reading is.
- If no loss is acceptable, use a Blocking reader rather than a policy (§9.2).

**Why not resume exactly at the tail**

- The segment right after the tail drops out of the history as soon as the writer enters its next segment. That takes about `S / W` (e.g. about 1 ms for S = 1 MiB and W = 1 GB/s).
- If a cold read takes longer than that (including queueing), chunks issued near the tail fail the I6 check (§9.4) on completion. Each time, the reader becomes Lagged and issues reads from the tail again, so it keeps issuing and discarding without reading a single record (livelock). It wastes disk bandwidth, readahead included.
- Moving the resume position ahead of the tail, and not issuing cold reads near the tail at all (`cold_guard_segments`, §9.4), avoids this by construction.

**The policies**

| Policy | Resumes at | Shape of the gaps | Good for |
|---|---|---|---|
| `Oldest { slack_segments }` (default) | `min(tail_after(max(slack_segments, cold_guard_segments)), mem_low)` (`tail_after` is defined in §9.4. After the first lap it is a distance from the tail) | Medium gaps now and then | Keeping as much data as possible, such as archiving or uploading elsewhere |
| `Hot` | `mem_low` | A gap of about `H·S`, rarely | When cold read bandwidth is the bottleneck. Hot reads need no disk I/O, so the reader may be able to catch up |
| `Latest` | `write` | A whole lap | When freshness matters, such as monitoring |

- A guide for the slack of `Oldest`: `slack_segments·S ≫ cold read time (p99) × W + cold_readahead·S`. A larger slack extends the time from resuming to the next Lagged (about `slack_segments·S / (W − Rd)`), but makes each gap larger.
- `Hot` / `Latest` do not help if the bottleneck is downstream (`Rd` itself). The reader falls behind again and skips nearly a whole lap at once, about every `H·S / (W − Rd)`.
- `StartAt::Oldest` of a Lossy reader also starts from `min(tail_after(cold_guard_segments), mem_low)`, so that it does not become Lagged right after creation. A Blocking reader starts from `tail`.

### 9.10 Protecting uncommitted records (`retain_uncommitted`)

A Blocking reader holds back the tail only while the reader is alive, and based on its read position (`pos`). So records that were read but not committed, or that are still in the channel of a subscription, can be overwritten. Between a restart and the next subscribe, nothing holds back the tail. With `ReaderOptions::retain_uncommitted` set to true, **the writer does not overwrite records after the commit position of that name**. The option guarantees at-least-once even across a full lap of lag and across restarts.

**Behavior**

- It can be used only with a named Blocking reader (anything else is `InvalidInput`). The default is false. The writer stops if the consumer does not commit, so it has to be chosen explicitly.
- "`committed ≥ tail(g·S)` for every retained name" is added to the conditions for the writer to enter segment g (I3). If it does not hold, the writer waits on `Stall::Reader`.
- **The protection does not depend on the lifetime of the reader.** It continues after the reader is dropped and after a restart. After a restart it is in effect before anyone subscribes.
- **Release**: create a reader with the same name and `retain_uncommitted` set to false (of any kind; it may be dropped right away). If a consumer is retired without releasing it, the writer stops for good after a full lap.
- **Start position**: creating a retaining reader advances committed to its start position (`fetch_max`). Starting further on with `Oldest` / `Latest` means choosing not to read what comes before. Without this, an old commit would keep stopping the writer although there is nothing to read. The same goes for creating a reader again with `Oldest` after `NotFound`.
- **Commit interval**: the consumer must commit in units well below a full lap (about `H·S`). If it batches more than that, with no time limit either, the writer waits for a commit and the consumer for the next record, which is a deadlock.

**Crashes**

- The driver does not await between `refresh_commits()` and `prepare_flush()`. So committed in the header is at least the committed that allowed the writer to advance to the current tail. The tail in the header is at or before the writer's tail (§3.4), so for a retained name, **`tail ≤ committed` holds in every header**. By Claim 1 in §8.2, `[tail, head)` has not been overwritten.
- When recovery goes back to `prev_head`, both tail and committed are limited to `head`, so this relation still holds.
- The exception is reopening with a larger R. H decreases, so the tail can pass committed. Nothing has been overwritten yet, so open fails with `InvalidInput` and does not change the header in the file. Open with the original R, advance the commit, or release the protection before changing R.

**Persistence**

- A bitmap of retained names (`retained: u64`, bit i = `readers[i]`) follows `readers` in the header. This area has always been written as 0 until now. **An existing file therefore reads as "nothing is retained"**, so the version does not change.
- Opening and writing the file with an older version of the crate resets the bitmap to 0, and the protection is lost.
- When the setting changes, a header-only flush is done after `flush_interval`, just as when only a commit has changed. If a data flush comes first, the setting goes with it. If a crash happens before either, the setting is lost, but nothing has been overwritten meanwhile either (overwriting requires a flush, and that flush would carry the setting).

**Releasing a stall**

- Commits arrive from any thread. The existing notification (§9.8) wakes the driver, which, after `arm`, checks whether every reader and commit has advanced to the position being waited for, and if so wakes the writer. The order "`arm`, then read the values" is the same as for persisting commits, so nothing is lost, for the same reason.
- A reader's `pos` advances on the ring thread, so it wakes the writer **only when it passes** the position being waited for. While the writer waits for a commit, the reader keeps reading beyond that position; waking the writer whenever `pos` is ahead would make it retry in vain for every record read.

---

## 10. Summary of synchronization

| Data | Written by | Read by | Mechanism |
|---|---|---|---|
| Ring memory | ring thread | ring thread (reader), I/O backend, holders of a SharedSlice (hot) | raw ptr + range invariants |
| write / tail / mem_low / durable / inflight_end / limit | ring thread | ring thread | `Cell<u64>` |
| write / durable / tail / mem_low / pos of named readers (mirrors for observation) | ring thread | any | `AtomicU64` (Relaxed) |
| reader pos | ring thread | ring thread | `Cell<u64>` |
| List of named readers (for observation) | ring thread | any | `Mutex` (only when a name is used for the first time, and in `readers()`) |
| reader committed | any thread | ring thread (snapshot), any (for observation) | `AtomicU64::fetch_max` (Release) / load (Acquire; Relaxed for observation) |
| Number of live `CommitHandle`s | any thread | ring thread | `AtomicUsize` |
| Commit notification | any thread | ring thread | `AtomicBool` (`armed`) + `tokio::sync::Notify` (§9.8) |
| Leases of memory slots | ring thread (+1), any thread (−1) | ring thread | `AtomicU32` (Relaxed to take, Release to return, Acquire to check) |
| Notification of returned leases | any thread (the one that returned the last lease) | ring thread (`append`) | `AtomicBool` (`armed`) + `Mutex<Vec<Waker>>` (§6.4) |
| FlushJob / header snapshot | ring thread | I/O backend | move (`std::sync::mpsc`) |
| ReadJob / cold read buffers | ring thread ⇄ read thread | ring thread (reader), holders of a cold SharedSlice | move (the job and a oneshot). After completion, shared with consumers as `Arc<ColdChunk>` |
| Queue of ReadJobs | ring thread | read thread | `std::sync::mpsc` (the read threads share the receiver through a `Mutex`) |
| Buffer pool | any thread (drop of a `ColdChunk`) | ring thread | `crossbeam-queue::ArrayQueue` |
| Completion of flushes / cold reads | I/O backend | ring thread | `tokio::sync::oneshot` |
| subscribe requests | any thread | ring thread | `tokio::sync::mpsc` (unbounded). The reply is a `oneshot` |
| Events of a subscription | ring thread (pump) | consumer | `tokio::sync::mpsc` (bounded) |
| Input | producer | ring thread | the user's channel (§6.1) |
| Wakes inside the ring thread | ring thread | ring thread | `Cell<Option<Waker>>`, waker list |

Who verifies what:

- **loom**: protocols built by hand from atomics. These are the commit notification (L1) and the leases (6b). The lease tests use the real `Leases` / `Lease` and model ring memory with loom's `UnsafeCell`. The buffer pool uses `ArrayQueue` as is and nothing waits for it, so it is not covered.
- **Miri / TSan**: run the real code, threads included. The main target is lending out ring memory (flushes, `SharedSlice`).
- **Not covered by loom**: the mirrors for observation (they do not guarantee consistency between values), places that leave synchronization to std / tokio (`Mutex`, channels, `oneshot`, lending for flushes), and wakes that stay inside the ring thread.

(Not implemented) Whether to avoid false sharing with `CachePadded` will be decided after measuring.

---

## 11. Performance techniques

- **Hot path**: mostly the check for free space + the 8B header write + the memcpy. Beyond that, there is only the check whether to wake the driver and readers, and one Relaxed store to the mirror for observation. It uses no atomic RMW and no lock. The CRC is computed only with `ChecksumMode::PerRecord`.
- **Batching**: the user's ingest loop receives in batches with `recv_many` (§6.1). Only the first append after a reader starts waiting wakes it (§6.2).
- **Slow path per segment**: leases, blocking readers, the tail and mem_low are checked and updated only when entering a segment.
- **Position arithmetic**: the position in memory takes just a mask (M is a power of two). The modulo for the position on disk is computed once per unit of I/O.
- **Prefault, huge pages, preallocation**: memory is prefaulted with huge pages, and the file is preallocated to its final size.
- **Incremental flush**: capped in size, and combined by group commit.
- **Copies**: with buffered I/O, pwrite makes one copy from user space to the page cache, but on the I/O thread, so it does not burden the ring thread. With O_DIRECT this copy disappears too (§12.3).
- **Cold reads kept apart**: the I/O of slow readers uses a separate queue from flushes, and its concurrency is capped. It does not affect the writer's hot path.
- **Passing data downstream**: zero copies (SharedSlice), or one.
- **Fairness**: besides tokio's coop budget (mpsc's recv takes part in it), `yield_now` in the middle of large batches keeps readers and the flush driver from starving. Pinning the ring thread to a CPU core reduces jitter.
- **Scaling**: if one ring thread is no longer enough, shard the ring (several threads and files). Order is guaranteed only within a shard.
- **Allocator**: if the producer often allocates and the ring thread frees, use something like mimalloc, or return the buffers and reuse them.

---

## 12. I/O optimizations for Linux (sync_file_range / O_DIRECT / io_uring)

Production runs on Linux, so the I/O backend is optimized step by step. All of these are changes behind `IoBackend`; the ring thread's hot path (§6.3) and the invariants on positions (§3.5) do not change. Only the rounding of FlushJob ranges (O_DIRECT) and the way I/O is issued change. The required kernel version is given for each feature.

### 12.1 Starting point: the problems of buffered pwrite + fdatasync

The Phase 1 setup (§7.3) works on every OS, but with files of around 256 GB these points start to matter:

| Problem | Details |
|---|---|
| Copying | pwrite copies once from user space to the page cache. It happens on the I/O thread, but uses twice the memory bandwidth |
| Data held twice in the page cache | Written data also stays in the page cache. The kernel holds the same data as the memory window, and as the whole file (256 GB) streams through, it evicts cache used for other purposes |
| Bursts of writeback | Dirty pages are written together at fdatasync, so flush latency is proportional to the amount of dirty data. With `SyncMode::None`, dirty pages pile up to the kernel's threshold, and the writing side may be stopped by throttling |
| Cold reads | Recent data hits the page cache and is fast, but scanning a lot of old data pollutes the page cache |

The three options below (12.2 to 12.4) can be chosen independently. §12.5 gives the recommended combination and the order of introduction.

### 12.2 sync_file_range: controlling writeback with buffered I/O

`sync_file_range(fd, offset, nbytes, flags)` starts writeback of the dirty pages in the given range, or waits for it to complete.

- **It does not guarantee durability**: it flushes neither metadata nor the device's write cache (the man page calls it "extremely dangerous"). It is not a replacement for fdatasync but a tool to **make writeback happen earlier**.
- Flags: `SYNC_FILE_RANGE_WRITE` starts writeback of dirty pages not yet under writeback, and basically returns without waiting (it can block if the device's request queue is full, so it is called from the I/O thread). `SYNC_FILE_RANGE_WAIT_BEFORE` / `WAIT_AFTER` wait for writeback to complete.
- It is pointless with O_DIRECT, which does not use the page cache.

Where to use it:

1. **write-behind (writing out early)**: write out accumulated data little by little, without waiting for a flush.
   - Add a position `written` (`durable ≤ written ≤ write`), and once `write − written ≥ write_behind_bytes`, ask the I/O thread for a pwrite of `[written, x)` + `SYNC_FILE_RANGE_WRITE`. No header is written and nothing is synced. It goes through the same queue as flushes, in order, so I5 still holds.
   - The flush itself then only writes the remaining data and the header, and does the fdatasync. Less data has yet to reach the device at fdatasync, so latency is steadier. This is the same idea as RocksDB's `bytes_per_sync`.
   - The range written early is part of `[durable, write)`. Memory safety (I2) and crash consistency (the argument in §8.2 uses only the fact that "a range inside the runway is written") hold as they are. `range_crc` is computed over the whole of `[prev_head, head)` (the data is still in memory).
   - write-behind also works with O_DIRECT. There the data reaches the device at the write itself, so sync_file_range is not needed.
2. **Limiting dirty pages with `SyncMode::None`**: there is no fsync, but starting writeback early with `SYNC_FILE_RANGE_WRITE` prevents dirty pages from piling up and causing throttling.
3. **Releasing the page cache**: issue `posix_fadvise(POSIX_FADV_DONTNEED)` on ranges that have been durable for long enough (e.g. older than the memory window) to drop clean pages and keep page cache use down. It has no effect on dirty pages, so use it only on synced ranges. The trade-off is that cold reads no longer hit the page cache.

### 12.3 O_DIRECT

**Effects**

| | buffered | O_DIRECT |
|---|---|---|
| Copies in a flush | 1 (→ page cache) | 0 (DMA from ring memory) |
| page cache | Used (data held twice, pollution) | Not used. The memory window is the only cache |
| Flush latency | Affected by writeback and reclaim | Depends only on the amount written, and is easy to predict |
| Cold reads | Fast if they hit the page cache | Always read from the device (assumes our own readahead, §9.4). DMA straight into the buffer |
| Alignment | Not needed | The buffer address, file offset and length must be aligned |

In this design, which combines a disk of around 256 GB with its own window in memory, there is almost no benefit in going through the page cache. **O_DIRECT is recommended for production.**

**Alignment**

- The required alignment comes from `stx_dio_mem_align` / `stx_dio_offset_align` of `statx(STATX_DIOALIGN)` (6.1+), which also works for block devices. If it is not available, use the logical block size (`BLKSSZGET`) or 4096. This value is called `BLK` below.
- RingMemory (2 MiB aligned), segments (S is a multiple of 4 KiB), header slots (4 KiB) and the start of the data region (0x2000) are already aligned to 4 KiB.
- The range of a flush, `[start, end)`, lies on record boundaries, so it is not necessarily aligned to BLK. It is rounded as follows:
  - **Start**: round down to `blk_floor(start)`. This writes `[blk_floor(start), start)` again from ring memory, with the same bytes as in the previous flush. A device writes atomically per logical block (the atomic write unit of NVMe on power loss is at least 1 logical block). Even if the write is cut off, each block is either old or new, and the part that is already durable is the same in both, so nothing is destroyed.
  - **End**: copy `[blk_floor(end), end)` into a **bounce buffer** of length BLK, fill the rest with 0, and write that. The writer is concurrently writing to ring memory after `end`, so that memory must not be the source of a DMA. Its contents come after head and would not be used anyway, but handing the device memory that is being modified is best avoided (some file systems get checksum mismatches when a buffer changes during DIO). The copy is less than BLK per flush.
  - The next flush rewrites from `blk_floor(end)` out of ring memory, so the block written through the bounce buffer is also overwritten with the correct contents.
  - Frequent small flushes cost up to 2 extra blocks of writes per flush (buffered I/O is about the same, as writeback works per page).
- Rounding the start down widens the ring memory read by the I/O backend to `[blk_floor(durable), …)`. Segments are BLK-aligned, so it still stays within the same segment. Claim 2 in §8.2 holds as it is.
- Reading and writing headers, reading during recovery, and cold reads also use O_DIRECT, on the same fd. Mixing buffered and direct I/O on one file causes consistency problems with the page cache.

**Durability**

- O_DIRECT only bypasses the page cache; **data can still sit in the device's volatile write cache**. Surviving power loss still requires fdatasync (or DSYNC writes).
- When overwriting written extents without changing the file size, fdatasync involves no journal commit, only a cache flush of the device.
- Enterprise NVMe drives with PLP (power loss protection) report that they have no volatile write cache (`/sys/block/<dev>/queue/write_cache` is `write through`). The cache flush is then almost a no-op. The cost of fdatasync depends heavily on the device, so measure it beforehand as described in §12.6.

**`SyncMode::Dsync` (RWF_DSYNC)**

- `pwritev2(..., RWF_DSYNC)` (4.7+) gives O_DSYNC semantics to just that one write. io_uring writes can carry the same flag.
- With direct I/O on file systems that use iomap (XFS, ext4), a pure overwrite of written extents (no metadata update needed) becomes **a write with FUA** instead of a cache flush after completion, if the device supports FUA or has no volatile write cache (`fs/iomap/direct-io.c`). Writes to unwritten extents, or writes that need a metadata update, fall back to a normal sync.
- This allows two kinds of flush:
  - **(a) Parallel**: write data and header in parallel with DSYNC; the flush is complete when both are. No fdatasync is needed. The order in which header and data are persisted is not guaranteed, so `range_crc` is still needed.
  - **(b) Ordered**: write data with DSYNC, and **after it completes**, write the header with DSYNC. If the header is persisted, so is the data, so this is consistent even without `range_crc`. It achieves the same order as the two-fsync scheme in §8.1, cheaply through FUA. It takes two round trips to the device.
- On devices without FUA support, the kernel issues a cache flush for every write, which can be slower. Measure it against `Data` (a single fdatasync) and choose.

**Preallocation starts to matter**

- A file that has only been fallocated still has unwritten extents. The whole first lap writes to them, so converting the extents (a metadata update) goes through the journal and fdatasync becomes expensive. The FUA optimization does not apply either. Use `ZeroFill` from §5.1 (or `WriteZeroes`, or a block device).
- `FALLOC_FL_WRITE_ZEROES`: a fallocate mode that allocates written extents filled with 0 by using the device's write zeroes command. Added in Linux 6.17 (supported by ext4 and others). With NVMe's DEAC, for example, no zeros actually need to be written. If it is not available, fall back to `ZeroFill`.

**File systems**

- ext4 / XFS, or a raw block device, is recommended.
- Btrfs (with data checksums enabled) is not recommended, because it can get checksum mismatches if a buffer changes during DIO.
- For file systems without O_DIRECT support, such as the tmpfs used in tests, make it possible to fall back to `direct = false`.

**Pinning pages**

- The kernel pins user pages for each O_DIRECT I/O. With huge pages, fewer pages need pinning. With io_uring fixed buffers, they are pinned only once, at registration (§12.4).

### 12.4 io_uring

**What it brings to this design**

1. **Submissions can be combined**: one flush (the data pieces + the bounce block + the header, and then the fsync) can be submitted with a single `io_uring_enter`. It takes fewer syscalls than calling pwrite in sequence, and the pieces are processed in parallel.
2. **Fixed buffers**: register RingMemory, the header buffer, the bounce buffer and the cold read pool at startup (`IORING_REGISTER_BUFFERS`). `WRITE_FIXED` / `READ_FIXED` then avoid pinning pages for each I/O. The ring's memory is long-lived and of fixed size, so this is a good fit.
   - One registered buffer can be at most 1 GiB. RingMemory is registered in parts of 1 GiB.
   - Registered memory is pinned and, without CAP_IPC_LOCK, counts toward RLIMIT_MEMLOCK. With systemd, set `LimitMEMLOCK=`.
3. **Cold reads at a high queue depth**: the readahead of several readers can be in flight at once, without a thread pool.
4. **The I/O thread can be removed** (setup B below): the ring thread queues SQEs and receives completions itself. The handoff and context switches between threads disappear.

**Mapping a flush job to SQEs, and a caution about order**

```
data piece 0..k  (WRITE_FIXED, independent of each other)  ┐
bounce block     (WRITE_FIXED)                             ├ submit together, processed in parallel
header           (WRITE_FIXED)                             ┘
  ↓ once every CQE has succeeded
fsync            (IORING_OP_FSYNC + IORING_FSYNC_DATASYNC)
```

- An io_uring fsync **does not wait for writes in flight at the same time**. Submit the fsync after receiving every CQE of the writes. It costs one more syscall, but is simple and reliable.
- `IOSQE_IO_LINK` builds a chain in which "the next SQE starts once the previous one has succeeded". If one fails, the rest complete with `-ECANCELED`. A chain is serial, so making data → header → fsync a chain loses the parallelism between the pieces.
- An SQE with `IOSQE_IO_DRAIN` does not start until **every** SQE submitted before it has completed. SQEs after it do not start until the DRAIN SQE has completed either. If cold reads are submitted to the same ring, this makes the flush wait for cold reads. Either avoid it, or use separate rings for flushes and cold reads.
- `Dsync` (b) in §12.3 works by waiting for every CQE of the data before submitting the header (if the data is a single piece, `IOSQE_IO_LINK` can express it as `data(DSYNC) → header(DSYNC)`).

**Possible setups**

| | Setup | Advantages | Disadvantages |
|---|---|---|---|
| A | Use io_uring inside the I/O thread. It takes a job, queues SQEs, waits for the CQEs and replies through the oneshot | The change stays inside `IoBackend`. All the benefits of combined submissions, fixed buffers and parallel cold reads are there | The handoff between threads remains |
| B | The ring thread operates io_uring directly, and waits for completions on an eventfd (`IORING_REGISTER_EVENTFD`) with tokio's `AsyncFd` | No handoff and no context switches. The shortest path from flush completion to waking readers | The submit syscall, and the work of submitting O_DIRECT to the block layer, run on the ring thread. Where to compute the CRC has to be reconsidered (see below) |
| C | Switch to an io_uring-based runtime (tokio-uring / monoio / glommio) | — | Replaces the whole runtime, and is hard to mix with tokio's mpsc / time / LocalSet. Not adopted (§15) |

- **Recommended: A first.** Measure the effect of O_DIRECT + fixed buffers with A. Go on to B only if the handoff between threads (flush completion notices, cold read completions) stands out in a profile.
- **Details of B**:
  - Use `IORING_SETUP_SINGLE_ISSUER` (6.0+. Only the ring thread submits) and `IORING_SETUP_DEFER_TASKRUN` (6.1+. Defers completion work until the ring thread comes to collect it, so the hot path is not interrupted).
  - With DEFER_TASKRUN, the CQEs are not in the CQ yet when the eventfd wakes the thread. Run the deferred completion work with `io_uring_enter(GETEVENTS)`, then read the CQ.
  - Submit with `io_uring_enter(to_submit, min_complete = 0)`, which does not wait for completion. An O_DIRECT write is first attempted without blocking, and goes to an io-wq worker in the kernel if it would block. The ring thread never stops to wait for I/O to complete.
  - Computing `range_crc` moves to the ring thread. There are two options:
    - Right after an append, run crc32c incrementally over the data just copied (it is in the cache). Hardware instructions make this fast enough, but it has some effect on ingest throughput (to be measured).
    - Use `Dsync` (b), which makes `range_crc` itself unnecessary.
  - SQPOLL (`IORING_SETUP_SQPOLL`) also removes the submit syscall, but a kernel thread keeps using one CPU. Use it only if syscalls stand out in a profile.

**Safety (Rust)**

- A buffer referenced by an SQE must stay valid until its CQE is received.
  - Ring memory: because ranges are lent out (I2), the writer does not write to a range in flight. RingMemory is freed only after every CQE has been collected. Shutdown drains them; in abnormal cases where that is impossible, the memory is leaked rather than freed.
  - Pool buffers / the bounce buffer / the header buffer: owned by the in-flight table, and returned after the CQE is received.
- The lifetime of an I/O is not tied to dropping a Future. A common pitfall of io_uring runtimes is that the kernel continues the I/O even though dropping the Future was meant to cancel it. To avoid it, operations in flight are managed explicitly in a table.

**Operational notes**

- io_uring is not available everywhere. It may be disabled by the `kernel.io_uring_disabled` sysctl, rejected by a container's seccomp profile, or disabled by an organization's policy. Try `io_uring_setup` at startup, and if it fails, fall back to ThreadBackend and log it.
- Use the low-level `io-uring` crate (tokio-rs).

### 12.5 Recommended setup and order of introduction

| Phase | Setup | Main effect | Requires |
|---|---|---|---|
| 1 | ThreadBackend + buffered + fdatasync (options: write-behind, sync_file_range, fadvise) | A baseline that works on every OS | Nothing |
| 2 | + O_DIRECT + `ZeroFill` (or a raw block device) | Zero copies in a flush. No page cache. Steady latency | ext4 / XFS / block device |
| 3 | UringBackend (setup A) + fixed buffers. Cold reads use io_uring too | Fewer syscalls and page pins, parallel cold reads | A kernel and environment where io_uring is available |
| 4 | Setup B, `Dsync`, SQPOLL and so on | Removes the handoff, fewer syncs | Only if a profile shows the need |

- After each phase, take the measurements in §12.6 and decide whether to go on.
- In every phase, the ring thread's hot path (§6.3) and the argument for crash consistency (§8) stay the same.

### 12.6 Checks and measurements

Checking the device and the kernel:

```sh
uname -r
cat /sys/block/nvme0n1/queue/logical_block_size /sys/block/nvme0n1/queue/physical_block_size
cat /sys/block/nvme0n1/queue/write_cache      # write back (has a volatile cache) / write through
nvme id-ctrl /dev/nvme0 | grep -iE 'vwc|awupf'  # volatile write cache or not, atomic write unit on power loss
findmnt -no FSTYPE,OPTIONS -T /path/to/ring
```

Measure the latency of each sync method first with fio (`--overwrite=1` writes the file beforehand, which removes the effect of unwritten extents):

```sh
# O_DIRECT write + fdatasync every time (equivalent to SyncMode::Data)
fio --name=data --filename=/path/ring.test --size=8G --overwrite=1 --direct=1 \
    --rw=write --bs=64k --ioengine=io_uring --iodepth=1 --fdatasync=1
# O_DSYNC write (does FUA work? equivalent to SyncMode::Dsync)
fio --name=dsync --filename=/path/ring.test --size=8G --overwrite=1 --direct=1 \
    --rw=write --bs=64k --ioengine=io_uring --iodepth=1 --sync=dsync
```

Measurements in the crate:

- A histogram of flush latency (p50 / p99 / p99.9) for each flush size.
- Ingest throughput, and a breakdown of the ring thread's CPU time (use perf to see the share of memcpy / syscalls / CRC).
- The effect of 0 / 1 / 4 cold readers on flush latency and ingest throughput.
- Compare phases on the same device and the same FS (do not rely on macOS numbers, §7.6).

---

## 13. Error handling and shutdown

- **I/O error in a flush**: if the completion is `Err`, `durable` does not advance. The data is still in memory and is not overwritten (I2), so it is retried after `flush_interval` (barriers and stalls do not hurry it meanwhile). After more than `max_flush_retries` failures in a row, the ring goes into the `Failed` state.
  - In `Failed`, append returns `AppendError::Failed`, and `flush` / `shutdown` / `RingDriver::run` return the original error. Hot reads keep working.
  - After an fsync fails, Linux may treat the dirty pages as clean. So even if another fsync on the same fd succeeds, it is not trusted. The file is reopened, `[durable, write)` is written again, and then it is synced (`Storage::reopen` before the first job after a failure).
  - If the process ends before the rewrite (for example, a restart after `Failed`), step 2 of recovery rewrites the last flush (§8.3).
  - In tests, `SimStorage` handles a failed sync the way Linux does: it discards unsynced writes, and until it is reopened, sync persists nothing even though it returns success (`FailNextSync` in `crash_sim`). O_DIRECT does not go through the page cache, so there the rewrite always comes from ring memory.
- **I/O error in a cold read**: that reader gets `Err(ReadError::Io)` (after 2 retries, i.e. 3 failures in total). The writer and other readers are not affected. The reader decides whether to retry or to skip ahead with seek.
- **Disk full**: the file is preallocated, so this does not happen in operation.
- **Shutdown**: when `Ring::shutdown()` is called or every `Ring` handle has been dropped, the following steps run in order (the input channel belongs to the user, so it is the user who sees the channel close and calls `shutdown`). The future of `shutdown()` resolves once step 4 is done.
  1. Reject appends (`AppendError::Closed`) and flush the remaining data. Cold reads continue meanwhile
  2. Wait until every name with a live `CommitHandle` has committed up to the write position, or all of its handles have been dropped. After `Config::shutdown_timeout` (5 seconds by default; 0 means do not wait), go on with the commits as they are (there may be duplicates after a restart). Readers without a name are not waited for
     - If only padding remains after a commit, it counts as committed up to the write position. If an append stalls after moving to the next segment, the write position is past the padding, but the consumer can commit only up to the end of the last record (before the padding). This is decided by reading the end marker at the commit position from memory (M ≥ 2, so the previous segment is always in memory. Right after recovery, step 4 of §8.3 has loaded it)
     - The number of handles decides this, not the Reader, because with a remote subscription the consumer makes its last commit after the Reader has delivered everything and is gone
     - For the same reason, a reader that has read everything gets `Closed` without waiting for the final header (a remote subscription ends). A `Durable` reader gets it once all the remaining data is durable. If it waited for the final header, a consumer that makes its last commit after `Closed`, and the shutdown waiting for that commit, would wait for each other until the timeout
  3. Once all data is durable, set the `CLEAN_SHUTDOWN` flag in a header-only flush. The commits go into this header too. If the flag were set in the same flush as data, only the header with the flag might survive (§8.3). The first flush after the next start clears the flag
  4. Join the flush thread, then the read threads (cold reads already issued are waited for). Readers with unread records left on disk get `ReadError::Unreachable` (`Event::Error` if remote)
  5. RingMemory is freed when its last reference is gone (after all I/O has finished)
- **The driver stopping**: if `RingDriver` is dropped before the ring is closed (it was never spawned, the runtime was dropped and so on), the ring becomes `Failed`, so that tasks waiting for a flush do not wait forever.
- **Panic on the ring thread**: the I/O threads exit because their channels are closed. The disk is consistent as of the last completed flush. If io_uring operations may still be in flight, RingMemory is not freed (§12.4).

---

## 14. Configuration and sizing

Items marked "not implemented" are not in the code yet.

```rust
pub struct Config {
    pub path: PathBuf,                // a regular file (block devices are not implemented)
    pub segment_size: u32,            // S: a power of two. E.g. 1 MiB (at creation only)
    pub disk_segments: u32,           // D: any. E.g. 262_144 → 256 GiB (at creation only)
    pub memory_segments: u32,         // M: a power of two. E.g. 1024 → 1 GiB (may change on restart)
    pub runway_segments: u32,         // R ≤ M − 1. E.g. 64 → at most 64 MiB not yet persisted
    pub flush_interval: Duration,     // how long unflushed data may stay. Also the retry interval. E.g. 10 ms
    pub flush_threshold: u64,         // flush at once when this much has accumulated (0 = every time). Well below R·S. E.g. 4 MiB
    pub max_flush_retries: u32,       // Failed after more than this many flush failures in a row. E.g. 5
    pub max_flush_bytes: u64,         // a multiple of S and ≤ R·S. E.g. 16 MiB
    pub write_behind_bytes: Option<u64>,  // not implemented (§12.2). E.g. Some(1 MiB)
    pub sync: SyncMode,               // None | Data | Full (Dsync is not implemented)
    pub io: IoConfig,
    pub checksum: ChecksumMode,       // None | PerRecord
    pub cold_chunk: u32,              // not implemented (fixed to S for now). Unit of cold reads
    pub cold_readahead: u32,          // readahead per reader. E.g. 4
    pub cold_max_inflight: u32,       // cold reads in flight at once, in total. E.g. 16
    pub cold_guard_segments: u32,     // no cold reads for what the tail passes once the writer advances this many segments (§9.4). E.g. cold_readahead + 1
    pub shutdown_timeout: Duration,   // how long shutdown waits for commits of named readers (§13). E.g. 5 s. 0 = do not wait
    pub warm_segments: u32,           // number of preceding segments loaded into memory at startup. E.g. 0
}

pub struct IoConfig {
    pub backend: Backend,             // not implemented. Thread | Uring { sqpoll: bool } (falls back to Thread if Uring is unavailable)
    pub direct: bool,                 // not implemented. O_DIRECT (Linux; falls back if the FS does not support it)
    pub preallocate: Preallocate,     // ZeroFill | Fallocate (WriteZeroes is not implemented; ignored for block devices)
    pub cold_read_threads: u32,       // number of threads for cold reads. E.g. 2
}
```

The maximum number of reader names stored in the header is a constant (`MAX_READERS` = 64), not a setting.

Sizing guidelines:

- **Memory use**: `M·S` + cold read buffers (at most `cold_max_inflight × cold_chunk`) + small buffers for the header and the bounce buffer. It is not proportional to the number of readers or to how far they lag.
- **M (the hot window)**: the larger it is, the less likely a slow reader falls back to cold. Make it well above the runway (e.g. `M ≥ 4R`).
- **R (the runway)**: `R·S ≥ input rate × (flush_interval + p99 of the flush time) × 2 to 4`. If it is too small, `Stall::Durability` occurs.
- **D**: `disk capacity / S`. The guaranteed history is `H·S = (D − 1 − R)·S`.
- **S**: a larger S lowers the frequency of the slow path and the share of padding, and makes cold reads larger. A smaller S makes the granularity of the tail and leases finer. Make it well above the maximum record size.
- **Cold read bandwidth**: for a slow reader to catch up, the cold read bandwidth (and the downstream processing speed) must exceed the input rate. If it falls short, adjust `cold_readahead` and `cold_max_inflight`.
- **Time of one flush**: at most about `max_flush_bytes / write bandwidth of the disk + time to sync`.

Example (256 GiB of disk, about 1 GiB of memory):

| Item | Value |
|---|---|
| S | 1 MiB |
| D | 262 144 (256 GiB) |
| M | 1024 (1 GiB) |
| R | 64 (64 MiB) |
| History `H·S` | about 256 GiB − 65 MiB |
| Cold read buffers | 16 × 1 MiB = 16 MiB |
| Total memory | about 1.1 GiB |

---

## 15. Alternatives considered

| Alternative | Why it was not adopted |
|---|---|
| Keep the whole ring in memory (the assumption before the revision) | 256 GB does not fit in memory |
| Do not release data in memory until slow readers have read it | Memory use grows in proportion to how far readers lag. The data is on disk, so a cold read is cheaper |
| `Arc<Mutex<Ring>>` | Takes a lock on every read and write. During a flush, it either holds the lock for long or needs a copy |
| Double buffering (copy to another buffer at each flush) | An extra memcpy on the ring thread. Lending ranges needs no copy |
| mmap the file and use it as the ring | With a 256 GB file under mmap, the kernel decides what stays in memory, and page faults in readers become jitter on the hot path. Writing to a page after writeback causes a write-protect fault, and I/O errors become SIGBUS |
| `tokio::fs` | Uses spawn_blocking + a copy into a buffer internally |
| `spawn_blocking` for each flush | Costs a handoff, and ordering has to be guaranteed by hand |
| Switch to an io_uring-based runtime (tokio-uring / monoio / glommio) | Replaces the whole runtime, and is hard to mix with tokio's mpsc / time / LocalSet. Using the `io-uring` crate directly inside the I/O backend gives most of the benefit (§12.4) |
| Keep leaving cold reads to the page cache (buffered pread only) | Phase 1 does this. Scanning 256 GB pollutes the page cache and makes latency hard to predict, so production moves to O_DIRECT + our own readahead (§12.3) |
| Producers claim space in the ring directly (a Disruptor-style MPSC) | Removes the copy-in, but producers need an atomic RMW, and it does not fit the requirement of input over a channel. To be considered if the throughput of the ring thread becomes the limit |
| Two fsyncs (data → header) | Simpler, as `range_crc` is not needed, but doubles the number of fsyncs. On Linux with a device that supports FUA, `Dsync` (b) achieves the same order cheaply (§12.3) |

---

## 16. Modules and implementation plan

### 16.1 Modules

```
src/
  lib.rs          re-exports of the public API                                                [done]
  config.rs       Config, IoConfig, SyncMode, ChecksumMode, Preallocate                       [done]
  pos.rs          position arithmetic (seg_start, mem_off, disk_off, rules for tail / mem_low); pure functions  [done]
  frame.rs        encoding / decoding of frames (§4.2)                                        [done]
  memory.rs       RingMemory (aligned ring buffer, reading and writing frames)                [done]
  header.rs       header (slots A/B, CRC, ReaderSlot) (§5.2)                                  [done]
  core.rs         RingCore: append (fast / slow path), preparing / completing flushes, hot reads, invariants  [done]
  recovery.rs     recovery steps (§8.3), range_crc                                            [done]
  ring.rs         public handles Ring / RingDriver (run on a tokio LocalSet)                  [done]
  io/
    mod.rs        Storage / IoBackend / ColdReads traits, FlushJob, ReadJob, Flusher          [done]
    thread.rs     FileStorage, ThreadBackend (flushes), ReadThreads (cold reads)              [done]
    prealloc.rs   preallocation (ZeroFill / Fallocate)                                        [done]
    sim.rs        SimDisk / SimStorage (injects crashes and I/O errors), HeldReads (controls cold read completions)  [done]
    (SimBackend)  injects flush delays (§7.3)                                                 [todo]
  reader.rs       local reader (Lossy / Blocking, Visibility, LagPolicy, next_shared)         [done]
  commit.rs       CommitHandle, persisting commits and notifying the driver                   [done]
  monitor.rs      RingMonitor (observes positions from other threads)                         [done]
  remote.rs       RingHandle, Subscription, pump, Delivery                                    [done]
  cold.rs         cold reads (reading from disk), sharing of chunks                           [done]
  loom/           switches between std (and tokio's Notify) and loom types                    [done]
  shared.rs       SharedSlice (zero-copy handover), BufPool, ColdChunk                        [done]
  lease.rs        leases of memory slots, and waking appends that wait for them               [done]
  io/direct.rs    O_DIRECT backend, sync_file_range / fadvise                                 [todo]
  io/uring.rs     io_uring backend                                                            [todo]
```

Tests are in `src/tests/` (`crash_sim` and `cold_sim` use proptest; the loom tests are `loom_*.rs`) and `tests/`, examples in `examples/`, and benchmarks in `benches/`.
`[done]` means implemented, and `[todo]` not started.

### 16.2 Implementation plan and progress

| Milestone | Step | Contents | Status |
|---|---|---|---|
| M1 | 1 | Core: position arithmetic, frames, memory, header, config, `RingCore` (append / preparing and completing flushes / hot reads), per-record CRC | Done |
| M1 | 2 | Flushes with ThreadBackend, header writes, crash recovery (including `warm_segments` and the header-only flush when R grows), crash simulation with SimDisk | Done |
| M2 | 3 | Integration with tokio: `append`, barrier (`flush`), `shutdown`, `RingDriver`. Ingest is up to the user (§6.1) | Done |
| M2 | 4 | Readers (Lossy / Blocking), remote pump, persisting commits | Done |
| M3 | 5 | Cold reads (including `LagPolicy` and `cold_guard_segments`, §9.9), the intended behavior of Blocking readers, graceful shutdown | Done |
| M3 | L1 | Introducing loom, and verifying and fixing the commit notification (before Step 6) | Done |
| M3 | 6 | SharedSlice (zero-copy handover), `Delivery::Shared` | Done |
| Later | 7 | O_DIRECT, preallocation methods for Linux, sync_file_range / fadvise | Partly done (`Preallocate::Fallocate` is implemented) |
| Later | 8 | io_uring | Not started |

#### Details of Step 3

- [x] `Ring` / `RingDriver` (`!Send`, run on a `LocalRuntime` or a `LocalSet`)
- [x] `append` (`try_append`, and an async version that waits out a stall)
- [x] `flush` (barrier) and `shutdown` (clean shutdown header)
- [x] Periodic flushes by the driver (`flush_interval` / `flush_threshold`), flush retries (`max_flush_retries`) and the Failed state on failure
- [x] `read_hot` (lends out the data), and holding back appends while reading
- [x] Example / integration test (`examples/local_runtime.rs`, `tests/local_runtime.rs`)
- ~~An ingest task in which `Ring` itself receives from the input channel~~ → not the crate's responsibility (§6.1)

#### Details of Step 4

One item = one commit, and the tests pass at every commit. Behavior described as "provisional" was replaced by the intended behavior in Step 5.

- [x] 4a. Registering local readers and synchronous reads: registering / unregistering (drop) a `Reader`, `read_with` / `read_batch_with` / `position` / `seek`, Lossy, `Visibility::{Written, Durable}`. There were no cold reads yet, so once `pos < mem_low`, it provisionally returned `Lagged` and moved to `mem_low` (§9.2, §9.5)
- [x] 4b. Waiting and waking: a reader waits asynchronously for the next record. `Written` is woken by an append, `Durable` by the completion of a flush. Readers are woken only if one is waiting, and a woken reader reads everything available (§6.2)
- [x] 4c. Blocking readers: provisionally, moving to a segment that would put a reader's pos outside the memory window stopped with `Stall::Reader`. The writer is woken when the reader advances (§6.3, §6.4)
- [x] 4d. Persisting commits: `CommitHandle` (Send, `fetch_max`), reader names and slots in the header (up to `MAX_READERS`), a header-only flush when only a commit has changed, `StartAt::Committed` after recovery (§7.1, §9.8)
- [x] 4e. Atomic mirrors of positions: publish write / durable / tail / mem_low / reader pos as `AtomicU64`s so that other threads can observe them (item 3 of §7.4, §9.1)
- [x] 4f. Remote readers: `RingHandle` (Send), the control channel, `subscribe` and the pump task, `Event::{Data, Lagged}`. Delivery is by copy only (`Delivery::Shared` needs SharedSlice, so it came in 6d) (§9.7)

#### Details of Step 5

One item = one commit. 5b depends on 5a; 5c to 5e can be done in any order after 5b. 5f comes after 5c (both change the shutdown steps).

- [x] 5a. I/O path for cold reads: `ReadJob`, threads for cold reads with a separate queue from flushes (`ReadThreads`), and a pool of fixed-size buffers (buffer alignment comes in Step 7. In Step 5 buffers do not leave the ring thread, so a single-threaded pool is enough. Returning them from other threads came in 6c). For tests, a way to hold back cold read completions and release them in any order (`HeldReads`), and injection of read I/O errors (§7.3, §9.4)
- [x] 5b. Cold reads in Reader: a reader with `tail ≤ pos < mem_low` issues chunks (one segment each, `cold_chunk` = S) and reads `cold_readahead` of them ahead. The total in flight is capped by `cold_max_inflight`. The I6 check happens on completion, and `read_with` / `read_batch_with` read from chunks that pass. Once `pos ≥ mem_low`, the reader returns to hot. `ready()` also waits for chunks to complete. The condition for `Lagged` in a Lossy reader changes from `pos < mem_low` to `pos < tail`, provisionally resuming at the tail (replaced by `LagPolicy` in 5d). A proptest that mixes completion orders and crashes (the cold read race test) checks that chunks failing I6 are never used and that what is read matches the oracle (§9.3, §9.4)
- [x] 5c. Cold read errors and shutdown: an I/O error is retried twice before returning `ReadError::Io` (the writer and other readers are not affected). Shutdown waits for reads in flight to complete before closing the read threads (5f changed when issuing stops). The remote pump reports it as `Event::Error` (§13)
- [x] 5d. `LagPolicy` and `cold_guard_segments`: `ReaderOptions::lag_policy` (`Oldest { slack_segments }` / `Hot` / `Latest`) selects where a Lossy reader resumes. Within `cold_guard_segments` of the tail no cold read is issued, and the reader becomes `Lagged` right then (§9.4, §9.9)
- [x] 5e. The intended behavior of Blocking readers: the condition that stops the writer changes from "a reader's pos falls out of the memory window" to "`tail(seg_start(g)) ≤ min(pos of the blocking readers)` is violated" (a full lap of the disk behind). The provisional limits of M2 are lifted as well: a Blocking reader can be created from a commit position older than the memory window (no more `NotFound`), and `seek` accepts anything from `tail` on (§6.3, §9.2)
- [x] 5f. Graceful shutdown: prevents commits made during shutdown from being lost, which caused the same records to be received again after a restart (duplicates). Before writing the final header, wait up to `shutdown_timeout` until every name with a live `CommitHandle` (local readers, remote subscriptions and cloned handles included) has committed up to the write position or all of its handles have been dropped. Cold reads continue during the wait, and the read threads are closed after the final header. Readers with unread records left on disk get `ReadError::Unreachable` (`Event::Error` if remote) instead of `Closed` (§13)

Out of scope (to be added if needed): split reads with `cold_chunk < S` (§9.4), and sharing chunks between readers through `ColdCache` (§9.4).

#### Introducing loom (L1)

An item independent of Step 6. The commit notification it covers was already on master, so it was done before Step 6.

- [x] L1. Introducing loom, and verifying and fixing the commit notification (§9.8):
  - **Introduction**: `src/loom/` switches between std and loom types (the same arrangement as tokio). The condition is `cfg(all(test, loom))`, so loom is only a dev-dependency under `cfg(loom)`. CI runs the tests in the `loom` job of `.github/workflows/ci.yml`.
  - **Checking production code**: the operations on each slot are collected in `CommitSlot` and the notification in `CommitWake`, and the loom tests use the same types.
  - **`Notify` is also replaced by a model**: tokio switches to loom types only in its own tests (`cfg(all(test, loom))`), so loom cannot track the inside of `Notify`. The model keeps one notification that arrives before the wait (a permit). tokio's `Notify` itself is not verified.
  - **Verification**: covers a commit, dropping the last handle, simultaneous commits to two slots, and that the last commit is visible once there are no handles left. The driver gets no other reason to wake, such as a timer, so a lost wake shows up as a deadlock.
  - **Fix**: before the fix, all 4 tests deadlocked. The driver side was changed to `armed.swap(true, AcqRel)`.

#### Details of Step 6

One item = one commit. They depend on each other in the order 6a → 6b → 6c → 6d. 6b uses what L1 introduced.

- [x] 6a. Hot `SharedSlice` and leases: lease counts per memory slot (`AtomicU32` × M), `Reader::next_shared(max_bytes)` (returns consecutive records in a segment with a lease), `SharedSlice::{records, start_pos, end_pos}`, returning the lease on drop. The writer checks leases only when entering a segment, and stops with `Stall::Lease` if any remain. When the last lease is returned on another thread, the writer is woken (it registers its waker and then checks the lease count again, so that no wake is lost) (§6.3, §6.4, §9.6)
  - **Change from the design**: a list of wakers instead of an `AtomicWaker`. Several tasks can wait in `append`, and any of them can be cancelled, so waking only the last registered waker would leave the others asleep (confirmed with ordinary tests and with loom).
  - The `cold_sim` proptest also checks after every operation that the contents of slices being held do not change.
- [x] 6b. Verifying leases: loom checks the protocol between returning a lease and the waiting writer (the 5 tests in `src/tests/loom_lease.rs`. They use the real `Leases` / `Lease` and model ring memory with loom's `UnsafeCell`). They check that the writer's wake is not lost when the last lease is returned, that a writer woken early by a lease returned on another slot is still woken for its own slot, that all of several waiting appends wake up, and that the consumer's read finishes before the writer's overwrite. Miri / TSan also check on the real code that the writer does not reuse a slot while another thread is reading a `SharedSlice` (`consumers_race_with_the_writer` in `src/tests/shared.rs`) (§9.6)
  - Confirmed with bugs introduced on purpose. Miri and TSan detected a writer that ignores leases, and all three detected returning a lease with Relaxed. Only loom and TSan detected a Relaxed load in `is_free`; Miri (3 seeds) did not.
  - TSan is not part of CI (it was run locally on macOS arm64).
- [x] 6c. Cold `SharedSlice`: share the chunks of cold reads through an `Arc` as `SharedSlice`s (this does not affect the writer). Buffers are now returned to the pool from other threads, so the pool of 5a became a lock-free queue (`ArrayQueue`). There is no notification for a free buffer, so it is not tested with loom (§9.4, §9.6)
- [x] 6d. `Delivery::Shared`: `Delivery::{Copy, Shared}` selects how the remote pump delivers, and `Shared` sends `SharedSlice`s without copying. The contents of `Event::Data` (a `Batch`) are read with `records()` / `end_pos()` either way (§9.7)
  - With `Shared`, a slow consumer can stop the writer even with a Lossy reader (§9.7).
  - `SubscribeOptions` gained a public field, `delivery`, so code that listed every field needs `..Default::default()`.

#### What the milestones mean

- **M1** (done): the core, with a synchronous API only. Append, flushes (ThreadBackend), the header, and crash recovery. `RingCore` does not use tokio (except `tokio::sync::oneshot` for flush completion).
- **M2** (done): integrated with tokio and usable as a library. Append / barrier (ingest is up to the user), readers (Lossy / Blocking), the remote pump, and persisted commits. There were no cold reads yet at this point, so readers behind the memory window were provisionally handled as follows (replaced in Step 5 of M3):
  - A Lossy reader got `Lagged`.
  - A Blocking reader stopped the writer at the edge of the memory window.
- **M3** (done): adds cold reads and SharedSlice. This completes the buffered I/O part of the design (Phase 1 in §12.5).
- **Later**: O_DIRECT and io_uring (Steps 7 and 8). Within Step 7, sync_file_range / fadvise and Fallocate preallocation also work with buffered I/O and are small, so they could be added on their own after M3.

#### Why these milestones

- Ending M1 here: crash consistency is the most fragile part. Kept apart from async, it can be made solid by running deterministic crash simulations with SimDisk.
- Ending M2 here: this is where it becomes usable end to end.
- Ending M3 here: cold reads and SharedSlice are both about "managing the lifetime of read buffers and leases", so doing them together is easier. loom is also used to verify the existing commit notification, so it was introduced before SharedSlice, as L1.

With M3, the buffered I/O part is complete. What remains is Steps 7 and 8, which were put off.

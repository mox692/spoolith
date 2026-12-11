# spoolith 設計書: ディスク永続化付きリングバッファ

Status: Draft / 2026-10-31 作成、2026-12-11 改訂

改訂履歴:

- 2026-11-01: ring thread は tokio の `LocalRuntime` を前提にし、`Ring::open` が `(Ring, RingDriver)` を返す形にした（driver は user が `spawn_local` する。§2、§7.2）。flush のトリガは周期 tick から deadline 方式に変えた（§7.1）。flush のリトライと `Failed` 状態、シャットダウンの API も決めた（§13）。
- 2026-11-01: ディスク上の ring（最大 256 GB 程度）はメモリに乗らない前提に変更した。メモリは直近の window だけを持ち、遅れた reader はディスクから読む（cold read、§9.4）。Linux 向けの I/O 最適化（sync_file_range / O_DIRECT / io_uring）を §12 に追加した。確認が取れた前提は §1.2 にまとめた。
- 2026-11-28: Lossy reader が Lagged になった後の再開位置を `LagPolicy` で選べるようにした。デフォルトは `tail` ちょうどではなく、slack だけ先の位置とする。tail 付近の cold read が I6 の検査に落ち続けて空回りするのを防ぐため（§9.9）。
- 2026-11-29: loom の導入と commit 通知の検証を、Step 6 の前に行う独立した項目にした（§16.2 の L1）。commit 通知で wake を取りこぼす bug を loom で確認し、修正した（§9.8）。あわせて、Step 4 と Step 5 の実装に合わせて古い記述を直した。
- 2026-11-30: guard の終端と `LagPolicy::Oldest` の再開位置を、tail からの固定距離ではなく「writer があと k セグメント進んだときの tail」（`tail_after(k)`）で決めるようにした。一周する前は tail が動かないのに、まだ上書きされないデータまで捨てていたため（§9.4、§9.9）。
- 2026-11-30: 名前付きの Blocking reader で、未 commit のレコードを、再起動後も含めて上書きしない option（`retain_uncommitted`）を追加した。設定は、ヘッダのこれまで 0 だった領域に保存する（§9.10）。
- 2026-12-11: Step 6（`SharedSlice`、lease、`Delivery::Shared`）の実装に合わせて記述を直した。writer の wake は `AtomicWaker` ではなく waker のリストにした。`append` で待つ task は複数あり、どれもキャンセルされうるので、最後の waker だけでは他の task が起きないため（§6.4）。

---

## 0. 要点 (TL;DR)

- **スレッド構成**: producer threads →(bounded mpsc)→ **ring thread**（tokio の `LocalRuntime`。current_thread runtime + `LocalSet` でもよい）→(job)→ **I/O backend**（Phase 1 は専用の `std::thread`。Linux では O_DIRECT / io_uring に差し替える）。reader は ring thread 上の local task として動き、必要なら channel で他の runtime にデータを渡す。ライブラリは runtime を作らない。`Ring::open` が返す `RingDriver` を、user が local task として spawn する。
- **ring の状態はすべて ring thread が単独で所有する**（`Rc` + `Cell`）。書き込み位置・読み出し位置の更新に lock は不要で、atomic RMW も使わない。
- **2 層構成**: 本体はディスク上の ring（`D·S`、最大 256 GB 程度）。メモリ上の ring（`M·S`、例 1 GiB）はその直近部分だけを持つ window で、書き込みバッファと hot cache を兼ねる。reader は window 内ならメモリから zero-copy で読み、それより古ければディスクから読む（**cold read**）。遅れた reader がいても、writer は止まらずメモリも増えない。
- **永続化は「範囲の貸し出し」で lock-free にする**: ring thread は未永続化の範囲を I/O backend に *貸し出し*、I/O backend は ring のメモリから直接書く（中間バッファへのコピーは無い）。貸し出し中の範囲を writer が上書きしないことは位置の不変条件で保証するので、**Mutex は不要**。
- **差分 flush**: ring は追記のみなので、dirty 領域は常に `[durable, write)` という連続範囲になる。1 回の flush で書くのはこの差分と 4 KiB のヘッダだけで、サイズにも上限を設ける。
- **クラッシュ一貫性**: ヘッダは A/B 2 スロット + CRC。データとヘッダを書いてから fdatasync を 1 回だけ行う。直近 flush 範囲の CRC をヘッダに持たせ、復旧時に検証する。**runway（予約セグメント）** を設けて、書き込み中のデータが「ディスク上で有効とされている領域」を上書きしないようにする。復旧時に読むのは直近の flush 範囲と現在のセグメントだけで、256 GB 全体は読まない。
- **セグメント分割**: ring を固定長のセグメントに分割し、レコードはセグメントを跨がないようにする。tail の前進、zero-copy lease の確認、writer の slow path はすべてセグメント単位で行うので、per-record の hot path は「比較 1 回 + 8B ヘッダ書き込み + memcpy」だけになる。
- **cold read の正しさ**: ディスク上のセグメントは、writer が一周してくると上書きされる。cold read は完了時に「読んだセグメントがまだ tail 以上か」を ring thread で検査し、上書きと競合した可能性のあるデータは捨てる（seqlock と同じ考え方で、lock は要らない）。
- **Linux 本番の推奨**: O_DIRECT（ring メモリから直接 DMA し、page cache を使わない）+ 事前に zero-fill したファイル（または raw block device）。io_uring は I/O backend の中身を差し替える形で段階的に入れる（§12）。

---

## 1. 要件と前提

### 1.1 要件

| # | 要件 |
|---|---|
| R1 | ring buffer のデータを定期的に disk に書き出す（メモリ上のバッファは使ってよい） |
| R2 | 入力は他 thread から channel 経由で届く |
| R3 | どこまで disk に書き出したかをヘッダに保存し、ヘッダも永続化する |
| R4 | 書き込み位置に加えて読み出し位置もトラックする（reader task から読めるようにする） |
| R5 | 読み出しは可能な限り lock を取らない。ring の操作は tokio の local runtime 上の同一 thread で行う |
| R6 | disk への永続化で他の task を block しない |
| R7 | パフォーマンス最優先。不要な memcpy を避け、flush 時間を短く抑える（差分 flush）。書き込み・読み出し位置は lock-free にする |
| R8 | reader が読んだデータは channel で他の runtime に渡せる。CPU 負荷の高い処理は ring に入れない |
| R9 | ディスク上の ring は 256 GB 程度になることがあり、メモリには乗らない。reader は大きく遅延することがある |

### 1.2 前提（確認済み）

- **A1**: ring が一杯になったら最古のデータを上書きする（ring buffer の semantics）。読み遅れた reader は `Lagged` を受け取る。「読み終わるまで上書きしない」キュー型の reader も option で選べる。
- **A2**: レコードは可変長の bytes で、最大サイズはセグメントサイズ未満。
- **A3**: ディスク上の ring 全体はメモリに乗らない。メモリには直近の window だけを置き、遅れた reader はディスクから読む。
- **A4**: 本番環境は Linux。開発は macOS でも動くようにする（Linux 専用の最適化は cfg と設定で切り替える）。
- **A5**: 電源断まで耐えることを目標とする。
- **A6**: 永続化する読み出し位置は commit（下流での処理が完了した位置）。

### 1.3 Non-goals

- 複数プロセスから同じファイルへの同時アクセス
- ring thread 内での CPU 負荷の高い処理（デコードや集計は下流の runtime で行う）
- レプリケーション

---

## 2. 全体アーキテクチャ

```
 ┌─────────────┐
 │ producer th │──┐  tokio::sync::mpsc (bounded)
 └─────────────┘  │  ※ 満杯なら producer が待つ = backpressure
 ┌─────────────┐  │
 │ producer th │──┤
 └─────────────┘  ▼
 ┌──────────────── Ring thread (LocalRuntime) ──────────────────────────────────────┐
 │                                                                                 │
 │  ingest task (user) ─append─▶ RingCore (Rc, !Send) ◀──read── reader task(s) ───┐     │
 │                          memory window (M·S)                              │     │
 │  flush driver ── FlushJob（範囲の貸し出し + header snapshot）               │     │
 │  reader ──────── ReadJob（cold read: window より古いデータ）                │     │
 │  control task (subscribe / stats / shutdown)                               │     │
 └──────┼──────────────────────────────▲──────────────────────────────────────┼────┘
        ▼                              │ 完了通知                             ▼
 ┌──────────────── I/O backend ─────────────────────────┐          mpsc → 他の runtime
 │ flush:     ring メモリから直接 write → header → sync  │          (CPU heavy な処理)
 │ cold read: ディスク → 読み出し用バッファ              │
 └──────────────────────────┬───────────────────────────┘
                            ▼
     file / block device: [header A][header B][data region: D·S（最大 256 GB 程度）]
```

| コンポーネント | 実体 | 役割 |
|---|---|---|
| producer | 任意の thread / runtime | user の channel でレコードを送る（channel は crate の外、§6.1） |
| ring thread | `std::thread` + tokio の `LocalRuntime`（`Builder::new_current_thread().enable_time().build_local(..)`、worker 1 本）。current_thread runtime + `LocalSet` でもよい。runtime は user が作る | ring の状態を単独所有する。ingest、flush の指揮、reader（hot read と cold read の発行）、control を担当 |
| I/O backend | Phase 1: flush 用の `std::thread` 1 本（`ring-flush`。`Ring::open` が起動し、ring が close したら join する）+ cold read 用の `std::thread` 数本。Linux では io_uring に差し替えられる（§12.4） | blocking I/O を ring thread の外で行う。flush と cold read は別の queue にして、cold read が詰まっても flush が待たされないようにする |
| consumer | 任意の runtime | reader から channel 経由でデータを受け取り、CPU heavy な処理を行う |

ring thread の起動イメージ:

```rust
std::thread::Builder::new().name("ring".into()).spawn(move || -> io::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()                                  // RingDriver は timer を使う
        .build_local(tokio::runtime::LocalOptions::default())?;
    // 復旧と I/O thread の起動。file I/O で block するので、runtime が動き出す前に呼ぶ
    let (ring, driver) = Ring::open(cfg)?;
    rt.block_on(async move {
        let driver = tokio::task::spawn_local(driver.run());     // flush を担当する
        let mut batch = Vec::with_capacity(256);
        while rx.recv_many(&mut batch, 256).await > 0 {
            for msg in batch.drain(..) {
                ring.append(&msg).await.map_err(io::Error::other)?;  // runway が一杯のときだけ待つ
            }
        }
        ring.shutdown().await?;   // 残りを flush し、CLEAN_SHUTDOWN を書き、I/O thread を join する
        driver.await.unwrap()
    })
})?;
```

- `Ring` は `Rc` を包んだ `!Send` の handle で、clone して複数の local task（ingest、reader、監視など）で共有できる。最後の handle が drop されると、`shutdown` と同じ手順で close する。
- `RingDriver` は tokio-postgres の `Connection` と同じ考え方の future で、`Ring::open` は task を spawn しない（`RingHandle::subscribe` のときだけ、driver が pump task を `spawn_local` する。§9.7）。どの runtime（`LocalRuntime` か `LocalSet`）で動かすかは user が決める。driver が poll されないと flush が起きないので、close 前に drop されたら ring を `Failed` にする（§13）。
- 入力 channel と ingest loop は user 側のコードで、`Ring::append` を呼ぶ（§6.1）。crate は channel を持たない。
- 動く例: `examples/local_runtime.rs`（CAN 風のフレームを producer thread から送る）、`tests/local_runtime.rs`。

---

## 3. 位置モデル

### 3.1 論理位置

- 位置はすべて **単調増加する論理バイトオフセット `u64`** で表す（wrap しない）。1 GB/s で書き続けても u64 が溢れるまで約 584 年かかる。
- 物理位置はメモリとディスクで別々に求める（メモリは `pos & (M·S − 1)`、ディスクは §5.1）。
- この方式の利点:
  - 比較が `a < b` だけで済み、ABA 問題も起きない
  - reader の lag は `write - reader.pos` で求まる
  - 位置をそのままレコード ID / offset として使える（commit に使う）

### 3.2 パラメータ

| 記号 | 意味 | 制約 |
|---|---|---|
| `S` | segment size | 2 の冪、4 KiB の倍数 |
| `M` | memory segments（メモリ window のセグメント数） | 2 の冪。ヘッダには保存せず、再起動時に変えてよい |
| `D` | disk segments（ディスク上の ring のセグメント数） | 任意の整数（2 の冪でなくてよい）。作成時に決めてヘッダに保存する |
| `R` | runway segments（未永続化データの最大量、セグメント単位） | `1 ≤ R ≤ M − 1` |
| `H` | `D − 1 − R`（ディスク上で読める履歴として保証するセグメント数） | `H ≥ M − 1` |

例: `S = 1 MiB`、`M = 1024`（メモリ 1 GiB）、`D = 262 144`（ディスク 256 GiB）、`R = 64`。

- `D` を 2 の冪に限らないのは、ディスク容量をそのまま使えるようにするため。ディスク上の物理位置の計算（剰余）は flush の区間や cold read の job ごとに 1 回だけ行い、レコードごとには行わないので、コストは無視できる。
- `R ≤ M − 1` はメモリ安全性、`H = D − 1 − R` はクラッシュ一貫性のための制約（§8.2）。

### 3.3 位置の種類

| 名前 | 意味 | 所有者 / 型 |
|---|---|---|
| `write` | 次に書き込む位置 | ring thread / `Cell<u64>` |
| `durable` | sync まで完了した位置（= ディスク上のヘッダの `head`） | ring thread / `Cell<u64>`（完了通知を受けて更新） |
| `inflight_end` | I/O backend に貸し出し中の範囲の終端 | ring thread / `Cell<Option<u64>>` |
| `tail` | 読める最古の位置（ディスク上。必ずセグメント境界） | ring thread / `Cell<u64>` |
| `mem_low` | メモリ window の下限（セグメント境界）。これより古い位置は cold read になる | ring thread / `Cell<u64>`（セグメント移動時に更新） |
| `limit` | fast path で書いてよい上限（キャッシュ値） | ring thread / `Cell<u64>` |
| `reader[i].pos` | 各 reader の読み出し位置 | ring thread / `Cell<u64>` |
| `reader[i].committed` | 下流での処理が完了した位置（永続化の対象） | 任意 thread / `AtomicU64` |

```
 論理位置 →
 tail                          mem_low               durable   inflight_end     write    durable+R·S
  │◀──── cold（ディスクから読む）────▶│◀──────────── hot（メモリから読む）──────────────▶│
  │                                   │                    │◀─ I/O 中 ─▶│◀─ 未 flush ─▶│
  │                                   │                    │◀────────── runway (≤ R·S) ─────────▶│
  │◀──────────────────── Visibility::Written で読める範囲 ──────────────────────────────▶│
  │◀───────────── Visibility::Durable で読める範囲 ─────────▶│
      最大 ≒ H·S（例 256 GiB）          最大 (M − 1)·S（例 1 GiB）
```

### 3.4 tail と mem_low の規則

```
tail(p) = max(tail_floor, seg_start(p) − H·S)                    // saturating
mem_low = max(mem_valid_low, seg_start(write) − (M − 1)·S)        // saturating
```

**tail**

- 位置 `p` を含むセグメントの先頭から H セグメント分を履歴として扱う。値はセグメント境界になるので、必ずレコード境界でもある。
- writer 側にもディスクのヘッダにも同じ規則を当てはめる。writer 側は `seg_start(p)` を「writer がいるセグメントの先頭」に、ヘッダは「`head` の直前のバイトを含むセグメントの先頭」（`last_seg_start(head) = seg_start(head − 1)`）に置き換える。
  - レコードがセグメントをちょうど埋めると `write` は次のセグメントの先頭に一致するが、writer はまだそのセグメントに入っていない（§6.3）。`seg_start(head)` を使うと、`head` がこの位置のときにヘッダの tail が writer 側より 1 セグメント進んでしまう。
  - 上の置き換えにより、ヘッダの tail は writer 側の tail 以下になる。つまり **reader が見えていた durable なデータは、再起動しても消えない**。
- その代わり、ディスクのうち R セグメント分は読めない（runway として使う）。実効的な履歴は `H·S`。
- `tail_floor` は復旧時にヘッダから読んだ tail（単調性を保つため）。

**mem_low**

- writer がセグメント g に入ると、メモリスロット `g mod M` にあった論理セグメント `g − M` は消える。したがってメモリにあるのはセグメント `g − M + 1 .. g` の M 個で、その先頭が `mem_low`。
- `mem_valid_low` は、復旧直後にメモリに読み込んであるデータの下限（§8.3）。writer が M セグメント進めば効かなくなる。
- `R ≤ M − 1` と I2 から `durable ≥ write − R·S ≥ seg_start(write) − (M − 1)·S` なので、**`mem_low ≤ durable` が常に成り立つ**。つまり、メモリから消えるデータは必ずディスク上で durable になっている。cold read が読む範囲 `[tail, mem_low)` は、常に durable で、かつ完結したセグメントだけからなる。
- `H ≥ M − 1` なので `tail ≤ mem_low` も常に成り立つ。

### 3.5 不変条件

| # | 不変条件 |
|---|---|
| I1 | `tail ≤ mem_low ≤ durable ≤ inflight_end ≤ write` |
| I2 (runway) | `write − durable ≤ R·S`：未永続化データは常に runway に収まる |
| I3 | writer がセグメント g に入るとき、メモリスロット `g mod M` の lease 数は 0 で、すべての blocking reader の `pos` と、保護しているすべての名前の committed（§9.10）が `tail(g·S)` 以上 |
| I4 | ヘッダの `head` / `prev_head` は常にレコード境界 |
| I5 | in-flight な FlushJob は同時に高々 1 つ |
| I6 (cold read) | cold read の結果を使ってよいのは、ring thread が完了を受け取った時点で「読んだセグメントの先頭 ≥ tail」のときだけ |

I2 だけで「I/O backend が読むメモリを writer が上書きしない」（メモリ安全性、M についての議論）と「flush がディスク上の有効データを壊さない」（クラッシュ一貫性、D についての議論）の両方を保証できる（§8.2）。I6 は cold read が writer による上書きと競合しないことを保証する（§9.4）。

---

## 4. メモリレイアウトとレコードフォーマット

### 4.1 RingMemory

```rust
/// M·S バイト、2 MiB aligned。ring thread / I/O backend / SharedSlice 保持者で共有する。
pub(crate) struct RingMemory { ptr: NonNull<u8>, len: usize }
unsafe impl Send for RingMemory {}
unsafe impl Sync for RingMemory {}
// SAFETY: 書き込み範囲と、他 thread が参照する範囲が disjoint であること（§3.5 の不変条件）に依存する。
```

- 確保: Linux では anonymous mmap + `MADV_HUGEPAGE`（THP）で、2 MiB 境界に揃える。GB 単位の領域に memcpy し続けても TLB miss が増えにくく、O_DIRECT のページ pin も安くなる。その他の OS では `std::alloc`（align 4096）を使う。
- 起動時に全ページを touch して prefault しておき（Linux なら `MAP_POPULATE` でもよい）、hot path で page fault が起きないようにする。必要なら `mlock` も使う。
- 整列済みなので、O_DIRECT の書き込み元や io_uring の fixed buffer としてそのまま使える（§12）。
- **バッファ全体を指す `&mut [u8]` は決して作らない。** 他 thread が一部を `&[u8]` で参照しているので、aliasing UB になる。書き込みは、書く範囲だけに `ptr::copy_nonoverlapping` で行う。
- `Arc<RingMemory>` として共有する。

### 4.2 Frame

```
 0         4         8                         8+len     align 8
 ┌─────────┬─────────┬─────────────────────────┬────────┐
 │ len u32 │ crc u32 │ payload (len bytes)     │ pad    │
 └─────────┴─────────┴─────────────────────────┴────────┘
```

- frame は 8 byte 境界に整列する。payload も 8B aligned になるので、consumer 側で zero-copy デコードしやすい。
- `len == u32::MAX` は **セグメント終端マーカー** を表し、reader はそこから次のセグメント先頭へジャンプする。整列により残り領域は常に 0 か 8 以上なので、マーカーは必ず入る。
- `crc` は `ChecksumMode::PerRecord` のときだけ使う（§8.4）。デフォルトは 0。復旧時の検証はヘッダの `range_crc` で行い、hot path から CRC 計算を外す。
- レコードはセグメントを跨がないので、payload の最大長は `S − 8`。padding による無駄はセグメントあたり最大でもレコード 1 個分。
- メモリ上でもディスク上でも同じフォーマットなので、hot read と cold read で parse のコードを共有できる。
- 固定長レコードしか扱わないなら、frame ヘッダを省いた特殊化も可能（将来の拡張）。

---

## 5. ディスクレイアウトとヘッダ

### 5.1 ファイルレイアウト

```
 file offset
 0x0000   Header slot A (4 KiB)
 0x1000   Header slot B (4 KiB)
 0x2000   Data region (D·S bytes、例: 256 GiB)

 disk_off(pos) = 0x2000 + (seg(pos) mod D)·S + (pos & (S − 1))
```

- 剰余はレコードごとではなく、flush の区間と cold read の job ごとに 1 回だけ計算する。
- 通常のファイルの代わりに、専用のパーティションや block device をそのまま使ってもよい（`path` に block device を指定する）。ファイルシステムのメタデータが一切絡まないので、最も挙動が読みやすい（§12.3）。
- ファイルサイズは作成時に固定し、運用中は変えない。fdatasync がファイルサイズの更新（メタデータの journal 書き込み）を伴わないようにするため。

**事前確保**（256 GB 級では方式の選択が効いてくる）:

| 方式 | 作成にかかる時間 | 運用中の挙動 |
|---|---|---|
| `ZeroFill`: 実際に 0 を書く（デフォルト） | 長い（256 GB ÷ 書き込み帯域。2 GB/s で 2 分強） | 最初の一周から、すべて既に書かれた extent への上書きになる。fdatasync はメタデータ更新を伴わず、O_DIRECT + DSYNC の FUA 最適化も効く（§12.3） |
| `Fallocate`: fallocate のみ | ほぼ一瞬 | 最初の一周は unwritten extent への書き込みになり、extent の変換が journal に乗るので fdatasync が重い。二周目以降は ZeroFill と同じ |
| `WriteZeroes`: `FALLOC_FL_WRITE_ZEROES`（Linux 6.17〜、ext4 などの FS 側の対応も必要、§12.3） | device が write zeroes を高速に処理できれば短い | ZeroFill と同じ |
| block device | 不要 | 常に一定 |

- 作成時間を短くしたい場合は `Fallocate` を選べるようにする。macOS では `F_PREALLOCATE` を使う。
- どの方式でも、ヘッダが有効と示す `[tail, head)` 以外は読まないので、未初期化の領域を誤って解釈することはない。

### 5.2 ヘッダ

```rust
/// 4096 byte。メモリ表現を transmute せず、little endian で明示的に encode/decode する。
struct Header {
    magic: [u8; 8],            // b"RBUFV2\0\0"
    version: u32,
    header_size: u32,          // 4096
    instance_id: [u8; 16],     // 作成時に乱数で決める。ファイルの取り違え検出用
    seq: u64,                  // ヘッダの世代。書き込み先は slot = seq % 2
    segment_size: u32,         // S（作成時に固定）
    disk_segments: u32,        // D（作成時に固定）
    runway_segments: u32,      // R
    flags: u32,                // CLEAN_SHUTDOWN, CHECKSUM_PER_RECORD, ...
    head: u64,                 // 永続化済みの書き込み位置（レコード境界）
    prev_head: u64,            // この flush の開始位置（= 直前のヘッダの head）
    tail: u64,                 // 有効な最古の位置（単調増加）
    range_crc: u32,            // data[prev_head, head) の crc32c
    reader_count: u32,
    readers: [ReaderSlot; MAX_READERS],   // { name: [u8; 32], committed: u64 } × 64 個 ≒ 2.5 KiB
    retained: u64,             // bit i: readers[i] の commit より後を上書きしない（§9.10）
    header_crc: u32,           // ここまでの crc32c
}
```

- **A/B 2 スロット方式**: `seq % 2` のスロットに交互に書き込む。ヘッダの書き込みが途中で切れて壊れても、もう片方のスロットが残る。
- open 時は両スロットを読み、magic / version / `header_crc` が正しいもののうち `seq` が最大のものを採用する。次に書くヘッダは `seq + 1` にする。これで採用しなかった側（古いか壊れたスロット）が上書きされる。
- M はヘッダに保存しない。メモリ量は再起動時に変えてよい。
- R を変える場合は、データを書く前にヘッダだけの flush を 1 回行い、新しい R で計算した tail を確定させる。R を大きくすると、古い R で書かれたヘッダが有効とみなしている範囲を新しい flush が上書きしうるため。

---

## 6. 書き込みパス (ingest)

### 6.1 ingest は user が書く

入力 channel と ingest loop は crate の責務にしない。user が ring thread 上の local task として書き、`Ring::append` / `Ring::flush` を呼ぶ（例: `examples/local_runtime.rs`）。

- **理由**: channel の種類（tokio mpsc、crossbeam、socket から直接など）、メッセージの型、バッチの単位、backpressure の方式（待つ / 捨てる）は用途で変わる。crate がこれらを決めると、user の型を一度 crate の型に詰め替えることになる。`append` / `flush` を境界にしておけば、crate の API は小さいままで済む。
- **コピー**: ring への memcpy 1 回は、channel を経由する以上避けられない最小コスト。crate はそれ以外のコピーをしない。
- **backpressure**: runway が一杯（`Stall::Durability`）のとき、`append` は flush を急がせてから完了を待つ。その間 ingest loop が止まるので、bounded channel が詰まって producer が待つ。捨てたい場合は `try_append` の `Full` を見て user が捨てる。

典型的な形:

```rust
let mut batch = Vec::with_capacity(256);
while rx.recv_many(&mut batch, 256).await > 0 {   // recv_many で channel 操作と wake を償却する
    for msg in batch.drain(..) {
        ring.append(&msg).await?;                 // runway が一杯のときだけ待つ
    }
}
ring.shutdown().await?;                           // すべての producer が drop した → close
```

### 6.2 flush barrier の順序

`Ring::flush()` は **呼んだ時点の `write`** を対象にする（§7.1）。producer が「送ってから flush」したい場合、producer thread から別経路で `flush` を頼むと、channel にまだ残っているレコードより先に barrier の位置が決まってしまう。

順序が必要なら、user が barrier をデータと同じ channel に流し、ingest loop の中で `flush` を呼ぶ:

```rust
enum Msg { Data(Vec<u8>), Barrier(oneshot::Sender<io::Result<u64>>) }

match msg {
    Msg::Data(buf) => { ring.append(&buf).await?; }
    // 先に送られたレコードはすべて append 済み。待つのは別 task に任せ、ingest は止めない
    Msg::Barrier(tx) => { let f = ring.flush(); spawn_local(async move { let _ = tx.send(f.await); }); }
}
```

- 必要に応じて、producer → ring で送った `Vec` を return channel で返却して再利用する（producer 側で alloc し ring thread で free するという cross-thread free を避ける）。これも user 側の工夫。
- **reader の wake**: ingest が crate の外にあるので、待機中の reader を起こすのは crate 側の責務になる。`Written` の reader は append で、`Durable` の reader は flush の完了で起こす。append 側は「待っている reader がいるか」のフラグを 1 回読むだけで、最初の append が起こした後は、reader が再び待つまで後続の append は何もしない（reader は起きたときにまとめて読む）。ring が close / fail したら、読み終えた reader の `ready()` は `Err(Closed)` を返す。ディスクにしか無いレコードを読み残した reader には `Err(Unreachable)` を返す。

### 6.3 fast path / slow path

```rust
#[inline]
fn try_append(&self, payload: &[u8]) -> Result<u64, Stall> {
    let need = align8(FRAME_HDR + payload.len()) as u64;
    if self.write.get() + need > self.limit.get() {
        self.slow_path(need)?;              // セグメントの移動、または Stall
    }
    let pos = self.write.get();
    unsafe { self.mem.write_frame(pos, payload) };   // 8B ヘッダ + memcpy
    self.write.set(pos + need);
    Ok(pos)
}
```

- writer がいるセグメントの終端 `seg_end` を明示的に持つ。`seg_end(write)` から求めると、レコードがセグメントをちょうど埋めたとき（`write` が次のセグメントの先頭に一致）に「次のセグメントに入った」と区別できない。`write == seg_end` は「使い切ったが、次のセグメントにはまだ入っていない」状態で、次の append が slow path で入る。
- `limit = min(seg_end, durable + R·S)` をキャッシュしておくので、per-record のチェックは比較 1 回で済む。
- `slow_path` が呼ばれるのはセグメントあたり高々数回:
  1. 現在のセグメントに収まる場合（`write + need ≤ seg_end`）: `write + need > durable + R·S` なら `Stall::Durability` を返す（flush を即座に kick する）
  2. 収まらない場合は、次のセグメント g に入れるかを **移動前に** 確認する:
     - `seg_start(g) ≤ durable + R·S` でなければ `Stall::Durability`（移動した時点で I2 が破れないように、移動後の位置で判定する）
     - `leases[g mod M] == 0`（Acquire load）でなければ `Stall::Lease`
     - `tail(seg_start(g)) ≤ min(blocking reader の pos、保護している名前の committed（§9.10）)` でなければ `Stall::Reader`
     - すべて満たしたら、現在位置に終端マーカーを書き（`write < seg_end` のとき）、`write = seg_start(g)` にして `tail` と `mem_low` を更新する
     - 移動した後で `seg_start(g) + need > durable + R·S` なら `Stall::Durability`。移動の条件を `seg_start(g) + need ≤ durable + R·S` にすると、R = 1 で `write == durable` のときに flush するものが無く、永久に進めなくなる。先に移動しておけば、終端マーカーまでを flush した時点で `durable = seg_start(g)` となり、必ず収まる。
  3. `limit` を再計算する
- `limit` は flush 完了時（`durable` が進んだとき）にも再計算する。
- メモリスロットの再利用には、reader がそのセグメントを読み終えていることを要求しない。中身はディスク上で durable になっているので（§3.4）、遅れた reader は cold read に切り替わるだけ。writer を止めうるのは lease と、ディスクを一周分遅れた blocking reader だけ。

### 6.4 Stall の待ち方（lock-free）

| Stall | 待つ対象 | 起こし方 |
|---|---|---|
| `Durability` | flush の完了 | flush driver が完了処理の中で local waker を wake する |
| `Lease(slot)` | 他 thread で `SharedSlice` が drop されること | waker のリスト（`Mutex<Vec<Waker>>`）と `armed`（`AtomicBool`）。`fetch_sub` で 1 → 0 になったら、`armed.swap(false)` が true のときだけリストを取り出してすべて wake する。writer は waker を登録し、`armed.swap(true)` をした **後に** lease 数をもう一度確認し、wake の取りこぼしを防ぐ。`append` で待つ task は複数あり、どれもキャンセルされうるので、waker を 1 つしか持たない `AtomicWaker` では足りない |
| `Reader` | blocking reader が前進すること（ディスクを一周分遅れたときだけ起きる） | reader が pos を更新したときに local waker を wake する |

Stall している間は user の ingest loop が止まるので channel が詰まり、producer は `send().await` で待つことになる。これが自然な backpressure になる。
（新着レコードを捨てたい場合は、user が `try_append` の `Full` を見て捨てる。古いデータを捨てて逃げることはメモリ安全性の制約上できない。）

---

## 7. 永続化パス (flush)

### 7.1 トリガ

- **時間**: 未 flush のデータが `flush_interval`（例: 5〜50 ms）より長く残らないようにする。周期 tick ではなく deadline 方式で、データが無い間は wake しない。deadline は「最初の未 flush データが来た時刻 + `flush_interval`」、flush 完了後は「その flush の開始時刻 + `flush_interval`」（flush 中に来たデータは開始時刻より後に来ているので、上限は守られる）。
- **量**: `write − durable ≥ flush_threshold` になったら、deadline を待たずに flush する。`flush_threshold = 0` なら、データが来るたびに flush する（in-flight 中に来た分は次の 1 回にまとめるので、ディスクの速度で group commit になる）。
- **明示**: `Ring::flush()`（barrier）。呼んだ時点の `write` が durable になったら resolve する（future を最初に poll した時点ではない）。
- **急ぎ**: runway が一杯で append が止まったとき（`Stall::Durability`）と shutdown のとき。すぐに flush する（shutdown の最終ヘッダだけは、名前付き reader の commit を待つ。§13）。
- **commit のみ**: reader の committed だけが変わった場合は、driver が変更に気付いてから `flush_interval` 後に header-only flush（データなし）を行う。先にデータの flush があれば、そのヘッダに載せる。通知の仕組みは §9.8。
- （option）**write-behind**: flush を待たずにデータだけ先に書き出しておく（§12.2）。

### 7.2 flush driver task

`RingDriver::run` の骨格:

```rust
loop {
    kicked = false;
    commit_wake.arm();                                // commit を読む前に呼ぶ（§9.8）
    match state {
        Failed => return Err(failure),
        Closing if core.clean_shutdown_written() => { finish_close(); return Ok(()) }  // I/O thread を join
        _ => {}
    }
    if state == Closing && !clean_requested {         // 最終ヘッダは名前付き reader の commit を待つ（§13）
        if commits_settled() || close_deadline <= now { request_clean_shutdown() } else { close_wait = Some(close_deadline) }
    }
    // commits_settled() の後に読む。commit は増える一方なので、確認した値は必ずヘッダに載る
    if refresh_commits() && commit_deadline.is_none() { commit_deadline = Some(now + flush_interval) }
    let pending = write - durable;
    if pending == 0 { deadline = None } else if deadline.is_none() { deadline = Some(now + flush_interval) }
    let due = state == Closing && (pending > 0 || clean_requested)
        || flush_target > durable                                          // 急ぎ・明示
        || pending > 0 && (pending >= flush_threshold || deadline <= now)  // 量・時間
        || commit_deadline <= now;                                         // commit のみ
    if due && !backoff {
        if let Some(job) = core.prepare_flush() {
            kick_at = u64::MAX;                       // flush 中は append から kick しない
            let res = io.submit_flush(job).await;     // oneshot を待つ。その間も ingest と reader は動き続ける
            match core.complete_flush(res) {          // durable の更新、limit の再計算
                Ok(_) => { deadline = Some(now + flush_interval); commit_deadline = None }
                Err(e) if failures > max_flush_retries => { fail(e); return Err(..) }
                Err(_) => retry_at = Some(now + flush_interval),
            }
            waiters.wake_all();                       // Stall した append、barrier、shutdown
            continue;                                 // 溜まっていれば続けて flush する（group commit）
        }
    }
    // 次に起きる条件を置いてから待つ
    kick_at = if backoff { u64::MAX } else if pending == 0 { durable + 1 } else { durable + flush_threshold };
    // subscribe の要求が来たら、reader を作って pump task を起動する（§9.7）
    wait(kicked || commit_wake.notified() || control.recv()
        || sleep_until(if backoff { retry_at } else { min(deadline, commit_deadline, close_wait) })).await;
}
```

- **append 側の判定は比較 1 回**: driver は待つ前に `kick_at` を置き、append は `write >= kick_at` のときだけ driver を wake する。データが無ければ `durable + 1`（最初の 1 件で deadline を始めるため）、あれば `durable + flush_threshold`、flush 中とリトライ待ちの間は `u64::MAX`。kick は `kick_at = u64::MAX` にするので、wake は 1 回の待ちにつき高々 1 回。
- **barrier / Stall / shutdown** は `flush_target` を上げるか state を変えてから kick する。driver はループの先頭で全条件を評価し直すので、待っている間に来た kick を取りこぼさない。
- **wake の仕組み**: ring thread 内の wake には `tokio::sync::Notify` を使わない。他 thread からの commit の通知にだけ使う（§9.8）。driver の waker は `Cell<Option<Waker>>` + `kicked` フラグ、flush の完了を待つ task は ring thread 内の waker list で起こす（§7.4）。

`prepare_flush` の中身:

```
start  = durable
end    = min(write, seg_start(start) + max_flush_bytes)   // max_flush_bytes は S の倍数
         // write で切るか、セグメント境界で切る → どちらでもレコード境界になる (I4)
pieces = [start, end) を「メモリ上でもディスク上でも連続な区間」に分けたもの
         // メモリは M·S ごと、ディスクは D·S ごとに wrap する。区間長 < M·S ≤ D·S なので
         // 切れ目は高々 2 つ → 最大 3 区間（D が M の倍数なら両者の wrap が一致するので最大 2 区間）
header = Header { seq: next_seq, head: end, prev_head: start,
                  tail: max(prev_tail, tail(end)), readers: commit の snapshot, .. }
inflight_end = Some(end)
```

### 7.3 I/O backend（Phase 1: thread）

```rust
fn flush_thread(storage: impl Storage, mem: Arc<RingMemory>, rx: std::sync::mpsc::Receiver<FlushJob>) {
    let mut hdr_buf = AlignedBuf::new(4096);                // 再利用する
    while let Ok(mut job) = rx.recv() {
        let res = (|| {
            let mut crc = 0u32;
            for p in job.pieces() {                         // 最大 3 区間
                // SAFETY: [durable, inflight_end) は貸し出し中で、writer は触らない (I2)
                let src = unsafe { mem.slice(p.mem_off, p.len) };   // ring メモリを直接参照する（コピーなし）
                storage.write_at(src, p.disk_off)?;
                crc = crc32c::crc32c_append(crc, src);
            }
            job.header.range_crc = crc;
            job.header.encode_into(&mut hdr_buf);
            storage.write_at(&hdr_buf, slot_offset(job.header.seq))?;
            storage.sync()?;                                 // fdatasync は 1 回だけ
            Ok(job.header.head)
        })();
        let _ = job.done.send(res);                          // tokio oneshot で ring thread を wake する
    }
}
```

- **`tokio::fs` は使わない。** 内部で spawn_blocking を使い、内部バッファへのコピーも発生するため。
- **`spawn_blocking` ではなく専用 thread にする。** fd を保持し続けられ、job ごとの thread pool への handoff もなく、処理順序も自明になる。CPU affinity を設定することもできる。
- cold read 用の thread（`ring-read-N`、`IoConfig::cold_read_threads` 本）は flush 用とは別に持ち、`Arc<Mutex<std::sync::mpsc::Receiver>>` で ReadJob を配る（§9.4）。この Mutex を取るのは read thread だけで、ring thread は取らない。cold read がディスクの帯域を使っていても、flush の job は待たされない。
- I/O は job 単位の trait の裏に隠す（job を受け取り、完了を通知する）。flush は `IoBackend`（FlushJob）、cold read は `ColdReads`（ReadJob）に分ける:
  - `ThreadBackend`（flush）と `ReadThreads`（cold read）: pwrite / pread / fdatasync。全 OS で動く
  - `UringBackend`: Linux のみ（未実装。§12.4）
  - テスト用: flush は Storage 層の `SimStorage` でクラッシュと I/O エラーを注入する。cold read は `HeldReads` で完了を止め、任意の順で実行または失敗させる。flush の遅延を注入する `SimBackend` は未実装
- pwrite / pread / fdatasync / fcntl / sync_file_range には `rustix` を使う。O_DIRECT のときの整列と bounce buffer の扱いは §12.3。

### 7.4 なぜ Mutex が要らないか

共有されうるものと、それぞれの解決方法:

1. **ring メモリ（writer と I/O backend の間）**: 範囲を貸し出す。I/O backend が読むのは `[durable, inflight_end)` だけで、writer が書くのは `write` より後ろと、新しく入るセグメントだけ。I2 により、この 2 つは交わらない（§8.2）。happens-before は、job の送信（channel）と完了の oneshot が release/acquire になることで成立する。
2. **ヘッダ**: ring thread が値として snapshot を作り、job に move する。共有された可変のヘッダは存在しない。
3. **位置**: ring thread の `Cell`。他 thread へは `AtomicU64` の mirror を Relaxed store で公開する（`RingMonitor`。観測専用で、値どうしの整合性も、ring メモリへのアクセスの安全性も保証しない）。
4. **commit**: 任意の thread から `AtomicU64::fetch_max` で更新し、ring thread が snapshot 時に Acquire load する。driver への通知は `armed`（`AtomicBool`）と `Notify` で行う（§9.8）。
5. **lease**: メモリスロットごとの `AtomicU32` で数える。取るのは ring thread だけで、返すのは任意の thread（§9.6）。
6. **cold read のバッファ**: ReadJob に move して I/O backend へ渡し、完了通知で戻ってくる。同時に 2 者が触ることはない。

→ append と hot read の経路で取る Mutex は **ゼロ**。

Mutex を使うのは、次の hot path 以外の箇所だけ:

- read thread の間で ReadJob の queue を共有するとき（§7.3）
- `RingMonitor` の名前付き reader の一覧（名前を初めて使うときと、`readers()` を呼ぶときだけ）
- commit の通知に使う `tokio::sync::Notify` の内部。`armed` により、driver が待つたびに高々 1 回しか通知しない（§9.8）
- lease の返却を待つ waker のリスト。取るのは、`Stall::Lease` で待ち始める `append` と、`armed` のときに最後の lease を返した thread だけ（§6.4）

ring thread 内の wake には、single-thread 用の `Cell<Option<Waker>>` を自作して使う。

### 7.5 flush 時間を抑える工夫

- **差分のみ書く**: dirty 領域は連続範囲。ヘッダは 4 KiB を 1 回書くだけ。
- **上限を設ける**: 1 回の flush は `max_flush_bytes` までなので、1 flush の所要時間の上限を見積もれる（`max_flush_bytes / 書き込み帯域 + sync の時間`）。
- **group commit**: in-flight 中に溜まった分は次の 1 回にまとめて書く。fsync の回数がディスクの速度に自動的に追従する。
- **fdatasync は 1 flush につき 1 回**（2 回にしない理由は §8.1）。
- **ファイルサイズを固定し、事前に確保する**ので、fdatasync がメタデータ更新を伴わない（§5.1）。
- **flush と cold read の queue を分ける**ので、遅れた reader がいても flush が待たされない。
- Linux ではさらに write-behind、O_DIRECT、io_uring で削れる（§12）。

### 7.6 SyncMode

```rust
pub enum SyncMode {
    /// write のみ。buffered なら page cache まで、O_DIRECT なら device まで届く。
    /// process crash には耐えるが、OS crash / 電源断には耐えない。最速
    None,
    /// fdatasync。推奨デフォルト
    Data,
    /// fsync。macOS では F_FULLFSYNC
    Full,
    /// (Linux) write ごとに RWF_DSYNC を付ける。FUA が効く device では Data より速いことがある（§12.3）
    Dsync,
}
```

- 守りたいのが process crash だけなら、`None` で十分。page cache は process が死んでも残る。
- **macOS の注意点**: `fsync(2)` はドライブのキャッシュまでは flush しない。また Rust std の `File::sync_data()` は Apple 環境では `F_FULLFSYNC` を使うので非常に重い。開発機でベンチを取ると Linux と桁が違う結果になるので注意する。dev 用に `F_BARRIERFSYNC` を選べるようにしてもよい。

---

## 8. クラッシュ一貫性と復旧

### 8.1 書き込み順序

flush n の手順:

1. data `[h_{n−1}, h_n)` を write する
2. header n を write する（slot `n % 2`、`prev_head = h_{n−1}`、`range_crc` 付き）
3. fdatasync する
4. ring thread に完了を通知し、`durable = h_n` にする

fdatasync が 1 回なので、1 と 2 のどちらが先に永続化されるかは保証されない。header n だけが残って data n が欠けることがありうるが、これは `range_crc` で検出して `prev_head` にフォールバックする。`h_{n−1}` までは flush n−1 の fdatasync が完了している（I5 により in-flight は 1 つだけ）ので、フォールバック先は安全。
（data → fdatasync → header → fdatasync の 2 回方式にすれば `range_crc` は不要になるが、fsync の回数が 2 倍になる。Linux では同じ順序を DSYNC write で安く実現できる場合がある、§12.3。）

### 8.2 runway が保証すること

**主張 1（クラッシュ一貫性、D についての議論）**: どの時点でクラッシュしても、ディスク上の採用されうるヘッダ（n または n−1）が有効とする範囲 `[tail(h), h)` は、flush によって上書きされていない。

証明の概略:

- flush n が書くのは `[h_{n−1}, h_n)` で、I2 より `h_n − h_{n−1} ≤ R·S`。よって触れるのは論理セグメント `k .. k+R`（`k = seg(h_{n−1})`）だけ。
- ディスク上で同じ場所にあった旧データは、論理セグメント `k−D .. k+R−D = k−H−1`。
- 一方、ヘッダ n−1 の有効範囲はセグメント `k−H` 以降。したがって両者は交わらない。
- セグメント k の中の `[seg_start(k), h_{n−1})` には触れない（buffered ならバイト単位で書くので、そもそも触れない。O_DIRECT でブロック境界に切り下げて書く場合も、同じ内容を書き直すだけなので壊れない、§12.3）。
- ヘッダ n は `h_n ≥ h_{n−1}` なので有効範囲はさらに新しく、同じ議論が成り立つ。

**主張 2（メモリ安全性、M についての議論）**: writer が論理セグメント j に入るとき、slow path の確認により `durable ≥ seg_start(j) − R·S` なので、in-flight の範囲は論理セグメント `j−R` 以降に収まる。j とメモリ上で衝突するのは `j−M` だが、`M > R` なのでここには含まれない。

**主張 3（cold read）**: §9.4。

### 8.3 復旧手順

1. 両スロットを読み、magic / version / `header_crc` が正しいもののうち `seq` が最大のものを採用する（どちらも無ければ新規ファイルとして扱うか、エラーにする）。
2. data `[prev_head, head)` を読み、`range_crc` を検証する。不一致なら `head = prev_head` にする（失った分をログと metrics に出す）。
   - `CLEAN_SHUTDOWN` フラグがあっても検証は省略しない。読むのは高々 R·S なので、省略しても得るものが小さい。フラグを data と同じ flush で立てると、sync が 1 回なのでフラグ付きのヘッダだけが残りうる。省略するなら、フラグはヘッダだけの flush で立てる必要がある（§13）。
   - 検証には ring メモリではなく一時バッファを使う。M を前回の R 以下に縮めて再起動しても検証できる。
   - `head − prev_head` が、ヘッダに記録された R の `R·S` を超えていれば、ヘッダが壊れているとみなす。
   - 一致し、`CLEAN_SHUTDOWN` が無ければ、`[prev_head, head)` とヘッダを同じ内容のまま書き直して sync する（失敗したら open がエラーになる）。前回の process で sync が失敗していると、この範囲は page cache にだけ残っていて、Linux はそれを clean として扱うので、ディスクには二度と書かれない。読めるからといって durable とは限らないので、書き直して永続化してから信用する。書き直しが要るのは最後の flush の範囲だけ: flush が失敗しても `durable` と `seq` は進まないので、それより前の範囲は sync が成功している（§13）。
3. `tail = min(header.tail, head)` とする（`tail_floor` にもこの値を使う）。
4. `head` の直前のバイトを含むセグメントの `[last_seg_start(head), head)` をメモリスロットに読み込み、`mem_valid_low = max(tail, last_seg_start(head))` とする。
   - `head` がセグメント境界なら、直前のセグメント全体を読む。commit の後が padding だけかどうかを、shutdown で判定するため（§13）。
   - writer はこのセグメントの続きに追記するので、ここは必ず読む。O_DIRECT でブロックを書き直すときにも、メモリに中身が必要になる（§12.3）。
   - option `warm_segments = W`: 直前の W セグメント（`W ≤ M − 1`）も読み込み、その分 `mem_valid_low` を下げる。再起動直後の reader がすぐ hot に乗れる。
   - **256 GB 全体は読まない。** それより古いデータは cold read で必要になったときに読む。
5. `write = durable = head`、`next_seq = 採用したヘッダの seq + 1` とする。
6. reader の committed を `min(committed, head)` で復元する（`head` が `prev_head` に戻ると、committed の方が先になりうる）。`tail` より古くても引き上げない。引き上げると、未 commit のレコードが上書きされていても `NotFound` / `Lagged` にならず、欠損に気づけない（§9.8）。

復旧時間はおよそ `(max_flush_bytes + (W + 1)·S) / 読み込み帯域 + 最後の flush の書き直し（max_flush_bytes の write と sync 1 回）` で、ディスク容量 D·S に依存しない。

フォールバックした（`prev_head` に戻した）後は、data を書く前に、ヘッダだけの flush（header n+1、`head = prev_head`）を 1 回行う。header n はディスク上で最新の有効なヘッダとして残っているので、そのまま data を書くと危ない。`[prev_head, head_n)` に新しい data を書いている途中でもう一度クラッシュすると、torn write で古い data と新しい data がセクター単位で混ざる。その結果、範囲の中身が header n の書かれた時点とちょうど一致することがある（例: 前回届いていたレコード本体と、新しい flush で届いた同じバイト列の終端マーカー）。そうなると header n の `range_crc` が一致し、一度捨てたレコードが復活して、head が writer の位置を越える（`crash_sim` で見つかった）。header n+1 を先に永続化すれば、それ以降のクラッシュでは header n+1 以降が採用されるので、header n が使われることはない。

### 8.4 per-record CRC（option）

ビット腐敗を検出したい場合や、`range_crc` が不一致のときに `prev_head` より先をレコード単位で救済したい場合に使う。CRC の初期値に論理位置を混ぜるので、前の周回の残骸を有効なレコードと誤認しない。cold read の多重の防御にもなる（§9.4）。hot path のコストが増えるので、デフォルトは off。

---

## 9. 読み出しパス

### 9.1 reader の状態

```rust
pub struct Reader {                  // !Send（ring thread 専用）
    inner: Rc<Inner>,
    pos: Rc<Cell<u64>>,              // Blocking のときだけ writer と共有する（writer は Weak で持つ）
    kind: ReaderKind,                // Lossy | Blocking
    visibility: Visibility,          // Written | Durable
    lag_policy: LagPolicy,           // Lossy のみ（§9.9）
    commit: Option<Claim>,           // 名前付きのときだけ Some（§9.8）
    cold: Option<ColdCursor>,        // cold read 中だけ Some（§9.4）
}
```

- `pos` は ring thread の `Cell` なので、writer や他の reader との同期に lock も atomic も要らない。
- 名前付き reader は、`pos` を更新するたびに `AtomicU64`（Relaxed）へ mirror する。`RingMonitor::readers()` から観測できる（lag の metrics 用）。
- `RefCell` の borrow は await を跨いで保持しない。`Waker::wake` は task をスケジュールするだけで同期実行しないので、re-entrancy は起きない。

### 9.2 kind と visibility

| | 挙動 |
|---|---|
| `ReaderKind::Lossy`（デフォルト） | writer を止めない。`pos < tail` になったら次の read で `Err(Lagged { skipped_bytes })` を返し、`LagPolicy` で決まる位置へ進める（デフォルトは tail より slack だけ先のセグメント境界、§9.9）。セグメント境界はレコード境界なので、そこから再同期できる。メモリ window から外れただけでは Lagged にならず、cold read に切り替わる |
| `ReaderKind::Blocking` | writer はこの reader の pos を越えて tail を進めない（キュー semantics）。writer が止まるのは、この reader がディスクを一周分（約 H·S）遅れたときだけで、メモリ window を押さえることはない。blocking reader 1 つ + commit の永続化で「永続キュー」になる |
| `Visibility::Written` | `write` まで読める。レイテンシは低いが、クラッシュで消えるデータを下流が見る可能性がある |
| `Visibility::Durable` | `durable` まで読める。下流に渡したものは復旧後も必ず存在する。flush 完了時に wake される |

### 9.3 hot read と cold read

```
 mem_low ≤ pos           → hot:  メモリから zero-copy で読む
 tail ≤ pos < mem_low    → cold: ディスクから chunk 単位で読む（§9.4）
 pos < tail              → Lossy: Lagged（LagPolicy の位置へ、§9.9）／ Blocking: I3 により起きない
```

- 判定は read のたびに比較 1〜2 回。`mem_low` と `tail` はセグメント移動時にしか変わらない。
- hot と cold で API は変わらない（§9.5）。frame のフォーマットも同じなので、parse のコードも共有する。

### 9.4 cold read

**読み出しの単位**

- chunk = 1 セグメント全体。reader の位置がセグメントの途中でも、先頭から読む。レコードはセグメントを跨がないので、chunk は自己完結する。
- `[tail, mem_low)` は完結した durable なセグメントだけからなるので（§3.4）、chunk の中身はすべて有効なレコードと終端マーカーになる。
- （option、未実装）S が大きい場合は `cold_chunk`（< S）に分割してもよい。chunk の末尾で切れたレコードは、次の chunk でそのレコードの先頭（を含むブロック）から読み直す。この場合は `cold_chunk ≥ 最大レコード長 + ブロックサイズ` が必要。

**先読みと帯域**

- reader ごとに `cold_readahead` 個の chunk を in-flight にしておく。シーケンシャルに読むので、ディスクの帯域を出しやすい。
- 発行してよいのは、発行時点で `mem_low` より前にあるセグメントだけ。`mem_low` は単調増加するので、発行したセグメントは完了まで「完結していて durable」なままになる。`mem_low` 以降はメモリから読めるので、cold read する必要もない。
- Lossy reader では、発行の時点で `seg_start(c) < tail_after(cold_guard_segments)` のセグメント c は発行しない。`tail_after(k) = max(tail_floor, writer がいるセグメントの先頭 + k·S − H·S)`（saturating）は、writer があと k セグメント進んだときの tail。一周した後は `tail + k·S` と同じ。一周する前や、R を減らして開き直した直後は tail がまだ動かないので、それより小さく、tail が動く前に 1 セグメントずつ広がる。完了までに tail に追い越されて捨てることになりやすいため。代わりにその時点で `Lagged` として扱い、`LagPolicy` の位置へ進める（§9.9）。Blocking reader には適用しない（I3 により tail が追い越さない）。
- 全体の同時 in-flight 数は `cold_max_inflight` で抑え、flush の帯域を食いつぶさないようにする。空きを待つ reader がいる間は、in-flight の chunk を持つ reader は追加で発行しない（空いた枠をすぐ埋めて、待っている reader を飢えさせないため）。
- 同じセグメントを複数の reader が cold read する場合は、`ColdCache`（セグメント → `Weak<ColdChunk>`）で読んだ結果を共有できる（option）。

**バッファと受け渡し**

```rust
struct ReadJob {
    disk_off: u64,
    buf: Box<[u8]>,                                   // pool から取る（S バイト）。read thread へ move する
    done: oneshot::Sender<io::Result<Box<[u8]>>>,     // 成功したらバッファごと戻ってくる
}

struct ColdCursor {
    inflight: VecDeque<Inflight>,                     // セグメントの順に消費する（完了の順ではない）
    next_issue: u64,                                  // 次に発行するセグメントの先頭（論理位置）
    current: Option<Arc<ColdChunk>>,                  // いま parse している chunk。SharedSlice も持てる
    ..
}

struct ColdChunk { seg: u64, buf: Box<[u8]>, pool: Arc<BufPool> }   // drop でバッファを pool に返す
```

- バッファは固定サイズ（S）で、pool（`BufPool`）で再利用する。chunk は `Arc` で cold の `SharedSlice`（§9.6）と共有するので、最後の参照が drop されるのは任意の thread になる。そのため pool は lock-free な queue（`crossbeam-queue::ArrayQueue`）で、空きのバッファを `cold_max_inflight` 個まで残す。それ以上は解放する。
- pool の空きを待つ処理は無い（空なら新しく確保する）。そのため loom の対象にしていない。
- バッファの整列は O_DIRECT（Step 7）で入れる。
- 完了処理（ring thread）:
  1. **I6 の検査**: `seg_start(chunk.start) ≥ tail` でなければ、その chunk と後続の先読みを捨てる。Lossy reader なら `Lagged` を返し、`LagPolicy` で決まる位置から読み直す（§9.9）。
  2. 検査を通れば、reader がその chunk を parse する。
- 一度検査を通った chunk の中身は以後変わらない（独立したバッファにある）ので、後から tail が追い越しても、そのまま読み切ってよい。

**hot への復帰**

- chunk を読み進めて `pos ≥ mem_low` になったら hot に切り替え、余分な先読みは捨てる。
- `mem_low` も前進し続けるので、reader が hot に追いつけるのは、cold read の帯域と下流の処理速度が書き込みレートを上回る場合だけ。追いつけない Lossy reader は、いずれ Lagged になる。

**正しさ（I6）**

- ディスク上のセグメント c の場所を上書きするのは、論理セグメント `c + D` の flush だけ。
- その flush が発行されるのは、writer がセグメント `c + D` に入った後。その時点で `tail ≥ seg_start(c + D) − H·S = (c + 1 + R)·S > c·S` になっている。
- tail は単調増加で、tail の更新、flush の発行、cold read の完了処理はすべて ring thread 上で順に行われる。
- したがって、完了処理の時点で `tail ≤ c·S` なら、それまでに c を上書きする書き込みは発行されていない。read はすでに完了しているので、読んだデータは上書きと競合していない。
- 検査に落ちた chunk は torn な可能性があるので、中身を一切使わない。per-record CRC（§8.4）を有効にすれば、多重の防御になる。
- Blocking reader では I3 により tail がその reader を越えないので、この検査は常に通る。

**page cache との関係**

- buffered I/O（Phase 1）では、最近 flush したデータは page cache に残っていることが多く、cold read が速い。その代わり、古いデータを大きく scan すると page cache を汚す。
- O_DIRECT では毎回 device から読むが、page cache を汚さず、DMA でバッファに直接入るのでコピーも無い（§12.3）。

### 9.5 local reader の API（ring thread 内）

```rust
impl Ring {
    pub fn reader(&self, opts: ReaderOptions) -> io::Result<Reader>;
}

impl Reader {                                    // !Send
    /// 読めるデータが来るまで待つ（local waker を登録する）。cold なら chunk の完了も待つ
    pub async fn ready(&mut self) -> Result<(), ReadError>;

    /// zero-copy の借用。closure は同期なので中で await できない。
    /// closure の中で append すると panic する
    pub fn read_with<R>(&mut self, f: impl FnOnce(Record<'_>) -> R) -> Result<Option<R>, ReadError>;

    /// payload の合計が max_bytes に届くまで、まとめて処理する（最低 1 件）
    pub fn read_batch_with(&mut self, max_bytes: usize, f: impl FnMut(Record<'_>)) -> Result<usize, ReadError>;

    /// 他 thread に zero-copy で渡せるスライス（セグメント内の連続したレコード列。最低 1 件）
    pub fn next_shared(&mut self, max_bytes: usize) -> Result<Option<SharedSlice>, ReadError>;

    pub fn position(&self) -> u64;
    pub fn seek(&mut self, pos: u64) -> Result<(), ReadError>;    // レコード境界のみ（commit 値など）
    pub fn commit_handle(&self) -> Option<CommitHandle>;          // 名前付きのときだけ Some。Send + Clone
}

pub struct Record<'a> { pub pos: u64, pub data: &'a [u8] }
impl Record<'_> { pub fn next_pos(&self) -> u64; }               // commit にはこの値を使う
```

- `ReadError` の主なもの: `Lagged { skipped_bytes }`（Lossy のみ）、`Io`（リトライしても cold read に失敗した）、`Closed`（ring が閉じ、すべて読み終えた）、`Unreachable { pos }`（ring が閉じ、ディスクにしか無い `pos` 以降を読み残した）。
- `read_with` は、hot ならメモリから、cold なら reader が持っている chunk から借用する。呼び出し側からは区別しない。
- `&[u8]` を返す API にしない理由: 借用を await 越しに保持できてしまい、その間に writer がセグメントを再利用するとデータが壊れるため。closure 形式にすれば、借用を同期区間の中に閉じ込められる。

### 9.6 他の runtime への受け渡し

| 方法 | コピー回数 | writer への影響 | 向いている用途 |
|---|---|---|---|
| `read_batch_with` の中でバッファにコピーし、channel で送る | 1 回 | なし | 小さいレコード、下流が遅い場合、Lossy |
| `SharedSlice`（hot: lease 付き）を channel で送る | 0 回 | lease を保持している間、そのメモリスロットの再利用を待たせる | 大きいデータ、高スループット |
| `SharedSlice`（cold: 読み出し用バッファを共有）を channel で送る | 0 回（ディスク → バッファの後はコピーなし） | なし（バッファは ring メモリと独立） | 遅れた reader の追いつき |
| local でそのまま処理する（軽い処理のみ） | 0 回 | なし | フィルタ、ルーティング |

```rust
pub struct SharedSlice {            // Send + Sync。ring を閉じた後も有効
    backing: Backing,
    off: usize,                     // start の、backing 内のオフセット
    start: u64,                     // 論理位置（同一セグメント内、レコード境界）
    end: u64,
}
enum Backing {
    Hot { mem: Arc<RingMemory>, _lease: Lease },   // メモリスロットの lease を持つ
    Cold(Arc<ColdChunk>),                          // バッファを共有するだけ
}
impl SharedSlice {
    pub fn records(&self) -> impl Iterator<Item = Record<'_>>;
    pub fn start_pos(&self) -> u64;
    pub fn end_pos(&self) -> u64;   // commit 用
}

struct Lease { leases: Arc<Leases>, slot: usize }
impl Drop for Lease {
    fn drop(&mut self) {
        if self.leases.counts[self.slot].fetch_sub(1, Ordering::Release) == 1 {
            self.leases.wake_waiting();     // armed でなければ lock を取らない（§6.4）
        }
    }
}
```

- lease の取得（`fetch_add`、Relaxed）は ring thread がスライスごとに 1 回行う（バッチで償却される）。lease の数はメモリスロット（M 個）の分だけあればよい。
- writer は **セグメントに入るときだけ** `counts[slot].load(Acquire) == 0` を確認する。同じセグメント内では、lease されているバイトは常に `write` より前にあり、そのスロットが再利用されるまで書き換わらない。
- Release / Acquire により「consumer の読み取り → writer の上書き」の happens-before が成立する。
- `next_shared` は、メモリ window にあれば hot、cold read 中なら cold のスライスを返す。`read_with` と同じく、hot と cold の切り替えは呼び出し側から区別しない。
- hot の lease は長く保持しないこと。reader の種類（Lossy でも）にかかわらず、保持している間はそのメモリスロットを再利用できず、いずれ writer が止まる。下流は処理が終わったらすぐ drop し、長期間保持したいならコピーする。（未実装）lease 保持時間を metrics にする。
- cold の `SharedSlice` は writer に影響しない。ただし、小さなスライスでもセグメント 1 つ分のバッファを持ち、保持されている chunk の数は `cold_max_inflight` では制限されない。

### 9.7 remote reader（pump パターン）

```rust
// RingHandle（Send）から呼ぶ。`Ring::handle()` で作る
let mut sub = handle.subscribe(SubscribeOptions {
    reader: ReaderOptions {
        name: Some("indexer".into()),
        kind: ReaderKind::Lossy,
        visibility: Visibility::Durable,
        start: StartAt::Committed,
        lag_policy: LagPolicy::Oldest { slack_segments: 32 },    // Lossy のみ（§9.9）
        ..Default::default()
    },
    delivery: Delivery::Copy,                                    // 既定。Shared はコピーしない
    max_batch_bytes: 256 << 10,
    capacity: 4,                                                 // pump と consumer の間に溜める Event の数
}).await?;

// 任意の runtime 上で動かす
while let Some(ev) = sub.recv().await {
    match ev {
        Event::Data(batch) => {
            for r in batch.records() { /* CPU heavy な処理 */ }
            sub.commit(batch.end_pos());
        }
        Event::Lagged { skipped_bytes } => { /* ... */ }
        Event::Error(e) => { /* この後、購読は終わる */ }
    }
}
```

- 配送方式は `Delivery` で選ぶ。`Batch` は、どちらの方式でも `records()` / `end_pos()` で読める。
  - `Copy`（既定）: pump がレコードを `Batch` にコピーする。batch は ring に影響しない。
  - `Shared`: pump が `next_shared` の `SharedSlice` をそのまま送る。batch は 1 セグメント内のレコードだけになる。**遅い consumer は、reader が Lossy でも writer を止めうる**。メモリ上のレコードの batch は、channel で待っているものも含めて、drop されるまでそのメモリスロットの再利用を止めるため（§9.6）。次の batch を待つ前に drop する。購読を drop しても解放される。ディスクから読んだ batch は writer を止めない。
- エラー無しに `None` で終わるのは、ring が閉じて全件を配り終えたときだけ。ディスク上に未配信のレコードが残ったときは、`Event::Error(ReadError::Unreachable)` を送ってから終わる。
- 内部の流れ: control channel で ring thread に登録要求を送る → ring thread 上で pump task を `spawn_local` する → bounded mpsc で `Event` を流す。下流が詰まると pump が await で止まる。Lossy なら reader は cold に落ち、さらにディスクを一周分遅れると `Lagged` になる。Blocking ならディスクを一周分遅れたところで writer が止まる。
- （未実装）local reader を外から起動するための `handle.spawn_local(|ctx| async move { .. })`（closure は Send、生成される future は !Send でよい。`tokio_util::task::LocalPoolHandle::spawn_pinned` と同じ形）。

### 9.8 読み出し位置の永続化

- `CommitHandle::commit(pos)` は、名前ごとの `AtomicU64` に `fetch_max(pos, Release)` を行い、値が進んだら driver に通知する。どの thread からでも呼べる。
- commit の値は flush 時のヘッダ snapshot に含まれる。データが無くても、commit が変われば header-only flush を行う。
- 復旧後は `StartAt::Committed` で committed から再開する（at-least-once）。committed がメモリ window より古ければ、cold read から始まる。tail より古ければ、Lossy は `Lagged` になり、Blocking は作成に失敗する（`NotFound`）。
  - Blocking reader でも起こる。`retain_uncommitted`（§9.10）を使わなければ、tail を止めるのは reader の読み取り位置で、commit ではないため。
  - 失われたレコードがなくても `NotFound` になることがある（commit の後が padding だけで、tail がその直後にある場合）。上書きされたセグメントは読めないので、区別できない。
  - `NotFound` は再起動しても続く。残りを読むには、同じ名前のまま `StartAt::Oldest` で作り直す。その reader が commit すれば、次からは `StartAt::Committed` で再開できる。
- reader 名とスロットの対応はヘッダに保存する（最大 `MAX_READERS` 個）。
- commit 位置より後を上書きさせないようにするには、`retain_uncommitted` を使う（§9.10）。

**driver への通知**

- driver はループの先頭で `armed.swap(true, AcqRel)` を行ってから、`handles`（生きている `CommitHandle` の数）と `committed` を読む。
- commit と最後の handle の drop は、値を更新してから `armed.swap(false, AcqRel)` を行い、true だったときだけ `Notify::notify_one` を呼ぶ。driver が次に待つまでの後続の commit は、通知を省ける。
- 満たすべき性質は次の 2 つ:
  1. **取りこぼさない**: commit または最後の handle の drop が driver の待機開始と重なっても、driver は更新後の値を読むか、通知で起きる。
  2. **最後の commit がヘッダに載る**: `commits_settled()` が true を返したら、その後の `refresh_commits()` は、その判定の根拠になった commit を必ず読む（handle が 0 になったことが根拠なら、drop より前の commit をすべて読む）。
- **driver 側も store ではなく swap にする理由**: store（Release）と後続の load（Acquire）の順序は保証されない。store だと、driver が古い値を読み、commit 側も `armed` の古い値（false）を読んで、通知しないことがある。以前の実装はこの形で、loom で取りこぼし（deadlock）を確認した。swap なら、commit 側の swap が先のときは driver がその値を読んで同期するので、更新後の値が見える。driver の swap が先なら、その後の最初の commit 側の swap が true を読んで通知する。
- **検証**: `src/tests/loom_commit.rs` が、本番の `CommitHandle` / `CommitSlot` / `CommitWake` を loom で検査する。driver の「`arm` → 値を読む → 待つ」という順序はテスト側で再現している。`RingDriver::run` 自体は検査しないので、`commits_settled()` を `refresh_commits()` より先に呼ぶ順序は、`src/tests/shutdown.rs`（Miri を含む）で確かめる。

### 9.9 Lagged 後の再開位置（LagPolicy）

```rust
pub enum LagPolicy {
    /// tail から slack_segments だけ先のセグメント境界から再開する（mem_low で頭打ち）。デフォルト
    Oldest { slack_segments: u32 },
    /// mem_low から再開する（hot read）
    Hot,
    /// write から再開する（以後に書かれたレコードだけを読む）
    Latest,
}
```

- Lossy reader 専用の option（`ReaderOptions::lag_policy`）。Blocking reader は Lagged にならないので使わない。
- `skipped_bytes` は旧 `pos` から再開位置までの長さ。slack の分も含むので、下流は捨てられた範囲 `[旧 pos, 旧 pos + skipped_bytes)` を正確に知ることができる。

**前提: policy では失う量は変わらない**

- 書き込みレート W に対して、reader の処理レート `Rd < W` が続く限り、どの policy でもおよそ `(W − Rd) × 時間` のデータを失う。
- policy が決めるのは **どこを捨てるか**（小さい gap が頻繁に出るか、大きい gap がまれに出るか）と、読み出しの効率だけ。
- 欠損を許さないなら、policy ではなく Blocking reader を使う（§9.2）。

**tail ちょうどから再開しない理由**

- tail の直後のセグメントは、writer が次のセグメントに入るとすぐに履歴から外れる。外れるまでの時間はおよそ `S / W`（例: S = 1 MiB、W = 1 GB/s なら約 1 ms）。
- cold read の所要時間（キューイングを含む）がこれより長いと、tail 付近に発行した chunk は完了の時点で I6 の検査（§9.4）に落ちる。そのたびに Lagged になって tail から発行し直すので、reader は 1 件も読めないまま発行と破棄を繰り返す（livelock）。先読み分も含めて、disk の帯域を無駄に使う。
- 再開位置を tail より先にずらし、さらに tail 付近には cold read を発行しない（`cold_guard_segments`、§9.4）ことで、これを構造的に避ける。

**各 policy**

| policy | 再開位置 | gap の形 | 向いている用途 |
|---|---|---|---|
| `Oldest { slack_segments }`（デフォルト） | `min(tail_after(max(slack_segments, cold_guard_segments)), mem_low)`（`tail_after` は §9.4。一周した後は tail からの距離になる） | 中程度の gap がときどき出る | アーカイブ、外部への upload など、残せるデータをできるだけ残したい場合 |
| `Hot` | `mem_low` | 約 `H·S` の gap がまれに出る | ボトルネックが cold read の帯域にある場合。hot read は disk I/O が無いので、追いつける可能性がある |
| `Latest` | `write` | 一周分すべて | 監視など、鮮度が重要な場合 |

- `Oldest` の slack の目安: `slack_segments·S ≫ cold read の所要時間（p99）× W + cold_readahead·S`。slack を大きくすると、再開から次の Lagged までの時間（約 `slack_segments·S / (W − Rd)`）が延びる。その代わり、1 回の gap が大きくなる。
- `Hot` / `Latest` は、ボトルネックが下流（`Rd` そのもの）にある場合は効果がない。再び遅れていき、約 `H·S / (W − Rd)` ごとに一周分近くを一度に捨てることになる。
- Lossy reader の `StartAt::Oldest` も、作成直後に Lagged にならないように `min(tail_after(cold_guard_segments), mem_low)` から始める。Blocking reader は `tail` から始める。

### 9.10 未 commit のレコードの保護（`retain_uncommitted`）

Blocking reader が tail を止めるのは、reader が生きている間だけで、基準は読み取り位置（`pos`）になる。そのため、読んだが commit していないレコードや、購読の channel に残っているレコードは、上書きされることがある。再起動から再購読までの間は、tail を止めるものがない。`ReaderOptions::retain_uncommitted` を true にすると、**その名前の commit 位置より後のレコードを、writer は上書きしない**。at-least-once を、一周分の遅れと再起動をまたいで保証するための option。

**動作**

- 名前付きの Blocking reader だけで使える（それ以外は `InvalidInput`）。デフォルトは false。consumer が commit しなければ writer が止まるので、明示的に選ばせる。
- writer がセグメント g に入る条件（I3）に、「保護するすべての名前で `committed ≥ tail(g·S)`」を加える。満たさなければ `Stall::Reader` で待つ。
- **保護は reader の生存期間に依存しない**。reader を drop しても、再起動しても続く。再起動後は、誰かが購読する前から効く。
- **解除**: 同じ名前で、`retain_uncommitted` を false にして reader を作る（kind は問わない。作ってすぐ drop してもよい）。consumer をやめたのに解除しないと、一周した後に writer は止まり続ける。
- **開始位置**: 保護する reader を作ると、committed を開始位置まで進める（`fetch_max`）。`Oldest` / `Latest` で後ろから始めるのは、それより前を読まないと選んだことになる。進めないと、読むものがないのに古い commit が writer を止め続ける。`NotFound` の後に `Oldest` で作り直す場合も同じ。
- **commit の間隔**: consumer は、一周分（約 `H·S`）より十分小さい単位で commit しなければならない。まとめる量をそれより大きくし、時間でも区切らないと、writer は commit を、consumer は次のレコードを待って deadlock する。

**crash との関係**

- driver は、`refresh_commits()` から `prepare_flush()` までの間に await しない。よってヘッダの committed は、writer が今の tail まで進むことを許した committed 以上になる。ヘッダの tail は writer の tail 以下（§3.4）なので、保護している名前では、**どのヘッダでも `tail ≤ committed`** が成り立つ。§8.2 の主張 1 より、`[tail, head)` は上書きされていない。
- 復旧で `prev_head` に戻る場合も、tail と committed の両方を `head` 以下にするので、この関係は変わらない。
- 例外は R を増やして開き直す場合。H が減り、tail が committed を越えることがある。上書きはまだ起きていないので、open を `InvalidInput` で失敗させ、ファイルのヘッダは変えない。元の R で開くか、commit を進めるか、保護を解除してから変更する。

**永続化**

- ヘッダの `readers` の後に、保護する名前の bitmap（`retained: u64`、bit i = `readers[i]`）を置く。この領域は、これまで必ず 0 で書かれていた。**既存のファイルは「すべて保護しない」と読める**ので、version は変えない。
- 古い version の crate で開いて書き込むと、bitmap は 0 に戻り、保護が外れる。
- 設定が変わったら、commit だけが変わったときと同じように、`flush_interval` 後に header-only flush を行う。先にデータの flush があれば、それに載る。どちらより前に crash した場合は設定も失われるが、その間に上書きも起きていない（上書きには flush が必要で、flush すれば設定も載る）。

**stall の解除**

- commit は任意の thread から届く。既存の通知（§9.8）で driver を起こし、`arm` の後に、待っている位置まですべての reader と commit が進んだかを調べ、進んでいれば writer を起こす。「`arm` してから値を読む」順序は commit の永続化と同じなので、取りこぼさない理由も同じ。
- reader の `pos` は ring thread で進むので、待っている位置を**越えたときだけ** writer を起こす。commit を待っている間は reader がその位置より先を読み続けるので、`pos` が先にあるたびに起こすと、1 件読むたびに writer が無駄に再試行する。

---

## 10. 同期のまとめ

| データ | 書く人 | 読む人 | 手段 |
|---|---|---|---|
| ring メモリ | ring thread | ring thread (reader)、I/O backend、SharedSlice (hot) 保持者 | raw ptr + 範囲の不変条件 |
| write / tail / mem_low / durable / inflight_end / limit | ring thread | ring thread | `Cell<u64>` |
| write / durable / tail / mem_low / 名前付き reader の pos（観測用の mirror） | ring thread | 任意 | `AtomicU64`（Relaxed） |
| reader pos | ring thread | ring thread | `Cell<u64>` |
| 名前付き reader の一覧（観測用） | ring thread | 任意 | `Mutex`（名前を初めて使うときと `readers()` だけ） |
| reader committed | 任意 thread | ring thread（snapshot）、任意（観測用） | `AtomicU64::fetch_max`（Release）/ load（Acquire。観測用は Relaxed） |
| 生きている `CommitHandle` の数 | 任意 thread | ring thread | `AtomicUsize` |
| commit の通知 | 任意 thread | ring thread | `AtomicBool`（`armed`）+ `tokio::sync::Notify`（§9.8） |
| メモリスロットの lease | ring thread (+1)、任意 thread (−1) | ring thread | `AtomicU32`（取得は Relaxed、返却は Release、確認は Acquire） |
| lease の返却の通知 | 任意 thread（最後の lease を返した thread） | ring thread（`append`） | `AtomicBool`（`armed`）+ `Mutex<Vec<Waker>>`（§6.4） |
| FlushJob / header snapshot | ring thread | I/O backend | move（`std::sync::mpsc`） |
| ReadJob / cold read のバッファ | ring thread ⇄ read thread | ring thread（reader）、cold の SharedSlice 保持者 | move（job と oneshot）。完了後は `Arc<ColdChunk>` で consumer と共有する |
| ReadJob の queue | ring thread | read thread | `std::sync::mpsc`（受信側は read thread の間で `Mutex` により共有） |
| バッファの pool | 任意 thread（`ColdChunk` の drop） | ring thread | `crossbeam-queue::ArrayQueue` |
| flush / cold read の完了 | I/O backend | ring thread | `tokio::sync::oneshot` |
| subscribe の要求 | 任意 thread | ring thread | `tokio::sync::mpsc`（unbounded）。返事は `oneshot` |
| 購読の Event | ring thread（pump） | consumer | `tokio::sync::mpsc`（bounded） |
| 入力 | producer | ring thread | user の channel（§6.1） |
| ring thread 内の wake | ring thread | ring thread | `Cell<Option<Waker>>`、waker list |

検証の分担:

- **loom**: 自前の atomic で組んだ protocol。commit の通知（L1）と lease（6b）が対象。lease のテストは、本物の `Leases` / `Lease` を使い、ring メモリを loom の `UnsafeCell` で模す。バッファの pool は `ArrayQueue` をそのまま使い、空き待ちも無いので対象外。
- **Miri / TSan**: 実物のコードを thread 込みで動かす。ring メモリの貸し出し（flush、`SharedSlice`）が主な対象。
- **loom の対象外**: 観測用の mirror（値どうしの整合性を保証しない）、同期を std / tokio に任せている箇所（`Mutex`、channel、`oneshot`、flush の貸し出し）、ring thread 内だけの wake。

（未実装）`CachePadded` で false sharing を避けるかは、計測してから決める。

---

## 11. パフォーマンス上の工夫

- **hot path**: 空き容量の確認 + 8B ヘッダ書き込み + memcpy が中心。ほかは driver と reader を起こすかの確認と、観測用 mirror への Relaxed store 1 回だけ。atomic RMW と lock は使わない。CRC は `ChecksumMode::PerRecord` のときだけ計算する。
- **バッチ化**: user の ingest loop は `recv_many` でまとめて受け取る（§6.1）。reader の wake は、reader が待ち始めてから最初の append だけが行う（§6.2）。
- **セグメント単位の slow path**: lease、blocking reader、tail、mem_low の確認と更新はセグメントに入るときだけ。
- **位置計算**: メモリ上の位置は mask だけで求まる（M は 2 の冪）。ディスク上の位置の剰余は I/O の単位ごとに 1 回だけ。
- **prefault・huge page・事前確保**: メモリは huge page で prefault し、ファイルは最終サイズまで事前に確保する。
- **差分 flush**: 上限付きで、group commit でまとめる。
- **コピー**: buffered I/O では pwrite でユーザ空間 → page cache のコピーが 1 回あるが、I/O thread 側で行われ ring thread には乗らない。O_DIRECT ならこのコピーも無くなる（§12.3）。
- **cold read の分離**: 遅れた reader の I/O は flush と別の queue で、同時実行数にも上限がある。writer の hot path には影響しない。
- **下流への受け渡し**: zero-copy（SharedSlice）か、コピー 1 回。
- **公平性**: tokio の coop budget（mpsc の recv も参加する）に加え、大きいバッチの途中で `yield_now` して、reader や flush driver が飢餓状態にならないようにする。ring thread は CPU core に pin するとジッタが減る。
- **スケール**: ring thread 1 本で足りなくなったら、ring を shard する（thread とファイルを複数持つ）。順序は shard 内でのみ保証される。
- **allocator**: producer で alloc し ring thread で free するパターンが多いなら、mimalloc などを使うか、バッファを返却して再利用する。

---

## 12. Linux 向け I/O 最適化（sync_file_range / O_DIRECT / io_uring）

本番は Linux なので、I/O backend を段階的に最適化する。どれも `IoBackend` の裏側の変更で、ring thread の hot path（§6.3）と位置の不変条件（§3.5）は変わらない。変わるのは FlushJob の区間の丸め（O_DIRECT）と、I/O の発行方法だけ。必要な kernel version は機能ごとに書く（本番 kernel の確認は §18.2）。

### 12.1 出発点: buffered pwrite + fdatasync の課題

Phase 1（§7.3）の構成は全 OS で動くが、256 GB 級のファイルでは次の点が効いてくる:

| 課題 | 内容 |
|---|---|
| コピー | pwrite でユーザ空間 → page cache のコピーが 1 回入る。I/O thread 上で行われるが、メモリ帯域を倍使う |
| page cache の二重持ち | 書いたデータが page cache にも残る。memory window と同じデータを kernel も持ち、ファイル全体（256 GB）を流していくうちに、他の用途の cache を追い出す |
| writeback の集中 | dirty page は fdatasync のときにまとめて書かれるので、flush のレイテンシが dirty 量に比例する。`SyncMode::None` では dirty page が kernel の閾値まで溜まり、書き込み側が throttling で止められることもある |
| cold read | 最近のデータは page cache に当たって速いが、古いデータを大きく scan すると page cache を汚す |

以下の 3 つ（12.2〜12.4）は独立に選べる。推奨の組み合わせと導入順序は §12.5。

### 12.2 sync_file_range: buffered I/O のまま writeback を制御する

`sync_file_range(fd, offset, nbytes, flags)` は、指定範囲の dirty page の writeback を開始する、または完了を待つ。

- **耐久性の保証にはならない**: メタデータも device の write cache も flush しない（man page にも「extremely dangerous」と書かれている）。fdatasync の代わりではなく、writeback の **タイミングを早める** 道具として使う。
- フラグ: `SYNC_FILE_RANGE_WRITE` は、まだ writeback が始まっていない dirty page の writeback を開始し、基本的には待たずに返る（device の request queue が一杯だと block することがあるので、I/O thread から呼ぶ）。`SYNC_FILE_RANGE_WAIT_BEFORE` / `WAIT_AFTER` は、writeback の完了を待つ。
- O_DIRECT では page cache を使わないので、意味がない。

使いどころ:

1. **write-behind（先行書き出し）**: flush を待たずに、溜まったデータを少しずつ書き出しておく。
   - 位置 `written`（`durable ≤ written ≤ write`）を追加し、`write − written ≥ write_behind_bytes` になったら `[written, x)` の pwrite + `SYNC_FILE_RANGE_WRITE` を I/O thread に依頼する。ヘッダは書かず、sync もしない。flush と同じ queue に順番に流すので、I5 は保たれる。
   - flush 本体は、残りのデータとヘッダを書いて fdatasync するだけになる。fdatasync の時点で device に届いていないデータが減るので、レイテンシが安定する。RocksDB の `bytes_per_sync` と同じ考え方。
   - 先行書き出しの範囲は `[durable, write)` に含まれる。メモリ安全性（I2）とクラッシュ一貫性（§8.2 の議論は「runway 内の範囲を書く」ことしか使っていない）はそのまま成り立つ。`range_crc` は `[prev_head, head)` 全体に対して計算する（データはまだメモリにある）。
   - write-behind は O_DIRECT でも使える。その場合は write した時点で device に届くので、sync_file_range は要らない。
2. **`SyncMode::None` のときに dirty page を抑える**: fsync はしないが、`SYNC_FILE_RANGE_WRITE` で writeback を早めに始めて、dirty page の蓄積と throttling を防ぐ。
3. **page cache の解放**: durable になって十分経った範囲（例: memory window より古い範囲）に `posix_fadvise(POSIX_FADV_DONTNEED)` を発行して clean page を捨て、page cache の使用量を抑える。dirty page には効かないので、sync 済みの範囲にだけ使う。cold read が page cache に当たらなくなる、というトレードオフがある。

### 12.3 O_DIRECT

**効果**

| | buffered | O_DIRECT |
|---|---|---|
| flush のコピー | 1 回（→ page cache） | 0 回（ring メモリから DMA） |
| page cache | 使う（二重持ち、汚染） | 使わない。memory window が唯一の cache |
| flush のレイテンシ | writeback と reclaim の影響を受ける | 書いた量だけで決まり、予測しやすい |
| cold read | page cache に当たれば速い | 毎回 device から読む（自前の先読みが前提、§9.4）。DMA でバッファに直接入る |
| 整列 | 不要 | buffer のアドレス・file offset・長さを整列する必要がある |

256 GB 級のディスクを、メモリ上の自前の window と組み合わせて使うこの設計では、page cache を挟む利点がほとんど無い。**本番の推奨は O_DIRECT**。

**整列**

- 必要な整列は `statx(STATX_DIOALIGN)`（6.1〜）の `stx_dio_mem_align` / `stx_dio_offset_align` で取得する。block device にも使える。取れない場合は logical block size（`BLKSSZGET`）か 4096 を使う。以下、この値を `BLK` と書く。
- RingMemory（2 MiB 整列）、セグメント（S は 4 KiB の倍数）、ヘッダスロット（4 KiB）、data region の開始位置（0x2000）は、すでに 4 KiB に揃っている。
- flush の範囲 `[start, end)` はレコード境界なので、BLK に揃っているとは限らない。次のように丸める:
  - **先頭**: `blk_floor(start)` まで切り下げる。`[blk_floor(start), start)` は、前回の flush で書いたのと同じバイト列を ring メモリからもう一度書くことになる。device は logical block 単位で atomic に書く（NVMe の電源断時の atomic write 単位は最小でも 1 logical block）。途中で切れても各 block は新旧どちらかになり、既に durable な部分は新旧で同じ内容なので壊れない。
  - **末尾**: `[blk_floor(end), end)` を BLK 長の **bounce buffer** にコピーし、残りを 0 で埋めて書く。ring メモリの `end` より後ろは writer が並行して書き込んでいる最中なので、DMA の読み出し元にしない。中身は head より後ろなのでどうせ使われないが、書き換え中のメモリを device に渡すのは避ける（DIO 中のバッファ書き換えで checksum 不一致を起こす FS もある）。コピー量は flush あたり BLK 未満。
  - 次の flush は `blk_floor(end)` から ring メモリで書き直すので、bounce で書いたブロックも正しい内容で上書きされる。
  - 小さい flush を頻繁に行うと、flush あたり最大 2 block 分の余分な書き込みが発生する（buffered でも writeback はページ単位なので、ほぼ同じ）。
- 先頭を切り下げると、I/O backend が読む ring メモリは `[blk_floor(durable), …)` に広がる。それでもセグメントは BLK 整列なので、同じセグメント内に収まる。§8.2 の主張 2 はそのまま成り立つ。
- ヘッダの読み書き、復旧時の読み込み、cold read も、同じ fd で O_DIRECT で行う。同じファイルに buffered と direct を混ぜると、page cache との一貫性の問題が起きる。

**耐久性**

- O_DIRECT は page cache を通らないだけで、**device の volatile write cache には残りうる**。電源断に耐えるには、引き続き fdatasync（または DSYNC write）が要る。
- written extent への上書きでファイルサイズも変わらない場合、fdatasync は journal commit を伴わず、device の cache flush だけになる。
- PLP（power loss protection）付きの enterprise NVMe は、volatile write cache を持たないと報告する（`/sys/block/<dev>/queue/write_cache` が `write through`）。この場合 cache flush はほぼ no-op になる。fdatasync のコストは device に大きく依存するので、§12.6 の方法で事前に測る。

**`SyncMode::Dsync`（RWF_DSYNC）**

- `pwritev2(..., RWF_DSYNC)`（4.7〜）は、その write 1 回だけに O_DSYNC の意味を持たせる。io_uring の write にも同じフラグを付けられる。
- iomap を使う FS（XFS、ext4）の direct I/O では、written extent への純粋な上書き（メタデータ更新が要らない）で、device が FUA に対応しているか volatile write cache を持たなければ、完了後の cache flush の代わりに **FUA 付きの write** になる（`fs/iomap/direct-io.c`）。unwritten extent への書き込みや、メタデータの更新が必要な場合は、通常の sync にフォールバックする。
- これを使うと、2 通りの flush ができる:
  - **(a) 並行**: data と header を並行して DSYNC で書き、両方の完了で flush 完了とする。fdatasync は不要。header と data の永続化順序は保証されないので、`range_crc` は引き続き必要。
  - **(b) 順序付き**: data を DSYNC で書き、その **完了後に** header を DSYNC で書く。header が永続化されていれば data も永続化済みなので、`range_crc` が無くても一貫する。§8.1 の 2 回 fsync 方式と同じ順序を、FUA で安く実現する形になる。device への往復は 2 回になる。
- FUA に対応していない device では、kernel が write ごとに cache flush を発行するので、かえって遅くなりうる。`Data`（fdatasync 1 回）と測り比べて選ぶ。

**事前確保が効いてくる**

- fallocate しただけのファイルは unwritten extent のまま。最初の一周はそこへの書き込みになるので、extent の変換（メタデータの更新）が journal に乗り、fdatasync が重くなる。FUA の最適化も効かない。§5.1 の `ZeroFill`（または `WriteZeroes`、block device）を使う。
- `FALLOC_FL_WRITE_ZEROES`: device の write zeroes コマンドを使って、0 で埋めた written extent を割り当てる fallocate のモード。Linux 6.17 で追加された（ext4 などが対応）。NVMe の DEAC などを使えば、実際に 0 を書かずに済む。使えなければ `ZeroFill` に fallback する。

**ファイルシステム**

- ext4 / XFS、または raw block device を推奨する。
- Btrfs（data checksum 有効）は、DIO 中にバッファが書き換わると checksum 不一致を起こしうるので推奨しない。
- テストで使う tmpfs などの O_DIRECT 非対応の FS では、`direct = false` に fallback できるようにしておく。

**ページの pin**

- O_DIRECT の I/O ごとに、kernel はユーザページを pin する。huge page で確保していれば、pin するページ数が減る。io_uring の fixed buffer にすれば、登録時に 1 度 pin するだけで済む（§12.4）。

### 12.4 io_uring

**この設計にもたらすもの**

1. **submit をまとめられる**: 1 回の flush（data の区間 + bounce block + header、さらに fsync）を、1 回の `io_uring_enter` で投入できる。pwrite を順に呼ぶより syscall が減り、区間どうしも並行に処理される。
2. **fixed buffer**: RingMemory、ヘッダ用バッファ、bounce buffer、cold read の pool を起動時に登録する（`IORING_REGISTER_BUFFERS`）。`WRITE_FIXED` / `READ_FIXED` を使えば、I/O ごとのページ pin を省ける。ring のメモリは長寿命で固定サイズなので、相性がよい。
   - 登録できるのは 1 バッファあたり最大 1 GiB。RingMemory は 1 GiB ごとに分けて登録する。
   - 登録したメモリは pin され、CAP_IPC_LOCK が無ければ RLIMIT_MEMLOCK に計上される。systemd なら `LimitMEMLOCK=` を設定する。
3. **cold read を高い queue depth で出せる**: thread pool なしで、複数の reader の先読みを同時に in-flight にできる。
4. **I/O thread を無くせる**（下の構成 B）: ring thread が直接 SQE を積み、完了を受け取る。thread 間の handoff と context switch が無くなる。

**flush job から SQE への対応と、順序の注意**

```
data piece 0..k  (WRITE_FIXED、互いに独立)  ┐
bounce block     (WRITE_FIXED)              ├ まとめて投入し、並行に処理させる
header           (WRITE_FIXED)              ┘
  ↓ すべての CQE が成功したら
fsync            (IORING_OP_FSYNC + IORING_FSYNC_DATASYNC)
```

- io_uring の fsync は、**同時に in-flight な write の完了を待たない**。write の CQE をすべて受け取ってから fsync を投入する。syscall が 1 回増えるが、単純で確実。
- `IOSQE_IO_LINK` を使うと、「前の SQE が成功したら次を開始する」chain を組める。途中で失敗すると、残りは `-ECANCELED` で完了する。chain は直列なので、data → header → fsync を chain にすると、区間どうしの並行性は失われる。
- `IOSQE_IO_DRAIN` を付けた SQE は、それより前に投入した **すべての** SQE が完了するまで開始されない。また、それより後の SQE も、DRAIN の SQE が完了するまで開始されない。cold read と同じ ring に投入している場合に付けると、flush が cold read を待たされる。使わないか、flush 用と cold read 用で ring を分ける。
- §12.3 の `Dsync` (b) は、data の CQE をすべて待ってから header を投入すれば実現できる（data が 1 区間なら `IOSQE_IO_LINK` で `data(DSYNC) → header(DSYNC)` と書ける）。

**構成の選択肢**

| | 構成 | 利点 | 欠点 |
|---|---|---|---|
| A | I/O thread の中で io_uring を使う。job を受け取り、SQE を積み、CQE を待ってから oneshot で返す | 変更は `IoBackend` の内側だけ。submit のまとめ、fixed buffer、cold read の並行化の効果はすべて得られる | thread 間の handoff は残る |
| B | ring thread が直接 io_uring を操作する。完了は eventfd（`IORING_REGISTER_EVENTFD`）を tokio の `AsyncFd` で待つ | handoff と context switch が無くなる。flush の完了から reader の wake までが最短になる | submit の syscall と、O_DIRECT の block layer への投入処理が ring thread 上で走る。CRC の置き場所を考え直す必要がある（下記） |
| C | io_uring ベースの runtime（tokio-uring / monoio / glommio）に置き換える | — | runtime ごと替わり、tokio の mpsc / time / LocalSet と混ぜにくい。採用しない（§15） |

- **推奨: まず A**。O_DIRECT + fixed buffer の効果を A で測る。プロファイルで thread 間の handoff（flush 完了の通知、cold read の完了）が目立つ場合にだけ、B に進む。
- **B の詳細**:
  - `IORING_SETUP_SINGLE_ISSUER`（6.0〜。submit するのは ring thread だけ）と `IORING_SETUP_DEFER_TASKRUN`（6.1〜。完了処理を、ring thread が回収しに行くまで遅らせる。hot path が割り込まれない）を使う。
  - DEFER_TASKRUN では、eventfd で起きた時点ではまだ CQE が CQ に載っていない。`io_uring_enter(GETEVENTS)` で遅延された完了処理を走らせてから、CQ を読む。
  - submit は `io_uring_enter(to_submit, min_complete = 0)` で行い、完了を待たない。O_DIRECT の write は、まず block せずに投入を試み、block しそうなら kernel 内の io-wq worker に回される。ring thread が I/O の完了を待って止まることはない。
  - `range_crc` の計算が ring thread に移る。選択肢は 2 つ。
    - append の直後に、memcpy した直後（cache に乗っている）のデータに crc32c をインクリメンタルに掛ける。ハードウェア命令で十分速いが、ingest のスループットにはいくらか効く（要計測）。
    - `Dsync` (b) を使い、`range_crc` 自体を不要にする。
  - SQPOLL（`IORING_SETUP_SQPOLL`）を使うと submit の syscall も消えるが、kernel thread が CPU を 1 つ使い続ける。プロファイルで syscall が目立つときだけ使う。

**安全性（Rust）**

- SQE が参照するバッファは、CQE を受け取るまで有効でなければならない。
  - ring メモリ: 範囲の貸し出し（I2）により、in-flight 中の範囲は writer が書かない。RingMemory の解放は、すべての CQE を回収してから行う。shutdown では drain し、drain できない異常系では解放せずに leak する。
  - pool のバッファ / bounce buffer / ヘッダ用バッファ: in-flight の表が所有し、CQE を受け取ってから返す。
- I/O の寿命を Future の drop に結びつけない。Future を drop して cancel したつもりでも kernel は I/O を続ける、という io_uring runtime によくある落とし穴を避けるため、in-flight の操作は表で明示的に管理する。

**運用上の注意**

- 環境によっては io_uring が使えない。`kernel.io_uring_disabled` sysctl で無効化されている場合、コンテナの seccomp で拒否されている場合、組織の方針で無効化されている場合などがある。起動時に `io_uring_setup` を試し、失敗したら ThreadBackend に fallback してログに出す。
- crate は low-level な `io-uring`（tokio-rs）を使う。

### 12.5 推奨構成と導入順序

| Phase | 構成 | 主な効果 | 前提 |
|---|---|---|---|
| 1 | ThreadBackend + buffered + fdatasync（option: write-behind、sync_file_range、fadvise） | 全 OS で動く基準線 | なし |
| 2 | + O_DIRECT + `ZeroFill`（または raw block device） | flush のコピーが 0。page cache を使わない。レイテンシが安定する | ext4 / XFS / block device |
| 3 | UringBackend（構成 A）+ fixed buffer。cold read も io_uring で行う | syscall とページ pin の削減、cold read の並行化 | io_uring が使える kernel と環境 |
| 4 | 構成 B、`Dsync`、SQPOLL など | handoff の除去、sync の削減 | プロファイルで必要と分かった場合のみ |

- Phase ごとに §12.6 の計測を行い、次に進むかを決める。
- どの Phase でも、ring thread の hot path（§6.3）とクラッシュ一貫性の議論（§8）は変わらない。

### 12.6 事前確認と計測

device と kernel の確認:

```sh
uname -r
cat /sys/block/nvme0n1/queue/logical_block_size /sys/block/nvme0n1/queue/physical_block_size
cat /sys/block/nvme0n1/queue/write_cache      # write back（volatile cache あり）/ write through
nvme id-ctrl /dev/nvme0 | grep -iE 'vwc|awupf'  # volatile write cache の有無、電源断時の atomic write 単位
findmnt -no FSTYPE,OPTIONS -T /path/to/ring
```

fio で、sync の方式ごとのレイテンシを先に測る（`--overwrite=1` で先にファイルを書いておき、unwritten extent の影響を除く）:

```sh
# O_DIRECT write + 毎回 fdatasync（SyncMode::Data に相当）
fio --name=data --filename=/path/ring.test --size=8G --overwrite=1 --direct=1 \
    --rw=write --bs=64k --ioengine=io_uring --iodepth=1 --fdatasync=1
# O_DSYNC write（FUA が効くか。SyncMode::Dsync に相当）
fio --name=dsync --filename=/path/ring.test --size=8G --overwrite=1 --direct=1 \
    --rw=write --bs=64k --ioengine=io_uring --iodepth=1 --sync=dsync
```

crate 側の計測:

- flush レイテンシのヒストグラム（p50 / p99 / p99.9）を、flush サイズごとに取る。
- ingest のスループットと、ring thread の CPU の内訳（perf で memcpy / syscall / CRC の割合を見る）。
- cold reader を 0 / 1 / 4 本動かしたときの、flush レイテンシと ingest スループットへの影響。
- Phase どうしの比較は、同じ device・同じ FS で行う（macOS の数値は参考にしない、§7.6）。

---

## 13. エラー処理とシャットダウン

- **flush の I/O エラー**: 完了通知が `Err` なら `durable` を進めない。データはメモリに残っていて上書きされないので（I2）、`flush_interval` 後にリトライする（その間は barrier や Stall でも急がない）。連続して `max_flush_retries` 回を超えて失敗したら `Failed` 状態にする。
  - `Failed` では append が `AppendError::Failed` を返し、`flush` / `shutdown` / `RingDriver::run` は原因のエラーを返す。hot read はそのまま使える。
  - Linux は fsync に失敗した後、dirty page を clean として扱うことがある。そのため、同じ fd で fsync を再試行して成功しても信用しない。ファイルを開き直して `[durable, write)` を書き直し、それから sync する（失敗後の次の job の前に `Storage::reopen`）。
  - 書き直す前に process が終わった場合（`Failed` になって再起動した場合など）は、復旧の手順 2 で最後の flush を書き直す（§8.3）。
  - テストでは、`SimStorage` の sync の失敗を Linux に合わせて扱う。未 sync の書き込みを捨て、開き直すまでは sync が成功を返しても何も永続化しない（`crash_sim` の `FailNextSync`）。O_DIRECT なら page cache を介さないので、書き直しの元はもともと ring メモリになる。
- **cold read の I/O エラー**: その reader に `Err(ReadError::Io)` を返す（2 回リトライし、計 3 回失敗した後）。writer と他の reader には影響しない。reader 側で、リトライするか、seek して飛ばすかを決める。
- **ディスクフル**: ファイルを事前に確保しているので、運用中は発生しない。
- **シャットダウン**: `Ring::shutdown()` が呼ばれるか、すべての `Ring` handle が drop されたら、次の順に進める（入力 channel は user のものなので、channel の close を見て `shutdown` を呼ぶのは user 側）。`shutdown()` の future は 4 が終わったら resolve する。
  1. append を拒否し（`AppendError::Closed`）、残りの data を flush する。この間も cold read は続ける
  2. 生きている `CommitHandle` を持つ名前がすべて書き込み位置まで commit するか、その handle がすべて drop されるまで待つ。`Config::shutdown_timeout`（デフォルト 5 秒、0 なら待たない）を過ぎたら、その時点の commit で先に進む（再起動後に重複がありうる）。名前の無い reader は待たない
     - commit の後に padding しか残っていなければ、書き込み位置まで commit したとみなす。append が次のセグメントへ移ってから stall すると、書き込み位置は padding の後ろへ進むが、consumer が commit できるのは最後のレコードの終端（padding の手前）まで。commit の位置にある終端マーカーをメモリから読んで判定する（M ≥ 2 なので、直前のセグメントは必ずメモリにある。復旧直後は §8.3 の手順 4 で読み込んである）
     - Reader ではなく handle の数で判定する。remote の購読では、Reader が全件を配り終えて消えた後に、consumer が最後の commit をするため
     - そのため、すべて読み終えた reader には、最終ヘッダを待たずに `Closed` を返す（remote なら購読が終わる）。`Durable` の reader には、残りの data がすべて durable になってから返す。最終ヘッダを待つと、`Closed` の後に最後の commit をする consumer と、その commit を待つ shutdown が、timeout まで待ち合う
  3. data がすべて durable になった後、ヘッダだけの flush で `CLEAN_SHUTDOWN` フラグを立てる。commit もこのヘッダに載せる。フラグを data と同じ flush で立てると、フラグ付きのヘッダだけが残りうる（§8.3）。次の起動後の最初の flush でフラグは消える
  4. flush thread を join し、続いて read thread を join する（発行済みの cold read は、終わるまで待つ）。ディスク上に未読のレコードが残った reader には `ReadError::Unreachable` を返す（remote なら `Event::Error`）
  5. RingMemory は、最後の参照が無くなったときに解放される（すべての I/O が終わった後）
- **driver の停止**: `RingDriver` が close 前に drop されたら（spawn し忘れ、runtime の drop など）、ring を `Failed` にする。flush の完了を待っている task が永久に待たないようにするため。
- **ring thread の panic**: I/O thread は channel が close されたことで終了する。ディスク上は、最後に完了した flush の時点で一貫している。io_uring で in-flight の操作が残っている可能性がある場合は、RingMemory を解放しない（§12.4）。

---

## 14. 設定とサイジング

「未実装」と書いた項目は、まだコードに無い。

```rust
pub struct Config {
    pub path: PathBuf,                // 通常のファイル（block device は未実装）
    pub segment_size: u32,            // S: 2 の冪。例 1 MiB（作成時のみ）
    pub disk_segments: u32,           // D: 任意。例 262_144 → 256 GiB（作成時のみ）
    pub memory_segments: u32,         // M: 2 の冪。例 1024 → 1 GiB（再起動時に変更可）
    pub runway_segments: u32,         // R ≤ M − 1。例 64 → 未永続化データは最大 64 MiB
    pub flush_interval: Duration,     // 未 flush データが残る時間の上限。リトライの間隔も兼ねる。例 10 ms
    pub flush_threshold: u64,         // これだけ溜まったらすぐ flush する（0 = 毎回）。R·S より十分小さくする。例 4 MiB
    pub max_flush_retries: u32,       // 連続でこの回数を超えて flush に失敗したら Failed。例 5
    pub max_flush_bytes: u64,         // S の倍数かつ ≤ R·S。例 16 MiB
    pub write_behind_bytes: Option<u64>,  // 未実装（§12.2）。例 Some(1 MiB)
    pub sync: SyncMode,               // None | Data | Full（Dsync は未実装）
    pub io: IoConfig,
    pub checksum: ChecksumMode,       // None | PerRecord
    pub cold_chunk: u32,              // 未実装（今は S 固定）。cold read の単位
    pub cold_readahead: u32,          // reader ごとの先読み数。例 4
    pub cold_max_inflight: u32,       // 全体の cold read の同時 in-flight 数。例 16
    pub cold_guard_segments: u32,     // writer があとこのセグメント数進むと tail が越える範囲には、cold read を発行しない（§9.4）。例 cold_readahead + 1
    pub shutdown_timeout: Duration,   // shutdown で名前付き reader の commit を待つ上限（§13）。例 5 秒。0 なら待たない
    pub warm_segments: u32,           // 起動時にメモリへ読み込む直前のセグメント数。例 0
}

pub struct IoConfig {
    pub backend: Backend,             // 未実装。Thread | Uring { sqpoll: bool }（Uring が使えなければ Thread に fallback）
    pub direct: bool,                 // 未実装。O_DIRECT（Linux。使えない FS なら fallback）
    pub preallocate: Preallocate,     // ZeroFill | Fallocate（WriteZeroes は未実装。block device では無視）
    pub cold_read_threads: u32,       // cold read 用の thread の数。例 2
}
```

ヘッダに保存する reader 名の上限は、設定ではなく定数（`MAX_READERS` = 64）。

サイジングの指針:

- **メモリ使用量**: `M·S` + cold read のバッファ（最大 `cold_max_inflight × cold_chunk`）+ ヘッダと bounce 用の小さなバッファ。reader の数や遅れには比例しない。
- **M（hot window）**: 大きいほど、遅れた reader が cold に落ちにくい。runway より十分大きくする（例: `M ≥ 4R`）。
- **R（runway）**: `R·S ≥ 入力レート × (flush_interval + flush 所要時間の p99) × 2〜4`。足りないと `Stall::Durability` が発生する。
- **D**: `ディスク容量 / S`。保証される履歴量は `H·S = (D − 1 − R)·S`。
- **S**: 大きくすると slow path の頻度と padding 率が下がり、cold read の単位も大きくなる。小さくすると tail や lease の粒度が細かくなる。最大レコードサイズよりも十分大きくする。
- **cold read の帯域**: 遅れた reader が追いつくには、cold read の帯域（と下流の処理速度）が入力レートを上回る必要がある。足りない分は `cold_readahead` と `cold_max_inflight` で調整する。
- **1 flush の時間**: 最大でおよそ `max_flush_bytes / ディスクの書き込み帯域 + sync の時間`。

例（256 GiB のディスク、メモリ 1 GiB 程度）:

| 項目 | 値 |
|---|---|
| S | 1 MiB |
| D | 262 144（256 GiB） |
| M | 1024（1 GiB） |
| R | 64（64 MiB） |
| 履歴 `H·S` | 約 256 GiB − 65 MiB |
| cold read のバッファ | 16 × 1 MiB = 16 MiB |
| メモリ合計 | 約 1.1 GiB |

---

## 15. 検討した代替案

| 案 | 採用しなかった理由 |
|---|---|
| ring 全体をメモリに持つ（改訂前の前提） | 256 GB はメモリに乗らない |
| 遅れた reader が読むまで、メモリのデータを解放しない | メモリ使用量が reader の遅れに比例して増える。データはディスクにあるので、cold read で読む方が安い |
| `Arc<Mutex<Ring>>` | 読み書きのたびに lock を取る。flush 中は lock を長く保持するか、コピーが必要になる |
| ダブルバッファ（flush 時に別バッファへコピー） | ring thread 上で余計な memcpy が発生する。貸し出し方式ならコピーは要らない |
| ファイルを mmap して ring にする | 256 GB の file を mmap すると、どこをメモリに置くかを kernel に委ねることになり、reader の page fault が hot path のジッタになる。writeback 後のページに書くと write-protect fault が起き、I/O エラーは SIGBUS になる |
| `tokio::fs` | 内部で spawn_blocking + バッファへのコピーを行う |
| flush ごとに `spawn_blocking` | handoff のコストがかかり、順序の保証も自前で行う必要がある |
| io_uring ベースの runtime に置き換える（tokio-uring / monoio / glommio） | runtime ごと替わり、tokio の mpsc / time / LocalSet と混ぜにくい。`io-uring` crate を I/O backend の中で直接使えば、効果のほとんどは得られる（§12.4） |
| cold read を page cache に任せ続ける（buffered pread のみ） | Phase 1 ではこれを使う。256 GB の scan で page cache を汚し、レイテンシが読みにくいので、本番は O_DIRECT + 自前の先読みに移る（§12.3） |
| producer が ring に直接 claim する（Disruptor 型の MPSC） | copy-in を無くせるが、producer 側で atomic RMW が必要になり、channel 前提の要件とも合わない。ring thread のスループットが限界になったら検討する |
| fsync 2 回方式（data → header） | `range_crc` が不要で単純になるが、fsync の回数が 2 倍になる。Linux + FUA 対応 device なら、`Dsync` (b) で同じ順序を安く実現できる（§12.3） |

---

## 16. モジュール構成と実装計画

### 16.1 モジュール構成

```
src/
  lib.rs          公開 API の re-export                                             [済]
  config.rs       Config, IoConfig, SyncMode, ChecksumMode, Preallocate            [済]
  pos.rs          位置の演算（seg_start, mem_off, disk_off, tail / mem_low の規則）— 純粋関数  [済]
  frame.rs        Frame のエンコード / デコード（§4.2）                             [済]
  memory.rs       RingMemory（アラインされた ring バッファ、frame の読み書き）       [済]
  header.rs       ヘッダ（A/B 面、CRC、ReaderSlot）（§5.2）                         [済]
  core.rs         RingCore: append（fast / slow path）、flush の準備 / 完了、hot read、不変条件  [済]
  recovery.rs     復旧手順（§8.3）、range_crc                                       [済]
  ring.rs         公開ハンドル Ring / RingDriver（tokio の LocalSet 上で動く）       [済]
  io/
    mod.rs        Storage / IoBackend / ColdReads trait、FlushJob、ReadJob、Flusher [済]
    thread.rs     FileStorage, ThreadBackend（flush 用）, ReadThreads（cold read 用）[済]
    prealloc.rs   事前確保（ZeroFill / Fallocate）                                  [済]
    sim.rs        SimDisk / SimStorage（クラッシュと I/O エラーの注入）、HeldReads（cold read の完了の制御）  [済]
    (SimBackend)  flush の遅延の注入（§7.3）                                        [未]
  reader.rs       local reader（Lossy / Blocking、Visibility、LagPolicy、next_shared）  [済]
  commit.rs       CommitHandle、commit の永続化と driver への通知                    [済]
  monitor.rs      RingMonitor（他 thread から位置を観測する）                       [済]
  remote.rs       RingHandle、Subscription、pump、Delivery                          [済]
  cold.rs         cold read（ディスクからの読み出し）、chunk の共有                  [済]
  loom/           std（と tokio の Notify）と loom の型を切り替える                 [済]
  shared.rs       SharedSlice（zero-copy の受け渡し）、BufPool、ColdChunk           [済]
  lease.rs        メモリスロットの lease と、返却を待つ append の wake              [済]
  io/direct.rs    O_DIRECT backend、sync_file_range / fadvise                       [未]
  io/uring.rs     io_uring backend                                                  [未]
```

テストは `src/tests/`（proptest は `crash_sim` と `cold_sim`。loom のテストは `loom_*.rs`）と `tests/local_runtime.rs`、例は `examples/local_runtime.rs`、ベンチは `benches/throughput.rs`。
`[済]` は実装済み、`[一部]` は一部のみ、`[未]` は未着手。

### 16.2 実装計画と進捗

| 区切り | Step | 内容 | 状態 |
|---|---|---|---|
| M1 | 1 | コア: 位置演算、frame、メモリ、ヘッダ、config、`RingCore`（append / flush の準備と完了 / hot read）、per-record CRC | 完了 |
| M1 | 2 | ThreadBackend での flush、ヘッダ書き込み、クラッシュからの復旧（`warm_segments`、R を増やしたときの header-only flush を含む）、SimDisk によるクラッシュシミュレーション | 完了 |
| M2 | 3 | tokio への組み込み: `append`、barrier（`flush`）、`shutdown`、`RingDriver`。ingest は user 側（§6.1） | 完了 |
| M2 | 4 | reader（Lossy / Blocking）、remote pump、commit の永続化 | 完了 |
| M3 | 5 | cold read（`LagPolicy` と `cold_guard_segments` を含む、§9.9）、Blocking reader の本来の挙動、graceful shutdown | 完了 |
| M3 | L1 | loom の導入と commit 通知の検証・修正（Step 6 の前に行う） | 完了 |
| M3 | 6 | SharedSlice（zero-copy の受け渡し）、`Delivery::Shared` | 完了 |
| 後回し | 7 | O_DIRECT、事前確保の Linux 向けの方式、sync_file_range / fadvise | 一部（`Preallocate::Fallocate` は実装済み） |
| 後回し | 8 | io_uring | 未着手 |

#### Step 3 の内訳

- [x] `Ring` / `RingDriver`（`!Send`、`LocalRuntime` または `LocalSet` 上で動かす）
- [x] `append`（`try_append` と、stall を待つ async 版）
- [x] `flush`（barrier）、`shutdown`（clean shutdown ヘッダ）
- [x] driver による定期 flush（`flush_interval` / `flush_threshold`）、flush の再試行（`max_flush_retries`）と失敗時の Failed 状態
- [x] `read_hot`（貸し出し方式）と、読んでいる間の append の保留
- [x] example / 結合テスト（`examples/local_runtime.rs`, `tests/local_runtime.rs`）
- ~~入力 channel を `Ring` 側で受ける ingest task~~ → crate の責務にしない（§6.1）

#### Step 4 の内訳

1 項目 = 1 commit。各 commit でテストまで通す。「暫定」と書いた挙動は、Step 5 で本来の挙動に置き換えた。

- [x] 4a. local reader の登録と同期の読み出し: `Reader` の登録 / 解除（drop）、`read_with` / `read_batch_with` / `position` / `seek`、Lossy、`Visibility::{Written, Durable}`。cold read が無いので、`pos < mem_low` になったら暫定で `Lagged` を返して `mem_low` へ進める（§9.2、§9.5）
- [x] 4b. 待機と wake: reader が async に次のレコードを待つ。`Written` は append で、`Durable` は flush の完了で起こす。待っている reader がいるときだけ起こし、起きた reader がまとめて読む（§6.2）
- [x] 4c. Blocking reader: 暫定で、reader の pos がメモリ window から外れるセグメント移動を `Stall::Reader` で止める。reader が進んだら writer を起こす（§6.3、§6.4）
- [x] 4d. commit の永続化: `CommitHandle`（Send、`fetch_max`）、ヘッダの reader 名とスロット（最大 `MAX_READERS`）、commit だけが変わったときの header-only flush、復旧後の `StartAt::Committed`（§7.1、§9.8）
- [x] 4e. 位置の atomic mirror: write / durable / tail / mem_low / reader の pos を `AtomicU64` で公開し、他 thread から観測できるようにする（§7.4 の 3、§9.1）
- [x] 4f. remote reader: `RingHandle`（Send）、control channel、`subscribe` と pump task、`Event::{Data, Lagged}`。配送はコピーだけ（`Delivery::Shared` は SharedSlice が要るので 6d で入れた）（§9.7）

#### Step 5 の内訳

1 項目 = 1 commit。5a → 5b の順に依存し、5c〜5e は 5b の後なら順不同。5f は 5c の後（どちらもシャットダウンの手順を変える）。

- [x] 5a. cold read の I/O 経路: `ReadJob` と、flush とは別の queue で動く cold read 用 thread（`ReadThreads`）、固定サイズバッファの pool（バッファの整列は Step 7 で入れる。Step 5 ではバッファが ring thread から出ないので、単一 thread 用でよい。他 thread への返却は 6c で入れた）。テスト用に、cold read の完了を止めておいて任意の順で返せる仕組み（`HeldReads`）と、read の I/O エラーの注入を入れる（§7.3、§9.4）
- [x] 5b. Reader の cold read: `tail ≤ pos < mem_low` の reader が chunk（1 セグメント、`cold_chunk` = S）を発行し、`cold_readahead` 個を先読みする。全体の in-flight は `cold_max_inflight` で抑える。完了時に I6 の検査をし、通った chunk から `read_with` / `read_batch_with` で読む。`pos ≥ mem_low` になったら hot に戻る。`ready()` は chunk の完了も待つ。Lossy の `Lagged` の判定を `pos < mem_low` から `pos < tail` に変え、再開位置は暫定で tail とする（5d で `LagPolicy` に置き換えた）。テストは、完了の順序とクラッシュを混ぜる proptest（cold read 競合テスト）で、I6 に落ちた chunk を使わないことと、読めた内容が oracle と一致することを確かめる（§9.3、§9.4）
- [x] 5c. cold read のエラーとシャットダウン: I/O エラーは 2 回リトライしてから `ReadError::Io` を返す（writer と他の reader には影響しない）。shutdown では in-flight の完了を待ってから read thread を閉じる（発行を止める時点は 5f で変えた）。remote pump は `Event::Error` で伝える（§13）
- [x] 5d. `LagPolicy` と `cold_guard_segments`: Lossy reader の再開位置を `ReaderOptions::lag_policy`（`Oldest { slack_segments }` / `Hot` / `Latest`）で選ぶ。tail から `cold_guard_segments` 以内には cold read を発行せず、その時点で `Lagged` にする（§9.4、§9.9）
- [x] 5e. Blocking reader の本来の挙動: writer を止める条件を「reader の pos がメモリ window から外れる」から「`tail(seg_start(g)) ≤ min(blocking reader の pos)` が破れる」（ディスク一周分の遅れ）に変える。あわせて M2 の暫定の制限を外す: メモリ window より古い commit 位置から Blocking reader を作れる（`NotFound` をやめる）、`seek` は `tail` 以降なら受け付ける（§6.3、§9.2）
- [x] 5f. graceful shutdown: shutdown の途中の commit が失われ、再起動後に同じレコードを受け取り直す（重複）のを防ぐ。生きている `CommitHandle` を持つ名前（local reader、remote の購読、clone した handle を含む）がすべて書き込み位置まで commit するか、その handle がすべて drop されるのを、`shutdown_timeout` まで待ってから最終ヘッダを書く。待つ間も cold read は続け、最終ヘッダの後に read thread を閉じる。未読のレコードがディスク上に残った reader には、`Closed` ではなく `ReadError::Unreachable`（remote なら `Event::Error`）を返す（§13）

対象外（必要になったら入れる）: `cold_chunk < S` の分割読み（§9.4）、`ColdCache` による複数 reader 間の chunk 共有（§9.4）。

#### loom の導入（L1）

Step 6 から独立した項目。対象の commit 通知がすでに master にあったので、Step 6 の前に行った。

- [x] L1. loom の導入と commit 通知の検証・修正（§9.8）:
  - **導入**: `src/loom/` で std と loom の型を切り替える（tokio と同じ構成）。条件は `cfg(all(test, loom))` なので、loom は `cfg(loom)` のときだけの dev-dependency で済む。実行方法と CI は `docs/ci.md` §2.7。
  - **本番のコードを検査する**: slot ごとの操作を `CommitSlot`、通知を `CommitWake` にまとめ、loom のテストからも同じ型を使う。
  - **`Notify` もモデルに差し替える**: tokio が loom の型に切り替わるのは tokio 自身のテストだけ（`cfg(all(test, loom))`）で、loom は `Notify` の内部を追跡できない。モデルは、待つ前に来た通知を 1 つ残す（permit）。tokio の `Notify` 自体は検証の対象外。
  - **検証**: commit、最後の handle の drop、2 つの slot への同時の commit、handle が無くなったときに最後の commit が見えることを確かめる。driver には timer などの別の起きる要因を持たせず、取りこぼしを deadlock として検出する。
  - **修正**: 修正前は 4 件とも deadlock した。driver 側を `armed.swap(true, AcqRel)` に直した。

#### Step 6 の内訳

1 項目 = 1 commit。6a → 6b → 6c → 6d の順に依存する。6b は L1 で導入した仕組みを使う。

- [x] 6a. hot の `SharedSlice` と lease: メモリスロットごとの lease 数（`AtomicU32` × M）、`Reader::next_shared(max_bytes)`（セグメント内の連続したレコード列に lease を付けて返す）、`SharedSlice::{records, start_pos, end_pos}`、drop での lease の返却。writer はセグメントに入るときだけ lease を確認し、残っていれば `Stall::Lease` で止まる。他 thread で最後の lease が返ったら writer を起こす（waker を登録してから lease 数を確認し直し、wake の取りこぼしを防ぐ）（§6.3、§6.4、§9.6）
  - **設計からの変更**: `AtomicWaker` ではなく waker のリストにした。`append` で待つ task は複数あり、どれもキャンセルされうるので、最後に登録した waker だけでは他の task が起きない（通常のテストと loom で確認した）。
  - `cold_sim` の proptest でも、保持中のスライスの中身が変わらないことを操作のたびに確かめる。
- [x] 6b. lease の検証: lease の返却と writer の待機の protocol を loom で検査する（`src/tests/loom_lease.rs` の 5 件。本物の `Leases` / `Lease` を使い、ring メモリは loom の `UnsafeCell` で模す）。確かめるのは、最後の lease が返ったときに writer の wake を取りこぼさないこと、別のスロットの返却で早く起こされても自分のスロットで起こされること、待っている複数の append がすべて起きることと、consumer の読み取りが writer の上書きより先に終わること。他 thread が `SharedSlice` を読んでいる間に writer がスロットを再利用しないことを、実物のコードでも Miri / TSan で確かめる（`src/tests/shared.rs` の `consumers_race_with_the_writer`）（§9.6）
  - わざと入れた bug で確かめた。writer が lease を無視する bug は Miri と TSan が、lease の返却を Relaxed にする bug は 3 つすべてが検出した。`is_free` の load を Relaxed にする bug は loom と TSan だけが検出し、Miri（3 seed）は検出しなかった。
  - TSan は CI に入っていない（手元の macOS arm64 で確認した。`docs/ci.md` §2.8）。
- [x] 6c. cold の `SharedSlice`: cold read の chunk を `Arc` で共有して `SharedSlice` にする（writer には影響しない）。バッファの pool への返却が他 thread から起こるので、5a の pool を lock-free な queue（`ArrayQueue`）に変えた。空き待ちの通知は無いので loom の対象にしない（§9.4、§9.6）
- [x] 6d. `Delivery::Shared`: remote pump の配送方式に `Delivery::{Copy, Shared}` を入れ、`Shared` では `SharedSlice` をコピーせずに送る。`Event::Data` の中身（`Batch`）は、どちらの方式でも `records()` / `end_pos()` で読める（§9.7）
  - `Shared` では、遅い consumer が Lossy の reader でも writer を止めうる（§9.7）。
  - `SubscribeOptions` に公開フィールド `delivery` が増えたので、全フィールドを指定していたコードは `..Default::default()` が要る。

#### 区切りの意味

- **M1**（完了）: 同期 API だけのコア。append、flush（ThreadBackend）、ヘッダ、クラッシュからの復旧まで。`RingCore` は tokio を使わない（flush の完了通知だけ `tokio::sync::oneshot`）。
- **M2**（完了）: tokio に組み込み、ライブラリとして使える形にする。append / barrier（ingest は user 側）、reader（Lossy / Blocking）、remote pump、commit の永続化まで。この時点では cold read がまだ無く、メモリ window より遅れた reader は暫定的に次の扱いだった（M3 の Step 5 で置き換えた）。
  - Lossy reader は `Lagged` を受け取る。
  - Blocking reader は、メモリ window の位置で writer を止める。
- **M3**（完了）: cold read と SharedSlice が入る。設計のうち buffered I/O の部分（§12.5 の Phase 1）が揃う。
- **後回し**: O_DIRECT と io_uring（Step 7, 8）。Step 7 のうち、sync_file_range / fadvise と事前確保の Fallocate は buffered I/O でも使え、規模も小さいので、M3 の後に単独で入れてもよい。

#### この区切りにした理由

- M1 で区切る: いちばん壊れやすいのはクラッシュ一貫性。async と切り離しておけば、SimDisk を使ったクラッシュシミュレーションを決定的に回して固められる。
- M2 で区切る: ここで end-to-end に使えるようになる。
- M3 で区切る: cold read と SharedSlice は、どちらも「読み出し用バッファと lease の寿命管理」の話で、まとめた方が楽。loom は、すでにある commit 通知の検証にも使うので、L1 として SharedSlice より先に導入した。

M3 までで、buffered I/O の部分は揃った。残りは後回しにした Step 7、8。

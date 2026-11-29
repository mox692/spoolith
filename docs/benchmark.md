# spoolith ベンチマーク基盤 設計

目的は 3 つある。

1. 性能の「回帰」を早く検知する（PR 単位、または日単位）。
2. スループット以外の観点（CPU 使用率、メモリ、レイテンシ分布、flush の挙動）を継続的に記録する。
3. 結果を時系列で可視化し、どの commit で変わったかを追えるようにする。

結論を先に書くと、**「CI でノイズに強い指標だけを見る層」と「固定マシンで本番に近い指標を見る層」に分ける**。GitHub-hosted runner の上で wall-clock のスループットを時系列に並べることはしない。

---

## 1. 現状の整理

`benches/throughput.rs`（`harness = false` の自前ハーネス）:

- ケース: `source`（direct / channel）× `sync`（data / none）× `crc`（none / record）× payload（16 / 64 / 256 / 1024 B）。
- 各ケースを固定時間、**スロットリング無し**で回し、`appends/s`、`MiB/s`、`ns/append`（wall-clock の平均）、`stalled`（runway が一杯だった回数）を表で出す。
- 1 ケース 1 回だけ実行。出力は人間向けの表のみ。

### 1.1 補足できていない観点

優先度:

- **P0**: 最初に入れる。CPU 使用率とメモリ使用量は必須の観点で、再現性の情報はすべての比較の前提になる。
- **P1**: P0 の後すぐ。回帰検知や flush の調整に効く。
- **P2**: 必要になった時点か、依存する実装（Step 4b など）が入ってから。

| 優先度 | 観点 | なぜ必要か | 現状 |
|---|---|---|---|
| P0 | **ring thread の CPU 使用率** | 本番では入力レートは固定で、問題になるのは「そのレートを捌くのに ring thread を何 % 使うか」。スロットリング無しのベンチでは ring thread は常に 100 % 近くになり、この値は出ない | 無し |
| P0 | **flush thread / producer thread の CPU** | buffered I/O の pwrite は user→page cache のコピーを flush thread で行う（§11）。sys 時間が支配的になりうる。計測の仕組みは ring thread と共通 | 無し |
| P0 | **メモリ使用量** | RSS は「M·S + 小さな固定分」で、D（最大 256 GB）にも時間にも依存しないはず。これを継続的に確認したい | 無し |
| P0 | **再現性の情報** | 繰り返し回数、ばらつき、マシン情報（CPU、kernel、FS、device）。これが無いと他の指標を比較できない | 無し |
| P1 | **hot path の heap 割り当て** | direct の append は 0 alloc であるべき。channel では producer 側で 1 alloc/msg（§11 の allocator の注意） | 無し |
| P1 | **レイテンシ分布** | 平均 `ns/append` では、slow path（セグメント境界、stall）のジッタが見えない | 平均のみ |
| P1 | **flush の挙動** | 1 flush のサイズ・所要時間（p50 / p99 / p99.9）、fsync 回数、group commit の効き。§12.6 で計測項目として挙げている | 無し |
| P2 | **append → durable の遅延** | `flush_interval` を守れているか。SyncMode / ディスクの違いが最も出る指標。正確に取るには Step 4b が要る | 無し |
| P2 | **write amplification** | 1 flush ごとに 4 KiB のヘッダを書く。小さい flush が多いと効く | 無し |
| P2 | **recovery 時間** | `Ring::open` の時間（clean / dirty shutdown、warm_segments） | 無し |
| P2 | **reader** | `read_with` / `read_batch_with` のスループット、reader 数による writer への影響（§12.6） | 無し（Step 4a 以降で可能） |
| P2 | **長時間の安定性（soak）** | RSS・スループットのドリフト、page cache の Dirty 量の推移 | 無し |

### 1.2 計測方法の方針

#### CPU（スレッド別）

- すべてのスレッド（bench が作る `ring` / `producer` も、crate 内部の `ring-flush` も）を同じ方法で外から読む。`/proc/self/task/*/comm` で名前から tid を探し、`/proc/self/task/<tid>/schedstat` の第 1 フィールド（on-CPU 時間、ns 精度）と `stat` の utime / stime（tick 精度、user / sys の比率用）を読む。計測方法がスレッドごとに違うと値を比べにくいので、`getrusage(RUSAGE_THREAD)` は使わない。
- 計測窓の開始と終了で、すべてのスレッドを同じ時点に 1 か所（ring thread）から読む。読むときにスレッドが生きている必要があるので、channel の producer は計測が終わるまで終了を待たせる。
- 新しいスレッドは、自分で名前を付け直すまで親スレッドの名前を持つ（`ring-flush` は一瞬 `ring` になる）。名前がちょうど 1 つに定まるまで少し待ってから探す。
- procfs の読み出しはスタック上のバッファで行い、計測窓の中で heap を確保しない（`allocs_per_append` を汚さないため）。
- いずれも Linux 専用の API なので、ベンチ全体を Linux 専用にする（§3.4）。
- 報告する値:
  - `cpu_util = cpu_time / wall_time`（固定レートのシナリオで意味がある）
  - `cpu_ns_per_append = cpu_time / appends`（スロットリング無しのシナリオで意味がある。wall-clock より scheduler の影響を受けにくい）

#### メモリ

- RSS: `/proc/self/status` の `VmRSS`（定常値、ケース中に一定間隔でサンプル）と `VmHWM`（ピーク）。ケースごとに別プロセスで走らせないと HWM がリセットされないので、ハーネスは**ケースごとに子プロセスとして自分自身を起動する**（§3.1）。
- heap: ベンチバイナリにだけ、件数とバイト数を数える `#[global_allocator]`（`System` の薄い wrapper、`AtomicU64` で数える）を入れる。`allocs_per_append` と、ケース中の live bytes の最大を出す。crate 本体には入れない。
- page cache（任意）: buffered I/O では dirty page が process の外に溜まる。`/proc/meminfo` の `Dirty` / `Writeback` をサンプルする。コンテナで動かすなら cgroup の `memory.stat`（`file_dirty`）の方が正確で、`systemd-run --scope -p MemoryAccounting=yes` で 1 ケースを cgroup に入れて読む。

#### レイテンシ

- 1 append は数 ns〜数十 ns なので、1 件ごとに `Instant::now()` を呼ぶと計測自体が支配的になる。**バッチ単位**で時間を取り、HDR histogram（dev-dependency に `hdrhistogram`）に入れる。バッチ内に slow path（セグメント境界、stall）があればその分が裾に出る。fixed-rate（R）では、`recv_many` で受け取った 1 バッチを append し終えるまでの時間（`batch`）を取る。
- **ingest latency**（R の `lat`）: producer が frame に送信時刻を埋め込み、ring thread はバッチの中で最も古い frame について「送信から append 完了まで」を取る。channel で待った時間も含むので、アプリから見た遅延に近い。時刻の取得はバッチごとに 1 回だけ。
- stall の待ち時間（`try_append` が失敗してから `append().await` が返るまで）は別の histogram にする。
- append → durable: Step 4b（`Visibility::Durable` の reader が flush 完了で起きる）が入ったら、「サンプリングした append の時刻」と「その位置を Durable reader が観測した時刻」の差で取る。それまでは flush レイテンシ + `flush_interval` で近似する。

#### flush の統計（crate 側に計測点が要る）

flush の回数・サイズ・所要時間は ring の外からは正確に取れない。そこで crate に統計を持たせる。通常の利用では要らない機能なので、**cargo feature `metrics` の裏に置き、既定では無効にする**:

```toml
[features]
metrics = []

[[bench]]
name = "scenarios"
harness = false
required-features = ["metrics"]
```

```rust
#[cfg(feature = "metrics")]
pub struct RingStats {
    pub flushes: u64,
    pub flushed_bytes: u64,      // durable になった ring のバイト数（frame と segment 末尾の padding）
    pub header_bytes: u64,       // 完了した flush 1 回につきヘッダ 1 つ
    pub flush_failures: u64,
    pub stalls: u64,             // runway を待った `Ring::append` の回数
    pub stall_nanos: u64,
    pub driver_wakeups: u64,
    /// submit から complete までの時間（ns）
    pub flush_latency: Log2Histogram,
    /// 完了した flush 1 回あたりの ring のバイト数
    pub flush_size: Log2Histogram,
}

/// 2 の冪のバケット（64 個）。固定長で alloc なし、精度は 2 倍以内
pub struct Log2Histogram { pub buckets: [u64; 64] }

#[cfg(feature = "metrics")]
impl Ring { pub fn stats(&self) -> RingStats }
```

- 計測窓の値は `RingStats::since`（2 つの snapshot の差）で取る。
- feature が無効なときは、`Stats` は何もしない zero-sized type になる。呼び出し側（driver と `append`）は cfg 無しで呼べて、本番のビルドには計測用のフィールドも `Instant::now()` も残らない。cfg は `src/stats.rs` と、公開 API（`Ring::stats` と re-export）にだけ付ける。
- feature が有効なときも、更新は **flush の完了・失敗、stall、driver の wake-up ごとに 1 回**だけで、per-record の hot path には触れない。
- ring thread 内の `RefCell` で持ち、**Box に入れる**。inline で持つと約 1 KiB の histogram が ring の状態（`Inner`）の hot なフィールドを別の cache line に散らし、append 全体が 5〜7 % 遅くなった（Box にすると feature 無しと差が無くなった）。
- 他 thread から読みたくなったら Step 4e の atomic mirror に載せる。
- `metrics` を使うベンチ（F を含む `scenarios`）は `required-features` で指定する。`cargo bench --features metrics` で実行し、feature 無しの `cargo bench --bench scenarios` は cargo がエラーにする。
- `throughput` は feature 無しでも動き、`--features metrics` を付けたときだけ F の指標を足す（feature 有無で T の数値を比べれば、計測点のオーバーヘッドも確認できる）。
- CI の lint / test に `--features metrics` の組み合わせを足し、feature 有効時のビルドが壊れないようにする。
- bench 側の指標（`benches/common/flush.rs`）: flush/s、flush の平均サイズ、flush サイズと flush latency の p50 / p99 / max（バケットの上限値なので 2 倍以内の精度）、write amplification、stall、driver の wake-up/s。
- **write amplification** は「payload 1 B あたり ring に書いたバイト（frame のヘッダと padding）」×「(1 + ヘッダ / flush したバイト)」で求める。flush したバイトを payload で割るだけだと、計測窓の終わりにまだ flush されていない分だけ小さく見える（`flush_interval` が長いと 1 未満になる）ため。

#### I/O

- `/proc/self/io` の `write_bytes`（block 層に送られたバイト数）を前後で取り、`block_write_amplification`（payload 1 B あたり）として JSON にだけ出す。tmpfs では 0 になる。
- fsync の回数は `RingStats::flushes`（1 flush = 1 fdatasync、`metrics` feature が要る）。

---

## 2. シナリオ

既存の throughput はそのまま残し、シナリオを足す。すべて同じハーネスで動かし、同じ JSON 形式で出す。

優先度は §1.1 と同じ基準。RSS と CPU はシナリオ M / R の専用項目ではなく、**すべてのシナリオで共通に取る**（P0 の観点はまず T と R で満たす）。

| 優先度 | ID | シナリオ | 主な指標 | 頻度 |
|---|---|---|---|---|
| P0 | T | **throughput**（既存を拡張）。スロットリング無し | appends/s、MiB/s、cpu_ns_per_append、RSS、stalls | 全層 |
| P0 | R | **fixed-rate**。CAN 想定の 21 B を 10k / 100k / 1M rec/s で流す（producer は 100 µs ごとに、その時点までに送るべき分を送る）。`flush_interval` は 10 ms / 1 s の 2 通り。producer は ring が開いて計測が始まってから送り始める（open 中に channel に溜まった分が遅延に乗らないように） | **ring / flush / producer の CPU 使用率**、RSS、append バッチのレイテンシと ingest latency の p50 / p99 / p99.9 / max、stall の待ち時間、context switch | 固定マシン |
| P1 | M | **memory**。M·S を 16 MiB / 256 MiB / 1 GiB、D を M の 4 倍 / 64 倍で開き、R の 100k rec/s を流す。1 GiB × 64（64 GiB のファイル）は除く（4 倍から 64 倍への変化で D への依存は分かるため）。ファイルは事前確保するので、DIR に最大 16 GiB の空きが要る | RSS 定常値と HWM、`rss_over_ring`（RSS − M·S）、D に依存しないこと、heap peak、allocs_per_append | 固定マシン |
| P1 | F | **flush profile**。T と R の中で `RingStats` を集計したもの（`metrics` feature） | flush サイズ分布、flush レイテンシ分布、flush/s | 固定マシン |
| P1 | I | **instruction count**（§4.2）。I/O 無し・単一スレッドの区間 | 命令数、推定サイクル | PR |
| P2 | O | **open / recovery**。ring を一周分埋めてから、clean shutdown した状態と、crash した状態（最後の flush までは disk にあるが、ヘッダは clean でない）で `Ring::open` を 1 回計る。crash は、flush の完了後に driver を shutdown せずに drop して作る（ring は Failed になり、それ以上何も書かない）。`warm_segments` 0 / 1 / 16 × page cache warm / cold。cold は `posix_fadvise(DONTNEED)` で file を page cache から落とす（sync 済みの clean な page なので root 不要。tmpfs では効かない） | open の所要時間（メモリの確保と prefault、warm segment の読み込みを含む）、lost_bytes | 固定マシン |
| P2 | D | **reader**（Step 4a 以降、待機は 4b 以降）。reader 0 / 1 / 4 本で T と R | read のスループット、writer の appends/s と CPU への影響、append → durable（Durable reader で計測） | 固定マシン |
| P2 | S | **soak**。R の 100k rec/s を 30 分 | RSS・スループット・flush レイテンシのドリフト、Dirty の推移 | 週次 |

write amplification（P2）は F に `/proc/self/io` の値を足すだけなので、F と同時に入れてもよい。

計測の共通ルール:

- 各ケースは warmup（既定 0.5 s、計測しない）の後に本計測。
- 既定で 5 回繰り返し、**median** を代表値にし、min / max / 標準偏差も残す。
- ケースごとに新しいファイル（既存と同じ）、新しい子プロセス。

---

## 3. ハーネスの構成

criterion / divan は使わない。どちらも「関数を何度も呼んで 1 回の時間を出す」形で、マルチスレッド・固定時間・プロセス単位のメモリ計測と合わないため。自前ハーネスを拡張する。

### 3.1 ファイル構成

```
benches/
  throughput/          # T。main.rs は OS の切り替え（§3.4）だけで、本体は bench.rs
    main.rs  bench.rs
  scenarios/           # R / M / O / D / S（harness = false、throughput と同じ構成）
    main.rs  fixed_rate.rs  memory.rs  open.rs
  instructions/        # §4.2 の instruction count（gungraun）。main.rs は OS の切り替えだけで、本体は bench.rs
    main.rs  bench.rs
  common/              # 各ベンチから #[path = "../common/mod.rs"] で読み込む
    mod.rs             # Case trait、CLI、繰り返し、子プロセス起動、表 / JSON 出力
    cpu.rs             # スレッド別 CPU（procfs）
    mem.rs             # RSS サンプラ、counting allocator
    probe.rs           # 計測窓での CPU / メモリの差分と、共通の metrics
    procfs.rs          # alloc しない procfs の読み出し
    hist.rs            # HDR histogram のまとめ
    ring.rs            # ベンチ共通の ring の設定と、LocalRuntime 上での起動
    env.rs             # マシン情報の収集
scripts/bench/
  gab_instructions.py  # instructions の JSON を github-action-benchmark の入力に変換（L1）
  run.sh               # L3: 環境チェック → build → 実行 → 1 つの JSON
  ab.sh                # L2: base と head を build し、同じマシンで交互に走らせる
  ab_compare.py        # L2: ab.sh の結果を比べて Markdown の報告にする
  lib.sh               # 共通の関数（設定の読み込み、commit の取り出し、build）
  l3.py                # L3: 結果の結合・比較、ハードウェア情報、gh-pages の登録・記録・alerts
  nightly.sh           # L3: 定期実行の入口（§5.4）
  publish.sh           # L3: 登録・結果・失敗を gh-pages ブランチへ push（§5.4）
  systemd/             # L3: service と timer
  pages/               # 可視化ページのソース（§5.3）
  deploy_pages.sh      # pages/ を gh-pages ブランチへコピーする（CI の site job）
```

### 3.2 CLI

既存の `-- [SECONDS] [DIR]` は残し、オプションを足す:

```
cargo bench --bench scenarios -- \
  --filter 'fixed-rate/*' --repeat 5 --seconds 5 --dir /mnt/nvme/bench \
  --format json --out target/bench/result.json
```

- `--filter`: ケース名の glob（ケース名は `scenario/source/payload/sync/crc/...` の形で一意にする）。
- `--child <case>`: 内部用。親が自分自身をこの引数で起動し、1 ケースだけ実行して JSON を stdout に返す。

### 3.3 出力形式

ベンチのバイナリ 1 回につき 1 つの JSON を書く。L3 では `run.sh` が throughput と scenarios の JSON を 1 つにまとめ（`l3.py merge`）、`commit_time`、`hardware`（§5.2）、`env.warnings`（§6）を足す。生データとしてそのまま gh-pages ブランチに置き（§5.2）、可視化ページ（§5.3）はこれを直接読む。

```json
{
  "schema": 1,
  "commit": "45ea514…",
  "timestamp": "2026-11-28T03:00:00Z",
  "env": {
    "machine": "nvme-01",
    "cpu": "AMD Ryzen 9 7950X", "cores": 16, "governor": "performance", "smt": false,
    "kernel": "6.8.0-…", "fs": "ext4 (noatime)", "device": "Samsung 990 PRO",
    "rustc": "1.91.0", "profile": "bench"
  },
  "cases": [
    {
      "name": "fixed-rate/channel/21B/data/none/100k/10ms",
      "repeat": 5,
      "metrics": {
        "appends_per_sec":     { "median": 100000, "min": 99990, "max": 100010, "stddev": 7 },
        "ring_cpu_util":       { "median": 0.083, "unit": "ratio" },
        "flush_cpu_util":      { "median": 0.041, "unit": "ratio" },
        "append_batch_p99_ns": { "median": 2100 },
        "flush_latency_p99_us":{ "median": 640 },
        "rss_steady_bytes":    { "median": 18350080 },
        "rss_over_ring_bytes": { "median": 1572864 },
        "allocs_per_append":   { "median": 1.0 },
        "write_amplification": { "median": 1.004 }
      }
    }
  ]
}
```

---

### 3.4 対応 OS

当面ベンチは **Linux 専用**にする。CPU（procfs の schedstat / stat）、メモリ（`/proc/self/status`）、I/O（`/proc/self/io`）の計測が Linux の API に依存し、macOS の fsync（F_FULLFSYNC）の数値は比較に使えないため（設計 §7.6）。

実装時のルール:

- 各ベンチはディレクトリ形式（`benches/<name>/main.rs`）にし、`main.rs` で `common` とベンチ本体のモジュールを `#[cfg(target_os = "linux")]` 付きで読み込む。こうすると cfg は `main.rs` の数行だけで済む。ベンチでだけ使う依存（`serde_json` など）は `[target.'cfg(target_os = "linux")'.dev-dependencies]` に置く。
- Linux 以外では、各ベンチの `main` を「Linux 専用であることを表示して非 0 で終了する」実装に差し替える:

  ```rust
  #[cfg(not(target_os = "linux"))]
  fn main() {
      eprintln!("this benchmark runs on Linux only");
      std::process::exit(1);
  }
  ```

- `compile_error!` にはしない。macOS の開発機や CI の macOS job で `cargo clippy --all-targets` / `cargo build --all-targets` を実行するとベンチもビルドされるので、`compile_error!` だとそれらが壊れる。実行時のエラーにして、ビルドだけは通るようにする。
- crate 側の `metrics` feature は OS に依存しない（`Instant` と `Cell` だけを使う）ので、cfg は付けない。
- macOS で計測したい場合は、Linux の VM / コンテナで動かす（ただし VM の数値は固定マシンの数値と比べない）。

## 4. CI で回すことの是非

### 4.1 GitHub-hosted runner の問題

- **CPU が固定されない**: 同じ `ubuntu-latest` でも、実行ごとに CPU の世代・クロックが違う VM に当たる。
- **noisy neighbor**: 共有ホストなので、同じ VM 内でも数 % 〜数十 % 揺れる。
- **ディスクが最も不安定**: ネットワーク越しの managed disk で、fdatasync のレイテンシは桁で変わることがある。`sync=data` の数値は事実上比較できない。
- **macOS runner**: F_FULLFSYNC で Linux と桁が違う（設計 §7.6）。比較には使わない。

したがって、GitHub-hosted runner で「wall-clock の絶対値」を時系列に並べる、あるいはそれで PR を落とすのは**やらない**。

### 4.2 回避策

ノイズの原因ごとに対策を変える。

| 手法 | 消せるノイズ | 消せないもの | 用途 |
|---|---|---|---|
| **instruction count**（Valgrind / Callgrind。[gungraun](https://github.com/gungraun/gungraun)。`iai-callgrind` の後継） | CPU の違い、noisy neighbor のほぼ全部。ばらつきは 1 % 未満 | I/O、マルチスレッドの相互作用、キャッシュ・分岐予測の実際の効果 | **PR で gate にできる唯一の指標** |
| **同一 job 内の A/B 比較**（base と head を同じ runner で交互に複数回走らせ、比を見る） | runner ごとの CPU の違い | noisy neighbor（交互実行と繰り返しで薄める）、ディスク | PR に参考値をコメントする |
| **I/O を外す**（`sync=none` + tmpfs `/dev/shm`） | ディスクのばらつき | CPU の揺れ | A/B 比較と組み合わせる |
| **CPU 時間で正規化**（`cpu_ns_per_append`） | scheduler の待ち時間 | CPU の世代差 | A/B の補助指標 |
| **固定マシン**（自宅・社内のベアメタル、self-hosted runner） | ほぼすべて（チューニング込み、§6） | — | **時系列の正、I/O を含む全指標** |
| 外部サービス（CodSpeed、Bencher のベアメタル runner など） | CPU の違い | サービスの仕様に依存 | 固定マシンが用意できない場合の代替 |

instruction count の対象（`benches/instructions`）。各ベンチは ring を `setup`（数えない）で作り、戻り値で返す（drop と I/O thread の join を数えないため）:

- **append**: driver を動かさずに `Ring::try_append` を 1000 回呼ぶ。runway に収まる件数なので flush が起きず、I/O thread がいつ動くかに左右されない。payload 16 / 64 / 256 / 1024 B × `ChecksumMode` None / PerRecord。
- **read**: 1000 件を `Reader::read_with`（1 件ずつ、`read_each`）と `read_batch_with`（1 回で全部、`read_batch`）で読む。payload 64 / 1024 B。
  - **ライブラリに渡す closure は、`#[library_benchmark]` の関数の外に置く。** Callgrind は、名前が `*::__gungraun_wrapper_mod::*` に一致する関数に入るたびに、計測の ON / OFF を切り替える。closure が中にあると、`Reader::read_batch_with::<…>` などの名前もこのパターンに一致する。その結果、どこまで inline されるかで数える範囲が変わる。ライブラリの処理が変わらなくても、計測値が約 3 倍になったことがある。
  - この問題を直すときに測り方が変わったので、古い値と比べないようにベンチの名前も変えた（以前は `read_with` / `read_batch_with`）。
- **recovery**: 4 MiB 書いたファイルに対する `Ring::open`。clean shutdown 後と crash 後（O と同じ作り方）。syscall の中身は数えられないが、recovery の user 空間の処理、メモリの prefault、thread の起動は数えられる。
- 数えるのは全 thread の合計（gungraun の `total`）。同じ環境で 2 回走らせると同じ値になることを確認した。
- 公開 API だけで測れているので、`bench-internals` feature は作らない。
- rustc の版は `bench.yml` で固定する。過去の run の値と比べるので、rustc が変わると、コードが同じでも命令数が変わりうる。rustc の更新は、他の変更と混ぜずに専用の PR で行う。L2 は base と head を同じ rustc でビルドするので固定しない。
- 残る揺れ: glibc の `memcpy` などは CPU の機能（AVX2 など）を見て実装を選ぶ。Valgrind が見せる CPU の機能は runner の CPU にある程度依存するので、runner の CPU が変わると命令数が少し変わりうる。閾値（3 %）はこれを見て調整する（§7）。
- Docker の中では、gungraun が ASLR を切るのに使う `setarch` が既定の seccomp で拒否される。手元の Docker で回すときは `--security-opt seccomp=unconfined` を付ける（GitHub-hosted runner は container ではないので不要）。

### 4.3 結論: 3 層に分ける

| 層 | どこで | トリガ | 内容 | 判定 |
|---|---|---|---|---|
| **L1** | GitHub-hosted（ubuntu） | PR / push to master | instruction count（§4.2） | base 比 +3 % 超で fail（閾値は運用しながら調整） |
| **L2** | GitHub-hosted（ubuntu） | PR（`bench` label が付いているとき） | T の `sync=none` のケースを tmpfs（`/dev/shm`）で、base と head を ABBA の順に交互に 5 回ずつ（1 ケース 1 秒）。appends/s と ring cpu ns/append の比を PR にコメント | 判定しない（参考値） |
| **L3** | 固定マシン | 毎日（master に新しい commit があるとき）/ 手動 | T / R / F / M / O / D を本番相当の設定と実ディスクで。週 1 回 S | 前回比・移動中央値比で警告（fail にはしない）、gh-pages ブランチに記録（§5.2） |

L1 と L2 は「この PR で遅くなったか」を見る。L3 は「傾向」と「I/O を含めた実際の性能」を見る。**時系列のグラフに載せるのは L3 と L1（命令数）だけ**にする。L2 は runner が毎回違うので時系列にしない。

---

## 5. 定期実行と可視化

### 5.1 実行方式の選択

固定マシンで定期実行するには 2 通りある。

| 方式 | 長所 | 短所 |
|---|---|---|
| **B. cron + script**（固定マシンの systemd timer / cron が `scripts/bench/run.sh` と `publish.sh` を叩き、gh-pages ブランチに push） | GitHub 側に runner を登録しない。準備が軽い。オフラインのマシンでも、後でまとめて push できる。マシンを足すのも設定ファイル 1 つで済む | 認証情報（deploy key）をマシンに置く（権限は ruleset で絞る、§5.2）。失敗の通知、任意 ref の計測、ログの保存を自前で用意する |
| **A. self-hosted runner**（固定マシンを GitHub Actions の runner として登録し、`schedule` で起動） | 認証、ログ、手動実行（`workflow_dispatch`）、artifact を Actions がまとめて扱う | runner の登録と保守が要る。**公開リポジトリなので fork からの PR で任意コードが走る危険がある**（§5.6 の対策が必須） |

**まず B で始める**。結果の形式（§3.3）と gh-pages 上の配置（§5.2）は A でも同じにしておき、必要になったら A に移れるようにする。

### 5.2 結果の置き場所とマシンの識別

L1 と L3 の結果は、どちらも **spoolith 本体の `gh-pages` ブランチ**に置き、そのブランチを GitHub Pages（`https://mox692.github.io/spoolith/`）で公開する。置き場所とサイトが 1 つなので、結果がどこにあるか迷わない。

- `gh-pages` は master と履歴を共有しない orphan ブランチにする（`git switch --orphan gh-pages`）。結果の commit は master の履歴に混ざらない。
- **L1**（GitHub-hosted）は Actions が発行する `GITHUB_TOKEN` で書く。鍵や token をどこにも置かない。fork からの PR では token が読み取り専用になり、記録するのも master への push のときだけなので（§5.7）、外部の PR から結果は書けない。
- **L3**（方式 B）は固定マシンに **deploy key**（書き込み可）を置く。固定マシンは master を公開 URL から読むだけで、push 先は `gh-pages` だけ。
- deploy key はリポジトリ全体への書き込み権を持つので、**repository ruleset で鍵の権限を絞る**:
  - **master**: PR を必須にし、force push と削除を禁止する。bypass は管理者だけにし、deploy key は bypass に入れない。固定マシンの鍵が漏れても master は書き換えられない。
  - **gh-pages**: force push と削除を禁止する（通常の push は許す）。結果の履歴を消されないようにするため。
  - 鍵が漏れた場合に起きうるのは、gh-pages への不正な追記と、保護していないブランチへの push まで。気になるなら、gh-pages 以外の全ブランチの作成・更新を制限する ruleset を足す（bypass は管理者のみ）。
  - deploy key が ruleset の対象になること（bypass の一覧に deploy key を入れなければ制限されること）は、設定するときに GitHub の現在の仕様で確認する。
- L1 と L3 は別のディレクトリにしか書かないので、同時に push しても競合するのは push の順番だけ（§5.4 のやり直しで解決できる）。

`gh-pages` の配置。**各マシンは `machines/<id>/` の下にだけ書く**:

```
gh-pages ブランチ/
  .nojekyll                          # Jekyll の処理を止め、ファイルをそのまま公開する
  index.html  style.css  *.js        # 可視化ページ（§5.3、ビルド不要の静的ファイル）
  machines.json                      # 登録済みのマシン一覧 [{ "id", "label", "registered" }]
  machines/
    nvme-01/
      machine.json                   # ハードウェア情報と fingerprint（登録時に書く）
      runs.json                      # 時系列の索引 [{ "commit", "timestamp", "path", "env", "alerts" }]
      status.json                    # 最後の実行の成否（失敗の通知用、§5.4）
      raw/2026/11/28-45ea514.json    # §3.3 の生データ
    ryzen-sata-01/
      ...
  instructions/                      # L1（GitHub-hosted の命令数。github-action-benchmark が書く）
```

#### マシン ID

- 各マシンに一度だけ設定ファイルを置く。スクリプトがこれを読み、ID は §3.3 の `env.machine` に入る。全項目とセットアップの手順は `docs/bench-machine.md`。

  ```sh
  # /etc/spoolith-bench/machine.env
  BENCH_MACHINE_ID=nvme-01
  BENCH_MACHINE_LABEL="Ryzen 9 7950X / Samsung 990 PRO / ext4"
  BENCH_PUSH_URL=git@github.com:mox692/spoolith.git   # deploy key で push する先（gh-pages だけ）
  BENCH_DIR=/mnt/bench
  ```

- ID は `^[a-z0-9][a-z0-9-]{0,31}$`。結果は公開されるので、hostname・IP・ユーザ名・パスを載せない:
  - hostname は ID に使わない。
  - `env` は、公開してよい項目だけを `l3.py merge` で選んで写す。mount 元（`/dev/mapper/<hostname>--vg-root` のように hostname を含むことがある）は載せない。
  - gh-pages の commit の author は固定の名前にする（git の既定は `user@hostname`）。
  - `status.json` には失敗した段階だけを書き、エラーメッセージは書かない。
- **登録**: `publish.sh --register` を初回に実行し、`machines/<id>/machine.json` と `machines.json` を書く（同じハードウェアで再実行すると label だけを更新する）。`machine.json` には CPU の型番と数、SMT、メモリ量、disk の model と容量（LVM や RAID の下の物理 disk まで辿る）、FS と、それらから計算した **fingerprint**（sha256）を入れる。再起動や kernel の更新で変わる値（device 名、`MemTotal`）は使わない。
- **ハードウェアが変わったら新しい ID にする**: ハードウェアの情報は**計測したとき**に結果へ入れておき（publish は後日になることがある）、登録時の fingerprint と違えば publish を拒否する。CPU やディスクを替えたのに同じ系列に数値が混ざるのを防ぐためで、新しい ID（`nvme-02` など）で登録し直す。
- **ソフトウェアの変化は拒否しない**: kernel、rustc、governor などは毎回の `env` に記録し、可視化で変化点として表示する（§5.3）。

### 5.3 可視化

github-action-benchmark は Actions の中で動く前提で、グラフもマシンごとの別ページになり重ねて比較できない。L3 では使わず、`machines/*/runs.json` と `raw/` を読む小さな静的ページを置く。

- **ソースは master の `scripts/bench/pages/`** に置き（gh-pages を直接編集しない）、master への push のたびに `bench.yml` の `site` job が `deploy_pages.sh` で gh-pages へコピーする。machines/ や instructions/ には触らない。
  - `model.js`: 計算だけ（系列、基準比、変化点、軸）。DOM に触らない。
  - `app.js`: 読み込み、描画、操作。
- **ライブラリは使わない**（グラフは SVG を直接描く）。CDN から script を読まないので、CSP で自分のサイトのファイルだけに制限できる。ビルドの手順も無い。結果のファイルから来る文字列は `textContent` でだけ表示し、HTML として解釈させない。
- **時系列**: ケースと指標を選ぶと、**マシンごとに 1 本の線**を描く。横軸は commit 時刻。点は median、ひげは min / max。最初に表示するのは fixed-rate（100k rec/s、10 ms）の `ring_cpu_ns_per_append`。固定レートでは CPU 使用率に比例し、`ring_cpu_util` と違って alerts の対象（§7）なので、警告の印が付く。
- **範囲**: 直近 30（既定）/ 90 / 365 commit、または全部。日数ではなく commit 数にしたのは、master がしばらく動かなくても空にならず、読み込む量も抑えられるため（結果は 1 回分で約 160 KB、gzip で約 30 KB）。結果は publish 後に変わらないので、ブラウザの cache を使う。
- **絶対値 / 基準比**: 基準比では、各マシンの値を基準 commit の値で割る。基準は範囲内の最初の結果（既定）か、選んだ commit。基準の値が無い、または 0 のマシンは描かず、その旨を表示する。
- **commit を固定した比較**: グラフをクリックするか一覧から commit を選ぶと、その commit を計測した全マシンを棒グラフで並べる（1 台だけなら数値を表示する）。
- **変化点**: kernel、rustc、governor などの `env` や計測設定（秒数、繰り返し）が、同じマシンの前回の計測と違う run に縦線と ◆ を付け、tooltip に差分を出す。実行ごとに変わる `warnings` と、再起動で変わりうる device 名は比べない。
- **警告**: `alerts` がある点に ▲（悪化）/ ✓（改善）を付ける。全ケースの alerts の一覧もあり、選ぶとそのグラフを開く。マシンの一覧には、最後の実行の成否（`status.json`）と最後の結果の警告を出す。
- **色**は登録順にマシンへ固定で割り当てる（マシンを隠しても、新しく登録しても、他のマシンの色は変わらない）。色覚の違いでも見分けやすい 8 色を使い、9 台目からは同じ色で点の形を変える。色だけに頼らないように、凡例、線の端のラベル、全部の値の表も用意する。dark mode とスマートフォンに対応し、グラフはキーボードでも操作できる。
- **表示中の条件は URL の `#` 以降に入る**ので、見ているグラフをリンクで共有できる。
- 読み込めない結果があっても他は表示し、件数を出す。
- L1（命令数）は github-action-benchmark が `instructions/` に書き、トップページからリンクする。

**Pages の build**: `GITHUB_TOKEN` での push は Pages の build を起動しない（[GitHub のドキュメント](https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site)）。そのままだと、L1 の結果もページの更新も gh-pages には入るのにサイトに出ない。そこで `site` job を `instructions` の後に動かし、最後に API で build を依頼する（`pages: write`）。API に必要な権限はドキュメントに書かれていないので、master で初めて動いたときに確認する（失敗したら警告を出す）。deploy key での push（L3）が build を起動するかも書かれていないので、マシンの登録時に確認する（`docs/bench-machine.md`）。

### 5.4 方式 B の実行と publish

実装は `scripts/bench/`。systemd timer（`scripts/bench/systemd/`）が毎日 03:00 に `nightly.sh` を起動する。手順は `docs/bench-machine.md`。

`nightly.sh` が行うこと:

1. `git fetch` し、master の最新の commit がこのマシン ID で計測済みなら 3 へ進む。計測済みの commit は手元（state ディレクトリ）に覚えておくので、gh-pages を見なくても判断できる。
2. `run.sh --ref <sha>` で計測し、結果を state の `outbox/` に置く。commit は `git archive` で一時ディレクトリに取り出す。ハングしたときも失敗を記録できるように、service の制限時間（3 時間）より短い 150 分で打ち切る。
3. `outbox/` の結果を古い順に `publish.sh` で送る。送れなかったもの（ネットワークが無い、未登録）は残して次の実行で送り直す。ハードウェアが変わったなど、**二度と送れないもの**（exit 3）は `rejected/` に移す。
4. fetch・計測の失敗と、3 の拒否は `status.json` に書いて push する。計測に失敗した commit は計測済みにしないので、次の日にもう一度試す。

`publish.sh` は、gh-pages を clone し、`l3.py` で変更し（結果なら検査、`alerts` の計算（§7）、`runs.json` への追加）、push する。

- **push が競合したら、clone からやり直す**（3 回まで）。rebase にしないのは、`machines.json` は全マシンで共有するので、登録が重なると衝突しうるため。`l3.py` の変更は何度適用しても結果が同じになる（記録済みの commit は何もしない）。push が成功したのにエラーに見えた場合も、二重には記録されない。
- **通常の計測以外は publish を拒否する**: 一部のベンチやケースだけの計測、環境チェックを `--force` で通した計測、未 commit の変更がある計測。
- **任意の ref の計測**（回帰の二分探索）は `run.sh --ref <sha>` を手で実行し、publish はしない。結果は `l3.py compare` で手元で比べる。グラフに載せるのは master の定期実行だけにする。
- **取り出したファイルの時刻は現在にする**（`tar -m`）。`git archive` はファイルの時刻を commit の時刻にするので、そのままだと、共有の target ディレクトリで cargo が「変更なし」と判断し、**別の commit のバイナリを計測してしまう**（古い日付の commit で再現した）。L2 の `ab.sh` も同じ関数を使う。
- 同時に 2 つ計測しないように、`run.sh` は計測するディレクトリを `flock` する。
- 失敗の通知は、まずは `status.json` を可視化ページに表示するだけにする。issue を自動で起票するには token をマシンに置く必要があるので、必要になってから考える。

### 5.5 方式 A に移る場合

runner を登録できるようになったら、`nightly.sh` の計測と publish を Actions の job（§5.7 の `full`）に移す。gh-pages 上の配置とマシン ID はそのまま使う。push には deploy key の代わりに job の `GITHUB_TOKEN` を使えるので、固定マシンから鍵を消せる。

### 5.6 self-hosted runner の安全策（方式 A）

公開リポジトリでは必須:

- ベンチ用 workflow のトリガは `schedule` / `workflow_dispatch` / `push`（master）だけにし、**`pull_request` と `pull_request_target` では self-hosted runner を使わない**。
- runner に専用ラベル（`bench`）を付け、その label を使うのはこの workflow だけにする。
- Settings → Actions で「fork からの PR の workflow 実行は承認制」を有効にする（他 workflow が誤って `bench` label を使った場合の保険）。
- runner は専用ユーザで動かし、ベンチ用ディレクトリ以外への書き込み権を持たせない。秘密情報は置かない。

### 5.7 workflow の骨子（方式 A に移った後）

```yaml
# .github/workflows/bench.yml
name: bench
on:
  pull_request:
  push:
    branches: [master]
  schedule:
    - cron: "0 18 * * *"          # 03:00 JST
  workflow_dispatch:
    inputs:
      ref: { description: "commit / branch to measure", required: false }

permissions:
  contents: read                  # 必要な job でだけ広げる

jobs:
  instructions:                   # L1。実装は .github/workflows/bench.yml
    runs-on: ubuntu-latest
    permissions:
      contents: write             # gh-pages への push と commit へのコメント（fork の PR では読み取り専用になる）
    steps:
      # checkout、toolchain、valgrind の install、Cargo.lock と同じ版の gungraun-runner の install
      - run: |
          cargo bench --locked --bench instructions -- --output-format=json > instructions.jsonl
          python3 scripts/bench/gab_instructions.py gab.json "$GITHUB_STEP_SUMMARY" < instructions.jsonl
      # gh-pages ブランチがまだ無ければ、以下は飛ばして job の summary だけ出す
      - uses: benchmark-action/github-action-benchmark@v1
        with:
          tool: customSmallerIsBetter
          output-file-path: gab.json
          benchmark-data-dir-path: instructions          # gh-pages ブランチ上のディレクトリ（§5.2）
          gh-pages-branch: gh-pages
          auto-push: ${{ github.event_name == 'push' }}   # master だけ記録する
          alert-threshold: "103%"
          fail-on-alert: true
          comment-on-alert: ${{ github.event_name == 'push' }}   # fork の PR では書き込めないため
          github-token: ${{ secrets.GITHUB_TOKEN }}

  ab:                             # L2。実装は .github/workflows/bench.yml
    # `bench` label が付いた PR だけ。label を付けた時点（`labeled`）でも走る
    if: github.event_name == 'pull_request' && contains(github.event.pull_request.labels.*.name, 'bench')
    runs-on: ubuntu-latest
    permissions:
      contents: read
      pull-requests: write        # 結果のコメント
    steps:
      - uses: actions/checkout@v4
        with: { fetch-depth: 0 }  # base の commit を git archive で取り出すため
      - uses: dtolnay/rust-toolchain@stable
      # base は PR の base commit、head は checkout した merge commit（作業ツリー）
      - run: scripts/bench/ab.sh "${{ github.event.pull_request.base.sha }}" --rounds 5 --seconds 1 --dir /dev/shm --out ab
      - run: python3 scripts/bench/ab_compare.py ab > ab.md && cat ab.md >> "$GITHUB_STEP_SUMMARY"
      # PR ごとにコメントを 1 つだけ持ち、毎回それを書き換える（`<!-- spoolith-ab -->` で探す）。
      # fork の PR では書けないので continue-on-error にし、job summary で同じ内容を見られるようにする

  full:                           # L3
    if: github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'
    runs-on: [self-hosted, linux, bench]
    timeout-minutes: 90
    concurrency: { group: bench-full, cancel-in-progress: false }
    permissions:
      contents: write             # gh-pages への push
    steps:
      - uses: actions/checkout@v4
        with: { ref: "${{ inputs.ref || 'master' }}" }
      - run: scripts/bench/run.sh --dir /mnt/bench --out result.json   # 環境チェックに失敗したら止まる
      - uses: actions/upload-artifact@v4
        with: { name: bench-result, path: result.json }
      # 方式 B と同じ publish.sh を使う。マシン ID は runner 上の /etc/spoolith-bench/machine.env から読み、
      # push には deploy key ではなく job の token を使う
      - if: ${{ !inputs.ref }}                 # 任意 ref の手動実行は記録しない
        run: scripts/bench/publish.sh result.json
        env:
          BENCH_PUSH_URL: https://x-access-token:${{ github.token }}@github.com/${{ github.repository }}.git
```

- `schedule` の L3 は、master の HEAD が前回計測と同じなら最初の step で終える。
- `workflow_dispatch` の `ref` 指定は、二分探索用に結果を artifact にだけ残し、グラフには載せない。

---

## 6. 固定マシンの条件

L3 の数値を信頼できるものにするための条件。`scripts/bench/run.sh` が実行前に確認し、満たさなければ警告を JSON の `env.warnings` に残す。tmpfs / overlay の上、空きが 20 GiB 未満、の 2 つは中止する（`--force` で実行できるが、publish はできない）。確認するのは FS の種類、`noatime`、空き容量、governor、turbo boost、SMT、load average。それ以外は設定する人が守る。設定の手順は `docs/bench-machine.md`。

- **OS / FS**: Linux、ext4 または xfs（`noatime`）。ベンチ専用のパーティション（`/mnt/bench`）。tmpfs ではないこと。
- **device**: NVMe。`write_cache` の設定と型番を記録する（§12.6）。
- **CPU**:
  - cpufreq governor を `performance` にし、turbo boost を切る（`/sys/devices/system/cpu/intel_pstate/no_turbo` または `cpufreq/boost`）。
  - SMT を切るか、ベンチのスレッドを別の物理 core に置く。
  - `BENCH_CPUS` で、ベンチを動かす CPU を限定する（`taskset`）。thread ごとに別々の core に pin するには、ハーネス側の対応（`--pin`）が要る（未実装）。それまでは `isolcpus` で隔離した CPU を指定しない（隔離した CPU では負荷分散されず、全 thread が 1 つの CPU に載るため）。
- **ノイズ源の停止**: ベンチ中は他の job を動かさない（runner の concurrency を 1 に）。cron、updatedb、ファイル索引などを止める。
- **page cache**: ベンチのバイナリごとに、実行前に `sync` して drop_caches する（root が要るので、sudoers で該当コマンドだけ許可する。できなければ警告）。ケースごとに捨てるには、ハーネス側の対応が要る（未実装）。
- **温度**: build の後と、ベンチのバイナリの間に 5 秒空ける。ケースの間には空けない。
- **toolchain**: `machine.env` の `RUSTUP_TOOLCHAIN` で版を固定する。rustc の更新はそれ自体を 1 回の変化点として記録する（JSON の `env.rustc` で分かる）。

ハードウェアや FS を変えたら、新しいマシン ID で系列を始める。OS や toolchain の更新は、同じ系列の変化点として扱う（§5.2）。

---

## 7. 回帰の判定

- **L1（命令数）**: base 比 +3 % で fail。命令数はほぼ決定的なので、閾値を超えたら原因を説明できるはず。意図した変化なら PR 説明に書いて、閾値を一時的に外す（label `bench-accept`）。
- **L2（A/B）**: 判定しない。base / head の median の比と、round ごとの値をコメントする。比が 0.95〜1.05 の間なら「差なし」と表示する。同じコードどうしを Docker で 0.3 秒 × 4 回比べても、appends/s の比が 0.94〜1.11 まで振れた（CPU ns/append は ±5 % 以内に収まった）。appends/s だけが外れたときは、まずノイズを疑う。
- **L2 を使えるのは、base が共通のハーネス（`--out` で JSON を書く）を持っている PR だけ**。それより古い base では `ab.sh` がエラーで止まる。
- **L3（固定マシン）**: `publish.sh` が記録するときに、**同じマシン・同じ計測設定（秒数と繰り返し）**の直近 10 回と比べ、次の**両方**を満たす指標を `runs.json` の `alerts` に書く。可視化ページで強調表示し、fail にはしない。比較は常に同じマシン ID の中だけで行う（マシン間の比較は §5.3 の基準比で目で見る）。
  - median ± 3·MAD の外にある（普段のばらつきより大きい）
  - median から 10 % より大きく動いた（alloc 数と RSS には最小の変化量も決めてある）
  - 片方だけを条件にしない理由: 1 回の計測に 1000 個以上の値があるので、3·MAD だけだと毎日何十個も外れる。ほとんど揺れない指標（RSS など）は MAD が 0 なので、わずかな差でも外れる。10 % だけだと、普段から揺れる指標（p99 など）が毎日外れる。
  - 対象は主な指標だけにする（`l3.py` の `WATCHED`）。2 の冪のバケットで 2 倍単位に動く flush の histogram などは外す。
  - 履歴が 5 回未満の間は判定しない。少しずつ遅くなる変化は median も一緒に動くので検知できない。グラフで見る。

---

## 8. 導入順

1 項目 = 1 commit（または 1 PR）を目安にする。

括弧内は §1.1 / §2 の優先度。1〜3 で P0（CPU 使用率とメモリ使用量）が揃う。

1. （P0）**ハーネスの共通化**: `benches/common` を作り、throughput に `--repeat` / `--format json` / ケースごとの子プロセス実行 / env の収集を入れる。表の出力は残す。
2. （P0）**CPU とメモリの計測**: `cpu.rs`（procfs）、`probe.rs`、`mem.rs`（RSS サンプラ、counting allocator）。T に `cpu_ns_per_append` と `allocs_per_append`、RSS を足す。
3. （P0）**fixed-rate シナリオ（R）と HDR histogram**: `benches/scenarios.rs`。ring thread の CPU 使用率とバッチレイテンシ。
4. （P1）**`metrics` feature と `RingStats`**: crate に flush 統計を入れ、F を出す。write amplification（`/proc/self/io`）も。CI に `--features metrics` のビルドを足す。
5. （P1 / P2）**memory（M）/ open（O）シナリオ**。
6. （P1）**L1**: `benches/instructions` と `bench.yml` の `instructions` job。orphan の gh-pages ブランチと Pages の設定（branch の保護は 12）。
7. （P1）**L2**: `scripts/bench/ab.sh` と `ab` job。
8. （P1）**L3**: `run.sh` / `publish.sh` / `nightly.sh` / `l3.py` と systemd timer（方式 B）。固定マシンの準備（§6）と登録は `docs/bench-machine.md` の手順で行う。
9. （P1）**可視化ページ**: `scripts/bench/pages/` と、gh-pages へコピーして Pages の build を依頼する `site` job（§5.3）。
10. （P2）**reader（D）**: Step 4b 以降に足す。append → durable の遅延も Durable reader で取り直す。
11. （P2）**soak（S）**: 週次の schedule を足す。
12. （P2）**branch の保護**（§5.2）: master は PR 必須・force push と削除の禁止、gh-pages は force push と削除の禁止。repository ruleset でも従来の branch protection rule でもよいが、deploy key が bypass できないことを確かめる。L1 は `GITHUB_TOKEN`（job ごとの一時的な token で、fork の PR では読み取り専用）しか使わないので、無くても動く。必要になるのは L3 で固定マシンに deploy key を置くときなので、8 で鍵を置く前に済ませる。

1〜5 は CI と関係なく、手元で `cargo bench` するだけでも役に立つ。6 以降は 1〜5 の出力形式が固まってから進める。

---

## 9. 未確定事項

- 固定マシンを用意できるか。できない場合、L3 を CodSpeed や Bencher のベアメタル runner で代替するか（自前ハーネスの JSON をそのまま渡せるか、無料枠の条件を含めて要確認）。
- gh-pages 以外のブランチへの push まで ruleset で制限するか（§5.2。共同作業者が増えたら見直す）。
- 方式 A（self-hosted runner）に移るか、移るならいつか。
- L1 の閾値（3 %）と L3 の閾値（10 % かつ 3·MAD）は、実際の揺れを数週間見てから決め直す。
- Linux 以外（macOS）のベンチ対応をいつ入れるか（入れるなら L3 とは別系列で、SyncMode::None のみ）。
- io_uring / O_DIRECT（設計 §12）の導入後は、kernel の版を固定した L3 マシンが必須になる。

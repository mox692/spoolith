# spoolith CI 設計

GitHub Actions を前提とする。目的は「通常のテストを毎 PR で必ず通す」ことと、「unsafe / 並行性 / メモリ安全性の検査を、コストに見合う頻度で回す」ことの両立。

## 1. 現状の整理（テスト対象の性質）

| 項目 | 現状 | CI への影響 |
|---|---|---|
| unsafe | `src/memory.rs`（`alloc_zeroed` / raw ptr / `write_volatile` / `slice_mut`）、`core.rs` `recovery.rs` `io/mod.rs` の呼び出し側 | Miri / ASan の主対象 |
| スレッド | flush thread（`ThreadBackend`）が ring メモリを writer と共有する（設計 §7.4）。cold read 用の thread（`ReadThreads`）は、バッファを move で受け渡す。`CommitHandle` / `RingMonitor` / `RingHandle` / `Subscription` / `SharedSlice` は他 thread から使われる。hot の `SharedSlice` は、lease を持ったまま他 thread で ring メモリを読む | Miri / TSan の対象（ASan はメモリ安全性だけで、データ競合は検出しない） |
| atomic | commit の通知（`src/commit.rs` の `committed` / `handles` / `armed`）、lease（`src/lease.rs` の `counts` / `armed`）と、観測用の mirror（`src/monitor.rs`、Relaxed） | commit の通知と lease は loom で検査している。mirror は対象外（§2.7） |
| I/O | `rustix` で pwrite / fdatasync、`tempfile` を使う file backend テスト | Miri は isolation 無効化が必要 |
| 既存テスト | unit（`src/**` の `#[cfg(test)]`、`src/tests/*`）、integration（`tests/local_runtime.rs`、`tests/e2e/`）、proptest（`crash_sim`、`cold_sim`）、`examples/` | そのまま流用 |

## 2. 実施できるテストの列挙

### 2.1 Unit test
- 対象: `frame` / `header` / `pos` / `memory` の純粋ロジックと、`src/tests/` のテスト。
- コマンド: `cargo test --lib`
- 備考: 多くは `SimDisk` / `SimStorage`（`io/sim.rs`）を使い、実ファイルに触らない。`SimRing` を使うテストは flush も同じ thread で行うので決定的。`Ring` を使うテストは実際の I/O thread が動くので、thread のタイミングに依存しないように書く。cold read の完了順は `HeldReads` で制御できる。`file_backend` は実ファイルを使う。

### 2.2 Integration test
- 対象: `tests/local_runtime.rs`（tokio current-thread + LocalSet 上の実利用）、`tests/e2e/`（大量のデータを流し、全件を検査する。設計は `e2e-test.md`）、`examples/local_runtime.rs` のビルド確認。
- コマンド: `cargo test --test local_runtime` / `cargo test --test e2e` / `cargo build --examples`
- `tests/e2e/` は量が多いので、Miri では実行しない（`#![cfg(not(miri))]`）。
- 備考: 実ファイル（tempfile）と実スレッドを使う。OS 差（Linux / macOS）を見るため matrix に両方入れる。

### 2.3 Property test（proptest）
- 対象:
  - `crash_sim`: 任意の位置でクラッシュや I/O エラーを起こし、復旧後の整合性を検査する。
  - `cold_sim`: writer がディスクを周回する間の cold read を検査する（完了の順序、I/O エラー、クラッシュを混ぜる）。
- 通常 CI: 既定 256 ケース。nightly（未導入）: `PROPTEST_CASES=4096`。環境変数は、コードで指定したケース数より優先される。
- `proptest-regressions/` はコミット済みなので、常に再生される（Miri では読まない）。失敗時に seed を artifact にアップロードする処理は未導入。

### 2.4 Doc test / lint / build
- `cargo test --doc`、`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`
- `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`
- ライブラリ単体のビルド（未導入）: `cargo build --lib`。`--all-targets` は dev-dependencies の feature も有効にするので、依存の feature の不足を見逃す（tokio の `rt` で実際に起きた）。
- MSRV 確認（未導入）: MSRV はまだ決めていない。edition 2024 なので、少なくとも Rust 1.85 以上

### 2.5 Miri
- 目的: `RingMemory` の raw ptr 操作の UB 検出（範囲外、alias 違反、未初期化読み、`&mut` の重なり）。`slice_mut` が `&self` から `&mut [u8]` を返すため、Stacked/Tree Borrows 上の検査価値が高い。
- コマンド: `cargo +nightly miri test --lib`（`MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance"`）
- 注意:
  - file backend / `tempfile` / `rustix` は isolation 無効化が必要。それでも通らないテスト（O_DIRECT 系など将来分）は `#[cfg_attr(miri, ignore)]`。
  - proptest は遅いので、CI では `PROPTEST_CASES=10` にする。操作の数を減らし、`failure_persistence` を off にするのは `cfg!(miri)` で切り替える。
  - flush thread や read thread などの実スレッドも Miri は実行できる。データ競合検出も効く。
  - （未導入）`-Zmiri-many-seeds=0..16` を nightly ジョブで回し、スレッドスケジュール差を見る。1 つの seed では見つからない競合がある（cold read のテストと graceful shutdown で実際に起きた）。
  - （未導入）Tree Borrows でも確認する（`-Zmiri-tree-borrows`）。両方で通ることを目標にする。

### 2.6 AddressSanitizer（+ LeakSanitizer、未導入）
- 目的: heap の buffer overflow / use-after-free / double free / leak。Miri が遅くて回せない大きめのシナリオ（実サイズの ring、長い crash_sim）を対象にする。Miri が通せない FFI/syscall 経由の経路も見られる。
- コマンド:
  ```
  RUSTFLAGS="-Zsanitizer=address" RUSTDOCFLAGS="-Zsanitizer=address" \
    cargo +nightly test --lib --tests --target x86_64-unknown-linux-gnu
  ```
- 注意: `--target` の明示が必須（build script / proc-macro への汚染回避）。doc test は除外が安全。`ASAN_OPTIONS=detect_leaks=1`。
- 備考: ring は `alloc_zeroed` の生 alloc なので、ASan は境界に redzone を置いて off-by-one を拾える。

### 2.7 loom

- 目的: 自前の atomic で組んだ protocol について、メモリ順序と interleaving を網羅的に検査する。
- 設計 §16.2 の L1 で、commit 通知の検証と同時に導入した。

| 対象 | 時期 | 確かめること |
|---|---|---|
| commit の通知（`armed` / `committed` / `handles`） | 導入済み（L1） | driver が commit や最後の handle の drop を取りこぼさないこと。`commits_settled()` の後の `refresh_commits()` が、最後の commit を読むこと（設計 §9.8） |
| lease（`src/tests/loom_lease.rs`） | 導入済み（6b） | writer の wake を取りこぼさないこと（別のスロットの返却で早く起こされた場合と、複数の append が待つ場合を含む）。consumer の読み取りが writer の上書きより先に終わること（ring メモリは loom の `UnsafeCell` で模す） |

- 対象外:
  - 観測用の mirror: Relaxed で、値どうしの整合性を保証しない。
  - flush のメモリ貸し出し、read thread、remote の channel: 同期を std / tokio に任せている。loom では channel もモデルに置き換わるので、実物のコードを Miri / TSan で動かす。
  - `WakerList` と driver の `kick`: ring thread 内だけで使う。
  - cold read のバッファの pool: `ArrayQueue` をそのまま使い、空きを待つ処理も無い。
  - writer が lease を無視しないこと: 本物の writer は loom のモデルに載らない。実物のコードを Miri / TSan で動かして確かめる（`src/tests/shared.rs` の `consumers_race_with_the_writer`）。
- 構成:
  - loom は `[target.'cfg(loom)'.dev-dependencies]` に置く。`cfg(loom)` は `Cargo.toml` の `[lints.rust]` で `unexpected_cfgs` に登録している。
  - `src/loom/` が、通常は std の型を、`cfg(all(test, loom))` のときは loom の型を export する。他 thread と共有する atomic と `Arc` などは、`crate::loom::sync` から使う。
  - std のまま使う例外: `Inner::failure` の `Arc`（loom の `Arc` は `Error` を実装しない）、I/O thread の `Mutex` と channel（loom の対象外）。
  - テストは `src/tests/loom_*.rs` に `#[cfg(loom)]` で置き、`loom::model(|| { ... })` で書く。テスト名は `loom_` で始める。
- 実行: `RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 cargo test --lib --release --target-dir target/loom loom_`
  - loom の型は `loom::model` の外では使えないので、`loom_` で絞り、通常のテストは一緒に実行しない。
  - `--target-dir` は、通常のビルドのキャッシュと分けるため（省略できる）。
  - `LOOM_MAX_PREEMPTIONS` は状態爆発を抑えるための上限で、それを超える回数の preemption を含む interleaving は検査されない。3 なら 9 件で約 2 秒（release build の後、手元の macOS で）。上限なしでは、2 thread のテスト 2 件はすぐ終わるが、3 thread のテストは、1 件が約 110 秒かかり、もう 1 件は終わる前に打ち切った。
  - deadlock を検出すると、loom の後始末の途中で process が abort することがある。その場合は残りのテストが実行されないので、1 件ずつ実行して確かめる。
- 制約: `Notify` などの tokio の型は、loom のテストで直接使わない。
  - `--cfg loom` は依存の tokio にも効く。ただし、tokio が loom の型に切り替わるのは tokio 自身のテストだけ（`cfg(all(test, loom))`）で、依存として使うと std の型のままになる（tokio 1.54.1 で確認）。そのため、loom は `Notify` の内部を追跡できない。
  - `src/loom/mocked.rs` の `Notify` は、待つ前に来た通知を 1 つ残す（permit）モデル。待てる task は 1 つだけ。tokio の `Notify` 自体は検証の対象外。
  - lease のテストでは、ring メモリへのアクセスを loom の `UnsafeCell` で模す。

### 2.8 追加で有効なもの（提案、すべて未導入）
| 種別 | 内容 | 頻度 |
|---|---|---|
| ThreadSanitizer | `-Zsanitizer=thread -Zbuild-std`、実スレッドでの data race 検出（flush thread と writer、commit、`SharedSlice` と writer）。6b では手元（macOS arm64）で全ライブラリテストを実行し、わざと入れた lease の bug 3 種類をすべて検出した。Miri（3 seed）は、`is_free` の load を Relaxed にする bug を検出しなかった | nightly |
| MSan | 未初期化読み。`-Zbuild-std` が必要で運用コスト大 → 当面見送り | - |
| cargo-fuzz | frame / header / recovery の decode にランダム入力（破損ファイルからの復旧が落ちないこと） | nightly（短時間） |
| cargo-deny / audit | 依存の脆弱性・ライセンス | 週次 |
| Coverage | `cargo llvm-cov`、Codecov にアップロード | PR |
| Bench | `benches/throughput.rs` は手動で実行できる。CI での回帰検知は未導入（専用 runner 以外では参考値） | 手動 |

## 3. ワークフロー設計

### 3.1 トリガ別の構成

| ワークフロー | トリガ | 内容 | 状態 |
|---|---|---|---|
| `ci.yml` | PR / push to master | `lint`: fmt、clippy、doc | 導入済み |
| `ci.yml` | PR / push to master | `unit-tests`: unit、doc test。`integration-tests`: integration、examples のビルド（どちらも Linux + macOS、stable） | 導入済み |
| `ci.yml` | PR / push to master | `miri-unit-tests`、`miri-integration-tests`（proptest 縮小、single seed）。unit は 12〜14 分かかる | 導入済み |
| `ci.yml` | PR / push to master | ライブラリ単体のビルド、MSRV、ASan（Linux のみ） | 未導入 |
| `ci.yml` | PR / push to master | `loom`（`LOOM_MAX_PREEMPTIONS=3`） | 導入済み |
| `nightly.yml` | cron 毎日 + 手動 | Miri many-seeds / Tree Borrows、proptest 4096 ケース、TSan、fuzz 5 分 | 未導入 |
| `audit.yml` | cron 週次 | cargo-deny / audit | 未導入 |

loom は、preemption の上限を 3 にすれば短時間で終わるので、PR ごとに回す。6b などでテストが増えて長くなったら、上限を上げた検査とあわせて `nightly.yml` への移動を検討する。

### 3.2 `ci.yml`

導入済みのジョブの定義は `.github/workflows/ci.yml` を参照する（二重管理を避けるため、ここには書かない）。

未導入の ASan ジョブの骨子:

```yaml
  asan:
    runs-on: ubuntu-latest
    env:
      RUSTFLAGS: -Zsanitizer=address
      ASAN_OPTIONS: detect_leaks=1
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@nightly
      - uses: Swatinem/rust-cache@v2
      - run: cargo test --lib --tests --target x86_64-unknown-linux-gnu
```

注意: ワークフロー全体の `RUSTFLAGS: -D warnings` は、nightly toolchain を使うジョブでは上書きする（nightly の新しい lint で落ちるため）。Miri のジョブは空にしている。loom のジョブも `RUSTFLAGS` を上書きするので、`--cfg loom` と一緒に `-D warnings` も指定している。

### 3.3 `nightly.yml` の骨子（未導入）
- `miri-seeds`: `MIRIFLAGS="... -Zmiri-many-seeds=0..32"` と、`-Zmiri-tree-borrows` の 2 系統を matrix で。
- `proptest-long`: `PROPTEST_CASES=4096 cargo test --release --lib _sim`（`crash_sim` と `cold_sim`）。失敗時は `proptest-regressions/` と出力を artifact 化し、再現用に PR を作る運用とする。
- `tsan`: `RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test -Zbuild-std --target x86_64-unknown-linux-gnu --lib`
- `fuzz`: `cargo fuzz run <target> -- -max_total_time=300`（fuzz target は別途追加）。corpus は cache。
- `loom`: 必要になったら、`LOOM_MAX_PREEMPTIONS` を上げたジョブを追加する（§3.1）。

### 3.4 段階的な導入順
1. **Phase 1**（MSRV 以外は完了）: `lint` / unit・integration テスト（matrix）/ MSRV。
2. **Phase 2**（Miri は完了、ASan は未導入）: Miri / ASan。
3. **Phase 3**（未着手）: `nightly.yml`（long proptest / many-seeds / TSan）。
4. **Phase 4**（完了。設計 §16.2 の L1）: `src/loom/`、loom のテスト、CI のジョブを導入し、commit 通知を検証した。lease のテストは 6b で追加した。
5. **Phase 5**（未着手）: coverage、cargo-deny、fuzz。

## 4. 運用ルール（方針）
- PR は `ci.yml` のすべてのジョブが通ってからマージする。`nightly.yml` を導入したら、その失敗は issue を自動起票して追う。
- Miri / ASan / loom で見つかった問題は、再現するテストを `src/tests/` に追加して修正する。
- `unsafe` を増やす PR は、Miri で通るテストを同時に追加することをレビュー基準にする。
- （未導入。今は最新の `nightly` を使っている）nightly toolchain は日付固定（`nightly-YYYY-MM-DD`）にして、定期的に手動更新する。Miri/sanitizer の破壊的変更で CI が突然壊れるのを避けるため。

## 5. 未確定事項
- Linux のみで十分か（macOS は ASan/Miri を回さない前提）。
- fuzz / TSan を導入するか。
- 今後 io_uring / O_DIRECT バックエンド（設計 §12）が入ると、kernel 要件のため専用 runner が必要になる可能性。

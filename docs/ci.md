# spoolith CI 設計

GitHub Actions を前提とする。目的は「通常のテストを毎 PR で必ず通す」ことと、「unsafe / 並行性 / メモリ安全性の検査を、コストに見合う頻度で回す」ことの両立。

## 1. 現状の整理（テスト対象の性質）

| 項目 | 現状 | CI への影響 |
|---|---|---|
| unsafe | `src/memory.rs`（`alloc_zeroed` / raw ptr / `write_volatile` / `slice_mut`）、`core.rs` `recovery.rs` `io/mod.rs` の呼び出し側 | Miri / ASan の主対象 |
| スレッド | `ThreadBackend`（`std::thread` + `mpsc`）が ring メモリを writer と共有（設計 §7.4） | ASan / TSan / loom の対象 |
| atomic | **現時点のコードには無い**（`Cell` / `RefCell` / `Rc` 中心）。設計 §10 の `AtomicU64::fetch_max`、lease `AtomicU32` は未実装 | loom は実装後に有効化（§3.4） |
| I/O | `rustix` で pwrite / fdatasync、`tempfile` を使う file backend テスト | Miri は isolation 無効化が必要 |
| 既存テスト | unit（`src/**` の `#[cfg(test)]`、`src/tests/*`）、integration（`tests/local_runtime.rs`）、proptest（`crash_sim`）、`examples/` | そのまま流用 |

## 2. 実施できるテストの列挙

### 2.1 Unit test
- 対象: `frame` / `header` / `pos` / `memory` の純粋ロジック、`src/tests/{core_basic,ring,file_backend,crash_sim}.rs`。
- コマンド: `cargo test --lib`
- 備考: SimBackend（`io/sim.rs`）を使うので I/O なしで決定的。

### 2.2 Integration test
- 対象: `tests/local_runtime.rs`（tokio current-thread + LocalSet 上の実利用）、`examples/local_runtime.rs` のビルド確認。
- コマンド: `cargo test --test local_runtime` / `cargo build --examples`
- 備考: 実ファイル（tempfile）と実スレッドを使う。OS 差（Linux / macOS）を見るため matrix に両方入れる。

### 2.3 Property test（proptest）
- 対象: `crash_sim`（任意の位置でクラッシュさせ、復旧後の整合性を検査）。
- 通常 CI: 既定 256 ケース。nightly: `PROPTEST_CASES=4096`。
- `proptest-regressions/` はコミット済みなので、常に再生される。失敗時は seed を artifact にアップロードする。

### 2.4 Doc test / lint / build
- `cargo test --doc`、`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`
- `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`
- MSRV 確認（edition 2024 なので Rust 1.85 以上）: `cargo +1.85 check`

### 2.5 Miri
- 目的: `RingMemory` の raw ptr 操作の UB 検出（範囲外、alias 違反、未初期化読み、`&mut` の重なり）。`slice_mut` が `&self` から `&mut [u8]` を返すため、Stacked/Tree Borrows 上の検査価値が高い。
- コマンド: `cargo +nightly miri test --lib`（`MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance"`）
- 注意:
  - file backend / `tempfile` / `rustix` は isolation 無効化が必要。それでも通らないテスト（O_DIRECT 系など将来分）は `#[cfg_attr(miri, ignore)]`。
  - proptest は遅いので `PROPTEST_CASES=16`、`failure_persistence` は miri 時 off（`cfg!(miri)` で `ProptestConfig` を切替）。
  - `ThreadBackend` の実スレッドも Miri は実行できる。データ競合検出も効く。
  - 追加で `-Zmiri-many-seeds=0..16` を nightly ジョブで回し、スレッドスケジュール差を見る。
  - Tree Borrows でも確認する（`-Zmiri-tree-borrows`）。両方で通ることを目標にする。

### 2.6 AddressSanitizer（+ LeakSanitizer）
- 目的: heap の buffer overflow / use-after-free / double free / leak。Miri が遅くて回せない大きめのシナリオ（実サイズの ring、長い crash_sim）を対象にする。Miri が通せない FFI/syscall 経由の経路も見られる。
- コマンド:
  ```
  RUSTFLAGS="-Zsanitizer=address" RUSTDOCFLAGS="-Zsanitizer=address" \
    cargo +nightly test --lib --tests --target x86_64-unknown-linux-gnu
  ```
- 注意: `--target` の明示が必須（build script / proc-macro への汚染回避）。doc test は除外が安全。`ASAN_OPTIONS=detect_leaks=1`。
- 備考: ring は `alloc_zeroed` の生 alloc なので、ASan は境界に redzone を置いて off-by-one を拾える。

### 2.7 loom
- 目的: lock-free 部分のメモリ順序・interleaving の網羅検査。対象は設計 §10 の以下:
  - reader committed の `fetch_max`（任意 thread）→ ring thread の Acquire load
  - lease の `AtomicU32` の加減算と `AtomicWaker`
  - 観測用 mirror の Release store
  - flush job の送信 → 完了通知による happens-before（ring メモリの貸し出し）
- **現状は atomic が存在しないため、実装が入った段階で有効化する**（それまで job は置かない）。
- 導入方針:
  - `[target.'cfg(loom)'.dependencies] loom = "0.7"`
  - atomic / `Arc` / `thread` を `src/sync.rs` の薄い shim 経由にし、`cfg(loom)` で `loom::sync` に切替。
  - テストは `src/tests/loom_*.rs` に `#[cfg(loom)]` で置き、`loom::model(|| { ... })` で書く。
  - `RUSTFLAGS="--cfg loom" cargo test --lib --release loom_ -- --test-threads=1`、`LOOM_MAX_PREEMPTIONS=3` で状態爆発を制限。
- 制約: `--cfg loom` は依存の tokio にも効く（tokio も `cfg(loom)` を持つ）。tokio を巻き込まないよう、loom テストでは tokio 型を使わず、shim 層で完結するコア部分（atomic プロトコル）だけを対象にする。ring メモリの貸し出しは loom の `UnsafeCell` で模す。

### 2.8 追加で有効なもの（要望外だが提案）
| 種別 | 内容 | 頻度 |
|---|---|---|
| ThreadSanitizer | `-Zsanitizer=thread -Zbuild-std`、ThreadBackend と writer の race 検出。atomic 導入後は特に有効 | nightly |
| MSan | 未初期化読み。`-Zbuild-std` が必要で運用コスト大 → 当面見送り | - |
| cargo-fuzz | frame / header / recovery の decode にランダム入力（破損ファイルからの復旧が落ちないこと） | nightly（短時間） |
| cargo-deny / audit | 依存の脆弱性・ライセンス | 週次 |
| Coverage | `cargo llvm-cov`、Codecov にアップロード | PR |
| Bench | 命令数での回帰検知（PR）、固定マシンでの定期計測。詳細は `docs/benchmark.md` | PR / 日次 |

## 3. ワークフロー設計

### 3.1 トリガ別の構成

| ワークフロー | トリガ | 内容 | 目標時間 |
|---|---|---|---|
| `ci.yml` | PR / push to master | fmt, clippy, unit, integration, doc, examples（Linux + macOS matrix, stable） | < 5 分 |
| `ci.yml` (miri) | PR / push | `miri` ジョブ（proptest 縮小、single seed） | < 10 分 |
| `ci.yml` (asan) | PR / push | ASan ジョブ（Linux のみ） | < 8 分 |
| `nightly.yml` | cron 毎日 + 手動 | Miri many-seeds / Tree Borrows、proptest 4096 ケース、TSan、fuzz 5 分、loom（有効化後） | < 60 分 |
| `audit.yml` | cron 週次 | cargo-deny / audit | 数分 |

loom は状態爆発の可能性があるため、まず nightly に置き、所要時間が短ければ PR に昇格する。

### 3.2 `ci.yml` の骨子

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [master]

env:
  CARGO_TERM_COLOR: always
  RUSTFLAGS: -D warnings

concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: true

jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with: { components: "rustfmt, clippy" }
      - uses: Swatinem/rust-cache@v2
      - run: cargo fmt --check
      - run: cargo clippy --all-targets -- -D warnings
      - run: RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

  test:
    strategy:
      matrix:
        os: [ubuntu-latest, macos-latest]
    runs-on: ${{ matrix.os }}
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - uses: Swatinem/rust-cache@v2
      - run: cargo test --lib
      - run: cargo test --test local_runtime
      - run: cargo test --doc
      - run: cargo build --examples

  msrv:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@1.85
      - run: cargo check --all-targets

  miri:
    runs-on: ubuntu-latest
    env:
      MIRIFLAGS: -Zmiri-disable-isolation -Zmiri-strict-provenance
      PROPTEST_CASES: "16"
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@nightly
        with: { components: miri }
      - uses: Swatinem/rust-cache@v2
      - run: cargo miri setup
      - run: cargo miri test --lib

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

注意: ジョブ全体の `RUSTFLAGS: -D warnings` は nightly ジョブでは外す（nightly 側の新 lint で落ちるため）。上の `asan` は job レベル env で上書きしているので該当する。

### 3.3 `nightly.yml` の骨子
- `miri-seeds`: `MIRIFLAGS="... -Zmiri-many-seeds=0..32"` と、`-Zmiri-tree-borrows` の 2 系統を matrix で。
- `proptest-long`: `PROPTEST_CASES=4096 cargo test --release crash_sim`。失敗時は `proptest-regressions/` と出力を artifact 化し、再現用に PR を作る運用とする。
- `tsan`: `RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test -Zbuild-std --target x86_64-unknown-linux-gnu --lib`
- `fuzz`: `cargo fuzz run <target> -- -max_total_time=300`（fuzz target は別途追加）。corpus は cache。
- `loom`: 有効化後に追加。

### 3.4 段階的な導入順
1. **Phase 1**: `lint` / `test`（matrix）/ `msrv`。まず緑にする。
2. **Phase 2**: `miri` / `asan`。通らないテストの `cfg(miri)` 対応を同時に入れる。
3. **Phase 3**: `nightly.yml`（long proptest / many-seeds / TSan）。
4. **Phase 4**: commit / lease の atomic 実装と同時に `src/sync.rs` shim と loom テストを導入。
5. **Phase 5**: coverage、cargo-deny、fuzz。

## 4. 運用ルール
- `master` は required checks（`lint` / `test` / `miri` / `asan`）を通らないとマージ不可。nightly の失敗は issue を自動起票して追う。
- Miri / ASan / loom で見つかった問題は、再現するテストを `src/tests/` に追加して修正する。
- `unsafe` を増やす PR は、Miri で通るテストを同時に追加することをレビュー基準にする。
- nightly toolchain は日付固定（`nightly-YYYY-MM-DD`）にして、定期的に手動更新する。Miri/sanitizer の破壊的変更で CI が突然壊れるのを避けるため。

## 5. 未確定事項
- Linux のみで十分か（macOS は ASan/Miri を回さない前提）。
- fuzz / TSan を導入するか。
- Phase 4 の shim 方針（自前 `sync.rs` か、`loom` を直接 `cfg` で切替か）。
- 今後 io_uring / O_DIRECT バックエンド（設計 §12）が入ると、kernel 要件のため専用 runner が必要になる可能性。

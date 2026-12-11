# spoolith E2E テスト 設計

Status: Draft / 2026-11-29 作成

公開 API だけを使い、実ファイルと実スレッドで「送ったデータが欠損なく届くか」を user の視点で確かめるテストの設計。実装計画と優先度は §7、先に決めてほしいことは §8 にまとめた。

文中の実測値は、公開 API だけを使ったプロトタイプ（repo には入れていない）で取った。環境は macOS / arm64 / 12 コア。特に書いていなければ debug build、`SyncMode::None`。対象は `4e5e016`。C1 の結果は、T0a、T0b、T0d の修正を入れた `ec08ab5` のコピーで取り直した。課題 3 の比較も `ec08ab5` のコピーで測った。課題 1〜4 は、6c と 6d が入った `ec08ab5` でも再現した（課題 4 は、開き直した小さな ring で、tail = 0 のまま `Lagged` になることを確認）。他の環境では参考値として扱う。記号（S / M / D / R / H）は `design.md` §3.2 と同じ。

---

## 0. 要点

- **今のテストに足りないのは、ロジックの網羅ではなく「量」と「本物の並行性」**。ロジックは unit test と proptest でよくカバーされている。一方、remote の購読で全件受信を確かめるテストは 40 件（約 10 KiB）しか流さず、メモリ window にも収まっている。`Ring` を通して実ファイルを周回させるテストも、読み返しているのは最後の 16 セグメントだけ（§1.1）。
- **「欠損なし」の定義は経路ごとに分ける**（§2.1）。Blocking なら「入力と完全に一致」、Lossy なら「飛んだ範囲が必ず `Lagged` で報告される」、再起動をまたぐなら「隙間がなく、重複は永続化された commit より後だけ」とする。
- **一周以上書くと、全件が disk に残ることはない**。そこで、一周分より少なく書く → 閉じる → 開き直して全件検査、を同じファイルで繰り返す（**世代方式**、§2.4）。周回させながら、すべてのレコードが disk にあることを一度は確かめられる。
- **周回のバグは、大量のデータより小さい ring で探す**。64 KiB の ring なら、54 MiB を 0.4 秒で流すだけで 863 周する。3〜4 分の soak は、時間に依存する挙動と、位置が 4 GiB（u32 の範囲）を超えた後の確認に使う。release build は約 2.6 GiB/s で書けるので、**soak にはレート制限が必須**。制限しないと 4 分で約 600 GiB 書く。
- **overwrite のテストは 2 種類に分ける**。結果を正確に予測できる**決定的なテスト**（`LagPolicy` ごとに、どこまで捨てるか）と、writer と cold read を実際に競合させる**競合テスト**（§3 の C）。
- **狙った状況が本当に起きたことも検査する**（§2.5）。検査しないと、cold read が一度も走らなくてもテストは通ってしまう。
- **プロトタイプで crate 側の課題が 4 つ見つかった**（§1.2）。課題 1 は、**再起動すると未 commit のレコードがエラーなしで失われる**というデータ欠損。**4 つとも、テストを作り始める前に直した**（§7 の T0。課題 1 は、T0 で欠損を通知し、T3d で防ぐ option `retain_uncommitted` を加えた）。

---

## 1. 現状の整理

### 1.1 既存テストのカバー範囲

「十分」の項目は、e2e に専用のケースを作らない（他のシナリオの中で自然に通るだけ）。

| 観点 | 既存テスト | 評価 | e2e での扱い |
|---|---|---|---|
| frame の配置、セグメントをちょうど埋める場合、次のセグメントへの移動 | `core_basic`、`crash_sim` | 十分 | レコード長に境界値を混ぜるだけ |
| 位置の計算（2 の冪でない D、R = 1、disk とメモリの wrap） | `pos` の proptest、`core_basic`、`crash_sim` | 十分 | 代表的な構成だけ（§4.1） |
| 設定の検証、既存ファイルとの不一致 | `core_basic`、`file_backend` | 十分 | 対象外 |
| 電源断、torn write、復旧時のフォールバック | `crash_sim`、`cold_sim` の `Crash` | 十分。実ファイルでは再現できない | 対象外。process kill だけ扱う（D） |
| flush のきっかけ（時間、閾値、barrier） | `ring`（`flushes_after_interval` など） | 十分 | 専用ケースなし。設定だけ変える（§4.2） |
| flush のエラー、リトライ、`Failed` | `ring`、`core_basic`、`crash_sim` | 十分。実ファイルにはエラーを注入できない | 対象外 |
| `LagPolicy` の再開位置、guard | `lag_policy`、`cold_sim` | 位置の計算は十分。remote を通した、実ファイルでのデータの検査はない | C1 で少数だけ |
| cold read と上書きの競合（I6） | `cold`、`cold_sim` | ロジックは十分。ただし `SimDisk` の read / write は 1 回ごとに Mutex で守られていて、**pread と pwrite が途中で混ざる状況（torn read）は起きない** | C2 で補う |
| Blocking reader が writer を止める条件 | `blocking_reader`、`remote` | 条件は十分（最大 16 件） | B で量を流す |
| commit の永続化と通知、graceful shutdown | `commit`、`shutdown`、`loom_commit` | 個々の条件は十分。**まとめて commit する uploader** がない | B、D の終了時に確認（課題 2） |
| `SharedSlice` と lease | `shared`、`loom_lease`、`cold_sim` | プロトコルは十分。実ファイルと量のテストはない | F |
| 複数 task からの append、`RingMonitor` | `ring`、`monitor` | 十分 | 専用ケースなし（monitor は観測に使う） |
| **実ファイルでの周回** | `tests/local_runtime.rs` の `wraps_the_disk`、`file_backend` | **弱い**。前者は約 3 周するが、読み返すのは最後の 16 セグメントだけで、**残りの約 44 セグメントは未検証**。後者は disk 全体を検査するが 500 件だけで、`Ring` / driver / channel を通らない | **A（P0）** |
| **remote の購読での全件受信** | `remote` の `consumer_on_another_thread` | **弱い**。40 件（約 10 KiB）でメモリ window（16 KiB）に収まり、cold read も周回も起きない | **B（P0）** |
| **実スレッドでの cold read** | `cold` の `read_threads` | **弱い**。12 件で、書き終えてから読むので writer と競合しない | **B（P0）**、C2 |
| **再起動をまたぐ at-least-once** | `commit` | **弱い**。tail が commit を越えた後の再起動がない | **D（P0）**。課題 1 |

### 1.2 プロトタイプで見つかった課題

4 つとも T0 で修正済み（課題 1 は、T0a で欠損を通知し、T3d で防ぐ option を加えた）。以下の手順と結果は修正前のもの。課題 1 はデータ欠損で、課題 2 と 3 では shutdown が遅れ、2 では再配送も起きる。課題 4 は `design.md` の式どおりの挙動だが、`Lagged` で報告はされるものの、まだ読めるデータを捨てるので、式から直す。

#### 課題 1: 再起動すると、未 commit のレコードがエラーなしで失われる（データ欠損）

- **手順**: `Blocking` + `Durable` + `StartAt::Committed` の購読で、最初の batch だけを commit し、後続の batch は受け取ったまま commit しない（upload 中に相当）。writer が一周分先まで進み、reader を待って止まったところで再起動する。
- **結果**: 再開した購読は commit の位置ではなく tail から始まり、**53〜144 件が失われた。`Lagged` も `NotFound` も返らない**。D = 16 / 256 / 1024（S = 4 KiB、最大 4 MiB の ring）のすべてで、次のどちらの止め方でも起きた。
  - `shutdown_timeout`（50 ms に設定）を過ぎた正常な shutdown
  - shutdown せずに runtime を drop（crash 相当）
- **原因**:
  1. tail を止めるのは reader の読み取り位置（`pos`）で、commit ではない（`src/core.rs` の `min_blocking_pos`）。そのため、受け取ったが commit していないデータは上書きされうる。これは `design.md` §9.8 に既知の制限として書いてある（「必要になったら追加する」option）。
  2. 復旧時に `committed` を `[tail, head]` へ clamp する（`src/core.rs` の `RingCore::from_recovered`）ので、commit が tail より古かったことが分からなくなる。§9.8 では Blocking は `NotFound`、Lossy は `Lagged` になるはずだが、どちらも起きない。`StartAt::Committed` の doc にある at-least-once とも合わない。
- **対応案**:
  - (a) 最低限: 下限の clamp をやめて、再起動後も `NotFound` / `Lagged` になるようにする。欠損は防げないが、気づけるようになる。`ec08ab5` のコピーで試すと、上の 6 通り（D 3 種類 × 止め方 2 種類）すべてで、再購読が「commit 位置が tail より古い」というエラーになった（Lossy は試していない）。
  - (b) 欠損自体を防ぐ: 名前付きの Blocking reader では、`pos` ではなく commit 位置で tail を止める（§9.8 の option）。再起動から再購読までの間や、購読が切れている間も止めるには、reader がいなくても tail を止める仕組みが要る。今のヘッダには `kind` がないので、フォーマットの検討も必要。
  - (a) は T0a で入れた。(b) は T3d で、reader ごとに選ぶ option `retain_uncommitted` として入れた（`design.md` §9.10）。デフォルトでは今も (a) の動作になる。

#### 課題 2: まとめて commit する uploader がいると、shutdown が timeout まで待ち、最後の commit が残らない

- **手順**: `Durable` の購読で 256 KiB ごとに upload して commit し、端数は `recv()` が `None` を返した後に commit する。batch upload としては自然な書き方。
- **結果**:

  | visibility | 端数の扱い | shutdown の時間 | 永続化されなかった commit |
  |---|---|---|---|
  | `Durable` | `None` の後に commit | **5.00 秒**（`shutdown_timeout` の既定値） | **111,024 B 分**（再起動後に再配送される） |
  | `Durable` | 20 ms 待って次が来なければ commit（linger） | 0.11 秒 | なし |
  | `Written` | `None` の後に commit | 0.08 秒 | なし |

- **原因**: `Durable` の reader は、ring が `Closing` の間も「まだ durable が進むかもしれない」として待つ（`src/reader.rs` の `Reader::ready` が見る `may_flush`）。このため、shutdown は commit を待ち、uploader は `None` を待つという**待ち合い**になる。
- **対応（T0b）**: `Closing` 中でも、`durable == write` ですべて読み終えていれば `Closed` を返す。at-least-once の範囲内なので欠損ではないが、uploader の書き方として自然なので直す。`ec08ab5` のコピーで試すと、上の表の 1 行目の条件でも shutdown は 0.08 秒で終わり、すべての commit が永続化された。

#### 課題 3: append が stall した直後に shutdown すると、全件 commit 済みでも timeout まで待つ

- **手順**: R = 1 で 1 件書いて flush した後、次のセグメントに入る大きさのレコードを `try_append` すると `Full` になる。最後のレコードの `next_pos` を commit してから shutdown する。
- **結果**: timeout を 3 秒にすると、shutdown に 3.01 秒かかった。
- **原因**: stall の前に `write` だけが次のセグメントの先頭（4096）へ進む。一方、最後のレコードの `next_pos` は 112 なので、`committed >= write`（`src/commit.rs` の `CommitSlot::settled`）を満たせない。
- **再起動しても直らない**: 全件 commit してから閉じて開き直すと、`write` = 4096、commit = 112 のまま復元される。Blocking reader で最後まで読むと、レコードは 0 件で `pos` は 4096 まで進む。commit するものは何もないのに、shutdown はやはり 3.01 秒かかった（`ec08ab5`）。
- **影響は待ち時間だけ**: 欠損も重複も起きない。データは待つ前に flush され、commit も、待っている間に（`flush_interval` 後の）ヘッダだけの flush で永続化される。その後なら、待っている途中で process が終わっても、書かれないのは `CLEAN_SHUTDOWN` フラグを立てる最終ヘッダだけ（その前に終わると、shutdown 中でなくても起きる通常の再配送になる）。下の表のすべての条件と、待っている途中で runtime を drop した場合について、開き直して 1 件追記し、読めるのがその 1 件だけであることを確かめた。
- **待つのは、handle が残っている間だけ**: `Closed` / `None` を受け取って `Reader` や `Subscription` を drop すれば、`CommitHandle` も残らないので待たない。ただし `Durable` では課題 2 のために `Closed` / `None` が届かず、drop できない。`shutdown_timeout` を 1 秒にして測った結果（local / remote とも同じ。「待つ」は約 1 秒、「待たない」は 0.01 秒未満）:

  | consumer の書き方 | 修正前 | T0b の後 | T0b + 下の 1 | T0b + 下の 1 と 2 |
  |---|---|---|---|---|
  | `Closed` / `None` を受け取ったら drop する | `Durable` だけ待つ | 待たない | 待たない | 待たない |
  | shutdown が終わるまで持ち続ける | 待つ | 待つ | **再起動後だけ**待つ | 待たない |

- **対応（T0c）**: 2 か所の小さな変更で直せる。テストと doc を除いて約 15 行。**append と reader の処理、ディスクフォーマット、commit の通知は変えない**。
  1. **commit の位置に終端マーカーがあり、その次が `write` なら、全件 commit 済みとみなす**。padding の先頭には必ず終端マーカーがあるので、これだけで残りが padding だけだと分かり、新しい状態を持つ必要はない。M ≥ 2 なので、動作中は直前のセグメントが必ずメモリにある。
  2. **復旧時に、`head` がセグメント境界にあれば直前のセグメントもメモリに読み込む**。読み込まないと、再起動後は 1 の判定ができない。増えるのは、この場合に open で読む最大 1 セグメントだけ（既定で 1 MiB）。
- **採用しなかった案**:
  - 最後のレコードの終端をメモリで覚える: 終端はヘッダにないので、再起動後に分からなくなる。ヘッダに加えると、フォーマットが変わる。
  - reader が読み飛ばした padding を記録する（以前の案）: hot、cold、`SharedSlice` の 3 経路を変える必要があり、記録したときに driver を起こす処理も要る。
  - stall するときに `write` を進めない: R = 1 で flush するものがなくなり、writer が進めなくなる（`slow_path` のコメント）。flush の前提も変わるので、大きな修正になる。

#### 課題 4: まだ一周していなくても、Lossy reader は tail 付近のデータを捨てる

- **手順**: H = 29、`cold_guard_segments` = 5 の新しい ring で、セグメント 0 で止まった reader を残し、writer を 12 セグメント先まで進める。
- **結果**: 何も上書きされていない（tail = 0）のに `Lagged` になった。欠損は `Oldest` で 37 件または 66 件（slack による）、`Latest` で 89 件。セグメント 8 で止めた場合は、同じ 12 セグメントの遅れでも欠損しない。
- **原因**: guard の範囲は常に `tail + cold_guard_segments·S` で決まり（`src/reader.rs` の `guard_end` と `lag_target`）、一周するまでは tail が動かないことを考慮していない。`design.md` §9.4 の式どおりの挙動ではある。
- **対応（T0d）**: guard の目的は、もうすぐ tail に追い越されるセグメントを cold read しないこと（`design.md` §9.4、§9.9）。そこで、guard の終端を「**writer があと `cold_guard_segments` セグメント進んだときの tail**」に変える。

  ```text
  tail_after(k) = max(tail, cur + k·S − H·S)    // saturating。cur は writer がいるセグメントの先頭
  guard の終端: tail + guard·S → tail_after(guard)
  ```

  一周した後は `tail = cur − H·S` なので、今の式と同じ値になる。一周する前は、残りが guard 分になるまで 0 のままで、そこから writer が 1 セグメント進むたびに 1 セグメントずつ広がる。
- **「tail が動き始めるまで guard を適用しない」ではだめな理由**（以前の案）: コピーで両方の案を試すと、上の規則は次の 2 つのケースを通り、tail = 0 の間だけ guard を外す案はどちらも失敗した。
  - **一周する直前**: tail = 0 でも、writer が次のセグメントに入ると先頭のセグメントは履歴から外れる。guard が最も必要なときに効かない。
  - **R を減らして開き直した後**: H が増えるので、writer が追いつくまで tail は復旧時の位置（`tail_floor`）で止まる。0 より大きいので guard が効き、課題 4 と同じように余分に捨てる。

#### 補足: remote の consumer からは、`Lagged` の範囲が正確には分からない

`skipped_bytes` は reader の `pos` から数える。reader はセグメント終端の padding を読み飛ばしていることがあるので、remote の consumer が持つ `batch.end_pos()` から数えると、再開位置とずれることがある（実測で最大 936 B。必ず 0 以上 S 未満）。`design.md` §9.9 の「下流は捨てられた範囲を正確に知ることができる」が正確に成り立つのは、`reader.position()` を見られる local reader だけ。e2e の判定ではこのずれを許す（§2.3）。

---

## 2. 検証の方針

### 2.1 経路ごとの判定基準

「受信データが入力に含まれ、欠損がない」だけでは、Blocking での重複や順序の入れ替わりを見逃す。逆に、仕様どおりに欠損する Lossy では失敗してしまう。そのため、基準を経路ごとに分ける。

| 経路 | 満たすべきこと |
|---|---|
| reader なし | 各世代で append した全件が、開き直したファイルから順番どおりに読める |
| Blocking（1 回の起動の中） | 受信した列が入力の列と**完全に一致**する（欠損、重複、順序の入れ替わりがない） |
| Lossy | 受信した列は入力の部分列で、重複や逆行がない。id が飛ぶのは **`Lagged` を受け取った直後だけ**で、**受信した件数 + 飛んだ件数 = 入力の件数** |
| 再起動あり（名前付き reader） | 全起動の受信を合わせると入力と一致する。再開した最初のレコードは、永続化された commit の位置から始まり、それまでに受け取った範囲との間に**隙間がない**。重複してよいのは、その commit より後だけ |
| 異常終了 | 残ったレコードは、その時点で読める範囲の先頭から途切れない。`flush()` が成功したレコードと `Durable` で受け取ったレコードは、その後の上書きで失われたものを除いて、すべて残る |

どの経路でも、受信した payload は、その id から生成し直した内容とバイト単位で一致しなければならない。

### 2.2 自己検証できるレコード

```text
[ id: u64 ][ len: u64 ][ body: (seed, id) から決まる乱数列 ]   最小 16 B
```

- 長さも中身も `(seed, id)` から決まる。受信側で同じものを作って比べられるので、**送信データを保存する必要がない**。大量に流しても、メモリの使用量はほとんど増えない。
- 全バイトを比べるので、前の周回の残り、torn read、隣のレコードの混入を検出できる。seed は実行ごとに変える。
- セグメントの残りをちょうど使い切る長さも、位置を使わずに `(seed, id)` だけで決める。`max_payload` のレコードは必ずセグメントの末尾で終わるので、その直後に、合わせてちょうど 1 セグメントになる 2 件を置く。
- 16 B 未満（長さ 0 を含む）は id を入れられないので扱わない。`crash_sim` がカバーしている。

### 2.3 Checker

受信しながら 1 件ずつ検査する。受信データは溜めない。

1. **中身**: payload が `(seed, id)` から生成したものと一致する。
2. **順序**: id が直前の id + 1 である。`Lagged` の直後だけは、飛んでもよい。
3. **位置**: `pos` が直前のレコードの `next_pos` と一致するか、その次のセグメントの先頭である（どのセグメントの先頭でもよいとすると、セグメントを丸ごと飛ばしても位置では気づけない）。
4. **`Lagged`**: 続けて届いた `skipped_bytes` を合計し、次のレコードで次の条件を確かめる。`end` は直前に受け取ったレコードの `next_pos`。
   - `Oldest` / `Hot`: `pos` がセグメントの先頭で、`0 ≤ pos − (end + skipped) < S`（再開位置はセグメント境界なので、差は飛ぶ前の padding だけ）
   - `Latest`: `0 ≤ pos − (end + skipped) < 2·S`（再開位置の後ろにも padding がありうる）
   - 最初のレコードより前に `Lagged` が来ると `end` がない。そのため、開始位置が分かる状態で購読する（空の ring に購読するなど）。
5. **終了時**: 最後の id まで届いている。**`Lagged` の後に 1 件も届かずに終わった場合は、残りを末尾の欠損として数える**（`Latest` で実際に起きた。これを忘れると正しい動作でも失敗する）。最後に、受信した件数 + 欠損した件数が入力の件数と一致することを確かめる。

**再起動**: upload が終わるたびに、commit する位置と次の id を記録する。次の起動では、購読する前に `monitor().readers()` で復元された commit を調べ、そこまで戻す。記録にない位置ならエラーにする。戻した後は、その位置のレコードから順番どおりに届かなければならない。再受信した件数も数える。

**SegmentIndex**: ingest 側では、`append` が返した位置から「セグメントの先頭にあるレコードの `(pos, id)`」だけを記録する（1 セグメントあたり 16 B。12 GiB を S = 64 KiB で書いても約 3 MiB）。受信側も同じ形で記録し、終了後に突き合わせる。これで、セグメントを先頭から受信した箇所（`Oldest` / `Hot` の再開直後も含む）の位置と id の対応、つまり**飛んだ範囲が正しいか**を、全件の位置を保存せずに確かめられる。crate 内部の配置の計算をテストに写す必要もない。

**Checker 自体のテスト**も T1 で書く。1 件抜く、重複させる、入れ替える、1 バイト壊す、`Lagged` なしで飛ばす、`skipped_bytes` を変える、末尾を欠けさせる、のそれぞれで必ず失敗することを確かめる。これがないと、何も検出できない Checker でもテストが通る。

### 2.4 disk の検証と世代方式

**`verify_disk`**: 正常に shutdown したファイルを開き直し、tail から `write_pos` までを読む。新しい `RingMemory` を使うので、前回のメモリの中身には頼らない。

- `warm_segments = 0` で開く。head のあるセグメント（T0c の後は、head がセグメント境界なら直前のセグメント）は open 時に disk からメモリへ読み込まれ、それより前は cold read で読まれる。
- **`ReaderKind::Blocking` + `StartAt::Oldest` で読む**。Lossy の `Oldest` は guard の終端から始まることがあり、その場合は先頭を読み落とす。
- **読み終わるまで driver を動かしておく**。driver を drop すると ring が `Failed` になり、cold read が止まる。
- 次のことを確かめる: `clean_shutdown` が true で `lost_bytes` が 0。`durable_pos` が前回の `write_pos` と一致する。最初のレコードが SegmentIndex の tail の項目と一致し、そこから最後の id まで途切れない。

プロトタイプでは、正常な shutdown の後にこの方法で tail から最後まで読み切れた。実ファイルのテストで確かめられるのは「OS から読める」ことまでで、電源断の後に残るかどうかは分からない。それは `crash_sim` で確かめる。

**世代方式**: 一周分以上を書くと古いレコードは必ず上書きされるので、最後に一度だけ検査する方法では、途中のレコードが disk に書かれたかどうか分からない。そこで、次の手順を同じファイルで繰り返す。

```text
世代 1: open → 一周分より少なく append → shutdown → verify_disk
世代 2: 同じファイルを open → 続きから append → shutdown → verify_disk
  ...（何周もする）
```

- 1 世代の append は、`write_pos − 世代の開始位置 ≥ (H − 2)·S` になったら止める。最後の 1 件で進むのは最大 2 セグメント未満（padding + レコード）なので、1 世代で進む量は H·S 未満になる。検査時に `tail ≤ 世代の開始位置` であることも確かめるので、**その世代の全件が検査対象になる**。H ≥ 3 の構成で使う。
- channel の容量は件数ではなく合計バイト数（約 8 MiB）から決める。件数だけで決めると、1 MiB のレコードで約 1 GiB のメモリを使う。
- 上限に達したら ring thread が channel の受信側を閉じ、producer は送信エラーで止まる。channel に残ったレコードは append されていないので、次の世代の producer が `最後に append した id + 1` から送り直す。

### 2.5 空振りを防ぐ

タイミングが変わると、狙った状況が一度も起きないままテストが通ることがある。シナリオごとに、**狙った状況が起きた回数を数え、0 なら失敗にする**。

| 確かめる状況 | 公開 API での観測方法 |
|---|---|
| disk を N 周した | `write_pos / (D·S)` |
| cold read が起きた | Lossy の gate: 受信したレコードの `pos` が、再開時の `mem_low` より前にある。Blocking の購読: 名前付き reader の `monitor().readers()[i].pos` が `mem_low` より前にある（受信のたびに調べる） |
| append が待たされた | 先に `try_append` を呼び、`Full` を数えてから `append().await` する。理由（flush / reader / lease）までは区別できない |
| writer が Blocking reader を待った | `flush().await` の後も `try_append` が `Full` を返し、次のセグメントに入ったときの tail（その先頭 − H·S）が reader の `pos` を越える。lease を使わないシナリオで調べる |
| `Lagged` が起きた / 起きなかった | 受け取った `Lagged` の数 |
| I6 で chunk を捨てた | **公開 API では観測できない**（下記） |

I6 による破棄は、公開 API では `tail` を越えられたときの `Lagged` と区別できない。そこで `metrics` feature の `RingStats` に `cold_reads`（発行した数）と `cold_discarded`（I6 で捨てた数）を追加する（T4c）。cold read の帯域が足りているかを見る運用の指標にもなる。増やすのは chunk ごとなので、レコードごとのコストはない。

### 2.6 タイミングに頼らない

- **sleep で待ち合わせない**。待ち合わせには channel の gate を使うか、`RingMonitor` の値が目的の条件を満たすのを待つ。sleep を使うのは、upload の所要時間など「遅さ」を作るときだけにする。
- **購読が登録されてから ingest を始める**。Blocking reader が writer を止めるのは登録された後なので、順序が逆だと、小さい ring では購読前に一周してしまう。
- **ハングを失敗にする**: 本体を別 thread で動かし、`append` / `durable` / 受信 / commit のどれも 30 秒間進まなければ、`RingMonitor` の値とシナリオの状態を表示して失敗させる。全体の制限時間ではなく進捗で判定するので、遅い CI でも長い soak でも同じ基準を使える。意図的に止める区間（idle など）では判定を止める。
- **失敗を調べられるようにする**: seed と config を常に表示し、失敗したら ring ファイルを残して path を表示する。同じ seed で入力と config は再現するが、**スレッドの実行順は再現しない**。shrink も当てにできないので、e2e では proptest を使わず、簡単な乱数生成器（SplitMix64）で条件を選ぶ。

---

## 3. シナリオ

| ID | 経路 | 優先度 |
|---|---|---|
| A | 外部 thread → ring → disk（reader なし） | P0 |
| B | 外部 thread → ring → disk → reader → 別 thread で upload と commit | P0 |
| D | 再起動と再接続（提案） | P0。process kill、設定変更、再接続は P2 |
| C | overwrite（Lossy reader の遅れ） | P1 |
| S | soak（3〜4 分） | P1 |
| E | 複数の reader、途中からの購読（提案） | P2 |
| F | `SharedSlice` での zero-copy の受け渡し（提案） | P2 |

### A. reader なし

```text
producer thread ──bounded mpsc──▶ ring thread（append、driver）──▶ ring-flush ──▶ file
                                                             閉じてから verify_disk で全件検査
```

| ケース | 内容 | 判定と空振り防止 |
|---|---|---|
| A1 一度だけ書く | 周回しない量と、何周もする量を流す。後者の検査対象は、終了時に読める `[tail, head)` だけ | `verify_disk`。周回するケースでは指定した回数以上の周回 |
| A2 世代方式 | §2.4 の手順を、合計で 10 周以上するまで繰り返す | 全世代で全件が検査対象になったこと、10 周以上したこと |

producer は 1 本を基本にする。**ring から見た ingest は常に 1 本なので、producer を増やしても crate の中で通る処理は変わらない**（主に tokio の channel のテストになる）。複数 producer は、user の使い方の確認として 1 ケースだけ入れ、producer ごとの順序と全件到達を調べる（P2）。

### B. reader + 別 thread での batch upload

```text
producer ──▶ ring thread ──▶ ring-flush ──▶ file
                  │                           │（遅れたら cold read: ring-read-N）
                  └── pump（Reader）◀──────────┘
                        │ Subscription（bounded）
                        ▼
              upload thread（別の runtime）: batch を溜める → 擬似 upload → commit
```

基本は `examples/reader.rs` の uploader と同じ `Blocking` + `Durable` + `StartAt::Committed` + 名前付き。購読には `RingHandle::subscribe` を使う。

**擬似 uploader**:

- payload の合計が `max_bytes` に達するか、最初の未 upload のレコードを受け取ってから `linger` が過ぎたら、溜めた分を 1 回で upload する（sleep で代用し、通信はしない）。commit するのは**upload が終わった後**で、その batch の最後の `end_pos` を使う。
- `linger` の期限は、受信する前にも確認する。`timeout_at` は先に `recv()` を調べるので、受信が途切れないと期限が過ぎても気づかない（実際に起きた）。
- upload 時間は、固定、ばらつきあり、ときどき長く止まる、の 3 種類。ばらつきは seed から決める。
- upload は 1 本ずつ行う。並列にする場合は、**連続して完了したところまで**しか commit してはいけない。`commit` は最大値を記録するので、後の batch を先に commit すると、前の batch が失敗したときに再送されなくなる。
- `linger` なしのケースも 1 つ用意する（課題 2 の再発防止）。shutdown が timeout を待たずに終わり、全件の commit が永続化されることを確かめる。必ず端数が残るように `max_bytes` を全体の 2/7 にし、最後の upload が `None` の後だったことも調べる。

| ケース | 内容 | 空振り防止 |
|---|---|---|
| B1 速い uploader | writer は reader との差が `(M − 3)·S` を超えたら待つ（時間ではなく位置で調整する）。uploader は `linger` だけで区切る | writer が reader を待った回数と、cold read の回数が 0。`linger` による upload が起きた |
| B2 遅い uploader | writer は速度を制限せず、uploader を遅くする | 10 周以上、cold read が起きた、writer が reader を待った |
| B3 止まっては追いつく uploader | uploader はときどき長く止まる。writer は reader を待つまで全速で書き、reader が追いつくまで止まることを繰り返す | 2 回以上追いついた。受信のたびに調べた `pos` が `mem_low` より前だったことも、以後だったこともある（hot と cold を行き来した） |
| B4 `Written` | B2 と B1 を `Written` で行う | それぞれ B2、B1 と同じ。B1 では、まだ durable でない batch が届いたことも（大きいレコードだけでは少ないので、レコード長を通した合計で調べる） |
| B5 local reader + 自前の channel（P2） | `ready()` と `read_batch_with` で読み、コピーを自前の bounded channel で upload thread に送る。channel の空き待ちで reader が遅れる。commit には `CommitHandle` を使う | B2 と同じ。`subscribe` も内部で同じ `Reader` を使うので、優先度は低い |

共通の判定:

- 受信した列が入力と完全に一致する（§2.1）。
- `Durable` では、受信するたびに `batch.end_pos() ≤ monitor.durable_pos()` を確かめる。`durable` の更新は batch の送信より前なので、正しい実装なら必ず成り立つ。`Written` の実測では、まだ durable でない batch が届いた回もあった。
- 正常な shutdown の後に開き直し、**永続化された commit が最後のレコードの終端と一致する**ことを確かめる。終了直前の `CommitHandle` の値ではなく、開き直した後の `monitor().readers()` を見る。前者は永続化されていなくても進むため。
- 最後に `verify_disk` も行う。

**実測**: 遅い uploader + `Blocking` + `Durable`（D = 64）で、S = 4 KiB は 5 万件（108 周）、S = 64 KiB は 10 万件（50 周）をすべて順番どおりに受信できた。受信のたびに調べた `pos` は、それぞれ 88% と 99% が `mem_low` より前で、この構成なら cold read の経路を十分に通せる。

### C. overwrite（Lossy reader の遅れ）

#### C1: 決定的なテスト（gate）

全員が止まった状態を作ってから再開させるので、**`Lagged` が起きるか、どこから再開するかを正確に計算できる**。

1. `before` セグメント分を書き、名前付きの Lossy reader を `StartAt::Latest`、`capacity = 1`、`max_batch_bytes = 1` で購読する。
2. 数件書き、consumer は 1 件だけ受け取って止まる。pump はもう 1 件を channel に入れて止まる。`monitor().readers()` の `pos` が最初の batch の `end_pos` を超えたら、この状態になっている。この時点で reader がまだ hot read の範囲にいるように、書く量を小さくする（cold の chunk を持っていると、その chunk は最後まで読めるので計算が変わる）。
3. writer を `ahead` セグメント進めて `flush().await` する。`pos` が動いていないことを確かめ、`tail` / `mem_low` / `write` を記録する。
4. consumer を再開する。**`Latest` では、`Lagged` を受け取ってから次のレコードを書く**。再開位置は reader が遅れを検出したときの `write` なので、先に書くと後ろへずれ、続きが届かずにハングする（プロトタイプで実際に起きた）。

期待値（T0d の後。reader が hot の位置で止まっている場合）:

```text
cur = seg_start(write − 1)                    // 最後の append が成功した直後なので、writer がいるセグメントになる
tail_after(k) = max(tail, cur + k·S − H·S)    // saturating
lag が起きる条件 = pos < tail || (pos < mem_low && pos < tail_after(guard))
再開位置 = Oldest: min(tail_after(max(slack, guard)), mem_low) / Hot: mem_low / Latest: write
skipped_bytes = 再開位置 − pos
```

| 停止中の遅れ | 期待すること |
|---|---|
| メモリ window の中 | `Lagged` なし。hot read だけで全件届く |
| window より遅れているが、guard より後ろ | **Lossy でも `Lagged` なし**。cold read で全件届く |
| guard の範囲内、または一周分以上の遅れ | `LagPolicy` ごとに計算した位置から再開し、その後は途切れない。`Oldest` では cold read も起きる |

それぞれを、新しい ring、周回前、何周もした後から始める。`Oldest` は slack が guard より小さい場合と大きい場合を試す。新しい ring では、**一周するかなり前なら先頭から全件届き、一周が近づくと guard が少しずつ広がる**ことも確かめる（課題 4 の再発防止）。

T0d の修正を入れたコピーでは、13 通りの遅れと 4 通りの policy の計 52 通りすべてで、`Lagged` の有無、`skipped_bytes`、再開位置が計算と一致した。H = 29、guard = 5 の新しい ring で、セグメント 0 で止まった reader を残すと、writer が 24 セグメント進むまでは `Lagged` にならない。26、28、29 セグメント進むと、`Oldest { slack_segments: 0 }` はそれぞれセグメント 2、4、5 から再開した（tail はどれも 0）。一周した後の結果は、修正前の式と同じになる。たとえば H = 29、M = 4、guard = 5 で、セグメント 8 で止まった reader を残して writer を 45 セグメント進めると、未読 326 件は次のようになった。

| policy | 失った件数 | 残った件数 | 意味 |
|---|---|---|---|
| `Oldest { slack_segments: 0 }` | 146 | 180 | **少しだけ捨てる**。上書きされた分と guard の 5 セグメント |
| `Oldest { slack_segments: 10 }` | 183 | 143 | slack の分だけ多く捨てる |
| `Hot` | 300 | 26 | disk の分はすべて捨て、メモリ window だけ残す |
| `Latest` | 326 | 0 | **未読をすべて捨てる** |

再開位置の計算は `lag_policy` の unit test で確認済みなので、C1 では組み合わせを増やさない。実ファイル、remote の購読、再開後のデータまでを通しで確かめるのが目的。

#### C2: 競合テスト

writer を動かし続けたまま、consumer が遅れては追いつく状態を繰り返す。`pread` と `pwrite` が本当に競合するので、**`SimDisk` では起きない torn read を I6 が防げているか**を確かめられる。

| ケース | 設定 | 判定と空振り防止 |
|---|---|---|
| C2a 競合を増やす | `cold_guard_segments = 0`、`Oldest { slack_segments: 0 }`、`cold_readahead = 8`、`cold_read_threads = 1`、S = 64 KiB 以上（1 回の読み書きが長いほど重なりやすい） | Lossy の判定基準（§2.1）。`Lagged` と cold read が起きた。`metrics` を有効にした実行では `cold_discarded > 0`。tail のすぐ後ろから読み直すので、**進まないこともありうる**（`design.md` §9.9）。受信の割合は問わない |
| C2b 通常に近い設定 | `cold_guard_segments` は `cold_readahead + 1` 以上。4 つの policy をそれぞれ試す | Lossy の判定基準。`Lagged` が起きた。writer が動いている間も受信が続いた |

**速度の調整が必要**: writer を全速にすると、100,000 件のうち 0.6〜2.4% しか受信できず、検査がほとんど `Lagged` だけになった（4 policy × guard 0 / 5 の計 8 回。報告されない欠損は 0 件）。writer の速度を consumer の 1.2〜2 倍に制限し、`Lagged` と受信の両方が十分に起きるようにする。最後は writer を止め、consumer が末尾まで読むのを待つ。

`cold_discarded > 0` は毎回起きるとは限らない。C2a は起きるまで繰り返し、時間の上限に達したら失敗にする。PR で安定して起きなければ、この条件は nightly だけで確かめる。

### D. 再起動と再接続（提案）

disk に書き出す目的は再起動しても続きから処理できることなので、user にとって重要な経路と考えて追加した。**課題 1 もこの経路で見つかった**。

| ケース | 内容 | 判定 | 優先度 |
|---|---|---|---|
| D1 正常な再起動 | B を 5 世代以上繰り返す。世代ごとに同じ名前の `StartAt::Committed` で再開する。`linger` と十分な `shutdown_timeout` を設定する | 全世代を合わせた受信が入力と一致し、**重複もない**（どの世代でも、shutdown までに全件 commit されるため） | P0 |
| D2 未 commit のまま再起動 | 受信済み、未 commit の batch がある状態で止める。止め方は、`shutdown_timeout` が切れる正常な shutdown と、runtime の drop（crash 相当）の 2 通り。writer が一周分先で止まっている場合と、そうでない場合を試す | 隙間がなく、重複は永続化された commit より後だけ。**一周分先で止まっている場合は `NotFound` になる。`retain_uncommitted` を使えば欠損しない**（どちらも確かめる） | P0 |
| D3 同じ process での再接続 | 未 commit の batch を持ったまま `Subscription` を drop し、同じ名前で購読し直す | 永続化の有無に関係なく、最新の commit から再開する。tail が commit を越えていれば `NotFound` | P2 |
| D4 process kill | 下記 | 異常終了の判定基準（§2.1） | P2 |
| D5 設定を変えて再起動 | M、R、`warm_segments` を世代ごとに変える（S と D は変えられない） | D1 と同じ | P2 |

- D2 では、停止前に永続化されていた commit を、購読し直す前に `monitor().readers()` で確認する。停止前に `CommitHandle` で commit した位置も記録し、復元された値と一致することを確かめる（課題 1 の再発防止）。その commit をヘッダに確実に載せるには、commit の後に 1 件 append してから `flush().await` する（`flush()` は未 flush のデータがないとすぐに返るため）。writer が止まっていて append できない場合は、止まる前に行う。一周分先で止まっていない場合は、こうして保存した commit の後に、flush せずにもう 1 回 commit してから止める。正常な shutdown なら後の commit、drop なら前の commit が復元される。一周した後からも試す。
- 一周分先で止まっている場合に失われるのは、consumer が受け取ったレコードだけではない。tail を止めるのは reader の読み取り位置なので、channel に入っていて、まだ受け取っていないレコードも失われることがある。止める前に `commit < tail ≤ reader の pos` を確かめる。
- D3 で購読が切れている間は、writer を止めるものがない。tail が commit を越えるかどうかは、その間に書く量で決める。
- runtime の drop では、flush thread に渡し済みの処理は最後まで行われるので、process kill と同じではない。D4 では**テストの実行ファイルを子 process としてもう一度起動**する（`std::env::current_exe()` に子 process 用の `#[ignore]` テスト名を渡す。専用の実行ファイルは不要）。子 process は、`flush().await` が成功した id と `Durable` で受信した id を標準出力で伝える。親は不規則なタイミングで SIGKILL し、開き直して、伝えられた id がすべて残っているかを確かめる。process kill では page cache が残るので、電源断のテストにはならない。復旧のロジックは `crash_sim` で確認済みなので、優先度は低い。
- D4 で producer を再開するときは、開き直して最後に残っている id を調べ、その次から送る。

### E. 複数の reader、途中からの購読（P2、提案）

- **役割の違う 3 つの reader を同時に動かす**: Blocking の uploader（`Durable`）、Lossy の viewer（`Latest`）、Lossy の archiver（`Oldest`）。それぞれの判定基準を満たすことに加え、Lossy が遅れても uploader の受信が欠けないこと、`cold_max_inflight = 1` でも遅れた reader がすべて進むことを確かめる。
- **途中から購読する**: 何周かした後に `Oldest` または `Latest` で購読し、開始位置と、その後に途切れがないことを確かめる。`Oldest` の開始位置は kind によって違う（Blocking は tail、Lossy は `min(tail_after(guard), mem_low)`。§3 C1）。正確に確かめるため、writer を止めて購読する。

### F. `SharedSlice`（P2、提案）

```text
local reader の next_shared ──SharedSlice（コピーなし）──▶ 複数の worker thread で処理 ──▶ drop
```

- slice の中身を、受け取った直後と drop の直前の 2 回検査する。その間に writer がメモリを上書きしていれば検出できる。空振り防止として、slice を持っている間に `Full` が返り、slice を返すと writer が再び進むことを確かめる。
- hot と cold の両方の slice を確かめる（6c で対応済み）。B を `Delivery::Shared` でも実行する（6d で対応済み）。
- **uploader の作り方によっては deadlock する**。slice を溜めすぎると writer が lease を待って止まり、次のデータが来ないので batch も埋まらない。溜める量をメモリ window より十分小さくし、`linger` も入れる。

### S. soak（3〜4 分、`#[ignore]`）

2 つのテストに分け、それぞれ既定で 240 秒動かす。

- **S1**: A2 の世代方式を繰り返す。
- **S2**: B の uploader に Lossy の viewer を加え、次の phase を seed で決めた順に繰り返す。同じ負荷を続けるより、状態の切り替わりで起きるバグを見つけやすい。

| phase | 内容 | 狙い |
|---|---|---|
| 定常 | uploader が追いつける速度 | hot read、一定周期の flush |
| burst | 全速で、最大 256 MiB | runway の stall、group commit |
| idle | 入力を止め、uploader は残りを upload して commit する | commit だけの flush、wake の取りこぼし |
| 停滞 | uploader を止め、writer が reader を待つまで続ける | cold read、reader 待ちの stall |
| 回復 | uploader を速くし、追いつくまで続ける | cold から hot への復帰 |

- どの phase も最低 1 回は通し、通らなければ失敗にする。
- **書き込みは平均 50 MiB/s に抑え、1 テストの合計は最大 16 GiB にする**。240 秒で約 12 GiB になり、`write_pos` が 4 GiB を超えたことも確かめる。位置を誤って 32 bit で扱うバグは、これより短いテストでは見つからない。
- **release build で debug assertion と overflow check を有効にする**（§5.2 のコマンド）。`Blocking` reader が tail に追い越されていないかの `debug_assert!` なども検査される。
- RSS やスループットの変化は、ベンチの S シナリオ（`benchmark.md` §2）で見る。e2e で調べるのは正しさとハングだけ。

---

## 4. 条件

### 4.1 ring の構成

全部の組み合わせは試さず、目的の違う 5 つを使う。

| 名前 | S | M | D | R | H | 目的 |
|---|---|---|---|---|---|---|
| `tiny` | 4 KiB | 2 | 3 | 1 | 1 | 許される最小の構成（D = M + R）。セグメントを移るたびに flush を待つ。H < 3 なので A1 だけで使う |
| `small` | 4 KiB | 4 | 16 | 2 | 13 | 短時間で何百周もする。周回のテストの基本 |
| `odd` | 4 KiB | 8 | 21 | 7 | 13 | R = M − 1（runway の最大値）。D が M の倍数でないので、1 回の flush が 3 区間に分かれることがある |
| `medium` | 64 KiB | 16 | 64 | 4 | 59 | 既存の `tests/local_runtime.rs` と同じ大きさ |
| `large` | 1 MiB | 16 | 64 | 8 | 55 | 既定の segment size。ファイルは 64 MiB |

要望にあった 2 つの軸は、次のように試す。

- **segment size**: 4 KiB、64 KiB、1 MiB を上の構成で試す。小さいとセグメントの移動が増え、大きいと cold read 1 回の時間が長くなって、上書きと競合しやすくなる。
- **runway**: 1、中間、M − 1 を試す。1 では頻繁に flush を待ち、M − 1 では flush 中の領域とメモリの再利用が最も近くなる。`max_flush_bytes` も S と R·S の両方を試す。R = 1 では両者は同じ値になる。

### 4.2 その他の設定

| 設定 | 値 | 主に使うシナリオ |
|---|---|---|
| `flush_threshold` | 0（すぐに flush）/ `max_flush_bytes` / `u64::MAX`（時間と runway の不足だけで flush） | A、B |
| `flush_interval` | 1 ms / 50 ms | A、B |
| `sync` | 基本は `None`。`Data` は `medium` と `large` で少量だけ | A、B |
| `checksum` | `None` / `PerRecord` | A、B、C2 |
| `warm_segments` | 0 / M − 1 | D |
| `cold_readahead`、`cold_max_inflight`、`cold_read_threads` | それぞれ 1 と既定値 | B、C2、E |
| `cold_guard_segments` | 0 / 既定値に近い値。H に対して大きすぎる値は避ける | C |
| 購読の `max_batch_bytes`、`capacity` | 1 件ずつ・1 / 64 KiB・4 | B、C |

PR では代表的な組み合わせを固定し、nightly では seed から選んだ有効な組み合わせを試す（T6）。組み合わせが不正なら、黙って飛ばさずに選び直す。

- `SyncMode::None` を基本にする理由: 実ファイルのテストでは電源断を確かめられず、macOS の `Data` は `F_FULLFSYNC` を使うので遅い（`small` は 3 MiB に 3.4 秒。`medium` は 25 MiB に 0.8 秒、`large` は 62 MiB に 0.4 秒）。一方、sync が遅いと flush の重なり方が変わるので、`Data` も少量だけ試す。
- **レコード長**は 3 種類: 小さい固定長（21 B、CAN のフレームを想定）、16〜1000 B の一様分布、境界値（`max_payload` とその前後、セグメントの残りをちょうど使い切る長さ）を混ぜた分布。`max_payload` を超える長さは append できないので含めない。

### 4.3 データ量と実行時間

A1 の時間（write と shutdown。open と検査は含まない）:

| 構成 | 書いた量 | 周回数 | debug | release |
|---|---|---|---|---|
| `tiny` | 56 MiB | 4,771 | 0.39 秒 | 0.19 秒 |
| `small` | 54 MiB | 863 | 0.40 秒 | 0.20 秒 |
| `medium` | 403 MiB | 101 | 2.48 秒 | 0.15 秒 |
| `large` | 987 MiB | 15 | 6.20 秒 | 0.37 秒 |

debug でも、検査（`[tail, head)` だけ）は 0.3 秒以内に終わった。

CI（GitHub-hosted runner、debug）では、最初は `cargo test --test e2e` に Linux で 20 秒、macOS で 21 秒かかった（ビルドを含む）。手元では、その多くが `large` に 21 B のレコードを 655 万件流すケースだった。このケースをやめると、それぞれ 8 秒と 7 秒になった。`large` の 21 B は一周しない場合だけにする（21 B での周回は、`medium` 以下の構成で確かめる）。

| 層 | 実行する場面 | 時間の目安 | 内容 |
|---|---|---|---|
| quick | 手元の `cargo test`、PR（Linux / macOS） | debug で合計 60 秒以内 | 各シナリオの代表的な条件。1 テスト数秒、`SyncMode::None` で最大 400 MiB 程度 |
| matrix | nightly、手動 | 10 分以内 | seed から選んだ条件（T6）、起きるまで繰り返す C2a |
| soak | nightly、手動 | 4 分 × 2 | S1、S2 |

---

## 5. テストの構成と実行方法

### 5.1 ファイル構成

```text
tests/e2e/
  main.rs          先頭に #![cfg(not(miri))]。各 module を読み込む
  harness/
    mod.rs         構成（§4.1）と設定、乱数、シナリオの組み立て
    record.rs      レコードの生成と検査（§2.2）
    checker.rs     Checker、SegmentIndex、Checker 自体のテスト（§2.3）
    ring.rs        producer、ring thread、ingest、Full の計数
    uploader.rs    擬似 uploader
    disk.rs        verify_disk、世代方式（§2.4）
    watchdog.rs    シナリオの実行、進捗の監視、失敗時のファイルの保存（§2.6）
  persist.rs       A
  upload.rs        B
  restart.rs       D
  lag.rs           C
  soak.rs          S（#[ignore]）
  readers.rs       E
  shared.rs        F
```

- `tests/` に置くので、crate の非公開 API は使えない。user と同じ条件でテストできる。`SimDisk` などの内部が必要なテストは、これまでどおり `src/tests/` に置く。
- 1 つの integration test にまとめ、harness を共有しながら build 時間を抑える。`tests/e2e/main.rs` は Cargo が自動で見つけるので、`Cargo.toml` の変更は不要。新しい依存も要らない（tokio と tempfile は導入済み）。
- 既存の `tests/local_runtime.rs` は、runtime への組み込み方の小さなテストとして残す。Miri でも引き続き実行する。

### 5.2 実行方法

```sh
# quick
cargo test --test e2e
cargo test --test e2e --features metrics    # T4c の後は cold_discarded も検査する

# soak: release build に debug assertion と overflow check を加え、1 つずつ実行する
CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS=true \
  SPOOLITH_E2E_SECS=240 \
  cargo test --release --test e2e soak:: -- --ignored --nocapture --test-threads=1
```

| 環境変数 | 意味 | 既定値 |
|---|---|---|
| `SPOOLITH_E2E_SEED` | 入力と条件を決める seed | quick は固定値、それ以外は実行ごとに変える。どちらも表示する |
| `SPOOLITH_E2E_SECS` | soak 1 テストの時間（秒） | 240 |
| `SPOOLITH_E2E_DIR` | ring ファイルを置くディレクトリ | OS の一時ディレクトリ。tmpfs のことがあるので、実ディスクを使うときに指定する |

子 process 用のテスト（D4）は、専用の環境変数がなければ何もせずに終わるようにする。`--ignored` でまとめて実行されても影響しない。

---

## 6. CI

- **PR**: `integration-tests` は `cargo test --test local_runtime` とテスト名を指定しているので、**ファイルを追加しただけでは e2e は実行されない**。`cargo test --test e2e` を追加する（T1d）。T4c の後は `--features metrics` を付ける。
- **Miri**: `miri-integration-tests` は `--test '*'` なので、逆に **e2e も自動で対象になる**。量が多く Miri では終わらないため、`main.rs` の先頭に `#![cfg(not(miri))]` を付ける。
- **nightly**: `nightly.yml` はまだない（`ci.md` §3.3）。T5 で e2e の soak を最初の job として作り、T6 で matrix を加える。手動でも実行でき、seed を指定できるようにする。**失敗時は seed、config、ログ、ring ファイルを artifact に残す**。
- **ThreadSanitizer**（T9）: Miri より速いので、実スレッドを使う e2e のデータ競合の検査に向いている。`ci.md` の TSan の導入に合わせ、A、B、F の量を減らして対象に加える。
- CI を変更するときは、同じ PR で `ci.md` も更新する。

---

## 7. 実装計画と進捗

1 項目 = 1 commit（または 1 PR）を目安にする。状態は `未着手` / `進行中` / `完了`。

| 優先度 | Step | 内容 | 依存 | 状態 |
|---|---|---|---|---|
| P0 | T0 | crate の修正（課題 1〜4）。e2e テストではないが、最初に直す | なし | 完了 |
| P0 | T1 | テストの土台、Checker、A（reader なし）、PR の CI | T0 | 完了 |
| P0 | T2 | B（Blocking の uploader） | T1 | 完了 |
| P0 | T3 | D1 / D2（再起動）、`retain_uncommitted` | T2 | 完了 |
| P1 | T4 | C（overwrite）、cold read の統計 | T2（consumer の thread を使う） | 未着手 |
| P1 | T5 | S（soak）、`nightly.yml` | T2、T4（S2 の viewer で Lossy の判定を使う） | 未着手 |
| P2 | T6 | 条件の matrix、E、複数 producer、B5 | T2、T4、T5（nightly） | 未着手 |
| P2 | T7 | F（`SharedSlice`） | T1。T7b は T2 も | 未着手 |
| P2 | T8 | D3〜D5（再接続、process kill、設定変更） | T3 | 未着手 |
| P3 | T9 | crate に依存しない disk の検査、TSan | T1。TSan は T2 と T7 も | 未着手 |

#### T0 の内訳（P0）: crate の修正

e2e の harness は使わず、小さな再現テストを `src/tests/` に置く。**再現テストと修正は同じ PR に入れる**（テストだけ先に入れると CI が失敗し続けるため）。4 つは互いに依存しないので、別々の PR にできる。データ欠損である T0a から始める。

- [x] T0a. 課題 1 の (a): 再起動で失われたレコードを、`NotFound` / `Lagged` で通知する
  - 修正: `RingCore::from_recovered` の `clamp(tail, head)` を `min(head)` にする。上限は残す（復旧で `head` が `prev_head` まで戻ると、commit の方が先になりうるため）。
  - テスト: `src/tests/commit.rs`。既存の `commit_older_than_memory_window` は、tail が commit を越えたときの `NotFound` / `Lagged` を、同じ起動の中でしか確かめていない。その後で開き直しても同じ結果になることを加える。
  - `NotFound` は、対処しない限り再起動しても続く。続け方（欠損を記録し、**同じ名前のまま `StartAt::Oldest`** で作り直し、処理した位置を commit する）を `Ring::reader` と `StartAt::Committed` の doc に書き、実際に再開できて、次からは `Committed` で始められることもテストする。
  - **レコードが失われていなくても `NotFound` になることがある**。commit があるセグメントの残りが padding だけで、tail がその直後まで進んでいる場合（試したところ、同じ起動の中でも開き直した後でも `NotFound` になった）。上書きされたセグメントは読めないので、失われたかどうかは区別できない。`StartAt::Oldest` で再開すれば欠損しないが、doc には「失われた」ではなく「**失われた可能性がある**」と書く。
  - `design.md` の §8.3（手順 6）を更新する。§9.8 の `NotFound` / `Lagged` の説明は、この修正で実装と一致する。
  - **これだけでは欠損は防げない**。防ぐには `retain_uncommitted` を使う（T3d）。
- [x] T0b. 課題 2: `Durable` の reader が、shutdown 中でもすべて読み終えたら `Closed` を返すようにする
  - 修正: `Inner::may_flush`（使っているのは `Reader::ready` だけ）が、`Closing` 中は `durable < write` のときだけ true を返すようにする。
  - テスト: `src/tests/shutdown.rs`。`Durable` の名前付き購読で、最後の commit を `recv()` が `None` を返した後に行う。長い `shutdown_timeout` でも待たずに終わり、その commit が永続化されることを確かめる。shutdown の開始時に、未 flush のデータがある場合とない場合の両方を試し、ある場合は全件届くことも確かめる。
  - `design.md` の §13 に、`Durable` の reader がいつ `Closed` になるかを書く。
- [x] T0c. 課題 3: 最後のレコードの後に padding しかなければ、shutdown で待たないようにする
  - 修正（理由と比較した案は §1.2 の課題 3）:
    1. `RingCore` に、`pos` 以降にレコードがないかを返すメソッドを追加する。`pos ≥ write` なら true。そうでなければ、`pos ≥ mem_low`、8 B 境界、`seg_end(pos) == write` をすべて満たすときだけ `read_hot` で読み、`SegmentEnd` なら true を返す。`commit` には任意の値を渡せるので、**先に範囲を確かめて `read_hot` の assert に触れないようにする**。新しい `unsafe` は要らない。
    2. `Inner::commits_settled` を、`settled(write)` が false なら `committed()` を 1 のメソッドで調べるようにする。`CommitSlot::settled` は変えない。driver が `arm` した後に読むことも、その後で `refresh_commits` を呼ぶことも変わらず、commit は増える一方なので、§9.8 の 2 つの性質は保たれる。
    3. `src/recovery.rs` で、読み込みの起点を `seg_start(head)` から `last_seg_start(head)` に変える。`cur_seg` の決め方と揃い、`warm_segments = M − 1` でもメモリに収まる。
  - テスト: `src/tests/shutdown.rs`。stall した直後の shutdown と、開き直して何も append せずに行う shutdown の両方で、**handle を持ったままでも** timeout を待たずに終わることを確かめる。後者は `warm_segments` が 0 と M − 1 の場合を試す。
    - 最後のレコードが未 commit なら、これまでどおり待つことも確かめる（早く終わりすぎると、最後の commit が保存されず重複する）。
    - 8 B 境界でない位置、`mem_low` より前、`write` より後を commit しても panic しないことも確かめる。
  - `design.md` の §8.3（手順 4）と §13（手順 2 の待つ条件）を更新する。`loom_commit` は変えずに済む。

- [x] T0d. 課題 4: すぐに上書きされないデータを、Lossy reader が guard で捨てないようにする
  - 修正: `RingCore` に `tail_after(k)` を追加する。`Geometry::tail(tail_floor, cur + k·S)` で計算でき、`cur` は `seg_end − S`（saturating）。`Reader` の次の 2 か所を**同時に**変える。Blocking reader には影響しない。
    - `guard_end`（遅れの判定と、Lossy の `StartAt::Oldest` の開始位置で使う）: `tail_after(cold_guard_segments)`
    - `lag_target` の `Oldest` の再開位置: `min(tail_after(max(slack, guard)), mem_low)`。ここを変えないと、一周する前や、R を減らして開き直した後に `Lagged` になったとき、必要以上に捨てる。
  - テスト: `src/tests/lag_policy.rs`。次の 3 つを確かめる。一周した後の既存テストは、変えずに通るはず。
    - 一周するかなり前は、`StartAt::Oldest` が 0 から始まり、遅れた reader も先頭から全件読める。一周が近づくと、guard が 1 セグメントずつ広がる。
    - 一周する直前（tail = 0）は、guard の範囲に cold read を発行せずに `Lagged` になる。
    - R を減らして開き直した後は、`StartAt::Oldest` が tail から始まる。
  - `cold_sim` の `lag_target`（期待値の計算）も新しい式に変える。**変えないと `cold_sim` は失敗する**。期待値の計算に `tail_after` を使うと間違いに気づけないので、writer がいるセグメントを返すテスト専用のメソッドを追加し、そこから別に計算する。
  - `Config::cold_guard_segments`、`LagPolicy::Oldest`、`StartAt::Oldest`、`lag_target` の doc と、`design.md` の §9.4、§9.9（再開位置の表と `StartAt::Oldest`）、§14 のコメントを更新する。`examples/cold_read.rs` は、一周する前に guard で読み飛ばす説明になっているので、合わせて直す。

4 つとも修正済み（#29、#30、#31 と T0d の PR）。再現テストが修正前に失敗し、修正後に通ることを確かめた。T0c と T0d では、`crash_sim` と `cold_sim` を 5,000 ケースでも実行した。

#### T1 の内訳（P0）: 土台と A

- [x] T1a. レコードの生成と検査、Checker、SegmentIndex。Checker が壊れた入力を必ず検出するテストも書く（§2.2、§2.3）
- [x] T1b. producer、ring thread、`verify_disk`、進捗の監視、seed と config の表示、失敗時の ring ファイルの保存（§2.4、§2.6）
- [x] T1c. A1 と A2。A1 は 5 つの構成すべて、A2 は `small` / `odd` / `medium` で行う。周回数の検査も入れる（§3 A）
- [x] T1d. PR の CI に `cargo test --test e2e` を追加する（Miri からの除外は、ファイルを追加した時点で必要なので T1a で入れた）。A を入れた時点の実行時間を Linux / macOS で測り、1 回の量を決める（§6）
- [x] T1e. flush の設定（`small` と `odd` で 12 通り）、`SyncMode::Data`（`medium` と `large`）、`PerRecord`（`small` と `medium`）を変えた A2（§4.2）

#### T2 の内訳（P0）: B

- [x] T2a. 擬似 uploader（`linger` あり）と B2。全件の一致、durable の位置、開き直した後の commit、`verify_disk` を確かめる（§3 B）
- [x] T2b. B1、B3、B4 と、hot / cold / reader 待ちの空振り防止。segment size と runway の条件も変える（§2.5、§4）
- [x] T2c. `linger` なしの uploader。shutdown が timeout を待たずに終わり、全件の commit が永続化されることを確かめる（T0b の確認。課題 3 は T0c の小さなテストで足りるので、e2e には入れない）

#### T3 の内訳（P0）: D1 / D2

- [x] T3a. D1（正常な再起動）。世代をまたぐ Checker を作る
- [x] T3b. D2 のうち、writer が一周分先で止まっていない場合。commit を永続化する手順も確かめる
- [x] T3c. D2 のうち、writer が一周分先で止まっている場合。再購読が `NotFound` になり、エラーなしで欠損しないことを確かめる（T0a の確認）
- [x] T3d. 課題 1 の (b): commit 位置で tail を止める option `ReaderOptions::retain_uncommitted` を、`design.md` §9.10 で設計して実装した。reader がいない間も、再起動後も止める。e2e では、T3c と同じ状況でも option を使えば 1 件も失われないことを確かめる。option を使わない場合は今も `NotFound` になるので、T3c のテストも残す。unit test は `src/tests/retain.rs`（電源断と操作の順序を乱数で変えるテストを含む）

#### T4 の内訳（P1）: C

- [ ] T4a. C1。gate の仕組みと、policy ごとの期待値（§3 C1）。一周する前後の guard の広がり方も確かめる（T0d の確認）
- [ ] T4b. C2b。速度の調整と、`Lagged` の範囲の検査（§3 C2）
- [ ] T4c. `RingStats` に `cold_reads` と `cold_discarded` を追加し、unit test を書く（§2.5）
- [ ] T4d. C2a。`cold_discarded > 0` が安定して起きるかを調べ、PR と nightly のどちらで必須にするか決める

#### T5 の内訳（P1）: soak と nightly

- [ ] T5a. レート制限、合計量の上限、S1。`write_pos` が 4 GiB を超えたことも確かめる（§3 S）
- [ ] T5b. S2。phase の切り替えと、すべての phase を通ったことの検査
- [ ] T5c. `nightly.yml` を作り、soak の定期実行、手動実行（seed を指定できる）、失敗時の artifact を入れる（§6）

#### T6〜T9 の内訳（P2 / P3）

- [ ] T6a. 有効な設定を seed から選び、A、B、C2b を nightly で実行する（§4.2）
- [ ] T6b. E、複数 producer、B5
- [ ] T7a. F の hot と cold の slice
- [ ] T7b. `Delivery::Shared` での B
- [ ] T8a. D3（再接続）
- [ ] T8b. D4（process kill）
- [ ] T8c. D5（設定を変えて再起動）
- [ ] T9a. ファイルを直接読んで解釈する、crate に依存しない検査。`verify_disk` は書き込みと同じ crate の処理で読むので、読み書きが同じように間違っていて**結果だけは正しい**場合、ディスクフォーマットの食い違いに気づけない。ファイルの互換性が重要になったら入れる
- [ ] T9b. TSan で A、B、F を量を減らして実行する（§6）

#### この順序にした理由

- **crate の修正（T0）を最初にする**: 課題 1 は実際に起きるデータ欠損で、e2e を待たずに小さなテストで再現できる。課題 4 は C1 や E の期待値を変える。先に直せば、e2e は最初から正しい期待値で書ける。
- **A と B を最初にする**: §1.1 で最も弱く、以後のテストの土台にもなる。B ではコードを変えなくても、実スレッドでの cold read を大量に通せる。
- **再起動（D1 / D2）を overwrite（C）より先にする**: 再起動では、データ欠損が実際に見つかっている。T0a で通知されるようになっても、実ファイルと量を使った確認は必要。overwrite の再開位置と I6 は、unit test と `cold_sim` で比較的よく確認されている。C の主な目的は、実ファイルでの確認と torn read の検査。
- **soak を後にする**: 先に短いテストを安定させないと、4 分のテストが失敗したときに原因を調べにくい。周回のバグは、それより前の小さい ring のテストで探せる。
- **process kill、設定変更、複数 producer は後でよい**: 復旧や個々の設定変更は unit test で確認済みで、複数 producer は crate の中では 1 本の ingest になるため。

### 実装時の注意

- e2e でバグが見つかったら、できるだけ小さな再現テストを `src/tests/` にも追加する（`ci.md` §4 の運用と同じ）。
- テストが不安定になっても、安易に再試行したり条件を緩めたりしない。空振りなら負荷の作り方を、ハングや欠損なら crate を疑う。
- 未修正の課題の再現テストを残すなら、`#[ignore = "..."]` に理由を書く。コードのコメント、ignore の理由、commit message には、この文書の課題番号ではなく、単独で理解できる説明を書く。

---

## 8. 未確定事項

**課題 1〜4 は T1 より前に直す**（2026-11-29 に決定、T0）。課題 1 は、まず (a) で直し、(b) は T3d で option として入れた。課題 3 は、commit の位置の終端マーカーを調べる案にした。小さな修正で済むので、timeout まで待つ挙動は残さない（§1.2、T0c）。課題 4 は、以前の案ではなく `tail_after` を使う案にした（§1.2、T0d）。

残っているのは次の 3 つ。

1. **`RingStats` に `cold_reads` と `cold_discarded` を追加してよいか**（T4c）。提案: 追加する。ないと、C2a で I6 による破棄が起きたことを確かめられない。
2. **nightly をどこで動かすか**。候補は GitHub-hosted runner とベンチ用の固定マシン。soak は 2 テストで最大 32 GiB 書く。提案: 固定マシンではベンチの計測や SSD の寿命に影響するので、GitHub-hosted runner で始める。
3. **PR の時間の上限を 60 秒にしてよいか**。T1d で測ると、A と harness のテストはビルド込みで Linux 8 秒、macOS 7 秒だった（§4.3）。T2b までを入れると Linux 18 秒、macOS 20 秒で、60 秒に収まっている。C 以降を足すたびに測り直す。

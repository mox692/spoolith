# 固定マシンのセットアップ（L3）

毎晩 master を計測して gh-pages に記録する固定マシンを用意する手順。設計は `docs/benchmark.md` の §5〜§7。

前提: Linux（systemd）、ベンチ専用の ext4 / xfs パーティション（空き 20 GiB 以上）、bash 4.4 以上、git、Python 3.8 以上、util-linux（`flock` / `findmnt` / `taskset`）、C コンパイラ。

## 1. ユーザと checkout

```sh
sudo useradd --create-home --shell /bin/bash bench
sudo -iu bench
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
git clone https://github.com/mox692/spoolith.git ~/spoolith   # 読むだけなので公開 URL でよい
```

`nightly.sh` は計測する commit を毎回取り出すが、**スクリプト自体は更新しない**。スクリプトが変わったら `git -C ~/spoolith pull` する。

## 2. ベンチ用のディレクトリ

専用パーティションを `noatime` で `/mnt/bench` に mount し（`/etc/fstab`）、bench ユーザの所有にする。

```sh
sudo chown bench: /mnt/bench
```

## 3. deploy key

先に branch を保護しておく（`docs/benchmark.md` §8 の 12）。deploy key は repository 全体に書き込めるため。

```sh
# bench ユーザで。timer から使うので passphrase は付けない
ssh-keygen -t ed25519 -N '' -C spoolith-bench -f ~/.ssh/spoolith-bench
ssh-keyscan github.com >> ~/.ssh/known_hosts
ssh-keygen -lf ~/.ssh/known_hosts   # GitHub が公開している fingerprint と一致することを確認する
```

`~/.ssh/spoolith-bench.pub` を、repository の Settings → Deploy keys に「Allow write access」付きで登録する。

## 4. マシンの設定

`/etc/spoolith-bench/machine.env`（shell の文法。スクリプトが直接読む）:

```sh
# 公開される。hostname など、マシンや人を特定できるものは書かない
BENCH_MACHINE_ID=nvme-01                # ^[a-z0-9][a-z0-9-]{0,31}$
BENCH_MACHINE_LABEL="Ryzen 9 7950X / Samsung 990 PRO / ext4"

BENCH_PUSH_URL=git@github.com:mox692/spoolith.git
GIT_SSH_COMMAND="ssh -i /home/bench/.ssh/spoolith-bench -o IdentitiesOnly=yes"
BENCH_DIR=/mnt/bench

# 任意: toolchain の固定（rustup が読む）。更新は変化点として記録される
RUSTUP_TOOLCHAIN=1.97.1
# 任意: ベンチを動かす CPU（taskset -c の形式）
BENCH_CPUS=2-5
```

`BENCH_CPUS` には `isolcpus` で隔離した CPU を指定しない。隔離した CPU では kernel が負荷を分散しないので、全 thread が 1 つの CPU に載ってしまう。

## 5. CPU の設定

再起動すると戻るものは、起動時に root で設定する（BIOS で設定できるものは BIOS の方が確実）。

```sh
echo performance | sudo tee /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor
echo 1 | sudo tee /sys/devices/system/cpu/intel_pstate/no_turbo   # Intel (intel_pstate)
echo 0 | sudo tee /sys/devices/system/cpu/cpufreq/boost           # それ以外
echo off | sudo tee /sys/devices/system/cpu/smt/control
```

SMT の on / off はハードウェアの fingerprint に入る。**登録する前に決めておく**。

page cache を捨てられるように、このコマンドだけを許可する（`sudo visudo -f /etc/sudoers.d/spoolith-bench`）:

```
bench ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches
```

## 6. 動作確認と登録

bench ユーザで:

```sh
cd ~/spoolith
scripts/bench/l3.py machine /mnt/bench      # disk の model などが正しく取れているか（公開される内容）
scripts/bench/run.sh --out /tmp/try.json --bench throughput --filter '*/direct/16B/*'   # 警告を見る
scripts/bench/publish.sh --register         # ここで初めて gh-pages に書く
```

数分待って、https://mox692.github.io/spoolith/ のマシンの一覧に出ることを確認する。gh-pages には入っているのにサイトに出なければ、deploy key での push で Pages の build が起動していない。その場合、結果は次に master へ push されて build が走るまでサイトに出ない。

## 7. 定期実行

```sh
sudo cp /home/bench/spoolith/scripts/bench/systemd/spoolith-bench.* /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start spoolith-bench.service          # 1 回目を手で実行する（終わるまで待つ）
journalctl -u spoolith-bench.service
sudo systemctl enable --now spoolith-bench.timer     # 毎日 03:00（マシンの時刻）
```

## 運用

- **ログ**: `journalctl -u spoolith-bench.service`。失敗した段階（`fetch` / `run` / `publish`）は `status.json` にも載る。
- **状態**: `/var/lib/spoolith-bench`。
  - `outbox/`: publish 待ちの結果。次の実行で送り直す。
  - `rejected/`: publish できない結果（ハードウェアが変わった場合など）。理由はログにある。
  - `measured-<id>`: 最後に計測した commit。消すと同じ commit をもう一度計測するが、記録済みの commit は二重には記録されない。
- **ハードウェアを変えた**: `BENCH_MACHINE_ID` を新しい ID にして `publish.sh --register` する。古い系列はそのまま残る。
- **label を変えた**: もう一度 `publish.sh --register` する。
- **回帰の二分探索**: 任意の commit を計測して手元で比べる（publish はしない）。

  ```sh
  for rev in GOOD BAD; do
    scripts/bench/run.sh --ref $rev --out /tmp/$rev.json --bench scenarios --filter 'fixed-rate/*'
  done
  scripts/bench/l3.py compare /tmp/GOOD.json /tmp/BAD.json
  ```

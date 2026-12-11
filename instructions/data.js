window.BENCHMARK_DATA = {
  "lastUpdate": 1796998448593,
  "repoUrl": "https://github.com/mox692/spoolith",
  "entries": {
    "instructions": [
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "c0671325db79a69225fd33729f581c1933d2e310",
          "message": "Merge pull request #9 from mox692/worktree-ci+benchmark_improvenent",
          "timestamp": "2026-11-29T18:24:14+09:00",
          "tree_id": "e3c45c9f6ee7826934d545065b6a77be651af9b5",
          "url": "https://github.com/mox692/spoolith/commit/c0671325db79a69225fd33729f581c1933d2e310"
        },
        "date": 1795944365594,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535622"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942014"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2860057"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235078"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235340"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52048"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267640,
            "unit": "instructions",
            "extra": "estimated cycles: 692140"
          },
          {
            "name": "recovery/open/crash",
            "value": 285910,
            "unit": "instructions",
            "extra": "estimated cycles: 726326"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "66316568c6583844d57347ee4ef50ea0551a9454",
          "message": "test(miri): allow more time before a test counts as hung (#20)",
          "timestamp": "2026-11-29T19:22:29+09:00",
          "tree_id": "e103fda02f71bcbda1379c203bb156403faf2dcb",
          "url": "https://github.com/mox692/spoolith/commit/66316568c6583844d57347ee4ef50ea0551a9454"
        },
        "date": 1795947790969,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535622"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942014"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2860223"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235078"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235340"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52048"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267640,
            "unit": "instructions",
            "extra": "estimated cycles: 692148"
          },
          {
            "name": "recovery/open/crash",
            "value": 285910,
            "unit": "instructions",
            "extra": "estimated cycles: 726338"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1a1757573f6de35977c592c2599e0c15cf200e57",
          "message": "ci(miri): speed up the Miri jobs with nextest, SSE4.2 and cheaper test payloads (#21)",
          "timestamp": "2026-11-29T19:53:15+09:00",
          "tree_id": "05b38dfaac1fbccfcd9abbfcd4e54aaf450c56b2",
          "url": "https://github.com/mox692/spoolith/commit/1a1757573f6de35977c592c2599e0c15cf200e57"
        },
        "date": 1795949637826,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535622"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942014"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2860053"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235078"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235340"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52048"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267640,
            "unit": "instructions",
            "extra": "estimated cycles: 692256"
          },
          {
            "name": "recovery/open/crash",
            "value": 285910,
            "unit": "instructions",
            "extra": "estimated cycles: 726326"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "69b738758b6507ca07351df5f37c0b71cb9a8f48",
          "message": "fix(commit): fix a missed driver wakeup and check commit notifications with loom (#19)",
          "timestamp": "2026-11-29T19:58:09+09:00",
          "tree_id": "58e70a8e3405ee1fee44f6530b8bcd994a19d9de",
          "url": "https://github.com/mox692/spoolith/commit/69b738758b6507ca07351df5f37c0b71cb9a8f48"
        },
        "date": 1795949931159,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535626"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942002"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2859963"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235108"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235374"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52044"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267656,
            "unit": "instructions",
            "extra": "estimated cycles: 692123"
          },
          {
            "name": "recovery/open/crash",
            "value": 285926,
            "unit": "instructions",
            "extra": "estimated cycles: 726249"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "distinct": true,
          "id": "9a834164005d44dfaa3e7509eafa2c3c46d34e36",
          "message": "chore(docs): update design docs",
          "timestamp": "2026-11-29T20:11:49+09:00",
          "tree_id": "eb5c51b98f005291f6e396103ed63e2837a79c0f",
          "url": "https://github.com/mox692/spoolith/commit/9a834164005d44dfaa3e7509eafa2c3c46d34e36"
        },
        "date": 1795950767466,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535626"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942002"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2859981"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235108"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235374"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52044"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267656,
            "unit": "instructions",
            "extra": "estimated cycles: 692135"
          },
          {
            "name": "recovery/open/crash",
            "value": 285926,
            "unit": "instructions",
            "extra": "estimated cycles: 726281"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1d9d537f789a72582a7adbed68b8295280eb15bc",
          "message": "docs(examples): add an example of lossy and blocking readers (#23)",
          "timestamp": "2026-11-29T20:47:09+09:00",
          "tree_id": "d6f67fcbea39c302282eda54f3822250378d2c64",
          "url": "https://github.com/mox692/spoolith/commit/1d9d537f789a72582a7adbed68b8295280eb15bc"
        },
        "date": 1795952873442,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535626"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942002"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2860057"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235108"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235374"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52044"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267656,
            "unit": "instructions",
            "extra": "estimated cycles: 692103"
          },
          {
            "name": "recovery/open/crash",
            "value": 285926,
            "unit": "instructions",
            "extra": "estimated cycles: 726249"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "76bbdbded9a6a27057c8f387f545df0af7df4816",
          "message": "docs(examples): add an example of reading from disk (#24)",
          "timestamp": "2026-11-29T20:50:59+09:00",
          "tree_id": "9d57de1cd750b9b8a621aba19dd961d5c8eccaba",
          "url": "https://github.com/mox692/spoolith/commit/76bbdbded9a6a27057c8f387f545df0af7df4816"
        },
        "date": 1795953100228,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85555"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89795"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131987"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328463"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535626"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611849"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942002"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2859925"
          },
          {
            "name": "read/read_with/p64",
            "value": 147201,
            "unit": "instructions",
            "extra": "estimated cycles: 235108"
          },
          {
            "name": "read/read_with/p1024",
            "value": 147411,
            "unit": "instructions",
            "extra": "estimated cycles: 235374"
          },
          {
            "name": "read/read_batch_with/p64",
            "value": 35202,
            "unit": "instructions",
            "extra": "estimated cycles: 52044"
          },
          {
            "name": "read/read_batch_with/p1024",
            "value": 35384,
            "unit": "instructions",
            "extra": "estimated cycles: 52254"
          },
          {
            "name": "recovery/open/clean",
            "value": 267656,
            "unit": "instructions",
            "extra": "estimated cycles: 692107"
          },
          {
            "name": "recovery/open/crash",
            "value": 285926,
            "unit": "instructions",
            "extra": "estimated cycles: 726265"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "b3ebf4d112a9a87c084d484e8de7b978278169dd",
          "message": "fix(bench): count the same instructions whatever the compiler inlines, and pin rustc (#25)",
          "timestamp": "2026-11-29T20:59:16+09:00",
          "tree_id": "e5209db02fd8978d578e14ef9ca36c20688ea945",
          "url": "https://github.com/mox692/spoolith/commit/b3ebf4d112a9a87c084d484e8de7b978278169dd"
        },
        "date": 1795953665115,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55201,
            "unit": "instructions",
            "extra": "estimated cycles: 85551"
          },
          {
            "name": "append/try_append/p64",
            "value": 56340,
            "unit": "instructions",
            "extra": "estimated cycles: 89791"
          },
          {
            "name": "append/try_append/p256",
            "value": 74757,
            "unit": "instructions",
            "extra": "estimated cycles: 131983"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171286,
            "unit": "instructions",
            "extra": "estimated cycles: 328459"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370200,
            "unit": "instructions",
            "extra": "estimated cycles: 535638"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425338,
            "unit": "instructions",
            "extra": "estimated cycles: 611869"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659752,
            "unit": "instructions",
            "extra": "estimated cycles: 942034"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974270,
            "unit": "instructions",
            "extra": "estimated cycles: 2859981"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429615"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431711"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141304,
            "unit": "instructions",
            "extra": "estimated cycles: 208550"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142620,
            "unit": "instructions",
            "extra": "estimated cycles: 210474"
          },
          {
            "name": "recovery/open/clean",
            "value": 267656,
            "unit": "instructions",
            "extra": "estimated cycles: 692041"
          },
          {
            "name": "recovery/open/crash",
            "value": 285926,
            "unit": "instructions",
            "extra": "estimated cycles: 726275"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4e5e01641548416a4e74a265d5b949ee26e4cff9",
          "message": "feat(reader): share records in memory with other threads without copying (#22)",
          "timestamp": "2026-11-29T21:07:28+09:00",
          "tree_id": "a4d6066d8cd21fe83cb5df3f8c5d0eccfa75432c",
          "url": "https://github.com/mox692/spoolith/commit/4e5e01641548416a4e74a265d5b949ee26e4cff9"
        },
        "date": 1795954085521,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85584"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89869"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132196"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329199"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535701"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 611973"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942273"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861041"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429615"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431719"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141302,
            "unit": "instructions",
            "extra": "estimated cycles: 208584"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142618,
            "unit": "instructions",
            "extra": "estimated cycles: 210512"
          },
          {
            "name": "recovery/open/clean",
            "value": 268047,
            "unit": "instructions",
            "extra": "estimated cycles: 695682"
          },
          {
            "name": "recovery/open/crash",
            "value": 286225,
            "unit": "instructions",
            "extra": "estimated cycles: 726926"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "cd6ce44671c0cff91f564b08c82026ebe127f816",
          "message": "test(lease): check the leases with loom, Miri and ThreadSanitizer (#26)",
          "timestamp": "2026-11-29T21:28:50+09:00",
          "tree_id": "1be619b9d54600472a2dc06ab5b2b211d4c7910e",
          "url": "https://github.com/mox692/spoolith/commit/cd6ce44671c0cff91f564b08c82026ebe127f816"
        },
        "date": 1795955368605,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85584"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89869"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132196"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329199"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535701"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 611973"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942273"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2860957"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429615"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431719"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141302,
            "unit": "instructions",
            "extra": "estimated cycles: 208584"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142618,
            "unit": "instructions",
            "extra": "estimated cycles: 210512"
          },
          {
            "name": "recovery/open/clean",
            "value": 268047,
            "unit": "instructions",
            "extra": "estimated cycles: 695706"
          },
          {
            "name": "recovery/open/crash",
            "value": 286225,
            "unit": "instructions",
            "extra": "estimated cycles: 726938"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "251486e8da8903aab3916b6ffd86a71225d54328",
          "message": "feat(reader): share records read from disk with other threads without copying (#27)",
          "timestamp": "2026-11-29T21:41:40+09:00",
          "tree_id": "193f9e3949d84616b86149e950cd0d52f68e8082",
          "url": "https://github.com/mox692/spoolith/commit/251486e8da8903aab3916b6ffd86a71225d54328"
        },
        "date": 1795956142735,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85614"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89907"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132234"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329237"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535743"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612019"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942315"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861043"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429649"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431753"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141304,
            "unit": "instructions",
            "extra": "estimated cycles: 208686"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142620,
            "unit": "instructions",
            "extra": "estimated cycles: 210614"
          },
          {
            "name": "recovery/open/clean",
            "value": 268527,
            "unit": "instructions",
            "extra": "estimated cycles: 694103"
          },
          {
            "name": "recovery/open/crash",
            "value": 286745,
            "unit": "instructions",
            "extra": "estimated cycles: 728066"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ec08ab5e878cbcd7511b92d046836b3a399439e0",
          "message": "feat(remote): deliver batches to subscriptions without copying (#28)",
          "timestamp": "2026-11-29T21:53:51+09:00",
          "tree_id": "3b968e50876a42784cfefb31aa5894b78e8c5674",
          "url": "https://github.com/mox692/spoolith/commit/ec08ab5e878cbcd7511b92d046836b3a399439e0"
        },
        "date": 1795956872312,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85580"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89873"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132200"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329203"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535647"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 611927"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942223"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2860889"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429679"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431779"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141304,
            "unit": "instructions",
            "extra": "estimated cycles: 208682"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142620,
            "unit": "instructions",
            "extra": "estimated cycles: 210610"
          },
          {
            "name": "recovery/open/clean",
            "value": 268587,
            "unit": "instructions",
            "extra": "estimated cycles: 694028"
          },
          {
            "name": "recovery/open/crash",
            "value": 286809,
            "unit": "instructions",
            "extra": "estimated cycles: 727945"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ae96159147bc6ea9206f30595b3960b67c59ec7a",
          "message": "fix(commit): report records lost before a restart instead of skipping them (#29)",
          "timestamp": "2026-11-30T00:07:52+09:00",
          "tree_id": "abaff8e71a06080c0c6165aa22426a78fbdbfcc9",
          "url": "https://github.com/mox692/spoolith/commit/ae96159147bc6ea9206f30595b3960b67c59ec7a"
        },
        "date": 1795964933017,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85660"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89949"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132276"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329279"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535747"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612027"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942355"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861127"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429649"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431753"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141304,
            "unit": "instructions",
            "extra": "estimated cycles: 208550"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142620,
            "unit": "instructions",
            "extra": "estimated cycles: 210482"
          },
          {
            "name": "recovery/open/clean",
            "value": 268538,
            "unit": "instructions",
            "extra": "estimated cycles: 693995"
          },
          {
            "name": "recovery/open/crash",
            "value": 286760,
            "unit": "instructions",
            "extra": "estimated cycles: 727960"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e72cbc6b20f92882a026c54ce8890593f4104a03",
          "message": "fix(reader): end durable readers before the shutdown waits for their last commits (#30)",
          "timestamp": "2026-11-30T00:16:58+09:00",
          "tree_id": "cab847cd7b788de990f5cf55187af9a6f77822ff",
          "url": "https://github.com/mox692/spoolith/commit/e72cbc6b20f92882a026c54ce8890593f4104a03"
        },
        "date": 1795965456563,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85588"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89877"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132204"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329207"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535687"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 611959"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942263"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2860919"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429687"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431791"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141304,
            "unit": "instructions",
            "extra": "estimated cycles: 208588"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142620,
            "unit": "instructions",
            "extra": "estimated cycles: 210520"
          },
          {
            "name": "recovery/open/clean",
            "value": 268538,
            "unit": "instructions",
            "extra": "estimated cycles: 693947"
          },
          {
            "name": "recovery/open/crash",
            "value": 286760,
            "unit": "instructions",
            "extra": "estimated cycles: 727960"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "cea2ed626669c4abf1355e498864f747260570ac",
          "message": "fix(commit): do not wait at shutdown for padding to be committed (#31)",
          "timestamp": "2026-11-30T00:26:55+09:00",
          "tree_id": "59574416ec32b311b705ef052a83ac9b71558cd3",
          "url": "https://github.com/mox692/spoolith/commit/cea2ed626669c4abf1355e498864f747260570ac"
        },
        "date": 1795966055632,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535757"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612033"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942333"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861045"
          },
          {
            "name": "read/read_each/p64",
            "value": 271303,
            "unit": "instructions",
            "extra": "estimated cycles: 429713"
          },
          {
            "name": "read/read_each/p1024",
            "value": 272703,
            "unit": "instructions",
            "extra": "estimated cycles: 431813"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141304,
            "unit": "instructions",
            "extra": "estimated cycles: 208648"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142620,
            "unit": "instructions",
            "extra": "estimated cycles: 210576"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693946"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727962"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "5e5a6141633dddc6e24323ab0bc24567d9c80740",
          "message": "fix(reader): do not skip records that the writer is not about to overwrite (#32)",
          "timestamp": "2026-11-30T00:39:47+09:00",
          "tree_id": "5055fb08ce5ee2c06adb74cc265081970fce2216",
          "url": "https://github.com/mox692/spoolith/commit/5e5a6141633dddc6e24323ab0bc24567d9c80740"
        },
        "date": 1795966822203,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2860963"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693938"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727912"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4d7d46713ed6148eafa04847cec1aa649e7cd81d",
          "message": "test(e2e): add records that check themselves and a checker for what readers get (#33)",
          "timestamp": "2026-11-30T00:54:20+09:00",
          "tree_id": "c0723f19a3a55b5bfa5b541d2dd3c61609231030",
          "url": "https://github.com/mox692/spoolith/commit/4d7d46713ed6148eafa04847cec1aa649e7cd81d"
        },
        "date": 1795967701710,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861103"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693918"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727896"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "236b55340656e990077e9d2f4169e3dbe79a8276",
          "message": "test(e2e): write from another thread, verify the file, and notice hangs (#34)",
          "timestamp": "2026-11-30T01:06:25+09:00",
          "tree_id": "26397a8cba93e0ff2823077da1690730cac2154b",
          "url": "https://github.com/mox692/spoolith/commit/236b55340656e990077e9d2f4169e3dbe79a8276"
        },
        "date": 1795968450452,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2860971"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693894"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727896"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "985f6852da7446a3badb6f7e870ec860e6ac1a65",
          "message": "test(e2e): check that everything written without a reader is on disk (#35)",
          "timestamp": "2026-11-30T01:15:02+09:00",
          "tree_id": "7ef2f65eaed8d7faeeee6d2e777ae79473410e1b",
          "url": "https://github.com/mox692/spoolith/commit/985f6852da7446a3badb6f7e870ec860e6ac1a65"
        },
        "date": 1795968937830,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861069"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693926"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727912"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "5740edf3fa880ed025aa66be5ce0f4c59d408e8a",
          "message": "ci: run the e2e tests (#36)",
          "timestamp": "2026-11-30T01:25:51+09:00",
          "tree_id": "68b62e8343fd7da67bcf075dce9f0817254eed1b",
          "url": "https://github.com/mox692/spoolith/commit/5740edf3fa880ed025aa66be5ce0f4c59d408e8a"
        },
        "date": 1795969586645,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861205"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693906"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727920"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e6f2a35f3c057fcf70a0ad38fe7ab3b506adbafb",
          "message": "test(e2e): vary flush settings, checksums and syncing without a reader (#37)",
          "timestamp": "2026-11-30T01:35:40+09:00",
          "tree_id": "97850c0df7a4fe4cae46f7230f576bf06932920e",
          "url": "https://github.com/mox692/spoolith/commit/e6f2a35f3c057fcf70a0ad38fe7ab3b506adbafb"
        },
        "date": 1795970188956,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612073"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861103"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693918"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727912"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "025a10067c4ecea9e1e8c0ae708726178bdec5d3",
          "message": "test(e2e): upload every record from another thread while the writer laps the disk (#38)",
          "timestamp": "2026-11-30T02:05:40+09:00",
          "tree_id": "9c4aae0afd7c54d526aaada202b0eb7aff71bf30",
          "url": "https://github.com/mox692/spoolith/commit/025a10067c4ecea9e1e8c0ae708726178bdec5d3"
        },
        "date": 1795971993017,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861163"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693922"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727940"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "20d3ff03574aee76572dac4b0718654c9b281f33",
          "message": "test(e2e): upload with fast, stopping and slow uploaders (#39)",
          "timestamp": "2026-11-30T02:20:46+09:00",
          "tree_id": "34fe2a4026ca0c64c8609bb41e0151e68b16dfbd",
          "url": "https://github.com/mox692/spoolith/commit/20d3ff03574aee76572dac4b0718654c9b281f33"
        },
        "date": 1795972888613,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2860927"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693906"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727916"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "2a0b971a7fbdd074d84ba16a8fbbba15ea95818b",
          "message": "test(e2e): commit the last records only after the subscription has ended (#40)",
          "timestamp": "2026-11-30T02:34:27+09:00",
          "tree_id": "2d20814147536395b9c109d910d86e39d0ba456d",
          "url": "https://github.com/mox692/spoolith/commit/2a0b971a7fbdd074d84ba16a8fbbba15ea95818b"
        },
        "date": 1795973701010,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861031"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693914"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727916"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "2d57e3e5eeb81e93f743ccdb55ec9e1fefcff0de",
          "message": "test(e2e): restart the uploader and go on from its last commit (#41)",
          "timestamp": "2026-11-30T03:27:48+09:00",
          "tree_id": "4d8959b62ce70c0f6a1b676ee0704a606c89fdd5",
          "url": "https://github.com/mox692/spoolith/commit/2d57e3e5eeb81e93f743ccdb55ec9e1fefcff0de"
        },
        "date": 1795976907937,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861061"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434760"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693918"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727912"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "72be1f94d2ab1020df157867ea3d29a2258ee86a",
          "message": "test(e2e): get uncommitted records again after a restart (#42)",
          "timestamp": "2026-11-30T03:40:56+09:00",
          "tree_id": "8b6c86b26d49c3a03561b151b44e9ea9c293a001",
          "url": "https://github.com/mox692/spoolith/commit/72be1f94d2ab1020df157867ea3d29a2258ee86a"
        },
        "date": 1795977692440,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861133"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693902"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727912"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "eef977f3bf6a5c42445d3c0838de34a71e15f92e",
          "message": "test(e2e): report records that were lost before a restart (#43)",
          "timestamp": "2026-11-30T04:05:51+09:00",
          "tree_id": "f380fcb10375261f4ac3e5243da8221f9cf128ee",
          "url": "https://github.com/mox692/spoolith/commit/eef977f3bf6a5c42445d3c0838de34a71e15f92e"
        },
        "date": 1795979194646,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55227,
            "unit": "instructions",
            "extra": "estimated cycles: 85686"
          },
          {
            "name": "append/try_append/p64",
            "value": 56392,
            "unit": "instructions",
            "extra": "estimated cycles: 89975"
          },
          {
            "name": "append/try_append/p256",
            "value": 74887,
            "unit": "instructions",
            "extra": "estimated cycles: 132302"
          },
          {
            "name": "append/try_append/p1024",
            "value": 171702,
            "unit": "instructions",
            "extra": "estimated cycles: 329305"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370226,
            "unit": "instructions",
            "extra": "estimated cycles: 535785"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425390,
            "unit": "instructions",
            "extra": "estimated cycles: 612065"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659882,
            "unit": "instructions",
            "extra": "estimated cycles: 942341"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1974686,
            "unit": "instructions",
            "extra": "estimated cycles: 2861057"
          },
          {
            "name": "read/read_each/p64",
            "value": 272304,
            "unit": "instructions",
            "extra": "estimated cycles: 432652"
          },
          {
            "name": "read/read_each/p1024",
            "value": 273704,
            "unit": "instructions",
            "extra": "estimated cycles: 434752"
          },
          {
            "name": "read/read_batch/p64",
            "value": 141305,
            "unit": "instructions",
            "extra": "estimated cycles: 208553"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 142621,
            "unit": "instructions",
            "extra": "estimated cycles: 210481"
          },
          {
            "name": "recovery/open/clean",
            "value": 268539,
            "unit": "instructions",
            "extra": "estimated cycles: 693874"
          },
          {
            "name": "recovery/open/crash",
            "value": 286763,
            "unit": "instructions",
            "extra": "estimated cycles: 727900"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "0dff1c508372a89eb4a9d73608ced28bee17cc6e",
          "message": "feat(reader): optionally keep uncommitted records from being overwritten, also across restarts (#44)",
          "timestamp": "2026-12-11T23:12:18+09:00",
          "tree_id": "46bf6b91f3042192649287e475f652fbbdfa2db1",
          "url": "https://github.com/mox692/spoolith/commit/0dff1c508372a89eb4a9d73608ced28bee17cc6e"
        },
        "date": 1796998447984,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55247,
            "unit": "instructions",
            "extra": "estimated cycles: 85782"
          },
          {
            "name": "append/try_append/p64",
            "value": 56432,
            "unit": "instructions",
            "extra": "estimated cycles: 90103"
          },
          {
            "name": "append/try_append/p256",
            "value": 74987,
            "unit": "instructions",
            "extra": "estimated cycles: 132526"
          },
          {
            "name": "append/try_append/p1024",
            "value": 172022,
            "unit": "instructions",
            "extra": "estimated cycles: 329881"
          },
          {
            "name": "append/try_append/p16_crc",
            "value": 370246,
            "unit": "instructions",
            "extra": "estimated cycles: 535895"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 425430,
            "unit": "instructions",
            "extra": "estimated cycles: 612203"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 659982,
            "unit": "instructions",
            "extra": "estimated cycles: 942595"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 1975006,
            "unit": "instructions",
            "extra": "estimated cycles: 2861941"
          },
          {
            "name": "read/read_each/p64",
            "value": 273305,
            "unit": "instructions",
            "extra": "estimated cycles: 434582"
          },
          {
            "name": "read/read_each/p1024",
            "value": 274705,
            "unit": "instructions",
            "extra": "estimated cycles: 436682"
          },
          {
            "name": "read/read_batch/p64",
            "value": 142306,
            "unit": "instructions",
            "extra": "estimated cycles: 210581"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 143622,
            "unit": "instructions",
            "extra": "estimated cycles: 212513"
          },
          {
            "name": "recovery/open/clean",
            "value": 268806,
            "unit": "instructions",
            "extra": "estimated cycles: 694420"
          },
          {
            "name": "recovery/open/crash",
            "value": 287100,
            "unit": "instructions",
            "extra": "estimated cycles: 728396"
          }
        ]
      }
    ]
  }
}
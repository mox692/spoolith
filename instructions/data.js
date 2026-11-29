window.BENCHMARK_DATA = {
  "lastUpdate": 1795953100683,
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
      }
    ]
  }
}
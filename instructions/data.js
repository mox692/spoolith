window.BENCHMARK_DATA = {
  "lastUpdate": 1795944365933,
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
      }
    ]
  }
}
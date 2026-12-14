window.BENCHMARK_DATA = {
  "lastUpdate": 1797248528884,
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
            "email": "moymoymox@gmail.com",
            "name": "Motoyuki Kimura",
            "username": "mox692"
          },
          "distinct": true,
          "id": "6ed5f8988e7bdb99f8c6ec5da5b069e2d200f697",
          "message": "chore(readme): update description in quick start",
          "timestamp": "2026-12-14T20:40:51+09:00",
          "tree_id": "91d15a8e639f4413cbee0f81fb5d751a184e1d8b",
          "url": "https://github.com/mox692/spoolith/commit/6ed5f8988e7bdb99f8c6ec5da5b069e2d200f697"
        },
        "date": 1797248528475,
        "tool": "customSmallerIsBetter",
        "benches": [
          {
            "name": "append/try_append/p16",
            "value": 55247,
            "unit": "instructions",
            "extra": "estimated cycles: 85778"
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
            "value": 329246,
            "unit": "instructions",
            "extra": "estimated cycles: 462853"
          },
          {
            "name": "append/try_append/p64_crc",
            "value": 334430,
            "unit": "instructions",
            "extra": "estimated cycles: 477157"
          },
          {
            "name": "append/try_append/p256_crc",
            "value": 385982,
            "unit": "instructions",
            "extra": "estimated cycles: 576545"
          },
          {
            "name": "append/try_append/p1024_crc",
            "value": 857006,
            "unit": "instructions",
            "extra": "estimated cycles: 1253409"
          },
          {
            "name": "read/read_each/p64",
            "value": 273305,
            "unit": "instructions",
            "extra": "estimated cycles: 434782"
          },
          {
            "name": "read/read_each/p1024",
            "value": 274705,
            "unit": "instructions",
            "extra": "estimated cycles: 436882"
          },
          {
            "name": "read/read_batch/p64",
            "value": 142306,
            "unit": "instructions",
            "extra": "estimated cycles: 210789"
          },
          {
            "name": "read/read_batch/p1024",
            "value": 143622,
            "unit": "instructions",
            "extra": "estimated cycles: 212713"
          },
          {
            "name": "recovery/open/clean",
            "value": 259868,
            "unit": "instructions",
            "extra": "estimated cycles: 681198"
          },
          {
            "name": "recovery/open/crash",
            "value": 272625,
            "unit": "instructions",
            "extra": "estimated cycles: 707247"
          }
        ]
      }
    ]
  }
}
#!/usr/bin/env python3
"""Handles the results of the dedicated bench machines.

They are the third level of benches, hence the name: the first two, instruction counts and the A/B
comparison of throughput, run on the shared CI runners.

    l3.py machine DIR                  print the hardware of this machine, with DIR on the disk
    l3.py merge --out FILE ... IN...   combine the JSON of several benches into one result
    l3.py compare BASE HEAD            compare two results, as a Markdown table

run.sh uses `merge`. publish.sh uses the following ones, which edit a checkout of the gh-pages
branch (PAGES) for the machine $BENCH_MACHINE_ID:

    l3.py register PAGES DIR           add this machine
    l3.py record PAGES RESULT          add a result, and flag what changed (alerts)
    l3.py fail PAGES STAGE COMMIT      note that a run failed

They can be repeated safely: adding what is already there changes nothing. Exit status 3 means
that the result can never be published, so retrying is pointless.

Everything in PAGES is public, so nothing that identifies the host or a user may get there.
"""

import argparse
import datetime
import hashlib
import json
import os
import re
import statistics
import subprocess
import sys

SCHEMA = 1
REJECTED = 3

# What `alerts` and `compare` look at: (metric, larger is better, smallest change that counts).
# Left out on purpose: values that follow from these, and the flush histograms, whose
# power-of-two buckets jump by a factor of 2.
WATCHED = [
    ("appends_per_sec", True, 0),
    ("ring_cpu_ns_per_append", False, 0),
    ("total_cpu_ns_per_append", False, 0),
    ("allocs_per_append", False, 0.05),
    ("rss_mib", False, 1),
    ("write_amplification", False, 0),
    ("batch_p99_ns", False, 0),
    ("lat_p99_us", False, 0),
    ("open_ms", False, 0),
]
HISTORY = 10
MIN_HISTORY = 5
MAD_FACTOR = 3
MIN_CHANGE = 0.10

# An allow-list: the benches may report more than should be public.
ENV = ["machine", "label", "cpu", "cores", "smt", "governor", "boost", "kernel", "rustc", "profile"]
ENV_NESTED = {
    "fs": ["type", "options"],
    "device": ["name", "model", "rotational", "write_cache"],
}


class Rejected(Exception):
    pass


def now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        if default is None:
            raise
        return default


def save(path, value, compact=False):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        if compact:
            json.dump(value, f, separators=(",", ":"))
        else:
            json.dump(value, f, indent=1)
        f.write("\n")


def read(*path):
    try:
        with open(os.path.join(*path)) as f:
            return f.read().strip() or None
    except OSError:
        return None


# --- hardware ---------------------------------------------------------------------------------


def cpu_model():
    info = {}
    for line in (read("/proc/cpuinfo") or "").splitlines():
        key, _, value = line.partition(":")
        info.setdefault(key.strip(), value.strip())
    if "model name" in info:
        return info["model name"]
    if "CPU part" in info:  # Arm
        return f"arm {info.get('CPU implementer')}:{info['CPU part']}"
    return None


def memory_gib():
    # The size of the memory blocks does not depend on the kernel, unlike MemTotal, which
    # leaves out what the kernel reserves.
    base = "/sys/devices/system/memory"
    block = read(base, "block_size_bytes")
    if block:
        blocks = sum(1 for d in os.listdir(base) if re.fullmatch(r"memory\d+", d))
        return round(blocks * int(block, 16) / 2**30)
    total = re.search(r"MemTotal:\s+(\d+) kB", read("/proc/meminfo") or "")
    return round(int(total.group(1)) / 2**20) if total else None


def disks(path):
    """The physical disks below the file system of `path`, looking through LVM, RAID, etc."""

    def leaves(node):
        node = os.path.realpath(node)
        if os.path.exists(os.path.join(node, "partition")):
            node = os.path.dirname(node)
        slaves = os.path.join(node, "slaves")
        below = os.listdir(slaves) if os.path.isdir(slaves) else []
        if not below:
            return {node}
        return set().union(*(leaves(os.path.join(slaves, s)) for s in below))

    dev = os.stat(path).st_dev
    node = f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}"
    if not os.path.exists(node):
        return []
    # not the device names: they can change from one boot to the next
    found = [
        {
            "model": read(d, "device/model"),
            "size_gb": round(int(read(d, "size") or 0) * 512 / 1e9),
        }
        for d in leaves(node)
    ]
    return sorted(found, key=lambda d: json.dumps(d))


def hardware(path):
    fs = subprocess.run(
        ["findmnt", "-no", "FSTYPE", "-T", path], capture_output=True, text=True, check=True
    )
    return {
        "cpu": cpu_model(),
        # `present`, not `online`: the same whether or not SMT is switched off
        "cpus": read("/sys/devices/system/cpu/present"),
        "smt": read("/sys/devices/system/cpu/smt/active") == "1",
        "memory_gib": memory_gib(),
        "disks": disks(path),
        "fs": fs.stdout.strip(),
    }


def fingerprint(hw):
    return hashlib.sha256(json.dumps(hw, sort_keys=True).encode()).hexdigest()


# --- results ----------------------------------------------------------------------------------


def merge(args):
    docs = [load(p) for p in args.inputs]
    settings = {k: docs[0]["settings"][k] for k in ("seconds", "repeat", "filter")}
    for doc in docs:
        if doc["schema"] != SCHEMA:
            sys.exit(f"unknown schema {doc['schema']}")
        if any(doc["settings"][k] != v for k, v in settings.items()):
            sys.exit("the benches ran with different settings")
    cases = [c for doc in docs for c in doc["cases"]]
    if len({c["name"] for c in cases}) != len(cases):
        sys.exit("two cases have the same name")
    full = docs[0]["env"]
    env = {k: full.get(k) for k in ENV}
    for key, fields in ENV_NESTED.items():
        env[key] = {f: full[key].get(f) for f in fields} if full.get(key) else None
    env["cpus"] = os.environ.get("BENCH_CPUS")
    env["warnings"] = args.warning
    result = {
        "schema": SCHEMA,
        "commit": args.commit,
        "commit_time": args.commit_time,
        "timestamp": min(doc["timestamp"] for doc in docs),
        "settings": settings,
        "env": env,
        # taken now rather than when publishing, which may happen much later
        "hardware": hardware(args.dir),
        "cases": cases,
    }
    if args.unpublishable:
        result["unpublishable"] = args.unpublishable
    save(args.out, result)


def medians(result):
    return {
        (case["name"], key): metric["median"]
        for case in result["cases"]
        for key, metric in case["metrics"].items()
    }


def find_alerts(result, history):
    """Watched metrics that moved, compared with earlier results of the same machine.

    A metric has to be outside the usual spread (MAD) and to have moved by a relevant amount.
    The first alone fires all the time with this many metrics, and for metrics that normally
    do not vary at all; the second alone fires for metrics that always vary a lot.
    """
    if len(history) < MIN_HISTORY:
        return []
    current = medians(result)
    past = [medians(h) for h in history]
    alerts = []
    for (case, key), value in current.items():
        watched = next((w for w in WATCHED if w[0] == key), None)
        before = [p[case, key] for p in past if (case, key) in p]
        if watched is None or len(before) < MIN_HISTORY:
            continue
        _, larger_is_better, min_abs = watched
        median = statistics.median(before)
        mad = statistics.median(abs(b - median) for b in before)
        change = abs(value - median)
        if change > max(MAD_FACTOR * mad, MIN_CHANGE * abs(median), min_abs):
            alerts.append({
                "case": case,
                "metric": key,
                "value": value,
                "median": median,
                "worse": (value < median) == larger_is_better,
            })
    return alerts


def compare(args):
    base, head = load(args.base), load(args.head)
    if fingerprint(base["hardware"]) != fingerprint(head["hardware"]):
        print("**Warning:** the results are from different hardware.\n")
    if base["settings"] != head["settings"]:
        print("**Warning:** the results were measured with different settings.\n")
    b, h = medians(base), medians(head)
    print(f"| case | metric | {base['commit'][:7]} | {head['commit'][:7]} | ratio |")
    print("|---|---|---:|---:|---:|")
    watched = [w[0] for w in WATCHED]
    for (case, key), value in h.items():
        if key in watched and (case, key) in b:
            old = b[case, key]
            ratio = f"{value / old:.3f}" if old else "-"
            print(f"| `{case}` | {key} | {old:.6g} | {value:.6g} | {ratio} |")


# --- gh-pages ---------------------------------------------------------------------------------


def machine_dir(pages, registered=True):
    machine = os.environ.get("BENCH_MACHINE_ID", "")
    # it becomes a path
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", machine):
        sys.exit(f"BENCH_MACHINE_ID is not a valid id: {machine!r}")
    path = os.path.join(pages, "machines", machine)
    if registered and not os.path.exists(os.path.join(path, "machine.json")):
        sys.exit(f"{machine} is not registered: run publish.sh --register")
    return machine, path


def register(args):
    machine, path = machine_dir(args.pages, registered=False)
    hw = hardware(args.dir)
    if not any(d["model"] for d in hw["disks"]):
        print("warning: unknown disk model; replacing the disk may go unnoticed", file=sys.stderr)
    entry = load(os.path.join(path, "machine.json"), {"registered": now()})
    if "fingerprint" in entry and entry["fingerprint"] != fingerprint(hw):
        sys.exit(f"{machine} is already registered with other hardware: choose a new id")
    label = os.environ.get("BENCH_MACHINE_LABEL") or machine
    entry = {
        "id": machine,
        "label": label,
        "registered": entry["registered"],
        "fingerprint": fingerprint(hw),
        "hardware": hw,
    }
    save(os.path.join(path, "machine.json"), entry)
    index = os.path.join(args.pages, "machines.json")
    others = [m for m in load(index, []) if m["id"] != machine]
    this = {k: entry[k] for k in ("id", "label", "registered")}
    save(index, sorted(others + [this], key=lambda m: m["id"]))


def check_publishable(result, machine, path):
    if result.get("schema") != SCHEMA:
        raise Rejected(f"unknown schema {result.get('schema')}")
    if result.get("unpublishable"):
        raise Rejected("not a regular run: " + "; ".join(result["unpublishable"]))
    if result["env"]["machine"] != machine:
        raise Rejected(f"measured on {result['env']['machine']}, not on {machine}")
    if not re.fullmatch(r"[0-9a-f]{40}", result["commit"]):
        raise Rejected(f"not a commit: {result['commit']}")
    known = load(os.path.join(path, "machine.json"))
    if fingerprint(result["hardware"]) != known["fingerprint"]:
        changed = [k for k, v in result["hardware"].items() if known["hardware"].get(k) != v]
        raise Rejected(f"the hardware changed ({', '.join(changed)}): register a new machine id")


def record(args):
    machine, path = machine_dir(args.pages)
    result = load(args.result)
    check_publishable(result, machine, path)
    runs = load(os.path.join(path, "runs.json"), [])
    if any(r["commit"] == result["commit"] for r in runs):
        print(f"{result['commit'][:7]} is already recorded")
        return
    comparable = [r for r in runs if r["settings"] == result["settings"]]
    history = [load(os.path.join(path, r["path"])) for r in comparable[-HISTORY:]]
    alerts = find_alerts(result, history)
    date, _, _ = result["timestamp"].partition("T")
    raw = f"raw/{date.replace('-', '/')}-{result['commit'][:7]}.json"
    save(os.path.join(path, raw), result, compact=True)
    run = {k: result[k] for k in ("commit", "commit_time", "timestamp", "settings", "env")}
    runs.append({**run, "path": raw, "alerts": alerts})
    runs.sort(key=lambda r: r["timestamp"])
    save(os.path.join(path, "runs.json"), runs)
    status = {"ok": True, "timestamp": result["timestamp"], "commit": result["commit"]}
    save(os.path.join(path, "status.json"), status)
    for a in alerts:
        word = "worse" if a["worse"] else "better"
        print(f"{word}: {a['case']} {a['metric']}: {a['median']:.6g} -> {a['value']:.6g}")


def fail(args):
    _, path = machine_dir(args.pages)
    # only the stage: an error message could contain paths or host names
    status = {"ok": False, "timestamp": now(), "commit": args.commit, "stage": args.stage}
    save(os.path.join(path, "status.json"), status)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, run, *positional):
        p = commands.add_parser(name)
        p.set_defaults(run=run)
        for arg in positional:
            p.add_argument(arg)
        return p

    command("machine", lambda a: print(json.dumps(hardware(a.dir), indent=1)), "dir")
    p = command("merge", merge)
    p.add_argument("inputs", nargs="+")
    for option in ("--out", "--commit", "--commit-time", "--dir"):
        p.add_argument(option, required=True)
    p.add_argument("--warning", action="append", default=[])
    p.add_argument("--unpublishable", action="append", default=[])
    command("compare", compare, "base", "head")
    command("register", register, "pages", "dir")
    command("record", record, "pages", "result")
    command("fail", fail, "pages", "stage", "commit")

    args = parser.parse_args()
    try:
        args.run(args)
    except Rejected as e:
        print(f"rejected: {e}", file=sys.stderr)
        sys.exit(REJECTED)


if __name__ == "__main__":
    main()

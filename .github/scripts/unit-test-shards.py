"""Build the unit-package shard lists, without choosing runner scheduling.

Usage: go list ./... | python3 unit-test-shards.py MODULE OUT_DIR

u1..u4.txt partition the full default package list exactly once. u5-lab.txt
and u5-v3.txt retain the existing tagged-step package sets; they are separate
configurations, not extra members of the default partition.
"""
from pathlib import Path
import sys

DEFAULT = {
    "u1": ("core/storage",),
    "u2": ("core/frontend/durable",),
    "u3": ("core/frontend/chunkstore", "cmd/sw-block"),
}
TAGGED = {
    "u5-lab": ("core/geometry", "core/frontend/durable", "internal/buildinfo", "core/storage"),
    "u5-v3": ("core/frontend/durable", "core/recovery", "core/replication", "core/transport"),
}


def partition(module, packages):
    if not module or any(c.isspace() for c in module):
        raise ValueError("expected one module path from go list -m")
    if not packages or len(packages) != len(set(packages)):
        raise ValueError("empty package list or duplicate package")
    if any(p != module and not p.startswith(module + "/") for p in packages):
        raise ValueError("package outside the selected module")
    qualified = lambda p: module + "/" + p
    required = {qualified(p) for group in (*DEFAULT.values(), *TAGGED.values()) for p in group}
    missing = required - set(packages)
    if missing:
        raise ValueError("required packages missing from go list: " + ", ".join(sorted(missing)))
    shards = {name: sorted(qualified(p) for p in group) for name, group in DEFAULT.items()}
    assigned = {p for group in shards.values() for p in group}
    shards["u4"] = sorted(set(packages) - assigned)
    shards.update({name: sorted(qualified(p) for p in group) for name, group in TAGGED.items()})
    return shards


def main(argv):
    if len(argv) != 3:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    try:
        shards = partition(argv[1], sys.stdin.read().split())
        out = Path(argv[2])
        out.mkdir(parents=True, exist_ok=True)
        for name, packages in shards.items():
            (out / (name + ".txt")).write_text("".join(p + "\n" for p in packages), encoding="utf-8")
            print(f"{name}: {len(packages)} packages")
    except (OSError, ValueError) as error:
        print(f"unit-test-shards: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

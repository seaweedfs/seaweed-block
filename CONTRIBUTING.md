# Contributing to Seaweed Block

Bug reports and questions go to [GitHub Issues](https://github.com/seaweedfs/seaweed-block/issues); a
suspected vulnerability goes through [SECURITY.md](SECURITY.md) instead. Contributions are licensed
under [Apache-2.0](LICENSE).

## Build

Use the Go version named in [`go.mod`](go.mod) (`go 1.25.0`); [Appendix A of the operations
manual](docs/operations-manual.md#appendix-a-build-from-source) shows how to install it. The default build
needs no cgo (CI builds with `CGO_ENABLED=0`). The three binaries are built from `cmd/`:

```bash
for b in blockmaster blockvolume sw-block; do go build -o $b ./cmd/$b; done
```

## Checks a pull request runs

**Unit suite** ([`.github/workflows/test.yml`](.github/workflows/test.yml)). To reproduce locally:

```bash
go build ./... && go vet ./... && go test -short ./...
# the format v3 tagged tests (the workflow skips five durable tests by name)
go test -p=1 -count=1 -timeout 20m -tags swblock_format_v3_test \
  ./core/frontend/durable/ ./core/recovery/ ./core/replication/ ./core/transport/
```

CI runs `go test -short -count=1 -timeout 20m` in groups. A pull request runs the four long, disk-heavy
packages (`core/storage`, `core/frontend/durable`, `core/host/master`, `core/authority`) only when it changes
files directly in them; they run in full on a separate test VM for every merge train. The job also checks the
lab build tags `swblock_lab_bigvol` and `swblock_v11_format` (`.github/scripts/lab-tag-check.sh`, then vet and
tagged tests). A Draft pull request runs neither Go suite; marking it ready starts them.

**Process-level suite.** Real `blockmaster`, `blockvolume` and `sw-block` processes against a pinned
SeaweedFS release (4.53, checked by sha256). Every test named in
[`.github/process-level-tests.txt`](.github/process-level-tests.txt) must pass; a skip, a failure, a test
that never starts or one cut off by the timeout fails the suite. It needs Linux and a `weed` binary:

```bash
export CGO_ENABLED=0 CHUNKSTORE_WEED=/path/to/weed        # SeaweedFS 4.53, linux_amd64
go test -count=1 -timeout 20m -tags chunkstore_integration -run '^TestIntegration' ./core/frontend/chunkstore/
go test -count=1 -timeout 20m -tags chunkstore_integration -run '^TestQD1LayoutSync' ./core/frontend/durable/
t=$(mktemp -d); names=.github/process-level-tests.txt
for b in blockmaster blockvolume sw-block; do go build -o "$t/$b" ./cmd/$b; done
go build -tags kzhold -o "$t/blockvolume-kzhold" ./cmd/blockvolume
go test -c -tags 'subprocess chunkstore_integration' -o "$t/blockvolume.test" ./cmd/blockvolume
go test -c -o "$t/blockcsi.test" ./cmd/blockcsi
export SWBLOCK_TEST_BINS=$t KZ_HOLD_BIN=$t/blockvolume-kzhold KZ_RUN=1 KZ_SIZE=1G F1_RUN=1
awk '!/# package=blockcsi/' $names >"$t/bv.txt"
awk '/# package=blockcsi/ {sub(/#.*/, ""); print}' $names >"$t/csi.txt"
bash .github/scripts/run-named-tests.sh "$t/blockvolume.test" "$t/bv.txt" "$t/bv.json" "$t/bv.st" 15m cmd/blockvolume
TEST_PKG=github.com/seaweedfs/seaweed-block/cmd/blockcsi bash .github/scripts/run-named-tests.sh \
  "$t/blockcsi.test" "$t/csi.txt" "$t/csi.json" "$t/csi.st" 15m cmd/blockcsi
cat "$t/bv.st" "$t/csi.st" >"$t/all.st"
python3 -I .github/scripts/required-tests-check.py --status "$t/all.st" $names "$t/bv.json" "$t/csi.json"
```

CI runs the `blockvolume` list in four parallel shards; in sequence it takes about 55 minutes. The known-zero
acceptance runs its small shape (1 GiB, no device). Tests that need root, a loop or mapped device, or systemd
(see the manifest header) are not in CI. The tests write and fsync real files: CI's own runners keep their
work, temp and Go cache directories on NVMe (`.github/scripts/require-nvme.sh`). A pull request that changes
only files under `docs/` skips this suite (`.github/scripts/docs-only-scope.sh`); pushes to `main` run it.

**Public text** (in the spec-trace job). This repository is public. `.github/scripts/public-text-check.sh`
refuses internal names in the lines a pull request adds, its commit messages, its title and its
description: internal account names, internal share and home-directory paths, process ids, raw host and
heap profile lines, and recorded run artifacts under `docs/spec/`. Say what the code or test does, not who
asked for it. Run it locally against your branch:

```bash
d=$(mktemp -d); printf '%s' "$TITLE" >"$d/title"; printf '%s' "$BODY" >"$d/body"
bash .github/scripts/public-text-check.sh "$(git merge-base origin/main HEAD)" HEAD "$d/title" "$d/body"
```

**Known bugs** ([`.github/workflows/known-bugs.yml`](.github/workflows/known-bugs.yml), nightly): each skipped
reproduction of an open issue must still fail; a fix PR removes the test's skip and its line there together.

## Pull request description

Start from [`.github/pull_request_template.md`](.github/pull_request_template.md). The
[spec-trace workflow](.github/workflows/spec-trace.yml) runs `.github/scripts/spec-trace-check.sh`, taken
from the base branch, on the description and the changed files. It enforces:

- `Feature:`, `Machine/INV:`, `Model:` and `Red-first:` each start a line (a list marker or bold is
  allowed), appear once, and hold a value that is not the `<...>` placeholder. `NONE: <reason>` needs a
  reason of at least 10 characters.
- `Machine/INV:` starts with exactly one kind: `IMPL <machine>.<transition>`, `FIX <INV-ID>`,
  `CHANGE <machine>`, or, for a change with no behaviour change, `DOCS` (Markdown and `docs/` outside
  `docs/spec/`, tests, and Go whose tokens are unchanged), `TEST` (tests, testdata, test helpers,
  `testops/scenarios/*.yaml`) or `CI` (only `.github/`). The checker refuses files outside the kind.
  Machines and invariant IDs are in [`docs/design/invariants.md`](docs/design/invariants.md).
- `Simplest:` (20 characters or more) when the change touches non-test Go under `core/` or `cmd/`.
- `Model:` cites a listed `Module.Action`, or `NONE (pure function of Module)`, for every changed file
  mapped in [`.github/model-code-trace.tsv`](.github/model-code-trace.tsv) (see
  [`model-code-trace.md`](.github/model-code-trace.md)); separate citations with `;`.

The template's other lines (`Time bounds:` and the five questions) are not machine-checked; per the
template, `Weakens:` and `Facts:` are required on every change to product code, and a review is refused
without them. A minimal valid description for a docs-only change:

```text
Feature: contributor documentation
Machine/INV: DOCS
Model: NONE: documentation only, no mapped files change
Red-first: NONE: documentation only, nothing to fail
```

To run the checker locally on the description in `$d/body` and your branch's changed files:

```bash
bash .github/scripts/post-merge-review-changed.sh origin/main HEAD >"$d/changed"
bash .github/scripts/spec-trace-check.sh "$d/body" "" .github/model-code-trace.tsv <"$d/changed"
```

## Merging

A train pull request (branch `train/*`) is the merge gate. For every merge train, the four heavy packages and
the legacy-fixture configuration run in full on a separate test VM (commit status `full-suite (pool VM)` on
the train head). A pull request labelled `post-merge-review` may merge before its full review only if every
changed file matches [`.github/post-merge-review-allow.txt`](.github/post-merge-review-allow.txt).

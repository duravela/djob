# Historical job replay

`TestHistoricalJobReplay` runs in the ordinary database test suite. It
requires only these checked-in fixtures. A shallow checkout is sufficient.

| Original writer | Highest supported command version | Final format in this scenario | Entries |
| --- | ---: | ---: | ---: |
| `cc5e14a` | 26 | 7 | 23 |
| `7f6befa` | 28 | 21 | 34 |
| `4a84f16` | 29 | 22 | 34 |
| `27b4030` | 30 | 23 | 34 |
| `8c0927d` | 31 | 24 | 34 |
| `f405984` | 32 | 24 | 34 |
| `77b9c5c` | 33 | 24 | 34 |

Each Base64 file contains a gzip-compressed Gob value. The original writer
encoded the sparse Raft proposals and produced the snapshot, receipts,
surviving runs and expected responses to retries. The test replays the
log from scratch and separately restores the snapshot at index 11. At
that cut a worker holds the bus, a competing claim has been rejected, a
read is authorized and a signal is waiting. Both paths replay overlapping
entries and finish the read, consume the signal, transfer ownership, purge
the finished run and compact its receipts in batches.

The later writers also recorded an early resume against a slower
controller clock, a dependency link and detach, and event redelivery under
a tight grant. Replay must reproduce those earlier decisions and charges.
The test then resubmits every request using the current encoder's command
version and new observation times for run commands. It compares all
acknowledgements, conflicts, rejections and compacted receipts against
the historical writer and checks that retries leave the runs and tenant
usage unchanged. This tests the database upgrade path. A deployment still
requires the [coordinated rollout](../../../../sdk/go/conversation/LIFECYCLES.md#upgrade-and-recovery).

## Reproduce the fixtures

Use Bash from the repository root with the listed source commits available.
The committed files were generated on Linux amd64 with Go 1.26.12.
The command builds temporary source trees and compares each generated file
with its original. Use the same toolchain for byte comparisons because Gob
type numbering and gzip output can vary across toolchains. Keep these
historical expectations fixed when changing the current writer.

```bash
set -euo pipefail
src="$PWD/pkg/db/testdata/replay"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
for revision in \
    cc5e14ae8d7c65fa19a75751a75705a7e9ea02e5 \
    7f6befa049b185b144567d797079d7e9504e1096 \
    4a84f168d4b3efd02c723d6c1169ef83f61431ea \
    27b40302c8884db339cd460e389700fa0d9affba \
    8c0927d89085a2f3725453ffeda67dcc1cf82515 \
    f405984ca64890f99cbeb09899aa2144b6b6ba39 \
    77b9c5c1a8a1d7337e9173b49ddee99cd56d83be
do
    short="${revision:0:7}"
    mkdir "$tmp/$short"
    git archive "$revision" | tar -x -C "$tmp/$short"
    (
        cd "$tmp/$short"
        export GOWORK="$PWD/go.work"
        files=(pkg/store/state_encoding.go pkg/store/generate_test.go)
        cp "$src/generate_test.go" pkg/store/
        if [[ "$short" != cc5e14a ]]; then
            cp "$src/interactive_test.go" pkg/store/
            files+=(pkg/store/interactive_test.go)
        fi
        export REPLAY_FIXTURE="$tmp/$short.gob.gz.b64"
        go test -count=1 "${files[@]}"
        cmp "$src/$short.gob.gz.b64" "$REPLAY_FIXTURE"
    )
done
```

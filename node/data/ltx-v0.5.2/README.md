# LTX interoperability samples

[superfly/ltx v0.5.2](https://github.com/superfly/ltx/tree/434a99d36f0311033915820a5a53d2eafd32a559)
is licensed under [Apache-2.0](../../../LICENSE). [The upstream specification](upstream-spec.md)
is the README from that tag. Its table predates the tagged implementation. Use
[the field table in §8](../../../docs/durable-data-format.md#8-file-contents) for the bytes in these samples.
The tagged `ltx.go`, `encoder.go`, `decoder.go` and `checksum.go` settle differences with that README.

In particular the magic implies version 3. The minimum TXID is at byte 16, the
page header has flags, and the index follows a zero page header. The tagged
decoder also understands older LZ4 frames. Coworkerd only accepts the block
form written by the tagged encoder and requires database checksums.

| Sample | What the reference encoder wrote |
| --- | --- |
| `snapshot.ltx` | First commit, pre-checksum zero, two 512-byte pages |
| `log.ltx` | Commits 2–3 of that database, replacing page 2 with literal data |
| `lock.ltx` | Commit 7 of a separate zero-filled database, 16,386 pages of 64 KiB. Only pages 16,384 and 16,386 change. Page 16,385 is the lock page |

The generator feeds synthetic pages to the unmodified Go encoder. The CLI's
`encode-db` only handles snapshots and passes version 1 to a validator that
requires 3. The lock case computes the full original database checksum one
page at a time, skipping the lock page as the snapshot decoder does.

From the repository root with Go 1.24 or newer, regenerate into a temporary
directory and compare with the checked-in files. The tag's go.sum pins the
Go block codec. The regular C++ test needs no Go installation.

```sh
set -eu
samples="$PWD/node/data/ltx-v0.5.2"
tmp=$(mktemp -d)
git clone --quiet --depth 1 --branch v0.5.2 https://github.com/superfly/ltx.git "$tmp/ltx"
(
  cd "$tmp/ltx"
  test "$(git rev-parse HEAD)" = 434a99d36f0311033915820a5a53d2eafd32a559
  go run "$samples/generate.go" "$tmp"
  go build -o "$tmp/verify-ltx" ./cmd/ltx
)
for name in snapshot log lock; do
  cmp "$samples/$name.ltx" "$tmp/$name.ltx"
done
"$tmp/verify-ltx" verify "$tmp"/*.ltx
```

In the same shell with the repository build configured, run the reverse check.
The C++ test decodes the reference samples both sequentially and by index,
then emits the same logical inputs using the C++ writer. Different block
encoders may choose different lengths and therefore different file checksums.

```sh
cmake --build build --target coworkerd-data-ltx-test
ctest --test-dir build -R '^data-ltx(-lock)?$' --no-tests=error --output-on-failure
"$tmp/verify-ltx" verify build/ltx-output/*.ltx
```

The C++ target builds only `lib/lz4.c` from
[lz4/lz4 v1.10.0](https://github.com/lz4/lz4/tree/ebb370ca83af193212df4dcbadcc5d87bc0de2f0/lib).
[The build fragment](../ltx.cmake) pins the commit and the SHA-256 of the archive.
Include the [BSD-2-Clause notice](LZ4-LICENSE) with binary distributions.

## Streaming memory

Ordinary traffic reaches the 65,536-byte range size on large files and the
65,536-byte index chunk size on long indexes. Neither bounds a file or a
commit. An incompressible page can expand. The codec reserves at most
65,809 compressed bytes for a 65,536-byte page, or 65,819 bytes including
the page header and length. The latter also bounds one indexed read.

Each writer keeps the encoded index and each reader retains one `Entry` per
stored page. A sidecar has one 64-bit slot per database page, including a
placeholder for the lock page. With 24-byte entries a 10 GiB snapshot of
4 KiB pages needs about 60 MiB for the reader index and 20 MiB for the
sidecar before spare capacity. Independent readers each retain their own index.
The streaming test measures vector capacity for one and two overlapping reads.
These figures exclude the caller's page source, destination and staged data.

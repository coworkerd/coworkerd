// Run in the unmodified superfly/ltx v0.5.2 module. See README.md.
package main

import (
	"bytes"
	"os"
	"path/filepath"

	"github.com/superfly/ltx"
)

type page struct {
	number uint32
	data   []byte
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func encode(name string, h ltx.Header, post ltx.Checksum, pages ...page) {
	f, err := os.Create(filepath.Join(os.Args[1], name+".ltx"))
	check(err)
	enc, err := ltx.NewEncoder(f)
	check(err)
	check(enc.EncodeHeader(h))
	for _, p := range pages {
		check(enc.EncodePage(ltx.PageHeader{Pgno: p.number}, p.data))
	}
	enc.SetPostApplyChecksum(post)
	check(enc.Close())
	check(f.Close())
}

func main() {
	a := bytes.Repeat([]byte{'A'}, 512)
	b := bytes.Repeat([]byte{'B'}, 512)
	before := ltx.ChecksumFlag | (ltx.ChecksumPage(1, a) ^ ltx.ChecksumPage(2, b))
	h := ltx.Header{Version: ltx.Version, PageSize: 512, Commit: 2,
		MinTXID: 1, MaxTXID: 1, Timestamp: 1700000000123}
	encode("snapshot", h, before, page{1, a}, page{2, b})

	// Leave a full literal block in the log for the decoded-page corruption test.
	c := make([]byte, 512)
	for i := range c {
		c[i] = byte(i * i >> 3)
	}
	h.MinTXID, h.MaxTXID, h.PreApplyChecksum = 2, 3, before
	h.Timestamp += 1000
	after := ltx.ChecksumFlag | (ltx.ChecksumPage(1, a) ^ ltx.ChecksumPage(2, c))
	encode("log", h, after, page{2, c})

	// A zero-filled database with one page after the lock page. Stream the
	// checksum using one buffer, then change both neighbours of the hole.
	const size = 65536
	lock := ltx.LockPgno(size)
	zero := make([]byte, size)
	before = ltx.ChecksumFlag
	for n := uint32(1); n <= lock+1; n++ {
		if n != lock {
			before = ltx.ChecksumFlag | (before ^ ltx.ChecksumPage(n, zero))
		}
	}
	h = ltx.Header{Version: ltx.Version, PageSize: size, Commit: lock + 1,
		MinTXID: 7, MaxTXID: 7, Timestamp: 1700000007123, PreApplyChecksum: before}
	left := page{lock - 1, bytes.Repeat([]byte{'L'}, size)}
	right := page{lock + 1, bytes.Repeat([]byte{'R'}, size)}
	after = before
	for _, p := range []page{left, right} {
		after = ltx.ChecksumFlag | (after ^ ltx.ChecksumPage(p.number, zero) ^ ltx.ChecksumPage(p.number, p.data))
	}
	encode("lock", h, after, left, right)
}

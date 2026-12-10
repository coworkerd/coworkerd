#!/usr/bin/env python3
"""Verify perf inject changed no SAMPLE records, allowing its chronological reordering."""
import hashlib
import json
import pathlib
import struct
import sys


def samples(path):
    data = pathlib.Path(path).read_bytes()
    assert data[:8] == b'PERFILE2'
    offset, size = struct.unpack_from('<QQ', data, 40)
    end = offset + size
    records = []
    while offset < end:
        kind, misc, length = struct.unpack_from('<IHH', data, offset)
        assert length >= 8 and offset + length <= end
        if kind == 9:  # PERF_RECORD_SAMPLE
            records.append(data[offset:offset + length])
        offset += length
    assert offset == end
    return records, hashlib.sha256(data).hexdigest()


if __name__ == '__main__':
    original, original_hash = samples(sys.argv[1])
    corrected, corrected_hash = samples(sys.argv[2])
    assert sorted(original) == sorted(corrected)
    print(json.dumps({
        'samples': len(original),
        'sampleMultisetSha256': hashlib.sha256(b''.join(sorted(original))).hexdigest(),
        'orderIdentical': original == corrected,
        'originalSha256': original_hash,
        'correctedSha256': corrected_hash,
    }, indent=2))

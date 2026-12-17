import struct
from bisect import bisect_right
from zlib import crc32

from .files import StoreError, write_synced

# A table file, in order:
#   the entries, sorted by key, in blocks of 16
#   the index: each block's first key, where it is and its checksum, then the last key of all
#   the Bloom filter
#   the footer
BLOCK = 16
ENTRY = struct.Struct("<II")    # key length, value length
DELETED = 0xFFFFFFFF            # in place of a value length
LENGTH = struct.Struct("<I")
WHERE = struct.Struct("<QII")   # offset, length, checksum
FOOTER = struct.Struct("<QQII")  # where the index and the filter start, entries, deletes
END = struct.Struct("<I8s")     # checksum of everything after the entries, then the magic
MAGIC = b"lsmstor1"
BITS_PER_KEY, PROBES = 10, 7    # about 1 in 100 keys that are not in a file get past its filter


def entry_size(key, value):
    return ENTRY.size + len(key) + len(value or b"")


def probes(key, bits):
    # crc32 with its bits stirred, then stepped along by a rotated copy of itself
    h = crc32(key)
    h = ((h ^ h >> 16) * 0x85EBCA6B) & 0xFFFFFFFF
    h = ((h ^ h >> 13) * 0xC2B2AE35) & 0xFFFFFFFF
    h ^= h >> 16
    step = (h >> 17 | h << 15) & 0xFFFFFFFF
    for _ in range(PROBES):
        yield h % bits
        h = (h + step) & 0xFFFFFFFF


def build(entries):
    """A table file's bytes, from a sorted list of (key, value) where a value of None is a delete."""
    data, index = bytearray(), bytearray()
    for i in range(0, len(entries), BLOCK):
        block = b"".join(ENTRY.pack(len(k), DELETED if v is None else len(v)) + k + (v or b"") for k, v in entries[i:i + BLOCK])
        first = entries[i][0]
        index += LENGTH.pack(len(first)) + first + WHERE.pack(len(data), len(block), crc32(block))
        data += block
    last = entries[-1][0]
    index += LENGTH.pack(len(last)) + last

    bloom = bytearray((max(64, len(entries) * BITS_PER_KEY) + 7) // 8)
    for key, _ in entries:
        for bit in probes(key, len(bloom) * 8):
            bloom[bit >> 3] |= 1 << (bit & 7)

    footer = FOOTER.pack(len(data), len(data) + len(index), len(entries), sum(v is None for _, v in entries))
    tail = bytes(index + bloom) + footer
    return bytes(data) + tail + END.pack(crc32(tail), MAGIC)


class Table:
    """A table file, open for reading. The index and the filter stay in memory, the entries on disk."""

    def __init__(self, path, number):
        self.path, self.number = path, number
        self.file = open(path, "rb")
        try:
            self._read_tail()
        except BaseException:
            self.file.close()
            raise

    @classmethod
    def write(cls, path, number, entries):
        write_synced(path, build(entries))
        return cls(path, number)

    def _read_tail(self):
        size = self.file.seek(0, 2)
        ends = FOOTER.size + END.size
        self.file.seek(max(0, size - ends))
        footer = self.file.read()
        if len(footer) < ends or not footer.endswith(MAGIC):
            raise StoreError(f"{self.path.name} is not a whole table file")
        index_at, bloom_at, self.count, self.deletes = FOOTER.unpack_from(footer)
        self.file.seek(min(index_at, size - ends))
        tail = self.file.read()
        if crc32(tail[:-END.size]) != END.unpack(tail[-END.size:])[0]:
            raise StoreError(f"{self.path.name} has a damaged index")
        self.size, self.data_bytes = size, index_at
        self.bloom = tail[bloom_at - index_at:-ends]
        self.starts, self.blocks, at = [], [], 0
        while True:
            n = LENGTH.unpack_from(tail, at)[0]
            key = tail[at + 4:at + 4 + n]
            at += 4 + n
            if at == bloom_at - index_at:
                self.last = key
                break
            self.starts.append(key)
            self.blocks.append(WHERE.unpack_from(tail, at))
            at += WHERE.size
        self.first = self.starts[0]

    def covers(self, key):
        return self.first <= key <= self.last

    def may_hold(self, key):
        return all(self.bloom[b >> 3] >> (b & 7) & 1 for b in probes(key, len(self.bloom) * 8))

    def _block(self, i):
        at, length, check = self.blocks[i]
        self.file.seek(at)
        data = self.file.read(length)
        if crc32(data) != check:
            raise StoreError(f"{self.path.name} is damaged at byte {at}")
        pos = 0
        while pos < length:
            n, m = ENTRY.unpack_from(data, pos)
            pos += ENTRY.size
            key = data[pos:pos + n]
            pos += n
            if m == DELETED:
                yield key, None
            else:
                yield key, data[pos:pos + m]
                pos += m

    def find(self, key):
        """(True, its value or None for a delete), or (False, None). Reads one block."""
        for k, v in self._block(bisect_right(self.starts, key) - 1):
            if k == key:
                return True, v
        return False, None

    def entries(self, start=None):
        i = 0 if start is None else max(0, bisect_right(self.starts, start) - 1)
        for n in range(i, len(self.blocks)):
            for k, v in self._block(n):
                if start is None or k >= start:
                    yield k, v

    def close(self):
        self.file.close()

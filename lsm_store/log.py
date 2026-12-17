import os
import struct
from zlib import crc32

from .files import StoreError

# Payload length, payload checksum, and a checksum of those two. Without the last one a
# damaged length would look just like a record that was cut short, and hide all that follows.
HEADER = struct.Struct("<III")
BODY = struct.Struct("<BI")  # 1 for a put or 0 for a delete, then the key's length


class Log:
    def __init__(self, path, sync=True):
        self.path, self.sync = path, sync
        self.file = open(path, "ab", buffering=0)
        self.size = os.path.getsize(path)

    def append(self, key, value):
        payload = BODY.pack(value is not None, len(key)) + key + (value or b"")
        start = struct.pack("<II", len(payload), crc32(payload))
        record = start + struct.pack("<I", crc32(start)) + payload
        try:
            if self.file.write(record) != len(record):
                raise OSError(f"could not write the whole record to {self.path}")
            if self.sync:
                os.fsync(self.file.fileno())
        except OSError:
            self.file.truncate(self.size)  # half a record must not end up in the middle of the log
            raise
        self.size += len(record)

    def close(self):
        self.file.close()


def replay(path):
    """Every whole record in the log, and how many bytes they take up."""
    data, at, entries = path.read_bytes(), 0, []
    while len(data) - at >= HEADER.size:
        length, check, header_check = HEADER.unpack_from(data, at)
        if crc32(data[at:at + 8]) != header_check:
            if not any(data[at + HEADER.size:]):
                break  # the last record: the file had grown but the bytes never arrived
            raise StoreError(f"{path.name} is damaged at byte {at}")
        payload = data[at + HEADER.size:at + HEADER.size + length]
        end = at + HEADER.size + length
        if crc32(payload) != check:
            if end >= len(data):
                break  # the last record, cut short
            raise StoreError(f"{path.name} is damaged at byte {at}")
        put, n = BODY.unpack_from(payload)
        key, value = payload[BODY.size:BODY.size + n], payload[BODY.size + n:]
        entries.append((key, value if put else None))
        at = end
    return entries, at

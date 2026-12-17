import heapq
import json
import os
import re
from pathlib import Path

from .files import StoreError, lock, remove, replace, sync_dir, write_synced
from .log import Log, replay
from .table import Table, entry_size

NAME = re.compile(r"(\d+)\.(log|sst)")


def as_bytes(x):
    if isinstance(x, str):
        return x.encode()
    if isinstance(x, (bytes, bytearray)):
        return bytes(x)
    raise TypeError(f"keys and values are bytes or str, not {type(x).__name__}")


def merged(sources):
    """Every entry of several sorted sources in key order, as (key, which source, value).

    Sources are given newest first, so the first of several entries for a key is the one that counts."""
    def tag(i, source):
        return ((key, i, value) for key, value in source)
    return heapq.merge(*(tag(i, s) for i, s in enumerate(sources)))


def newest(sources):
    last = None
    for key, _, value in merged(sources):
        if key != last:
            yield key, value
            last = key


class Store:
    # The sizes are kept in the manifest, so a store keeps its shape unless it is told a new one.
    def __init__(self, path, memtable_bytes=None, l0_files=None, growth=None, sync=True, create=True):
        self.path, self.sync = Path(path), sync
        self.memtable_bytes, self.l0_files, self.growth = memtable_bytes, l0_files, growth
        if not create and not (self.path / "MANIFEST").exists():
            raise StoreError(f"there is no store at {self.path}")
        self.path.mkdir(parents=True, exist_ok=True)
        self.levels, self.log, self.writes = [[]], None, 0
        self.lock = lock(self.path / "LOCK")
        try:
            self._open()
        except BaseException:
            self.close()
            raise

    def _open(self):
        ours = {p for p in self.path.iterdir() if NAME.fullmatch(p.name)}
        manifest = self.path / "MANIFEST"
        if not manifest.exists():
            # Either a new store, or one that stopped before its first manifest. Anything more
            # than an empty log means the manifest has been lost, and guessing would lose data.
            if any(p.stat().st_size for p in ours):
                raise StoreError(f"{self.path} has data files but no MANIFEST")
            self.next_number, self.bytes_in, self.bytes_out = 1, 0, 0
            self._settle({"memtable_bytes": 1 << 20, "l0_files": 4, "growth": 10})
            number = self._number()
            write_synced(self._file(number, "log"), b"")
            self._commit([[]], number)
        try:
            state = json.loads(manifest.read_text())
            self._settle(state)
            self.next_number, self.log_number = state["next"], state["log"]
            self.bytes_in, self.bytes_out = state["bytes_in"], state["bytes_out"]
            for n, numbers in enumerate(state["levels"]):
                if n:
                    self.levels.append([])
                for number in numbers:
                    self.levels[n].append(Table(self._file(number, "sst"), number))
            path = self._file(self.log_number, "log")
            entries, good = replay(path)
        except (ValueError, KeyError) as e:
            raise StoreError(f"MANIFEST cannot be read: {e}") from None
        except FileNotFoundError as e:
            raise StoreError(f"{Path(e.filename).name} is in the MANIFEST but not on disk") from None

        if good < path.stat().st_size:
            with open(path, "r+b") as f:
                f.truncate(good)
                os.fsync(f.fileno())
        self.log = Log(path, self.sync)
        self.mem, self.mem_bytes = {}, 0
        for key, value in entries:
            self._remember(key, value)

        # Left over from a flush or a merge that did not finish, or that did not get to tidy up.
        used = {path, *(t.path for level in self.levels for t in level)}
        for p in [*(ours - used), self.path / "MANIFEST.new"]:
            remove(p)

    def _settle(self, sizes):
        for name in ("memtable_bytes", "l0_files", "growth"):
            if getattr(self, name) is None:
                setattr(self, name, sizes[name])
        if self.memtable_bytes < 1 or self.l0_files < 1 or self.growth < 2:
            raise StoreError("memtable_bytes and l0_files must be at least 1, and growth at least 2")

    def _file(self, number, kind):
        return self.path / f"{number:06}.{kind}"

    def _number(self):
        self.next_number += 1
        return self.next_number - 1

    def limit(self, level):
        """How many bytes of entries a level below 0 may hold before a file moves down from it."""
        return self.memtable_bytes * self.growth ** level

    # ---------- reading and writing ----------

    def put(self, key, value):
        self._write(as_bytes(key), as_bytes(value))

    def delete(self, key):
        self._write(as_bytes(key), None)

    def _write(self, key, value):
        self._check_open()
        self.log.append(key, value)
        self._remember(key, value)
        if self.mem_bytes >= self.memtable_bytes:
            self.flush()

    def _remember(self, key, value):
        # An overwrite is counted as well, or rewriting one key would grow the log for ever.
        self.mem[key] = value
        self.mem_bytes += entry_size(key, value)
        self.bytes_in += entry_size(key, value)
        self.writes += 1

    def get(self, key, default=None):
        value = self.trace(key)[0]
        return default if value is None else value

    def trace(self, key):
        """The value, and the path the read took: [(level or None for memory, table, what happened)]."""
        self._check_open()
        key, path = as_bytes(key), []
        if key in self.mem:
            value = self.mem[key]
            return value, [(None, None, "deleted" if value is None else "found")]
        path.append((None, None, "not here"))
        for n, level in enumerate(self.levels):
            for t in level:
                if not t.covers(key):
                    path.append((n, t, "out of range"))
                elif not t.may_hold(key):
                    path.append((n, t, "filter says no"))
                else:
                    here, value = t.find(key)
                    path.append((n, t, "read, not here" if not here else "deleted" if value is None else "found"))
                    if here:
                        return value, path
        return None, path

    def scan(self, start=None, end=None):
        """Every (key, value) from start up to but not including end, in key order."""
        self._check_open()
        start, end = (None if x is None else as_bytes(x) for x in (start, end))
        return self._scan(start, end, self.writes)

    def _scan(self, start, end, writes):
        def check():
            # A write may have merged away the files being read, so stop rather than skip things.
            if self.writes != writes:
                raise StoreError("the store changed during a scan")

        check()
        memory = sorted((k, v) for k, v in self.mem.items() if start is None or k >= start)
        for key, value in newest([memory, *(t.entries(start) for level in self.levels for t in level if start is None or t.last >= start)]):
            if end is not None and key >= end:
                return
            if value is not None:
                yield key, value
                check()

    # ---------- flushing and merging ----------

    def flush(self):
        """Write the memtable to a file, then do whatever merging that makes due. The caller waits for all of it."""
        self._check_open()
        self._flush()
        while due := self._due():
            level, upper, lower = due
            self._merge(level + 1, [*upper, *lower])

    def _flush(self):
        """Write the memtable out as a new file in level 0 and start an empty log."""
        if not self.mem:
            return
        number = self._number()
        table, log = Table.write(self._file(number, "sst"), number, sorted(self.mem.items())), None
        try:
            number = self._number()
            write_synced(self._file(number, "log"), b"")
            log = Log(self._file(number, "log"), self.sync)
            self._commit([[table, *self.levels[0]], *self.levels[1:]], number, [table])
        except BaseException:
            for f in (table, log):
                if f:
                    f.close()
            raise
        old, self.log = self.log, log
        old.close()
        remove(old.path)
        self.mem, self.mem_bytes = {}, 0

    def _due(self):
        """The next merge: (level, files from it, files they overlap one level down), or None.

        Level 0 goes when it has too many files, all of it at once, since its files overlap. A deeper
        level goes when it is too big, oldest file first, which works its way round the keys in turn."""
        if len(self.levels[0]) >= self.l0_files:
            n, upper = 0, self.levels[0]
        else:
            n = next((n for n in range(1, len(self.levels)) if sum(t.data_bytes for t in self.levels[n]) > self.limit(n)), None)
            if n is None:
                return None
            upper = [min(self.levels[n], key=lambda t: t.number)]
        low, high = min(t.first for t in upper), max(t.last for t in upper)
        below = self.levels[n + 1] if n + 1 < len(self.levels) else []
        return n, upper, [t for t in below if t.first <= high and t.last >= low]

    def _merge(self, level, tables):
        """Merge tables, newest first, into new files in a level."""
        # A delete has done its job once nothing below can hold an older value for it to hide.
        # Levels above only hold newer entries, so they do not matter.
        deeper = [t for below in self.levels[level + 1:] for t in below if t not in tables]
        made, chunk, size = [], [], 0

        def finish():
            number = self._number()
            made.append(Table.write(self._file(number, "sst"), number, chunk))

        try:
            for key, value in newest([t.entries() for t in tables]):
                if value is None and not any(t.covers(key) for t in deeper):
                    continue
                chunk.append((key, value))
                size += entry_size(key, value)
                if size >= self.memtable_bytes:
                    finish()
                    chunk, size = [], 0
            if chunk:
                finish()
            levels = [[t for t in old if t not in tables] for old in self.levels]
            levels += [[] for _ in range(level + 1 - len(levels))]
            levels[level] = sorted(levels[level] + made, key=lambda t: t.first)
            self._commit(levels, self.log_number, made)
        except BaseException:
            for t in made:
                t.close()
            raise
        for t in tables:
            t.close()  # Windows will not delete an open file
            remove(t.path)

    def compact(self):
        """Merge everything into one level, leaving one entry per live key."""
        self._check_open()
        self._flush()
        tables = [t for level in self.levels for t in level]
        total, level = sum(t.data_bytes for t in tables), 1
        while self.limit(level) < total:
            level += 1
        if tables:
            self.writes += 1
            self._merge(level, tables)

    def _commit(self, levels, log_number, made=()):
        """Make a new set of files the store's state. This is the one moment it changes on disk."""
        while len(levels) > 1 and not levels[-1]:
            levels.pop()
        bytes_out = self.bytes_out + sum(t.data_bytes for t in made)
        state = {"levels": [[t.number for t in level] for level in levels], "log": log_number, "next": self.next_number,
                 "bytes_in": self.bytes_in, "bytes_out": bytes_out,
                 "memtable_bytes": self.memtable_bytes, "l0_files": self.l0_files, "growth": self.growth}
        fresh = self.path / "MANIFEST.new"
        write_synced(fresh, json.dumps(state).encode())
        sync_dir(self.path)
        replace(fresh, self.path / "MANIFEST")
        sync_dir(self.path)
        self.levels, self.log_number, self.bytes_out = levels, log_number, bytes_out

    # ---------- the rest ----------

    def stats(self):
        """Files, bytes and what the entries are worth, for memory and each level. Reads every entry."""
        self._check_open()
        places = [{"level": None, "files": 0, "file_bytes": 0, "bytes": self.mem_bytes, "limit": self.memtable_bytes}]
        sources, owner = [sorted(self.mem.items())], [places[0]]
        for n, level in enumerate(self.levels):
            places.append({"level": n, "files": len(level), "file_bytes": sum(t.size for t in level),
                           "bytes": sum(t.data_bytes for t in level), "limit": self.limit(n) if n else None})
            sources += [t.entries() for t in level]
            owner += [places[-1]] * len(level)
        for p in places:
            p.update(live=0, overwritten=0, deletes=0)
        last = None
        for key, i, value in merged(sources):
            owner[i]["deletes" if value is None else "live" if key != last else "overwritten"] += 1
            last = key
        return {"places": places, "bytes_in": self.bytes_in, "bytes_out": self.bytes_out,
                "write_amplification": self.bytes_out / self.bytes_in if self.bytes_in else 0.0}

    def _check_open(self):
        if self.lock is None:
            raise StoreError("the store is closed")

    def close(self):
        # Nothing is flushed: what is in memory is in the log too, and comes back from there.
        if self.lock is None:
            return
        for f in [*(t for level in self.levels for t in level), self.log, self.lock]:
            if f is not None:
                f.close()
        self.lock = None
        self.writes += 1  # so that a scan left half way says why it cannot go on

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

# lsm-store

A tiny key-value store in Python, built as a log-structured merge tree: the design under many
write-heavy databases. Keys and values are bytes, it all lives in one folder, and the code is
short enough to read in one sitting. It is something to read and play with, not somewhere to keep
data you care about.

## Use it

Needs Python 3.11 or newer and nothing else. From a copy of this repo:

```
pip install .
```

Or skip the install and run it from the repo folder as `python -m lsm_store`.

```python
from lsm_store import Store

with Store("mydata") as db:
    db.put("city", "Porto")        # str is stored as UTF-8
    db.put(b"\x00raw", b"\xff")
    db.get("city")                 # b"Porto", or None if it is not there
    db.delete("city")
    for key, value in db.scan("a", "n"):   # from a, up to but not including n
        ...
```

The same from the command line: `put`, `get`, `delete`, `scan`, `stats` and `compact`, each
followed by the folder.

`examples/fill.py` makes a store of made-up sensor readings with a very small memtable, so that
20,000 writes are enough to build three levels:

```
$ python examples/fill.py
$ lsm-store stats examples/demo-store
         files  entries  live  overwritten  deletes  bytes  limit
memory       0      134   110            0       24   3256   4096
level 0      2      326   276           17       33   7952      -
level 1      4      529   451           73        5  13195  16384
level 2     15     2204  1841          363        0  55100  65536

2678 live entries, 515 dead
487718 bytes of entries written by you, 2638854 by flushes and merges: write amplification 5.41
```

`get --path` says where a read looked:

```
$ lsm-store get examples/demo-store sensor-0999 --path
memory: not here
level 0, 000832.sst: read, not here
level 0, 000830.sst: filter says no
level 1: 4 out of range
level 2: 5 out of range
level 2, 000820.sst: found
21.4 C
```

The first file there was a false alarm: its filter said the key might be in it, and it was not.

## How it works

A write goes to the end of a log file, then into a dict in memory (the memtable). When 1 MiB has
gone in, the dict is sorted and written out as a file in level 0, and a new log is started. Files
are never changed after that. A delete is an entry too, a tombstone, because the value it
deletes may be sitting in an older file.

Each file holds its entries in blocks of 16. After them come an index with the first key of each
block, and a Bloom filter. Both stay in memory, so a read costs at most one block per file. A read
looks in memory, then in the files from newest to oldest, and skips a file if the key is
outside its range or its filter says no.

Files are merged by level:

- Level 0 is whatever has been flushed, so its files overlap. At four files, all of them are
  merged with the files they overlap in level 1.
- From level 1 down, the files in a level never overlap, and each level may hold ten times as
  much as the one above. When one is over its limit, its oldest file is merged into the next.
- A merge keeps the newest entry for each key. It drops a tombstone only if no file further down
  covers that key, since otherwise an old value could come back.

I picked levels over size tiers (merging files of similar size) because a read then touches at
most one file in each level below 0, and little space goes to dead entries. The price is
rewriting data more often, and the write amplification in `stats` is that price: bytes of entries
written by flushes and merges, over bytes of entries written by you. It leaves out the log,
the indexes and the filters.

**Merging happens in the foreground.** There are no threads. The write that fills the memtable
waits for the flush and for every merge that follows from it, so most writes are quick and a few
are slow.

### When it crashes

- The log is replayed on the next open. Each record has a checksum, and its header has one of its own.
- A last record that was cut short is dropped without fuss. Its `put` never returned.
- Damage anywhere earlier in the log is an error that names the byte. Nothing is thrown away.
- A file called `MANIFEST` lists the files that make up the store. A flush or a merge writes its
  new files first and then swaps in a new manifest with a rename, so a crash leaves the old
  state or the new one. Files that no manifest mentions are removed on the next open.

`Store(path, sync=False)` skips the fsync after each write. A crash of the program still loses
nothing, but a power cut can lose the last writes.

The sizes can be set when a store is opened (`memtable_bytes`, `l0_files`, `growth`), and it
remembers them.

## Limits

- One process at a time, held by a lock file, and not safe to share between threads.
- No transactions, no snapshots and no compression.
- If you write while a scan is running, the scan stops with an error. Wrap it in `list()` first.
- Damage to the very last log record cannot be told from a record that was cut short, so it is
  dropped.
- A `put` that fails because the disk filled up during a flush has still been logged, so its
  value is there.
- The crash tests stop at each step and copy the folder. I have not pulled the plug on a real machine.
- It is plain Python. I have not compared its speed with anything.

## Tests

```
python -m unittest discover -s tests
```

They take about half a minute. The log is cut at every byte of its last record. A flush and
several merges are stopped before and after each thing they do to the disk, and halfway through
each file, and the store has to open with nothing lost and nothing left over. The longest one runs
18,000 random puts, deletes, reads, scans, reopenings and compactions against a plain dict.

## Licence

MIT

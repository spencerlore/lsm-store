import contextlib
import io
import os
import random
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from lsm_store import Store, StoreError, files, store, table
from lsm_store.__main__ import main


class Case(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.path = self.tmp / "db"

    def open(self, path=None, **kw):
        db = Store(path or self.path, **{"sync": False, **kw})
        self.addCleanup(db.close)
        return db

    def check_shape(self, db):
        """Below level 0 the files of a level are in order and never overlap, and nothing is left lying about."""
        for level in db.levels[1:]:
            for a, b in zip(level, level[1:]):
                self.assertLess(a.last, b.first)
        used = {t.path.name for level in db.levels for t in level} | {db.log.path.name, "MANIFEST", "LOCK"}
        self.assertEqual({p.name for p in db.path.iterdir()}, used)


class ReadingAndWriting(Case):
    def test_put_get_delete(self):
        with self.open() as db:
            db.put("a", "1")
            db.put(b"b", b"\x00\xff")
            db.put("a", "2")
            db.put("empty", "")
            self.assertEqual((db.get("a"), db.get(b"b"), db.get("empty"), db.get("c")), (b"2", b"\x00\xff", b"", None))
            db.delete("a")
            db.delete("never there")
            self.assertEqual(db.get("a", b"gone"), b"gone")
            self.assertEqual(list(db.scan()), [(b"b", b"\x00\xff"), (b"empty", b"")])

    def test_only_bytes_and_str(self):
        with self.open() as db, self.assertRaises(TypeError):
            db.put("a", 1)

    def test_everything_is_there_after_reopening(self):
        with self.open() as db:
            db.put("a", "1")
            db.flush()
            db.put("b", "2")
        with self.open() as db:
            self.assertEqual(list(db.scan()), [(b"a", b"1"), (b"b", b"2")])

    def test_a_closed_store_says_so(self):
        db = self.open()
        db.close()
        for call in (lambda: db.get("a"), lambda: db.put("a", "1"), db.scan, db.flush, db.compact):
            with self.assertRaisesRegex(StoreError, "closed"):
                call()

    def test_two_at_once_is_refused(self):
        with self.open():
            with self.assertRaisesRegex(StoreError, "open somewhere else"):
                Store(self.path)
        self.open()

    def test_a_tombstone_hides_older_files(self):
        with self.open(l0_files=10) as db:
            db.put("a", "1"), db.put("b", "1")
            db.flush()
            db.delete("a")
            db.flush()
            self.assertIsNone(db.get("a"))
            self.assertEqual(list(db.scan()), [(b"b", b"1")])
            db.put("a", "2")
            self.assertEqual(db.get("a"), b"2")
            self.assertEqual(list(db.scan()), [(b"a", b"2"), (b"b", b"1")])

    def test_scan_merges_memory_and_files(self):
        with self.open(l0_files=10) as db:
            for round in range(3):
                for i in range(round, 60, round + 1):
                    db.put(f"k{i:02}", f"round {round}")
                if round < 2:
                    db.flush()
            want = {f"k{i:02}".encode(): f"round {max(r for r in range(3) if i >= r and (i - r) % (r + 1) == 0)}".encode() for i in range(60)}
            self.assertEqual(dict(db.scan()), want)
            self.assertEqual([k for k, _ in db.scan("k07", "k10")], [b"k07", b"k08", b"k09"])
            self.assertEqual([k for k, _ in db.scan("k075", "k09")], [b"k08"])
            self.assertEqual(list(db.scan("k50", "k40")), [])
            self.assertEqual([k for k, _ in db.scan(end="k02")], [b"k00", b"k01"])

    def test_writing_during_a_scan_stops_it(self):
        with self.open() as db:
            db.put("a", "1"), db.put("b", "2")
            with self.assertRaisesRegex(StoreError, "changed during a scan"):
                for key, _ in db.scan():
                    db.delete(key)
            for key, _ in list(db.scan()):
                db.delete(key)
            self.assertEqual(list(db.scan()), [])


class Files(Case):
    def test_a_table_holds_what_it_was_given(self):
        rng = random.Random(1)
        for n in (1, 2, 15, 16, 17, 400):
            keys = sorted({rng.randbytes(rng.randrange(0, 12)) for _ in range(n)})
            entries = [(k, None if rng.random() < 0.2 else rng.randbytes(rng.randrange(0, 30))) for k in keys]
            t = table.Table.write(self.tmp / "t", 1, entries)
            self.addCleanup(t.close)
            self.assertEqual(list(t.entries()), entries)
            self.assertEqual((t.first, t.last, t.count), (keys[0], keys[-1], len(keys)))
            for k, v in entries:
                self.assertTrue(t.may_hold(k))
                self.assertEqual(t.find(k), (True, v))
                self.assertEqual(list(t.entries(k)), [e for e in entries if e[0] >= k])
            t.close()

    def test_the_filter_lets_about_one_in_a_hundred_past(self):
        t = table.Table.write(self.tmp / "t", 1, [(f"k{i:05}".encode(), b"") for i in range(5000)])
        self.addCleanup(t.close)
        wrong = sum(t.may_hold(f"x{i}".encode()) for i in range(20_000)) / 20_000
        self.assertLess(wrong, 0.015)

    def test_damage_is_reported_and_not_returned(self):
        entries = [(f"k{i:03}".encode(), b"value %d" % i) for i in range(40)]
        good = table.build(entries)
        for at in range(len(good)):
            bad = bytearray(good)
            bad[at] ^= 0x10
            (self.tmp / "t").write_bytes(bad)
            with self.assertRaises(StoreError, msg=f"byte {at}"):
                t = table.Table(self.tmp / "t", 1)
                try:
                    list(t.entries())
                finally:
                    t.close()


class Compaction(Case):
    def test_level_0_is_merged_down_when_it_has_enough_files(self):
        with self.open(l0_files=3) as db:
            for n in range(2):
                db.put("a", str(n)), db.put(f"b{n}", "x")
                db.flush()
            self.assertEqual([len(level) for level in db.levels], [2])
            self.assertIsNone(db._due())
            db.put("a", "2")
            db.flush()
            self.assertEqual(db.levels[0], [])
            self.assertEqual(dict(db.scan()), {b"a": b"2", b"b0": b"x", b"b1": b"x"})
            self.assertEqual(sum(t.count for t in db.levels[1]), 3)  # the two old values of a are gone
            self.check_shape(db)

    def test_a_level_that_is_too_big_spills_into_the_next(self):
        with self.open(memtable_bytes=200, l0_files=2, growth=2) as db:
            for i in range(400):
                db.put(f"k{i * 37 % 400:03}", f"v{i}")
                self.check_shape(db)
                for n, level in enumerate(db.levels[1:], 1):
                    self.assertLessEqual(sum(t.data_bytes for t in level), db.limit(n))
            self.assertGreaterEqual(len(db.levels), 4)
            self.assertEqual(len(list(db.scan())), 400)

    def test_a_tombstone_is_kept_while_something_below_could_need_it(self):
        with self.open() as db:
            db.put("m", "old"), db.put("z", "old")
            db.flush()
            db._merge(2, db.levels[0])
            db.delete("m"), db.delete("a")
            db.flush()
            db._merge(1, db.levels[0])
            # m could still be in level 2 so its delete stays; nothing below covers a
            self.assertEqual(list(db.levels[1][0].entries()), [(b"m", None)])
            self.assertIsNone(db.get("m"))
            db._merge(2, [*db.levels[1], *db.levels[2]])
            self.assertEqual([list(t.entries()) for level in db.levels for t in level], [[(b"z", b"old")]])
            self.assertIsNone(db.get("m"))

    def test_compact_leaves_one_entry_per_live_key(self):
        with self.open(memtable_bytes=300, l0_files=2, growth=2) as db:
            for i in range(600):
                db.put(f"k{i % 90}", str(i)) if i % 7 else db.delete(f"k{i % 90}")
            want = dict(db.scan())
            db.compact()
            self.assertEqual(dict(db.scan()), want)
            s = db.stats()
            self.assertEqual(sum(p["live"] for p in s["places"]), len(want))
            self.assertEqual(sum(p["overwritten"] + p["deletes"] for p in s["places"]), 0)
            self.assertEqual(sum(1 for level in db.levels if level), 1)
            self.check_shape(db)

    def test_compacting_away_the_last_key_leaves_no_files(self):
        with self.open() as db:
            db.compact()
            db.put("a", "1")
            db.flush()
            db.delete("a")
            db.compact()
            self.assertEqual(db.levels, [[]])
            self.check_shape(db)

    def test_stats(self):
        with self.open(l0_files=10) as db:
            db.put("a", "1"), db.put("b", "1"), db.put("c", "1")
            db.flush()
            db.put("a", "2"), db.delete("b"), db.put("d", "1")
            db.flush()
            db.delete("a")
            s = db.stats()
            self.assertEqual([(p["live"], p["overwritten"], p["deletes"]) for p in s["places"]], [(0, 0, 1), (2, 3, 1)])
            # 8 bytes for the lengths, 1 for the key, 1 for the value
            self.assertEqual((s["bytes_in"], s["bytes_out"]), (5 * 10 + 2 * 9, 5 * 10 + 9))
        with self.open() as db:
            self.assertEqual(db.stats(), s)

    def test_reads_skip_files_that_cannot_help(self):
        with self.open(l0_files=10) as db:
            db.put("a", "1"), db.put("m", "1")
            db.flush()
            db.put("n", "1"), db.put("z", "1")
            db.flush()
            db.put("b", "1"), db.delete("c"), db.put("y", "1")
            db.flush()
            path = lambda k: [what for _, _, what in db.trace(k)[1]]  # noqa: E731
            self.assertEqual(path("a"), ["not here", "out of range", "out of range", "found"])
            self.assertEqual(path("n"), ["not here", "filter says no", "found"])
            self.assertEqual(path("c"), ["not here", "deleted"])
            self.assertEqual(path("zz"), ["not here"] + ["out of range"] * 3)


def crash_points(db, work):
    """Run work, and copy the folder before and after each thing it does to the disk, and halfway through each file."""
    copies = []

    def copy():
        to = db.path.parent / f"crash-{len(copies)}"
        shutil.copytree(db.path, to, ignore=shutil.ignore_patterns("LOCK"))
        copies.append(to)

    def around(real):
        def run(*args):
            copy()
            result = real(*args)
            copy()
            return result
        return run

    def write(path, data):
        for part in (0, len(data) // 2):
            Path(path).write_bytes(data[:part])
            copy()
        files.write_synced(path, data)
        copy()

    with (mock.patch.object(store, "write_synced", write), mock.patch.object(table, "write_synced", write),
          mock.patch.object(store, "replace", around(files.replace)), mock.patch.object(store, "remove", around(files.remove))):
        work()
    return copies


class Crashes(Case):
    def survives(self, copies, want):
        for copy in copies:
            with self.subTest(copy.name):
                with self.open(copy) as db:
                    self.assertEqual(dict(db.scan()), want)
                    self.check_shape(db)
                    db.put("after", "ok")
                    db.compact()
                with self.open(copy) as db:
                    self.assertEqual(dict(db.scan()), {**want, b"after": b"ok"})

    def test_a_log_cut_anywhere_in_its_last_record(self):
        with self.open() as db:
            db.put("a", "1"), db.delete("a"), db.put("b", "2")
            before = db.log.size
            db.put("last", "a longer value")
            name, after = db.log.path.name, db.log.size
        for cut in range(before, after + 1):
            for filler in {b"", b"\0" * (after - cut)}:  # cut short, or grown with the bytes never written
                copy = self.tmp / f"cut-{cut}-{len(filler)}"
                shutil.copytree(self.path, copy)
                data = (copy / name).read_bytes()
                (copy / name).write_bytes(data[:cut] + filler)
                self.survives([copy], {b"b": b"2", b"last": b"a longer value"} if cut == after else {b"b": b"2"})

    def test_damage_in_the_middle_of_the_log_is_reported(self):
        with self.open() as db:
            db.put("a", "1")
            start = db.log.size
            db.put("b", "2")
            end = db.log.size
            db.put("c", "3")
            log = db.log.path
        good = log.read_bytes()
        for at in range(start, end):
            for flip in (0x01, 0x80):
                bad = bytearray(good)
                bad[at] ^= flip
                log.write_bytes(bad)
                with self.assertRaisesRegex(StoreError, f"damaged at byte {start}"):
                    Store(self.path)
                self.assertEqual(log.read_bytes(), bad)  # and nothing is thrown away

    def test_crash_at_every_step_of_a_flush(self):
        db = self.open(l0_files=10)
        db.put("a", "1"), db.put("b", "1")
        db.flush()
        db.put("a", "2"), db.delete("b"), db.put("c", "1")
        copies = crash_points(db, db.flush)
        self.assertGreaterEqual(len(copies), 12)
        self.survives(copies, {b"a": b"2", b"c": b"1"})

    def test_crash_at_every_step_of_a_write_that_flushes_and_merges(self):
        db = self.open(memtable_bytes=200, l0_files=2, growth=2)
        rng, want = random.Random(4), {}
        for n in range(90):
            key, value = f"k{rng.randrange(40)}".encode(), f"v{n}".encode()
            db.put(key, value)
            want[key] = value
        merges = 0
        while merges < 3:
            key = f"k{rng.randrange(40)}".encode()
            want.pop(key, None)
            shape = db.levels
            copies = crash_points(db, lambda: db.delete(key))
            if len(db.levels[0]) < len(shape[0]):
                merges += 1
                self.assertGreater(len(copies), 25)
                self.survives(copies, want)
            for c in copies:
                shutil.rmtree(c)

    def test_crash_while_making_a_store(self):
        made = []
        self.path.mkdir()
        fake = mock.Mock(path=self.path)
        copies = crash_points(fake, lambda: made.append(self.open()))
        self.survives(copies, {})

    def test_a_full_disk_leaves_the_store_usable(self):
        def flaky(real, at):
            calls = iter(range(10_000))

            def run(*args):
                if next(calls) == at:
                    raise OSError("no space left")
                return real(*args)
            return run
        for at in range(8):
            for name in ("write", "replace"):
                with self.open(self.tmp / f"{name}-{at}", l0_files=2) as db:
                    db.put("a", "1"), db.put("b", "1")
                    db.flush()
                    db.memtable_bytes = 1
                    write = flaky(files.write_synced, at if name == "write" else -1)
                    replace = flaky(files.replace, at if name == "replace" else -1)
                    with (mock.patch.object(store, "write_synced", write), mock.patch.object(table, "write_synced", write),
                          mock.patch.object(store, "replace", replace), contextlib.suppress(OSError)):
                        db.put("a", "2")
                    want = {b"a": b"2", b"b": b"1"}
                    self.assertEqual(dict(db.scan()), want)
                    db.put("c", "3")
                    self.assertEqual(dict(db.scan()), {**want, b"c": b"3"})
                with self.open(self.tmp / f"{name}-{at}") as db:
                    self.assertEqual(dict(db.scan()), {**want, b"c": b"3"})
                    self.check_shape(db)

    def test_half_a_log_record_is_taken_back(self):
        with self.open() as db:
            db.put("a", "1")
            real = db.log.file

            class Short:
                def write(self, data):
                    return real.write(data[:7])

                def __getattr__(self, name):
                    return getattr(real, name)
            db.log.file = Short()
            with self.assertRaises(OSError):
                db.put("b", "2")
            db.log.file = real
            self.assertIsNone(db.get("b"))
            db.put("c", "3")
        with self.open() as db:
            self.assertEqual(dict(db.scan()), {b"a": b"1", b"c": b"3"})

    def test_missing_files_are_reported(self):
        with self.open() as db:
            db.put("a", "1")
            db.flush()
            name = db.levels[0][0].path.name
        (self.path / name).rename(self.tmp / name)
        with self.assertRaisesRegex(StoreError, f"{name} is in the MANIFEST but not on disk"):
            Store(self.path)
        (self.tmp / name).rename(self.path / name)
        (self.path / "MANIFEST").unlink()
        with self.assertRaisesRegex(StoreError, "no MANIFEST"):
            Store(self.path)
        self.assertTrue((self.path / name).exists())


class AgainstADict(Case):
    @mock.patch.object(os, "fsync", lambda fd: None)  # thousands of tiny files, and no crash to be safe from
    def test_a_long_random_mix_agrees_with_a_dict(self):
        for seed in range(6):
            rng, model = random.Random(seed), {}
            sizes = {"memtable_bytes": rng.choice([120, 250, 700]), "l0_files": rng.choice([1, 2, 4]), "growth": rng.choice([2, 4])}
            path = self.tmp / str(seed)
            db = self.open(path, **sizes)
            key = lambda: (b"k%d" % rng.randrange(150)) if rng.random() < 0.95 else rng.randbytes(rng.randrange(4))  # noqa: E731
            for _ in range(3000):
                what = rng.random()
                if what < 0.50:
                    k, v = key(), rng.randbytes(rng.randrange(12))
                    db.put(k, v)
                    model[k] = v
                elif what < 0.70:
                    k = key()
                    db.delete(k)
                    model.pop(k, None)
                elif what < 0.95:
                    k = key()
                    self.assertEqual(db.get(k), model.get(k))
                elif what < 0.98:
                    a, b = rng.choice([None, key()]), rng.choice([None, key()])
                    want = sorted((k, v) for k, v in model.items() if (a is None or k >= a) and (b is None or k < b))
                    self.assertEqual(list(db.scan(a, b)), want)
                elif what < 0.995:
                    db.close()
                    db = self.open(path)
                else:
                    db.compact()
            self.assertEqual(dict(db.scan()), model)
            self.assertEqual(sum(p["live"] for p in db.stats()["places"]), len(model))
            self.assertEqual((db.memtable_bytes, db.l0_files, db.growth), tuple(sizes.values()))
            self.check_shape(db)
            db.close()


class CommandLine(Case):
    def run_it(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = main([args[0], str(self.path), *args[1:]])
        return code, out.getvalue(), err.getvalue()

    def test_the_commands(self):
        self.assertEqual(self.run_it("put", "b", "two"), (0, "", ""))
        self.run_it("put", "a", "one"), self.run_it("put", "c", "three")
        self.assertEqual(self.run_it("get", "b"), (0, "two\n", ""))
        self.assertEqual(self.run_it("delete", "b")[0], 0)
        self.assertEqual(self.run_it("get", "b", "--path"), (1, "", "memory: deleted\nlsm-store: no such key: b\n"))
        self.assertEqual(self.run_it("scan"), (0, "a\tone\nc\tthree\n", ""))
        self.assertEqual(self.run_it("scan", "--start", "b"), (0, "c\tthree\n", ""))
        self.assertIn("2 live entries, 1 dead", self.run_it("stats")[1])
        self.assertIn("2 live entries, 0 dead", self.run_it("compact")[1])
        self.assertIn("level 1, 000004.sst: found", self.run_it("get", "a", "--path")[2])

    def test_only_put_makes_a_store(self):
        for args in (("get", "a"), ("delete", "a"), ("scan",), ("stats",), ("compact",)):
            code, _, err = self.run_it(*args)
            self.assertEqual(code, 2)
            self.assertIn("there is no store at", err)
            self.assertFalse(self.path.exists())


if __name__ == "__main__":
    unittest.main()

import argparse
import sys
from itertools import groupby

from .files import StoreError
from .store import Store


def text(b):
    return b.decode("utf-8", "backslashreplace")


def table(rows):
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    return "\n".join("  ".join([r[0].ljust(widths[0]), *(v.rjust(w) for v, w in zip(r[1:], widths[1:]))]) for r in rows)


def show_stats(s):
    rows = [["", "files", "entries", "live", "overwritten", "deletes", "bytes", "limit"]]
    for p in s["places"]:
        name = "memory" if p["level"] is None else f"level {p['level']}"
        counts = [p["files"], p["live"] + p["overwritten"] + p["deletes"], p["live"], p["overwritten"], p["deletes"], p["bytes"]]
        rows.append([name, *map(str, counts), "-" if p["limit"] is None else str(p["limit"])])
    live = sum(p["live"] for p in s["places"])
    dead = sum(p["overwritten"] + p["deletes"] for p in s["places"])
    return (f"{table(rows)}\n\n{live} live entries, {dead} dead\n{s['bytes_in']} bytes of entries written by you, {s['bytes_out']} by "
            f"flushes and merges: write amplification {s['write_amplification']:.2f}")


def show_path(path):
    lines = []
    for (level, skipped), steps in groupby(path, key=lambda step: (step[0], step[2] == "out of range")):
        steps = list(steps)
        if skipped:
            lines.append(f"level {level}: {len(steps)} out of range")
        else:
            lines += [f"{'memory' if t is None else f'level {level}, {t.path.name}'}: {what}" for _, t, what in steps]
    return "\n".join(lines)


def main(argv=None):
    p = argparse.ArgumentParser(prog="lsm-store", description="A tiny key-value store built as a log-structured merge tree.")
    sub = p.add_subparsers(dest="command", required=True)

    def command(name, help, *names):
        s = sub.add_parser(name, help=help)
        s.add_argument("store", help="the store's folder")
        for n in names:
            s.add_argument(n)
        return s

    command("put", "set a key; makes the store if it is not there", "key", "value")
    command("get", "print a key's value", "key").add_argument("--path", action="store_true", help="also say where the read looked")
    command("delete", "delete a key", "key")
    s = command("scan", "print every key and value in order")
    s.add_argument("--start", help="first key to print")
    s.add_argument("--end", help="stop before this key")
    command("stats", "show what is in each level")
    command("compact", "merge everything into one level")
    args = p.parse_args(argv)

    try:
        with Store(args.store, create=args.command == "put") as db:
            if args.command == "put":
                db.put(args.key, args.value)
            elif args.command == "delete":
                db.delete(args.key)
            elif args.command == "get":
                value, path = db.trace(args.key)
                if args.path:
                    print(show_path(path), file=sys.stderr)
                if value is None:
                    print(f"lsm-store: no such key: {args.key}", file=sys.stderr)
                    return 1
                print(text(value))
            elif args.command == "scan":
                for key, value in db.scan(args.start, args.end):
                    print(f"{text(key)}\t{text(value)}")
            else:
                if args.command == "compact":
                    db.compact()
                print(show_stats(db.stats()))
    except (StoreError, OSError) as e:
        print(f"lsm-store: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

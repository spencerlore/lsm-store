import os
import time


class StoreError(Exception):
    pass


def write_synced(path, data):
    with open(path, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def sync_dir(path):
    # A new or renamed file is only safe once its folder is too. Windows has no way to ask for that.
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def replace(source, target):
    # On Windows a virus scanner or an indexer can hold the target for a moment, and then this
    # is refused. It is worth a second of trying again.
    for wait in (0.01, 0.05, 0.2, 0.8, None):
        try:
            return os.replace(source, target)
        except PermissionError:
            if wait is None or os.name != "nt":
                raise
            time.sleep(wait)


def remove(path):
    # Every file removed here is already out of the manifest. If something else has it open
    # on Windows this fails, and the next open clears it away.
    try:
        os.remove(path)
    except OSError:
        pass


def lock(path):
    """Hold the store for this process. The system lets go of it if the process dies."""
    f = open(path, "a+b")
    try:
        f.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise StoreError(f"{path.parent} is open somewhere else") from None
    return f

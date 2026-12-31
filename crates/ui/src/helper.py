# Runs in a container that has a volume of an app in /volume
import os
import re
import sqlite3
import stat
import sys
import tempfile
import time

COLUMN, ROW, NULL = "\x1f", "\x1e", "\x1d"
MAX_FILE = 1024 * 1024
MAX_ROWS = 1000
FOREIGN_KEYS = re.compile(
    r"(?:\s|--[^\n]*\n|/\*.*?\*/)*+PRAGMA\s+(?:\w+\.)?foreign_keys\b(.*)", re.I | re.S
)


def send(rows):
    lines = [COLUMN.join(NULL if v is None else str(v) for v in row) for row in rows]
    if lines:
        text = ROW.join(lines) + "\n"
        sys.stdout.buffer.write(text.encode(errors="surrogateescape"))


def inside(path):
    real = os.path.realpath(os.path.join("/volume", path))
    if real != "/volume" and not real.startswith("/volume/"):
        sys.exit("This link leads out of the volume")
    return real


def list_files(path):
    rows = []
    for entry in os.scandir(inside(path)):
        info = entry.stat(follow_symlinks=False)
        # Unlike those of entry, these accept links that lead nowhere or to themselves
        is_dir, is_file = os.path.isdir(entry.path), os.path.isfile(entry.path)
        kind = "dir" if is_dir else "file" if is_file else "other"
        rows.append((kind, info.st_size, entry.name))
    send(sorted(rows, key=lambda r: (r[0] != "dir", r[2])))


def read_file(path):
    path = inside(path)
    if not stat.S_ISREG(os.stat(path).st_mode):
        sys.exit("Not a file")
    with open(path, "rb") as file:
        data = file.read(MAX_FILE + 1)
    if len(data) > MAX_FILE:
        sys.exit("Files above 1 MB cannot be opened here, save the whole volume instead")
    sys.stdout.buffer.write(data)


def write_file(path, old_length):
    path = inside(path)
    data = sys.stdin.buffer.read()
    old, new = data[: int(old_length)], data[int(old_length) :]
    with open(path, "rb") as file:
        if file.read() != old:
            sys.exit("The file was changed meanwhile, open it again")
    info = os.stat(path)
    # The app never sees half of a file
    fd, part = tempfile.mkstemp(dir=os.path.dirname(path))
    try:
        with open(fd, "wb") as file:
            file.write(new)
            os.fchown(file.fileno(), info.st_uid, info.st_gid)
            os.fchmod(file.fileno(), stat.S_IMODE(info.st_mode))
            file.flush()
            os.fsync(file.fileno())
        os.replace(part, path)
    except BaseException:
        os.unlink(part)
        raise


def find_databases():
    found = []
    for folder, _, names in os.walk("/volume"):
        for name in names:
            path = os.path.join(folder, name)
            try:
                if stat.S_ISREG(os.lstat(path).st_mode):
                    with open(path, "rb") as file:
                        if file.read(16) == b"SQLite format 3\0":
                            found.append((os.path.relpath(path, "/volume"),))
            except OSError:
                pass
    send(sorted(found))


def connect(path, writable):
    path = inside(path)
    info = os.stat(path)
    # The app could not write to files that belong to root
    os.setgroups([])
    os.setgid(info.st_gid)
    os.setuid(info.st_uid)
    escaped = path.replace("%", "%25").replace("?", "%3f").replace("#", "%23")
    db = sqlite3.connect(
        f"file:{escaped}?mode=rw", uri=True, timeout=20, isolation_level=None
    )
    db.text_factory = lambda text: text.decode(errors="replace")
    db.execute("PRAGMA foreign_keys = ON")
    if not writable:
        db.execute("PRAGMA query_only = ON")
    end = time.monotonic() + 45
    db.set_progress_handler(lambda: time.monotonic() > end, 100000)
    return db


def query(path):
    send(connect(path, False).execute(sys.stdin.read()))


def save(path):
    statements = sys.stdin.read().split(ROW)
    db = connect(path, True)
    db.execute("BEGIN IMMEDIATE")
    for statement in statements:
        if db.execute(statement).rowcount != 1:
            sys.exit("A row was changed meanwhile, nothing was saved")
    db.execute("COMMIT")


def run_sql(path, writable):
    db = connect(path, writable == "yes")
    statement = ""
    for part in (sys.stdin.read() + "\n").split(";"):
        statement += part + ";"
        if not sqlite3.complete_statement(statement):
            continue
        text, statement = statement.strip(" \n;"), ""
        if not text:
            continue
        foreign_keys = FOREIGN_KEYS.match(text)
        if db.in_transaction:
            # SQLite would ignore it, and dropping a table could empty others
            if foreign_keys and re.search("off|0|no|false", foreign_keys[1], re.I):
                sys.exit(
                    "Foreign keys can only be turned off before all other SQL, "
                    "nothing was changed"
                )
        elif not foreign_keys:
            # Later errors undo everything. SQL that reads first could not write
            # anymore if the app wrote meanwhile, so this waits for its turn at once
            db.execute("BEGIN IMMEDIATE" if writable == "yes" else "BEGIN")
        cursor = db.execute(text)
        columns = cursor.description
        if columns:
            rows = cursor.fetchmany(MAX_ROWS + 1)
            # Rows that were not read would block the commit
            cursor.close()
            print(" | ".join(column[0] for column in columns))
            for row in rows[:MAX_ROWS]:
                print(" | ".join("NULL" if v is None else str(v) for v in row))
            more = "more than " if len(rows) > MAX_ROWS else ""
            print(f"({more}{min(len(rows), MAX_ROWS)} rows)\n")
        elif cursor.rowcount >= 0:
            print(f"{cursor.rowcount} rows changed\n")
    if statement.strip(" \n;"):
        sys.exit("The last statement is not complete, nothing was changed")
    if db.in_transaction:
        db.execute("COMMIT")


try:
    globals()[sys.argv[1]](*sys.argv[2:])
except (OSError, sqlite3.Error) as error:
    sys.exit(str(error))

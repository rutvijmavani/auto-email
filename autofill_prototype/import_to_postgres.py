"""Copy the autofill files (profile.json, learned.csv, links.csv, pairs.csv) into Postgres. Run it by hand.

It only adds and updates rows, so running it again is safe. It never deletes and never changes the files.
It refuses a database whose name does not contain "test" unless you add --real-database.

Run:  python autofill_prototype/import_to_postgres.py --user-id 1
      python autofill_prototype/import_to_postgres.py --user-id 1 --real-database   (the real one)
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from logger import get_logger, init_logging  # noqa: E402

import tables  # noqa: E402
from pg_storage import PostgresStorage  # noqa: E402

logger = get_logger(__name__)


def import_files(files, database, check=True):
    """Copy everything `files` holds into `database` (two storages with the same methods).
    Returns how many profile answers, wordings, links and pairs each side has afterwards."""
    profile, learned, pairs = files.read_profile(), files.read_learned(), files.read_pairs()
    links = files.read_links()
    learned = keep_database_roots(learned, database.read_learned())
    database.write_learned(learned)  # the wordings first: an answer's origin and a pair point at wordings
    # Answers already in the database that the files do not hold stay (a first import must not wipe what the
    # website saved since); an answer in both takes the file's value and the file's origin (4.2). The read, the
    # merge and the write happen under one lock, so a save from the website meanwhile is not lost.
    profile = database.import_profile(profile, files.read_origins())
    database.write_links(links)  # the links too: the data on the PC must keep who was joined to whom
    database.write_pairs(pairs)
    counts = {"answers": (len(profile), len(database.read_profile())),
              "wordings": (len(learned), len(database.read_learned())),
              "links": (len(links), len(database.read_links())),
              "pairs": (len(pairs), len(database.read_pairs()))}
    if check:
        wrong = {name: n for name, n in counts.items() if n[1] < n[0]}
        if wrong:
            raise RuntimeError("the database has fewer rows than the files: %s" % wrong)
    return counts


def keep_database_roots(learned, existing):
    """The rows to write: a wording the database already has keeps its root there (write_learned would move it and
    bump the mapping version, changing what users already fill); the files' different root is only reported."""
    roots = {r["wording"]: r["root"] for r in existing}
    different = [r["wording"] for r in learned if roots.get(r["wording"], r["root"]) != r["root"]]
    if different:
        logger.warning("%d wording(s) have another root in the database and keep it: %s",
                       len(different), ", ".join(different[:5]))
    return [r for r in learned if r["wording"] not in different]


def database_name():
    import psycopg2.extensions
    import db.connection as connection
    return psycopg2.extensions.parse_dsn(connection.DATABASE_URL).get("dbname") or ""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--user-id", type=int, required=True, help="the users.id the profile belongs to")
    parser.add_argument("--real-database", action="store_true", help="allow a database without 'test' in its name")
    args = parser.parse_args(argv)
    init_logging("autofill_import")

    name = database_name()
    if "test" not in name.lower() and not args.real_database:
        sys.exit("Refusing: the database is %r. Add --real-database if that is what you want." % name)
    logger.info("Importing %s into database %r for user %d", tables.DATA, name, args.user_id)
    counts = import_files(tables.FileStorage(), PostgresStorage(args.user_id))
    for what, (in_files, in_database) in counts.items():
        logger.info("%s: %d in the files, %d in the database", what, in_files, in_database)


if __name__ == "__main__":
    main()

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
    origins = files.read_origins()
    # all of it decided before anything is written
    roots = translate_roots(learned, database.read_learned(), database.read_profile(), profile,
                            [*profile, *origins], database.read_all_profile_keys())
    learned = [dict(r, root=roots.get(r["root"], r["root"])) for r in learned]
    profile = {roots.get(root, root): value for root, value in profile.items()}
    origins = {roots.get(root, root): origin for root, origin in origins.items()}
    database.write_learned(learned)  # the wordings first: an answer's origin and a pair point at wordings
    # Answers already in the database that the files do not hold stay (a first import must not wipe what the
    # website saved since); an answer in both takes the file's value and the file's origin (4.2). The read, the
    # merge and the write happen under one lock, so a save from the website meanwhile is not lost.
    in_files = len(profile)   # import_profile returns what the database holds afterwards: not the files' count
    database.import_profile(profile, origins)
    database.write_links(links)  # the links too: the data on the PC must keep who was joined to whom
    database.write_pairs(pairs)
    counts = {"answers": (in_files, len(database.read_profile())),
              "wordings": (len(learned), len(database.read_learned())),
              "links": (len(links), len(database.read_links())),
              "pairs": (len(pairs), len(database.read_pairs()))}
    if check:
        wrong = {name: n for name, n in counts.items() if n[1] < n[0]}
        if wrong:
            raise RuntimeError("the database has fewer rows than the files: %s" % wrong)
    return counts


def translate_roots(learned, existing, database_profile=None, file_profile=None, file_keys=(), other_keys=()):
    """{the files' root: the root it gets in the database}, for the roots that change; the others are not in it.
    A wording the database already has keeps its root there (write_learned would move it and bump the mapping
    version, changing what users already fill), so the files' root of that wording becomes the database's, and
    the profile answers and origins under it follow. A new question root (q7) the database already uses for
    another group gets a free number. ValueError, before anything is written, when the two cannot be
    reconciled: one file root split over two database roots (the wordings that keep their root count too), or
    two file roots landing on one. database_profile / file_profile: the profile answers of each side, file_keys:
    the names of the files' answers and origins; their names are taken like the wordings' roots, as
    Store.next_root takes them. An answer no wording uses (an orphan) has nothing to be recognised by on a second
    import but its value: an orphan of the database with the same value is that answer again, not a new one.
    Wordings are compared whatever their case, as the Store reads them. other_keys: the answer names of every
    user's profile in the database: a number one of them uses is not given to another group either."""
    database_profile, file_profile = database_profile or {}, file_profile or {}
    in_database = {r["wording"].lower(): r["root"] for r in existing}
    homes = {}   # file root -> the roots its wordings have in the database
    for r in learned:
        theirs = in_database.get(r["wording"].lower())
        if theirs is not None:
            homes.setdefault(r["root"], set()).add(theirs)
    for root, theirs in homes.items():
        if len(theirs) > 1:
            raise ValueError("the wordings of %r are in different groups in the database (%s)"
                             % (root, ", ".join(sorted(theirs))))
    for root, theirs in homes.items():
        target = next(iter(theirs))
        if root not in theirs and tables.question_number(root) is None:   # a named answer keeps its name
            raise ValueError("%r is a named answer in the files, but its wordings are %s in the database: "
                             "it would lose its name" % (root, target))
    roots = {root: next(iter(theirs)) for root, theirs in homes.items() if root not in theirs}
    in_file = list(dict.fromkeys([*(r["root"] for r in learned), *file_keys]))
    claimed = {root for root, theirs in homes.items() if root in theirs}
    with_wordings = set(in_database.values())
    used_in_database = with_wordings | set(database_profile) | set(other_keys)
    orphans = {root: value for root, value in database_profile.items()
               if value and root not in with_wordings and tables.question_number(root) is not None}
    in_wordings = {r["root"] for r in learned}   # the files' roots that have wordings
    taken = used_in_database | set(in_file) | set(roots.values())
    numbers = [n for n in map(tables.question_number, taken) if n is not None]
    free = max(numbers, default=0)
    for root in in_file:
        if root in roots or tables.question_number(root) is None:
            continue
        if root in used_in_database and root not in claimed:   # the database's q7 is another group
            value = file_profile.get(root)
            if root not in in_wordings and value:   # an orphan answer: the same answer the database already holds?
                if orphans.get(root) == value:
                    claimed.add(root)
                    continue
                twin = next((o for o, v in orphans.items() if v == value and o not in roots.values()), None)
                if twin:
                    roots[root] = twin
                    continue
            free += 1
            roots[root] = "q%d" % free
    landing = [roots.get(root, root) for root in in_file]
    if len(set(landing)) != len(landing):
        raise ValueError("two groups of the files would become one group in the database: %s" % sorted(
            root for root in in_file if landing.count(roots.get(root, root)) > 1))
    if roots:
        logger.warning("%d group(s) of the files get another root in the database: %s", len(roots),
                       ", ".join("%s->%s" % item for item in list(roots.items())[:5]))
    return roots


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

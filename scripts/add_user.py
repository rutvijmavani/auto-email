"""
scripts/add_user.py — Admin script to onboard a new pipeline user.

Usage:
    python scripts/add_user.py --name "Fiancée" --email fiancee@gmail.com
    python scripts/add_user.py --name "Fiancée" --email fiancee@gmail.com \\
                               --resume-path Resume_Fiancee.pdf

Creates the users row, runs deferred backfills if this is user 2
(recruiters.found_by_user_id, careershift_quota.user_id), then prints the
exact .env vars and CareerShift session commands the operator must run before
the new user goes live.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import RESERVED_USER_IDS
from logger import get_logger, init_logging
from db.db import get_conn, init_db

init_logging("add_user")
logger = get_logger(__name__)

LEGACY_OWNER_ID = 2   # all recruiter / CareerShift rows from before multi-user belong to this account


def _run_deferred_backfills_for_user2(conn, user_id: int) -> None:
    """
    Run the two backfills that were deferred from init_db() because user 2
    didn't exist yet at migration time:

      recruiters.found_by_user_id → 2
        All recruiter scraping before multi-user used user 2's CareerShift
        account.  Profiles are cached under that account; routing verification
        to user 1's account would burn quota re-visiting cached profiles.

      careershift_quota.user_id → 2
        Existing quota rows tracked user 2's account usage.

    After backfill, NOT NULL is enforced on careershift_quota.user_id.
    """
    c = conn.cursor()

    n = c.execute(
        "UPDATE recruiters SET found_by_user_id = %s WHERE found_by_user_id IS NULL",
        (user_id,)
    ).rowcount
    logger.info("add_user: backfilled recruiters.found_by_user_id=%d — %d row(s)", user_id, n)

    n = c.execute(
        "UPDATE careershift_quota SET user_id = %s WHERE user_id IS NULL",
        (user_id,)
    ).rowcount
    logger.info("add_user: backfilled careershift_quota.user_id=%d — %d row(s)", user_id, n)

    c.execute("ALTER TABLE careershift_quota ALTER COLUMN user_id SET NOT NULL")
    logger.info("add_user: careershift_quota.user_id is now NOT NULL")


def _legacy_pending(c) -> bool:
    """True while any recruiter / CareerShift row from before multi-user has no owner."""
    return bool(
        c.execute("SELECT 1 FROM careershift_quota WHERE user_id IS NULL LIMIT 1").fetchone()
        or c.execute("SELECT 1 FROM recruiters WHERE found_by_user_id IS NULL LIMIT 1").fetchone()
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Add a new user to the recruiter pipeline."
    )
    parser.add_argument("--name",        required=True,
                        help="Display name shown in alert email subjects (e.g. 'Fiancée')")
    parser.add_argument("--email",       required=True,
                        help="Notification email — quota alerts are delivered here")
    parser.add_argument("--resume-path", default="Resume.pdf",
                        help="Resume filename at repo root (default: Resume.pdf)")
    parser.add_argument("--confirm-existing-account", action="store_true",
                        help=f"Only to finish the legacy handoff for an account that already holds id "
                             f"{LEGACY_OWNER_ID}: confirms YOU checked that account belongs to the operator")
    parser.add_argument("--user-id", type=int, default=None,
                        help="Take this account number. It must be one USER_NAME_MAP names (self-service "
                             "sign-up skips those numbers) and must still be free")
    args = parser.parse_args()
    if args.user_id is not None and args.user_id not in RESERVED_USER_IDS:
        parser.error(f"--user-id {args.user_id} is not named in USER_NAME_MAP; leave it out to take the next number")
    args.email = args.email.strip().lower()   # the one form sign-in also uses, so one email is one account

    init_db()
    conn = get_conn()

    try:
        c = conn.cursor()

        existing = c.execute(
            "SELECT id, name FROM users WHERE lower(email) = %s", (args.email,)
        ).fetchone()
        if existing and existing["id"] == LEGACY_OWNER_ID and _legacy_pending(c):
            # Sign-up does not verify an email, so a stranger could have registered the operator's address
            # first. The handoff gives that account every legacy row: only on the operator's explicit say-so.
            if not args.confirm_existing_account:
                print(f"\n[ERROR] Account id={existing['id']} ({existing['name']!r}) already uses {args.email!r} "
                      f"and legacy rows are still unowned. Sign-up does not verify email addresses. Close sign-up, "
                      f"check that this account is really yours (reset its password if unsure), then re-run with "
                      f"--confirm-existing-account.")
                logger.error("add_user: legacy handoff to existing id=%d refused without --confirm-existing-account",
                             existing["id"])
                return 1
            _run_deferred_backfills_for_user2(conn, existing["id"])
            conn.commit()
            print(f"\nLegacy recruiter / CareerShift rows now belong to user id={existing['id']} "
                  f"({existing['name']!r}).")
            return 0
        if existing:
            print(f"\n[ERROR] Email {args.email!r} already belongs to "
                  f"user id={existing['id']} ({existing['name']!r}).")
            logger.error("add_user: duplicate email %r — already exists as id=%d",
                         args.email, existing["id"])
            return 1

        # Legacy rows belong to the account with id LEGACY_OWNER_ID, so while any are unowned the new
        # user must BE that id. Self-service sign-up may have taken it first: then nothing is
        # backfilled (it would go to the wrong person) and the operator is told.
        legacy_pending = _legacy_pending(c)
        owner_taken = c.execute(
            "SELECT email FROM users WHERE id = %s", (LEGACY_OWNER_ID,)).fetchone() if legacy_pending else None
        take_legacy_id = legacy_pending and owner_taken is None

        if take_legacy_id and args.user_id not in (None, LEGACY_OWNER_ID):
            print(f"\n[ERROR] Legacy recruiter / CareerShift rows are still unowned and belong to account number "
                  f"{LEGACY_OWNER_ID}. Create that account first (leave out --user-id), then add this one.")
            return 1
        wanted_id = LEGACY_OWNER_ID if take_legacy_id else args.user_id
        if wanted_id is not None:
            if not take_legacy_id and c.execute("SELECT 1 FROM users WHERE id = %s", (wanted_id,)).fetchone():
                print(f"\n[ERROR] Account number {wanted_id} is already taken.")
                return 1
            row = c.execute("""
                INSERT INTO users (id, email, name, resume_path)
                VALUES (%s, %s, %s, %s)
                RETURNING id
            """, (wanted_id, args.email, args.name, args.resume_path)).fetchone()
            c.execute("SELECT setval(pg_get_serial_sequence('users', 'id'), "
                      "GREATEST((SELECT MAX(id) FROM users), 1))")   # later sign-ups continue after it
        else:
            row = c.execute("""
                INSERT INTO users (email, name, resume_path)
                VALUES (%s, %s, %s)
                RETURNING id
            """, (args.email, args.name, args.resume_path)).fetchone()
            if row["id"] in RESERVED_USER_IDS:
                # That number is for the person USER_NAME_MAP names; this user would take it by accident.
                conn.rollback()
                print(f"\n[ERROR] The next account number, {row['id']}, is named in USER_NAME_MAP. Nothing was created. "
                      f"If this user is that person, run again with --user-id {row['id']}; otherwise run again as is "
                      f"to take the number after it.")
                return 1
        new_id = row["id"]
        logger.info("add_user: created user id=%d name=%r email=%r resume_path=%r",
                    new_id, args.name, args.email, args.resume_path)

        # Run the deferred backfills whenever NULL rows remain in either legacy table (either may have
        # NULLs on its own), and only for the user who holds the legacy id.
        if take_legacy_id:
            _run_deferred_backfills_for_user2(conn, new_id)
        elif legacy_pending:
            print(f"\n[WARNING] Legacy recruiter / CareerShift rows have no owner, and id {LEGACY_OWNER_ID} "
                  f"already belongs to {owner_taken['email']!r}. Nothing was backfilled. Check that account "
                  f"is the legacy owner, then backfill by hand.")
            logger.warning("add_user: legacy rows unowned; id %d already taken by %r - no backfill",
                           LEGACY_OWNER_ID, owner_taken["email"])

        conn.commit()

    except Exception as exc:
        conn.rollback()
        logger.exception("add_user: transaction rolled back: %s", exc)
        print(f"\n[ERROR] {exc}")
        return 1
    finally:
        conn.close()

    uid = new_id
    print(f"\nUser created (id={uid}, name={args.name!r}). Add these to .env:\n")
    print(f"  GMAIL_USER_{uid}_EMAIL={args.email}")
    print(f"  GMAIL_USER_{uid}_APP_PASS=<gmail-app-password>")
    print(f"  GEMINI_API_KEY_USER_{uid}=<gemini-api-key>")
    print(f"  CAREERSHIFT_USER_{uid}_EMAIL=<careershift-login-email>")
    print(f"  CAREERSHIFT_USER_{uid}_PASS=<careershift-password>")

    if uid == 2:
        print("\nExisting session file migration (run on SERVER):\n")
        print(f"  mv data/careershift_session.json data/careershift_session_{uid}.json")

    print("\nSign-in password (the account cannot sign in until it has one; it asks, nothing is shown):\n")
    print(f"  python scripts/auth_admin.py set-password {args.email}")

    print("\nCareerShift session setup (run on LOCAL machine, then SCP to server):\n")
    print(f"  python careershift/auth_njit.py --user-id {uid}")
    print(f"  scp data/careershift_session_{uid}.json opc@<server>:/home/opc/mail/data/")

    print("\nSession renewal every ~30 days:\n")
    print(f"  python careershift/auth_njit.py --user-id {uid}")
    print(f"  scp data/careershift_session_{uid}.json opc@<server>:/home/opc/mail/data/")

    return 0


if __name__ == "__main__":
    sys.exit(main())

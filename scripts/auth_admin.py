"""
scripts/auth_admin.py — make someone an admin, or give a user a first or new password.

Usage:
    python scripts/auth_admin.py set-role you@example.com admin     (asks for a NEW password first)
    python scripts/auth_admin.py set-role you@example.com admin --keep-password
    python scripts/auth_admin.py set-role you@example.com user
    python scripts/auth_admin.py set-password you@example.com      (asks for the password; it is not shown)

Sign-up always makes a normal user, so this script is the only way to become an admin.
Sign-up does not prove who owns an email: whoever registered it knows its password. So making an
account an admin also sets a new password, in the same command (only you know it; it signs them out).
Use --keep-password only when you have checked yourself that the account's password is its owner's.
Making an account an admin signs it out everywhere.
"""
import argparse
import getpass
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from logger import get_logger, init_logging
from auth.service import AuthError, set_password, set_role

init_logging("auth_admin")
logger = get_logger(__name__)


def _ask_new_password() -> str:
    """A password typed twice, hidden; exits when the two differ."""
    password = getpass.getpass("New password: ")
    if getpass.getpass("Again: ") != password:
        sys.exit("The two passwords differ. Nothing changed.")
    return password


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    sub = parser.add_subparsers(dest="command", required=True)
    role = sub.add_parser("set-role")
    role.add_argument("email")
    role.add_argument("role", choices=("user", "admin"))
    role.add_argument("--keep-password", action="store_true",
                      help="admin only: do not replace the password (you have verified who owns the account)")
    sub.add_parser("set-password").add_argument("email")
    args = parser.parse_args(argv)
    try:
        if args.command == "set-role":
            if args.role == "admin" and not args.keep_password:
                set_password(args.email, _ask_new_password())   # first: the registrant's password stops working
                logger.info("Password replaced for %s (signed out everywhere)", args.email)
            set_role(args.email, args.role)
            logger.info("%s is now %s", args.email, args.role)
        else:
            set_password(args.email, _ask_new_password())
            logger.info("Password set for %s (signed out everywhere)", args.email)
    except AuthError as e:
        sys.exit(str(e))


if __name__ == "__main__":
    main()

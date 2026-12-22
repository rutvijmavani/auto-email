"""
scripts/find_email.py - the emails a company itself publishes, never guessed.

Usage:
    python scripts/find_email.py --domain example.com
    python scripts/find_email.py --domain example.com --name "Jane Doe"

NAMED     = the page prints the person's name beside the address (the answer).
PUBLISHED = the page prints the address, with no name beside it (careers@, hr@ ...).
No line at all = the company's pages do not say; this script does not make one up.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jobs.published_email import find_published_emails
from logger import get_logger, init_logging

init_logging("find_email")
logger = get_logger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("--domain", required=True, help="the company's own site, e.g. example.com")
    parser.add_argument("--name", default="", help="the person to look for, e.g. 'Jane Doe'")
    args = parser.parse_args()
    results = find_published_emails(args.domain, args.name)
    for r in results:
        print(f"{'NAMED' if r['named'] else 'PUBLISHED':9} {r['email']:40} {r['page']}")
    if not results:
        print("nothing published: the company's pages print no address of this domain")
    return 0


if __name__ == "__main__":
    sys.exit(main())

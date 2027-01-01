"""One command that says whether autofill still behaves as recorded.

  python autofill_prototype/checks/run.py              check the pages and the server
  python autofill_prototype/checks/run.py icims        check one page
  python autofill_prototype/checks/run.py --record     write today's behaviour to expected/
                                                       (only after reading what changed)
"""
import argparse
import difflib
import glob
import json
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..", "..")))

from logger import get_logger, init_logging  # noqa: E402

# the server's libraries live in their own environment
SERVER_PYTHON = os.environ.get("AUTOFILL_PYTHON", os.path.join(
    os.path.expanduser("~"), "autofill-runtime", "venv", "Scripts", "python.exe"))

logger = get_logger("autofill_checks")


def say(text):
    logger.info(text)
    if not sys.stdout.isatty():  # the logger writes to the screen only in a real terminal
        print(text)


def compare(name, result, record):
    path = os.path.join(HERE, "expected", name + ".json")
    now = json.dumps(result, indent=1, ensure_ascii=False, sort_keys=True) + "\n"
    if record:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.write(now)
        say("recorded  %s" % name)
        return True
    if not os.path.exists(path):
        say("FAIL      %s: nothing recorded yet" % name)
        return False
    with open(path, encoding="utf-8") as f:
        before = f.read()
    if before == now:
        say("ok        %s" % name)
        return True
    say("FAIL      %s" % name)
    for line in difflib.unified_diff(before.splitlines(), now.splitlines(), "recorded", "now", lineterm=""):
        say("  " + line)
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("pages", nargs="*", help="practice pages to check (default: all, and the server)")
    parser.add_argument("--record", action="store_true", help="write today's behaviour as the expected one")
    args = parser.parse_args()
    init_logging("autofill_checks")

    from pages_check import run  # needs playwright

    names = args.pages or sorted(os.path.splitext(os.path.basename(p))[0]
                                 for p in glob.glob(os.path.join(HERE, "cases", "*.json")))
    good = [compare(name, result, args.record) for name, result in run(names, steps=not args.pages).items()]
    if not args.pages:
        with tempfile.TemporaryDirectory(prefix="autofill-checks-data-") as data:
            # every check module loads in one process: none of them may ever see the real answers
            server = subprocess.run([SERVER_PYTHON, "-m", "unittest", "discover", "-s", HERE, "-p", "test_*.py"],
                                    capture_output=True, text=True, env=dict(os.environ, AUTOFILL_CHECK_DATA_DIR=data))
        good.append(server.returncode == 0)
        say("%s      server" % ("ok  " if good[-1] else "FAIL"))
        say(server.stderr.strip())
    say("%d of %d passed" % (sum(good), len(good)))
    return 0 if all(good) else 1


if __name__ == "__main__":
    sys.exit(main())

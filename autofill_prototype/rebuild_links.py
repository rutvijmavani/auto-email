"""Write the links (design 11.3) the saved data should already have, for data kept before links were stored.

Every pair that joined two questions (night.judged_same) and whose two questions now share a root becomes a
link. It only adds links, never changes a root or an answer. Afterwards it lists every group whose
questions are not all connected by links: nobody knows which of them were joined to which, so you review
those by hand (night.py asks, or edit learned.csv).

It reads and writes the files directly: stop server.py and night.py first, so no other write is lost.
Each link is added on its own, the others in the file are never rewritten.

Run (the autofill environment):  python autofill_prototype/rebuild_links.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from logger import get_logger, init_logging  # noqa: E402

import link_groups  # noqa: E402
import night  # noqa: E402
import tables  # noqa: E402

logger = get_logger(__name__)


def links_from_pairs(rows, root_of):
    """(new, saved) for each pair that was joined and whose questions are in one group now."""
    apart = {night.pair_key(r["new"], r["saved"]) for r in rows if r.get("admin") == "different"}
    found = []
    for r in rows:
        same_root = root_of.get(r["new"].lower()) and root_of.get(r["new"].lower()) == root_of.get(r["saved"].lower())
        if same_root and night.judged_same(r, apart):
            found.append((r["new"], r["saved"]))
    return found


def unconnected_groups(learned, links):
    """For each group of wordings sharing a root, the pieces that no link connects: [[wording, ...], ...]
    for every group that is in more than one piece."""
    members = {}
    for r in learned:
        members.setdefault(r["root"], []).append(r["wording"])
    result = []
    for root, wordings in members.items():
        left, pieces = list(wordings), []
        while left:
            piece = link_groups.connected(left[0], links)
            pieces.append([w for w in wordings if w.lower() in piece])
            left = [w for w in left if w.lower() not in piece]
        if len(pieces) > 1:
            result.append((root, pieces))
    return result


def main():
    init_logging("autofill_rebuild_links")
    storage = tables.FileStorage()
    # The wordings as stored, not through a Store: loading one applies the seed list and can move roots, and the
    # report must describe the rows that are really saved.
    learned = storage.read_learned()
    root_of = {r["wording"].lower(): r["root"] for r in learned}
    have = storage.read_links()
    seen = {night.pair_key(*link) for link in have}   # a pair is one link whichever way round it was stored
    wanted = []
    for link in links_from_pairs(storage.read_pairs(), root_of):
        if night.pair_key(*link) not in seen:
            seen.add(night.pair_key(*link))
            wanted.append(link)
    for link in wanted:
        storage.add_link(*link)
    logger.info("%d links were there, %d added", len(have), len(wanted))
    for root, pieces in unconnected_groups(learned, storage.read_links()):
        logger.info("group %s is not connected by links; review by hand:", root)
        for piece in pieces:
            logger.info("    piece: %s", " | ".join(piece))


if __name__ == "__main__":
    main()

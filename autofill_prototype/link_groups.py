"""Which wordings hang together through links (design 11.3): a link is one row between two wordings.

One job: given the links, say who is reached from a wording. Nothing here reads or writes data.
"""


def connected(start, links):
    """Every wording (lower case) reached from `start` by following links in either direction.
    `links` is a list of (new, saved) wording texts. The result includes `start`."""
    neighbours = {}
    for new, saved in links:
        a, b = new.lower(), saved.lower()
        neighbours.setdefault(a, set()).add(b)
        neighbours.setdefault(b, set()).add(a)
    reached, waiting = {start.lower()}, [start.lower()]
    while waiting:
        for other in neighbours.get(waiting.pop(), ()):
            if other not in reached:
                reached.add(other)
                waiting.append(other)
    return reached


def link_between(a, b, links):
    """The (new, saved) link that joins exactly these two wordings, in either order; None if there is none."""
    wanted = {a.lower(), b.lower()}
    return next((l for l in links if {l[0].lower(), l[1].lower()} == wanted), None)

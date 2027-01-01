"""The one key for a pair of questions, shared by the tables and the monitor."""


def pair_key(a, b):
    """One key for a pair of questions, whichever order they were judged in and whatever their capitals."""
    return frozenset((a.lower(), b.lower()))

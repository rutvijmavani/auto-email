"""Which saved wordings are nearest in meaning to a question (design 4.2).

Two ways to answer, one rule for the caller: `nearest(question)` gives saved wordings, best first,
never the question itself.

  MemoryIndex    the vectors are held here and compared with numpy (the files on the PC)
  DatabaseIndex  the vectors are kept in Postgres (pgvector) and the database finds the nearest

`make_index` picks the database one only when the storage can do it (pgvector installed and the
embedding column present); otherwise the memory one, so a server without pgvector still works.
"""
import numpy as np

import vector_settings as settings


class MemoryIndex:
    def __init__(self, store, embed):
        self.store, self.embed = store, embed   # embed(list of texts) -> array, one row each

    def sync(self):
        self.embed(list(self.store.texts.values()))

    def nearest(self, question):
        keys = [k for k in self.store.texts if k != question.lower()]
        if not keys:
            return
        sims = self.embed([self.store.texts[k] for k in keys]) @ self.embed([question])[0]
        for i in np.argsort(-sims):
            yield self.store.texts[keys[i]]


class DatabaseIndex:
    def __init__(self, storage, embed):
        self.storage, self.embed = storage, embed

    def sync(self):
        """Give every wording that has no vector yet one (new wordings, or ones imported from files)."""
        missing = self.storage.wordings_without_vector()
        for start in range(0, len(missing), settings.SYNC_BATCH):
            batch = missing[start:start + settings.SYNC_BATCH]
            self.storage.save_vectors(dict(zip(batch, self.embed(batch).tolist())))

    def nearest(self, question):
        """Asks the database for a few, and for twice as many each time the caller still wants more."""
        vector = self.embed([question])[0].tolist()
        limit, given = settings.FIRST_BATCH, 0
        while True:
            found = self.storage.nearest(vector, limit, question)
            yield from found[given:]
            if len(found) < limit:
                return
            given, limit = len(found), limit * 2


def make_index(store, embed):
    """The database index when the storage supports vectors, else the memory one."""
    storage = store.storage
    if getattr(storage, "has_vectors", lambda: False)():
        return DatabaseIndex(storage, embed)
    return MemoryIndex(store, embed)

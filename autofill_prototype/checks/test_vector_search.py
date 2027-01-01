"""The nearest-wording search (vector_search.py) without models and without a database:
small made-up vectors, and a stand-in for the database that answers like pgvector would.
Run through run.py (it needs the server's own Python).
"""
import os
import sys
import types
import unittest

import data_guard  # noqa: F401  (first: checks never see the real answers)

import numpy as np

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")))

# vector_search is imported in setUp, not here: see test_monitor.py (the data folder must be set first).
vector_search = None

VECTORS = {"a": [1.0, 0.0], "b": [0.9, 0.1], "c": [0.0, 1.0], "d": [0.5, 0.5], "q": [1.0, 0.05]}


def embed(texts):
    return np.array([VECTORS[t] for t in texts])


def cosine(u, v):
    u, v = np.array(u), np.array(v)
    return float(u @ v / (np.linalg.norm(u) * np.linalg.norm(v)))


class FakeDatabase:
    """Answers like PostgresStorage.nearest, and counts how often it was asked."""

    def __init__(self, texts, has_vectors=True):
        self.vectors, self.asked, self.has = {}, [], has_vectors
        self.texts = list(texts)

    def has_vectors(self):
        return self.has

    def wordings_without_vector(self):
        return [t for t in self.texts if t not in self.vectors]

    def save_vectors(self, vectors):
        self.vectors.update(vectors)

    def nearest(self, vector, limit, exclude):
        self.asked.append(limit)
        ranked = sorted((t for t in self.vectors if t != exclude), key=lambda t: -cosine(self.vectors[t], vector))
        return ranked[:limit]


class VectorSearchCheck(unittest.TestCase):
    def setUp(self):
        global vector_search
        import vector_search as module
        import vector_settings
        vector_search = module
        self.settings = vector_settings
        self.saved = (vector_settings.FIRST_BATCH, vector_settings.SYNC_BATCH)
        self.addCleanup(lambda: (setattr(vector_settings, "FIRST_BATCH", self.saved[0]),
                                 setattr(vector_settings, "SYNC_BATCH", self.saved[1])))

    def store(self, texts, storage=None):
        return types.SimpleNamespace(texts={t.lower(): t for t in texts}, storage=storage)

    def test_memory_gives_nearest_first_and_never_the_question(self):
        index = vector_search.MemoryIndex(self.store(["a", "b", "c", "d", "q"]), embed)
        self.assertEqual(list(index.nearest("q")), ["a", "b", "d", "c"])

    def test_memory_with_nothing_saved_gives_nothing(self):
        index = vector_search.MemoryIndex(self.store(["q"]), embed)
        self.assertEqual(list(index.nearest("q")), [])

    def test_database_gives_the_same_order_as_memory(self):
        database = FakeDatabase(["a", "b", "c", "d", "q"])
        index = vector_search.DatabaseIndex(database, embed)
        index.sync()
        memory = vector_search.MemoryIndex(self.store(["a", "b", "c", "d", "q"]), embed)
        self.assertEqual(list(index.nearest("q")), list(memory.nearest("q")))

    def test_sync_gives_only_the_missing_wordings_a_vector(self):
        database = FakeDatabase(["a", "b"])
        database.vectors["a"] = VECTORS["a"]
        self.settings.SYNC_BATCH = 1
        vector_search.DatabaseIndex(database, embed).sync()
        self.assertEqual(sorted(database.vectors), ["a", "b"])
        self.assertEqual(vector_search.DatabaseIndex(database, embed).storage.wordings_without_vector(), [])

    def test_the_database_is_asked_for_more_only_when_the_caller_keeps_reading(self):
        database = FakeDatabase(["a", "b", "c", "d", "q"])
        index = vector_search.DatabaseIndex(database, embed)
        index.sync()
        self.settings.FIRST_BATCH = 2
        taken = [t for _, t in zip(range(2), index.nearest("q"))]
        self.assertEqual((taken, database.asked), (["a", "b"], [2]))
        database.asked.clear()
        self.assertEqual(list(index.nearest("q")), ["a", "b", "d", "c"])
        self.assertEqual(database.asked, [2, 4, 8])   # 2 full, 4 full, then 4 of 8: done

    def test_each_wording_is_given_once_across_the_growing_batches(self):
        database = FakeDatabase(["a", "b", "c", "d", "q"])
        index = vector_search.DatabaseIndex(database, embed)
        index.sync()
        self.settings.FIRST_BATCH = 1
        found = list(index.nearest("q"))
        self.assertEqual(len(found), len(set(found)))

    def test_make_index_uses_the_database_only_when_it_has_vectors(self):
        plain = types.SimpleNamespace(texts={}, storage=object())
        self.assertIsInstance(vector_search.make_index(plain, embed), vector_search.MemoryIndex)
        without = types.SimpleNamespace(texts={}, storage=FakeDatabase([], has_vectors=False))
        self.assertIsInstance(vector_search.make_index(without, embed), vector_search.MemoryIndex)
        with_vectors = types.SimpleNamespace(texts={}, storage=FakeDatabase([]))
        self.assertIsInstance(vector_search.make_index(with_vectors, embed), vector_search.DatabaseIndex)


if __name__ == "__main__":
    unittest.main()

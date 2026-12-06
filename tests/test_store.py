import unittest

from store import Store


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.now = 100
        self.store = Store(clock=lambda: self.now)

    def test_key_expires_at_deadline(self):
        self.store.set(b"key", b"", ttl=10)
        self.now = 109
        self.assertEqual(self.store.get(b"key"), b"")
        self.assertEqual(self.store.pttl(b"key"), 1)

        self.now = 110
        self.assertEqual(self.store.pttl(b"key"), -2)
        self.assertIsNone(self.store.get(b"key"))

    def test_set_clears_previous_ttl(self):
        self.store.set(b"key", b"old", ttl=10)
        self.store.set(b"key", b"new")
        self.now = 200
        self.store.remove_expired()
        self.assertEqual(self.store.get(b"key"), b"new")
        self.assertEqual(self.store.pttl(b"key"), -1)

    def test_cleanup_leaves_live_keys(self):
        self.store.set(b"old", b"1", ttl=10)
        self.store.set(b"new", b"2", ttl=20)
        self.now = 111
        self.store.remove_expired()
        self.assertNotIn(b"old", self.store.values)
        self.assertNotIn(b"old", self.store.deadlines)
        self.assertEqual(self.store.get(b"new"), b"2")

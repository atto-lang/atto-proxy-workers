import tempfile
import unittest
from pathlib import Path
from delivery import Inbox

class DeliveryTests(unittest.TestCase):
    def test_reopen_and_fence(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d)/'inbox.db'
            a = Inbox(path)
            self.assertTrue(a.admit('q:1',b'hello'))
            old,_ = a.claim('q:1')
            a.close()
            b = Inbox(path)
            self.assertEqual(b.pending(), [('q:1',)])
            new,_ = b.claim('q:1')
            self.assertFalse(b.complete('q:1',old))
            self.assertTrue(b.complete('q:1',new))
            self.assertFalse(b.complete('q:1',new))
            self.assertTrue(b.admit('q:1',b'hello'))
            self.assertIsNone(b.claim('q:1'))
            self.assertEqual(b.pending(), [])
            b.close()

    def test_collision_and_missing(self):
        a = Inbox(':memory:')
        a.admit('q:1',b'a')
        with self.assertRaises(ValueError):
            a.admit('q:1',b'b')
        self.assertIsNone(a.claim('missing'))
        self.assertFalse(a.complete('missing',1))
        self.assertEqual(a.claim('q:1')[1],b'a')
        a.close()

if __name__ == '__main__':
    unittest.main()

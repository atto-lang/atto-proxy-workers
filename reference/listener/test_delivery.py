import tempfile
import unittest
from pathlib import Path
from delivery import Inbox

class DeliveryTests(unittest.TestCase):
    def test_reopen_and_fence(self):
        now=[100]
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'inbox.db'
            a=Inbox(path,clock=lambda:now[0])
            self.assertTrue(a.admit('q:1',b'hello'))
            old,_=a.claim('q:1',10)
            a.close()
            b=Inbox(path,clock=lambda:now[0])
            self.assertEqual(b.pending(), [('q:1',)])
            self.assertIsNone(b.claim('q:1'))
            now[0]=110
            self.assertFalse(b.complete('q:1',old))
            new,_=b.claim('q:1')
            self.assertFalse(b.complete('q:1',old))
            self.assertTrue(b.complete('q:1',new))
            self.assertFalse(b.complete('q:1',new))
            self.assertTrue(b.admit('q:1',b'hello'))
            self.assertIsNone(b.claim('q:1'))
            self.assertEqual(b.pending(), [])
            b.close()

    def test_collision_and_missing(self):
        a=Inbox(':memory:')
        a.admit('q:1',b'a')
        with self.assertRaises(ValueError):
            a.admit('q:1',b'b')
        self.assertIsNone(a.claim('missing'))
        self.assertFalse(a.complete('missing',1))
        self.assertEqual(a.claim('q:1')[1],b'a')
        a.close()

    def test_capacity(self):
        a=Inbox(':memory:',capacity=1,max_payload=2)
        self.assertTrue(a.admit('a',b'a'))
        self.assertFalse(a.admit('b',b'b'))
        self.assertTrue(a.admit('a',b'a'))
        with self.assertRaises(ValueError):
            a.admit('c',b'abc')
        a.close()

    def test_renew_and_competing_claim(self):
        now=[100]
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'db'
            a=Inbox(p,clock=lambda:now[0])
            b=Inbox(p,clock=lambda:now[0])
            a.admit('a',b'a')
            e,_=a.claim('a',10)
            self.assertIsNone(b.claim('a'))
            now[0]=105
            self.assertTrue(a.renew('a',e,20))
            now[0]=110
            self.assertIsNone(b.claim('a'))
            now[0]=125
            self.assertFalse(a.renew('a',e))
            self.assertFalse(a.complete('a',e))
            n,_=b.claim('a')
            self.assertGreater(n,e)
            self.assertTrue(b.complete('a',n))
            a.close()
            b.close()

if __name__ == '__main__':
    unittest.main()

from engine import *
import unittest


class Tests(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.c = Cluster(self.d.name)

    def tearDown(self):
        self.c.close()
        self.d.cleanup()

    def test_minority(self):
        self.c.stop(0)
        self.c.stop(1)
        with self.assertRaises(ConnectionError):
            self.c.put("x", 1)
        self.assertEqual(self.c.state, {})

    def test_recovery(self):
        c = self.c
        c.stop(0)
        c.put("x", 5)
        c.start(0)
        c.stop(1)
        self.assertEqual(c.get("x"), 5)
        c.close()
        self.c = Cluster(self.d.name)
        self.assertEqual(self.c.get("x"), 5)
        self.c.delete("x")
        self.assertIsNone(self.c.get("x"))

    def test_interrupted(self):
        c = self.c
        c.rpc("prepare", 7)
        c.rpc("accept", 7, json.dumps(["put", "x", 9]))
        c.put("y", 10)
        self.assertEqual(c.state, {"x": 9, "y": 10})

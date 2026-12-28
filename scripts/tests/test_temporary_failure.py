import unittest


class TemporaryFailure(unittest.TestCase):
    def test_fails(self):
        self.fail("temporary: shows that the Tests job goes red")

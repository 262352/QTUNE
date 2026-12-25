"""Verify the upstream reload gate without starting MySQL or BenchBase."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import official

class Probe:
    def get_default_result(self):
        self.dbms.result={'throughput':200.,'mean_ms':100}
        return self.w in self.benchmark_copy_db

class Driver(official.Confirm, Probe):
    def __init__(self, w, stage):
        self.w, self.stage = w, stage
        self.benchmark_copy_db = ['tpcc', 'twitter', 'smallbank']
        self.dbms = SimpleNamespace(actual={})
        self.out = official.D
    def write(self,*args):
        pass

class PolicyTests(unittest.TestCase):
    @patch('official.save')
    def test_reload(self, save):
        for mode in ('snapshot','continuous'):
            for stage in ('coarse','fine'):
                for w in official.WORK:
                    with self.subTest(mode=mode,stage=stage,w=w), patch.object(official,'CONTINUOUS',mode):
                        driver = Driver(w,stage)
                        actual = driver.get_default_result()
                        self.assertEqual(driver.benchmark_latency,[])
                        expected = mode=='snapshot' and w in ('tpcc','twitter','smallbank')
                        self.assertEqual(actual,expected)
                        self.assertEqual(w in driver.benchmark_copy_db,expected)

if __name__=='__main__':unittest.main()

"""No database, network calls, or benchmark output."""
import unittest
from official import confirmation, metric, names

class ConfirmationTests(unittest.TestCase):
    def test_unchanged(self):
        self.assertEqual(confirmation((-99,),-100,lambda _:self.fail())[0],(-99,))

    def test_peak_regresses(self):
        calls=[]
        def repeat(n):
            calls.append(n)
            return (-80 if n==2 else -90,n)
        chosen,samples=confirmation((-120,1),-100,repeat)
        self.assertEqual(calls,[2,3])
        self.assertEqual(chosen,(-90,3))
        self.assertEqual(len(samples),3)

    def test_tie_throughput(self):
        self.assertEqual(metric('tpch',dict(mean_ms=250,throughput=9.125)),-9.125)
        self.assertEqual(metric('tpcc',dict(throughput=325)),-325)
        self.assertEqual(confirmation((15,),15,lambda n:(n+10,))[0],(13,))

    def test_pool(self):
        self.assertEqual(len(names()),38)
        self.assertNotIn('innodb_log_writer_threads',names())

if __name__=='__main__':unittest.main()

import unittest
import preflight as p
from unittest.mock import patch
import official as o

class StatsTests(unittest.TestCase):
    def test_zero_rows(self):
        estimates=dict(tweets=0,followers=11502,follows=11502,user_profiles=0,added_tweets=0)
        with self.assertRaises(p.DatasetError):p.validate_stats(p.scale('twitter'),estimates)
        estimates.update(tweets=193227,user_profiles=4984)
        p.validate_stats(p.scale('twitter'),estimates)
        del estimates['tweets']
        with self.assertRaises(p.DatasetError):p.validate_stats(p.scale('twitter'),estimates)

    def test_access(self):
        for access,index in [('ALL',None),('index','idx_tweets_uid'),('ref','other')]:
            with self.assertRaises(p.DatasetError):
                p.validate_plan([1,'SIMPLE','tweets',None,access,None,index,4,'const',1],'idx_tweets_uid')
        row=[1,'SIMPLE','tweets',None,'ref',None,'idx_tweets_uid',4,'const',29]
        self.assertEqual(p.validate_plan(row,'idx_tweets_uid')['access'],'ref')

    def test_oltp_xml_without_launching(self):
        class Stop(Exception):pass
        for w in ('tpcc','twitter','ycsb','smallbank'):
            with self.subTest(workload=w),patch.object(o,'bb',side_effect=Stop):
                self.assertRaises(Stop,o.timed,w,30)
                self.assertRaises(Stop,o.timed,w,120)

if __name__=='__main__':unittest.main()

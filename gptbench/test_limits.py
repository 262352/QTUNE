import unittest
from native_limits import POOL, LOW, HIGH, JOIN, G, project

class LimitTest(unittest.TestCase):
    def test_native_steps(self):
        raw={POOL:5*G+G//4,LOW:54.5,HIGH:45,JOIN:64064,
             'key_cache_block_size':6400,'innodb_log_write_ahead_size':3128,
             'max_relay_log_size':91444966,'max_user_connections':2}
        info={k:dict(min_val=0,max_val=32*G,vartype='real' if k in (LOW,HIGH) else 'integer') for k in raw}
        out=project(raw,dict(chunk=G),info)
        self.assertEqual(out[POOL],5*G)
        self.assertEqual(out[LOW],45)
        self.assertEqual(out[JOIN],64000)
        self.assertEqual(out['key_cache_block_size'],6144)
        self.assertEqual(out['innodb_log_write_ahead_size'],4096)
        self.assertEqual(out['max_relay_log_size'],91443200)
        self.assertEqual(out['max_user_connections'],10)
        self.assertEqual(project(out,dict(chunk=G),info),out)

if __name__=='__main__':unittest.main()

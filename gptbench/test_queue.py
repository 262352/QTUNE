"""No live MySQL, service, or process control during these tests."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock
import continue_queue as cq
import official as o

class QueueTests(unittest.TestCase):
    def test_switch_requires_complete_history_and_unused_template(self):
        with tempfile.TemporaryDirectory() as tmp:
            d=Path(tmp)/'gpt38stream'
            (d/'tpcc').mkdir(parents=True)
            (d/'twitter').mkdir()
            (d.parent/'gpt38').mkdir()
            (d.parent/'gpt38/twitter.sql').write_bytes(b'abc')
            (d/'pid').write_text('42')
            s=dict(pid=42, workload='twitter',round=0,stage='coarse',state='restore template')
            (d/'status.json').write_text(json.dumps(s))
            (d/'queue.log').write_text('Reloading completed\n')
            self.assertFalse(cq.idle_window(d,42))
            (d/'import.json').write_text(json.dumps(dict(workload='twitter',bytes=3,total=3,complete=True)))
            (d/'restored.json').write_text('{"restored":true}')
            rows='round,phase\n'+''.join(f'{i},fine\n' for i in range(100))
            (d/'tpcc/rounds.csv').write_text(rows)
            self.assertFalse(cq.finished_tpcc(d))
            (d/'tpcc/rounds.csv').write_text(rows+'100,fine\n')
            (d/'tpcc/history.json').write_text(json.dumps([{}]*101))
            cq.verify_ready(d)
            for field,value in [('workload','tpcc'),('state','warmup'),('round',1),('pid',1)]:
                (d/'status.json').write_text(json.dumps({**s,field:value}))
                self.assertFalse(cq.idle_window(d,42))

    @patch('official.initialize_stats')
    def test_one_restore(self,initialize):
        def stage(w,phase,history):
            obj=Mock()
            obj.optimize.side_effect=lambda **kw: history.extend([{}]*(31 if phase=='coarse' else 70))
            return obj
        for w,preloaded,n in [('twitter',True,0),('twitter',False,1),('smallbank',False,1)]:
            with tempfile.TemporaryDirectory() as tmp, patch.object(o,'D',Path(tmp)), \
                 patch.object(o,'CONTINUOUS','continuous'), patch.object(o,'restore_dataset') as restore, \
                 patch.object(o,'sql',return_value=[['t']]), patch.object(o,'status'), \
                 patch.object(o,'Coarse',stage), patch.object(o,'Fine',stage):
                if preloaded:
                    (o.D/w).mkdir()
                    (o.D/'knowledge_collection').mkdir()
                    (o.D/w/'knowledge_collection').symlink_to(o.D/'knowledge_collection')
                o.run(w,preloaded)
                self.assertEqual(restore.call_count,n)
                initialize.assert_called_once_with(w)
                initialize.reset_mock()

    def test_tpch_throughput_with_upstream_driver(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(o,'status'), patch.object(o,'timed') as timed:
            timed.return_value=dict(throughput=3.25,mean_ms=500,p95_ms=900)
            d=o.Coarse.__new__(o.Coarse)
            d.w=d.test='tpch'
            d.out=Path(tmp)
            d.stage='coarse'
            d.history=[]
            d.best=float('inf')
            d.round=0
            d.timeout=10
            d.summary_path=tmp
            d.benchmark_latency=['tpch']
            d.benchmark_copy_db=[]
            d.target_knobs=[]
            d.dbms=Mock(failed_times=0,actual={},planned={})
            d.penalty=d.get_default_result()
            self.assertEqual(d.penalty,3.25)
            self.assertEqual(d.history[0]['cost'],-3.25)
            timed.return_value=dict(throughput=4.75,mean_ms=800,p95_ms=950)
            self.assertEqual(d.set_and_replay_ori({},0),-4.75)

if __name__=='__main__':unittest.main()

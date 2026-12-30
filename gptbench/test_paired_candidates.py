"""Offline regression tests for the paired queue. No live DB or API calls."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import paired_queue as q

MiB = 2**20
POOL = 'innodb_buffer_pool_size'
BASE = {POOL:str(128*MiB), 'innodb_buffer_pool_chunk_size':128*MiB}
CAP = {'chunk':1024*MiB, 'poolcap':8192*MiB}


class CandidateTests(unittest.TestCase):
    def test_startup_pool(self):
        for raw, want in [(128,128), (640,640), (1024,1024), (1280,2048), (2048,2048)]:
            req = {POOL:raw*MiB}
            self.assertEqual(q.startup_config(req, BASE, CAP, CAP['poolcap'])[POOL],want*MiB)
            self.assertEqual(req[POOL],raw*MiB)
        with self.assertRaises(q.InvalidCandidate):
            q.startup_config({POOL:1280*MiB},BASE,CAP,1536*MiB)

    def test_recovery(self):
        with patch.object(q,'activate',side_effect=ValueError('readback')), patch.object(q.a,'deploy') as deploy:
            with self.assertRaises(q.InvalidCandidate):
                q.activate_candidate('twitter',{POOL:1})
            deploy.assert_called_once_with({},True)
            deploy.side_effect = RuntimeError('cannot restore')
            with self.assertRaisesRegex(RuntimeError,'cannot restore'):
                q.activate_candidate('twitter',{POOL:1})
            with self.assertRaisesRegex(ValueError,'readback'):
                q.activate_candidate('twitter',{})

    def test_invalid_candidate_does_not_stop_next_round(self):
        names={'knob10':POOL}
        bounds={'knob10':{'max_value':CAP['poolcap']}}
        knob={'knob10':1280*MiB}
        ok=dict(round=2,valid=True,rate=25,cost=-25,metric={},
                selected_repeat=1,samples=[{'rate':25,'actual':{POOL:str(2048*MiB)}}])
        rows=[dict(round=0,valid=True,rate=10,cost=-10,metric={})]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            d=root/'agent/twitter'
            d.mkdir(parents=True)
            for f,v in [(root/'bounds.json',CAP),(d/'features.json',{}),(d/'initial.json',BASE)]:
                f.write_text(json.dumps(v))
            (d/'beams.jsonl').write_text(json.dumps(dict(layer=1,chosen=[knob,knob]))+'\n')
            with patch.multiple(q,P=root,N=2,SINGLE_TRIAL=True), patch.multiple(q.u,D=root,K=2), \
                 patch.multiple(q.search,D=root,catalog=q.search.catalog), patch.object(q.search,'init',return_value=(names,bounds)), \
                 patch.object(q,'check_budget',return_value=True), patch.object(q,'log'), \
                 patch.object(q,'evaluate',side_effect=[q.InvalidCandidate('readback'),ok]):
                q.agent('twitter',d,rows)
            self.assertFalse(rows[1]['valid'])
            self.assertEqual(q.picked(rows)['round'],2)
            self.assertEqual(rows[2]['requested_config'][POOL],1280*MiB)
            self.assertEqual(rows[2]['knob']['knob10'],2048*MiB)


if __name__=='__main__':
    unittest.main()

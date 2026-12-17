import unittest,tempfile,json,os
from unittest.mock import patch
from pathlib import Path
from types import SimpleNamespace
import checkpoint,core
class CheckpointTest(unittest.TestCase):
    def test_retry(self):
        with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,{'QTUNE_TRACE':d,'QTUNE_ENV':'','DEEPSEEK_API_KEY':'mock','QTUNE_USAGE':''}),patch('core.time.sleep'),patch('core.subprocess.run') as request:
            request.side_effect=[SimpleNamespace(returncode=0,stdout='{}\n429'),SimpleNamespace(returncode=0,stdout='{"choices":[{"message":{"content":"{}"}}]}\n200')]
            self.assertEqual(core.ask('test',{}),{})
            self.assertEqual(json.loads((Path(d)/'request-errors.jsonl').read_text())['status'],429)
    def test_reuse(self):
        with tempfile.TemporaryDirectory() as d,patch('checkpoint.time.sleep'):
            calls=[]
            def ask(p,t):
                calls.append(t)
                if len(calls)==2:raise core.ModelUnavailable('timeout')
                return {'ok':1}
            module=SimpleNamespace(ask=ask)
            module.council=lambda:[module.ask('test',i) for i in [1,2]]
            self.assertEqual(len(checkpoint.cached_council(Path(d),1,module,())),2)
            self.assertEqual(calls,[1,2,2])
            self.assertIs(module.ask,ask)

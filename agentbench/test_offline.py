"""Offline checks, no model calls or database writes."""
import unittest
import analytics
import upstream
import search

class Check(unittest.TestCase):
    def test_csv(self):
        for table,raw,width,index in [
            ('person_info',"1,2,3,text\\,\n",5,3),
            ('title',"3,\\text\\,,1,2010,,F624,,,,,1234\n",12,1)]:
            parsed=list(analytics.job_reader(table,[raw],width))
            self.assertEqual(len(parsed[0]),width)
            self.assertTrue(parsed[0][index].endswith('\\'))
        line='1,2,3,"quoted, \\"text\\"",\n'
        self.assertEqual(list(analytics.job_reader('person_info',[line],5))[0][3],'quoted, "text"')

    def test_rank(self):
        upstream.verify_source()
        rows=[dict(a=x,b='OFF') for x in (10,20,80)]
        self.assertEqual(upstream.rank(rows,dict(a={'min_value':1},b={'min_value':None})),[rows[1],rows[0]])
        self.assertEqual([len(upstream.template(k)) for k in upstream.FILES],[2]*3)

    def test_centroid_after_deduplication(self):
        domain={'a':{'min_value':1},'b':{'min_value':None}}
        x,y={'a':1,'b':'ON'},{'b':'OFF','a':5}
        self.assertEqual(search.rank_layer([x,dict(reversed(list(x.items()))),y],domain),[x,y])
        with self.assertRaises(ValueError):search.rank_layer([x,x],domain)

    def test_domains(self):
        detail={'a':dict(description='pool',type='integer',min=1024,max=4096,unit=1024)}
        limits=search.intervals(['a'],detail,dict(a=dict(min_value=100,max_value=5000,step=1024)))
        base={upstream.LOW:'10',upstream.HIGH:'90'}
        self.assertEqual(search.validate({'a':2050},limits,{'a':upstream.POOL},base),{'a':2048})
        for obj in ({},{'a':9000},{'a':'OFF'},{'a':-5}):
            with self.assertRaises(ValueError):
                search.validate(obj,limits,{'a':upstream.POOL},base)

    def test_repeated_candidates(self):
        import tempfile, progress
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp:
            d=Path(tmp)
            for x in [3,5,5,3]:
                upstream.append(d/'history.jsonl',dict(config={'k':x}))
            upstream.append(d/'beams.jsonl',dict(chosen=[{'k':5}]*2,
                            samples=[{'raw':{'k':5}}]*2+[{'rejected':'bad domain'}]))
            self.assertEqual(progress.diversity(d),
                dict(recommendations=2,distinct_raw=1,layers=1,duplicate_pairs=1,
                     distinct_measured=2,equal_to_default=1))

    def test_cache_prefix(self):
        calls=[]
        class C:
            def create(self,**kw):
                calls.append(kw['messages'][1]['content'])
                raise LookupError
        from unittest.mock import patch
        from types import SimpleNamespace
        mock=SimpleNamespace(chat=SimpleNamespace(completions=C()))
        with patch.object(upstream,'client',return_value=mock):
            for parent in [123,456]:
                with self.assertRaises(LookupError):
                    upstream.call('twitter','recommend',
                        dict(database_scale='a',hardware='b',database_kernel='c',workload_features='d'),
                        dict(knob='test',history='H',last_knob=parent,performance=parent,now_inner_metric='M',
                             db_metric='throughput'),'JSON')
        self.assertEqual(calls[0].split('123')[0],calls[1].split('456')[0])
        self.assertTrue('H' in calls[0] and '123' in calls[0] and calls[0]!=calls[1])

if __name__=='__main__':unittest.main()

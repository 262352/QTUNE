"""Run the upstream knowledge pipeline in an isolated copy. Never modify sources/GPTuner."""
import csv, json, os, shutil, time, shlex, sys, threading, concurrent.futures
from pathlib import Path
from core import ROOT, STATE, save
D=STATE/'gpt38'
SRC=ROOT/'sources/GPTuner'
DT=ROOT.parent/'DTune'
sys.path.insert(0,str(SRC/'src'))
from knowledge_handler.gpt import GPT
from knowledge_handler.knowledge_preparation import KGPre
from knowledge_handler.knowledge_transformation import KGTrans
from knowledge_handler.knowledge_update import KGUpdate
from space_optimizer.knob_selection import KnobSelection
from openai import OpenAI
K=D/'knowledge_collection/mysql'
TARGET=K/'target_knobs.txt'
def names():
    official=(SRC/'knowledge_collection/mysql/target_knobs.txt').read_text().split()
    with (DT/'vendor/DiagTune/resources/mysql_knobs_global.csv').open() as f:
        eligible={r['variable_name'] for r in csv.DictReader(f)}
    keys=[k for k in official if k in eligible]
    assert len(set(keys))==len(keys)==38 and len(official)==44 and len(eligible)==186
    return keys
def main():
    os.umask(0o077)
    os.chdir(D)
    if not K.exists():shutil.copytree(SRC/'knowledge_collection/mysql',K)
    if not Path('example_pool').exists():shutil.copytree(SRC/'example_pool','example_pool')
    keys=names()
    TARGET.write_text('\n'.join(keys)+'\n')
    env={}
    for line in (DT/'.env').read_text().splitlines():
        k,_,v=line.removeprefix('export ').partition('=')
        if k in ('DEEPSEEK_API_KEY','OPENAI_API_KEY') and v:env[k]=shlex.split(v)[0]
    model='deepseek-flash'
    base='https://api.deepseek.com'
    client=OpenAI(api_key=env.get('DEEPSEEK_API_KEY') or env['OPENAI_API_KEY'],base_url=base,timeout=100,max_retries=4)
    lock=threading.Lock()
    def call(self,prompt,json_format=True):
        messages=[dict(role='user',content=prompt)]
        opts={}
        if json_format:
            messages.insert(0,dict(role='system',content='You should output JSON.'))
            opts['response_format']=dict(type='json_object')
        for attempt in range(4):
            r=client.chat.completions.create(model=model,messages=messages,temperature=.5 if json_format else 1,extra_body={'thinking':{'type':'disabled'}},**opts)
            with lock,(D/'usage.jsonl').open('a') as f:
                print(json.dumps(dict(model=r.model,usage=r.usage.model_dump(),time=time.time())),file=f)
            s=r.choices[0].message.content
            if not json_format:return s
            try:return json.loads(s)
            except ValueError:continue
        raise ValueError('invalid JSON')
    GPT.get_GPT_response_json=call
    GPT.calc_token=lambda *args:0 # usage recorded directly from API
    kw=dict(db='mysql',api_base=base,api_key=client.api_key,model=model)
    KnobSelection(dbms=None,benchmark='tpcc',**kw).select_interdependent_all_knobs()
    assert TARGET.read_text().split()==keys
    pre,trans,update=KGPre(**kw),KGTrans(**kw),KGUpdate(**kw)
    # Serialize upstream shared JSON access, while retaining parallel API requests.
    gate=threading.Lock()
    def work(k):
        pre.pipeline(k)
        trans.pipeline(k)
        with gate:
            if k not in update.read_json_values():return update.pipeline(k)
        return update.pipeline(k)
    for i in range(1,6):
        with concurrent.futures.ThreadPoolExecutor(10) as pool:
            list(pool.map(work,keys))
        print('Completed knowledge pass',i,flush=True)
    (D/'knowledge.ready').touch()
if __name__=='__main__':main()

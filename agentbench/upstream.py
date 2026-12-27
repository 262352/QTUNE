"""Run pinned AgentTune templates and ranker without the example RDS/Flask transport."""
import ast, configparser, json, math, os, re, shlex, subprocess, time, textwrap
from functools import lru_cache
from openai import OpenAI
import httpx
from core import ROOT, STATE, sql, save

SRC=ROOT/'sources/AgentTune'
PIN='9b68872434665ef552b98999b05a785cb5d7aa4c'
MODEL='deepseek-flash'
D=STATE/'agent50'
cfg=configparser.ConfigParser()
cfg.read(SRC/'config.ini')
K=cfg.getint('configuration recommender','top_k')
R=cfg.getint('configuration recommender','node_count')
H=cfg.getint('configuration recommender','history_num')
N=cfg.getint('knob selector','knob_num')
assert (N,R,K,H)==(20,3,2,5)
POOL='innodb_buffer_pool_size'
LOW='innodb_max_dirty_pages_pct_lwm'
HIGH='innodb_max_dirty_pages_pct'
FILES={'select':'knob selector/knob_select.py','prune':'range pruner/range_pruner.py',
       'recommend':'configuration recommender/LLM_server.py'}

def verify_source():
    cmd=['git','-c','safe.directory='+str(SRC),'-C',str(SRC)]
    if subprocess.check_output(cmd+['rev-parse','HEAD'],text=True).strip()!=PIN:
        raise RuntimeError('check AgentTune revision')
    subprocess.run(cmd+['diff','--quiet','HEAD','--'],check=True)

def compact(x):
    return json.dumps(x,separators=(',',':'),sort_keys=True,allow_nan=False)

def append(path,x):
    with path.open('a') as f:
        print(compact(x),file=f,flush=True)
        os.fsync(f.fileno())

def read(path):
    return json.loads(path.read_text())

@lru_cache(None)
def template(stage):
    tree=ast.parse((SRC/FILES[stage]).read_text())
    strings=[n.value for n in ast.walk(tree) if isinstance(n,ast.Constant) and isinstance(n.value,str)]
    task=next(s for s in strings if 'Task Overview:' in s)
    system=next(s for s in strings if 'You are an experienced database administrators' in s)
    return system.strip(),textwrap.dedent(task).strip()

@lru_cache(None)
def client():
    env={}
    for line in (ROOT.parent/'DTune/.env').read_text().splitlines():
        key,_,val=line.removeprefix('export ').partition('=')
        if key in ('DEEPSEEK_API_KEY','OPENAI_API_KEY') and val:env[key]=shlex.split(val)[0]
    return OpenAI(api_key=env.get('DEEPSEEK_API_KEY') or env['OPENAI_API_KEY'],
                  base_url='https://api.deepseek.com',timeout=httpx.Timeout(100,connect=5),max_retries=3)

def call(w,stage,profile,fields,schema,layer=0,repair=''):
    system,task=template(stage)
    # Keep the identical task and output schema before the variable workload / history.
    task=task.split('Output Format:')[0].rstrip()
    head,tail=task.split('Task Overview:')
    prompt=('Task Overview:\n'+schema+'\n'+tail.strip()).format(**profile,**fields)
    if repair:prompt+='\nValidation feedback: '+repair[:500]
    response=client().chat.completions.create(model=MODEL,temperature=1 if stage=='recommend' else 0,
        top_p=.98 if stage=='recommend' else 1,extra_body={'thinking':{'type':'disabled'}},
        messages=[{'role':'system','content':system},{'role':'user','content':prompt}],
        response_format={'type':'json_object'},max_tokens=2200 if stage=='prune' else 950)
    u=response.usage.model_dump()
    hit=u.get('prompt_cache_hit_tokens')
    if hit is None:hit=(u.get('prompt_tokens_details') or {}).get('cached_tokens')
    miss=u.get('prompt_cache_miss_tokens')
    if miss is None and hit is not None:miss=u['prompt_tokens']-hit
    append(D/'usage.jsonl',dict(time=time.time(),workload=w,stage=stage,layer=layer,model=response.model,
           hit=hit,miss=miss,prompt=u['prompt_tokens'],completion=u['completion_tokens']))
    return json.loads(response.choices[0].message.content or '')

def catalog(v,fixed):
    short=read(SRC/'knob selector/candidate_knobs')
    long=read(SRC/'range pruner/knob_details.json')
    assert len(short)==100 and list(short)==list(long)
    blocked=set(fixed)|set(('expire_logs_days general_log log_output innodb_log_file_size '
             'automatic_sp_privileges explicit_defaults_for_timestamp div_precision_increment '
             'ngram_token_size ft_min_word_len innodb_ft_min_token_size default_week_format '
             'open_files_limit max_join_size binlog_row_image binlog_direct_non_transactional_updates').split())
    native={k.lower():(int(lo),int(hi)) for k,lo,hi in sql(
        "select variable_name,min_value,max_value from performance_schema.variables_info "
        "where min_value regexp '^[0-9]+$' and max_value regexp '^[0-9]+$'")}
    chunk=int(v['innodb_buffer_pool_instances'])*int(v['innodb_buffer_pool_chunk_size'])
    units={POOL:chunk,'read_buffer_size':4096,'sort_buffer_size':1,'join_buffer_size':128,
           'query_prealloc_size':1024,'max_heap_table_size':1024,'max_binlog_size':4096,
           'max_binlog_stmt_cache_size':4096,'key_cache_block_size':512,
           'range_alloc_block_size':1024,'transaction_prealloc_size':1024,'transaction_alloc_block_size':1024}
    floors={POOL:chunk,'innodb_io_capacity_max':int(v['innodb_io_capacity']),
            'table_open_cache':10,'max_user_connections':10}
    ceilings={'table_open_cache':int(v['open_files_limit'])//2,'innodb_log_write_ahead_size':int(v['innodb_page_size']),
              'innodb_page_cleaners':int(v['innodb_buffer_pool_instances']),
              'read_buffer_size':2**28,'join_buffer_size':2**28}
    names,brief,full={},{},{}
    for i,(k,d) in enumerate(short.items(),1):
        if k in blocked or k not in v:continue
        code='knob'+str(i)
        if 'min' in d:
            unit=units.get(k,1)
            lo,hi=native.get(k,(d['min'],d['max']))
            lo=max(lo,d['min'],floors.get(k,0))
            hi=min(hi,d['max'],ceilings.get(k,hi))
            lo=((lo+unit-1)//unit)*unit
            hi=(hi//unit)*unit
            if lo>=hi:continue
            d.update(min=lo,max=hi,unit=unit)
            if k=='innodb_log_write_ahead_size':d['powers_of_two']=True
        names[code]=k
        brief[code]=d
        full[code]={**long[k],**d,'description':long[k]['description']}
    return names,brief,full

def rank(candidates,intervals):
    # Upstream config_rank.py reads k as str. Provide typed settings to the exact function.
    path=SRC/'configuration recommender/config_rank.py'
    node=next(x for x in ast.parse(path.read_text()).body if isinstance(x,ast.FunctionDef) and x.name=='sort_list')
    scope=dict(json=json,DEFAULT_CONFIG=intervals,config={'configuration recommender':{'top_k':K}})
    exec(compile(ast.Module(body=[node],type_ignores=[]),str(path),'exec'),scope)
    return scope['sort_list']([compact(c) for c in candidates])

def actual(v,names):
    out={}
    for i,k in names.items():
        s=v[k]
        out[i]=int(float(s)) if re.fullmatch(r'[0-9]+(?:\.0+)?',s) else s
    return out

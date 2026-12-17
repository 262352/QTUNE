import sys,csv,json,zipfile,statistics as st
from pathlib import Path
d=Path(sys.argv[1])
def read(f):return list(csv.DictReader(open(d/f)))
c=read('confirm/effects.csv'); orig=read('effects.csv')
a=['<h2>45 秒独立复核</h2><p>每个负载单独预热 35 秒，依次运行默认、关闭专用日志写线程、默认、索引下探阈值设为 1、默认。每个候选与紧邻的两段默认配置均值比较。以下展示全部整体指标、短测筛出的模板，以及 W06 和 T28。复核仅一次，方向一致也不等于因果证明。</p><div><table><tr><th>负载</th><th>参数</th><th>指标</th><th>短测平均</th><th>复核默认均值<br>（相邻）</th><th>复核候选</th><th>复核变化</th></tr>']
for r in c:
 db,k,m=r['db'],r['knob'],r['metric']
 x=next(j for j in orig if (j['db'],j['knob'],j['metric'])==(db,k,m))
 if m not in ('W06','T28','tps','commit_ms','sql_ms_per_commit','p95') and x['screen']=='0':continue
 i=1 if k=='innodb_log_writer_threads' else 3
 if m[0] in 'WT':z={int(j['i']):float(j['ms']) for j in read('confirm/templates.csv') if j['db']==db and j['qid']==m}
 else:z={int(j['i']):float(j[m]) for j in read('confirm/runs.csv') if j['db']==db}
 b=(z[i-1]+z[i+1])/2
 y=float(r['first_pct'])
 assert abs(100*(z[i]/b-1)-y)<1e-5
 print(db,k[:9],m,round(float(x['avg_pct']),2),round(b,4),round(z[i],4),round(y,2))
 a.append(f'<tr><td>{db}</td><td>{k}</td><td>{m}</td><td>{float(x["avg_pct"]):+.2f}%</td><td>{b:.4f}</td><td>{z[i]:.4f}</td><td>{y:+.2f}%</td></tr>')
a.append('</table></div><p>执行计划对照覆盖 23 个 SELECT 模板，每个模板取 3 组代表性绑定、11 组设置。只有 W05 的访问特征随关闭 ICP、强制 MRR 两组设置发生变化。没有计时这两组设置，不能据此推断性能收益。</p>')
h=d/'sensitivity.html'
h.write_text(h.read_text().replace('</html>',''.join(a)+'</html>'))
with zipfile.ZipFile(d/'experiment.zip','w',zipfile.ZIP_DEFLATED) as z:
 for folder in [d,d/'confirm']:
  for f in folder.iterdir():
   if f.suffix in ['.csv','.json','.jsonl','.html','.log']:z.write(f,f.relative_to(d))
 for f in Path('clustering').glob('sense_*_v1.py'):z.write(f,str(f))

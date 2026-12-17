from pathlib import Path
import csv,json,sys,html,statistics
d=Path(sys.argv[1])
def read(f):return list(csv.DictReader(open(d/(f+'.csv'))))
e=read('effects'); q={r['qid']:r['sql'] for r in read('queries')}
p=json.load(open(d/'protocol.json'))
a=['''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Qtune · 参数敏感性</title>
<style>
body{background:#f4f7fa;color:#18324a;font:15px system-ui;margin:3% auto;padding:0 2%;max-width:1280px}
h1{letter-spacing:-1px}h2{margin:34px 0 10px}p{line-height:1.75}div{overflow:auto;max-height:72vh}
table{width:100%;border-spacing:3px;text-align:right}th,td{background:white;padding:9px;min-width:88px;font-variant-numeric:tabular-nums;border-radius:4px}
th{position:sticky;top:0;background:#19364d;color:white;text-align:center;z-index:2}td:first-child{position:sticky;left:0;text-align:left;z-index:1;max-width:290px;min-width:200px}small{display:block;font-size:12px;color:#51677b}
th small{color:#bed9ed}button{border:1px solid #225776;background:#fff;color:#225776;padding:8px 12px;border-radius:6px;cursor:pointer}
.good{background:#b8ecd8;color:#115d4a}.bad{background:#ffd9c7;color:#8f3110}.weak{color:#60768a}summary{cursor:pointer}code{word-break:break-word;white-space:normal}body.only .weak{color:transparent;background:#ebf0f4}body.only .weak small{visibility:hidden}
</style>
<h1>Qtune · 单参数敏感性</h1><p>MySQL 8.0 · BenchBase · 10 个终端 · 每个负载预热 35 秒，5 次基线，6 个参数各 2 次，单次 15 秒。<br>
每格为相对两侧默认配置线性插值的变化，两次均值在上，正序与逆序在下。TPS 越高越好，其余越低越好。点击模板名称可查看 SQL。<br>
绿色表示改善，橙色表示退化。着色要求两次方向相同，绝对变化均超过 2 倍基线变异系数和最低门槛（TPS 1%，其他 3%），每段模板至少 100 次调用。灰色表示证据不足。此规则用于初筛，不代表统计显著性。</p>
<button onclick="document.body.classList.toggle('only')">切换全部数据 / 仅显示通过初筛的变化</button>''']
for db,title in [('twitter','Twitter'),('tpcc','TPC-C')]:
 m={(r['metric'],r['knob']):r for r in e if r['db']==db}
 if not m:continue
 labels={'tps':'TPS','p95':'P95 / ms','commit_ms':'COMMIT / ms','sql_ms_per_commit':'累计 SQL 时间 / 提交次数 (ms)'}
 a.append('<h2>'+title+'</h2><div><table><thead><tr><th>指标 / 模板<small>基线均值 · CV</small></th>')
 for k,v in p['tests'].items():
  a.append('<th>'+k.removeprefix('innodb_').replace('_','<wbr>_')+f'<small>{p["base"][k]} → {v}</small></th>')
 a.append('</tr></thead><tbody>')
 for name in list(labels)+sorted({r for r,k in m if r in q}):
  r=next(v for (j,k),v in m.items() if j==name)
  t=labels.get(name)
  if not t:
   s=html.escape(q[name])
   t='<details><summary>'+name+' · '+s[:21]+'…</summary><code>'+s+'</code></details>'
  a.append(f'<tr><td>{t}<small>{float(r["base_mean"]):.4f} · {float(r["base_cv_pct"]):.1f}%</small></td>')
  for k in p['tests']:
   r=m.get((name,k))
   if not r or not r['second_pct']:a.append('<td>—</td>');continue
   x=float(r['avg_pct'])
   cls='weak' if r['screen']=='0' else ('good' if (x>0)==(name=='tps') else 'bad')
   a.append(f'<td class="{cls}">{x:+.1f}%<small>{float(r["first_pct"]):+.1f} / {float(r["second_pct"]):+.1f}</small></td>')
  a.append('</tr>')
 a.append('</tbody></table></div>')
a.append('<p>测量期间数据库持续写入，未重置数据。模板均值来自 Performance Schema，包含客户端启动阶段的少量请求。BenchBase 独立统计测量期 TPS。执行计划对照和原始结果见同目录 CSV。</p></html>')
(d/'sensitivity.html').write_text(''.join(a))

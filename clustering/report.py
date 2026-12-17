"""Render a standalone report for group.py results."""
import json
import sys
from pathlib import Path

HTML="""<!doctype html><html lang="zh"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Qtune · 查询与旋钮联合分组</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f4f6f9;color:#162a44;font:15px/1.65 system-ui,sans-serif}
main{max-width:1170px;margin:auto;padding:36px 4%}small{color:#516984;letter-spacing:.05em}
h1{font-size:clamp(24px,4vw,36px);margin:12px 0}h2{margin:2px 0 15px}
nav{display:flex;gap:6px;flex-wrap:wrap;margin:20px 0}button{font:inherit;padding:8px 15px;border:1px solid #c4cddc;border-radius:7px;background:white;color:inherit;cursor:pointer}
button.active{background:#143861;color:white}section{display:grid;grid-template-columns:1fr 1fr;gap:18px}
article,aside{background:white;padding:22px;border-radius:12px;border:1px solid #dfe5ed;min-width:0}
p{margin:8px 0 15px}b{font-weight:650}code{font-size:14px;overflow-wrap:anywhere;display:block}
.chip{font:13px monospace;padding:5px 7px;margin:3px 3px 3px 0;background:#dbf3eb;border:0;color:#075843}
.muted .chip{background:#eaeff6;color:#52647d}.chip.active{color:white;background:#126b59}
aside{margin:18px 0;border-left:4px solid #127966}summary{cursor:pointer}h3{font-size:16px;margin:5px 0}
.group{border-top:1px solid #dde4ed;padding:12px 0}#intro{max-width:880px;color:#435a75}
@media(max-width:780px){section{grid-template-columns:1fr}article{padding:16px}}</style>
<main><small id="meta"></small><h1>查询和旋钮能一起分组吗？</h1>
<p id="intro">每个标签代表一个查询模板。点击编号查看原始弱标签与执行计划。绿色代表分组成员，灰色表示当前方法没有给出关联。分数是组内分配权重，不代表实际收益。</p>
<nav id="tabs"></nav><p id="note"></p><section id="cards"></section>
<aside id="detail">点击查询编号，查看证据。</aside>
<small>Twitter 使用 BenchBase 表结构和合成数据。结果只说明当前参数目录、抽样绑定与计划特征的覆盖情况。普通 EXPLAIN 不提供响应时间或吞吐量。</small>
</main><script>
const d=DATA_HERE, $=id=>document.getElementById(id);
const names={raw:'全部标签',local:'仅局部旋钮',plan:'计划核对',access:'对照 · 访问方式'};
const notes={raw:'历史 DeepSeek 标签直接连边。共享旋钮可能将大量无关查询放入同一组。',local:'仅保留排序、连接、临时表和顺序读缓冲四个局部旋钮。未覆盖模板不强制分组。',plan:'检查计划是否支持局部标签，并补入七组会话优化器设置中实际改变所选计划特征的项。缺少证据不代表没有优化空间。',access:'用写入、加锁读取和首个绑定的访问方式直接分组。此对照只能说明查询执行方式相似，不能证明适合同一配置。'};
$('meta').textContent='QTUNE   /   MySQL '+d.mysql+'   /   '+d.explain_count+' EXPLAIN';
function add(p,tag,s,cls=''){let el=document.createElement(tag);el.textContent=s;el.className=cls;p.appendChild(el);return el}
function inspect(q,x){
 document.querySelectorAll('.chip').forEach(b=>b.classList.toggle('active',b.dataset.q===q));
 const box=$('detail');box.replaceChildren();add(box,'h3',q+' · '+x.access);
 add(box,'code',x.sql);add(box,'p','原始标签  '+x.raw.join(' / '));
 add(box,'b','计划核对留下的关联  '+(Object.keys(x.verified).join(' / ')||'无'));
 for(const [i,v] of x.plans.entries())add(box,'code','绑定 '+(i+1)+' · '+v.tables.map(t=>t.filter(Boolean).join(' / ')).join(' → ')+'   '+v.flags.join(' ')+'   '+v.changes.join(' '));
}
function draw(key){
 $('cards').replaceChildren();$('note').textContent=notes[key];$('tabs').replaceChildren();
 for(const [k,n] of Object.entries(names))add($('tabs'),'button',n,k===key?'active':'').onclick=()=>draw(k);
 for(const [w,r] of Object.entries(d.workloads)){
 const g=r.modes[key],a=add($('cards'),'article','');
 add(a,'h2',w==='tpcc'?'TPC-C':'Twitter');
 add(a,'p','覆盖 '+g.covered+' / '+Object.keys(r.queries).length+'　多查询组 '+g.shared_groups+'　重叠模板 '+g.overlapping);
 function chip(p,q,weight){let b=add(p,'button',q+(weight<1?' · '+weight.toFixed(2):''),'chip');b.dataset.q=q;b.onclick=()=>inspect(q,r.queries[q]);}
 for(const c of g.clusters){let block=add(a,'div','','group');add(block,'code',c.knobs.join(' + '));for(const [q,v] of Object.entries(c.members))chip(block,q,v)}
 if(g.unassigned.length){let m=add(a,'div','','muted group');add(m,'b','未分组');add(m,'br','');for(const q of g.unassigned)chip(m,q,1)}
 }
}
draw('local');inspect('T20',d.workloads.tpcc.queries.T20);
</script></html>"""

if __name__=="__main__":
    path=Path(sys.argv[1]) if len(sys.argv)>1 else Path(__file__).resolve().parents[1]/"state/clustering/results.json"
    payload=json.dumps(json.loads(path.read_text(encoding="utf-8")),sort_keys=True,ensure_ascii=True).replace("<",r"\u003c")
    path.with_suffix(".html").write_text(HTML.replace("DATA_HERE",payload),encoding="utf-8")

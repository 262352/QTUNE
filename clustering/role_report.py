"""Standalone comparison of plan profiles, no SQL or instance details."""
import json
from collections import Counter
from pathlib import Path
import sys
path=Path(sys.argv[1]) if len(sys.argv)>1 else Path(__file__).resolve().parents[1]/"state/clustering/roles.json"
items=json.loads(path.read_text())
columns=dict(point="单点访问",lookup="索引查找",range="范围访问",scan="扫描",join="连接",sort="额外排序",
             temp="临时结构",aggregate="聚合/去重",locking="加锁读",write="写入",window="窗口",unknown="未知")
out=['''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Qtune · 执行计划指纹</title><style>
body{max-width:1150px;margin:28px auto;padding:0 18px;background:#f8fbfc;color:#183448;font:15px/1.6 system-ui}
article{overflow:auto;background:white;border-radius:9px}table{border-spacing:4px;min-width:830px;width:100%;font-size:14px}
td,th{text-align:center;padding:2px 5px;white-space:nowrap}tr:hover th{background:#ffe6a0}
td{background:#f3f6fa;color:#8a9aa9;border-radius:3px}td.mark{background:#cff0ea;color:#005847}
td.multi{background:#126554;color:white}small{color:#526d81}h2{margin-bottom:0}p{margin-top:5px}
</style><small>QTUNE / MySQL 8.0.46</small><h1>同一套执行特征，三类工作负载</h1>
<p>每行是一种计划指纹。绿色数字表示计划结构中出现的次数，深色表示多次。聚合/去重、写入、窗口和加锁读只记录有无。数字不是耗时、运行次数或调参收益。</p>''']
for prefix,title in [('T','TPC-C'),('W','Twitter · 合成数据'),('H','TPC-H · SF 0.01')]:
    batch={q:d for q,d in items.items() if q.startswith(prefix)}
    groups={}
    for q,d in batch.items():
        for profile in d["profiles"]:
            key=tuple(profile.get(t,0) for t in columns)
            groups.setdefault(key,[]).append(q)
    out.append(f'<h2>{title}</h2><p>{len(batch)} 条模板 · {sum(d["samples"] for d in batch.values())} 份计划 · {len(groups)} 种指纹</p>')
    out.append('<article><table><tr><th>模板编号</th>'+''.join('<th>'+n+'</th>' for n in columns.values())+'</tr>')
    for key,qs in groups.items():
        names='<br>'.join(' '.join(qs[i:i+4]) for i in range(0,len(qs),4))
        cells=''.join('<td class="'+('multi' if v>1 else 'mark')+'">'+str(v)+'</td>' if v else '<td>·</td>' for v in key)
        out.append('<tr><th>'+names+'</th>'+cells+'</tr>')
    out.append('</table></article>')
out.append('<p>单点访问含 eq_ref，表示每次查找至多一行。范围访问是 MySQL 报告的 range，可能只访问一行。连接数根据 nested_loop 的输入数推算。临时结构来自物化或临时表标记，不能据此判定已溢写磁盘。</p></html>')
path.with_suffix(".html").write_text(''.join(out),encoding="utf-8")

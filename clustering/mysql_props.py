from pathlib import Path
from bs4 import BeautifulSoup
from collections import Counter
import json,csv,re,sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from core import STATE,SRC,sql
root=STATE/'mysql8docs'
url='https://dev.mysql.com/doc/refman/8.0/en/'
def text(tag):return ' '.join(tag.stripped_strings).strip()
def parse():
 docs={}
 for tr in BeautifulSoup((root/'list.html').read_text(),'html.parser').select('tr'):
  a=tr.select_one('a[href*="#sysvar_"]')
  cells=[text(t) for t in tr.select('td')]
  if len(cells)!=6 or cells[2]!='Yes':continue
  if not a:
   k=text(tr.th).lower().replace('-','_')
   a=tr.select_one('a[href]')
   docs.setdefault(k,dict(url=url+(a['href'] if a else 'server-option-variable-reference.html'),scope=cells[4],dynamic=cells[5],option_file=cells[1],cli=cells[0]))
   continue
  k=text(a).lower().replace('-','_')
  docs[k]=dict(url=url+a['href'],scope=cells[4],dynamic=cells[5],option_file=cells[1],cli=cells[0])
 for path in root.glob('*.html'):
  if path.name=='list.html':continue
  page=BeautifulSoup(path.read_text(),'html.parser')
  for t in page.select('table[summary^="Properties for "]'):
   fields={text(tr.th):text(tr.td) for tr in t.select('tr') if tr.th and tr.td}
   if 'System Variable' not in fields:continue
   k=fields['System Variable'].lower()
   if k not in docs:
    if not page.find('a',attrs={'name':'sysvar_'+k}):continue
    docs[k]=dict(url=url+path.name+'#sysvar_'+k,option_file='unknown',cli='Yes' if 'Command-Line Format' in fields else '')
   r=docs[k]
   for label,key in [('Scope','scope'),('Dynamic','dynamic'),('Type','type'),('Default Value','default'),('Minimum Value','doc_min'),('Maximum Value','doc_max'),('Block Size','block'),('Valid Values','choices'),('Command-Line Format','command')]:
    if fields.get(label):r[key]=fields[label]
   ps=t.parent.find_next_siblings('p',limit=3)
   r['description']=' '.join(' '.join(p.stripped_strings) for p in ps)[:1600]
  for a in page.select('a[name^="sysvar_"],a[name="option_mysqld_innodb-dedicated-server"]'):
   k=a['name'].removeprefix('sysvar_').removeprefix('option_mysqld_').replace('-','_')
   item=a.find_parent('li')
   if k in docs and not docs[k].get('description') and item:
    docs[k]['description']=' '.join(text(p) for p in item.find_all('p',recursive=False)[1:4])[:1500]
 (root/'properties.json').write_text(json.dumps(docs,indent=1))
 print(len(docs),sum('description' in r for r in docs.values()))
if __name__=='__main__':parse()

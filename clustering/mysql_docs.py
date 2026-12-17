from pathlib import Path
from bs4 import BeautifulSoup
import concurrent.futures as cf,urllib.request as req,re
root=Path(__file__).resolve().parents[1]/'state/mysql8docs'
root.mkdir(exist_ok=True)
def fetch(name):
 assert re.fullmatch('[a-z0-9-]+.html',name)
 p=root/('list.html' if name=='server-option-variable-reference.html' else name)
 if not p.exists():
  try:
   raw=req.urlopen('https://dev.mysql.com/doc/refman/8.0/en/'+name,timeout=25).read()
   if b'sysvar_' in raw:p.write_bytes(raw)
   else:print('missing',name)
  except Exception as e:print(name,str(e))
fetch('server-option-variable-reference.html')
s=BeautifulSoup((root/'list.html').read_text(),'html.parser')
names={a['href'].split('#')[0] for a in s.select('tr a[href*="#sysvar_"]')}
with cf.ThreadPoolExecutor(3) as pool:list(pool.map(fetch,sorted(names)))
print(len(list(root.glob('*.html'))))

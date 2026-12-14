"""Rebuild a local research corpus at fixed public revisions. Never run vendored code."""
import argparse
import ast
import hashlib
import json
from pathlib import Path
import subprocess
from core import ROOT,SRC,STATE,KNOBS,save,catalog


def git(p,*args):
    return subprocess.check_output(["git","-C",str(p),*args],text=True).strip()


def index(fetch=False):
    SRC.mkdir(exist_ok=True)
    out={}
    for name,(slug,sha) in json.loads((ROOT/"sources.json").read_text()).items():
        path=SRC/name
        if not path.exists() and fetch:
            path.mkdir()
            git(path,"init","-q")
            git(path,"remote","add","origin","https://github.com/"+slug+".git")
        if fetch and (path/".git").exists() and subprocess.call(
                ["git","-C",str(path),"rev-parse","--verify","--quiet","HEAD"],stdout=subprocess.DEVNULL):
            git(path,"fetch","--depth=1","origin",sha)
            git(path,"checkout","-q","--detach","FETCH_HEAD")
        if git(path,"rev-parse","HEAD")!=sha:
            raise RuntimeError("Check source revision: "+name)
        files=git(path,"ls-files").splitlines()
        out[name]=dict(commit=sha,files=files)
        print(name,len(files))
    rules=[]
    tree=ast.parse((SRC/"CATune/src/rules/rule_lists.py").read_text())
    for node in tree.body:
        if isinstance(node,ast.Assign) and isinstance(node.targets[0],ast.Name) and node.targets[0].id.startswith("rule_v"):
            for a,op,b in ast.literal_eval(node.value):
                rules.append(dict(group=node.targets[0].id,left=a,op=op,right=b,
                                  source="CATune/src/rules/rule_lists.py",engine="postgres"))
    save(STATE/"catune_rules.json",rules)
    save(STATE/"inventory.json",out)
    save(STATE/"mysql_notes.json",catalog())
    print("CATune versioned PostgreSQL rules (reference only)",len(rules))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--fetch",action="store_true")
    index(p.parse_args().fetch)

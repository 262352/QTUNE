"""Once-only weak supervision. Clustering never calls annotate or fits the encoder."""
import fcntl
import hashlib
import itertools
import math
import re
import torch
from torch import nn
from torch.nn import functional as F
from core import KNOBS, STATE, training_data, save

MODEL = STATE/"model.pt"
torch.set_num_threads(2)


def vector(s):
    words = re.findall(r"[a-z_][a-z_0-9]*|[=<>?]",s.lower().replace(chr(96),""))
    x = torch.zeros(512)
    for t in words + [" ".join(pair) for pair in zip(words,words[1:])]:
        x[int(hashlib.sha256(t.encode()).hexdigest()[:8],16)%480] += 1
    for j,w in enumerate("select insert update delete from where set group sum count distinct order by limit for join".split()):
        x[480+j] = 3 * int(w in words)
    return F.normalize(x,dim=0)


class Align(nn.Module):
    def __init__(self):
        super().__init__()
        self.enc = nn.Sequential(nn.Linear(512,96),nn.ReLU(),nn.Linear(96,32))
        self.head = nn.Linear(32,len(KNOBS))

    def forward(self,x):
        z = F.normalize(self.enc(x),dim=1)
        return z, self.head(z)


def pairs(y):
    # Universal labels still supervise the head, but cannot distinguish queries.
    y = y*(y.sum(0)<len(y))
    known = (y.sum(1)>0).float()
    common = y@y.T
    idf = torch.log((len(y)+1)/(1+y.sum(0)))+.05
    shared = (y*idf)@y.T
    size = (y*idf).sum(1)
    jacc = shared/(size[:,None]+size[None,:]-shared).clamp_min(.01)
    pos = (common>0).float()
    w = torch.where(pos.bool(),jacc.clamp_min(.05),.35)
    return pos,w*known[:,None]*known[None,:]


def train(include_live=False, model=MODEL, provider=training_data):
    with (STATE/"training.lock").open("w") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if model.exists():
            print("Frozen model already exists. No API call or retraining.")
            return
        torch.manual_seed(2026)
        rows,labels = provider(include_live)
        x = torch.stack([vector(r["sql"]) for r in rows])
        y = torch.tensor([[float(k in labels[r["id"]]) for k in KNOBS] for r in rows])
        pos,w = pairs(y)
        idx = torch.triu_indices(len(rows),len(rows),offset=1).unbind()
        target = pos[idx]
        valid=w[idx]>0
        if not valid.any() or target[valid].min()==target[valid].max():
            raise ValueError("Need both positive and negative pairs")
        net = Align()
        opt = torch.optim.AdamW(net.parameters(),lr=.005)
        for _ in range(140):
            z,h = net(x)
            sim = (z@z.T)[idx]
            # Soft overlap and signed pair constraints; auxiliary multi-label prediction.
            contrast = target*(1-sim).square()+(1-target)*F.relu(sim-.1).square()
            loss = (contrast*w[idx]).sum()/w[idx].sum()+F.binary_cross_entropy_with_logits(h*5,y)
            opt.zero_grad()
            loss.backward()
            opt.step()
        meta = dict(templates=len(rows),positive=int(target.sum()),negative=int((1-target[valid]).sum()),ignored=int((~valid).sum()),
                    universal=[k for k,count in zip(KNOBS,y.sum(0)) if count==len(y)],
                    train_loss=float(loss.detach()),knobs=KNOBS)
        save(STATE/("offline.json" if model==MODEL else model.stem+".json"),meta)
        tmp = model.with_suffix(".tmp")
        torch.save({"state":net.state_dict(),"meta":meta,"support":y.sum(0)},tmp)
        tmp.replace(model)
        print(meta)


def agglomerate(z,threshold=.68,limit=5):
    if limit<1 or not -1<=threshold<=1:
        raise ValueError("invalid clustering parameters")
    sim = (z@z.T).tolist()
    groups = {i:[i] for i in range(len(z))}
    scores = {(i,j):sim[i][j] for i,j in itertools.combinations(groups,2)}
    while scores:
        i,j = max(scores,key=scores.get)
        if len(groups)<=limit and scores[i,j]<threshold:
            break
        a,b=len(groups[i]),len(groups[j])
        groups[i]+=groups.pop(j)
        scores.pop((i,j))
        for k in groups:
            if k!=i:
                p,q=tuple(sorted((i,k))),tuple(sorted((j,k)))
                scores[p]=(a*scores[p]+b*scores.pop(q))/(a+b)
    return list(groups.values())


@torch.no_grad()
def infer(rows,threshold=.68,limit=5,model=MODEL):
    blob = torch.load(model,map_location="cpu",weights_only=True)
    if blob["meta"]["knobs"]!=KNOBS:
        raise ValueError("Frozen catalog mismatch")
    net=Align()
    net.load_state_dict(blob["state"])
    net.eval()
    z,h=net(torch.stack([vector(r["sql"]) for r in rows]))
    probs=torch.sigmoid(h*5)*(blob["support"]>0)
    result=[]
    for group in agglomerate(z,threshold,limit):
        members=[]
        for i in group:
            scores={k:round(p,4) for k,p in zip(KNOBS,probs[i].tolist()) if p>=.35}
            members.append(dict(rows[i],alignment=scores))
        result.append(members)
    return result

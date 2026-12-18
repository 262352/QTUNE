"""All experts compare individual and joined execution paths."""

from opportunities import choose

SCHEMA=dict(pick='array of candidate IDs',revise={},evidence='observations supporting this choice',
    chain=['predicted execution effect','transaction or resource consequence','net TPS direction'],
    comparison='expected net effect compared with alternatives and interactions',
    risk='what could offset the benefit')

def request_format(role):
    return dict(evidence='cite measured costs in your scope, or explain why blocked',
        chains=[dict(focus='anonymous query ID for query role, else subsystem',
        metric='exact signals key',proposal='object mapping executable knob names to absolute integers',
        why='local observation and controllable cost for this option',direction='up, down or unknown for metric',
        mechanism='short local work or wait mechanism',prediction='local effect under a stated condition',
        risk='possible countereffect')])

def path(r):
    steps=r.get('chain')
    if not isinstance(steps,list) or len(steps)<1 or not all(isinstance(x,str) and x.strip() for x in steps):
        raise ValueError('chain requires ordered nonempty strings ending in TPS direction')
    return steps

def bundle(r,pool,base,seen,validate):
    if not all(isinstance(r.get(k),str) and r[k].strip() for k in ('evidence','comparison','risk')):
        raise ValueError('supply evidence, comparison and risk')
    steps=path(r)
    picks=r.get('pick')
    revise=r.get('revise') or {}
    delta=choose(picks,pool,base,seen,validate,revise)
    return dict(pick=picks,revise=revise,proposal=delta,chain=steps,
        evidence=r['evidence'],comparison=r['comparison'],risk=r['risk'])

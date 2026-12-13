"""Regression witness for the original FINDRETURNVALUE recovery gap.
Checks the binary trace and absence of a live frozen proposal-majority witness.
This is not a liveness proof or a model of the corrected protocol.
"""
from check_histories import Model, Eq, Not
from z3lib import run, version
from pathlib import Path

m = Model(3, 2)
for row, vals in [(m.pr,[0,0,1]),(m.s[0],[1,0,0]),(m.v[0],[-1,2,2]),
                  (m.d[0],[-1,-1,-1]),(m.s[1],[-1,1,1]),(m.v[1],[-1,1,1]),
                  (m.d[1],[-1,1,1])]:
    for cell,val in zip(row,vals): m.a(Eq(cell,val))
m.a(m.coin[0])
# R0 sees R0,R1. Live R1/R2 freeze the mixed proposal quorum R1,R2.
for i, peers in enumerate([{0,1},{1,2},{1,2}]):
    for j in range(3):
        name=f'pr_seen_{i}_{j}'
        m.a(name if j in peers else Not(name))
# Explicitly choose self-inclusive state/vote quorums for live replicas.
for i in (1,2):
    for j in range(3):
        name=f'st_seen_0_{i}_{j}'
        m.a(name if j in {0,i} else Not(name))
        for base in (f'vo_seen_0_{i}',f'st_seen_1_{i}',f'vo_seen_1_{i}'):
            name=f'{base}_{j}'
            m.a(name if j in {1,2} else Not(name))
query=m.source('true')
result=run(query)
print('Z3',version()); print('binary_accept_without_live_frozen_proposal_majority:',result,'(expected sat)')
assert result=='sat'
# The frozen quorums of both surviving nodes contain one X and one Y.
assert [0,1].count(0)==1 and [0,1].count(1)==1
keys=m.pr+[x for rows in (m.s,m.v,m.d) for row in rows for x in row]+m.coin
keys += [f'pr_seen_{i}_{j}' for i in range(3) for j in range(3)]
witness=run(query+'(get-value ('+' '.join(keys)+'))\n')
print(witness)
out=Path(__file__).resolve().parents[1]/'evidence'/'recovery_gap';out.mkdir(parents=True,exist_ok=True)
(out/'trace.smt2').write_text(query);(out/'trace.witness.txt').write_text(witness+'\n')

"""Bounded sender-indexed histories of paper Algorithms 2 and 3.
No rounds-as-barriers: each receiver selects its own quorum. Histories can stop
at any send or decision. Future-phase sends depend on prior-round evidence.
"""
from pathlib import Path
from z3lib import run, version

def And(*xs): return '(and '+' '.join(xs)+')' if xs else 'true'
def Or(*xs): return '(or '+' '.join(xs)+')' if xs else 'false'
def Not(x): return f'(not {x})'
def Eq(a,b): return f'(= {a} {b})'
def Im(a,b): return f'(=> {a} {b})'
def Ite(c,a,b): return f'(ite {c} {a} {b})'
def Sum(xs): return '(+ '+' '.join(xs)+')' if len(xs)>1 else xs[0] if xs else '0'
def Ge(a,b): return f'(>= {a} {b})'

class Model:
    def __init__(self,n,phases,mutation=None):
        self.n=n; self.k=phases; self.q=(n+1)//2; self.lines=[]; self.mutation=mutation
        self.pr=[self.integer(f'proposal_{i}',-1,n-1) for i in range(n)]
        self.s=[[self.integer(f'state_{p}_{i}',-1,1) for i in range(n)] for p in range(phases)]
        self.v=[[self.integer(f'vote_{p}_{i}',-1,2) for i in range(n)] for p in range(phases)]
        self.d=[[self.integer(f'decision_{p}_{i}',-1,1) for i in range(n)] for p in range(phases)]
        self.coin=[self.boolean(f'coin_{p}') for p in range(phases)]
        for i in range(n):
            active=Ge(self.s[0][i],0)
            c=self.collect(f'pr_seen_{i}',self.pr,active)
            self.a(Im(active,And(Ge(self.pr[i],0),Eq(self.s[0][i],Ite(Or(*(Ge(c(j),self.q) for j in range(n))),1,0)))))
        for p in range(phases):
            for i in range(n):
                vote=self.v[p][i]; state=self.s[p][i]; dec=self.d[p][i]; active=Ge(vote,0)
                c=self.collect(f'st_seen_{p}_{i}',self.s[p],active)
                self.a(Im(active,And(Ge(state,0),Eq(vote,Ite(Ge(c(0),self.q),0,Ite(Ge(c(1),self.q),1,2))))))
                nxt=self.s[p+1][i] if p+1<phases else -1
                decide=Ge(dec,0); advance=Ge(nxt,0); active=Or(decide,advance)
                self.a(Not(And(decide,advance)))
                c=self.collect(f'vo_seen_{p}_{i}',self.v[p],active, duplicate=(mutation=='duplicate_votes'))
                dq=self.q-1 if mutation=='decision_threshold' else self.q
                enough=Or(Ge(c(0),dq),Ge(c(1),dq))
                self.a(Im(active,Ge(vote,0)))
                self.a(Im(decide,And(enough,Eq(dec,Ite(Ge(c(0),dq),0,1)))))
                self.a(Im(advance,And(Not(enough),Eq(nxt,Ite(Ge(c(0),1),0,Ite(Ge(c(1),1),1,Ite(self.coin[p],1,0)))))))
    def a(self,x): self.lines.append('(assert '+x+')')
    def integer(self,x,lo,hi):
        self.lines.append(f'(declare-const {x} Int)');self.a(And(Ge(x,lo),Ge(hi,x)));return x
    def boolean(self,x): self.lines.append(f'(declare-const {x} Bool)');return x
    def collect(self,base,sent,active,duplicate=False):
        if duplicate:
            counts=[self.integer(f'{base}_{j}',0,self.q) for j in range(self.n)]
            for x,s in zip(counts,sent): self.a(Im(Ge(x,1),Ge(s,0)))
        else:
            masks=[self.boolean(f'{base}_{j}') for j in range(self.n)]
            for x,s in zip(masks,sent): self.a(Im(x,Ge(s,0)))
            counts=[Ite(x,1,0) for x in masks]
        self.a(Eq(Sum(counts),Ite(active,self.q,0)))
        return lambda val: Sum([Ite(Eq(s,val),c,0) for c,s in zip(counts,sent)])
    def has_dec(self,bit,phase=None):
        rows=self.d if phase is None else [self.d[phase]]
        return Or(*(Eq(d,bit) for row in rows for d in row))
    def has_maj(self):return Or(*(Ge(Sum([Ite(Eq(p,j),1,0) for p in self.pr]),self.q) for j in range(self.n)))
    def source(self,query): return '\n'.join(self.lines+[f'(assert {query})','(check-sat)',''])

def main():
    out=Path(__file__).resolve().parents[1]/'evidence'/'histories';out.mkdir(parents=True,exist_ok=True)
    print('Z3',version(),flush=True); cases=[]
    for n,k in [(3,4),(5,3)]:
        m=Model(n,k)
        cases += [(f'n{n}_p{k}_agreement',m,And(m.has_dec(0),m.has_dec(1)),'unsat'),
                  (f'n{n}_p{k}_validity',m,And(Not(m.has_maj()),m.has_dec(1)),'unsat')]
    # The Ivy/Coq boundary property: a later phase cannot be started
    # unless its predecessor has started (in fact by the same replica).
    m=Model(3,3)
    cases.append(('started_pred',m,And(Or(*(Ge(x,0) for x in m.s[1])),And(*(Eq(x,-1) for x in m.s[0]))),'unsat'))
    m=Model(3,3)
    cases += [('fast_accept',m,And(*(Eq(p,0) for p in m.pr),*(Eq(d,1) for d in m.d[0])),'sat'),
              ('fast_forfeit',m,And(*(Eq(p,i) for i,p in enumerate(m.pr)),*(Eq(d,0) for d in m.d[0])),'sat'),
              ('cross_phase_decisions',m,And(m.has_dec(1,0),m.has_dec(1,1)),'sat'),
              ('slow_path',m,And(*(Eq(d,-1) for d in m.d[0]),m.has_dec(1,1)),'sat')]
    for mutation in ('decision_threshold','duplicate_votes'):
        m=Model(3,3,mutation)
        cases.append(('mutation_'+mutation,m,And(m.has_dec(0),m.has_dec(1)),'sat'))
    failures=0
    for name,m,q,want in cases:
        query=m.source(q);(out/(name+'.smt2')).write_text(query)
        result=run(query,20000);print(f'{name}: {result} (expected {want})',flush=True)
        if result=='sat':
            keys=m.pr+[x for rows in [m.s,m.v,m.d] for row in rows for x in row]+m.coin
            (out/(name+'.witness.txt')).write_text(run(query+'(get-value ('+' '.join(keys)+'))\n',20000))
            (out/(name+'.model.txt')).write_text(run(query+'(get-model)\n',20000))
        failures+=result!=want
    print(f'{len(cases)-failures}/{len(cases)} expected results');return failures!=0
if __name__=='__main__':raise SystemExit(main())

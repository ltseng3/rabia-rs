"""Apply only the identified Ivy/Coq mismatch, to a NEW file."""
import sys
from pathlib import Path
if len(sys.argv)!=3: raise SystemExit('usage: patch_started_pred.py ORIGINAL CORRECTED')
a,b=map(Path,sys.argv[1:]);s=a.read_text()
old='conjecture [started_pred] (ind_defs.started(Psucc) & succ(P, Psucc) -> ind_defs.started(Psucc))'
new='conjecture [started_pred] (ind_defs.started(Psucc) & succ(P, Psucc) -> ind_defs.started(P))'
assert s.count(old)==1, 'unexpected original; review source manually'
assert a.resolve()!=b.resolve() and not b.exists(), 'refusing to overwrite'
b.write_text(s.replace(old,new)); print(b)

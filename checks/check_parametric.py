"""Check arbitrary-size, one-phase abstraction of Weak-MVC safety.
Each phase is a cut through immutable per-sender send histories, not a timing barrier.
See docs/proof.md for the soundness argument from concrete histories to counts.
"""
from pathlib import Path
from z3lib import run, version

BASE = '''
(declare-const f Int) (declare-const n Int) (declare-const q Int)
(assert (>= f 0)) (assert (= n (+ (* 2 f) 1))) (assert (= q (+ f 1)))
'''

def phase(decision_threshold='q', majority_threshold='q'):
    s = BASE + '''
(declare-const s0 Int) (declare-const s1 Int)
(declare-const v0 Int) (declare-const v1 Int) (declare-const vu Int)
(declare-const t0 Int) (declare-const t1 Int)
(declare-const coin Bool)
(declare-const maj Bool)
(declare-const h0 Bool) (declare-const h1 Bool)
(declare-const d0 Bool) (declare-const d1 Bool)
(assert (and (>= s0 0) (>= s1 0) (<= (+ s0 s1) n)))
(assert (and (>= v0 0) (>= v1 0) (>= vu 0) (<= (+ v0 v1 vu) (+ s0 s1))))
(assert (=> (> (+ v0 v1 vu) 0) (>= (+ s0 s1) q)))
(assert (and (>= t0 0) (>= t1 0) (<= (+ t0 t1) (+ v0 v1 vu))))
'''
    s += f'''(assert (=> (> v0 0) (>= s0 {majority_threshold})))
(assert (=> (> v1 0) (>= s1 {majority_threshold})))
(assert (=> d0 (>= v0 {decision_threshold})))
(assert (=> d1 (>= v1 {decision_threshold})))
'''
    # A next-state sender must have consumed q distinct votes. A q-subset can
    # be chosen from a larger actual receive set for our frozen-first-q model.
    for b in (0,1):
        s += f'''(declare-const a{b} Int) (declare-const b{b} Int) (declare-const u{b} Int)
(assert (=> (> t{b} 0)
 (and (<= 0 a{b} v0) (<= 0 b{b} v1) (<= 0 u{b} vu)
      (= (+ a{b} b{b} u{b}) q)
      (< a{b} {decision_threshold}) (< b{b} {decision_threshold})
      (or (and (> {'a' if b==0 else 'b'}{b} 0) (= {'b' if b==0 else 'a'}{b} 0))
          (and (= a{b} 0) (= b{b} 0) {'coin' if b==1 else '(not coin)'})))))
'''
    # If all sent state messages have v, every nonempty quorum is unanimous,
    # so no unknown vote can have been produced. This follows from round 1.
    s += '''(assert (=> (and (= s0 0) (>= s1 q)) (= (+ v0 vu) 0)))
(assert (=> (and (= s1 0) (>= s0 q)) (= (+ v1 vu) 0)))
(define-fun inv () Bool (and (not (and h0 h1)) (=> h0 (= s1 0))
 (=> h1 (= s0 0)) (=> (not maj) (and (= s1 0) (not h1)))))
(define-fun post () Bool (and (not (and (or h0 d0) (or h1 d1)))
 (=> (or h0 d0) (= t1 0)) (=> (or h1 d1) (= t0 0))
 (=> (not maj) (and (= t1 0) (not (or h1 d1))))))
'''
    return s

# Induction over a sender-indexed row: one entry contributes 0 or 1.
# These checks make the cardinality bridge independently inspectable.
FOLD = """
(declare-const a Int) (declare-const b Int)
(declare-const av Bool) (declare-const bv Bool) (declare-const bp Bool)
(assert (=> bv av)) (assert (=> bv bp))
(assert (=> (and av bp) bv))
"""
TESTS = [
 ('fold_overlap_induction', FOLD + """(declare-const m Int) (declare-const x Int) (declare-const y Int) (declare-const z Int)
(assert (>= m 0)) (assert (<= (+ x y) (+ m z)))
(assert (> (+ x y (ite av 1 0) (ite bp 1 0)) (+ m 1 z (ite bv 1 0))))""", 'unsat'),
 ('fold_monotonicity_induction', FOLD + """(assert (<= a b))
(assert (> (+ a (ite bv 1 0)) (+ b (ite av 1 0))))""", 'unsat'),
 ('fold_disjoint_count_induction', """(declare-const a Int) (declare-const b Int) (declare-const m Int)
(declare-const av Bool) (declare-const bv Bool)
(assert (not (and av bv))) (assert (<= (+ a b) m))
(assert (> (+ a b (ite av 1 0) (ite bv 1 0)) (+ m 1)))""", 'unsat'),
 ('majority_intersection', BASE + '''(declare-const a Int) (declare-const b Int) (declare-const overlap Int)
(assert (>= a q)) (assert (>= b q)) (assert (>= overlap 0))
(assert (<= (- (+ a b) overlap) n)) (assert (= overlap 0))''', 'unsat'),
 ('distinct_payload_majorities', BASE + '''(declare-const a Int) (declare-const b Int)
(assert (>= a q)) (assert (>= b q)) (assert (<= (+ a b) n))''', 'unsat'),
 ('unanimous_round_cannot_vote_unknown', BASE + '''(declare-const a Int) (declare-const b Int)
(assert (= a 0)) (assert (>= (+ a b) q)) (assert (< a q)) (assert (< b q))''', 'unsat'),
 ('initial_lock_without_proposal_majority', BASE + '''(declare-const support Int) (declare-const observed Int)
(assert (<= 0 observed support)) (assert (< support q)) (assert (>= observed q))''', 'unsat'),
 ('same_phase_nonunknown_vote_conflict', phase() + '(assert (> v0 0)) (assert (> v1 0))', 'unsat'),
 ('decision_lock_base', phase() + '(assert d0) (assert (> t1 0))', 'unsat'),
 ('decision_lock_base_symmetric', phase() + '(assert d1) (assert (> t0 0))', 'unsat'),
 ('arbitrary_phase_induction', phase() + '(assert inv) (assert (not post))', 'unsat'),
 ('induction_nonvacuity', phase() + '(assert inv) (assert maj) (assert d1) (assert (> s1 0))', 'sat'),
 ('mutation_decision_threshold_f', phase(decision_threshold='f') + '(assert (> f 0)) (assert inv) (assert (not post))', 'sat'),
 ('mutation_state_majority_f', phase(majority_threshold='f') + '(assert (> f 0)) (assert (> v0 0)) (assert (> v1 0))', 'sat'),
 ('mutation_duplicate_sender_arithmetic', BASE + '''(declare-const a Int) (declare-const b Int)
(assert (>= a q)) (assert (>= b q)) (assert (> f 0))''', 'sat'),
]

def main():
    out=Path(__file__).resolve().parents[1]/'evidence'/'parametric';out.mkdir(parents=True,exist_ok=True)
    print('Z3',version()); failures=0
    for name,source,want in TESTS:
        query=source+'\n(check-sat)\n';(out/(name+'.smt2')).write_text(query)
        result=run(query); print(f'{name}: {result} (expected {want})',flush=True)
        if result=='sat': (out/(name+'.model.txt')).write_text(run(query+'(get-model)\n'))
        failures += result!=want
    print(f'{len(TESTS)-failures}/{len(TESTS)} expected results');return failures!=0
if __name__=='__main__':raise SystemExit(main())

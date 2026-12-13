# Acceptance status

V0 source provenance and proof-interface audit: complete (static only).
V0 rerun Ivy, Coq and Veil: open; first Coq CI run submitted.
V1 history specification: uncompiled draft at checkpoint.
V1 SMT results: recorded in evidence/; scripts imported and regenerate all queries and witnesses.
V1 actual Verus verification: first CI run submitted. Raw init/next reachability proof: open.

Neither V0 nor V1 is accepted. A successful history proof alone does not establish reachability or executable refinement. Full historical generated SMT queries/models remain in the original checkpoint archive and can be regenerated with checks/run_smt.sh. CI logs are evidence only after inspecting their results.

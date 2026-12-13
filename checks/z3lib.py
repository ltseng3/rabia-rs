"""Minimal SMT-LIB runner via system libz3, no Python wheel needed."""
import ctypes as C
from ctypes.util import find_library

lib = C.CDLL(find_library('z3') or 'libz3.so.4')
for name, args, result in [
    ('Z3_mk_config', [], C.c_void_p),
    ('Z3_del_config', [C.c_void_p], None),
    ('Z3_mk_context', [C.c_void_p], C.c_void_p),
    ('Z3_del_context', [C.c_void_p], None),
    ('Z3_eval_smtlib2_string', [C.c_void_p, C.c_char_p], C.c_char_p),
    ('Z3_get_full_version', [], C.c_char_p),
]:
    f = getattr(lib, name); f.argtypes = args; f.restype = result

def version():
    return lib.Z3_get_full_version().decode()

def run(source, timeout_ms=15000):
    cfg = lib.Z3_mk_config(); ctx = lib.Z3_mk_context(cfg); lib.Z3_del_config(cfg)
    try:
        return lib.Z3_eval_smtlib2_string(ctx, (f'(set-option :timeout {timeout_ms})\n'+source).encode()).decode().strip()
    finally:
        lib.Z3_del_context(ctx)

if __name__ == '__main__':
    print(version()); print(run('(declare-const n Int) (assert (> n 1)) (check-sat)'))

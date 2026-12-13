# Deployment (functional testing, not benchmark)

Use 3 CloudLab APT machines on a private experiment LAN. Build the same checked revision with Rust 1.99.1 and `cargo build --locked --release --bins`. Copy binaries and identical config. Config first non-comment line: numeric cluster ID (new for each fresh run); second: numeric common coin seed; then one peer-address/client-address pair per replica in dense ID order.

Example:
```
12345
42
10.10.1.1:7000 10.10.1.1:8000
10.10.1.2:7000 10.10.1.2:8000
10.10.1.3:7000 10.10.1.3:8000
```
Replace with actual experiment addresses. Run `rabia-server cluster.conf 0` on node 0, similarly 1 and 2. Use `rabia-cli 10.10.1.1:8000 123 1 put 42 100`, then `rabia-cli 10.10.1.2:8000 123 2 get 42`. Kill one process for a crash-stop experiment, never restart the same identity with empty memory. To begin again stop all processes and use a fresh cluster ID. Do not expose this unauthenticated prototype to the Internet.

Local CI smoke: `cargo build --locked --bins && python3 checks/tcp_smoke.py`. It starts and cleans up three local processes and exercises retry/crash/concurrency semantics. No performance measurement.

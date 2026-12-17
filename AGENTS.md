# Working on Buildpool

Read [README.md](README.md) for CLI usage, configuration, and job metrics. Read [DESIGN.md](DESIGN.md) before changing worker scheduling, isolation, or cache behavior. Use [buildpool.example.toml](buildpool.example.toml) as the configuration reference.

Done means: merged on main; for a change to the buildpool binary, a stable release cut per README.md "Stable CLI releases" (phone-approved Warden grant), the Studio controller upgraded to it with caldrin-dev/buildpool-ops `scripts/apply_mac_promotion.py` (promotion applied with `--root`, `--database`, `--bucket`, `--public-key`, `--environment production`), and `buildpool maintenance status` showing the new version with a clean `operations/health.json`; an `ops/studio` change is done after `python3 ops/studio/services.py install`; docs- and test-only changes are done at merge.

## Code boundaries

- `crates/buildpool` is the reusable Rust library. It owns job execution, worker selection, AWS capacity, persistence, and the controller API and client. `crates/buildpool-cli` translates flags into library calls and displays the result.
- Keep job submission language-agnostic and use the same command and environment interface for all callers.
- In controller mode, SQLite owns the queue, leases, config history, job events, and attempt metrics. Preserve a job's identity across retries and restarts. Keep unobserved metrics null and release worker capacity after cancellation.
- Preserve direct CLI mode and per-worktree writable caches. Follow the cache trust boundary in DESIGN.md when adding shared seeds. Use `--fresh` for checks whose command must execute every time.

## Development and verification

- Prefer Buildpool for builds and tests. See `AGENTS.local.md` if present for machine-specific setup. Specify the required platform and let the scheduler choose the worker. You can run Rust tooling directly on the Mac Studio for benchmarks, bootstrapping, troubleshooting, host-specific checks, or when Buildpool is unavailable.
- Run `cargo fmt --all --check`, `cargo test --workspace --locked`, and `cargo build --workspace --locked`. The verified setup uses Rust 1.99.1 and matching Dagger v0.21.12 client and engine.
- When changing execution or scheduling, exercise the affected path through the CLI and a real Dagger engine. A local Linux VM is suitable for these checks. Use EC2 for checks that require AWS infrastructure.
- Use temporary checkouts and controller databases for smoke tests. Clean up test processes and temporary files. If you started a dedicated EC2 test worker, stop it afterward with its EBS disk and build cache intact.
- When changing build, test, or CI execution, preserve supported behavior and verify isolation and cancellation. See [Build, test, and CI integration](DESIGN.md#build-test-and-ci-integration).

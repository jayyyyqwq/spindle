# Contributing

1. `./scripts/setup.sh`
2. Make the change and add a test next to it.
3. `./scripts/run.sh` runs vet and the tests, then starts the server.
4. Open a pull request. Commit messages use `feat:`, `fix:`, `docs:`,
   `test:`, `refactor:` or `chore:`.

Rules that keep the log honest:

- Anything that touches the disk goes through the `FS` interface, so the
  simulated disk in `internal/memfs` can crash it. The crash tests run a
  workload to find how many disk operations it makes, then fail at each one.
- A new durability claim needs a test that would fail without it. Try the bug:
  remove the fsync or the directory sync and watch the test fail.
- The on-disk format changes only with a new version tag in the frame header
  and a migration note in the ADRs.
- Architecture decisions go in `docs/adr/`.

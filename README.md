# Background Job Lease

Developers who run background jobs can use a lease to hand a job to another
worker after the current one pauses. In this synthetic demo, two local
processes compete to prepare a daily report. The shared test clock moves
forward while worker A waits without renewing.

```text
09 ms B acquire: rejected
10 ms B acquire: accepted
11 ms A release: rejected
11 ms owner: B (expires at 20 ms)
```

Worker B can renew and release its lease. [Run and verify the demo](#run-and-verify-the-demo).

## Run and verify the demo

Use CPython 3.12.x with SQLite 3.37 or newer and a POSIX shell with `mktemp`
and `diff`. The demo and tests were verified on Linux with CPython 3.12.3 and
SQLite 3.45.1. From the repository root, install the self-contained command
in a temporary directory. The build uses the Python standard library.

```sh
project_dir=$PWD
demo_dir=$(mktemp -d)
mkdir "$demo_dir/bin"
python3.12 -B -m zipapp src \
  -p '/usr/bin/env python3.12' -o "$demo_dir/bin/background-job-lease"

(
  cd "$demo_dir" && ./bin/background-job-lease demo
) > "$demo_dir/results.txt"
cat "$demo_dir/results.txt"
diff -u "$project_dir/examples/expected.txt" "$demo_dir/results.txt"
```

The comparison exits successfully. The command creates a private SQLite
database for the run, starts two worker processes, and cleans up when they
exit. The time values in the trace come from the controlled clock. Run the
full test suite from the repository root:

```sh
PYTHONPATH=src python3.12 -B -m unittest discover -s tests -v
```

## Why release checks the token in the delete

An unconditional delete by job ID would let A remove B's lease after A
resumes. The [lease store](src/leases.py) assigns a fresh token on every
acquisition and includes both the token and the active deadline in each
renewal and deletion. The job becomes available at its deadline. SQLite
evaluates each condition in the same statement that changes the row, so a
stale request leaves the current owner's row intact.

The [demo](src/demo.py) keeps each token in its worker process and reads the
owner from SQLite after A's release attempt. The [tests](tests/test_leases.py)
also cover two contenders arriving at expiry and reacquisition by a worker
with the same name.

The demo covers ownership of one job on one host with a shared,
nondecreasing clock. Guaranteeing one publication of the report would need
a separate check where the result is written.

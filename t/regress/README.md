# Ora2Pg non-regression tests

These tests run `scripts/ora2pg` on Oracle DDL / PL/SQL files (`-i` option)
and compare the generated files with reference outputs. They need neither an
Oracle instance nor a PostgreSQL server, only Perl and DBI.

They are run by `t/30_regress_input_file.t`, so `make test` or `prove t/`
runs them with the other unit tests.

## Layout

    t/regress/base.conf          directives common to every test case
    t/regress/input/NAME.sql     Oracle source given to ora2pg -i
    t/regress/input/NAME.conf    directives of the test case, TYPE is mandatory
    t/regress/input/NAME.todo    optional: known bug, the case runs as TODO
    t/regress/expected/NAME.out  expected output
    t/regress/results/NAME.out   actual output, written only on failure

`NAME.conf` is appended to `base.conf`, so a directive set in `NAME.conf`
overrides the common one. The name of a test case starts with the export type
it covers (`table_`, `view_`, `function_`, ...).

ora2pg is run with `-q -b <tmpdir> -o output.sql`. Every file written in the
output directory (`output.sql`, `LOGICAL_output.sql`, `AUTOINCREMENT_output.sql`,
`global_variables.conf`, per-object files with `FILE_PER_*`, ...) is collected,
sorted by path and concatenated into `NAME.out`, each one after a line
`-- ##### FILE: <relative path> #####`. The version and copyright lines of the
file header and the temporary paths are normalized.

The test also fails when ora2pg exits with a non-zero status or prints a Perl
warning or error (`... at FILE line N.`). ora2pg is not run with `perl -w`
because the code base is not clean of "uninitialized value" warnings.

Some exports iterate over unsorted hashes, the hash order is pinned with
`PERL_HASH_SEED=0 PERL_PERTURB_KEYS=0` to get a reproducible output.

## Running

    prove -v t/30_regress_input_file.t

    # Only some test cases (comma separated list, regexes are allowed)
    ORA2PG_REGRESS='table_.*,view_basic' prove -v t/30_regress_input_file.t

On failure the unified diff between `expected/NAME.out` and `results/NAME.out`
is printed.

## Adding a test case or accepting a change of output

1. Write `input/NAME.sql` and `input/NAME.conf`.
2. Generate the reference output:

        ORA2PG_REGRESS=NAME ORA2PG_REGRESS_UPDATE=1 prove t/30_regress_input_file.t

3. Read `expected/NAME.out` carefully: it becomes the reference. When a change
   in ora2pg modifies the output on purpose, regenerate the expected files the
   same way and review the diff with `git diff t/regress/expected` before
   committing it.

## Expected outputs record the current behavior

The expected files describe what ora2pg produces today, including the
conversions that are known to be wrong or incomplete. Such a test does not
say that the output is correct, it says that it did not change. When a bug is
fixed the related expected file must be updated in the same commit, which
documents the fix.

When ora2pg can not run a test case at all, the case has a `NAME.todo` file
with the reason and no expected file.

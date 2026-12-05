#!/usr/bin/perl
#
# Non-regression tests of Ora2Pg exports driven by Oracle SQL input files
# (ora2pg -i). Each test case is made of:
#
#   t/regress/input/NAME.sql     Oracle source given to ora2pg -i
#   t/regress/input/NAME.conf    ora2pg directives for this case (TYPE is mandatory)
#   t/regress/expected/NAME.out  expected, normalized, ora2pg output
#   t/regress/input/NAME.todo    optional: known bug, its content is the reason.
#                                The case is run as a TODO test.
#
# t/regress/base.conf is prepended to every NAME.conf. No Oracle connection
# and no PostgreSQL server are needed.
#
# Environment variables:
#   ORA2PG_REGRESS=name1,name2   run only these cases (regex allowed)
#   ORA2PG_REGRESS_UPDATE=1      (re)write the expected files from the current
#                                output instead of comparing. Review the diff
#                                with git before committing it!
#
# On failure the actual output is written to t/regress/results/NAME.out and
# a unified diff is printed.

use strict;
use warnings;
use Test::More;
use File::Temp qw(tempdir);
use File::Find;
use File::Path qw(make_path);
use File::Spec;
use Cwd qw(abs_path);
use FindBin qw($Bin);

my $root     = abs_path("$Bin/..");
my $lib      = "$root/lib";
my $script   = "$root/scripts/ora2pg";
my $regdir   = "$Bin/regress";
my $indir    = "$regdir/input";
my $expdir   = "$regdir/expected";
my $resdir   = "$regdir/results";
my $update   = $ENV{ORA2PG_REGRESS_UPDATE} || 0;
our $TODO;

eval { require DBI; 1 } or plan skip_all => 'DBI is required to load Ora2Pg';

my $base_conf = slurp("$regdir/base.conf");

opendir(my $dh, $indir) or die "FATAL: can not open $indir: $!\n";
my @cases = sort map { s/\.sql$//r } grep { /\.sql$/ } readdir($dh);
closedir($dh);

if (my $filter = $ENV{ORA2PG_REGRESS})
{
	my @re = map { qr/^(?:$_)$/ } split(/[,\s]+/, $filter);
	@cases = grep { my $c = $_; grep { $c =~ $_ } @re } @cases;
}
plan skip_all => 'no test case selected' if (!@cases);

foreach my $case (@cases)
{
	subtest $case => sub { run_case($case) };
}

done_testing();

sub run_case
{
	my $case = shift;

	my $conf_file = "$indir/$case.conf";
	local $TODO = undef;
	if (-e "$indir/$case.todo")
	{
		$TODO = slurp("$indir/$case.todo");
		$TODO =~ s/\s+$//;
	}
	ok(-e $conf_file, "$case.conf exists") or return;

	my $tmp = tempdir("ora2pg_regress_XXXX", TMPDIR => 1, CLEANUP => 1);
	my $out = "$tmp/out";
	make_path($out);

	# Configuration: common directives then those of the test case
	my $conf = "$tmp/ora2pg.conf";
	spew($conf, $base_conf . "\n" . slurp($conf_file));

	my @cmd = ($^X, "-I$lib", $script, '-q', '-c', $conf,
			'-i', "$indir/$case.sql", '-b', $out, '-o', 'output.sql',
			'-T', $tmp);
	my $log = "$tmp/ora2pg.log";
	my $pid = fork();
	die "FATAL: fork failed: $!\n" if (!defined $pid);
	if (!$pid)
	{
		# Some exports iterate over unsorted hashes, pin the hash order
		# so that the output is reproducible from one run to another.
		$ENV{PERL_HASH_SEED} = 0;
		$ENV{PERL_PERTURB_KEYS} = 0;
		# Run ora2pg from the output directory so that any file written
		# relatively to the current directory is caught too.
		chdir($out) or die "FATAL: can not chdir to $out: $!\n";
		open(STDOUT, '>', $log) or die;
		open(STDERR, '>&', \*STDOUT) or die;
		exec(@cmd) or die "FATAL: can not run $script: $!\n";
	}
	waitpid($pid, 0);
	my $status = $? >> 8;

	my $stderr = slurp($log);
	is($status, 0, "ora2pg exit status") or diag($stderr);

	# Perl warnings or errors (warn/die) are never expected. ora2pg is not run
	# with -w: the code base is not clean of "uninitialized value" warnings.
	my @warn = grep { / at \S+ line \d+\.?$/ } split(/\n/, $stderr);
	is(scalar(@warn), 0, "no Perl warning") or diag(join("\n", @warn));

	my $result = collect_output($out, $tmp);

	my $exp_file = "$expdir/$case.out";
	if ($update && $status == 0)
	{
		make_path($expdir);
		spew($exp_file, $result);
		pass("expected output updated");
		return;
	}

	if (!-e $exp_file)
	{
		fail("expected output exists");
		diag("missing $exp_file, run with ORA2PG_REGRESS_UPDATE=1 ORA2PG_REGRESS=$case to create it");
		return;
	}

	my $expected = slurp($exp_file);
	if ($result eq $expected)
	{
		pass("output matches expected/$case.out");
		unlink("$resdir/$case.out");
		return;
	}

	make_path($resdir);
	spew("$resdir/$case.out", $result);
	fail("output matches expected/$case.out");
	my $diff = `diff -u "$exp_file" "$resdir/$case.out" 2>&1`;
	diag($diff || "see $resdir/$case.out");
}

# Concatenate every file produced by ora2pg in the output directory, sorted
# by relative path, with a marker line before each one, then remove what
# changes from one run to another.
sub collect_output
{
	my ($out, $tmp) = @_;

	my @files;
	find({ no_chdir => 1, wanted => sub { push(@files, $File::Find::name) if (-f $_) } }, $out);

	my $result = '';
	foreach my $f (sort @files)
	{
		my $rel = File::Spec->abs2rel($f, $out);
		# Internal temporary file used to requalify package function calls
		next if ($rel eq 'temp_pass2_file.dat');
		$result .= "-- ##### FILE: $rel #####\n";
		$result .= slurp($f);
		$result .= "\n" if ($result !~ /\n$/);
	}

	$result =~ s/^(-- Generated by Ora2Pg, the Oracle database Schema converter, version) .*$/$1 X.Y/mg;
	$result =~ s/^-- Copyright \d+-\d+ Gilles DAROLD\..*$/-- Copyright Gilles DAROLD/mg;
	$result =~ s/\Q$out\E/\@OUTDIR\@/g;
	$result =~ s/\Q$tmp\E/\@TMPDIR\@/g;
	$result =~ s/\Q$indir\E/\@INDIR\@/g;

	return $result;
}

sub slurp
{
	my $file = shift;
	open(my $fh, '<:raw', $file) or die "FATAL: can not read $file: $!\n";
	local $/;
	my $data = <$fh>;
	close($fh);
	return $data // '';
}

sub spew
{
	my ($file, $data) = @_;
	open(my $fh, '>:raw', $file) or die "FATAL: can not write $file: $!\n";
	print $fh $data;
	close($fh);
}

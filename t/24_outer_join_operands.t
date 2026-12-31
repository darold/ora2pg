use utf8;
use strict;
use warnings;
use Test::More;
use FindBin qw($Bin);
use lib "$Bin/../lib";
use Ora2Pg;

sub convert
{
	my ($code, %opts) = @_;
	my $o = bless { type => 'VIEW', use_orafce => 0, plsql_pgsql => 1, text_values => {}, comment_values => {},
		text_values_pos => 0, idxcomment => 0, function_metadata => {}, %opts }, 'Ora2Pg';
	$o->_remove_text_constant_part(\$code);
	$o->_remove_comments(\$code);
	my $out = Ora2Pg::PLSQL::convert_plsql_code($o, $code);
	$o->_restore_text_constant_part(\$out);
	$o->_restore_comments(\$out);
	return $out;
}

# ON clause obtained for "a.id = b.id(+) AND <condition>"
sub join_condition
{
	my $out = convert("SELECT a.id FROM t1 a, t2 b WHERE a.id = b.id(+) AND $_[0]");
	return $out =~ /FROM t1 a\s+LEFT OUTER JOIN t2 b ON \(a\.id = b\.id AND (.*)\)\s*$/s ? $1 : $out;
}

# the comparison operator is mirrored when the operands are swapped
is(join_condition('b.n(+) > 5'), '5 < b.n', 'greater than');
is(join_condition('b.n(+) < 5'), '5 > b.n', 'less than');
is(join_condition('b.n(+) >= a.n'), 'a.n <= b.n', 'greater than or equal');
is(join_condition('b.n(+)<=a.n'), 'a.n >= b.n', 'less than or equal');
is(join_condition('b.n(+) <> 5'), '5 <> b.n', 'not equal');
is(join_condition('5 < b.n(+)'), '5 < b.n', '(+) already on the right side');

# operands of LIKE keep their place
is(join_condition("b.s(+) LIKE 'A%'"), "b.s LIKE 'A%'", 'LIKE');
is(join_condition("b.s(+) NOT LIKE a.s || '%'"), "b.s NOT LIKE a.s || '%'", 'NOT LIKE');

# the right operand is an expression
is(join_condition('b.n(+) = a.n - 1'), 'a.n - 1 = b.n', 'expression');
is(join_condition("b.n(+) > a.n * 2 + 1 AND b.s(+) = 'x'"), "a.n * 2 + 1 < b.n AND 'x' = b.s", 'expression followed by a condition');
like(convert('SELECT a.id FROM t1 a, t2 b WHERE (b.id(+) = a.id + 1) AND a.n = 3'),
	qr/ON \(a\.id \+ 1 = b\.id\)\s+WHERE a\.n = 3/, 'expression between parenthesis');
like(convert('SELECT a.id, max(b.n) FROM t1 a, t2 b WHERE b.id(+) = a.id + 1 GROUP BY a.id ORDER BY a.id'),
	qr/ON \(a\.id \+ 1 = b\.id\)\s+GROUP BY a\.id ORDER BY a\.id/i, 'expression followed by GROUP BY');

# conditions on a function call are not lost
is(join_condition("upper(b.s(+)) = 'X'"), "'X' = upper(b.s)", 'function and constant');
is(join_condition('nvl(b.n(+), 0) = 0'), '0 = coalesce(b.n, 0)', 'nvl() and constant');
like(convert('SELECT a.id FROM t1 a, t2 b WHERE upper(a.s) = upper(b.s(+))'),
	qr/FROM t1 a\s+LEFT OUTER JOIN t2 b ON \(upper\(a\.s\) = upper\(b\.s\)\)/, 'function on both sides');

# when the table is not outer joined the condition remains a filter
like(convert("SELECT a.id FROM t1 a, t2 b WHERE a.id = b.id AND b.s(+) = 'x' AND b.t(+) LIKE 'A%'"),
	qr/WHERE a\.id = b\.id\s+AND\s+'x' = b\.s\s+AND\s+b\.t LIKE 'A%'/, 'no outer join');
like(convert("SELECT b.id FROM t2 b WHERE b.s(+) = 'x'"), qr/WHERE\s+'x' = b\.s/, 'single table');

done_testing;

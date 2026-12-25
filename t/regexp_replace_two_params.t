use strict;
use warnings;
use Test::More;
use FindBin qw($Bin);
use lib "$Bin/../lib";
use Ora2Pg;

# Minimal object, no Oracle connection: same mask -> convert -> restore pipeline as ora2pg.
sub convert
{
	my ($code, %opts) = @_;
	my $o = bless { type => 'FUNCTION', use_orafce => 0, plsql_pgsql => 1, text_values => {},
		comment_values => {}, text_values_pos => 0, function_metadata => {}, data_type => { %Ora2Pg::Oracle::SQL_TYPE },
		pg_integer_type => 1, pg_numeric_type => 1, default_numeric => 'bigint', %opts }, 'Ora2Pg';
	$o->_remove_text_constant_part(\$code);
	$o->_remove_comments(\$code);
	my $out = Ora2Pg::PLSQL::convert_plsql_code($o, $code);
	$o->_restore_text_constant_part(\$out);
	$o->_restore_comments(\$out);
	$out =~ s/\s+/ /g;
	return $out;
}

# Without a replacement string Oracle removes the matches. The 'g' modifier must
# not take the place of the replacement string.
is(convert("x := REGEXP_REPLACE(a, '[^0-9]');"), "x := REGEXP_REPLACE(a, '[^0-9]', '', 'g')", 'two parameters');
is(convert("x := regexp_replace( a , '[,)]' );"), "x := regexp_replace( a , '[,)]', '', 'g')", 'comma and parenthesis in the pattern');
is(convert("x := REGEXP_REPLACE(UPPER(a), '[^0-9]') || REGEXP_REPLACE(b, p);"),
	"x := REGEXP_REPLACE(UPPER(a), '[^0-9]', '', 'g') || REGEXP_REPLACE(b, p, '', 'g')", 'nested and twice');
is(convert("SELECT REGEXP_REPLACE(a, '[^0-9]') INTO x FROM t;"),
	"SELECT REGEXP_REPLACE(a, '[^0-9]', '', 'g') INTO STRICT x FROM t", 'in a query');
is(convert("x := REGEXP_REPLACE(a, '[^0-9]', '#');"), "x := REGEXP_REPLACE(a, '[^0-9]', '#', 'g')", 'three parameters');

done_testing();

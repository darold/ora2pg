use strict;
use warnings;
use Test::More;
use FindBin qw($Bin);
use lib "$Bin/../lib";
use Ora2Pg;

# Minimal object, no Oracle connection. %data_type is what the DATA_TYPE
# directive adds to the default Oracle conversion table.
sub sql_type
{
	my ($type, $len, %data_type) = @_;
	my $o = bless { type => 'TABLE', data_type => { %Ora2Pg::Oracle::SQL_TYPE, %data_type },
		pg_integer_type => 1, pg_numeric_type => 1, default_numeric => 'bigint' }, 'Ora2Pg';
	return $o->_sql_type($type, $len, '', '', '');
}

# Oracle reports a length of 7 for DATE columns: DATE(7) must be usable in DATA_TYPE.
is(sql_type('DATE', 7), 'timestamp(0)', 'default conversion of DATE(7) is unchanged');
is(sql_type('DATE', 7, 'DATE(7)' => 'date'), 'date', 'DATE(7) rewritten');
is(sql_type('DATE', 7, 'DATE' => 'date', 'DATE(7)' => 'timestamp(0)'), 'timestamp(0)',
	'DATE(7) is used before DATE');
is(sql_type('DATE', 7, 'DATE' => 'date'), 'date', 'DATE rewritten without DATE(7)');
is(sql_type('DATE', '', 'DATE' => 'date', 'DATE(7)' => 'timestamp(0)'), 'date', 'DATE without length');
is(sql_type('DATE', 8, 'DATE' => 'date', 'DATE(7)' => 'timestamp(0)'), 'date', 'DATE(8) does not match DATE(7)');
is(sql_type('CHAR', 3, 'CHAR(3)' => 'bpchar'), 'bpchar', 'CHAR(n) rewrite still works');

done_testing();

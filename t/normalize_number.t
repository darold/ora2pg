use strict;
use warnings;
use Test::More;

use Ora2Pg;

# A NUMBER stored with redundant trailing zeros is returned as undef by
# DBD::Oracle. NORMALIZE_NUMBER must rebuild it in the query sent to Oracle.
sub get_query
{
	my (%opt) = @_;

	my $o = bless {
		debug => 0, type => 'COPY', schema => 'S', tables => { T => { table_info => { nested => 'NO' } } },
		colinfo => {}, data_limit => 10000, %opt
	}, 'Ora2Pg';

	return $o->_howto_get_data('T', ['ID', 'F', 'D'], ['bigint', 'double precision', 'timestamp'], ['NUMBER', 'FLOAT', 'DATE']);
}

my $default = get_query();
like($default, qr/^SELECT a\."ID",a\."F",a\."D" FROM/, 'columns are read as is by default');

my $query = get_query(normalize_number => 1);
like($query, qr/CASE WHEN DUMP\(a\."ID"\) LIKE '%,1' .*? ELSE a\."ID" END AS "ID",/, 'NUMBER column is normalized');
like($query, qr/CASE WHEN DUMP\(a\."F"\) LIKE '%,1' .*? ELSE a\."F" END AS "F",/, 'FLOAT column is normalized');
like($query, qr/ AS "F",a\."D" FROM/, 'other types are read as is');

is(get_query(normalize_number => 1, is_mssql => 1), get_query(is_mssql => 1), 'no effect with SQL Server');
is(get_query(normalize_number => 1, is_mysql => 1), get_query(is_mysql => 1), 'no effect with MySQL');

like(get_query(normalize_number => 1, transform_value => { t => { id => 'f("ID")' } }), qr/^SELECT f\("ID"\),CASE/,
	'TRANSFORM_VALUE takes precedence');

done_testing;

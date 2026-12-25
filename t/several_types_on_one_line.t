use strict;
use warnings;
use Test::More;
use FindBin qw($Bin);
use lib "$Bin/../lib";
use Ora2Pg;
use Ora2Pg::MySQL;
use Ora2Pg::MSSQL;

# Minimal object, no database connection.
sub convert
{
	my ($db, $str, %opts) = @_;
	no strict 'refs';
	my $o = bless { data_type => { %{"Ora2Pg::${db}::SQL_TYPE"} }, pg_integer_type => 1,
		pg_numeric_type => 0, default_numeric => 'bigint', %opts }, 'Ora2Pg';
	my $module = ($db eq 'Oracle') ? 'PLSQL' : $db;
	return "Ora2Pg::${module}::replace_sql_type"->($o, $str);
}

# Types of the same name on one line must all keep their own length or precision.
is(convert('Oracle', 'street VARCHAR2(60), city VARCHAR2(30), zip CHAR(5), country CHAR(2 CHAR)'),
	'street varchar(60), city varchar(30), zip char(5), country char(2)', 'attributes of a type');
is(convert('Oracle', 'price NUMBER(10,2), quantity NUMBER(5), total NUMBER(*,3), id NUMBER(18)'),
	'price decimal(10,2), quantity integer, total decimal(38,3), id bigint', 'NUMBER with and without scale');
is(convert('Oracle', 'price NUMBER(10,2), quantity NUMBER(5)', pg_integer_type => 0),
	'price decimal(10,2), quantity numeric(5)', 'PG_INTEGER_TYPE disabled');
is(convert('Oracle', "a VARCHAR2(10), b VARCHAR2(20),\nc VARCHAR2(30), d VARCHAR2(40)"),
	"a varchar(10), b varchar(20),\nc varchar(30), d varchar(40)", 'several lines');
is(convert('Oracle', 'SELECT f(a, 2), CAST(b AS TIMESTAMP(3)), CAST(c AS TIMESTAMP(9))'),
	'SELECT f(a, 2), CAST(b AS timestamp(3)), CAST(c AS timestamp(6))', 'other parentheses before the types');
is(convert('Oracle', 'f(a, g()), XMLTYPE(txt), id VARCHAR2(10)'),
	'f(a, g()), xml(txt), id varchar(10)', 'empty parentheses before a type');

is(convert('MySQL', 'price DECIMAL(10,2), quantity DECIMAL(5,0), id INT(11), rate INT(4)'),
	'price decimal(10,2), quantity decimal(5), id bigint, rate smallint', 'parameters of a MySQL function');
is(convert('MySQL', "(a ENUM('x','y'), b VARCHAR(10), c VARCHAR(20))"),
	"(a ENUM('x','y'), b varchar(10), c varchar(20))", 'ENUM keeps its values');

is(convert('MSSQL', '@price DECIMAL(10,2), @quantity DECIMAL(5,0), @code NVARCHAR(10), @name NVARCHAR(100)'),
	'@price numeric(10,2), @quantity numeric(5), @code varchar(10), @name varchar(100)', 'parameters of a SQL Server function');

done_testing();

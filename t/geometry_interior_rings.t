use strict;
use warnings;
use Test::More;

use Ora2Pg::GEOM;

# The interior rings (holes) of a polygon must be exported with the polygon
my @OUTER  = (0,0, 10,0, 10,10, 0,10, 0,0);
my @HOLE   = (2,2, 2,4, 4,4, 4,2, 2,2);
my @HOLE2  = (6,6, 6,8, 8,8, 8,6, 6,6);
my @SECOND = (20,0, 30,0, 30,10, 20,10, 20,0);
my @ARCS   = (3,5, 5,7, 7,5, 5,3, 3,5);

my $outer  = '(0.0 0.0, 10.0 0.0, 10.0 10.0, 0.0 10.0, 0.0 0.0)';
my $hole   = '(2.0 2.0, 2.0 4.0, 4.0 4.0, 4.0 2.0, 2.0 2.0)';
my $hole2  = '(6.0 6.0, 6.0 8.0, 8.0 8.0, 8.0 6.0, 6.0 6.0)';
my $second = '(20.0 0.0, 30.0 0.0, 30.0 10.0, 20.0 10.0, 20.0 0.0)';
my $arcs   = 'CIRCULARSTRING (3.0 5.0, 5.0 7.0, 7.0 5.0, 5.0 3.0, 3.0 5.0)';

sub wkt
{
	my ($gtype, $elem_info, @ordinates) = @_;

	return Ora2Pg::GEOM->new(srid => 4326)->parse_sdo_geometry([$gtype, 4326, undef, $elem_info, \@ordinates]);
}

is(wkt(2003, [1,1003,1], @OUTER), "POLYGON ($outer)", 'polygon without hole');
is(wkt(2003, [1,1003,1, 11,2003,1], @OUTER, @HOLE), "POLYGON ($outer, $hole)", 'polygon with a hole');
is(wkt(2003, [1,1003,1, 11,2003,1, 21,2003,1], @OUTER, @HOLE, @HOLE2), "POLYGON ($outer, $hole, $hole2)", 'polygon with two holes');
is(wkt(2003, [1,1003,1, 11,0,1, 11,2003,1], @OUTER, @HOLE), "POLYGON ($outer, $hole)", 'element of type 0 before a hole');
like(wkt(2003, [1,1003,3, 5,2003,3], 0,0, 10,10, 2,2, 4,4), qr/^POLYGON \(\([^()]+\), \Q$hole\E\)$/, 'rectangle with a rectangular hole');

is(wkt(2007, [1,1003,1, 11,2003,1, 21,1003,1], @OUTER, @HOLE, @SECOND), "MULTIPOLYGON (($outer, $hole), ($second))",
	'multipolygon with a hole in the first polygon');
is(wkt(2007, [1,1003,1, 11,1003,1, 21,2003,1], @SECOND, @OUTER, @HOLE), "MULTIPOLYGON (($second), ($outer, $hole))",
	'multipolygon with a hole in the last polygon');

is(wkt(2004, [1,1,1, 3,1003,1, 13,2003,1], 50,50, @OUTER, @HOLE),
	"GEOMETRYCOLLECTION (POINT (50.0 50.0), POLYGON ($outer, $hole))", 'a hole is not a polygon of the collection');

is(wkt(2003, [1,1003,1, 11,2003,2], @OUTER, @ARCS), "CURVEPOLYGON ($outer, $arcs)", 'hole made of arcs');
is(wkt(2007, [1,1003,1, 11,2003,2, 21,1003,1], @OUTER, @ARCS, @SECOND), "MULTISURFACE (CURVEPOLYGON ($outer, $arcs), ($second))",
	'multipolygon with a hole made of arcs');

done_testing;

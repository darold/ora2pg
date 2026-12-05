CREATE TABLE regions (
  region_id   NUMBER NOT NULL,
  region_name VARCHAR2(25)
);
COMMENT ON TABLE regions IS 'Regions table, contains 4 rows';
COMMENT ON COLUMN regions.region_id IS 'Primary key of regions table';
COMMENT ON COLUMN regions.region_name IS 'Names of regions. Locations are in the countries of these regions.';
COMMENT ON COLUMN hr.regions.region_name IS 'Qualified: l''apostrophe';

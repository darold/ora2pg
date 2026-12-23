CREATE OR REPLACE TYPE tax_t AS OBJECT (
  code     VARCHAR2(20),
  rate     FLOAT(126),
  base     FLOAT (63),
  amount   FLOAT,
  qty      NUMBER(10)
);
/
CREATE OR REPLACE TYPE rate_tab_t IS TABLE OF FLOAT(126);
/
CREATE OR REPLACE TYPE rate_list_t AS VARRAY(5) OF FLOAT(126);
/

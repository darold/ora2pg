CREATE TABLE orders (
  order_id     NUMBER(12) NOT NULL,
  customer_id  NUMBER(6) NOT NULL,
  order_date   DATE NOT NULL,
  status       VARCHAR2(10),
  ref_code     VARCHAR2(20),
  total        NUMBER(12,2)
);
CREATE UNIQUE INDEX orders_pk_idx ON orders (order_id);
CREATE INDEX orders_cust_date_idx ON orders (customer_id, order_date DESC);
CREATE BITMAP INDEX orders_status_bix ON orders (status);
CREATE INDEX orders_upper_ref_idx ON orders (UPPER(ref_code));
CREATE INDEX orders_trunc_date_idx ON orders (TRUNC(order_date)) TABLESPACE users;
CREATE UNIQUE INDEX orders_ref_uk ON orders (ref_code) COMPUTE STATISTICS;

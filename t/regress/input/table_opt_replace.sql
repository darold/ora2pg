CREATE TABLE "Customer" (
  "CustId"     NUMBER(10) NOT NULL,
  cust_name    VARCHAR2(60) NOT NULL,
  "user"       VARCHAR2(30),
  balance      NUMBER(15,2),
  ratio        NUMBER,
  small_cnt    NUMBER(3),
  is_active    NUMBER(1) DEFAULT 1,
  notes        CLOB,
  CONSTRAINT customer_pk PRIMARY KEY ("CustId")
);
CREATE TABLE cust_order (
  order_id  NUMBER(12) NOT NULL,
  cust_id   NUMBER(10) NOT NULL,
  CONSTRAINT cust_order_pk PRIMARY KEY (order_id),
  CONSTRAINT cust_order_fk FOREIGN KEY (cust_id) REFERENCES "Customer" ("CustId")
);
CREATE INDEX cust_name_idx ON "Customer" (cust_name);
COMMENT ON TABLE "Customer" IS 'Customer master table';

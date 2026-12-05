CREATE GLOBAL TEMPORARY TABLE tmp_session (
  id    NUMBER(10),
  val   VARCHAR2(100)
) ON COMMIT PRESERVE ROWS;

CREATE GLOBAL TEMPORARY TABLE tmp_tx (
  id    NUMBER(10),
  val   VARCHAR2(100)
) ON COMMIT DELETE ROWS;

CREATE TABLE emp_copy AS SELECT employee_id, last_name FROM employees WHERE department_id = 10;

TRUNCATE TABLE emp_copy;

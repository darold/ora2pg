CREATE OR REPLACE PROCEDURE raise_salary (p_emp_id IN NUMBER, p_pct IN NUMBER DEFAULT 10)
IS
BEGIN
  UPDATE employees SET salary = salary * (1 + p_pct / 100) WHERE employee_id = p_emp_id;
  IF SQL%ROWCOUNT = 0 THEN
    RAISE_APPLICATION_ERROR(-20002, 'Employee not found');
  END IF;
  COMMIT;
END raise_salary;
/

CREATE OR REPLACE PROCEDURE get_emp (p_emp_id IN NUMBER, p_name OUT VARCHAR2, p_sal OUT NUMBER)
AS
BEGIN
  SELECT last_name, salary INTO p_name, p_sal FROM employees WHERE employee_id = p_emp_id;
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    p_name := NULL;
    p_sal := 0;
END get_emp;
/

CREATE OR REPLACE PROCEDURE archive_dept (p_dept IN NUMBER) IS
  e_no_rows EXCEPTION;
  v_cnt NUMBER;
BEGIN
  INSERT INTO emp_archive SELECT * FROM employees WHERE department_id = p_dept;
  v_cnt := SQL%ROWCOUNT;
  IF v_cnt = 0 THEN
    RAISE e_no_rows;
  END IF;
  DELETE FROM employees WHERE department_id = p_dept;
  raise_salary(100, 5);
  COMMIT;
EXCEPTION
  WHEN e_no_rows THEN
    DBMS_OUTPUT.PUT_LINE('Nothing to archive');
  WHEN OTHERS THEN
    ROLLBACK;
    RAISE;
END archive_dept;
/

CREATE OR REPLACE PROCEDURE merge_emp (p_id NUMBER, p_name VARCHAR2) IS
BEGIN
  MERGE INTO employees e
  USING (SELECT p_id AS id, p_name AS name FROM DUAL) s
  ON (e.employee_id = s.id)
  WHEN MATCHED THEN UPDATE SET e.last_name = s.name
  WHEN NOT MATCHED THEN INSERT (employee_id, last_name) VALUES (s.id, s.name);
END merge_emp;
/

CREATE OR REPLACE PROCEDURE no_args IS
BEGIN
  NULL;
END no_args;
/

SET SERVEROUTPUT ON
DECLARE
  v_cnt NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_cnt FROM employees WHERE hire_date > SYSDATE - 365;
  DBMS_OUTPUT.PUT_LINE('New employees: ' || v_cnt);
  UPDATE employees SET salary = NVL(salary, 0) + 100 WHERE ROWNUM < 10;
  COMMIT;
END;
/
SELECT last_name FROM employees WHERE department_id = 10;

CREATE OR REPLACE FUNCTION total_payroll (p_dept IN NUMBER) RETURN NUMBER IS
  CURSOR c_emp (cp_dept NUMBER) IS
    SELECT employee_id, salary, commission_pct FROM employees WHERE department_id = cp_dept;
  r_emp     c_emp%ROWTYPE;
  v_total   NUMBER := 0;
  v_count   PLS_INTEGER := 0;
  v_flag    BOOLEAN := FALSE;
BEGIN
  OPEN c_emp(p_dept);
  LOOP
    FETCH c_emp INTO r_emp;
    EXIT WHEN c_emp%NOTFOUND;
    v_total := v_total + r_emp.salary * (1 + NVL(r_emp.commission_pct, 0));
    v_count := v_count + 1;
  END LOOP;
  CLOSE c_emp;

  FOR r IN (SELECT bonus FROM bonuses WHERE dept_id = p_dept) LOOP
    v_total := v_total + r.bonus;
  END LOOP;

  FOR i IN 1..3 LOOP
    v_total := v_total + i;
  END LOOP;

  FOR i IN REVERSE 1..2 LOOP
    NULL;
  END LOOP;

  WHILE v_count > 100 LOOP
    v_count := v_count - 1;
  END LOOP;

  v_flag := v_total > 1000;
  IF NOT v_flag THEN
    DBMS_OUTPUT.PUT_LINE('Low payroll: ' || v_total);
  END IF;

  CASE
    WHEN v_total > 100000 THEN v_total := ROUND(v_total, -3);
    WHEN v_total > 1000 THEN v_total := ROUND(v_total, -2);
    ELSE v_total := ROUND(v_total, 2);
  END CASE;

  RETURN v_total;
EXCEPTION
  WHEN ZERO_DIVIDE THEN
    RETURN 0;
  WHEN OTHERS THEN
    DBMS_OUTPUT.PUT_LINE(SQLERRM || ' (' || SQLCODE || ')');
    RAISE;
END total_payroll;
/

CREATE OR REPLACE FUNCTION bulk_ids (p_dept IN NUMBER) RETURN NUMBER IS
  TYPE t_ids IS TABLE OF employees.employee_id%TYPE;
  v_ids t_ids;
BEGIN
  SELECT employee_id BULK COLLECT INTO v_ids FROM employees WHERE department_id = p_dept;
  FORALL i IN 1..v_ids.COUNT
    UPDATE employees SET salary = salary * 1.1 WHERE employee_id = v_ids(i);
  RETURN v_ids.COUNT;
END bulk_ids;
/

CREATE OR REPLACE FUNCTION log_and_get (p_msg IN VARCHAR2) RETURN NUMBER IS
  PRAGMA AUTONOMOUS_TRANSACTION;
  v_id NUMBER;
BEGIN
  INSERT INTO app_log (id, msg, created) VALUES (log_seq.NEXTVAL, p_msg, SYSDATE) RETURNING id INTO v_id;
  COMMIT;
  RETURN v_id;
END log_and_get;
/

CREATE OR REPLACE FUNCTION date_stuff (p_d IN DATE) RETURN VARCHAR2 IS
  v_res VARCHAR2(200);
BEGIN
  v_res := TO_CHAR(ADD_MONTHS(p_d, 1), 'DD/MM/YYYY')
        || '|' || TO_CHAR(LAST_DAY(p_d), 'YYYY-MM-DD')
        || '|' || TO_CHAR(MONTHS_BETWEEN(SYSDATE, p_d))
        || '|' || TO_CHAR(TRUNC(p_d, 'MM'), 'YYYY-MM-DD HH24:MI:SS')
        || '|' || TO_CHAR(p_d + 1/24, 'HH24')
        || '|' || TO_CHAR(TO_DATE('20240131', 'YYYYMMDD'), 'Day')
        || '|' || TO_CHAR(SYSTIMESTAMP, 'YYYY');
  RETURN v_res;
END date_stuff;
/

CREATE OR REPLACE FUNCTION string_stuff (p_s IN VARCHAR2) RETURN VARCHAR2 IS
BEGIN
  RETURN SUBSTR(p_s, 2, 3) || INSTR(p_s, 'a') || LENGTH(p_s)
      || LPAD(p_s, 10, '*') || RTRIM(p_s) || REPLACE(p_s, 'a', 'b')
      || TRANSLATE(p_s, 'abc', 'xyz') || REGEXP_REPLACE(p_s, '[0-9]+', '#')
      || REGEXP_SUBSTR(p_s, '[a-z]+') || CHR(10) || ASCII('A')
      || TO_NUMBER('12.5') || TO_CHAR(1234.5, '9999.99');
END string_stuff;
/

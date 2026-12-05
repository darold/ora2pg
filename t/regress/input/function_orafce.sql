CREATE OR REPLACE FUNCTION get_salary (p_emp_id IN NUMBER)
RETURN NUMBER
IS
  v_salary employees.salary%TYPE;
BEGIN
  SELECT salary INTO v_salary FROM employees WHERE employee_id = p_emp_id;
  RETURN v_salary;
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    RETURN NULL;
  WHEN TOO_MANY_ROWS THEN
    RAISE_APPLICATION_ERROR(-20001, 'Duplicate employee ' || p_emp_id);
END get_salary;
/

CREATE OR REPLACE FUNCTION fmt_name (p_first IN VARCHAR2, p_last IN VARCHAR2 DEFAULT 'X') RETURN VARCHAR2
AS
BEGIN
  RETURN NVL(p_first, '?') || ' ' || UPPER(p_last);
END fmt_name;
/

CREATE OR REPLACE FUNCTION days_between (d1 DATE, d2 DATE DEFAULT SYSDATE) RETURN NUMBER DETERMINISTIC IS
BEGIN
  RETURN TRUNC(d2) - TRUNC(d1);
END days_between;
/

CREATE OR REPLACE FUNCTION dept_label (p_dept NUMBER) RETURN VARCHAR2 IS
  v_label VARCHAR2(30);
BEGIN
  v_label := DECODE(p_dept, 10, 'ADMIN', 20, 'MARKETING', 'OTHER');
  IF v_label = 'OTHER' THEN
    v_label := v_label || '_' || TO_CHAR(p_dept);
  ELSIF v_label IS NULL THEN
    v_label := 'NONE';
  END IF;
  RETURN v_label;
END dept_label;
/

CREATE OR REPLACE FUNCTION next_emp_id RETURN NUMBER IS
  v_id NUMBER;
BEGIN
  SELECT employees_seq.NEXTVAL INTO v_id FROM DUAL;
  RETURN v_id;
END next_emp_id;
/

CREATE OR REPLACE FUNCTION get_emp_cursor (p_dept IN NUMBER) RETURN SYS_REFCURSOR IS
  c_emp SYS_REFCURSOR;
BEGIN
  OPEN c_emp FOR SELECT employee_id, last_name FROM employees WHERE department_id = p_dept;
  RETURN c_emp;
END get_emp_cursor;
/

CREATE OR REPLACE FUNCTION count_rows (p_table IN VARCHAR2) RETURN NUMBER IS
  v_cnt NUMBER;
BEGIN
  EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM ' || p_table INTO v_cnt;
  RETURN v_cnt;
END count_rows;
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

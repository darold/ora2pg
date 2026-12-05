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

CREATE OR REPLACE PACKAGE pkg_payroll AS
  c_max_raise CONSTANT NUMBER := 0.2;
  g_last_run  DATE;
  TYPE t_emp_rec IS RECORD (id NUMBER, name VARCHAR2(50));
  FUNCTION get_bonus (p_emp_id IN NUMBER) RETURN NUMBER;
  PROCEDURE apply_raise (p_emp_id IN NUMBER, p_pct IN NUMBER);
END pkg_payroll;
/

CREATE OR REPLACE PACKAGE BODY pkg_payroll AS

  g_counter NUMBER := 0;

  FUNCTION check_pct (p_pct IN NUMBER) RETURN BOOLEAN IS
  BEGIN
    RETURN p_pct <= c_max_raise * 100;
  END check_pct;

  FUNCTION get_bonus (p_emp_id IN NUMBER) RETURN NUMBER IS
    v_sal NUMBER;
  BEGIN
    SELECT salary INTO v_sal FROM employees WHERE employee_id = p_emp_id;
    g_counter := g_counter + 1;
    RETURN v_sal * 0.1;
  END get_bonus;

  PROCEDURE apply_raise (p_emp_id IN NUMBER, p_pct IN NUMBER) IS
  BEGIN
    IF NOT check_pct(p_pct) THEN
      RAISE_APPLICATION_ERROR(-20100, 'Raise too high');
    END IF;
    UPDATE employees SET salary = salary * (1 + p_pct / 100) WHERE employee_id = p_emp_id;
    g_last_run := SYSDATE;
  END apply_raise;

END pkg_payroll;
/

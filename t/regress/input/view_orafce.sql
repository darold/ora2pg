CREATE OR REPLACE VIEW emp_details_view
  (employee_id, job_id, manager_id, department_id, location_id, first_name, last_name, salary, department_name)
AS SELECT
  e.employee_id, e.job_id, e.manager_id, e.department_id, d.location_id,
  e.first_name, e.last_name, e.salary, d.department_name
FROM employees e, departments d
WHERE e.department_id = d.department_id
WITH READ ONLY;

CREATE OR REPLACE FORCE EDITIONABLE VIEW "HR"."V_EMP_OUTER" AS
SELECT e.last_name, d.department_name
FROM employees e, departments d
WHERE e.department_id = d.department_id(+);

CREATE VIEW v_oracle_functions AS
SELECT employee_id,
       NVL(commission_pct, 0) AS comm,
       NVL2(manager_id, 'Y', 'N') AS has_mgr,
       DECODE(department_id, 10, 'ADMIN', 20, 'MKT', 'OTHER') AS dept,
       TO_CHAR(hire_date, 'YYYY-MM-DD') AS hired,
       TRUNC(SYSDATE) - TRUNC(hire_date) AS days,
       ADD_MONTHS(hire_date, 6) AS review_date,
       SUBSTR(last_name, 1, 3) AS short_name,
       INSTR(email, '@') AS at_pos,
       first_name || ' ' || last_name AS full_name
FROM employees
WHERE ROWNUM <= 10;

CREATE VIEW v_hierarchy AS
SELECT employee_id, manager_id, LEVEL AS lvl
FROM employees
START WITH manager_id IS NULL
CONNECT BY PRIOR employee_id = manager_id;

CREATE VIEW v_set_ops AS
SELECT department_id FROM departments
MINUS
SELECT department_id FROM employees;

CREATE VIEW v_dual AS SELECT SYSDATE AS now, USER AS who FROM DUAL;

COMMENT ON COLUMN emp_details_view.salary IS 'Monthly salary';

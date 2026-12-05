SELECT e.last_name, d.department_name FROM employees e, departments d WHERE e.department_id = d.department_id(+);

SELECT * FROM employees WHERE ROWNUM <= 5;

SELECT employee_id, NVL(commission_pct, 0), DECODE(status, 'A', 'Active', 'I', 'Inactive', 'Unknown') FROM employees;

SELECT SYSDATE, SYSTIMESTAMP, USER FROM DUAL;

SELECT employee_id, LPAD(' ', 2 * (LEVEL - 1)) || last_name AS tree
FROM employees
START WITH manager_id IS NULL
CONNECT BY PRIOR employee_id = manager_id
ORDER SIBLINGS BY last_name;

SELECT department_id FROM departments MINUS SELECT department_id FROM employees;

SELECT TO_CHAR(hire_date, 'YYYY'), COUNT(*) FROM employees GROUP BY TO_CHAR(hire_date, 'YYYY') HAVING COUNT(*) > 1;

SELECT * FROM (SELECT e.*, ROW_NUMBER() OVER (PARTITION BY department_id ORDER BY salary DESC) rn FROM employees e) WHERE rn = 1;

INSERT INTO emp_log (id, msg, ts) VALUES (log_seq.NEXTVAL, 'test', SYSDATE);

UPDATE employees SET salary = salary * 1.1 WHERE hire_date < ADD_MONTHS(SYSDATE, -120);

DELETE FROM emp_log WHERE ts < SYSDATE - 30;

MERGE INTO dept_stats s USING (SELECT department_id, COUNT(*) cnt FROM employees GROUP BY department_id) e
ON (s.department_id = e.department_id)
WHEN MATCHED THEN UPDATE SET s.cnt = e.cnt
WHEN NOT MATCHED THEN INSERT (department_id, cnt) VALUES (e.department_id, e.cnt);

SELECT a.id, b.val FROM t1 a, t2 b, t3 c WHERE a.id = b.id(+) AND b.id = c.id(+) AND a.flag = 'Y';

SELECT LISTAGG(last_name, ', ') WITHIN GROUP (ORDER BY last_name) FROM employees;

SELECT * FROM employees FETCH FIRST 10 ROWS ONLY;

WITH dept_sal AS (SELECT department_id, SUM(salary) total FROM employees GROUP BY department_id)
SELECT * FROM dept_sal WHERE total > (SELECT AVG(total) FROM dept_sal);

CREATE OR REPLACE TRIGGER employees_bi
BEFORE INSERT ON employees
FOR EACH ROW
BEGIN
  IF :NEW.employee_id IS NULL THEN
    SELECT employees_seq.NEXTVAL INTO :NEW.employee_id FROM DUAL;
  END IF;
  :NEW.created := SYSDATE;
END;
/

CREATE OR REPLACE TRIGGER employees_audit
AFTER INSERT OR UPDATE OR DELETE ON employees
FOR EACH ROW
BEGIN
  IF INSERTING THEN
    INSERT INTO emp_audit (emp_id, action, ts) VALUES (:NEW.employee_id, 'I', SYSTIMESTAMP);
  ELSIF UPDATING THEN
    INSERT INTO emp_audit (emp_id, action, ts) VALUES (:NEW.employee_id, 'U', SYSTIMESTAMP);
  ELSIF DELETING THEN
    INSERT INTO emp_audit (emp_id, action, ts) VALUES (:OLD.employee_id, 'D', SYSTIMESTAMP);
  END IF;
END;
/

CREATE OR REPLACE TRIGGER salary_check
BEFORE UPDATE OF salary ON employees
FOR EACH ROW
WHEN (NEW.salary < OLD.salary)
BEGIN
  RAISE_APPLICATION_ERROR(-20010, 'Salary cannot decrease');
END;
/

CREATE OR REPLACE TRIGGER dept_stmt_trg
AFTER UPDATE ON departments
BEGIN
  DBMS_OUTPUT.PUT_LINE('departments updated');
END;
/

CREATE OR REPLACE TRIGGER emp_ref_trg
BEFORE UPDATE ON employees
REFERENCING NEW AS n OLD AS o
FOR EACH ROW
BEGIN
  :n.last_update := SYSDATE;
  IF :o.email <> :n.email THEN
    :n.email_changed := 1;
  END IF;
END;
/

CREATE OR REPLACE TRIGGER v_emp_ioi
INSTEAD OF INSERT ON emp_details_view
FOR EACH ROW
BEGIN
  INSERT INTO employees (employee_id, last_name) VALUES (:NEW.employee_id, :NEW.last_name);
END;
/

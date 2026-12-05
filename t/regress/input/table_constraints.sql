CREATE TABLE departments (
  department_id   NUMBER(4) NOT NULL,
  department_name VARCHAR2(30) NOT NULL,
  manager_id      NUMBER(6),
  location_id     NUMBER(4),
  CONSTRAINT dept_id_pk PRIMARY KEY (department_id),
  CONSTRAINT dept_name_uk UNIQUE (department_name)
);

CREATE TABLE employees (
  employee_id    NUMBER(6) PRIMARY KEY,
  first_name     VARCHAR2(20),
  last_name      VARCHAR2(25) NOT NULL,
  email          VARCHAR2(25) NOT NULL UNIQUE,
  salary         NUMBER(8,2) CHECK (salary > 0),
  commission_pct NUMBER(2,2),
  department_id  NUMBER(4),
  manager_id     NUMBER(6),
  CONSTRAINT emp_dept_fk FOREIGN KEY (department_id) REFERENCES departments (department_id)
);

ALTER TABLE employees ADD CONSTRAINT emp_manager_fk FOREIGN KEY (manager_id) REFERENCES employees (employee_id) ON DELETE SET NULL;
ALTER TABLE employees ADD CONSTRAINT emp_comm_ck CHECK (commission_pct BETWEEN 0 AND 0.9);
ALTER TABLE departments ADD CONSTRAINT dept_mgr_fk FOREIGN KEY (manager_id) REFERENCES employees (employee_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE job_history (
  employee_id NUMBER(6) NOT NULL,
  start_date  DATE NOT NULL,
  end_date    DATE NOT NULL,
  CONSTRAINT jhist_date_ck CHECK (end_date > start_date)
);
ALTER TABLE job_history ADD CONSTRAINT jhist_pk PRIMARY KEY (employee_id, start_date);
ALTER TABLE job_history ADD CONSTRAINT jhist_emp_fk FOREIGN KEY (employee_id) REFERENCES employees (employee_id);

-- A unique constraint on the primary key columns is redundant
CREATE TABLE countries (
  country_id   CHAR(2) NOT NULL,
  country_name VARCHAR2(40),
  CONSTRAINT country_c_id_pk PRIMARY KEY (country_id),
  CONSTRAINT country_id_uk UNIQUE (country_id),
  CONSTRAINT country_name_uk UNIQUE (country_name)
);

CREATE TABLE job_grades (
  grade_level VARCHAR2(3),
  lowest_sal  NUMBER,
  highest_sal NUMBER
);
ALTER TABLE job_grades ADD CONSTRAINT job_grades_pk PRIMARY KEY (grade_level) ENABLE VALIDATE;

GRANT SELECT ON hr.employees TO scott;
GRANT SELECT, INSERT, UPDATE, DELETE ON hr.departments TO app_user;
GRANT SELECT ON hr.locations TO reporting WITH GRANT OPTION;
GRANT EXECUTE ON hr.pkg_payroll TO app_user;
GRANT ALL ON hr.regions TO admin_role;

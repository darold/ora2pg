CREATE OR REPLACE DIRECTORY data_dir AS '/u01/app/data';
CREATE DIRECTORY "LOG_DIR" AS '/var/log/oracle/';
GRANT READ, WRITE ON DIRECTORY data_dir TO app_user;
GRANT READ ON DIRECTORY log_dir TO reporting;

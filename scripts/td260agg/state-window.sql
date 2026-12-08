-- Load into a dedicated TDengine 2.6 test instance.
CREATE DATABASE tdgo_state_window KEEP 3650 PRECISION 'ms';
USE tdgo_state_window;
CREATE TABLE samples (ts TIMESTAMP, v INT, st INT);
INSERT INTO samples VALUES (1796600000001, 2, 1) (1796600000002, 4, 1)
  (1796600000003, 8, 2) (1796600000004, 10, 2) (1796600000005, 15, 1);
SELECT count(*), sum(v), avg(v) FROM samples STATE_WINDOW(st);
CREATE STABLE state_samples (ts TIMESTAMP, v INT, st INT) TAGS (id INT);
INSERT INTO state_child USING state_samples TAGS (1)
  VALUES (1796600000001, 2, 1) (1796600000002, 4, 1)
  (1796600000003, 8, 2) (1796600000004, 10, 2) (1796600000005, 15, 1);
SELECT first(v) AS head, last(v) AS tail FROM state_child STATE_WINDOW(st) LIMIT 1 OFFSET 1;
SELECT first(v) AS head, last(v) AS tail FROM state_child STATE_WINDOW(st) LIMIT 0;

-- DuckDB's SEMI and ANTI JOIN keep the rows of the left side that have (or don't have) a match
WITH l(a, x) AS (VALUES (1, 'p'), (2, 'q'), (NULL, 'r')),
r(b) AS (VALUES (1), (1), (NULL))
SELECT a, x FROM l SEMI JOIN r ON l.a = r.b ORDER BY x;

WITH l(a, x) AS (VALUES (1, 'p'), (2, 'q'), (NULL, 'r')),
r(a) AS (VALUES (1), (1), (NULL))
SELECT a, x FROM l ANTI JOIN r USING (a) ORDER BY x;

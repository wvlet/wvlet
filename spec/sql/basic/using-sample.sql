-- DuckDB's USING SAMPLE, which takes the rows of FROM
SELECT * FROM information_schema.tables USING SAMPLE 5;

SELECT * FROM information_schema.tables USING SAMPLE 5 rows;

SELECT * FROM information_schema.tables USING SAMPLE 10%;

SELECT * FROM information_schema.tables USING SAMPLE 10 percent;

SELECT * FROM information_schema.tables USING SAMPLE reservoir(10%);

SELECT * FROM information_schema.tables USING SAMPLE 10% (bernoulli);

SELECT count(*) FROM (values (1), (2)) as a(x), (values (1), (2)) as b(y) WHERE x = y USING SAMPLE reservoir(4 rows);

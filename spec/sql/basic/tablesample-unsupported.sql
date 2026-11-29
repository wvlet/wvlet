-- Sampling forms the SQL parser does not read yet

-- DuckDB TABLESAMPLE with percentage symbol
SELECT * FROM information_schema.tables TABLESAMPLE BERNOULLI (10%);

-- DuckDB USING SAMPLE with row count
SELECT * FROM information_schema.tables USING SAMPLE 5;

-- DuckDB USING SAMPLE with explicit rows keyword
SELECT * FROM information_schema.tables USING SAMPLE 5 rows;

-- DuckDB USING SAMPLE with percentage
SELECT * FROM information_schema.tables USING SAMPLE 10%;

-- DuckDB USING SAMPLE with explicit percent keyword  
SELECT * FROM information_schema.tables USING SAMPLE 10 percent;

-- DuckDB USING SAMPLE with reservoir method
SELECT * FROM information_schema.tables USING SAMPLE reservoir(10%);

-- An arithmetic expression starting with a number
SELECT * FROM information_schema.tables TABLESAMPLE BERNOULLI (50 + 25);

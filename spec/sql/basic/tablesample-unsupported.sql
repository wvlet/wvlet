-- Sampling forms the SQL parser does not read yet

-- An arithmetic expression starting with a number
SELECT * FROM information_schema.tables TABLESAMPLE BERNOULLI (50 + 25);

-- Test WITH UNIQUE KEYS modifier
SELECT JSON_OBJECT(KEY 'x' VALUE 10, KEY 'y' VALUE 20 WITH UNIQUE KEYS);

-- Test ABSENT ON NULL modifier
SELECT JSON_OBJECT(KEY 'data' VALUE data, KEY 'info' VALUE info ABSENT ON NULL)
FROM (VALUES ('test', NULL), ('example', 'value')) AS t(data, info);

-- Test complex modifier combinations
SELECT JSON_OBJECT(
  KEY 'status' VALUE status,
  KEY 'count' VALUE count,
  KEY 'metadata' VALUE metadata
  ABSENT ON NULL WITHOUT UNIQUE KEYS
)  
FROM (VALUES ('active', 5, NULL), ('inactive', 0, '{}')) AS data(status, count, metadata);

# Read JSON Lines files from their bytes

## Problem
The first scan of a 406 MB JSON Lines file takes 11 to 17 times as long as DuckDB's (DGX Spark, released package layout with its AOT cache). Both passes over the file build a `JSONValue` for every line, also for fields that the query doesn't read.

## Approach
- `JsonFields` finds the fields of a line in its bytes and records where each value is and its kind. Numbers and strings then go into the column arrays that CSV parts use (`CsvColumn`), without a value per cell.
- It accepts only common, strict JSON. Comments, trailing commas, integers of 19 digits, escapes in names, and malformed text go to uni's parser with the whole line, so that rows and errors don't change.
- While typing, a nested value is parsed only when it doesn't fit the type its column has so far (`JsonFields.fits`).
- Optimization `json_from_bytes`, carried to cluster workers in the source's descriptor.

## Checks
- `JsonFieldsTest`: accepted lines have the parser's fields and types, over 20,000 texts, a third of them mutated.
- `JsonSourceTest`: reads in parts, with the option on and off, give the rows of the text parsed whole.

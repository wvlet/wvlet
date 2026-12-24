# Arrays in JSON files have an element type

## Goals
- `from 'x.json' save to 'x.parquet'` works for a file with arrays, and DuckDB reads the same types and rows from it as from its own copy.
- The compiler and the engine give a JSON column the same type.

## Background
- The engine typed every JSON array as `any`, which a Parquet file can't hold.
- A large JSON Lines file is typed in parts whose types are then merged, so the merge must not depend on the grouping.
- The compiler typed a mixed column by its most frequent value, while the engine reads it by the type that holds all values.

## Design
Lane: Express, pre-approved by the goal (posted as an FYI).
- An array's element type is the merge of its elements' types, by the rules that columns already have: integers beside fractions are doubles, text beside anything is text, and other mixes are `any`.
- An array without values, and a struct field that is always null, have the type `null`, which combines with any other type and is saved as text.
- `JSONAnalyzer` follows the same rules, and a test compares both over random files.

## Known differences to DuckDB, unchanged
- DuckDB reads mixed values as its JSON type, and finds dates in text. The engine has neither rule for JSON columns, so it has none for elements.
- A mix without text (`[1, true]`) stays `any`, which can't be saved to Parquet, as for a column.
- The compiler looks at the first 20,480 records only.
- A table saved from a JSON file whose arrays are all empty has a `null[]` column, which refuses elements appended later, as one saved from `[]` in SQL does. Cast it to give it a type: `tags::array[string]`.

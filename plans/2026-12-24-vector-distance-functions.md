# Distance functions over flat float vectors

## Goals

- Rank rows by the distance of an embedding column to a query vector on the Wvlet engine. It has no vector distance function today.
- Make that exact scan fast enough to be the default without an index, and the baseline that approximate search is measured against.

## Background

- The engine holds a list as a boxed `Seq`: a 768-dimension embedding is 768 `Double` objects per row, about 18 GB for 1M rows.
- Parquet FLOAT is read as DOUBLE, so the engine's types can't tell a float vector from a double one.
- The engine runs on the JVM, Scala.js, and Native, so it can't depend on `jdk.incubator.vector`.

## Design

Lane: Standard, pre-approved by the goal.

- Four array methods in the stdlib: `euclidean_distance`, `inner_product`, `cosine_similarity`, and `cosine_distance`, on DuckDB, Trino, and the engine. The names are those most engines share (naming ADR, rule 3).
- They return doubles computed in doubles on every engine. DuckDB's variants cast to `double[]`, because it otherwise computes FLOAT[] in floats.
- Edge cases follow DuckDB: a NULL vector gives NULL; a NULL element or different dimensions are an error; the cosine of a zero vector is NaN.
- Parquet lists of floats become ranges of the primitive array the reader already has (`flat_float_lists`). Each row is still a `Seq[Double]`, so filters, joins, sorts, and writers work unchanged.
- The kernels are plain loops over primitive arrays with four partial sums, and give the same digits whichever way the lists are held.

## Alternatives and Why Not?

- A new `Vec` class for lists of floats: every operator that handles nested columns would need a case for it.
- A `Float32` element type: right for FLOAT in general, but it touches every numeric rule, and distances don't need it.
- Copying each row into its own array: safe for memory, but copies all the data once more on every scan.

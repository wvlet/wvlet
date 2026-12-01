-- The tables of the cases, for DuckDB. tables.wv has the same rows for Wvlet
create table t(id integer, k varchar, v integer, s varchar, d decimal(5,2), p boolean);
insert into t values
  (1, 'a', 10, 'Apple', 1.5, true),
  (2, 'a', 20, 'banana', 2.5, false),
  (3, 'b', null, 'cherry', null, true),
  (4, 'b', 5, null, 0.5, null),
  (5, null, 7, 'apple pie', -1.25, false),
  (6, 'c', 10, '', 3.0, true),
  (7, 'a', 10, 'Apple', 1.5, true),
  -- More NULLs, also together, and a tie of the greatest v of two keys
  (8, null, null, null, null, null),
  (9, 'b', null, 'Zed', -2.5, false),
  (10, null, -7, 'apple', null, null),
  (11, 'c', 20, 'x', 0.0, null);
create table u(k varchar, w integer);
insert into u values ('a', 100), ('a', 200), ('b', null), ('d', 400), (null, 500), (null, 600), ('a', 100);

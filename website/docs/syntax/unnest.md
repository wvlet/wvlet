
# Unnest

`unnest` expands an array into table rows, one row per element:

```wvlet run
from unnest([1, 2, 3]) as t(number)
```

If used with other columns, `unnest` will expand the array into rows and duplicate the other columns:
```wvlet run
select unnest([1, 2, 3]), 10
```

Unnest can be used to expand an array column as individual rows if it is used with `cross join`:

```wvlet run
val tests(student, scores) = [
  ['John', [7, 10, 9]],
  ['Mary', [4, 8, 9]],
]

from tests
cross join unnest(scores) as t(score)
select student, score
```


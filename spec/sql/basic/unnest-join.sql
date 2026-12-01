select t.g, u.v
from (values (1, array[2, 3])) as t(g, xs)
cross join unnest(t.xs) as u(v)
order by u.v

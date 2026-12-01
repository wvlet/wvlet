-- A data file after FROM, as in DuckDB
select p.id, p.name
from '../../basic/person.json' as p
where p.id in (select id from '../../basic/person.json')
order by p.id

;

-- A join in parentheses, whose aliases are visible outside
select a.id, b.name
from ('../../basic/person.json' as a join '../../basic/person.json' as b on a.id = b.id)
order by a.id

-- A data file after FROM, as in DuckDB
select p.id, p.name
from '../../basic/person.json' as p
where p.id in (select id from '../../basic/person.json')
order by p.id

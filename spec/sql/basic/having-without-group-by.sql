-- HAVING without GROUP BY filters the single group of all rows
select count(*) as n from (values (1), (2)) as t(a) having count(*) > 5;

-- %% [markdown]
-- # From SQL to Wvlet
--
-- This page is in SQL mode: each cell is a SQL query, run on its own. The **Wvlet** tab on the right shows the same query in Wvlet, so you can learn the syntax from queries you already know. Switch the editor to **Wvlet** in the header to convert the whole page.
-- %% [markdown]
-- ## select, where, order by
--
-- In Wvlet, `from` comes first and `select` last: `from customer where ... order by ... select ...`.
-- %%
select c_name, c_acctbal
from customer
where c_mktsegment = 'BUILDING' and c_acctbal > 9000
order by c_acctbal desc
limit 10
-- %% [markdown]
-- ## group by and having
--
-- `HAVING` becomes a `where` after `agg`.
-- %%
select o_orderpriority, count(*) as cnt, sum(o_totalprice) as total
from orders
group by o_orderpriority
having count(*) > 100
order by o_orderpriority
-- %% [markdown]
-- ## Joins
-- %%
select n.n_name, r.r_name
from nation n
join region r on n.n_regionkey = r.r_regionkey
where r.r_name = 'ASIA'
order by n.n_name
-- %% [markdown]
-- ## Common table expressions
-- %%
with big_orders as (
  select o_custkey, o_totalprice
  from orders
  where o_totalprice > 300000
)
select o_custkey, count(*) as cnt
from big_orders
group by o_custkey
order by cnt desc, o_custkey
limit 10
-- %% [markdown]
-- ## case and window functions
-- %%
select
  o_orderkey,
  o_totalprice,
  case when o_totalprice > 200000 then 'large' else 'small' end as size,
  rank() over (partition by o_orderpriority order by o_totalprice desc) as rnk
from orders
where o_custkey = 1000
order by o_orderkey
-- %% [markdown]
-- ## union all and subqueries
--
-- `UNION ALL` becomes `concat { ... }`.
-- %%
select r_name as name, 'region' as kind from region
union all
select n_name as name, 'nation' as kind from nation where n_regionkey in (select r_regionkey from region where r_name = 'EUROPE')
order by kind, name

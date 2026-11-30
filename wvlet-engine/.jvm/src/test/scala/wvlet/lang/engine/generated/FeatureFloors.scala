/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.generated

/**
  * The fewest non-empty comparisons of a feature on any route and storage, over the fixed seeds.
  * They only go up; target/generated-queries/floors.txt has the current numbers
  */
object FeatureFloors:
  val floors: Map[String, Int] =
    """
* Dec18 20
* Int32 91
* Int64 31
+ Dec18 19
+ Float64 58
+ Int32 85
+ Int64 29
- Dec18 19
- Float64 48
- Int32 76
- Int64 31
/ Float64 167
< Bool 29
< Date 21
< Dec18 25
< Dec38 15
< Dec9 22
< Float64 35
< Int32 94
< Int64 58
< Str 45
< Timestamp 15
<= Bool 31
<= Date 27
<= Dec18 26
<= Dec38 26
<= Dec9 30
<= Float64 39
<= Int32 88
<= Int64 64
<= Str 66
<= Timestamp 22
<> Bool 23
<> Date 26
<> Dec18 27
<> Dec38 25
<> Dec9 48
<> Float64 45
<> Int32 146
<> Int64 78
<> Str 70
<> Timestamp 39
= Bool 201
= Date 80
= Dec18 90
= Dec38 87
= Dec9 235
= Float64 330
= Int32 752
= Int64 160
= Str 259
= Timestamp 66
> Bool 27
> Date 29
> Dec18 26
> Dec38 29
> Dec9 32
> Float64 50
> Int32 93
> Int64 86
> Str 51
> Timestamp 23
>= Bool 65
>= Date 55
>= Dec18 60
>= Dec38 52
>= Dec9 64
>= Float64 86
>= Int32 142
>= Int64 132
>= Str 88
>= Timestamp 58
aggregate 491
and 1139
avg 234
between 318
cast Bool to Int32 4
cast Bool to Str 13
cast Date to Str 13
cast Date to Timestamp 13
cast Dec18 to Int64 11
cast Dec9 to Int32 11
cast Float64 to Int32 17
cast Int32 to Bool 14
cast Int32 to Int64 105
cast Int32 to Str 6
cast Int64 to Float64 13
cast Int64 to Str 15
cast Str to Str 14
cast Timestamp to Date 11
cast Timestamp to Str 10
coalesce 493
column Bool 789
column Date 624
column Dec18 695
column Dec38 630
column Dec9 1020
column Float64 1170
column Int32 2218
column Int64 909
column Str 1355
column SumDec18 6
column SumDec9 32
column Timestamp 737
concat 16
constant 2333
contains 6
count 794
count distinct 221
count over default frame 119
count over rows 7
cross join 179
cte 158
date_part 123
date_trunc 9
dense_rank over default frame 54
derived table 575
except 106
except all 99
exists 119
filter 205
first_value ignore nulls over default frame 3
first_value ignore nulls over rows 2
first_value over default frame 6
first_value over rows 5
full join 155
group by 996
having 244
if 682
in list 318
in subquery 157
intersect 95
intersect all 94
is distinct from 118
is not distinct from 107
is not null 248
is null 223
join 474
lag over default frame 12
last_value ignore nulls over default frame 4
last_value ignore nulls over rows 1
last_value over default frame 6
last_value over rows 6
lead over default frame 15
left join 346
like 96
like escape 149
limit 589
lower 18
lpad 3
max 293
max over default frame 29
max over rows 2
min 256
min over default frame 29
min over rows 6
not 318
not exists 85
not in list 351
not in subquery 77
not like 112
nth_value ignore nulls over default frame 2
nth_value ignore nulls over rows 4
nth_value over default frame 10
nth_value over rows 4
nullif 305
or 611
order by 1144
piped set operation 42
rank over default frame 39
regexp_extract 28
regexp_matches 123
regexp_replace 29
repeat 27
replace 33
right join 207
row_number over default frame 24
scalar subquery 91
select distinct 230
starts_with 6
substring 46
sum 350
sum distinct 141
sum over default frame 33
sum over rows 11
try_cast 77
union 220
union all 218
upper 26
where 1628
""".trim
      .linesIterator
      .map { line =>
        val i = line.lastIndexOf(' ')
        line.take(i).trim -> line.drop(i + 1).toInt
      }
      .toMap

end FeatureFloors

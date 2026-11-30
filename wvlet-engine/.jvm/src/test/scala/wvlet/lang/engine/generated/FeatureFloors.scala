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
* Int32 93
* Int64 31
+ Dec18 20
+ Float64 59
+ Int32 86
+ Int64 29
- Dec18 19
- Float64 48
- Int32 79
- Int64 31
/ Float64 168
< Bool 29
< Date 21
< Dec18 27
< Dec38 15
< Dec9 22
< Float64 35
< Int32 96
< Int64 60
< Str 51
< Timestamp 15
<= Bool 31
<= Date 28
<= Dec18 29
<= Dec38 27
<= Dec9 31
<= Float64 40
<= Int32 91
<= Int64 67
<= Str 70
<= Timestamp 24
<> Bool 23
<> Date 28
<> Dec18 28
<> Dec38 27
<> Dec9 48
<> Float64 46
<> Int32 148
<> Int64 81
<> Str 70
<> Timestamp 39
= Bool 204
= Date 80
= Dec18 92
= Dec38 90
= Dec9 241
= Float64 342
= Int32 884
= Int64 163
= Str 265
= Timestamp 66
> Bool 27
> Date 29
> Dec18 29
> Dec38 29
> Dec9 34
> Float64 55
> Int32 100
> Int64 90
> Str 56
> Timestamp 24
>= Bool 65
>= Date 57
>= Dec18 61
>= Dec38 52
>= Dec9 64
>= Float64 89
>= Int32 149
>= Int64 135
>= Str 96
>= Timestamp 60
aggregate 635
and 1214
avg 239
between 335
cast Bool to Int32 4
cast Bool to Str 13
cast Date to Str 13
cast Date to Timestamp 13
cast Dec18 to Int64 11
cast Dec9 to Int32 11
cast Float64 to Int32 17
cast Int32 to Bool 14
cast Int32 to Int64 106
cast Int32 to Str 6
cast Int64 to Float64 13
cast Int64 to Str 15
cast Str to Str 14
cast Timestamp to Date 11
cast Timestamp to Str 10
coalesce 548
column Bool 826
column Date 645
column Dec18 730
column Dec38 654
column Dec9 1063
column Float64 1205
column Int32 2358
column Int64 934
column Str 1432
column SumDec18 6
column SumDec9 32
column Timestamp 762
concat 16
constant 2472
contains 6
count 848
count distinct 232
count over default frame 119
count over rows 7
cross join 180
cte 159
date_part 132
date_trunc 13
dense_rank over default frame 54
derived table 579
except 106
except all 99
exists 119
filter 205
first_value ignore nulls over default frame 3
first_value ignore nulls over rows 2
first_value over default frame 6
first_value over rows 5
full join 156
group by 1002
having 246
if 776
in list 350
in subquery 157
intersect 95
intersect all 94
is distinct from 130
is not distinct from 118
is not null 319
is null 291
join 480
lag over default frame 12
last_value ignore nulls over default frame 4
last_value ignore nulls over rows 1
last_value over default frame 6
last_value over rows 6
lead over default frame 15
left join 347
like 106
like escape 166
limit 592
lower 18
max 323
max over default frame 29
max over rows 3
min 293
min over default frame 29
min over rows 6
not 322
not exists 85
not in list 371
not in subquery 77
not like 118
nth_value ignore nulls over default frame 2
nth_value ignore nulls over rows 4
nth_value over default frame 10
nth_value over rows 4
nullif 322
or 638
order by 1150
piped set operation 42
rank over default frame 39
regexp_extract 28
regexp_matches 141
regexp_replace 34
repeat 27
replace 42
right join 208
row_number over default frame 24
scalar subquery 235
scalar subquery of a row 124
select distinct 234
starts_with 6
substring 48
sum 371
sum distinct 149
sum over default frame 34
sum over rows 11
try_cast 77
union 220
union all 218
upper 26
where 1773
""".trim
      .linesIterator
      .map { line =>
        val i = line.lastIndexOf(' ')
        line.take(i).trim -> line.drop(i + 1).toInt
      }
      .toMap

end FeatureFloors

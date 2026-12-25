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
* Int64 47
+ Dec18 20
+ Float64 59
+ Int32 87
+ Int64 58
- Dec18 19
- Float64 48
- Int32 79
- Int64 57
/ Float64 168
< Bool 29
< Date 21
< Dec18 27
< Dec38 15
< Dec9 22
< Float64 35
< Int32 97
< Int64 63
< Str 51
< Timestamp 15
<= Bool 31
<= Date 28
<= Dec18 29
<= Dec38 28
<= Dec9 31
<= Float64 43
<= Int32 91
<= Int64 68
<= Str 71
<= Timestamp 25
<> Bool 23
<> Date 28
<> Dec18 28
<> Dec38 27
<> Dec9 48
<> Float64 46
<> Int32 148
<> Int64 93
<> Str 71
<> Timestamp 40
= Bool 204
= Date 80
= Dec18 93
= Dec38 92
= Dec9 241
= Float64 342
= Int32 962
= Int64 178
= Str 286
= Timestamp 66
> Bool 27
> Date 29
> Dec18 29
> Dec38 29
> Dec9 34
> Float64 55
> Int32 101
> Int64 100
> Str 56
> Timestamp 24
>= Bool 65
>= Date 57
>= Dec18 62
>= Dec38 52
>= Dec9 64
>= Float64 89
>= Int32 152
>= Int64 137
>= Str 96
>= Timestamp 60
NaN in list 8
aggregate 635
aggregate in an expression 96
and 1259
avg 239
between 343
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
coalesce 588
column Bool 836
column Date 649
column Dec18 742
column Dec38 666
column Dec9 1084
column Float64 1217
column Int32 2454
column Int64 942
column Str 1485
column SumDec18 6
column SumDec9 32
column Timestamp 776
concat 16
constant 2568
contains 6
count 848
count distinct 232
count distinct over doubles 4
count over default frame 119
count over rows 7
cross join 180
cte 159
date_part 141
date_trunc 13
dense_rank over default frame 54
derived table 579
except 106
except all 99
exists 165
filter 205
first_value ignore nulls over default frame 3
first_value ignore nulls over rows 2
first_value over default frame 6
first_value over rows 5
full join 156
group by 1002
having 246
if 831
in list 358
in subquery 157
in subquery of doubles 2
intersect 95
intersect all 94
is distinct from 133
is not distinct from 126
is not null 371
is null 327
join 480
lag over default frame 12
last_value ignore nulls over default frame 4
last_value ignore nulls over rows 1
last_value over default frame 6
last_value over rows 6
lead over default frame 15
left join 347
like 110
like escape 178
limit 592
lower 18
max 323
max over default frame 29
max over doubles 3
max over rows 3
min 293
min over default frame 29
min over doubles 3
min over rows 6
min window over doubles 1
not 322
not exists 107
not in list 382
not in subquery 77
not like 123
nth_value ignore nulls over default frame 2
nth_value ignore nulls over rows 4
nth_value over default frame 10
nth_value over rows 4
nullif 342
or 668
order by 1150
piped set operation 42
random 149
rank over default frame 39
regexp_extract 28
regexp_matches 148
regexp_replace 34
repeat 27
replace 44
right join 208
row_number over default frame 24
scalar subquery 235
scalar subquery of a row 220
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
where 1869
""".trim
      .linesIterator
      .map { line =>
        val i = line.lastIndexOf(' ')
        line.take(i).trim -> line.drop(i + 1).toInt
      }
      .toMap

end FeatureFloors

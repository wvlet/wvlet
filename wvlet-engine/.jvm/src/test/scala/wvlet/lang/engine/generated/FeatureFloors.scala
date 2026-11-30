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
* Dec18 19
* Int32 76
* Int64 30
+ Dec18 18
+ Float64 55
+ Int32 73
+ Int64 25
- Dec18 16
- Float64 45
- Int32 64
- Int64 31
/ Float64 158
< Bool 24
< Date 16
< Dec18 20
< Dec38 9
< Dec9 15
< Float64 28
< Int32 61
< Int64 31
< Str 19
< Timestamp 10
<= Bool 21
<= Date 22
<= Dec18 21
<= Dec38 18
<= Dec9 25
<= Float64 31
<= Int32 60
<= Int64 35
<= Str 23
<= Timestamp 13
<> Bool 21
<> Date 19
<> Dec18 23
<> Dec38 18
<> Dec9 24
<> Float64 40
<> Int32 81
<> Int64 31
<> Str 12
<> Timestamp 25
= Bool 180
= Date 71
= Dec18 76
= Dec38 78
= Dec9 148
= Float64 235
= Int32 350
= Int64 122
= Str 160
= Timestamp 57
> Bool 21
> Date 20
> Dec18 24
> Dec38 22
> Dec9 19
> Float64 36
> Int32 69
> Int64 34
> Str 14
> Timestamp 15
>= Bool 50
>= Date 45
>= Dec18 49
>= Dec38 37
>= Dec9 40
>= Float64 71
>= Int32 100
>= Int64 68
>= Str 30
>= Timestamp 43
aggregate 242
and 615
avg 219
between 189
cast Bool to Int32 4
cast Bool to Str 13
cast Date to Str 12
cast Date to Timestamp 12
cast Dec18 to Int64 11
cast Dec9 to Int32 10
cast Float64 to Int32 17
cast Int32 to Bool 14
cast Int32 to Int64 89
cast Int32 to Str 6
cast Int64 to Float64 12
cast Int64 to Str 15
cast Str to Str 14
cast Timestamp to Date 10
cast Timestamp to Str 10
coalesce 336
column Bool 479
column Date 474
column Dec18 521
column Dec38 482
column Dec9 646
column Float64 831
column Int32 1245
column Int64 631
column Str 573
column SumDec18 6
column SumDec9 10
column Timestamp 458
concat 14
constant 1306
contains 6
count 397
count distinct 147
count over default frame 66
count over rows 7
cross join 158
dense_rank over default frame 20
derived table 407
except 86
except all 80
exists 45
full join 134
group by 503
having 150
if 360
in list 126
in subquery 57
intersect 75
intersect all 75
is not null 156
is null 126
join 194
lag over default frame 9
lead over default frame 15
left join 229
like 14
limit 322
lower 14
max 149
max over default frame 12
max over rows 2
min 139
min over default frame 11
min over rows 6
not 298
not exists 31
not in list 133
not in subquery 58
not like 9
nullif 162
or 330
order by 689
rank over default frame 22
regexp_extract 27
regexp_matches 2
repeat 25
right join 132
row_number over default frame 24
scalar subquery 22
select distinct 178
starts_with 6
substring 14
sum 200
sum distinct 36
sum over default frame 32
sum over rows 9
try_cast 68
union 186
union all 182
upper 24
where 932
""".trim
      .linesIterator
      .map { line =>
        val i = line.lastIndexOf(' ')
        line.take(i).trim -> line.drop(i + 1).toInt
      }
      .toMap

end FeatureFloors

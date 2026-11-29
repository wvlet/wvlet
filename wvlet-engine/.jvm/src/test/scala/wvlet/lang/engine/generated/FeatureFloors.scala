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
* Dec18 12
* Int32 18
* Int64 10
+ Dec18 7
+ Float64 27
+ Int32 24
+ Int64 6
- Dec18 9
- Float64 33
- Int32 12
- Int64 16
/ Float64 81
< Bool 16
< Date 5
< Dec18 13
< Dec38 6
< Dec9 8
< Float64 17
< Int32 19
< Int64 16
< Str 9
< Timestamp 8
<= Bool 14
<= Date 7
<= Dec18 8
<= Dec38 7
<= Dec9 12
<= Float64 23
<= Int32 19
<= Int64 13
<= Str 5
<= Timestamp 11
<> Bool 14
<> Date 12
<> Dec18 10
<> Dec38 8
<> Dec9 11
<> Float64 16
<> Int32 16
<> Int64 12
<> Str 5
<> Timestamp 8
= Bool 98
= Date 30
= Dec18 39
= Dec38 41
= Dec9 100
= Float64 162
= Int32 148
= Int64 56
= Str 86
= Timestamp 27
> Bool 18
> Date 10
> Dec18 9
> Dec38 10
> Dec9 6
> Float64 17
> Int32 21
> Int64 16
> Str 7
> Timestamp 3
>= Bool 12
>= Date 11
>= Dec18 16
>= Dec38 11
>= Dec9 17
>= Float64 22
>= Int32 15
>= Int64 8
>= Str 10
>= Timestamp 8
aggregate 116
and 308
avg 146
between 113
cast Bool to Int32 3
cast Bool to Str 5
cast Date to Str 2
cast Date to Timestamp 6
cast Dec18 to Int64 8
cast Dec9 to Int32 6
cast Float64 to Int32 10
cast Int32 to Bool 14
cast Int32 to Int64 35
cast Int32 to Str 1
cast Int64 to Float64 6
cast Int64 to Str 8
cast Str to Str 5
cast Timestamp to Date 7
cast Timestamp to Str 6
coalesce 115
column Bool 231
column Date 222
column Dec18 247
column Dec38 217
column Dec9 332
column Float64 464
column Int32 530
column Int64 279
column Str 229
column SumDec18 6
column SumDec9 5
column Timestamp 210
concat 8
constant 568
count 246
count distinct 83
cross join 95
derived table 228
full join 85
group by 330
having 93
if 154
in list 42
is not null 71
is null 70
join 126
left join 134
like 6
limit 146
lower 10
max 87
min 87
not 151
not in list 63
not like 4
nullif 58
or 169
order by 308
right join 70
select distinct 117
substring 5
sum 120
sum distinct 29
upper 7
where 345
""".trim
      .linesIterator
      .map { line =>
        val i = line.lastIndexOf(' ')
        line.take(i).trim -> line.drop(i + 1).toInt
      }
      .toMap

end FeatureFloors

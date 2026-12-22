# Records static/img/demo.gif, the REPL demo on the top page, the README, and the REPL docs.
#
#   ./sbt cli/packQuick
#   cd website && PATH="$PWD/../wvlet-cli/target/pack/bin:$PATH" vhs demo.tape
#
# Needs vhs (brew install vhs ttyd). The queries read the built-in sample tables.
Output static/img/demo.gif

Require wv

Set Shell bash
Set FontSize 24
Set Width 1200
Set Height 920
Set Padding 20
Set Framerate 12
# Fast typing leaves the time for reading the results
Set TypingSpeed 12ms
Set Theme "Dracula"

# Run the first query off camera, so the GIF opens on a query and its result. The temporary home
# keeps the recording away from your profile and history.
Hide
Type `cd "$(mktemp -d)" && export JAVA_OPTS="-Duser.home=$PWD" PS1='$ ' && clear` Enter
Sleep 500ms
Type "wv" Enter
Wait+Screen@30s /wv>/
Type "-- Count orders by priority" Enter
Type "from tpch.tiny.orders" Enter
Type "group by o_orderpriority" Enter
Type "agg _.count as orders;" Enter
Wait+Screen@30s /5 rows/
Sleep 500ms
Show
Sleep 2s

# Scroll a result that doesn't fit the screen
Type "-- Browse a wide table: arrow keys scroll, q quits" Enter
Type "from tpch.tiny.orders;" Sleep 400ms
Enter
Sleep 1500ms
Right@700ms 2
Sleep 500ms
Left@500ms 2
Down@120ms 12
Sleep 1s
Type "q"
Sleep 400ms
Ctrl+L
Sleep 400ms

# Build a query line by line, and look at the rows midway with ctrl-j ctrl-t
Type "-- Scan a table" Enter
Type "from tpch.tiny.orders" Enter Sleep 400ms
Type "-- Join each order with its customer" Enter
Type "join tpch.tiny.customer on o_custkey = c_custkey" Enter Sleep 400ms
Type "-- Group by market segment" Enter
Type "group by c_mktsegment" Enter Sleep 400ms
Type "-- Compute aggregated values" Enter
Type "agg _.count as orders, o_totalprice.sum as revenue" Sleep 600ms
Ctrl+J Ctrl+T
Sleep 3s
Enter
Type "-- Add a column" Enter
Type "add (revenue / orders).round(2) as avg_price" Enter Sleep 400ms
Type "-- Sort the result" Enter
Type "order by revenue desc" Enter Sleep 400ms
Type "-- Name the query to reuse it" Enter
Type "select as segments;" Sleep 500ms
Enter
Sleep 4s

# Reuse the named query, and save it to a file
Type "-- Start from the named query" Enter
Type "from segments" Enter Sleep 400ms
Type "-- Filter rows" Enter
Type "where orders > 3000" Enter Sleep 400ms
Type "-- Save the rows to a Parquet file" Enter
Type "save to 'top_segments.parquet';" Sleep 400ms
Enter
Sleep 1200ms
Type "-- Read the file back" Enter
Type "from 'top_segments.parquet';" Sleep 400ms
Enter
Sleep 4s

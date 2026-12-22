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
Set Height 800
Set Padding 20
Set Framerate 12
Set TypingSpeed 45ms
Set Theme "Dracula"

# Run the first query off camera, so the GIF opens on a query and its result. The temporary home
# keeps the recording away from your profile and history.
Hide
Type `cd "$(mktemp -d)" && export JAVA_OPTS="-Duser.home=$PWD" PS1='$ ' && clear` Enter
Sleep 500ms
Type "wv" Enter
Wait+Screen@30s /wv>/
Type "from tpch.tiny.orders" Enter
Type "group by o_orderpriority" Enter
Type "agg _.count as orders;" Enter
Wait+Screen@30s /5 rows/
Sleep 500ms
Show
Sleep 2500ms

# Build a query line by line, and look at the rows midway with ctrl-j ctrl-t
Type "from tpch.tiny.orders" Enter
Type "join tpch.tiny.customer on o_custkey = c_custkey" Enter
Type "group by c_mktsegment" Enter
Type "agg _.count as orders, o_totalprice.sum as revenue" Sleep 700ms
Ctrl+J Ctrl+T
Sleep 3s
Enter
Type "-- Keep refining the query" Enter
Type "add (revenue / orders).round(2) as avg_price" Enter
Type "order by revenue desc" Enter
Type "select as segments;" Sleep 500ms
Enter
Sleep 3500ms

# Reuse the named query, and save it to a file
Type "from segments" Enter
Type "where orders > 3000" Enter
Type "save to 'top_segments.parquet';" Sleep 500ms
Enter
Sleep 1500ms
Type "from 'top_segments.parquet';" Sleep 500ms
Enter
Sleep 4s

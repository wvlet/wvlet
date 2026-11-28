# Playground: one notebook page per function category

## Goals

- A reader sees every function of a category on one page, after a single click in the left panel.
- They can still run and edit any example, and every existing `#function=` link keeps working.

## Background

- The user's request: "we can consolidate function list into a single note for each category so user can glance all functions in a category with a single click in the left panel menu".
- Today a category click only unfolds it, and each function opens as its own notebook. Glancing over 39 date functions takes 39 clicks.
- The reference holds 226 functions and 239 examples in 13 categories. Date and Time has 39 functions and 43 examples, Numeric 37 and 39. 11 functions have no example.
- No example defines a `val`, model, or function, so examples can't collide on one page.
- Joining today's function notebooks into one page is too slow and too long. Measured by opening it in headless Chromium on a Mac with a development build; every run blocks the page:
  - Date and Time: 2.2 s, 11,800px tall (13 screens). Numeric: 1.4 s, 9,600px. Text: 0.9 s, 7,800px.
  - Date and Time on a phone-sized screen with the CPU slowed 4 times: 11.6 s.
  - The cost grows with the square of the cell count, since each cell compiles with the cells above it: the date examples go from 11 ms for an early cell to 70 ms for the last.
- The same page as text cells only, including every function's description, opens in about 40 ms, with no long task.
- The docs site's reference already pairs each example with a result the engine computed, through a runner that compiles each example alone. All 239 succeed. In headless Chromium the 43 date examples take 269 ms in total: 82 ms for the first one after the page loads, then about 5 ms each. With the CPU slowed 4 times they take 1.2 s: 353 ms, then about 20 ms each.
- Building the text of the date functions, with the search for "Used in" examples, takes 10 ms (44 ms slowed).

## Design

Lane: Standard. It changes the left panel's navigation and adds a page kind and a link format.

User flow:

- A reader opens **Functions** and clicks **Date and Time**. Its page opens: title, intro, and a list of all 39 functions by name, then a short entry per function with its signature, description, and each example with its result.
- They click a name in the list, or a function's row in the left panel, and the page scrolls to that entry, which flashes.
- Every example is already a query cell with its result below it. They click one to see its SQL and plans, or edit it to run their own version.
- They click another category or function to move on, or Share to copy a link to the page.

Page:

- The page is a notebook: a read-only text cell for the header and for each function, and a query cell for each example. (The first version showed examples as text with a **Try** button; the user chose to "show all cells in advance without clicking".)
- Every result is the usual result table. The examples run one at a time between browser tasks after the page shows, from the function that was opened. The page keeps the place of each result (an example's row count is known from its query), so nothing moves when it arrives.
- Opening a page focuses its first example, and a jump the function's first, so the right panel shows its SQL and plans. Example tables are at most 280px per column, so a value stays in view on a phone.
- Only the editor being typed in outlines its cursor line, in every notebook.
- An editor is built when its cell comes near the visible part of the page; until then the query is plain text of the same height.
- An unchanged example compiles alone, and other cells compile without it, so the cost doesn't grow with the page and a broken cell doesn't break the examples below it. A changed example and added cells see the changed and added cells above, as in any notebook.
- The page's text and examples have no ✕, so a jump always has its target.
- An entry starts with the function's name in bold and slightly larger, then its arguments and result type. The types it is called on move to the small line below, and a thin line sets entries apart.
- An entry keeps what a function's page has now: types, engines, and "Used in" links. A function without an example has a starter cell, as today.
- An unchanged example converts on a language switch and comes back as it was.

Left panel:

- A category row opens its page and unfolds its functions; clicking the open category again returns to its top and to the category link. Only the arrow folds. Function rows stay, as jumps within the page (the list is also what search filters).
- Opening a category or function from anywhere (a link, a Docs chip, the page's list) shows the Functions tab with its row highlighted and in view. A folded panel, or the drawer on a phone, stays closed.
- A search lists matching functions under their categories as today; picking one opens its category page at that entry. The page itself is never filtered.
- On a phone a category click opens the page and closes the drawer, like an example does.

Links:

- A category page is `#functions=<category id>`, e.g. `#functions=date-time`. A function is `#function=<key>` as today, and opens its category page at that entry instead of at the top. Docs chips do the same. Names in the page's list jump by click, so a repeated click works and adds no browser history.
- Opening anything else (an example, a table, a shared notebook) closes the category page, so the next click on that category opens it again.
- The address bar follows the last jump. Share copies the function's link after a jump and the category's link otherwise; focusing or running an example isn't a change. Once the reader has edited a query or added a cell, Share copies their cells with a link back to the category: the text of the whole date page would be an 18,000-character URL, without its results.
- Jumping within an open category keeps the reader's edits; opening another category replaces the notebook, like any other page.
- The separate function pages go away: the category page has everything they had.

Overlap with #2617: this adds its own file for the page and touches the existing state, Docs panel, and output panel in as few lines as possible. Whichever lands second rebases.

Tests cover that every function and example appears once, links of both kinds, Share before and after an edit, and what each cell compiles with; the flow and opening time are checked in headless Chromium at desktop and phone widths. `website/docs/usage/playground.md` and the sidebar's and Docs panel's own hints follow.

## Alternatives and Why Not?

- **One query cell per example, run on open:** every result is a full cell, but it takes 2.2 s (11.6 s on a slow phone) and 13 screens for Date and Time.
- **Examples as text with a Try button:** the shortest page, but every example takes a click to become a query.
- **One combined query per function:** examples of one function differ in shape (an expression or a whole query), so they don't combine.
- **A compact table only, with the function pages kept for details:** shortest page, but the reader still leaves it to run an example, and two page kinds hold the same text.
- **Remove the function rows:** a simpler panel, but search would have nothing to list and a long page no outline.
- **Results stored at build time:** no work in the browser, but a new generated file to keep fresh, to save about 0.3 s (1.2 s on a slow phone) spread over idle time.

## Preferences learned

- Context: examples on a function page. Chose: text with a Try button, for speed and compactness. User chose: all query cells shown in advance, no click. Principle: show the thing itself up front, and solve its cost underneath rather than behind a click.
- Context: the result of an example. Chose: one compact line until it is run. User chose: the result table ("oneline result sacrifices the readability compared to showing a result table"). Principle: readability before compactness.
- Context: cursor line outline in every cell. User: it reads as selected and hurts readability. Principle: mark a state only where it applies.
- Context: an entry's heading. Chose: the signature as in the docs (`T.format(pattern: string): string`). User: "each function entry doesn't start with function, it's a bit unreadable". Principle: lead with what the reader looks for.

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
- They click **Try** beside an example. A query cell opens under that entry, runs, and takes focus, ready to edit. ✕ on the cell removes it.
- They click another category or function to move on, or Share to copy a link to the page.

Page:

- The page is a notebook of read-only text cells, one for the header and one per function. Its text cells have no ✕, so a jump always has its target. It opens with no query cells, so nothing compiles and no editor is created until **Try**.
- Results are computed one example at a time between browser tasks after the page shows, with the runner the docs site uses, and kept for the visit. Opening another page stops the rest. Space is held for each result so entries don't shift.
- An entry keeps what a function's page has now: types, engines, and "Used in" links. A function without an example says so, and its **Try** opens a starter cell as today.
- **Try** switches SQL mode back to Wvlet first. A second **Try** of the same example goes to its existing cell. Tried cells compile with the cells above them, as in any notebook.
- With no query cell (on opening, or after ✕ on the last one), the panel's query views are empty and say to try an example, rather than showing the last page's SQL. Docs stays usable.

Left panel:

- A category row opens its page and unfolds its functions; clicking the open category again returns to its top and to the category link. Only the arrow folds. Function rows stay, as jumps within the page (the list is also what search filters).
- A search lists matching functions under their categories as today; picking one opens its category page at that entry. The page itself is never filtered.
- On a phone a category click opens the page and closes the drawer, like an example does.

Links:

- A category page is `#functions=<category id>`, e.g. `#functions=date-time`. A function is `#function=<key>` as today, and opens its category page at that entry instead of at the top. Docs chips do the same. Names in the page's list jump by click, so a repeated click works and adds no browser history.
- Opening anything else (an example, a table, a shared notebook) closes the category page, so the next click on that category opens it again.
- The address bar follows the last jump. Share copies the function's link after a jump and the category's link otherwise; a tried but unedited cell doesn't count as a change. Once the reader has edited a query or added a cell, Share copies their cells with a link back to the category: the text of the whole date page would be an 18,000-character URL, without its results or **Try**.
- Jumping within an open category keeps the query cells the reader tried; opening another category replaces the notebook, like any other page.
- The separate function pages go away: the category page has everything they had.

Overlap with #2617: this adds its own file for the page and touches the existing state, Docs panel, and output panel in as few lines as possible. Whichever lands second rebases.

Tests cover that every function and example appears once, links of both kinds, Share before and after an edit, and Try; the flow and opening time are checked in headless Chromium at desktop and phone widths. `website/docs/usage/playground.md` and the sidebar's and Docs panel's own hints follow.

## Alternatives and Why Not?

- **One query cell per example, run on open:** every result is a full cell, but it takes 2.2 s (11.6 s on a slow phone) and 13 screens for Date and Time.
- **The same cells, run lazily on scroll:** still 13 screens and up to 43 editors, and the cells compile with everything above them.
- **One combined query per function:** examples of one function differ in shape (an expression or a whole query), so they don't combine.
- **A compact table only, with the function pages kept for details:** shortest page, but the reader still leaves it to run an example, and two page kinds hold the same text.
- **Remove the function rows:** a simpler panel, but search would have nothing to list and a long page no outline.
- **Results stored at build time:** no work in the browser, but a new generated file to keep fresh, to save about 0.3 s (1.2 s on a slow phone) spread over idle time.

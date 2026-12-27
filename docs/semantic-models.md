# Semantic models

**+ New item › Models › Semantic model.** (A group of its own, between Data and what reads it.) Tables, how they relate, and measures defined once; used by questions, data agents, reports, scorecards and SQL.

A model opens on **Measures**: each one's meaning (or that nobody wrote it yet), formula, table and format. A click opens a
measure in its row, to change it and try it by a field. **Diagram** shows the tables and how they relate, **Code** the same
model as text; Studio remembers which of the three you used last. Properties of a table, column, relationship, field, hierarchy or view open beside
them when you pick one.

## Making one

1. **Pick tables.** *Make a draft* looks at names, types and the data (no AI) and suggests relationships (the one side has no duplicates; how many rows find one),
   the date table (one row per day), sums, and key columns to hide. Every suggestion says why. Take or drop each.
2. **The diagram.** Drag a column onto another to relate them: it's checked on the data, turned the right way, and made inactive when those tables have a relationship
   already (Escape while dragging lets go). Drag the background to move around, Ctrl+wheel zooms, *Arrange* places every table. Everything that can be dragged can also be done from the tree and the properties.
3. **Measures.** Right-click a number (or use its properties) for sum, average or count distinct; type a formula with completion; or describe it in words (the platform's
   AI model). A formula is checked and its value shown while you type. Renaming one renames it in the formulas and views that use it. *Shown as* is its number format: 1,234.56, 1,235, 12.3%,
   $1,234.56 or $1,235 (d3 codes: `,.2f`, `,.0f`, `.1%`, `$,.2f`, `$,.0f`); questions, agents, reports, the OData feed and Excel use it.
4. **Ask.** *Ask the model*, under the measures or the diagram: measures by fields, with filters and over time, of the model as it is in the editor. *Keep as a view* and *Ratio as a measure* turn an answer into part of the model.
5. **Hierarchies and folders.** *Hierarchies › + New* makes a drill path (year → quarter → month, region → customer): in
   Ask, a value of one level is a link that drills down to the next (it becomes a filter), and *⇡ Up to …* goes back. Data
   agents are told the drill paths. A measure's or field's *Display folder* (Revenue/Margins, up to three deep) groups it in
   the list.
6. **Save** makes it what reports, agents and SQL use; **Save and publish** also makes its views. Until then your changes, suggestions you haven't decided on and text you haven't applied are kept for you, per person, and come back.
   Ctrl+S saves, Ctrl+Z undoes.
   If somebody saved the model meanwhile, you're asked before theirs is replaced.

**Code** shows the same model as YAML, to read and change. Comments aren't kept. In the workspace's history and in Git a model is `semantic_models/<name>.ossie.yaml`
(Apache Ossie, below); the older `models/<name>.json` is still read.

Suggestions read up to 10 million rows on the one side (larger tables aren't proposed as one side) and check up to 100,000 rows on the many side; they say so.
Everything runs as you, with your rights. Viewers can see a model and ask it.

## Apache Ossie: export and import

A model goes out and comes in as Apache Ossie YAML (formerly Open Semantic Interchange, OSI), the vendor-neutral format
that dbt, Power BI / Fabric (through Microsoft's converter) and AI agents read. On the model's page, under **Share
and export › Apache Ossie file**: *Download <name>.ossie.yaml*, or *Upload .ossie.yaml…*, which shows what it would make before anything is saved.

- **Export** writes Ossie 0.1.1: tables as datasets, their columns and dimensions, relationships, measures as SQL (and
  DAX for ones imported from Power BI), and what an AI agent should know (descriptions, certification, glossary terms as
  synonyms). What only Poldrix has (time, hierarchies, folders, formats, inactive relationships, draft measures) goes
  under `custom_extensions`, so export and import give the same model back. It runs as you.
- **Import** reads Ossie 0.1.x, 0.2.0.dev0 and 0.3.0.dev0. A dataset's source is a `<lakehouse>.<schema>.<table>`, or
  is looked up in a lakehouse you pick, or mapped by hand; ones that don't resolve are listed.
- **DAX translation**: DAX measures are translated by rules (`dax.py`): SUM, AVERAGE, MIN, MAX, COUNT, COUNTROWS,
  DISTINCTCOUNT, the X functions, DIVIDE, CALCULATE with column filters, measure references, and TOTALYTD,
  SAMEPERIODLASTYEAR or DATEADD a year as time calculations. The platform's AI model proposes the rest.
- **Draft measures**: every imported measure is run once as you. One the AI wrote, or one that didn't run, becomes a
  draft measure: it keeps its DAX, shows on the model's page under *draft measures to confirm*, and isn't used by
  queries, reports or agents until a person confirms it (with another expression if needed) or discards it.

Limits: DAX calculated columns, calculation groups, RANKX, ALL, USERELATIONSHIP and VAR need the AI or a person;
relationships on composite keys aren't imported. A CALCULATE filter on a column adds to a question's filter on it
(in DAX it replaces it), and text compares with case.

## Sharing with other workspaces

A workspace admin can share a model read-only with other workspaces they're in: **Share and export › Share with other workspaces** on the model's page
(MCP `share_item` with kind `model`, `unshare_item`). There it's listed as "shared from …" and can be opened and asked
(in Studio, by data agents and over MCP), not changed. Its tables are read as the person who asks, so they must be readable
there too: share them with `share_table`; that part of the menu says which aren't. Reports are shared the same way.

## Over MCP

`suggest_semantic_model` → `save_semantic_model` (JSON or YAML) → `query_semantic_model` → `publish_semantic_model`;
`share_item` / `unshare_item` to share it; `export_semantic_model` and `import_semantic_model` (Apache Ossie,
`preview` shows what it would make) and `confirm_semantic_measure` (confirm or discard a draft measure).

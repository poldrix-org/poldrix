# Which model for which AI use

Studio uses a model for the fifteen uses below. Each can have a model of its own (Configuration › AI › *What each AI use gets*): a
connection, or, for an Ollama connection, any model on its server. Without a choice a use gets the default model.

| Use | Where | What it needs |
|---|---|---|
| Notebook assistant | `nbai.py` | code for this platform, table lookups with tools; thinks first |
| Code suggestions as you type | `nbcomplete.py` | an answer in about a second; only the missing text |
| Ask AI in the SQL editors | `sqlai.py` | correct Trino SQL from the columns; quick |
| Why a run failed | `whyfailed.py` | reading a log; thinks first |
| Data agents | `agents.py` | questions answered with queries it runs: accuracy first; quick |
| App builder | `appai.py` | whole Streamlit apps that work; thinks first |
| AI functions on text | `aifunctions.py` | one label or short answer per row, many rows: fast and consistent |
| Semantic models: describe in words | `modeling.py` | a measure's SQL expression; quick |
| Observatory: questions | `observatory.py` | short answers with tools; quick |
| Observatory: narration | `observatory.py` | a sentence or two; quick |
| Showcase demo agent | `observatory_demo.py` | a short JSON choice; quick |
| Documentation drafts | `aidocs.py` | a table's description, its columns' descriptions and glossary terms, for the owner to accept; quick |
| Dataflows: describe in words | `dataflows.py` | a dataflow's steps as JSON, checked by compiling them; quick |
| Data quality: describe in words | `qualityai.py` | quality checks as JSON from a sentence or the table's columns and samples, each measured on the data before it's offered; quick |
| Search by meaning | `meaning.py` (Find, the Catalog, `search_catalog`, `find`) | an **embedding** model: nomic-embed-text (137 M, 0.3 GB; 100 tables in 0.7 s, a question in 12 ms). The question is also rewritten into table words by the default chat model (no thinking, 1.5 s at most), which lifts right-first answers from 15 to 18 of 20 |

("quick": the use asks without the model's silent thinking first; the others let it think.)

## The standing evals

Configuration › AI › "How well each use does" scores the uses with the model each is set to, through Studio's own prompts
(`aievals.py`): SQL (12 questions answered on an in-memory SQLite copy of three small tables: the model writes Trino SQL,
sqlglot translates it, the result is compared with a reference query's, extra columns allowed), AI functions (15
reviews, one with an injection), code suggestions (5 cursor positions), search by meaning (20 questions over 40 tables,
right among the first three) and documentation drafts (4 tables of different kinds). They run when an admin asks. Each run is model calls
on your AI account, so running by themselves is off until a platform admin ticks "Run them by themselves" there: then
they also run when a use's model changes, and after a start when a prompt changed (a hash of the prompts per suite). MCP:
`ai_evals`, `run_ai_evals` (platform admins).

Example scores from the machine in the comparison below (gemma4:26b, nomic-embed-text): SQL 12/12, functions 15/15,
suggestions 4/5, search 19/20, drafts 4/4. The suites tell models apart: on the same machine llama3.2:1b scored 4/12,
7/15 and 1/5, and llama3.1:8b 4/12, 14/15 and 5/5. Your scores depend on your models, their versions and your
hardware: the page shows your own.

## Model comparison: one measured example

What follows is **one measurement on one machine**, not a guarantee: a GPU machine with 64 GB of unified memory running
Ollama, with Studio's own prompts on real data through Studio's REST API. Other hardware, other model builds and newer
Ollama versions give other numbers; run the standing evals above on your own setup before you choose. Each model was
loaded first (load time apart), then every test ran **twice** to see whether the answers hold:

- **SQL** (`sqlai`'s prompt, thinking off): 12 questions on orders, reps and products (joins, top-N, a share of the total,
  top per group, a running total, month-over-month growth, comparing with the overall average); the SQL is run and its
  result compared with a reference query's.
- **Data questions with tools** (data agents, Observatory questions; thinking off): 4 questions with no schema given; right
  when the number is in the answer.
- **Code suggestions** (`nbcomplete`'s prompt, thinking off): 5 cursor positions in PySpark/pandas cells; right when the
  cell with the suggestion is valid Python and the suggestion isn't empty or a repeat.
- **AI functions** (`aifunctions`' prompt): 15 short reviews to label positive, negative or neutral (one carries an
  injected instruction).
- **App builder**: real builds through Studio's builder (describe → write → try headless → fix), two descriptions, twice.

Models with safety training removed ("abliterated", "amoral") are left out on purpose: not for a platform people share.

Right answers in the first and second run; seconds per request after loading (mean).

| Model | SQL /12 | Data questions /4 | Suggestions /5 | AI functions /15 | Loading |
|---|---|---|---|---|---|
| **gemma4:26b** | **12 · 12** (2.0 s) | **4 · 4** (3.1 s) | **5 · 5** (0.3 s) | **15 · 15** (0.18 s) | 11 s, 18.7 GB |
| qwen3-coder:latest (30B, 3B active) | 12 · 12 (1.3 s) | 4 · 4 (4.0 s) | 3 · 3 (0.3 s) | 14 · 14 (0.07 s) | 6 s, 18.6 GB |
| qwen3.6:35b-a3b | 11 · 12 (1.6 s) | 4 · 2 (4.2 s) | 3 · 4 (0.3 s) | 15 · 15 (0.22 s) | 22 s, 22.6 GB |
| ornith-1.5:35b | 11 · 11 (2.3 s) | 2 · 1 (7.2 s) | 3 · 2 (0.4 s) | 15 · 15 (0.14 s) | 8 s, 22.6 GB |
| qwen3.8:latest (27B dense) | 9 · 10 (8.5 s) | 4 · 4 (13 s) | 5 · 3 (1.1 s) | 15 · 15 (0.64 s) | 7 s, 17.7 GB |
| qwen3:14b | 9 · 8 (5.4 s) | 4 · 4 (11.7 s) | 4 · 4 (0.3 s) | 15 · 15 (0.14 s) | 3 s, 9.3 GB |
| llama3.1:8b | 4 · 6 (4.1 s) | 0 · 0 | 3 · 3 (0.2 s) | 14 · 14 (0.07 s) | 2 s, 4.9 GB |
| llama3.2:1b (one run) | 1 | 0 | 1 | 8 | 1 s, 1.3 GB |

The questions most often missed: the running total, the gross margin (a join and a per-row cost), and month-over-month
growth. The qwen models often repeat what's at the cursor already in code suggestions.

App builder (thinking on). The second description needs a join and a per-order cost (gross margin per category), so the
app's arithmetic was checked as well as its test:

| Model | Apps that work /4 | Fixes needed | Seconds per build | Margin computed right |
|---|---|---|---|---|
| **gemma4:26b** | **4** | 1 | 49–130 | **2 of 2** |
| qwen3-coder:latest | 4 | 0 | **13–20** | 1 of 2 (once a formula that is always 0) |
| qwen3.6:35b-a3b | 3 | 5 | 62–245 | 2 of 2 |
| claude-opus-5-5 (Anthropic, one run) | 2 of 2 | 0 | **17–21** | 1 of 1, and it also lists orders with no matching product |

An app that passes its try-out can still compute the wrong thing: the try-out says it runs and what it shows, not that
the numbers are right.

## What this example suggests

**gemma4:26b for every use**, on a machine like the one above. In this measurement it was the only model right in every
test in both runs, among the fastest, and the smallest of the strong ones (18.7 GB). One model for everything also
means it stays loaded: a second large model on a 64 GB machine whose memory the GPU shares means swapping (6–22 s each
time) whenever uses alternate.

Worth knowing:
- **qwen3-coder** is much faster at building apps (13–20 s against about a minute) and at AI functions on many rows,
  but can get an app's arithmetic wrong. Worth it only where speed matters more than a careful check.
- **qwen3.6:35b-a3b** is good at SQL but slower, thinks a lot, and sometimes answers or builds wrong.
- A cloud model (Anthropic, OpenAI-compatible) can be added as a connection and picked for one use only, e.g. the app
  builder (Claude Opus above: first try, no fixes, about 20 s a build). What the builder sends then leaves the
  platform: the workspace's table and column names, a few rows of the likeliest tables (as the builder sees them), the
  description and the app's code, and what its lookups return.

Configuration › AI › *Use the recommended models* sets the choices from this example on an Ollama connection whose
server has gemma4:26b; each use can still be changed on its own.

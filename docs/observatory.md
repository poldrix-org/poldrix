# Observatory

**Status › Observatory** (platform admins) shows what happens across the whole platform, live: workspaces, items and
the flows between them, with AI agents' actions as one more flow. Everything shown happened; nothing is invented.

## What it shows

- **A 3D stage** you can orbit. Left to right, the data's life: sources → ingest (eventstreams, mirrors, copy jobs) →
  store (lakehouses, their tables grouped) → transform (pipelines, notebooks, Spark jobs) → serve (semantic models,
  reports, data agents) → out (exports, sinks). Workspaces are lanes in depth, the busiest in front, laid out on their
  real lineage.
- **The MCP layer**: a wall behind the stage with a port per tool area. Every agent call (MCP, REST, data agents) dives
  through its port, the tool name showing, and lands on the item it touches. People come in through a smaller
  **Studio UI** gate. What a workspace does on its own (a schedule, a trigger, events arriving, its identity's queries)
  comes down from the workspace's figure in the top column (**Workspaces · on their own**, between people and
  agents) and goes through the port of what it used, in the data's colour.
- **Events by motion**: ingest, queries, runs, training, exports and governance each move in their own way. Heat is
  load (CPU seconds, recent ones weighing most), so one long Spark run outshines a thousand quick lookups.
- **Numbers**: events a minute; for the last hour, the share of work done by AI agents and by people, runs and rows
  read; the host's CPU, network and disk over 15 minutes.
- **The right column**: busiest workspaces and items, who's active (people and agents), what runs on its own
  (schedules, triggers) and **Just now**, the live list.
- **Evidence**: click a node or event to see when, who and how (MCP, REST, Studio, the platform), the tool and its
  redacted arguments, the audit, run or query record, and a link to open it in Studio. **Follow this agent** keeps the
  camera on one agent's calls.
- **Narration and Ask**: about every 50 seconds the configured AI model sums up the last events in a sentence or two.
  **Ask** takes a question; the model answers from the last 15 minutes, the last day of the audit log, recent runs and
  read-only MCP tools, all as the viewer.

The top bar has **Show tests**, **Just me**, **Pause**, **Sound** (off by default), **Quality**, **Theme** and **Demo**.

## Light and dark

The Observatory follows the appearance setting on your **Account** page (light, dark, or the system's). **Theme** switches
it for this browser only; switching back to what Account says makes it follow Account again. The colours mean the same
in both. In light the scene is painted rather than lit, without the glow that **Quality: high** adds in dark. A showcase
screen is dark; add `&theme=light` to its address for a light one.

## Showcase and demo modes

- **Showcase mode** (`/admin/observatory?showcase=1`): fullscreen for a screen in front of people. Every name is
  replaced on the server by a stable pseudonym ("Workspace Kestrel", "an analyst"); no SQL, arguments or row data leave
  the server, and there's no Ask box. A camera tour moves between busy parts of the stage.
- **Demo mode**: a real AI agent works in a **Showcase** workspace with sample data, as that workspace's identity,
  through the same MCP tools as any agent. Every few minutes while a showcase screen is open, the model picks the next
  task from a fixed menu (load orders, run a pipeline, queries, quality checks, documentation, an AutoML model, a data
  agent's answer, the bicycles sample) and says why. It runs a capped number of tasks an hour, and none when nobody
  watches. The admin who switches it on creates the workspace's lakehouse and eventstream; the agent can't create those
  or drop tables, and it promotes rather than certifies.

## Privacy and limits

- Platform admins only: it spans every workspace.
- Showcase mode shows no names, no SQL and no row data. Narration uses real names and numbers, never row data.
- Events live in memory (the last 30 minutes, bounded); nothing new is stored on disk except demo mode's state. A
  restart starts the picture afresh; there is no scrubbing back, only pause.
- Without WebGL the 3D view is replaced by a notice; the numbers and the live list keep running.

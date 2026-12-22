# User data functions

A **user data functions** item is one Python file of functions, written with Fabric's `fabric.functions` decorators, that
the workspace's members call from Studio (the item's Run form), a pipeline's Function step, notebooks
(`notebookutils.udf.getFunctions("<item>").<function>(…)`), the API (`POST /api/v1/functions/<workspace>/<item>/<function>`
with an access token) and MCP (`save_functions`, `run_function`). A call runs **as the person who makes it**.

```python
import fabric.functions as fn

udf = fn.UserDataFunctions()


@udf.function()
def discount(amount: float, percent: float = 10) -> float:
    """The amount after a discount."""
    if not 0 <= percent <= 100:
        raise fn.UserThrownError("percent is 0 to 100")
    return round(amount * (1 - percent / 100), 2)
```

`udf.sql("SELECT … WHERE id = ?", [id], lakehouse="<lh>")` gives a list of dicts and `udf.df(…)` a DataFrame: one SELECT,
INSERT, UPDATE, DELETE or MERGE at a time, as the caller, on this workspace's lakehouses only (reading through them
what other workspaces share with it, such as the views of a data product it subscribes to). `@udf.connection(argName,
alias)` (the alias is a lakehouse), `@udf.context(argName)` and `fn.UserThrownError` work as in Fabric.

## Writing back to a database

A database connection of the workspace (Postgres, MySQL/MariaDB, SQL Server; Connections) can be given to its functions,
once a workspace admin switches that on for it (Connections › **Let functions use it**, or `let_functions_use_connection`):

```python
@udf.connection(argName="shop", alias="shop_db")          # the connection's name
@udf.function()
def approve_reorder(shop, stock_item_id: int, quantity: int) -> int:
    if not 0 < quantity <= 10_000:
        raise fn.UserThrownError("quantity: 1 to 10,000")
    row = shop.sql("INSERT INTO warehouse.purchase_orders (stock_item_id, quantity, status) VALUES (?, ?, 'approved') RETURNING po_id",
                   [stock_item_id, quantity])
    return row[0]["po_id"]
```

`shop.sql(…, [values])` gives a list of dicts, `shop.execute(…)` how many rows changed, and Fabric's
`conn = shop.connect(); cur = conn.cursor(); cur.execute(…, (…)); conn.commit()` works too. The `?`s are the values, sent
as parameters, never pasted into the SQL. Studio runs each statement with the connection's own login, for whoever calls
the function (an app's viewers too), like a stored procedure: the function's code decides what's run, the caller only
gives its arguments, and the code still never gets the password or the network. So letting functions use a connection
is the admin's decision: what its login may do, the functions may do; a login with only the rights they need is best.
Every statement is in the audit log (*A function used a connection*: who called, which function, the SQL, the outcome).

## Where the code runs

In the `functions` container (`images/functions/runner.py`, `child.py`): no network, a read-only file system, no
credentials, one process and one user per call (1 GB of memory, two minutes, a result of 1 MB at most); everything of that
user is killed and its folder removed when the call ends. The code never gets the caller's token: it asks Studio for
queries over a socket, and Studio checks and runs them as the caller (`studio/app/udf.py`). Details:
[security.md](security.md) (User data functions).

## Packages

Functions have pandas, numpy, python-dateutil and pydantic (the functions image's packages, pinned), and the packages a
platform admin approved **for functions**:

- **Approve** in Configuration › AI & Runtime › Apps & packages › *Packages functions may import*, or MCP `approve_function_package(name,
  version)` (platform admins; audited like every admin change). `function_packages` lists the image's packages and the
  approved ones (ready, installing, or failed with why); `remove_function_package(name)` takes one away.
- Studio installs it with pip, **wheels only** (nothing is built, no setup code runs), pinned to the versions the functions
  image has (one that needs another numpy is refused, saying so), into a folder of its own on the `fn-packages` volume.
  It's a list and a volume apart from the apps' approved packages (`app-packages`): the images differ, and an app's package
  isn't a function's.
- Then it's **tried**: a tiny function that imports it runs once in the functions sandbox (as nobody: it can't query);
  only a package that imports there is ready.
- The functions container mounts `fn-packages` **read-only** at `/opt/poldrix-packages`, and each call adds its packages to
  `sys.path` **after** the image's own and `fabric`, so an approved package can't replace pandas, numpy or `fabric.functions`
  (a package whose only modules the image has already is refused).
- **Still no network**: a package that needs the internet installs but can't reach it.
- The editor (and `save_functions`'s `problems`) says when the code imports something that isn't installed for functions.

Machinery shared with apps' packages: `studio/app/apppackages.py` with a target (`"apps"` | `"functions"`); the functions
service writes what its image has to `/run/poldrix-fn/base.json` when it starts.

"""poldrix notebook helpers.

Everything runs as *you*: the Keycloak token JupyterHub received at login is used
for the catalog (Lakekeeper), for Trino and for Spark, so the same permissions
apply everywhere.

    import poldrix
    lh = poldrix.lakehouse("sales")            # attach a lakehouse by its SQL-endpoint name
    lh.sql("select 1")                       # Trino (the lakehouse's SQL endpoint) -> pandas
    tbl = lh.table("bronze.orders")          # PyIceberg table
    poldrix.token()                            # your current access token (auto-renewed)
    spark = lh.spark()                       # SparkSession; tables are lh.<ns>.<table>
    spark.read.parquet(lh.files("raw/x"))    # the lakehouse's Files/ area (s3a:// URL)
    lh.fs.ls(lh.files_root)                  # Files/ as an fsspec filesystem (pandas, polars, ...)
    poldrix.lakehouses()                       # what you can see
    with lh.batch("blocks", ["bronze.blocks", "bronze.txs"]) as b: ...   # tables read whole per batch (Batch)
"""
from __future__ import annotations

import base64
import json
import os
import re
import sys
import tempfile
import threading
import time
from dataclasses import dataclass

import requests

DOMAIN = os.environ.get("POLDRIX_DOMAIN", "")      # (set wherever the platform runs this code: notebooks, pipelines)
CATALOG_URL = f"https://catalog.{DOMAIN}/catalog"
MGMT_URL = f"https://catalog.{DOMAIN}/management/v1"
TRINO_HOST = f"trino.{DOMAIN}"
STUDIO_URL = f"https://{DOMAIN}"


_token_cache: dict = {"token": "", "exp": 0.0}


def _exp(tok: str) -> float:
    try:
        return json.loads(base64.urlsafe_b64decode(tok.split(".")[1] + "=="))["exp"]
    except Exception:
        return 0.0


def token(min_valid: int = 120) -> str:
    """Your current access token. Fetched from JupyterHub, which refreshes it with your
    (offline) refresh token before it expires, so it keeps working however long the
    server runs. Valid for at least `min_valid` seconds."""
    if _token_cache["exp"] - time.time() > min_valid:
        return _token_cache["token"]
    api, server_token = os.environ.get("JUPYTERHUB_API_URL"), os.environ.get("JUPYTERHUB_API_TOKEN")
    tok = ""
    if api and server_token:
        # the hub hands out the current access token only (the refresh token stays there)
        r = requests.get(f"{api}/poldrix/token", headers={"Authorization": f"token {server_token}"}, timeout=30)
        if r.ok:
            tok = r.json().get("access_token", "")
    tok = tok or _token_file() or os.environ.get("POLDRIX_TOKEN", "")          # fallback: token from server start
    if not tok or _exp(tok) - time.time() < 30:
        raise RuntimeError("Your login has expired. Log in again: File > Log Out, then sign in.")
    _token_cache.update(token=tok, exp=_exp(tok))
    return tok


def _token_file() -> str:
    """A streaming job's run keeps its renewed sign-in in a file (POLDRIX_TOKEN_FILE): the newer of it and the start's."""
    path = os.environ.get("POLDRIX_TOKEN_FILE")
    if not path:
        return ""
    try:
        with open(path) as f:
            tok = f.read().strip()
    except OSError:
        return ""
    return tok if _exp(tok) > _exp(os.environ.get("POLDRIX_TOKEN", "")) else ""


def read_eventstream(spark, name: str, starting: str = "latest"):
    """A workspace eventstream as a Spark streaming DataFrame (Kafka: key, value as text, eventstream, partition, offset,
    timestamp), in a streaming Spark job definition that lists it (its Kafka key is the job's own). `starting`:
    "latest" (new events on; the query's checkpoint takes over after its first batch) or "earliest" (all that's kept)."""
    raw = os.environ.get("POLDRIX_KAFKA")
    if not raw:
        raise RuntimeError("read_eventstream works in a streaming Spark job definition that lists the eventstream "
                           "(Studio: the job's Eventstreams it reads).")
    k = json.loads(raw)
    topic = (k.get("eventstreams") or {}).get(name)
    if not topic:
        listed = ", ".join(sorted(k.get("eventstreams") or {})) or "none"
        raise LookupError(f"eventstream {name!r} isn't one this job reads (it reads: {listed}); add it to the job.")
    if starting not in ("latest", "earliest"):
        raise ValueError('starting: "latest" or "earliest"')
    user, pw = k["username"].replace('"', ''), k["password"].replace('"', '')
    jaas = f'org.apache.kafka.common.security.scram.ScramLoginModule required username="{user}" password="{pw}";'
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", k["bootstrap"])
          .option("kafka.security.protocol", k.get("security_protocol", "SASL_SSL"))
          .option("kafka.sasl.mechanism", k.get("sasl_mechanism", "SCRAM-SHA-256"))
          .option("kafka.sasl.jaas.config", jaas)
          .option("groupIdPrefix", k["group_prefix"])
          .option("subscribe", topic)
          .option("startingOffsets", starting)
          .option("failOnDataLoss", "false")          # (events past the eventstream's retention are gone, not an error)
          .load())
    from pyspark.sql import functions as F
    return df.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                     F.lit(name).alias("eventstream"), "partition", "offset", "timestamp")


def whoami() -> dict:
    return _get(f"{MGMT_URL}/whoami")


# set by the platform (Lakehouse.spark): never from a workspace's Spark settings (Studio's pipelines.SPARK_RESERVED too)
_SPARK_RESERVED = re.compile(r"^spark\.(sql\.catalog\.|sql\.extensions$|sql\.defaultCatalog$|hadoop\.fs\.s3a\.|openlineage\.|extraListeners$|redaction\.|ui\.|sql\.execution\.arrow\.)")


def _default_heap() -> str:
    from poldrix_shared_spark import default_heap
    return default_heap()


def _workspace_spark_conf(project_id: str) -> dict:
    """The workspace environment's Spark settings (spark-defaults.conf: "key value" lines; Environment page), without the
    platform's own. {} when there are none."""
    try:
        r = requests.get(f"{STUDIO_URL}/api/v1/workspaces/{project_id}/files/spark-defaults.conf",
                         headers={"Authorization": f"Bearer {token()}"}, timeout=30)
    except Exception:
        return {}
    if r.status_code != 200:
        return {}
    out = {}
    for line in r.text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        k, _, v = line.replace("=", " ", 1).partition(" ") if "=" in line.split(" ", 1)[0] else line.partition(" ")
        k, v = k.strip(), v.strip()
        if k.startswith("spark.") and not _SPARK_RESERVED.match(k) and v:
            out[k] = v
    return out


def environment(workspace: str | None = None, name: str | None = None):
    """Install a workspace's requirements.txt into this kernel (Fabric: attach an Environment), or one of its named
    environments: poldrix.environment(name="churn-lgbm"), with exactly the versions it's locked to.

    Pipelines do this by themselves: the workspace's requirements.txt, or the environment the step or this line names."""
    import subprocess
    import sys
    if name:
        return _named_environment(workspace, name)
    wss = _get(f"{STUDIO_URL}/api/v1/workspaces")
    wss = wss.get("workspaces", wss) if isinstance(wss, dict) else wss
    match = [w for w in wss if workspace is None or workspace in (w.get("name"), w.get("id"), *w.get("aliases", []))]
    if len(match) != 1:
        raise LookupError("pass workspace= (one of: " + ", ".join(w.get("name", "?") for w in wss) + ")")
    r = requests.get(f"{STUDIO_URL}/api/v1/workspaces/{match[0]['id']}/files/requirements.txt",
                     headers={"Authorization": f"Bearer {token()}"}, timeout=60)
    if r.status_code == 404:
        print("this workspace has no requirements.txt")
        return
    r.raise_for_status()
    with tempfile.NamedTemporaryFile("wb", suffix=".txt", delete=False) as f:
        f.write(r.content)
    subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "-r", f.name], check=True)
    print("installed:", ", ".join(l.strip() for l in r.text.splitlines() if l.strip() and not l.startswith("#")))


_env_held: dict = {}                                       # an environment's copy → its lock, held until this kernel ends


def _env_hold(site):
    """This kernel uses this copy of an environment (or is about to make it): another notebook doesn't clear it away."""
    import fcntl
    if site not in _env_held:
        f = open(site.parent / f".{site.name}.lock", "w")
        fcntl.flock(f, fcntl.LOCK_SH)
        _env_held[site] = f


def _env_clear(root, keep):
    """The copies of an environment's other versions, except the ones a running notebook still imports from."""
    import fcntl
    import shutil
    for old in root.iterdir():
        if old == keep or old in _env_held or old.name.startswith("."):
            continue
        with open(root / f".{old.name}.lock", "w") as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                continue
            shutil.rmtree(old, ignore_errors=True)


def _named_environment(workspace: str | None, name: str):
    """Put a named environment first on this kernel's path. Kept in the home folder: installed once per set of versions."""
    import importlib
    import shutil
    import subprocess
    from pathlib import Path
    import poldrix_envs as envs
    if os.environ.get("POLDRIX_ENVIRONMENT") == name:          # (a run that made it ready before this code; or called twice)
        print(f"environment {name}: ready")
        return
    if workspace is None:
        w = current_workspace()
        if not w:
            raise LookupError("which workspace? This notebook isn't in a workspace folder: pass workspace=")
        wid = w["id"]
    else:
        wid = next(iter(_workspace_ids(workspace)), None)
        if wid is None:
            raise LookupError(f"no workspace {workspace!r} among yours")
    txt, lockfile = envs.files(name)
    try:
        req = workspace_file(txt, wid).decode()
    except FileNotFoundError:
        raise LookupError(f"this workspace has no environment called {name!r} (Studio: Environment)") from None
    try:
        lock = workspace_file(lockfile, wid).decode()
    except FileNotFoundError:
        lock = ""
    root = Path.home() / ".cache" / "poldrix-environments" / wid / name
    root.mkdir(parents=True, exist_ok=True)
    had = envs.usable(req, lock)
    site = root / envs.key(lock) if had else None
    if site:
        _env_hold(site)
    if site is None or not site.is_dir():
        print(f"environment {name}: installing " + ("its locked versions" if had else "and locking the versions") + " …", flush=True)
        work = Path(tempfile.mkdtemp(prefix=".new-", dir=root))
        try:
            (work / "req.txt").write_text(lock if had else req)
            p = subprocess.run(envs.pip_install(sys.executable, str(work / "site"), str(work / "req.txt"), had), capture_output=True, text=True)
            if p.returncode:
                raise RuntimeError(f"environment {name} couldn't be installed:\n" + (p.stderr or p.stdout)[-3000:])
            if not had:
                frozen = subprocess.run(envs.pip_freeze(sys.executable, str(work / "site")), capture_output=True, text=True, check=True).stdout
                lock = envs.lock_text(req, frozen)
                r = requests.put(f"{STUDIO_URL}/api/v1/workspaces/{wid}/files/{lockfile}", data=lock.encode(),
                                 headers={"Authorization": f"Bearer {token()}"}, timeout=60)
                if r.status_code >= 300:
                    print(f"(the versions weren't locked for the others: {r.status_code}; a contributor's notebook or a pipeline run does that)")
                site = root / envs.key(lock)
                _env_hold(site)
            if not site.is_dir():
                os.replace(work / "site", site)
        finally:
            shutil.rmtree(work, ignore_errors=True)
        _env_clear(root, site)
    here = {p.name.removesuffix(".py") for p in site.iterdir()}
    stale = sorted(m for m, mod in list(sys.modules.items()) if m in here and not str(getattr(mod, "__file__", "") or "").startswith(str(site)))
    sys.path.insert(0, str(site))
    importlib.invalidate_caches()
    os.environ["PYTHONPATH"] = str(site) + os.pathsep + os.environ.get("PYTHONPATH", "")    # (what this kernel starts too)
    os.environ["POLDRIX_ENVIRONMENT"] = name
    print(f"environment {name}: ready" + (f". Restart the kernel and run this first: {', '.join(stale[:5])} "
                                          "already loaded from elsewhere" if stale else ""))


_mlflow_refresher = None


def mlflow(experiment: str | None = None, workspace: str | None = None):
    """MLflow, tracking to Poldrix (as you), inside a workspace. Returns the `mlflow` module.

        mlflow = poldrix.mlflow("churn", workspace="Sales")   # experiment "churn" in Sales
        mlflow.autolog()
        mlflow = poldrix.mlflow(workspace="Sales")            # tracking / models:/ only
        mlflow = poldrix.mlflow("churn")                      # in the notebook's own workspace (one that moves between stages)

    Each workspace has its own MLflow workspace: experiment and model names are per workspace,
    and only its members see them. `workspace` (name or id) left out: the notebook's own workspace
    (a pipeline run's, or the workspace folder it's in), else the only one you can see."""
    import threading
    import mlflow as _mlflow
    global _mlflow_refresher
    os.environ["MLFLOW_TRACKING_URI"] = f"{STUDIO_URL}/mlflow"
    os.environ["MLFLOW_TRACKING_TOKEN"] = token()
    if _mlflow_refresher is None:          # keep the bearer token fresh for long trainings
        def refresh():
            while True:
                time.sleep(60)
                try:
                    os.environ["MLFLOW_TRACKING_TOKEN"] = token()
                except Exception:
                    pass
        _mlflow_refresher = threading.Thread(target=refresh, daemon=True, name="poldrix-mlflow-token")
        _mlflow_refresher.start()
    wss = _get(f"{STUDIO_URL}/api/v1/workspaces")
    if workspace is None:                   # the notebook's own workspace (Fabric's default), else the only one you have
        here = current_workspace()
        ws = next((w for w in wss if here and w["id"] == here["id"]), None) or (wss[0] if len(wss) == 1 else None)
        if ws is None:
            raise LookupError("pass workspace= (one of: " + ", ".join(w["name"] for w in wss) + ")")
    else:
        found = [w for w in wss if workspace in (w["id"], w["name"], *w.get("aliases", []))]
        if len(found) != 1:
            raise LookupError(f"no single workspace {workspace!r} (yours: " + ", ".join(w["name"] for w in wss) + ")")
        ws = found[0]
    name = f"ws-{ws['id']}"
    os.environ["MLFLOW_WORKSPACE"] = name
    if hasattr(_mlflow, "set_workspace"):
        _mlflow.set_workspace(name)
    if experiment:
        _mlflow.set_experiment(experiment)
    _mlflow_compat(_mlflow)
    try:                                    # every run records its data, code, packages and prompts
        import poldrix_runrecord
        poldrix_runrecord.install(_mlflow)
    except Exception as e:                  # noqa: BLE001 — (tracking works without)
        print(f"(runs won't record their data and code: {e})")
    return _mlflow


def _mlflow_compat(_mlflow):
    """MLflow 3: autologged models are "logged models" of their own, no longer artifacts of the run
    at runs:/<run>/model. Fabric's notebooks register exactly that URI; resolve it to the run's
    logged model so the registered version points at real files."""
    if getattr(_mlflow.register_model, "_poldrix", False):
        return
    import re as _re
    orig = _mlflow.register_model

    def register_model(model_uri, name, *args, **kw):
        m = _re.match(r"^runs:/([^/]+)/(.+?)/?$", str(model_uri))
        if m and hasattr(_mlflow, "search_logged_models"):
            run_id, path = m.groups()
            client = _mlflow.MlflowClient()
            try:
                files = [f.path for f in client.list_artifacts(run_id, path)]
            except Exception:
                files = []
            if not any(f.endswith("MLmodel") for f in files):
                exp = client.get_run(run_id).info.experiment_id
                found = _mlflow.search_logged_models(experiment_ids=[exp], output_format="list",
                                                     filter_string=f"source_run_id = '{run_id}'")
                pick = [x for x in found if x.name == path] or found
                if pick:
                    model_uri = f"models:/{pick[0].model_id}"
        return orig(model_uri, name, *args, **kw)
    register_model._poldrix = True
    _mlflow.register_model = register_model


_lh_cache: list = [0.0, None]


def lakehouses() -> list[dict]:
    """Lakehouses (warehouses) you can see, across all workspaces. One call to Studio (cached for
    a minute: every Spark session start asks); older Studios: one Lakekeeper call per workspace."""
    if _lh_cache[1] is not None and time.time() < _lh_cache[0]:
        return [dict(x) for x in _lh_cache[1]]
    try:
        out = _get(f"{STUDIO_URL}/api/v1/lakehouses")
        _lh_cache[:] = [time.time() + 60, out]
        return [dict(x) for x in out]
    except Exception:
        pass
    out = []
    for p in _get(f"{MGMT_URL}/project-list")["projects"]:
        whs = _get(f"{MGMT_URL}/warehouse", headers={"x-project-id": p["project-id"]})
        for w in whs.get("warehouses", []):
            out.append({"workspace": p["project-name"], "project_id": p["project-id"],
                        "lakehouse": w["name"], "warehouse_id": w["id"]})
    return out


def _workspace_ids(workspace: str) -> set[str]:
    """Ids of the workspace called `workspace`: its id, its name, or an earlier name (renamed)."""
    try:
        wss = _get(f"{STUDIO_URL}/api/v1/workspaces")
    except Exception:
        return set()
    return {w["id"] for w in wss if workspace in (w["id"], w["name"], *w.get("aliases", []))}


def lakehouse(name: str, workspace: str | None = None) -> "Lakehouse":
    """Attach a lakehouse. `name` is the lakehouse name (= its SQL endpoint / Trino catalog)."""
    found = lakehouses()
    if not any(l["lakehouse"] == name for l in found):      # made in the last minute: ask again
        _lh_cache[0] = 0.0
        found = lakehouses()
    matches = [l for l in found if l["lakehouse"] == name
               and (workspace is None or workspace in (l["workspace"], l["project_id"]))]
    if not matches and workspace is not None:        # the workspace was renamed since the code was written
        ids = _workspace_ids(workspace)
        matches = [l for l in found if l["lakehouse"] == name and l["project_id"] in ids]
    if not matches:
        raise LookupError(f"lakehouse {name!r} not found (or no access)")
    if len(matches) > 1:
        raise LookupError(f"lakehouse {name!r} exists in several workspaces; pass workspace=")
    m = matches[0]
    return Lakehouse(name=name, workspace=m["workspace"],
                     warehouse=f'{m["project_id"]}/{name}')


@dataclass
class Lakehouse:
    name: str          # also the Trino catalog name
    workspace: str
    warehouse: str     # "<project-id>/<warehouse>" for the Iceberg REST catalog

    def __repr__(self):
        return f"<Lakehouse {self.workspace}/{self.name}>"

    # ── PyIceberg ──
    @property
    def catalog(self):
        """PyIceberg catalog (re-created when the token is renewed)."""
        if getattr(self, "_cat_token", None) == token():
            return self._cat
        from pyiceberg.catalog import load_catalog
        now = token()
        self._cat = load_catalog(self.name, type="rest", uri=CATALOG_URL, warehouse=self.warehouse, token=now,
                                 **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
        self._cat_token = now                    # (only once it's there: a failed connection is tried again)
        self._cat._poldrix_lh = self.name          # lineage: tables of this catalog are "<lakehouse>.<ns>.<table>"
        self._cat._poldrix_lakehouse = self        # a table's storage credentials are renewed through it (_fresh_io)
        _instrument_pyiceberg()
        return self._cat

    def table(self, identifier: str):
        return self.catalog.load_table(identifier)

    def tables(self) -> list[str]:
        return [".".join(t) for ns in self.catalog.list_namespaces()
                for t in self.catalog.list_tables(ns)]

    def write_table(self, name: str, data, mode: str = "overwrite") -> int:
        """Write data to a table without Spark, making the schema and the table when they aren't there; gives the rows
        written.

            lh.write_table("bronze_web.visits", df)                                # all rows replaced (createOrReplace)
            lh.write_table("bronze_web.visits", df, mode="append")                 # rows added
            lh.write_table("silver_web.daily", duckdb.sql("SELECT ..."))           # read in batches, larger than memory

        data: a pandas or polars DataFrame, a pyarrow table or reader, a DuckDB query, or a list of dicts. Column names
        become lowercase letters, digits and _. One commit: readers see all of it or none. Overwriting keeps the table
        (its rules, description and history) and adds columns it doesn't have yet; one the data lacks stays, empty."""
        import poldrix_tables as pt
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
        if mode not in ("overwrite", "append"):
            raise ValueError(f"mode {mode!r}: overwrite (all rows replaced) or append (rows added)")
        schema, table = _ident(self, name).split(".")
        batches, again = pt.batches_of(data)
        where = f"{self.name}.{schema}.{table}"

        def write():
            known = None
            if mode == "append":
                try:
                    known = {f.name for f in self.catalog.load_table((schema, table)).schema().fields}
                except (NoSuchTableError, NoSuchNamespaceError):
                    pass
            return pt.write_batches(self, schema, table, pt.checked(batches(), known, where), overwrite=mode == "overwrite",
                                    add_columns=mode == "overwrite")
        return _committed(write, 4 if again else 1)

    # ── batches over several tables, read whole (Iceberg commits are per table) ──
    def batch(self, name: str, tables: list[str], column: str = "batch_id", log: str = "dbo.batch_log") -> "Batch":
        """A job's batch that writes several tables, for readers that must see all of it or none (Batch):

            with lh.batch("orders", ["bronze_erp.orders", "bronze_erp.order_lines"]) as b:
                b.tag(orders_df).writeTo("sales.bronze_erp.orders").append()
                ...
            lh.last_complete_batch("orders")       # readers: WHERE batch_id <= that"""
        return Batch(self, name, tables, column, log)

    def last_complete_batch(self, name: str, log: str = "dbo.batch_log") -> int:
        """The id of the last batch `name` that completed (0: none yet). Rows with a batch id up to it are whole; later
        ones may still be being written, or be left from a batch that failed."""
        return _batch_ids(self, _ident(self, log), name)[0]

    # ── Files (the unmanaged area next to Tables) ──
    def files_credentials(self, write: bool = False, attached: tuple = ()) -> dict:
        """Short-lived S3 credentials limited to this lakehouse's Files/ (cached until near expiry);
        with `attached`, other lakehouses' Files too (a notebook's added lakehouses, for Spark)."""
        key = ("_fc_w" if write else "_fc_r") + ("_" + ",".join(attached) if attached else "")
        c = self.__dict__.get(key)
        if c is None or time.time() > c["_exp"] - 900:
            params = {"write": "true" if write else "false"}
            if attached:
                params["attached"] = ",".join(attached)
            r = requests.get(f"{STUDIO_URL}/api/v1/lakehouses/{self.name}/files-credentials",
                             params=params,
                             headers={"Authorization": f"Bearer {token()}"}, timeout=30)
            r.raise_for_status()
            c = r.json()
            from datetime import datetime
            c["_exp"] = datetime.fromisoformat(c["expiration"]).timestamp()
            self.__dict__[key] = c
        return c

    @property
    def files_root(self) -> str:
        c = self.files_credentials()
        return f"{c['bucket']}/{c['prefix']}"

    def files(self, path: str = "") -> str:
        """s3a:// URL of a path under Files/, for Spark (`spark.read.parquet(lh.files("raw/x"))`).
        A path in a Files shortcut to another lakehouse points at the shortcut's source."""
        return "s3a://" + self.file_key(path)

    def file_key(self, path: str = "") -> str:
        """"bucket/key" of a path under Files/ (shortcuts followed), for `lh.fs.open(lh.file_key("x.csv"))`."""
        path = path.lstrip("/")
        c = self.files_credentials()
        for sc in sorted(c.get("shortcuts", []), key=lambda s: -len(s["path"])):
            if path == sc["path"] or path.startswith(sc["path"] + "/"):
                return f"{c['bucket']}/{sc['prefix']}{path[len(sc['path']):].lstrip('/')}"
        return f"{self.files_root}{path}"

    @property
    def fs(self):
        """fsspec (s3fs) filesystem for Files/ (read + write if you're a contributor)."""
        try:
            c = self.files_credentials(write=True)
        except requests.HTTPError:
            c = self.files_credentials()
        import s3fs
        fs = s3fs.S3FileSystem(key=c["access_key_id"], secret=c["secret_access_key"],
                               token=c["session_token"],
                               client_kwargs={"endpoint_url": c["endpoint"], "region_name": c["region"]})
        if not getattr(fs, "_poldrix_lh", None):  # fsspec hands back the same instance: wrap it once
            fs._poldrix_lh, orig_open = self.name, fs.open

            def open_(path, mode="rb", *a, **kw):
                if "r" in mode:
                    self._file_read(path)        # lineage: a later PyIceberg write came from this
                return orig_open(path, mode, *a, **kw)
            fs.open = open_
        return fs

    def _file_read(self, path: str):
        try:
            key, c = str(path).split("://", 1)[-1], self.files_credentials()
            rel = None
            if key.startswith(self.files_root):
                rel = key[len(self.files_root):]
            else:
                for sc in c.get("shortcuts", []):
                    pre = f"{c['bucket']}/{sc['prefix']}"
                    if key.startswith(pre):
                        rel = f"{sc['path']}/{key[len(pre):]}".rstrip("/")
            if rel is not None:
                _read("poldrix-files", f"{self.name}/Files/{rel}".rstrip("/"))
        except Exception:
            pass

    # ── Trino (SQL endpoint) ──
    def sql(self, query: str):
        import pandas as pd
        import trino
        conn = trino.dbapi.connect(host=TRINO_HOST, port=443, http_scheme="https",
                                   auth=trino.auth.JWTAuthentication(token()), catalog=self.name, schema="dbo",
                                   source=lineage_source())
        cur = conn.cursor()

        def one(q):
            cur.execute(q)
            return cur.fetchall()
        import poldrix_viewsec                     # views run as their reader unless they say otherwise (Studio's viewsec.py)
        rows = poldrix_viewsec.run_view(one, query, self.name, "dbo", lambda m: None)
        _sql_read(cur.query_id)                  # lineage: the tables it read, for a later PyIceberg write
        cols = [d[0] for d in cur.description] if cur.description else []
        return pd.DataFrame(rows, columns=cols)

    # ── Spark ──
    def spark(self, app_name: str = "poldrix", new: bool = False, fabric_paths: bool = True, conf: dict | None = None,
              shared: bool | None = None, restart: bool = False):
        """SparkSession (local mode) with this lakehouse as catalog `<name>`.

        Spark keeps the token it starts with (always at least ~1 hour of validity).
        For longer jobs, or if Spark reports an expired token, call `lh.spark(new=True)`.

        With fabric_paths (default), Fabric-style relative paths work against this lakehouse:
        `spark.read.parquet("Files/raw/x")` and `df.write.format("delta").save("Tables/sales")`
        (an Iceberg table dbo.sales; "Tables/<schema>/<table>" for another schema).
        conf: more Spark settings ({"spark.sql.shuffle.partitions": "8", "spark.driver.memory": "2g"}), e.g. a Spark job
        definition's. The platform's own (catalogs, Files credentials, extensions, lineage) aren't among them: a Spark job
        definition refuses those (pipelines.spark_job_json).

        shared: the one Spark session your notebooks share (high concurrency, poldrix_shared_spark): started by the first
        notebook that asks, attached in about a second by the next ones, with the same temp views and cache. None: as the
        notebook's "Shared Spark session" setting says (never in pipeline runs). restart (with shared): start it over, e.g.
        on another lakehouse or with a renewed token."""
        import poldrix_shared_spark as css
        import poldrix_sparkwatch as watch
        if which := watch.gone():             # (its JVM stopped, in this very cell: a new one)
            print(watch.let_go(which))
        if shared is None:
            shared = shared_default()
        if shared:
            return self._shared_spark(app_name, fabric_paths, conf, restart or new)
        if _shared_state[0] is not None:
            raise RuntimeError("This kernel uses the shared Spark session: restart the kernel for a session of its own "
                               "(and turn the notebook's shared session off).")
        from pyspark.sql import SparkSession
        active = SparkSession.getActiveSession()
        if active is not None and new:
            active.stop()
        pairs = self.spark_conf(app_name, conf)
        if (active is None or new) and not os.environ.get("POLDRIX_RUN_ID"):
            if said := watch.tight(pairs.get("spark.driver.memory") or _default_heap(), *css.memory(), css.spark_jvms()):
                print(said)
        b = SparkSession.builder.appName(app_name)
        for k, v in pairs.items():
            b = b.config(k, v)
        session = b.getOrCreate()
        if fabric_paths:
            _fabric_paths(self, session)
        _instrument_spark_reads()
        return session

    def spark_conf(self, app_name: str = "poldrix", conf: dict | None = None) -> dict:
        """Every Spark setting a session on this lakehouse starts with (catalogs, Files credentials, the workspace
        environment's settings, then `conf`, lineage, the UI), in order: a later one wins."""
        c = f"spark.sql.catalog.{self.name}"
        b = _Conf()
        try:                        # the notebook's default lakehouse: its attached ones' Files too
            att = attached_lakehouses()
            attached = tuple(n for n, _ in att[1:]) if att and att[0][0] == self.name else ()
        except Exception:
            attached = ()
        try:                        # s3a access to Files/ (read + write if you may), attached lakehouses' too
            try:
                fc = self.files_credentials(write=True, attached=attached)
            except requests.HTTPError:
                fc = self.files_credentials(attached=attached)
            _attached_files.clear()
            _attached_files.update({a["lakehouse"]: f"s3a://{fc['bucket']}/{a['prefix']}" for a in fc.get("attached", [])})
            h = f"spark.hadoop.fs.s3a.bucket.{fc['bucket']}"
            b = (b.config(f"{h}.endpoint", fc["endpoint"])
                  .config(f"{h}.endpoint.region", fc["region"])
                  .config(f"{h}.path.style.access", "true")
                  .config(f"{h}.aws.credentials.provider",
                          "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
                  .config(f"{h}.access.key", fc["access_key_id"])
                  .config(f"{h}.secret.key", fc["secret_access_key"])
                  .config(f"{h}.session.token", fc["session_token"]))
        except Exception as e:      # Files access is optional for table work
            print(f"(no Files access for {self.name}: {e})")
        # every lakehouse you can see is a Spark catalog too (loaded only when used): shortcuts
        # (Iceberg views onto another lakehouse) resolve, and `other_lh.schema.table` just works
        try:
            others = [l for l in lakehouses() if l["lakehouse"] != self.name]
        except Exception:
            others = []
        try:                        # and those of tables other workspaces share with yours (only those tables open)
            known = {l["lakehouse"] for l in others} | {self.name}
            others += [l for l in _get(f"{STUDIO_URL}/api/v1/lakehouses?shared=1") if l.get("shared") and l["lakehouse"] not in known]
        except Exception:
            pass
        for l in others:
            o = f"spark.sql.catalog.{l['lakehouse']}"
            b = (b.config(o, "org.apache.iceberg.spark.SparkCatalog").config(f"{o}.type", "rest")
                  .config(f"{o}.uri", CATALOG_URL).config(f"{o}.warehouse", f"{l['project_id']}/{l['lakehouse']}")
                  .config(f"{o}.token", token(min_valid=3000))
                  .config(f"{o}.header.X-Iceberg-Access-Delegation", "vended-credentials")
                  .config(f"{o}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                  .config(f"{o}.client.region", "us-east-1"))
        conf = {**_workspace_spark_conf(self.warehouse.split("/")[0]), **dict(conf or {})}   # (the environment's, then what's asked here)
        memory = conf.pop("spark.driver.memory", None)
        for k, v in conf.items():
            b = b.config(str(k), str(v))
        b = _openlineage(_spark_ui(b))
        b = (b
                .config("spark.driver.memory", memory or _default_heap())
                # pandas <-> Spark through Arrow batches (as on Fabric): toPandas() of a few hundred
                # thousand rows no longer needs a Python object per value in the JVM's memory
                .config("spark.sql.execution.arrow.pyspark.enabled", "true")
                .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
                .config("spark.ui.killEnabled", "false")
                .config("spark.sql.extensions",
                        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config(c, "org.apache.iceberg.spark.SparkCatalog")
                .config(f"{c}.type", "rest")
                .config(f"{c}.uri", CATALOG_URL)
                .config(f"{c}.warehouse", self.warehouse)
                .config(f"{c}.token", token(min_valid=3000))
                .config(f"{c}.header.X-Iceberg-Access-Delegation", "vended-credentials")
                .config(f"{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
                .config(f"{c}.client.region", "us-east-1")
                .config(f"{c}.default-namespace", "dbo")
                .config("spark.sql.defaultCatalog", self.name))
        return b.pairs

    def _shared_spark(self, app_name: str, fabric_paths: bool, conf: dict | None, restart: bool):
        """Attach to the shared Spark session (poldrix_shared_spark), starting it if needed; this kernel's own Spark stops
        first, so the shared one replaces it rather than running beside it."""
        import poldrix_shared_spark as css
        import poldrix_sparkwatch as watch
        st = None if restart else css.state()
        if st and st["lakehouse"] == self.name and conf:
            later = sorted(set(map(str, conf)) - set(st.get("conf_keys") or []))
            if later:
                print(f"(the shared Spark session keeps the settings it started with; not applied: {', '.join(later)}. "
                      "poldrix.spark(shared=True, restart=True) starts it over with them)")
        _stop_local_spark()
        if not (st and st["lakehouse"] == self.name):
            pairs = self.spark_conf("poldrix shared session", conf)
            st = css.ensure(self.name, pairs, pairs.pop("spark.driver.memory", None), restart=restart)
        if (_shared_state[0] or {}).get("session_id") != st["session_id"]:
            watch.forget_client()                              # (a server started over: not the old one's client)
        from pyspark.sql import SparkSession
        session = SparkSession.builder.remote(f"sc://127.0.0.1:{st['port']}/;session_id={st['session_id']}").getOrCreate()
        css.register()
        watch.stop_asking_when_gone(session._client, st)
        try:                                   # (at exit the client clears the session's ML cache, for every notebook on it,
            import atexit                      #  and retries for minutes when the server has stopped first)
            atexit.unregister(session._client._cleanup_ml_cache)
        except Exception:
            pass

        def stop():                            # (Spark Connect's stop() would end the session for every notebook on it)
            print("(the shared Spark session keeps running for your other notebooks; poldrix.stop_shared_spark() stops it)")
        session.stop = stop
        if fabric_paths:
            _fabric_paths(self, session)
        _instrument_spark_reads()
        _shared_state[0] = st
        return session


class _Conf:
    """A SparkSession.builder stand-in that keeps the settings (a later one wins), for a session or the shared server."""
    def __init__(self):
        self.pairs: dict = {}

    def config(self, key, value):
        self.pairs.pop(str(key), None)
        self.pairs[str(key)] = str(value)
        return self


class Batch:
    """The watermark pattern for a job that writes several tables per batch (Iceberg commits are atomic per table, so a
    reader could otherwise see blocks without their transactions):

    - entering: rows of this batch's tables with a batch id above the last completed one (left by a batch that failed)
      are deleted, and the batch gets the next id (b.id);
    - inside: every row written gets b.id in its batch_id column (b.tag(df) adds it: Spark, pandas, polars, pyarrow);
    - leaving without an error: one row in the batch log (dbo.batch_log: name, batch_id, completed_at, tables, source)
      records it complete, as the last write. An error leaves it unrecorded: its rows go when the next one starts.
    - readers: lh.last_complete_batch(name) and WHERE batch_id <= that (SQL: max(batch_id) FROM <lh>.dbo.batch_log
      WHERE name = '<name>'): only whole batches.

    One writer per batch name at a time, and a table belongs to one batch name (the next one deletes rows above its own
    last id). Writes inside a batch append (an update or delete of earlier rows isn't held back from readers)."""

    def __init__(self, lh: "Lakehouse", name: str, tables: list[str], column: str = "batch_id", log: str = "dbo.batch_log"):
        if not isinstance(name, str) or not name.strip() or len(name) > 200:
            raise ValueError("name: the job's batch name, e.g. \"orders\" (up to 200 characters)")
        if isinstance(tables, str) or not tables:
            raise ValueError("tables: the list of tables this batch writes, e.g. [\"bronze_erp.orders\", \"bronze_erp.order_lines\"]")
        if not re.fullmatch(r"[A-Za-z_]\w{0,127}", column or ""):
            raise ValueError("column: the batch id column's name, e.g. batch_id")
        self.lh, self.name, self.column, self.log = lh, name.strip(), column, _ident(lh, log)
        self.tables = list(dict.fromkeys(_ident(lh, t) for t in tables))
        if self.log in self.tables:
            raise ValueError(f"{self.log} is the batch log: not one of the batch's tables")
        self.id: int | None = None
        self.removed: dict = {}

    def __repr__(self):
        return f"<Batch {self.name} {self.id or '(not started)'}>"

    def __enter__(self) -> "Batch":
        from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
        from pyiceberg.expressions import GreaterThan
        last, others = _batch_ids(self.lh, self.log, self.name)
        for other, tabs in others.items():
            shared = sorted(tabs & set(self.tables))
            if shared:
                raise ValueError(f"{', '.join(shared)} {'is' if len(shared) == 1 else 'are'} written in batches of {other!r} too: "
                                 "a table belongs to one batch name (starting one deletes the rows above its own last id)")
        self.removed = {}
        with _no_lineage():
            for t in self.tables:
                try:
                    tbl = self.lh.catalog.load_table(t)
                except (NoSuchTableError, NoSuchNamespaceError):
                    continue                                       # (made by this batch's first write)
                if self.column not in {f.name for f in tbl.schema().fields}:
                    raise ValueError(f"{t} has no {self.column} column: write it with b.tag(df), or add the column first "
                                     f"(ALTER TABLE {self.lh.name}.{t} ADD COLUMN {self.column} bigint)")
                left = tbl.scan(row_filter=GreaterThan(self.column, last), selected_fields=(self.column,)).to_arrow().num_rows
                if left:
                    _committed(lambda: self.lh.catalog.load_table(t).delete(GreaterThan(self.column, last)))
                    self.removed[t] = left
        if self.removed:
            print(f"(batch {self.name}: removed what unfinished batches left: "
                  + ", ".join(f"{n} rows from {t}" for t, n in self.removed.items()) + ")")
        self.id = last + 1
        return self

    def tag(self, df):
        """df with this batch's id in its batch id column (added, or replaced): a Spark, pandas or polars DataFrame, a
        pyarrow Table."""
        if self.id is None:
            raise RuntimeError("tag rows inside the batch: with lh.batch(...) as b: ... b.tag(df)")
        mod = type(df).__module__
        if mod.startswith("pyspark"):
            from pyspark.sql import functions as F
            return df.withColumn(self.column, F.lit(self.id).cast("bigint"))
        if mod.startswith("pyarrow"):
            import pyarrow as pa
            if self.column in df.column_names:
                df = df.drop_columns([self.column])
            return df.append_column(pa.field(self.column, pa.int64()), pa.array([self.id] * df.num_rows, pa.int64()))
        if mod.startswith("polars"):
            import polars as pl
            return df.with_columns(pl.lit(self.id, dtype=pl.Int64).alias(self.column))
        if hasattr(df, "assign"):
            return df.assign(**{self.column: self.id}).astype({self.column: "int64"})
        raise TypeError(f"tag: a Spark, pandas or polars DataFrame or a pyarrow Table, not {type(df).__name__}")

    def __exit__(self, kind, err, tb):
        if kind is not None:
            print(f"(batch {self.name} {self.id} failed: not recorded complete; readers don't see its rows, the next batch "
                  "removes them)")
            return False
        import datetime as dt
        import pyarrow as pa
        row = pa.Table.from_pylist([{"name": self.name, "batch_id": self.id, "completed_at": dt.datetime.now(dt.timezone.utc),
                                     "tables": ",".join(self.tables), "source": lineage_source()}], schema=_batch_log_schema())
        with _no_lineage():
            ns = self.log.split(".")[0]
            self.lh.catalog.create_namespace_if_not_exists(ns)
            self.lh.catalog.create_table_if_not_exists(self.log, schema=_batch_log_schema())
            _committed(lambda: self.lh.catalog.load_table(self.log).append(row))
        return False


def _batch_log_schema():
    import pyarrow as pa
    return pa.schema([pa.field("name", pa.string()), pa.field("batch_id", pa.int64()),
                      pa.field("completed_at", pa.timestamp("us", tz="UTC")), pa.field("tables", pa.string()),
                      pa.field("source", pa.string())])


def _ident(lh: "Lakehouse", name: str) -> str:
    """"<schema>.<table>" of this lakehouse, from "<table>" (dbo), "<schema>.<table>" or "<lakehouse>.<schema>.<table>"."""
    parts = str(name or "").strip().split(".")
    if len(parts) == 3 and parts[0].lower() == lh.name.lower():
        parts = parts[1:]
    if len(parts) == 1:
        parts = ["dbo", *parts]
    if len(parts) != 2 or not all(re.fullmatch(r"[A-Za-z_][\w-]{0,127}", p) for p in parts):
        raise ValueError(f"{name!r}: a table of {lh.name}, as <schema>.<table>")
    return ".".join(p.lower() for p in parts)


def _batch_ids(lh: "Lakehouse", log: str, name: str) -> tuple[int, dict]:
    """(the last completed id of batch `name`, {another batch name: the tables it writes}) from the batch log."""
    from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
    try:
        tbl = lh.catalog.load_table(log)
    except (NoSuchTableError, NoSuchNamespaceError):
        return 0, {}
    with _no_lineage():
        rows = tbl.scan(selected_fields=("name", "batch_id", "tables")).to_arrow().to_pylist()
    last, others = 0, {}
    for r in rows:
        if r["name"] == name:
            last = max(last, int(r["batch_id"] or 0))
        elif r["name"]:
            others.setdefault(r["name"], set()).update(t for t in (r["tables"] or "").split(",") if t)
    return last, others


def _committed(write, tries: int = 4):
    """A PyIceberg write, again on a fresh table when another commit came first (the table loaded anew each time)."""
    from pyiceberg.exceptions import CommitFailedException
    for i in range(tries):
        try:
            return write()
        except CommitFailedException:
            if i == tries - 1:
                raise
            time.sleep(0.5 * (i + 1))


class _Quiet(threading.local):                             # (per thread: a look-up in the background doesn't hide this thread's reads)
    n = 0

    def __getitem__(self, _):
        return self.n

    def __setitem__(self, _, n):
        self.n = n


_quiet = _Quiet()


class _no_lineage:
    """The helper's own reads and writes (the batch log, removing unfinished rows) aren't lineage of the job's tables."""
    def __enter__(self):
        _quiet[0] += 1

    def __exit__(self, *a):
        _quiet[0] -= 1


_shared_state: list = [None]


def shared_default() -> bool:
    """Does this kernel use the shared Spark session by default? The notebook's "Shared Spark session" setting (metadata
    poldrix.shared_session) or POLDRIX_SHARED_SPARK=1; never in a pipeline run (its own container) or a co-editing server."""
    if os.environ.get("POLDRIX_RUN_ID") or os.environ.get("POLDRIX_COLLAB") or os.environ.get("JUPYTERHUB_USER", "").startswith("poldrix-ws-"):
        return False
    if os.environ.get("POLDRIX_SHARED_SPARK") in ("1", "true"):
        return True
    try:
        path = _notebook_path()
        meta = _meta_cache.get(path)
        if meta is None and path:
            meta = _meta_cache[path] = _notebook_metadata(path)
        return bool(((meta or {}).get("poldrix") or {}).get("shared_session"))
    except Exception:
        return False


def _stop_local_spark():
    """Stop this kernel's own Spark, JVM included (SparkSession.stop leaves the JVM and its heap): before attaching to the
    shared session, so a kernel never holds two."""
    if "pyspark" not in sys.modules:
        return
    try:
        from pyspark import SparkContext
    except ImportError:
        return
    from pyspark.sql import SparkSession
    for sess in (SparkSession._instantiatedSession, SparkSession._activeSession):
        if sess is not None and not _is_connect(sess):
            try:
                sess.stop()
            except Exception:
                pass
    SparkSession._instantiatedSession = SparkSession._activeSession = None
    sc = SparkContext._active_spark_context
    if sc is not None:
        try:
            sc.stop()
        except Exception:
            pass
    gw = getattr(SparkContext, "_gateway", None)
    if gw is not None:
        proc = getattr(gw, "proc", None)
        try:
            gw.shutdown()
        except Exception:
            pass
        if proc is not None:
            try:
                proc.kill()
                proc.wait(timeout=10)
            except Exception:
                pass
        SparkContext._gateway = None
        SparkContext._jvm = None


def spark(shared: bool | None = None, restart: bool = False, **kw):
    """`spark` on the notebook's default lakehouse: `poldrix.spark(shared=True)` attaches to (or starts) the Spark session
    your notebooks share; shared=False its own; None as the notebook's setting says."""
    return _default_lh_object().spark(shared=shared, restart=restart, **kw)


def shared_spark_status() -> dict:
    """The shared Spark session: running, its lakehouse, memory, how many kernels use it."""
    import poldrix_shared_spark as css
    return css.status()


def stop_shared_spark() -> bool:
    """Stop the shared Spark session (the notebooks attached to it lose it)."""
    import poldrix_shared_spark as css
    import poldrix_sparkwatch as watch
    stopped = css.stop()
    if _shared_state[0] is not None:             # (asked for: nothing to explain at the next cell)
        _shared_state[0] = None
        watch.forget_client()
    return stopped


def _spark_ui(b):
    """The Spark UI for interactive kernels (not in pipeline runs): on a free port of 4040-4099,
    served through this notebook server at <server>/poldrix/sparkui/<port>/ (poldrix_session)."""
    on = os.environ.get("POLDRIX_SPARK_UI", "false" if os.environ.get("POLDRIX_RUN_ID") else "true") == "true"
    prefix = os.environ.get("JUPYTERHUB_SERVICE_PREFIX")
    # Spark runs in local mode: its UI, driver and block manager on this container's loopback only (read when the JVM
    # starts). On every interface, anyone else's notebook on the same network could read this one's Spark UI (its SQL,
    # plans and values) or talk to its unauthenticated driver ports; the UI is reached through the server's proxy anyway.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if os.environ.get("POLDRIX_ADVICE_FILE") and not prefix:
        # a pipeline run: the UI only for the Spark advisor (poldrix_advisor reads its status API), on the container's
        # loopback (SPARK_LOCAL_IP, read when the JVM starts: local mode needs nothing else), never through anything
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        return (b.config("spark.ui.enabled", "true").config("spark.ui.port", "4040")
                 .config("spark.ui.retainedJobs", "500").config("spark.ui.retainedStages", "1000"))
    if not (on and prefix):
        return b.config("spark.ui.enabled", "false")
    import socket
    for port in range(4040, 4100):
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
        return (b.config("spark.ui.enabled", "true").config("spark.ui.port", str(port))
                 .config("spark.ui.proxyBase", f"{prefix.rstrip('/')}/poldrix/sparkui/{port}")
                 .config("spark.ui.retainedJobs", "200").config("spark.ui.retainedStages", "400"))
    return b.config("spark.ui.enabled", "false")


_session_path: list = []


def _notebook_path() -> str:
    """This kernel's notebook as JupyterLab names it ("shared/<workspace>/<file>"): its own
    server's session for this kernel id (JPY_SESSION_NAME has the file but not the folder)."""
    if _session_path:
        return _session_path[0]
    path = ""
    try:
        from ipykernel.connect import get_connection_file
        kid = os.path.basename(get_connection_file()).removeprefix("kernel-").removesuffix(".json")
        url = os.environ.get("JUPYTERHUB_SERVICE_URL", "").replace("0.0.0.0", "127.0.0.1")
        tok = os.environ.get("JUPYTERHUB_API_TOKEN") or os.environ.get("JPY_API_TOKEN", "")
        if url and tok:
            r = requests.get(url.rstrip("/") + "/api/sessions", headers={"Authorization": f"token {tok}"}, timeout=3)
            path = next((x.get("path", "") for x in r.json() if (x.get("kernel") or {}).get("id") == kid), "")
    except Exception:
        path = ""
    path = path or os.environ.get("JPY_SESSION_NAME", "")
    _session_path.append(path)
    return path


def lineage_source() -> str:
    """What's running, for lineage: a pipeline sets POLDRIX_LINEAGE_SOURCE ("pipeline:<id>[:<notebook>]");
    in JupyterLab it's the notebook ("notebook:shared/<workspace>/<file>")."""
    s = os.environ.get("POLDRIX_LINEAGE_SOURCE")
    if s:
        return s[:300]
    p = _notebook_path()
    return ("notebook:" + p)[:300] if p else "poldrix-notebook"


def _openlineage(builder):
    """Spark reports each write's inputs and outputs to Studio (OpenLineage), signed for you.
    Best effort: without it Spark starts as usual."""
    try:
        k = _get(f"{STUDIO_URL}/api/v1/openlineage/key")
    except Exception as e:
        print(f"(no lineage reporting: {e})")
        return builder
    return (builder
            .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "http")
            .config("spark.openlineage.transport.url", STUDIO_URL)
            .config("spark.openlineage.transport.endpoint", k["endpoint"])
            .config("spark.openlineage.transport.auth.type", "api_key")
            .config("spark.openlineage.transport.auth.apiKey", k["key"])
            # the key is a credential: keep it out of the Spark UI, event logs and config dumps
            .config("spark.redaction.regex", "(?i)secret|password|token|access[.]key|api[_.]?key")
            .config("spark.openlineage.transport.timeoutInMillis", "5000")
            .config("spark.openlineage.namespace", lineage_source())
            .config("spark.openlineage.facets.disabled", "[spark_unknown;spark.logicalPlan]")
            .config("spark.openlineage.facets.spark.logicalPlan.disabled", "true")
            .config("spark.openlineage.facets.spark_unknown.disabled", "true"))


# ── lineage for PyIceberg writes ─────────────────────────────────────────────────
# Spark and Trino report what each write read; a PyIceberg write (tbl.append(df), overwrite,
# upsert, delete, add_files) gets no such help: an Arrow table doesn't know where its rows came
# from. So this kernel keeps what it read since its previous PyIceberg write (PyIceberg scans,
# polars/daft reads of a table, lh.sql queries, files opened through lh.fs, Spark DataFrames
# brought into Python: toPandas/toArrow/collect/...) and reports those as
# the write's inputs; a write with nothing read since reuses the previous write's inputs (a loop
# writing several tables from one read). Best effort: a report never fails the write.
_reads: list = []              # (namespace, name), in order, since the last PyIceberg write
_last_inputs: list = []
_pending: list = []            # lh.sql reads still being looked up
_patched: list = []
_ol_key: dict = {}


def _read(ns: str, name: str, run: str | None = None):
    """run: the MLflow run it was read in, when this isn't the thread that read it."""
    if _quiet[0]:
        return
    if (ns, name) not in _reads:
        _reads.append((ns, name))
    if ns == "poldrix":
        try:
            import poldrix_runrecord
            poldrix_runrecord.table_read(name, run)
        except Exception:                  # noqa: BLE001 — (for a run's record only: a read never fails over it)
            pass


def _sql_read(query_id: str | None):
    """The tables an lh.sql query read (Trino's query info), looked up in the background."""
    if not query_id:
        return
    tok, run = token(), None
    if "poldrix_runrecord" in sys.modules:
        run = sys.modules["poldrix_runrecord"].run_now()

    def look():
        try:
            j = requests.get(f"https://{TRINO_HOST}/v1/query/{query_id}", timeout=15,
                             headers={"Authorization": f"Bearer {tok}"}).json()
            if j.get("output"):                  # a write: Trino reported it itself
                return
            for i in j.get("inputs") or []:
                _read("poldrix", f'{i["catalogName"]}.{i["schema"]}.{i["table"]}', run)
        except Exception:
            pass
    t = threading.Thread(target=look, daemon=True)
    _pending.append(t)
    t.start()


def _table_name(tbl) -> str | None:
    lh = getattr(getattr(tbl, "catalog", None), "_poldrix_lh", None)
    ident = getattr(tbl, "_identifier", None) or ()
    return f"{lh}." + ".".join(ident) if lh and ident else None


def _files_inputs(ins: list) -> list:
    """Many files read from one folder: report the folder."""
    from collections import Counter
    files = [n for ns, n in ins if ns == "poldrix-files"]
    many = {d for d, k in Counter(f.rsplit("/", 1)[0] for f in files).items() if k > 3}
    out = []
    for ns, n in ins:
        x = (ns, n.rsplit("/", 1)[0]) if ns == "poldrix-files" and n.rsplit("/", 1)[0] in many else (ns, n)
        if x not in out:
            out.append(x)
    return out


def _report_write(tbl):
    out = _table_name(tbl)
    if not out:
        return
    for t in _pending:
        t.join(10)
    _pending.clear()
    ins = _files_inputs([x for x in _reads if x != ("poldrix", out)]) or list(_last_inputs)
    _reads.clear()
    if not ins:
        return
    _last_inputs[:] = ins
    import uuid
    if not _ol_key or _ol_key.get("expires", 0) < time.time() + 600:      # keys expire after a day
        _ol_key.update(_get(f"{STUDIO_URL}/api/v1/openlineage/key"))
    ds = lambda pairs: [{"namespace": n, "name": x} for n, x in pairs]
    ev = {"eventType": "COMPLETE", "eventTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
          "producer": "https://github.com/poldrix-org/poldrix/notebook/pyiceberg",
          "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
          "run": {"runId": str(uuid.uuid4())},
          "job": {"namespace": lineage_source(), "name": "pyiceberg"},
          "inputs": ds(ins), "outputs": ds([("poldrix", out)])}
    requests.post(STUDIO_URL + _ol_key["endpoint"], json=ev, timeout=10,
                  headers={"Authorization": f"Bearer {_ol_key['key']}"}).raise_for_status()


def _spark_read(df):
    """The tables and Files a Spark DataFrame reads (its analyzed plan's leaves)."""
    try:
        leaves = df._jdf.queryExecution().analyzed().collectLeaves()
        for i in range(leaves.size()):
            leaf = leaves.apply(i)
            kind = leaf.getClass().getSimpleName()
            if kind == "DataSourceV2Relation" and leaf.catalog().isDefined() and leaf.identifier().isDefined():
                ident = leaf.identifier().get()
                _read("poldrix", ".".join([leaf.catalog().get().name(), *ident.namespace(), ident.name()]))
            elif kind == "LogicalRelation" and hasattr(leaf.relation(), "location"):
                roots = leaf.relation().location().rootPaths()
                for j in range(roots.size()):
                    for lh in {id(x): x for x in _lh_for_session.values()}.values():
                        lh._file_read(str(roots.apply(j)))
    except Exception:
        pass


def _instrument_spark_reads():
    """DataFrames that come into Python (to write them with PyIceberg) note what they read."""
    if "spark" in _patched:
        return
    _patched.append("spark")
    import pyspark.sql
    classes = [pyspark.sql.DataFrame]
    try:
        from pyspark.sql.classic.dataframe import DataFrame as Classic   # Spark 4 overrides them here
        classes.append(Classic)
    except ImportError:
        pass
    try:
        from pyspark.sql.connect.dataframe import DataFrame as Connect   # (the shared session's)
        classes.append(Connect)
    except ImportError:
        pass

    def reader(orig):
        def read(self, *a, **kw):
            _spark_read(self)
            return orig(self, *a, **kw)
        return read
    for cls in classes:
        for m in ("toPandas", "toArrow", "collect", "toLocalIterator", "take", "tail", "head", "first"):
            if m in cls.__dict__:
                setattr(cls, m, reader(cls.__dict__[m]))


CRED_RENEW_S = 600        # a table's storage credentials are renewed when they have less than this left
EXPIRES_AT_MS = "s3.session-token-expires-at-ms"


def _fresh_io(tbl) -> None:
    """Renew a PyIceberg table's storage credentials when they're about to end.

    Lakekeeper vends each table's credentials (STS, an hour) and hands the same ones to every caller for half their
    life (its short-term credentials cache, shared with Trino's loads of the table), so a table loaded now may hold
    credentials with only ~30 minutes left. PyIceberg keeps the credentials of a table's load for as long as the table
    object lives (commits don't renew them), so a table held across a long run's loop failed part-way with
    INVALID_ACCESS_KEY_ID (SeaweedFS's answer to an expired session token). Before each read or write, a table whose
    credentials end within CRED_RENEW_S gets those of a new load (through its lakehouse's current catalog: the
    identity's token renews too); its metadata, and so a transaction under way, stay as they are."""
    io = getattr(tbl, "io", None)
    try:
        exp = int((getattr(io, "properties", None) or {}).get(EXPIRES_AT_MS) or 0) / 1000
    except (TypeError, ValueError):
        return
    if not exp or time.time() < exp - CRED_RENEW_S:
        return
    cat = getattr(tbl, "catalog", None)
    lh = getattr(cat, "_poldrix_lakehouse", None)
    try:
        fresh = (lh.catalog if lh is not None else cat).load_table(tbl._identifier)
    except Exception as e:           # (the old credentials may still do for what comes; if not, the S3 error says so)
        print(f"poldrix: couldn't renew the storage credentials of {_table_name(tbl) or tbl}: {e}", file=sys.stderr)
        return
    tbl.io = fresh.io


def _instrument_pyiceberg():
    """Wrap PyIceberg (once per process): reads note the table, committed writes report, and both renew the table's
    storage credentials first when they're about to end (_fresh_io)."""
    if "pyiceberg" in _patched:
        return
    _patched.append("pyiceberg")
    from pyiceberg.table import CreateTableTransaction, Table, Transaction

    def reader(orig):
        def read(self, *a, **kw):
            _fresh_io(self)
            name = _table_name(self)
            if name:
                _read("poldrix", name)
            return orig(self, *a, **kw)
        return read
    for m in ("scan", "incremental_append_scan", "to_polars", "to_daft", "to_bodo"):
        if hasattr(Table, m):
            setattr(Table, m, reader(getattr(Table, m)))

    def writer(orig):
        def write(self, *a, **kw):
            _fresh_io(self._table)
            r = orig(self, *a, **kw)
            self._poldrix_wrote = True
            return r
        return write
    for m in ("append", "overwrite", "delete", "dynamic_partition_overwrite", "upsert", "add_files"):
        if hasattr(Transaction, m):
            setattr(Transaction, m, writer(getattr(Transaction, m)))

    def committer(orig):
        def commit_transaction(self, *a, **kw):
            wrote, self._poldrix_wrote = getattr(self, "_poldrix_wrote", False), False
            r = orig(self, *a, **kw)
            if wrote and not _quiet[0]:
                try:
                    _report_write(self._table)
                except Exception:
                    pass
            return r
        return commit_transaction
    for cls in (Transaction, CreateTableTransaction):
        if "commit_transaction" in cls.__dict__:
            cls.commit_transaction = committer(cls.__dict__["commit_transaction"])


def _is_connect(spark) -> bool:
    return type(spark).__module__.startswith("pyspark.sql.connect")


def _fabric_paths(lh: "Lakehouse", spark):
    """Make Fabric notebook paths work: Files/... -> this lakehouse's Files, Tables/... -> Iceberg."""
    import re as _re
    from pyspark.sql import SparkSession as _SS
    from pyspark.sql.readwriter import DataFrameReader, DataFrameWriter
    if _is_connect(spark):                     # the shared session (Spark Connect): its own classes
        from pyspark.sql.connect.readwriter import DataFrameReader, DataFrameWriter   # noqa: F811
        from pyspark.sql.connect.session import SparkSession as _SS                   # noqa: F811
    _lh_for_session[id(spark)] = lh
    _default_lh[0] = lh
    if DataFrameReader.__dict__.get("_poldrix_patched", False):
        return
    spark.sql("CREATE NAMESPACE IF NOT EXISTS dbo")

    def fix(p):
        lhx = _default_lh[0]
        if isinstance(p, str) and (p.startswith("Files/") or p == "Files"):
            return lhx.files(_re.sub(r"/{2,}", "/", p[len("Files"):]).lstrip("/"))
        if isinstance(p, str):
            other = _other_files_path(p, lhx)
            if other:
                return other
        if isinstance(p, (list, tuple)):
            return type(p)(fix(x) for x in p)
        return p

    def table_of(path):
        parts = [x for x in path[len("Tables/"):].split("/") if x]
        if len(parts) == 1:
            return f"{_default_lh[0].name}.dbo.{parts[0]}"
        if len(parts) == 2:
            _default_lh[0]  # schema-enabled style: Tables/<schema>/<table>
            return f"{_default_lh[0].name}.{parts[0]}.{parts[1]}"
        raise ValueError(f"unsupported Tables path {path!r}")

    for name in ("load", "parquet", "csv", "json", "text", "orc"):
        orig = getattr(DataFrameReader, name)

        def wrapped(self, *args, _orig=orig, _name=name, **kw):
            if args and isinstance(args[0], str) and args[0].startswith("Tables/"):
                return self.table(table_of(args[0])) if _name == "load" else _orig(self, *args, **kw)
            args = tuple(fix(a) for a in args)
            if "path" in kw:
                kw["path"] = fix(kw["path"])
            return _orig(self, *args, **kw)
        setattr(DataFrameReader, name, wrapped)

    # Delta's partial overwrites: an Iceberg table written by name would be replaced whole, so they stop instead
    orig_option, orig_options, orig_parts = DataFrameWriter.option, DataFrameWriter.options, DataFrameWriter.partitionBy

    def note(self, opts):
        self._poldrix_options = {**getattr(self, "_poldrix_options", {}), **{str(k).lower(): str(v).lower() for k, v in opts.items()}}

    def option(self, key, value):
        note(self, {key: value})
        return orig_option(self, key, value)

    def options_(self, **opts):
        note(self, opts)
        return orig_options(self, **opts)

    def partition_by(self, *cols):
        self._poldrix_parts = bool(cols)
        return orig_parts(self, *cols)
    DataFrameWriter.option, DataFrameWriter.options, DataFrameWriter.partitionBy = option, options_, partition_by

    def whole(self, extra=None, partitioned=False):
        opts = {**getattr(self, "_poldrix_options", {}), **{str(k).lower(): str(v).lower() for k, v in (extra or {}).items()}}
        if "replacewhere" in opts:
            raise ValueError("replaceWhere isn't supported here: writing the table by name would replace all of it. Use "
                             "df.writeTo('<lakehouse>.<schema>.<table>').overwrite(<condition>), with a condition made of pyspark.sql.functions.")
        dynamic = opts.get("partitionoverwritemode")
        if dynamic is None and (partitioned or getattr(self, "_poldrix_parts", False)):
            dynamic = str(self._spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")).lower()
        if dynamic == "dynamic":
            raise ValueError("Overwriting only some partitions isn't supported this way: writing the table by name would replace all of it. Use "
                             "df.writeTo('<lakehouse>.<schema>.<table>').overwritePartitions().")

    orig_format = DataFrameWriter.format

    def fmt(self, source):
        self._poldrix_format = source.lower()
        return orig_format(self, source)
    DataFrameWriter.format = fmt
    orig_save = DataFrameWriter.save

    def save(self, path=None, format=None, mode=None, partitionBy=None, **options):
        if isinstance(path, str) and path.startswith("Files/") and \
                (format or getattr(self, "_poldrix_format", "")).lower() == "delta":
            format = "parquet"                   # a Delta folder in Fabric's Files; Parquet here
        if isinstance(path, str) and path.startswith("Tables/"):
            ident = table_of(path)
            spark_ = self._spark
            ns = ident.rsplit(".", 1)[0]
            whole(self, options, bool(partitionBy))
            spark_.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
            if mode:
                self.mode(mode)
            if partitionBy:
                self.partitionBy(partitionBy)
            self.format("iceberg")               # Delta in Fabric; Iceberg here
            return self.saveAsTable(ident)
        return orig_save(self, fix(path), format=format, mode=mode, partitionBy=partitionBy, **options)
    DataFrameWriter.save = save
    for name in ("parquet", "csv", "json", "text", "orc"):
        orig = getattr(DataFrameWriter, name)

        def wrapped_w(self, path, *args, _orig=orig, **kw):
            return _orig(self, fix(path), *args, **kw)
        setattr(DataFrameWriter, name, wrapped_w)
    two_part = _two_part

    def path_literals(text):
        # Fabric Spark SQL: delta.`Tables/t` (or `Tables/s/t`) -> the Iceberg table;
        # parquet.`Files/x` (csv, json, ...) -> this lakehouse's Files
        text = _re.sub(r"(?i)\b(?:delta|iceberg)\s*\.\s*`(Tables/[^`]+)`",
                       lambda m: table_of(m.group(1).rstrip("/")), text)
        return _re.sub(r"(?i)\b(parquet|csv|json|text|orc)\s*\.\s*`(Files(?:/[^`]*)?)`",
                       lambda m: f"{m.group(1)}.`{fix(m.group(2))}`", text)

    def catalog_case(text):
        # Fabric names lakehouses in any case (SalesLakehouse.silver.x); Spark's catalogs are exact
        for n in _lakehouse_names():
            text = _re.sub(rf"(?<![\w.`]){_re.escape(n)}(?=\s*\.)", n, text, flags=_re.IGNORECASE)
        return text

    orig_table_write = DataFrameWriter.saveAsTable

    def save_as_table(self, name, format=None, mode=None, partitionBy=None, **options):
        if (format or getattr(self, "_poldrix_format", "")).lower() == "delta":
            whole(self, options, bool(partitionBy))
            self.format("iceberg")               # Delta in Fabric; Iceberg here
            format = None
        return orig_table_write(self, two_part(catalog_case(name)), format=format, mode=mode, partitionBy=partitionBy, **options)
    DataFrameWriter.saveAsTable = save_as_table
    orig_sql = _SS.sql

    def sql(self, sqlQuery, *args, **kw):
        if _LAKE_VIEW.match(_re.sub(r"^(\s*--[^\n]*\n)+", "", sqlQuery.strip() + "\n")):
            return _lake_view_sql(self, sqlQuery)
        text = catalog_case(sqlQuery)
        if _NAMESPACE_STMT.match(_without_comments(text)):   # (lakehouse.schema here is a schema, not a table in dbo)
            _check_namespace(text, lambda c: _is_catalog(self, c))
            return orig_sql(self, path_literals(text), *args, **kw)
        return orig_sql(self, two_part(path_literals(text)), *args, **kw)
    _SS.sql = sql
    orig_table = _SS.table
    _SS.table = lambda self, tableName: orig_table(self, two_part(tableName))
    orig_rtable = DataFrameReader.table
    DataFrameReader.table = lambda self, tableName: orig_rtable(self, two_part(tableName))
    _register_sql_magic()
    DataFrameReader._poldrix_patched = True


_ABFSS = __import__("re").compile(
    r"^abfss://[^@/]+@[^/]+/(?P<lh>[^/]+?)(?:\.Lakehouse)?/Files(?P<rest>/.*)?$", __import__("re").I)
_attached_files: dict = {}         # attached lakehouse -> s3a:// URL of its Files/ (Spark's credentials cover it)


def _other_files_path(p: str, default: "Lakehouse"):
    """Fabric paths into another lakehouse's Files ("<lakehouse>/Files/x", "abfss://…/<lh>.Lakehouse/Files/x")
    -> its s3a URL. Only lakehouses attached to the notebook (+ Add lakehouse): Spark's credentials
    cover those; others get a clear error."""
    import re as _re
    m = _ABFSS.match(p)
    if m:
        name, rest = m["lh"], (m["rest"] or "")
    else:
        m = _re.match(r"^(?P<lh>[A-Za-z_][\w-]*)/Files(?P<rest>/.*)?$", p)
        if not m or m["lh"] in ("Files", "Tables"):
            return None
        name, rest = m["lh"], (m["rest"] or "")
    if name == default.name:
        return default.files(rest.lstrip("/"))
    if name in _attached_files:
        return _attached_files[name] + _re.sub(r"/{2,}", "/", rest).lstrip("/")
    if name in _lakehouse_names():
        raise ValueError(f"{name} isn't attached to this notebook: add it in the lakehouse pane (+ Add lakehouse) "
                         f"and restart the kernel, or read it with poldrix.lakehouse({name!r}).fs")
    return None


_LAKE_VIEW = __import__("re").compile(
    r"^\s*(create\s+(or\s+replace\s+)?|refresh\s+|drop\s+)materialized\s+lake\s+views?\b", __import__("re").I)


def _lake_view_sql(spark, statement: str):
    """Fabric's CREATE / REFRESH / DROP MATERIALIZED LAKE VIEW: Studio keeps the definition and
    materializes it on the SQL endpoint (Trino) as you, with the constraints applied."""
    lh = _default_lh[0]
    r = requests.post(f"{STUDIO_URL}/api/v1/lakehouses/{lh.name}/lake-views/sql",
                      json={"sql": statement}, headers={"Authorization": f"Bearer {token()}"}, timeout=3600)
    if r.status_code != 200:
        try:
            msg = r.json().get("detail", r.text)
        except ValueError:
            msg = r.text
        raise RuntimeError(f"materialized lake view: {msg}")
    out = r.json()
    from pyspark.sql.types import StringType, StructField, StructType
    schema = StructType([StructField(c, StringType()) for c in out["columns"]])
    return spark.createDataFrame([[None if v is None else str(v) for v in row] for row in out["rows"]], schema)


def _register_sql_magic():
    """`%%sql` cells (Fabric's Spark SQL cells) run on the active Spark session."""
    try:
        from IPython import get_ipython
    except ImportError:
        return
    ip = get_ipython()
    if ip is None:
        return

    def sql(line, cell=None):
        spark = _resolved("spark")          # the running session, or one on the default lakehouse
        result = None
        for stmt in [x.strip() for x in (cell if cell is not None else line).split(";")]:
            if stmt:
                result = spark.sql(stmt)
        if result is not None and result.columns:
            return result.limit(1000).toPandas()
    if kernel_mode() == "python":          # no Spark: SQL cells go to the SQL endpoint (Trino)
        def sql(line, cell=None):            # noqa: F811
            result = None
            for stmt in [x.strip() for x in (cell if cell is not None else line).split(";")]:
                if stmt:
                    result = _resolved("lh").sql(stmt)
            return result
    ip.register_magic_function(sql, magic_kind="line_cell", magic_name="sql")


# ── kernels: PySpark (the default), Python without Spark, Spark SQL ──────────────────────────
KERNEL_MODES = {"python3": "pyspark", "poldrix-python": "python", "poldrix-sql": "sql"}


def kernel_mode() -> str:
    """pyspark: Python with Spark on the default lakehouse (started on first use); python: no
    Spark (starts in a second, less memory; %%sql runs on the SQL endpoint, lh / pandas / duckdb /
    polars for data); sql: Spark SQL, every cell is SQL unless it starts with % or !."""
    m = os.environ.get("POLDRIX_KERNEL_MODE", "pyspark")
    return m if m in ("pyspark", "python", "sql") else "pyspark"


class _NoSpark:
    """`spark` in the Python kernel: says how to get Spark instead of starting it."""
    _MSG = ("This notebook uses the Python kernel (no Spark). Switch the kernel to PySpark (the kernel "
            "chip in Studio, or Kernel > Change kernel), or work without Spark: lh.sql(\"SELECT …\") "
            "(pandas, on the SQL endpoint), lh.table(\"dbo.t\").scan().to_pandas(), duckdb, polars.")

    def __getattr__(self, attr):
        if attr.startswith("_"):
            raise AttributeError(attr)
        raise RuntimeError(self._MSG)

    def __call__(self, *a, **kw):
        raise RuntimeError(self._MSG)

    def __repr__(self):
        return "<spark: not available in the Python kernel (no Spark); switch the kernel to PySpark to use it>"


_python_cell = [False]


def _sql_cells(lines: list[str]) -> list[str]:
    """Spark SQL kernel: a cell is SQL unless it starts with a magic (%, %%) or a shell (!) line."""
    if _python_cell[0]:
        return lines
    first = next((x for x in lines if x.strip() and not x.lstrip().startswith("--")), "")
    if not first or first.lstrip().startswith(("%", "!")):
        return lines
    return ["%%sql\n", *lines]


def _lakehouse_names() -> list[str]:
    """Lakehouses attached in this process (the catalogs Spark knows)."""
    return sorted({lh.name for lh in _lh_for_session.values()}, key=len, reverse=True)


def _two_part(text: str) -> str:
    """Fabric resolves "<lakehouse>.<table>" to the lakehouse's default schema; here that's dbo."""
    names = "|".join(re.escape(n) for n in _lakehouse_names())
    if not names:
        return text
    return re.sub(rf"(?<![\w.`])({names})\.([A-Za-z_]\w*)\b(?!\s*\.)", r"\1.dbo.\2", text, flags=re.IGNORECASE)


# Statements whose "<lakehouse>.<name>" is a schema (a namespace), not a table in dbo: _two_part leaves them alone, or
# CREATE NAMESPACE sales.bronze would make the schema dbo.bronze inside dbo, which Trino and sales.bronze.<table> never see
_NAMESPACE_STMT = re.compile(
    r"^\s*(?:(?:create|drop|alter|describe|desc)\s+(?:namespace|schema|database)\b|use\b"
    r"|show\s+(?:tables|views|functions|user\s+functions|table\s+extended|namespaces|schemas|databases)\s+(?:in|from)\b)", re.I)
_CREATE_NS = re.compile(r"^\s*create\s+(?:namespace|schema|database)\s+(?:if\s+not\s+exists\s+)?"
                        r"((?:`[^`]+`|[\w-]+)(?:\s*\.\s*(?:`[^`]+`|[\w-]+))*)", re.I)


def _without_comments(text: str) -> str:
    return re.sub(r"^(\s*--[^\n]*\n)+", "", text.strip() + "\n")


def _check_namespace(text: str, is_catalog) -> None:
    """CREATE NAMESPACE / SCHEMA / DATABASE of a schema inside a schema is refused: the catalog would make it, but the SQL
    endpoint (Trino) and <lakehouse>.<schema>.<table> names only know a lakehouse's schemas one level deep.
    is_catalog(name): is that a Spark catalog (a lakehouse)?"""
    m = _CREATE_NS.match(_without_comments(text))
    if not m:
        return
    parts = [p.strip("`") for p in re.findall(r"`[^`]+`|[\w-]+", m.group(1))]
    levels = parts[1:] if len(parts) > 1 and is_catalog(parts[0]) else parts
    if len(levels) > 1:
        lh = parts[0] if len(parts) > len(levels) else "<lakehouse>"
        raise ValueError(f"{'.'.join(parts)} would be a schema inside the schema {levels[0]}: the SQL endpoint (Trino) and "
                         f"<lakehouse>.<schema>.<table> names don't see those. A lakehouse's schemas have one name: "
                         f"CREATE SCHEMA IF NOT EXISTS {lh}.{levels[-1]}")


def _is_catalog(spark, name: str) -> bool:
    if name in _lakehouse_names() or name.lower() == "spark_catalog":
        return True
    try:
        return bool(spark.conf.get(f"spark.sql.catalog.{name}", None))
    except Exception:
        return False


_lh_for_session: dict = {}
_default_lh: list = [None]


def _get(url, headers=None):
    r = requests.get(url, headers={"Authorization": f"Bearer {token()}", **(headers or {})},
                     timeout=30)
    r.raise_for_status()
    return r.json()


# ── kernel defaults: the notebook's default lakehouse, `lh` and `spark` ready (Fabric) ─────────
# At kernel start (/etc/ipython/poldrix_kernel_defaults.py) `lh` and `spark` are put in the namespace
# as placeholders that cost nothing until used: the first use attaches the notebook's default
# lakehouse (its metadata, as Studio and Fabric store it) and starts Spark. `%%sql` works at once.
# A cell that assigns `lh` / `spark` itself simply replaces them.

def default_lakehouse() -> tuple[str, str | None] | None:
    """(lakehouse, workspace) this notebook works on by default: what a pipeline run passes
    (POLDRIX_DEFAULT_LAKEHOUSE), else the notebook's metadata (Studio's `poldrix.lakehouse`, or Fabric's
    `dependencies.lakehouse.default_lakehouse_name`), else the one lakehouse of its workspace."""
    if os.environ.get("POLDRIX_DEFAULT_LAKEHOUSE"):
        return os.environ["POLDRIX_DEFAULT_LAKEHOUSE"], os.environ.get("POLDRIX_DEFAULT_WORKSPACE") or None
    path = _notebook_path()
    parts = path.split("/")
    workspace = None
    if len(parts) == 3 and parts[0] == "shared":
        try:
            workspace = next((w["id"] for w in _get(f"{STUDIO_URL}/api/v1/workspaces")
                              if w.get("folder") == parts[1]), None)
        except Exception:
            workspace = None
    meta = _notebook_metadata(path) if path else {}
    name = ((meta.get("poldrix") or {}).get("lakehouse")
            or ((meta.get("dependencies") or {}).get("lakehouse") or {}).get("default_lakehouse_name"))
    if name:      # the lakehouse's own workspace if the metadata says (it may be another one's)
        return name, (meta.get("poldrix") or {}).get("workspace") or workspace
    if workspace:
        mine = [l["lakehouse"] for l in lakehouses() if l["project_id"] == workspace]
        if len(mine) == 1:
            return mine[0], workspace
    return None


def attached_lakehouses() -> list[tuple[str, str | None]]:
    """The notebook's lakehouses, default first: [(lakehouse, workspace)]. Others come from
    + Add lakehouse (Studio's metadata `poldrix.lakehouses`); a pipeline run passes them
    (POLDRIX_ATTACHED_LAKEHOUSES, comma-separated)."""
    d = default_lakehouse()
    out = [d] if d else []
    if os.environ.get("POLDRIX_DEFAULT_LAKEHOUSE"):
        extra = [(n.strip(), None) for n in os.environ.get("POLDRIX_ATTACHED_LAKEHOUSES", "").split(",") if n.strip()]
    else:
        path = _notebook_path()
        meta = _meta_cache.get(path)
        if meta is None:
            meta = _meta_cache[path] = _notebook_metadata(path) if path else {}
        extra = [(str(a.get("name")), a.get("workspace")) for a in (meta.get("poldrix") or {}).get("lakehouses") or []
                 if isinstance(a, dict) and a.get("name")]
    seen = {n for n, _ in out}
    return out + [(n, w) for n, w in extra if not (n in seen or seen.add(n))]


_meta_cache: dict = {}


def _notebook_metadata(path: str) -> dict:
    """The notebook's metadata, from this kernel's own server (the saved copy)."""
    url = os.environ.get("JUPYTERHUB_SERVICE_URL", "").replace("0.0.0.0", "127.0.0.1")
    tok = os.environ.get("JUPYTERHUB_API_TOKEN") or os.environ.get("JPY_API_TOKEN", "")
    if not (url and tok):
        return {}
    try:
        from urllib.parse import quote
        r = requests.get(f"{url.rstrip('/')}/api/contents/{quote(path)}", params={"type": "notebook", "content": 1},
                         headers={"Authorization": f"token {tok}"}, timeout=15)
        return (r.json().get("content") or {}).get("metadata") or {} if r.status_code == 200 else {}
    except Exception:
        return {}


_NO_DEFAULT = ("this notebook has no default lakehouse: attach one with "
               "`lh = poldrix.lakehouse(\"<name>\")` (and `spark = lh.spark()`)")


def _default_lh_object() -> "Lakehouse":
    d = default_lakehouse()
    if not d:
        raise LookupError(_NO_DEFAULT)
    try:
        return lakehouse(d[0], workspace=d[1])
    except LookupError:
        if d[1] is None:
            raise
        return lakehouse(d[0])        # the workspace hint was off (renamed, another's): by name


def _default_spark():
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession() or _resolved("lh").spark()


def _resolved(name: str):
    """The real `lh` / `spark` behind a placeholder; the namespace then holds the real one."""
    try:
        from IPython import get_ipython
        ip = get_ipython()
    except ImportError:
        ip = None
    ns = ip.user_ns if ip is not None else {}
    cur = ns.get(name)
    if cur is not None and not isinstance(cur, _Placeholder):
        return cur
    real = _default_lh_object() if name == "lh" else _default_spark()
    if isinstance(ns.get(name), _Placeholder):
        ns[name] = real
    return real


class _Placeholder:
    """`lh` / `spark` before first use: any attribute or call resolves the real object."""
    def __init__(self, name):
        object.__setattr__(self, "_name", name)

    def __getattr__(self, attr):
        if attr.startswith("_"):       # IPython's display / completion probes: don't start Spark
            raise AttributeError(attr)
        return getattr(_resolved(self._name), attr)

    def __call__(self, *a, **kw):
        return _resolved(self._name)(*a, **kw)

    def __repr__(self):
        d = None
        try:
            d = default_lakehouse()
        except Exception:
            pass
        what = "the default lakehouse" if self._name == "lh" else "a Spark session on the default lakehouse"
        return (f"<{self._name}: {what} ({d[0]}), attached on first use>" if d
                else f"<{self._name}: {_NO_DEFAULT}>")


def kernel_defaults():
    """Called at kernel start: placeholders for `lh` and `spark`, and the `%%sql` magic."""
    try:
        from IPython import get_ipython
    except ImportError:
        return
    ip = get_ipython()
    if ip is None:
        return
    try:                                    # Spark job progress under the running cell
        import poldrix_progress
        poldrix_progress.register(ip)
    except Exception as e:                  # noqa: BLE001
        print(f"(Spark progress unavailable: {e})")
    try:                                    # Spark's JVM stopped (out of memory): said, and a new session at the next use
        import poldrix_sparkwatch
        poldrix_sparkwatch.register(ip)
    except Exception as e:                  # noqa: BLE001
        print(f"(Spark watch unavailable: {e})")
    try:                                    # in pipeline runs: the Spark advisor's hints per cell, kept for the run page
        import poldrix_advisor
        poldrix_advisor.register(ip)
    except Exception as e:                  # noqa: BLE001
        print(f"(Spark advisor unavailable: {e})")
    mode = kernel_mode()
    try:                                    # Fabric's rich display() for DataFrames
        import poldrix_display
        ip.user_ns.setdefault("display", poldrix_display.display)
    except Exception as e:                  # noqa: BLE001
        print(f"(rich display unavailable: {e})")
    try:                                    # AI functions: df.ai.summarize() … (pandas, Spark)
        import poldrix_ai
        poldrix_ai.install()
    except Exception as e:                  # noqa: BLE001
        print(f"(AI functions unavailable: {e})")
    ip.user_ns.setdefault("lh", _Placeholder("lh"))
    ip.user_ns.setdefault("spark", _NoSpark() if mode == "python" else _Placeholder("spark"))
    _register_sql_magic()
    if mode == "sql" and _sql_cells not in ip.input_transformers_cleanup:
        ip.input_transformers_cleanup.append(_sql_cells)

    def pyspark(line, cell=None):            # Fabric's %%pyspark: Python in any kernel (in Spark SQL's too)
        _python_cell[0] = True
        try:
            ip.run_cell(cell if cell is not None else line, store_history=False)
        finally:
            _python_cell[0] = False
    ip.register_magic_function(pyspark, magic_kind="line_cell", magic_name="pyspark")
    try:
        _register_run_magic()
    except Exception as e:                  # noqa: BLE001 — never fail the kernel start
        print(f"(%run for workspace notebooks unavailable: {e})")
    try:                                    # Fabric's utilities, under both names, as in Fabric
        import notebookutils
        from notebookutils.notebook import NotebookExit
        ip.user_ns.setdefault("notebookutils", notebookutils)
        ip.user_ns.setdefault("mssparkutils", notebookutils)

        def exited(shell, etype, value, tb, tb_offset=None):
            # notebookutils.notebook.exit() reached the top: the notebook stops here (later cells don't
            # run), without a traceback (exit() printed the value). In a pipeline run the value goes to
            # the file the run named (POLDRIX_EXIT_FILE): the run then counts as a success and logs it.
            path = os.environ.get("POLDRIX_EXIT_FILE")
            if path:
                with open(path, "w") as f:
                    f.write(value.value[:100_000])
            return []
        ip.set_custom_exc((NotebookExit,), exited)
    except Exception as e:                  # noqa: BLE001
        print(f"(notebookutils unavailable: {e})")


# ── this notebook's workspace, its other notebooks (%run, notebookutils.notebook) ─────────────
def current_workspace() -> dict | None:
    """{"id", "name"} of the workspace this notebook belongs to: a pipeline run says so
    (POLDRIX_WORKSPACE_ID); in JupyterLab it's the shared/<folder>/ the notebook is in."""
    if os.environ.get("POLDRIX_WORKSPACE_ID"):
        return {"id": os.environ["POLDRIX_WORKSPACE_ID"], "name": os.environ.get("POLDRIX_WORKSPACE_NAME", "")}
    parts = _notebook_path().split("/")
    if len(parts) == 3 and parts[0] == "shared":
        try:
            w = next((w for w in _get(f"{STUDIO_URL}/api/v1/workspaces") if w.get("folder") == parts[1]), None)
        except Exception:
            w = None
        if w:
            return {"id": w["id"], "name": w["name"]}
    return None


class ApiResponse:
    """What an API connection's request got back (as requests' Response): status_code, ok, reason, headers, content, text,
    json(), raise_for_status(). The connection's credentials are masked in all of it."""

    def __init__(self, connection: str, out: dict):
        from requests.structures import CaseInsensitiveDict
        self.connection = connection
        self.status_code, self.reason = int(out.get("status") or 0), out.get("reason") or ""
        self.headers = CaseInsensitiveDict(out.get("headers") or {})
        self.content = out["text"].encode() if "text" in out else base64.b64decode(out.get("base64") or "")

    def __repr__(self):
        return f"<ApiResponse {self.connection} [{self.status_code}]>"

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    @property
    def text(self) -> str:
        return self.content.decode("utf-8", "replace")

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if not self.ok:
            raise requests.HTTPError(f"{self.status_code} {self.reason} from {self.connection}: {self.text[:300]}")


_UNSET = object()


class Connection:
    """A workspace connection used from code (Fabric: connections in notebooks). Studio uses its stored login or key for you:
    the password never comes here. Contributors and up; every call is in the audit log.

        crm = poldrix.connection("crm")                  # a database connection
        df = crm.query("SELECT * FROM customers WHERE country = %s", ["NL"])     # a pandas DataFrame
        crm.execute("UPDATE customers SET seen = now() WHERE id = %(id)s", {"id": 7})   # rows changed

        rpc = poldrix.connection("erp-rpc")             # a REST API connection (here with Basic sign-in)
        rpc.post("/", json={"jsonrpc": "2.0", "id": 1, "method": "status", "params": []}).json()["result"]
        api = poldrix.connection("shop-api")
        api.get("/orders", params={"page": 2}).json()   # under the connection's base path, its auth added

    An API request goes out from Studio, only to the connection's own address (no redirects followed); a secret connection's
    value goes where auth= says (bearer, basic:<user>, header:<Name>, query:<param>; bearer if left out).
    """

    def __init__(self, name: str, workspace_id: str):
        self.name, self.workspace_id = name, workspace_id

    def __repr__(self):
        return f"<Connection {self.name}>"

    def _run(self, sql: str, params=None, max_rows: int = 10_000) -> dict:
        from urllib.parse import quote
        r = requests.post(f"{STUDIO_URL}/api/v1/connections/{self.workspace_id}/{quote(self.name, safe='')}/query",
                          json={"sql": sql, "params": params, "max_rows": max_rows}, headers={"Authorization": f"Bearer {token()}"}, timeout=120)
        if r.status_code >= 400:
            try:
                msg = r.json().get("detail") or r.text
            except ValueError:
                msg = r.text
            raise RuntimeError(f"{self.name}: {str(msg)[:600]}")
        return r.json()

    def query(self, sql: str, params=None, max_rows: int = 10_000):
        """A SELECT's rows as a pandas DataFrame (at most max_rows, up to 100,000)."""
        import pandas as pd
        out = self._run(sql, params, max_rows)
        if out.get("truncated"):
            print(f"(the first {len(out['rows'])} rows: raise max_rows, up to 100,000, or filter in SQL)")
        return pd.DataFrame(out["rows"], columns=out["columns"])

    def execute(self, sql: str, params=None) -> int:
        """A statement that changes something: the number of rows it changed."""
        return int(self._run(sql, params, 1).get("rowcount") or 0)

    def request(self, method: str, path: str = "/", *, params=None, json=_UNSET, data=None, headers: dict | None = None,
                auth: str | None = None, timeout: int = 60) -> ApiResponse:
        """One HTTP request to a REST API or secret connection, through Studio (which adds the credentials): `path` under the
        connection's address, `params` its query, `json` a body sent as JSON or `data` one sent as it is (str or bytes).
        The answer whatever its status (raise_for_status() to stop on an error); up to 32 MB, `timeout` up to 300 seconds."""
        from urllib.parse import quote
        payload = {"method": method, "path": path, "params": params, "headers": headers, "timeout": timeout, "auth": auth}
        if json is not _UNSET:
            payload["json"] = json
        if isinstance(data, (bytes, bytearray)):
            payload["data_base64"] = base64.b64encode(bytes(data)).decode()
        elif data is not None:
            payload["data"] = str(data)
        r = requests.post(f"{STUDIO_URL}/api/v1/connections/{self.workspace_id}/{quote(self.name, safe='')}/request",
                          json=payload, headers={"Authorization": f"Bearer {token()}"}, timeout=min(int(timeout or 60), 300) + 60)
        if r.status_code >= 400:
            try:
                msg = r.json().get("detail") or r.text
            except ValueError:
                msg = r.text
            raise RuntimeError(f"{self.name}: {str(msg)[:600]}")
        return ApiResponse(self.name, r.json())

    def get(self, path: str = "/", **kw) -> ApiResponse:
        return self.request("GET", path, **kw)

    def post(self, path: str = "/", **kw) -> ApiResponse:
        return self.request("POST", path, **kw)


def connection(name: str, workspace: str | None = None) -> Connection:
    """A connection of this notebook's workspace (or `workspace`: id or name), to query from code."""
    if workspace:
        ids = _workspace_ids(workspace)
        wid = next((i for i in ids if re.fullmatch(r"[0-9a-f-]{36}", i)), None)
    else:
        wid = (current_workspace() or {}).get("id")
    if not wid:
        raise LookupError("pass workspace= (this notebook isn't in a workspace's folder)")
    return Connection(name, wid)


def current_notebook() -> str:
    """This notebook's file name (pipeline runs: the step's notebook)."""
    return os.environ.get("POLDRIX_NOTEBOOK_NAME") or _notebook_path().rsplit("/", 1)[-1]


def workspace_file(name: str, workspace: str | None = None) -> bytes:
    """A file of this workspace (or `workspace`: id or name) from Studio, e.g. another notebook."""
    from urllib.parse import quote
    if workspace:
        ids = _workspace_ids(workspace) or {workspace}
        wid = next(iter(ids))
    else:
        w = current_workspace()
        if not w:
            raise LookupError("which workspace? This notebook isn't in a workspace folder: pass workspace=")
        wid = w["id"]
    r = requests.get(f"{STUDIO_URL}/api/v1/workspaces/{wid}/files/{quote(name)}",
                     headers={"Authorization": f"Bearer {token()}"}, timeout=60)
    if r.status_code == 404:
        raise FileNotFoundError(f"{name} isn't in the workspace")
    r.raise_for_status()
    return r.content


def notebook_cells(name: str, workspace: str | None = None) -> list[dict]:
    """The cells of a workspace notebook (`name` with or without .ipynb)."""
    nm = name if name.endswith(".ipynb") else name + ".ipynb"
    nb = json.loads(workspace_file(nm, workspace))
    return [{"type": c.get("cell_type"), "tags": (c.get("metadata") or {}).get("tags") or [],
             "source": "".join(c["source"]) if isinstance(c.get("source"), list) else c.get("source", "")}
            for c in nb.get("cells", [])]


def _parameter_code(params: dict) -> str:
    """Assignments for parameter values (what papermill injects after the parameters cell)."""
    for k in params:
        if not str(k).isidentifier():
            raise ValueError(f"parameter name {k!r} isn't a Python name")
    return "\n".join(f"{k} = {v!r}" for k, v in params.items())


def _register_run_magic():
    """`%run <workspace notebook> [{"param": value}]` (Fabric): that notebook's cells run here, in
    this session's namespace (its functions, variables and Spark session become yours). A .py
    path or any other form falls back to IPython's own %run."""
    try:
        from IPython import get_ipython
    except ImportError:
        return
    ip = get_ipython()
    if ip is None:
        return
    builtin = ip.find_line_magic("run")

    def run(line):
        arg = line.strip()
        name, brace, rest = arg.partition("{")            # names may have spaces: "1 - Load data"
        name = name.strip().strip("'\"")
        if not name or arg.startswith("-") or name.endswith(".py") or "/" in name:
            return builtin(line)               # IPython's own %run (options, files on disk)
        params = json.loads(brace + rest) if brace else {}
        try:
            cells = notebook_cells(name)
        except (FileNotFoundError, LookupError):
            return builtin(line)
        for c in cells:
            if c["type"] != "code" or not c["source"].strip():
                continue
            res = ip.run_cell(c["source"], store_history=False)
            if "parameters" in c["tags"] and params:
                ip.run_cell(_parameter_code(params), store_history=False)
            if res.error_before_exec or res.error_in_exec:
                if type(res.error_in_exec).__name__ == "NotebookExit":
                    # the child's exit, not this notebook's: a later failure here is still a failure
                    if os.environ.get("POLDRIX_EXIT_FILE") and os.path.exists(os.environ["POLDRIX_EXIT_FILE"]):
                        os.remove(os.environ["POLDRIX_EXIT_FILE"])
                    return res.error_in_exec.value
                raise RuntimeError(f"%run {name}: a cell failed (see above)")
    ip.register_magic_function(run, magic_kind="line", magic_name="run")

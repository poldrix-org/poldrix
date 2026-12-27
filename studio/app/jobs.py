"""Background jobs: work started from a page that takes longer than a request should (Load to
table, refreshing every lake view, a long download into Files). The request starts the job and returns at once; the page
shows a status badge (templates/_job.html) that follows it until it's done, and Monitor lists
jobs next to pipeline runs. Jobs run inside Studio's process (one worker): a restart marks the
ones it cut off as interrupted."""
import asyncio
import time
import traceback

from . import db, plainwhy

SCHEMA = """
create table if not exists jobs (
  id integer primary key autoincrement, project_id text, kind text, title text, url text,
  status text, message text, who text, started real, finished real);
create index if not exists ix_jobs_project on jobs(project_id);
"""
KEEP = 6000                     # characters of a message that are kept (a maintenance of five failing tables fits)
_tasks: set = set()


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("update jobs set status='interrupted', finished=?, message='Studio restarted while it ran: "
                  "start it again.' where status='running'", (time.time(),))


def start(pid: str, kind: str, title: str, url: str, who: str, work) -> int:
    """Run `work()` (a coroutine function returning a message) in the background; returns the id."""
    jid = db.x("insert into jobs (project_id, kind, title, url, status, message, who, started) values (?,?,?,?,?,?,?,?)",
               pid, kind, title, url, "running", "", who, time.time())

    async def run():
        try:
            msg = await work()
            db.x("update jobs set status='success', message=?, finished=? where id=?", plainwhy.cut(msg, KEEP),
                 time.time(), jid)
        except Exception as e:                       # the page shows what went wrong
            print(f"studio: job {jid} ({kind}) failed: {e!r}\n{traceback.format_exc()[-1500:]}", flush=True)
            db.x("update jobs set status='failed', message=?, finished=? where id=?", plainwhy.cut(e, KEEP), time.time(), jid)
    t = asyncio.create_task(run())
    _tasks.add(t)                                    # keep a reference until it's done
    t.add_done_callback(_tasks.discard)
    return jid


def follow(pid: str, kind: str, title: str, url: str, who: str, task: asyncio.Task) -> int:
    """Work already running that turned out to take long (a download): a job from now on, its end recorded like start()'s.
    The task returns the message."""
    jid = db.x("insert into jobs (project_id, kind, title, url, status, message, who, started) values (?,?,?,?,?,?,?,?)",
               pid, kind, title, url, "running", "", who, time.time())

    def ended(t: asyncio.Task):
        _tasks.discard(t)
        e = None if t.cancelled() else t.exception()
        if t.cancelled() or e is not None:
            why = "canceled" if t.cancelled() else str(e) or type(e).__name__
            if e is not None:
                print(f"studio: job {jid} ({kind}) failed: {e!r}\n{''.join(traceback.format_exception(e))[-1500:]}", flush=True)
            db.x("update jobs set status='failed', message=?, finished=? where id=?", plainwhy.cut(why, KEEP), time.time(), jid)
        else:
            db.x("update jobs set status='success', message=?, finished=? where id=?", plainwhy.cut(t.result(), KEEP),
                 time.time(), jid)
    _tasks.add(task)
    task.add_done_callback(ended)
    return jid


def progress(jid: int, message: str):
    """A running job's message: how far it got."""
    db.x("update jobs set message=? where id=? and status='running'", message[:2000], jid)


def get(jid: int) -> dict | None:
    rows = db.q("select * from jobs where id=?", jid)
    return rows[0] if rows else None


def recent(pids, limit=50) -> list[dict]:
    pids = list(pids)
    if not pids:
        return []
    marks = ",".join("?" * len(pids))
    return db.q(f"select * from jobs where project_id in ({marks}) order by id desc limit ?", *pids, limit)

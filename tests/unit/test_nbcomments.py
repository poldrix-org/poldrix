"""Comments on notebook cells (nbcomments.py): threads on a cell, replies, who may change what, resolving, mentions."""
import asyncio
from types import SimpleNamespace as U

import pytest

from app import db, nbcomments
from app.services import ApiError

ANN = U(sub="s-ann", name="Ann", username="ann")
BOB = U(sub="s-bob", name="Bob", username="bob")


@pytest.fixture(autouse=True)
def setup():
    db.init(); nbcomments.init()
    db.x("delete from nb_comments")
    yield


def test_threads_replies_and_badges():
    t = nbcomments.add("p", "a.ipynb", ANN, "Why a cross join?", "cell-1", "SELECT * FROM a, b")
    nbcomments.add("p", "a.ipynb", BOB, "Fixed it", reply_to=t["id"])
    r2 = nbcomments.add("p", "a.ipynb", ANN, "Thanks", reply_to=t["id"])
    nbcomments.add("p", "a.ipynb", BOB, "And this?", reply_to=r2["id"])          # (a reply to a reply: the same thread)
    nbcomments.add("p", "a.ipynb", BOB, "Slow", "cell-2", "df.collect()")
    nbcomments.add("p", "b.ipynb", BOB, "Elsewhere", "cell-1")
    th = nbcomments.threads("p", "a.ipynb")
    assert [x["cell_id"] for x in th] == ["cell-1", "cell-2"] and len(th[0]["replies"]) == 3
    assert th[0]["excerpt"] == "SELECT * FROM a, b"
    assert nbcomments.marks("p", "a.ipynb") == {"cell-1": 4, "cell-2": 1}


def test_who_may_change_what():
    t = nbcomments.add("p", "a.ipynb", ANN, "Hi", "cell-1")
    with pytest.raises(ApiError, match="Only whoever wrote"):
        nbcomments.edit("p", t["id"], BOB, "changed")
    assert nbcomments.edit("p", t["id"], ANN, "Hello")["edited"]
    with pytest.raises(ApiError, match="workspace admin"):
        nbcomments.delete("p", t["id"], BOB, is_admin=False)
    with pytest.raises(ApiError, match="resolved by whoever started it"):
        nbcomments.resolve("p", t["id"], BOB, can_write=False)                     # (a viewer, not the author)
    assert nbcomments.resolve("p", t["id"], BOB, can_write=True)["resolved_at"]
    assert nbcomments.threads("p", "a.ipynb", resolved=False) == [] and nbcomments.marks("p", "a.ipynb") == {}
    nbcomments.add("p", "a.ipynb", BOB, "Not quite", reply_to=t["id"])             # (answering a resolved thread opens it again)
    assert nbcomments.threads("p", "a.ipynb", resolved=False)[0]["resolved_at"] is None
    nbcomments.delete("p", t["id"], BOB, is_admin=True)                             # (an admin: the thread and its replies)
    assert nbcomments.threads("p", "a.ipynb") == []


def test_what_isnt_taken():
    for body in ("", "   ", "x" * 4001):
        with pytest.raises(ApiError):
            nbcomments.add("p", "a.ipynb", ANN, body, "cell-1")
    for cell in ("", "../x", "a b", "x" * 65):
        with pytest.raises(ApiError, match="Which cell"):
            nbcomments.add("p", "a.ipynb", ANN, "hi", cell)
    t = nbcomments.add("p", "a.ipynb", ANN, "hi", "cell-1")
    with pytest.raises(ApiError, match="another notebook"):
        nbcomments.add("p", "b.ipynb", ANN, "hi", reply_to=t["id"])
    with pytest.raises(ApiError, match="No such comment"):
        nbcomments.add("q", "a.ipynb", ANN, "hi", reply_to=t["id"])               # (another workspace's id)


def test_rename_and_forget():
    nbcomments.add("p", "a.ipynb", ANN, "hi", "cell-1")
    nbcomments.renamed("p", "a.ipynb", "c.ipynb")
    assert nbcomments.threads("p", "a.ipynb") == [] and len(nbcomments.threads("p", "c.ipynb")) == 1
    nbcomments.forget("p", "c.ipynb")
    assert nbcomments.threads("p", "c.ipynb") == []


def test_mentions_mail_members_who_can_open_it(monkeypatch):
    from app import dataroles, mailer, people
    assert nbcomments.mentioned("ask @Bob and @carol.x, not mail@example.com") == ["bob", "carol.x"]
    sent = []
    monkeypatch.setattr(dataroles, "workspace_roles", lambda pid: _async({"oidc~s-bob": "viewer", "oidc~s-dan": "reader", "oidc~s-ann": "admin"}))
    monkeypatch.setattr(people, "people", lambda: _async([{"sub": "s-bob", "username": "bob", "email": "bob@x.example.net"},
                                                         {"sub": "s-dan", "username": "dan", "email": "dan@x.example.net"},
                                                         {"sub": "s-ann", "username": "ann", "email": "ann@x.example.net"}]))
    monkeypatch.setattr(mailer, "enabled", lambda: True)

    async def send(pid, to, subject, text, **kw):
        sent.append((to, subject, text))
        return {"sent": len(to)}
    monkeypatch.setattr(mailer, "send", send)
    c = nbcomments.add("p", "a.ipynb", ANN, "@bob @dan @ann @nobody look", "cell-1")
    got = asyncio.run(nbcomments.notify("p", "a.ipynb", c, ANN))
    assert got == ["bob@x.example.net"]                       # (dan: a reader with data access roles; ann: the author; nobody: not a member)
    assert "Ann mentioned you on a.ipynb" == sent[0][1] and f"?comment={c['id']}" in sent[0][2]


async def _async(v):
    return v

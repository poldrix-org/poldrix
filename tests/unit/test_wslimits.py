"""Surge protection: a workspace's runs go into the lane of its limit (the run queue keeps it: runs.LANES); its own setting wins."""
import pytest

from app import db, wslimits
from app.services import ApiError

W = "0a1b2c3d-1111-2222-3333-444455556666"


def setup_function():
    db.init(); wslimits.init()
    db.x("delete from workspace_limits")


def test_no_limit_no_lane():
    assert wslimits.tags(W) == {} and wslimits.runs_for(W) is None


def test_every_workspace_and_its_own():
    wslimits.set_("*", 2, "admin")
    assert wslimits.tags(W) == {"poldrix/lane-2": W}
    wslimits.set_(W, 1, "admin")
    assert wslimits.tags(W) == {"poldrix/lane-1": W}
    wslimits.set_(W, 0, "admin")                        # (this one: no limit, whatever every workspace's is)
    assert wslimits.tags(W) == {} and "no limit" in wslimits.described(W)
    wslimits.set_(W, None, "admin")
    assert wslimits.runs_for(W) == 2


@pytest.mark.parametrize("key, runs", [("*", 0), ("*", 3), (W, 5), ("../x", 1)])
def test_refused(key, runs):
    with pytest.raises(ApiError):
        wslimits.set_(key, runs, "admin")


def test_the_lanes_the_queue_knows():
    """The tags wslimits gives a limited workspace's runs are the lanes the run queue limits per workspace (runs.LANES)."""
    from app import runs
    assert set(runs.LANES) == {"poldrix/lane-1", "poldrix/lane-2"} and runs.LANES["poldrix/lane-1"] == 1 and runs.LANES["poldrix/lane-2"] == 2
    assert wslimits.SLOTS == runs.LIMITS["poldrix/batch"]

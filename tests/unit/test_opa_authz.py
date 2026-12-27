"""OPA answers only what Trino and Studio ask (system.authz, run with --authorization=basic): Trino's POSTs to data.trino,
Studio's GETs of data.poldrix, and the health check; nothing else. Without it anything on the opa network could PUT
/v1/policies and replace Trino's access rules. (The policy was also checked by hand against OPA 1.22: PUT /v1/policies
and PUT /v1/data answer 401.)"""
import re

from support import repo_path

SCRIPT = repo_path("deploy/opa-policies.sh")


def test_opa_answers_only_what_trino_and_studio_ask():
    rego = re.search(r"cat > /policies/system_authz.rego <<'REGO'\n(.*?)\nREGO\n", SCRIPT.read_text(), re.S).group(1)
    assert "package system.authz" in rego and "default allow := false" in rego
    rules = re.findall(r"allow if \{(.*?)\n\}", rego, re.S)
    said = sorted(re.sub(r"\s+", " ", r).strip() for r in rules)
    assert said == sorted([
        'input.method == "POST" input.path[0] == "v1" input.path[1] == "data" input.path[2] == "trino"',
        'input.method == "GET" input.path[0] == "v1" input.path[1] == "data" input.path[2] == "poldrix"',
        'input.method == "GET" input.path == ["health"]'])
    assert SCRIPT.read_text().index("system_authz.rego") > SCRIPT.read_text().index("find /policies -type f -delete")


def test_opa_runs_with_it():
    compose = repo_path("compose.yaml")
    opa = compose.read_text().split("\n  opa:\n", 1)[1].split("\n  trino:\n", 1)[0]
    assert '"--authorization=basic"' in opa


def test_the_folders_opa_watches_stay():
    assert "rm -rf /policies" not in SCRIPT.read_text()           # (it stops watching a folder that's deleted)


def test_a_query_may_only_change_how_it_writes():
    rules = re.findall(r"allow_default_access if \{(.*?)\n\}", repo_path("deploy/opa-security.rego").read_text(), re.S)
    assert [re.sub(r"\s+", " ", r).strip() for r in rules] == [
        'writes_as_upkeep input.action.operation == "SetSystemSessionProperty" input.action.resource.systemSessionProperty.name == "task_max_writer_count"',
        'writes_as_upkeep input.action.operation == "SetCatalogSessionProperty" input.action.resource.catalogSessionProperty.propertyName == "parquet_writer_row_group_max_row_count"']


def test_only_the_workspaces_identities_may():
    import json
    from app import db, pipelines, services as svc
    pipelines.init()
    db.x("insert or replace into identities (project_id, client_id, client_uuid, secret, sa_user_id) values ('up', 'ws-up', 'u', '', 'sub-up'), ('new', 'ws-new', 'n', '', '')")
    try:
        assert json.loads(svc.opa_payload())["upkeep"] == ["sub-up"]
    finally:
        db.x("delete from identities where project_id in ('up', 'new')")

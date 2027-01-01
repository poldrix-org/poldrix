# SPDX-License-Identifier: AGPL-3.0-only
"""./poldrix doctor is posted in public: whatever an installation is called or logs, none of it may be in the report."""
import importlib.util
import json

import pytest

from support import REPO

SECRETS = ["acme-bank", "10.20.30.40", "jane.doe", "hunter2", "s3cr3t", "customers_vip", "nb-janedoe", "prod-srv-7"]


@pytest.fixture
def doctor(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("doctor", REPO / "scripts/doctor.py")
    d = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(d)
    (tmp_path / "compose.yaml").write_text("x-a: 1\nservices:\n  trino:\n    image: a\n  studio:\n    image: b\n  kafka:\n    image: c\nvolumes:\n  data:\n")
    (tmp_path / ".env").write_text("DOMAIN=data.acme-bank.example\nTLS_MODE=dns:acme-bank\nDIRECTORY_SOURCE=jane.doe\nREPORTS_ENGINE=hunter2\n"
                                   "RESEND_API_KEY=s3cr3t\nSMTP_HOST=\nPOLDRIX_AI_URL=http://10.20.30.40\nBACKUP_TARGET=/mnt/acme-bank\n")
    monkeypatch.setattr(d, "ROOT", tmp_path)

    def container(i, name, service, project="poldrix", **state):
        return {"Id": f"id{i}", "Name": f"/{name}", "RestartCount": state.pop("restarts", 0), "State": {"Status": "running", "ExitCode": 0, **state},
                "Config": {"Labels": {"com.docker.compose.project": project, "com.docker.compose.service": service}}}
    stack = [container(1, "poldrix-trino-1", "trino", Health={"Status": "unhealthy"}, OOMKilled=True),
             container(2, "poldrix-studio-1", "studio", Status="exited", Health={"Status": "unhealthy"}),
             container(3, "poldrix-nb-janedoe", ""), container(4, "acme-bank-db", "customers_vip", project="acme-bank"),
             container(5, "poldrix-x-1", "customers_vip")]

    def run(*cmd, **_):
        if cmd[:2] == ("docker", "inspect"):
            return json.dumps(stack)
        if cmd[:2] == ("docker", "logs"):
            return "jane.doe select * from customers_vip\njava.lang.OutOfMemoryError: hunter2 on prod-srv-7\n10.20.30.40: Connection refused\n"
        return {("docker", "ps"): "id1 id2", ("docker", "version"): "29.1.0 acme-bank", ("docker", "compose"): "v5.8.1",
                ("git", "describe"): "2027.01.0-acme-bank"}.get(cmd[:2], "")
    monkeypatch.setattr(d, "run", run)
    return d


def test_nothing_of_the_installation_itself_is_in_it(doctor):
    text = doctor.report()
    for s in SECRETS:
        assert s not in text, s


def test_it_says_what_helps(doctor):
    text = doctor.report()
    assert "| trino | running, unhealthy, out of memory | 0 | out of memory (1×), connection refused (1×) |" in text
    assert "| studio |" not in text                       # (a finished one-time container isn't a problem, whatever its last health)
    assert "1 notebook servers, 2 others" in text and "**Not here:** kafka" in text
    assert "| Certificates | dns (a provider) |" in text and "| Mail | resend |" in text and "| Sign-in | other |" in text
    assert "| Docker | other |" in text and "| Compose | 5.8.1 |" in text and "| Poldrix | a version of its own |" in text


def test_a_release_is_named(doctor):
    for v in ("2027.01.0", "2027.01.0-10-g1256f63", "1256f63"):
        assert doctor.only(doctor.RELEASE, v) == v


def test_the_real_services_are_known():
    spec = importlib.util.spec_from_file_location("doctor2", REPO / "scripts/doctor.py")
    d = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(d)
    assert {"trino", "studio", "keycloak"} <= set(d.services())


def test_the_forms_are_valid_and_every_choice_has_one_category():
    yaml = pytest.importorskip("yaml")
    for f in [*(REPO / ".github/ISSUE_TEMPLATE").glob("*.yml"), *(REPO / ".github/DISCUSSION_TEMPLATE").glob("*.yml")]:
        d = yaml.safe_load(f.read_text())
        if f.name == "config.yml":
            continue
        ids = [x["id"] for x in d["body"]]
        assert len(ids) == len(set(ids)) and all(x["attributes"]["label"] for x in d["body"]), f.name

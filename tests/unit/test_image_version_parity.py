# SPDX-License-Identifier: AGPL-3.0-only
"""Cross-image version parity and runtime compatibility guards.

Dependabot updates individual Dockerfiles in isolation. These tests enforce the
coupled version invariants that CI's unit suite would otherwise miss:
- JupyterHub server image == notebook singleuser JUPYTERHUB_VERSION == pinned constraints == THIRD-PARTY.md
- SeaweedFS CLI in studio/Dockerfile == SeaweedFS cluster in compose.yaml == scripts/test-fixtures.sh == THIRD-PARTY.md
- Spark base image major.minor == Iceberg Spark runtime major.minor == Spark Kafka major.minor + dependabot ignore guard
- Critical JupyterHub config invariants and SeaweedFS status/shell helpers stay intact across upgrades.
"""
import base64
import json
import re
import types

import yaml

from support import repo_path


def _extract(text: str, pattern: str, label: str) -> str:
    m = re.search(pattern, text, re.M)
    assert m, f"could not find {label} matching {pattern!r}"
    return m.group(1)


def test_jupyterhub_server_and_notebook_versions_match():
    hub_df = repo_path("images/jupyterhub/Dockerfile").read_text()
    nb_df = repo_path("images/notebook/Dockerfile").read_text()
    third_party = repo_path("THIRD-PARTY.md").read_text()

    hub_ver = _extract(
        hub_df,
        r"^FROM\s+quay\.io/jupyterhub/jupyterhub:([0-9]+\.[0-9]+\.[0-9]+)@sha256:[0-9a-f]{64}\b",
        "jupyterhub base version",
    )
    nb_arg = _extract(nb_df, r"^ARG\s+JUPYTERHUB_VERSION=([0-9]+\.[0-9]+\.[0-9]+)\s*$", "notebook JUPYTERHUB_VERSION")
    assert nb_arg == hub_ver, f"Hub is {hub_ver} but notebook ARG JUPYTERHUB_VERSION is {nb_arg}"

    for rel in (
        "images/notebook/constraints.txt",
        "images/notebook-collab/constraints.txt",
        "images/pipelines/constraints.txt",
    ):
        txt = repo_path(rel).read_text()
        pinned = _extract(txt, r"^jupyterhub==([0-9]+\.[0-9]+\.[0-9]+)\s*$", f"jupyterhub pin in {rel}")
        assert pinned == hub_ver, f"{rel} pins jupyterhub=={pinned}, expected {hub_ver}"

    major_minor = ".".join(hub_ver.split(".")[:2])
    assert f"JupyterHub {major_minor} " in third_party, f"THIRD-PARTY.md should document JupyterHub {major_minor}"


def test_seaweedfs_cli_cluster_and_fixtures_match():
    studio_df = repo_path("studio/Dockerfile").read_text()
    compose = repo_path("compose.yaml").read_text()
    fixtures = repo_path("scripts/test-fixtures.sh").read_text()
    third_party = repo_path("THIRD-PARTY.md").read_text()

    rx = r"(chrislusf/seaweedfs:([0-9]+\.[0-9]+)@sha256:[0-9a-f]{64})"
    m_studio = re.search(rf"^FROM\s+{rx}\s+AS\s+seaweed\b", studio_df, re.M)
    m_compose = re.search(rf"^\s+image:\s+{rx}\s*$", compose, re.M)
    m_fixtures = re.search(rf"^SW={rx}\s*$", fixtures, re.M)

    assert m_studio, "studio/Dockerfile missing pinned chrislusf/seaweedfs stage"
    assert m_compose, "compose.yaml missing pinned chrislusf/seaweedfs image"
    assert m_fixtures, "scripts/test-fixtures.sh missing pinned SW=chrislusf/seaweedfs"

    assert m_studio.group(1) == m_compose.group(1), (
        f"SeaweedFS CLI ({m_studio.group(1)}) != cluster ({m_compose.group(1)})"
    )
    assert m_fixtures.group(1) == m_compose.group(1), (
        f"test-fixtures.sh SeaweedFS ({m_fixtures.group(1)}) != compose.yaml ({m_compose.group(1)})"
    )
    assert f"| SeaweedFS | {m_compose.group(2)} |" in third_party, (
        f"THIRD-PARTY.md should list SeaweedFS {m_compose.group(2)}"
    )


def test_spark_base_matches_iceberg_and_kafka_runtimes_and_dependabot_guard():
    nb_df = repo_path("images/notebook/Dockerfile").read_text()
    dep_cfg = yaml.safe_load(repo_path(".github/dependabot.yml").read_text())

    spark_ver = _extract(
        nb_df,
        r"^FROM\s+quay\.io/jupyter/pyspark-notebook:spark-([0-9]+\.[0-9]+\.[0-9]+)@sha256:[0-9a-f]{64}\b",
        "pyspark-notebook Spark version",
    )
    spark_mm = ".".join(spark_ver.split(".")[:2])
    iceberg_mm = _extract(nb_df, r"iceberg-spark-runtime-([0-9]+\.[0-9]+)_2\.13", "Iceberg Spark runtime minor")
    kafka_ver = _extract(nb_df, r"^ARG\s+SPARK_KAFKA_VERSION=([0-9]+\.[0-9]+\.[0-9]+)\s*$", "SPARK_KAFKA_VERSION")
    kafka_mm = ".".join(kafka_ver.split(".")[:2])

    assert iceberg_mm == spark_mm, f"Spark base is {spark_ver} ({spark_mm}) but Iceberg runtime is {iceberg_mm}"
    assert kafka_mm == spark_mm, f"Spark base is {spark_ver} ({spark_mm}) but SPARK_KAFKA_VERSION is {kafka_ver}"

    docker_entry = next(u for u in dep_cfg["updates"] if u.get("package-ecosystem") == "docker")
    ignores = docker_entry.get("ignore") or []
    spark_ignore = [i for i in ignores if i.get("dependency-name") == "quay.io/jupyter/pyspark-notebook"]
    assert spark_ignore, ".github/dependabot.yml must ignore minor/major bumps on quay.io/jupyter/pyspark-notebook"
    utypes = set(spark_ignore[0].get("update-types") or [])
    assert {"version-update:semver-minor", "version-update:semver-major"}.issubset(utypes)


def test_jupyterhub_config_security_invariants():
    """Evaluate key pure-Python helpers and config lines in images/jupyterhub/jupyterhub_config.py."""
    src = repo_path("images/jupyterhub/jupyterhub_config.py").read_text()
    # Critical invariants that must survive Hub upgrades (6.2 -> 6.3+)
    for required in (
        'c.JupyterHub.cleanup_servers = False',
        'c.JupyterHub.authenticator_class = "generic-oauth"',
        'c.Authenticator.auto_login = True',
        'c.Authenticator.enable_auth_state = True',
        'c.GenericOAuthenticator.scope = ["openid", "profile", "email", "offline_access"]',
        'c.GenericOAuthenticator.admin_groups = {"poldrix-admins"}',
        'c.JupyterHub.spawner_class = "docker"',
        '"cap_drop": ["ALL"]',
        '"no-new-privileges:true"',
        'r"/api/poldrix/token"',
    ):
        assert required in src, f"missing JupyterHub invariant: {required}"

    # Verify _no_person_as_a_workspace_server & _expires_at helpers directly
    ns = {"base64": base64, "json": json}
    mod = compile(src, "jupyterhub_config.py", "exec")
    # Extract only pure helper defs without executing JupyterHub's get_config()
    import ast

    tree = ast.parse(src)
    helper_nodes = [
        n for n in tree.body
        if (isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "WS_PREFIX" for t in n.targets))
        or (isinstance(n, ast.FunctionDef) and n.name in ("_expires_at", "_no_person_as_a_workspace_server", "writers_group"))
    ]
    exec(compile(ast.Module(body=helper_nodes, type_ignores=[]), "jupyterhub_helpers", "exec"), ns)
    assert mod is not None

    fake_auth = types.SimpleNamespace(log=types.SimpleNamespace(warning=lambda *a, **k: None))
    assert ns["_no_person_as_a_workspace_server"](fake_auth, None, {"name": "poldrix-ws-1234"}) is None
    assert ns["_no_person_as_a_workspace_server"](fake_auth, None, {"name": "POLDRIX-WS-upper"}) is None
    assert ns["_no_person_as_a_workspace_server"](fake_auth, None, {"name": "alice"}) == {"name": "alice"}
    assert ns["writers_group"]("poldrix-ws-1") == "poldrix-ws-1-writers"

    payload = base64.urlsafe_b64encode(json.dumps({"exp": 1999999999}).encode()).decode().rstrip("=")
    assert ns["_expires_at"](f"hdr.{payload}.sig") == 1999999999
    assert ns["_expires_at"]("not-a-jwt") == 0


def test_seaweedfs_usage_parsing_and_weed_shell_sanitization():
    from app import shortcuts, status

    # Verify SeaweedFS /vol/status parsing handles master Volumes payload cleanly
    sample = {
        "Volumes": {
            "Max": 100,
            "Free": 82,
            "DataCenters": {
                "DefaultDataCenter": {
                    "DefaultRack": {
                        "seaweed-volume:8080": [
                            {
                                "Id": 1,
                                "Size": 4096,
                                "Collection": "lakehouse",
                                "FileCount": 12,
                                "DeleteCount": 2,
                                "DeletedByteCount": 128,
                            }
                        ]
                    }
                }
            },
        }
    }
    parsed = status.seaweed_usage(sample)
    assert parsed["max_slots"] == 100
    assert parsed["free_slots"] == 82
    assert parsed["collections"]["lakehouse"] == {"size": 4096, "files": 10, "deleted": 128, "volumes": 1}

    # Verify _weed_arg refuses shell injection characters (whitespace / semicolons / newlines)
    if hasattr(shortcuts, "_weed_arg"):
        assert shortcuts._weed_arg("my-bucket_01") == "my-bucket_01"
        for bad in ("a b", "a\nb", "a;rm"):
            try:
                shortcuts._weed_arg(bad)
            except Exception:
                pass
            else:
                raise AssertionError(f"_weed_arg accepted unsafe input: {bad!r}")

"""Settings of the stack that depend on the host or the installation: the SQL databases' private subnet can move off a
range the host already uses (and the server's pg_hba follows it), and Trino's admin list in OPA names the same first
admin as the rest of the stack (POLDRIX_ADMIN_ID when another account took over)."""
from pathlib import Path

import pytest
import yaml

COMPOSE = Path("/srv/compose.yaml")
HBA = Path("/srv/deploy/sqldb-hba.conf")
pytestmark = pytest.mark.skipif(not COMPOSE.exists(), reason="compose.yaml not mounted")
SUBNET = "${SQLDB_SUBNET:-10.231.66.0/24}"


def test_the_sql_subnet_is_a_setting_and_pg_hba_follows_it():
    nets = yaml.safe_load(COMPOSE.read_text())["networks"]
    assert nets["sqlnet"]["ipam"]["config"] == [{"subnet": SUBNET}]
    hba = [l.split() for l in HBA.read_text().splitlines() if l.strip() and not l.startswith("#")]
    from_studio = [l for l in hba if l[0] == "host" and l[3] not in ("all",)]
    assert from_studio and all(l[3] == SUBNET for l in from_studio)
    code = "\n".join(l for l in (COMPOSE.read_text() + HBA.read_text()).splitlines() if not l.lstrip().startswith("#"))
    assert "10.231.66.0/24" not in code.replace(SUBNET, "")             # (nowhere fixed)


def test_trino_admins_name_the_same_first_admin_as_poldrix_init():
    services = yaml.safe_load(COMPOSE.read_text())["services"]
    admin = services["poldrix-init"]["environment"]["ADMIN_ID"]
    assert admin.startswith("${POLDRIX_ADMIN_ID:-")
    assert services["opa"]["environment"]["TRINO_ADMIN_USERS"] == admin


def test_opas_data_folder_is_not_world_writable():
    # (the catalog list in it decides which Trino catalogs map to which warehouse: only its writer may change it)
    script = Path("/srv/deploy/opa-policies.sh").read_text()
    modes = [l.split()[-2] for l in script.splitlines() if l.startswith("chmod") and "/opa-data" in l]
    assert modes and all("go-w" in m and "a+" not in m and "o+w" not in m for m in modes)

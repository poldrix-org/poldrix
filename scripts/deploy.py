#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Create or update the Poldrix stack from compose.yaml + .env, where the site says (scripts/lib/site.sh).

    scripts/deploy.py              # deploy (only services whose image or config changed are recreated)
    PULL=1 scripts/deploy.py       # re-pull every image first

How, by the site's POLDRIX_DEPLOY:
  compose (default)  `docker compose up` on this machine, or on POLDRIX_HOST over SSH (DOCKER_HOST=ssh://...)
  portainer          through Portainer's API: PORTAINER_URL + PORTAINER_API_KEY, or PORTAINER_CONFIG (a JSON file with
                     base_url and api_key); PORTAINER_ENDPOINT (the Docker environment's id), PORTAINER_CA_FILE for a
                     self-signed certificate or your own CA (PEM); PORTAINER_INSECURE=1 skips the check
STACK_NAME (default poldrix) is the compose project.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root / "scripts"))
from poldrix_site import on_host, portainer_tls, site  # noqa: E402
from render_compose import render  # noqa: E402  (inlines deploy/* files)

S = site()
name = os.environ.get("STACK_NAME", "poldrix")
pull = bool(os.environ.get("PULL"))


def host_cpus():
    """The CPUs the stack's host lets its processes use, for RisingWave's pinning (render_compose.py); None when that
    can't be asked (Portainer): then compose's default stands, or RISINGWAVE_CPUSET in .env."""
    if (S.get("POLDRIX_DEPLOY") or "compose") != "compose":
        return None
    if not S.get("POLDRIX_HOST"):
        return os.sched_getaffinity(0)
    r = on_host(S, "python3 -c 'import os; print(*sorted(os.sched_getaffinity(0)))'", capture_output=True, text=True,
                timeout=60)
    ids = r.stdout.split()
    return [int(i) for i in ids] if r.returncode == 0 and ids and all(i.isdigit() for i in ids) else None


compose = render((root / "compose.yaml").read_text(), cpus=host_cpus())
# only what the stack uses goes to the stack's env (not e.g. the ghcr token or admin passwords)
used = set(re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*)", compose))
env = []
for line in (root / ".env").read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        if k in used:
            env.append({"name": k, "value": v})


# the test directory's service (compose profile test-directory) runs where the directory is the simulator: test sites
# (docs/directory.md); the simulator itself refuses to start anywhere else
dotenv = dict(e.split("=", 1) for e in (root / ".env").read_text().splitlines() if "=" in e and not e.lstrip().startswith("#"))
profiles = ["test-directory"] if dotenv.get("DIRECTORY_SOURCE", "").strip() == "sim" else []
if profiles:
    compose = compose.replace("    profiles: [test-directory]\n", "")      # (Portainer's stacks know no profiles)


def deploy_compose():
    where = S.get("POLDRIX_HOST") or "this host"
    print(f"deploying stack {name} with docker compose on {where}")
    run_env = dict(os.environ)
    if S.get("POLDRIX_HOST"):
        run_env["DOCKER_HOST"] = f"ssh://{S['POLDRIX_HOST']}"
    with tempfile.TemporaryDirectory() as d:
        (Path(d) / "compose.yaml").write_text(compose)
        envfile = Path(d) / "stack.env"
        envfile.write_text("".join(f"{e['name']}={e['value']}\n" for e in env))
        envfile.chmod(0o600)
        cmd = ["docker", "compose", "-p", name, "--project-directory", str(root), "-f", str(Path(d) / "compose.yaml"),
               "--env-file", str(envfile), "up", "-d", "--remove-orphans"]
        if pull:
            cmd += ["--pull", "always"]
        if not sys.stdout.isatty():  # a log (./poldrix setup > file, nohup): not a line per layer and percent
            cmd += ["--quiet-pull"]
        r = subprocess.run(cmd, env=run_env)
    if r.returncode:
        sys.exit(f"docker compose up failed ({r.returncode})")


def deploy_portainer():
    url, key = S.get("PORTAINER_URL", ""), S.get("PORTAINER_API_KEY", "")
    if not (url and key) and S.get("PORTAINER_CONFIG"):
        c = json.loads(Path(S["PORTAINER_CONFIG"]).read_text())
        url, key = url or c["base_url"], key or c["api_key"]
    if not (url and key):
        sys.exit("POLDRIX_DEPLOY=portainer needs PORTAINER_URL and PORTAINER_API_KEY (or PORTAINER_CONFIG)")
    api_url = url.rstrip("/") + "/api"
    endpoint = S.get("PORTAINER_ENDPOINT") or sys.exit("POLDRIX_DEPLOY=portainer needs PORTAINER_ENDPOINT")
    ctx = portainer_tls(S)

    def api(method, path, body=None):
        req = urllib.request.Request(
            api_url + path, method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"X-API-Key": key, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=600) as r:
                return json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            sys.exit(f"{method} {path} -> {e.code}: {e.read().decode()}")

    existing = next((s for s in api("GET", "/stacks") if s["Name"] == name and str(s["EndpointId"]) == endpoint), None)
    # Portainer takes one deploy at a time: one that's still going (status 3) is waited for, up to 5 minutes
    for _ in range(100):
        if not existing or ((existing.get("DeploymentStatus") or [{}])[-1].get("Status") != 3):
            break
        time.sleep(3)
        existing = api("GET", f"/stacks/{existing['Id']}")
    if existing:
        print(f"updating stack {name} (id {existing['Id']})")
        stack = api("PUT", f"/stacks/{existing['Id']}?endpointId={endpoint}",
                    {"stackFileContent": compose, "env": env, "prune": True, "pullImage": pull})
    else:
        print(f"creating stack {name}")
        stack = api("POST", f"/stacks/create/standalone/string?endpointId={endpoint}",
                    {"name": name, "stackFileContent": compose, "env": env})
    # Portainer may answer while the containers are still being made (deployment status 3): wait for the end, up to
    # 15 minutes, so what follows (readiness, tests) sees the new stack and not the old one
    for _ in range(300):
        last = ((stack or {}).get("DeploymentStatus") or [{}])[-1]
        if last.get("Status") != 3:
            break
        time.sleep(3)
        stack = api("GET", f"/stacks/{stack['Id']}")
    else:
        sys.exit("Portainer is still deploying after 15 minutes")
    if last.get("Status") == 2 or last.get("Message"):  # 2: the deployment failed
        sys.exit(f"Portainer: the deployment failed: {last.get('Message') or 'see the stack in Portainer'}")


method = S.get("POLDRIX_DEPLOY") or "compose"
if method == "portainer":
    deploy_portainer()
elif method == "compose":
    deploy_compose()
else:
    sys.exit(f"POLDRIX_DEPLOY={method}: compose or portainer")
print("ok")

# For the backups (docs/backup.md), on a site with BACKUP_CONFIG_HOST: the stack's env and compose file on the host, so a
# restore has them. The settings never reach the backup server in the clear: the env (the stack's variables plus the few
# the host and the tests need after a restore) and the whole .env go into /var/backups/poldrix/config encrypted with age to
# the platform owner's key (only its public half is on the host: /etc/poldrix-backup/age.pub); the host's own copy for its
# backup alerts stays outside what the backup server pulls (/etc/poldrix-backup/stack.env, root only). The data it pulls
# (stage/) is NOT encrypted, and holds secrets of its own: Keycloak's database (client secrets, password hashes),
# Traefik's certificate keys (acme.json), JupyterHub's cookie secret, OpenMetadata's signing key (docs/backup.md).
backup_host = S.get("BACKUP_CONFIG_HOST", "")
if backup_host:
    dotenv = (root / ".env").read_text()
    extra = {l.split("=", 1)[0]: l.split("=", 1)[1] for l in dotenv.splitlines()
             if l.split("=", 1)[0] in ("BACKUP_ALERT_EMAIL", "POLDRIX_TEST_PG_PASSWORD", "POLDRIX_TEST_PG_ADMIN_PASSWORD", "E2E_DEV_PASSWORD")}
    envtext = "".join(f"{e['name']}={e['value']}\n" for e in env) + "".join(f"{k}={v}\n" for k, v in extra.items())
    stored = True
    C = "/var/backups/poldrix/config"
    enc = "age -R /etc/poldrix-backup/age.pub"
    for what, cmd, content in (
            ("the host's env", "install -D -m 600 /dev/stdin /etc/poldrix-backup/stack.env", envtext),
            ("the env, encrypted", f"install -d -m 700 {C} && {enc} -o {C}/env.age.tmp && chmod 600 {C}/env.age.tmp && mv {C}/env.age.tmp {C}/env.age && rm -f {C}/env", envtext),
            ("the whole .env, encrypted", f"{enc} -o {C}/dotenv.age.tmp && chmod 600 {C}/dotenv.age.tmp && mv {C}/dotenv.age.tmp {C}/dotenv.age", dotenv),
            ("the compose file", f"install -D -m 600 /dev/stdin {C}/compose.yaml", compose)):
        r = subprocess.run(["ssh", "-o", "ConnectTimeout=10", "-o", "BatchMode=yes", backup_host, f"sudo sh -c '{cmd}'"],
                           input=content.encode(), capture_output=True, timeout=60)
        if r.returncode:
            print(f"warning: couldn't store {what} for the backups on {backup_host}: {r.stderr.decode()[:200]}")
            stored = False
    if stored:
        print("config stored for the backups")

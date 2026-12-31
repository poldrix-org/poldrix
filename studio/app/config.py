import json
import os

DOMAIN = os.environ["POLDRIX_DOMAIN"]
PUBLIC_URL = f"https://{DOMAIN}"
MAIL_DOMAIN = os.environ.get("MAIL_DOMAIN") or DOMAIN      # (mail from noreply@<this>: e.g. the company's domain, not the platform's own name)
ISSUER = f"https://auth.{DOMAIN}/realms/poldrix"
REALM = f"{ISSUER}/protocol/openid-connect"
CLIENT_ID = "studio"
CLIENT_SECRET = os.environ["STUDIO_CLIENT_SECRET"]

LAKEKEEPER = f"https://catalog.{DOMAIN}"
MGMT = f"{LAKEKEEPER}/management/v1"
TRINO_HOST = f"trino.{DOMAIN}"
NOTEBOOKS_URL = f"https://{os.environ.get('NOTEBOOKS_HOST') or 'notebooks.' + DOMAIN}"

HUB_API = os.environ.get("HUB_API", "http://jupyterhub:8000/hub/api")
HUB_PROXY = os.environ.get("HUB_PROXY", "http://jupyterhub:8000")
HUB_TOKEN = os.environ["STUDIO_HUB_TOKEN"]

S3_BUCKET = os.environ.get("S3_BUCKET", "lakehouse")
S3_ENDPOINT = f"https://s3.{DOMAIN}"
LAKEKEEPER_S3_ACCESS_KEY = os.environ["LAKEKEEPER_S3_ACCESS_KEY"]
LAKEKEEPER_S3_SECRET_KEY = os.environ["LAKEKEEPER_S3_SECRET_KEY"]
STS_ROLE_ARN = "arn:aws:iam::000000000000:role/LakekeeperVending"

# Trino catalogs (SQL endpoints) are created with these connector settings.
TRINO_CLIENT_SECRET = os.environ["TRINO_CLIENT_SECRET"]
# Studio's own storage key (objstore): the lakehouse bucket, no admin rights (decision 0003)
STUDIO_S3_ACCESS_KEY = os.environ["STUDIO_S3_ACCESS_KEY"]
STUDIO_S3_SECRET_KEY = os.environ["STUDIO_S3_SECRET_KEY"]

OPA_DATA_FILE = os.environ.get("OPA_DATA_FILE", "/opa-data/poldrix/data.json")
OPA_URL = os.environ.get("OPA_URL", "http://opa:8181")
# Catalogs that exist outside Studio (e.g. the default "lakehouse"): {"catalog": "<project>/<warehouse>"}
STATIC_CATALOGS = json.loads(os.environ.get("STATIC_CATALOGS", "{}"))

DB_PATH = os.environ.get("STUDIO_DB", "/data/studio.db")
FILER_URL = os.environ.get("FILER_URL", "http://seaweed-filer:8888")   # SeaweedFS's own tools only (remote mounts, the one-time move)
S3_INTERNAL_ENDPOINT = os.environ.get("STUDIO_S3_ENDPOINT", "http://seaweed-s3:8333")   # S3 as the platform's services reach it
SUPERSET_URL = f"https://reports.{DOMAIN}"
# Reporting engine for newly created reports: "native" (Studio-built ECharts reports directly on Trino/RisingWave)
# or "superset" (legacy external Superset iframe). Existing reports keep using whichever engine created them.
REPORTS_ENGINE = (os.environ.get("REPORTS_ENGINE", "") or "superset").strip().lower()
# Keycloak's admin API directly on the core network: Traefik serves /admin and the master realm only
# to the LAN / VPN (lan-only), not to any Docker network (user code lives on two of them)
KC_ADMIN = os.environ.get("KC_ADMIN_URL", "http://keycloak:8080") + "/admin/realms/poldrix"
STUDIO_KC_SECRET = os.environ.get("STUDIO_KC_SECRET", "")
# encryption at rest for the secrets in studio.db (crypto.py)
STUDIO_ENCRYPTION_KEY = os.environ.get("STUDIO_ENCRYPTION_KEY", "")
# Studio -> Superset role sync (reports.sync_*), shared with Superset
SUPERSET_SYNC_SECRET = os.environ.get("POLDRIX_SUPERSET_SYNC_SECRET", "")
# the platform operator (Lakekeeper project creation for creators, docs/onboarding.md)
OPS_CLIENT_SECRET = os.environ.get("OPS_CLIENT_SECRET", "")
# poldrix-ops' Keycloak user id (deploy/keycloak-realm.json): the only Trino user OPA lets create or
# drop catalogs (SQL endpoints); Studio checks the person and runs those statements as poldrix-ops
OPS_SUB = os.environ.get("OPS_SUB", "8c3e7a10-0c10-4c10-8c10-00000000b002")
# Outgoing mail (mailer.py; Keycloak gets the same server from deploy/init.sh): any SMTP server. RESEND_API_KEY alone is
# short for Resend's (smtp.resend.com:465, user "resend"). Without a server: invitations show a temporary password and
# alerts stay on their pages.
RESEND_API_KEY = os.environ.get("RESEND_API_KEY", "")
SMTP_HOST = os.environ.get("SMTP_HOST", "") or ("smtp.resend.com" if RESEND_API_KEY else "")
SMTP_PORT = int(os.environ.get("SMTP_PORT") or (465 if RESEND_API_KEY and not os.environ.get("SMTP_HOST") else 587))
SMTP_SECURITY = (os.environ.get("SMTP_SECURITY") or ("ssl" if SMTP_PORT == 465 else "starttls")).lower()   # ssl | starttls | none
SMTP_USER = os.environ.get("SMTP_USER", "") or ("resend" if RESEND_API_KEY and not os.environ.get("SMTP_HOST") else "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "") or (RESEND_API_KEY if not os.environ.get("SMTP_HOST") else "")
MAIL_FROM = os.environ.get("MAIL_FROM", "") or f"noreply@{MAIL_DOMAIN}"
# How the edge gets certificates (scripts/render_compose.py): dns:<provider> or manual cover every name with a wildcard;
# http gets one per address, so the apps' addresses need routes of their own (edge.py)
TLS_MODE = (os.environ.get("POLDRIX_TLS_MODE", "") or "dns").split(":")[0].lower()
# A restore drill's copy of the platform (a site's drill script; docs/backup.md): it sends no mail, runs none of the
# background work (schedules, checks, scans, syncs) that could reach out or eat the drill host's CPU, and says so on every page.
DRILL = os.environ.get("POLDRIX_DRILL", "") == "1"
MAIL_ENABLED = bool(SMTP_HOST)                             # (Keycloak sends invitations too: init.sh gives it the same server)
KAFKA_ADMIN_PASSWORD = os.environ.get("KAFKA_ADMIN_PASSWORD", "")
RISINGWAVE_ROOT_PASSWORD = os.environ.get("RISINGWAVE_ROOT_PASSWORD", "")
# the admin Status page (status.py): its read-only collector (images/sysmon) and SeaweedFS's
# volume status (bucket sizes)
SYSMON_URL = os.environ.get("SYSMON_URL", "http://sysmon:9100")
SYSMON_SECRET = os.environ.get("SYSMON_SECRET", "")
SEAWEED_MASTER_URL = os.environ.get("SEAWEED_MASTER_URL", "http://seaweed-master:9333")
# notebook servers started ahead of use: people who opened a notebook in the last N days get
# theirs started in the background when they open Studio (0 turns it off)
NB_PREWARM_DAYS = float(os.environ.get("POLDRIX_NB_PREWARM_DAYS", "14"))
# AI pane in notebooks: an Ollama server (its /api/chat) and the model to use; empty: no AI pane
AI_URL = os.environ.get("POLDRIX_AI_URL", "").rstrip("/")
AI_MODEL = os.environ.get("POLDRIX_AI_MODEL", "")

# Where people and groups come from (docs/directory.md; directory/): builtin (Poldrix's own accounts, invitations),
# scim (a customer's directory pushes to /scim/v2) or sim (the internal test directory, images/directory-sim: SCIM too).
# Unset: builtin.
DIRECTORY_SOURCE = (os.environ.get("DIRECTORY_SOURCE", "") or "builtin").strip().lower()
if DIRECTORY_SOURCE not in ("builtin", "scim", "sim"):
    raise SystemExit(f"DIRECTORY_SOURCE={DIRECTORY_SOURCE!r}: builtin, scim or sim (docs/directory.md)")
# Studio's Keycloak account for the accounts from the directory (client studio-directory, deploy/init.sh): it alone
# disables, enables and signs them out.
STUDIO_DIRECTORY_SECRET = os.environ.get("STUDIO_DIRECTORY_SECRET", "")
# The directory's groups whose members are platform admins / creators, for directories that push groups but no roles
# (Okta, Google): their names, comma-separated. A person's own SCIM "roles" (Poldrix.Admin, Poldrix.Creator) count too.
DIRECTORY_ADMIN_GROUPS = [x.strip() for x in os.environ.get("DIRECTORY_ADMIN_GROUPS", "Poldrix.Admin").split(",") if x.strip()]
DIRECTORY_CREATOR_GROUPS = [x.strip() for x in os.environ.get("DIRECTORY_CREATOR_GROUPS", "Poldrix.Creator").split(",") if x.strip()]
# A test installation (./poldrix setup --test-site): only there may the directory simulator run (and push to Studio).
TEST_SITE = os.environ.get("POLDRIX_TEST_SITE", "") == "1"
ADMIN_USER = os.environ.get("POLDRIX_ADMIN_USER", "") or "admin"    # (the first admin: a break-glass account, never linked)
if DIRECTORY_SOURCE == "sim" and not TEST_SITE:
    raise SystemExit("DIRECTORY_SOURCE=sim is for test sites only: the test directory lets anyone with its admin token decide "
                     "who signs in. Use scim with your own directory, or mark a test installation: ./poldrix setup --test-site")
# The test directory's SCIM token (in .env, given to it and to Studio alike: no copying from a page on a test site)
SIM_SCIM_TOKEN = os.environ.get("DIRECTORY_SIM_SCIM_TOKEN", "") if DIRECTORY_SOURCE == "sim" else ""

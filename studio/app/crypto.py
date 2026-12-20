"""Encryption at rest for the secrets Studio keeps in studio.db: session tokens, workspace
identity secrets, real-time (Kafka / RisingWave) passwords, connection passwords and personal
access token refresh tokens. A copy of studio.db alone then reveals none of them.

Values are stored as "v1:" + a Fernet token under STUDIO_ENCRYPTION_KEY (a Fernet key: 32
url-safe base64 bytes, `scripts/gen-env.sh` creates it). Losing the key means signing in again,
re-enabling pipelines / real-time per workspace, re-entering connection passwords and creating
new personal access tokens.

migrate() runs at startup: any value in these columns that isn't sealed yet is encrypted. It is idempotent.
"""
from cryptography.fernet import Fernet

from . import config, db

PREFIX = "v1:"

# table, the columns kept sealed
COLUMNS = [
    ("sessions", ("access_token", "refresh_token")),
    ("identities", ("secret", "rat")),
    ("realtime", ("kafka_password", "rw_password", "ro_password")),
    ("connections", ("secret",)),
    ("tokens", ("refresh_enc", "shown")),
    ("kafka_keys", ("shown",)),
]


def _fernet() -> Fernet:
    key = config.STUDIO_ENCRYPTION_KEY
    if not key:
        raise RuntimeError("STUDIO_ENCRYPTION_KEY is not set (scripts/gen-env.sh adds it)")
    return Fernet(key.encode())


def seal(value: str | None) -> str | None:
    if value is None:
        return None
    return PREFIX + _fernet().encrypt(value.encode()).decode()


def unseal(value: str | None) -> str | None:
    if value is None:
        return None
    if not value.startswith(PREFIX):
        raise ValueError("value isn't encrypted (crypto.migrate didn't run?)")
    return _fernet().decrypt(value[len(PREFIX):].encode()).decode()


def migrate() -> int:
    """Encrypt every value that isn't sealed yet. Returns the count."""
    _fernet()                                    # fail early without a key
    n = 0
    with db.conn() as c:
        tables = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
        for table, cols in COLUMNS:
            if table not in tables:
                continue
            for row in c.execute(f"select rowid, {', '.join(cols)} from {table}").fetchall():
                rowid, values = row[0], row[1:]
                new = []
                for v in values:
                    if v is None or v.startswith(PREFIX):
                        new.append(v)
                        continue
                    new.append(seal(v))
                    n += 1
                if list(new) != list(values):
                    sets = ", ".join(f"{col}=?" for col in cols)
                    c.execute(f"update {table} set {sets} where rowid=?", (*new, rowid))
    return n

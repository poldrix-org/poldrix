"""TLS to outside Postgres and MySQL servers in pipeline runs, by the same rules as Studio (studio/app/connections.py:
pg_tls, mysql_tls, mysql_connect): the server's certificate is checked against the connection's host name with the public
CAs (certifi), unless the connection was saved as a test server whose certificate isn't checked. Studio says which in the
connection it gives the run: tls_verify (missing: checked)."""
import ssl

CLIENT_SSL = 2048                                      # (the MySQL protocol's CLIENT_SSL capability)


def verify(conn: dict) -> bool:
    return conn.get("tls_verify", True) is not False


def _ca_file() -> str:
    import certifi
    return certifi.where()


def pg(conn: dict) -> dict:
    """psycopg.connect arguments: verify-full with the public CAs, or (a test server) TLS when offered, unchecked."""
    return {"sslmode": "verify-full", "sslrootcert": _ca_file()} if verify(conn) else {"sslmode": "prefer"}


def mysql_connect(conn: dict, **kw):
    """pymysql.connect with the connection's TLS: required and checked against the host name (PyMySQL passes the host it
    connects to, the connection's own name); PyMySQL 1.x would go on unencrypted when the server's greeting leaves TLS out,
    so such a server is refused before the login goes. A test server's: as PyMySQL does by itself."""
    import pymysql
    if not verify(conn):
        return pymysql.connect(**kw)

    class TLSRequired(pymysql.connections.Connection):
        def _request_authentication(self):
            if self.ssl and not self.server_capabilities & CLIENT_SSL:
                raise pymysql.err.OperationalError(2026, "The server doesn't offer TLS: not connected (its login would go "
                                                         "unencrypted). For a test server: don't check the certificate.")
            return super()._request_authentication()
    return TLSRequired(**kw, ssl=ssl.create_default_context(cafile=_ca_file()))

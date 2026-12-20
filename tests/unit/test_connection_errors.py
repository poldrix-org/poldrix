"""A failed connection test says why in our words, never what the server answered (banners, versions, internals)."""
import socket

from app import connections as cn


def test_reasons_without_the_servers_words():
    assert "no answer in time" in cn.test_failure("postgres", socket.timeout("timed out"))
    assert "refused the connection" in cn.test_failure("mysql", ConnectionRefusedError("[Errno 111] Connection refused"))
    assert "refused the login" in cn.test_failure("postgres", Exception('FATAL:  password authentication failed for user "x"'))
    assert "doesn't exist" in cn.test_failure("mysql", Exception("(1049, \"Unknown database 'shop'\")"))
    banner = Exception("SSH-2.0-OpenSSH_8.2p1 Ubuntu-4ubuntu0.5 FreeBSD internal build 1234 secret-hostname.corp")
    said = cn.test_failure("postgres", banner)
    assert "OpenSSH" not in said and "secret-hostname" not in said and "PostgreSQL" in said

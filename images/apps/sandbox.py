"""What an app process locks itself into before any app code runs (runner.py applies it to every app and every test run).

Apps of different people run side by side in one container (one user each). Files keep them apart (each app's folder is
its own, 0700), but two channels have no file permissions: the network on loopback (the container has no network, but lo
is there: TCP/UDP between apps), abstract Unix sockets and System V IPC. So:
- seccomp: socket() only for AF_UNIX (path sockets: Streamlit's own, Studio's apps socket); anything else gets EACCES.
  io_uring is refused too (its operations don't go through seccomp), and so are the x32 syscall numbers (where the kernel
  has them, they'd pass the checks by number) and SysV / POSIX message-queue IPC (shared memory, semaphores, message
  queues: the container's IPC namespace is shared by all apps and viewers, and file permissions don't cover them).
- Landlock: abstract Unix sockets and signals only within the process's own sandbox (scoped), and no TCP bind or connect.
Both are irreversible for the process and everything it starts. Unprivileged: no capability is needed.
"""
import ctypes
import os
import struct

_libc = ctypes.CDLL(None, use_errno=True)
_libc.syscall.restype = ctypes.c_long

PR_SET_NO_NEW_PRIVS, PR_SET_SECCOMP, SECCOMP_MODE_FILTER = 38, 22, 2
AUDIT_ARCH_X86_64, NR_SOCKET, NR_IO_URING_SETUP = 0xC000003E, 41, 425
X32_SYSCALL_BIT = 0x40000000
# SysV shared memory, semaphores and message queues, POSIX message queues: no file permissions keep them per app
NR_IPC = (29, 30, 31, 64, 65, 66, 67, 68, 69, 70, 71, 220, 240, 241, 242, 243, 244, 245)
NR_LL_CREATE, NR_LL_RESTRICT = 444, 446
RET_ALLOW, RET_KILL, RET_ERRNO = 0x7FFF0000, 0x80000000, 0x00050000
EACCES, ENOSYS, AF_UNIX = 13, 38, 1
LD_W_ABS, JEQ_K, JGE_K, RET_K = 0x20, 0x15, 0x35, 0x06
LL_ACCESS_NET = 1 | 2                     # bind TCP, connect TCP
LL_SCOPE = 1 | 2                          # abstract Unix sockets, signals


class _Filter(ctypes.Structure):
    _fields_ = [("code", ctypes.c_ushort), ("jt", ctypes.c_ubyte), ("jf", ctypes.c_ubyte), ("k", ctypes.c_uint)]


class _Prog(ctypes.Structure):
    _fields_ = [("len", ctypes.c_ushort), ("filter", ctypes.POINTER(_Filter))]


def program() -> list[tuple[int, int, int, int]]:
    """The seccomp filter (classic BPF: code, jt, jf, k)."""
    ins = [
        (LD_W_ABS, 0, 0, 4),                       # arch
        (JEQ_K, 1, 0, AUDIT_ARCH_X86_64),
        (RET_K, 0, 0, RET_KILL),
        (LD_W_ABS, 0, 0, 0),                       # syscall number
        (JGE_K, 0, 1, X32_SYSCALL_BIT),            # x32 numbers (same arch value, bit 30 set) would pass every check below
        (RET_K, 0, 0, RET_ERRNO | ENOSYS),
        (JEQ_K, 0, 1, NR_IO_URING_SETUP),
        (RET_K, 0, 0, RET_ERRNO | ENOSYS),
    ]
    for nr in NR_IPC:
        ins += [(JEQ_K, 0, 1, nr), (RET_K, 0, 0, RET_ERRNO | EACCES)]
    return ins + [
        (JEQ_K, 0, 3, NR_SOCKET),
        (LD_W_ABS, 0, 0, 16),                      # socket(domain, …): the domain
        (JEQ_K, 1, 0, AF_UNIX),
        (RET_K, 0, 0, RET_ERRNO | EACCES),
        (RET_K, 0, 0, RET_ALLOW),
    ]


def _seccomp():
    ins = program()
    arr = (_Filter * len(ins))(*[_Filter(*i) for i in ins])
    prog = _Prog(len(ins), arr)
    if _libc.prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, ctypes.byref(prog), 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "seccomp")


def _landlock():
    abi = _libc.syscall(NR_LL_CREATE, None, 0, 1)
    if abi < 6:
        raise OSError(0, f"Landlock ABI {abi}: 6 or later is needed (abstract Unix socket scoping)")
    attr = struct.pack("QQQ", 0, LL_ACCESS_NET, LL_SCOPE)
    buf = ctypes.create_string_buffer(attr, len(attr))
    fd = _libc.syscall(NR_LL_CREATE, buf, len(attr), 0)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "landlock_create_ruleset")
    try:
        if _libc.syscall(NR_LL_RESTRICT, fd, 0) != 0:
            raise OSError(ctypes.get_errno(), "landlock_restrict_self")
    finally:
        os.close(fd)


def lock():
    """Lock this process (and what it starts) in. Raises if it can't: an app doesn't run unlocked."""
    if _libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "no_new_privs")
    _landlock()
    _seccomp()


if __name__ == "__main__":                       # (a check: python sandbox.py)
    import socket
    lock()
    for fam in (socket.AF_INET, socket.AF_INET6):
        try:
            socket.socket(fam)
            raise SystemExit("network socket allowed")
        except PermissionError:
            pass
    a = socket.socket(socket.AF_UNIX)
    a.close()
    print("locked")

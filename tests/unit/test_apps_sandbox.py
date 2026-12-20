"""The apps' seccomp filter (images/apps/sandbox.py), run here by a small classic-BPF interpreter: x32 syscall numbers can't
slip past the checks by number, and System V / POSIX message-queue IPC, which no file permission keeps
per app and viewer, is refused; sockets other than AF_UNIX stay refused, everything else allowed."""
import importlib.util
import subprocess
import sys

import pytest
from support import repo_path

ROOT = repo_path("images/apps")
spec = importlib.util.spec_from_file_location("apps_sandbox", ROOT / "sandbox.py")
sb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sb)

AF_INET = 2


def run(nr: int, arg0: int = 0, arch: int = sb.AUDIT_ARCH_X86_64) -> int:
    """What the filter returns for a call (struct seccomp_data: nr at 0, arch at 4, args from 16)."""
    data = {0: nr, 4: arch, 16: arg0}
    prog, pc, acc = sb.program(), 0, 0
    while True:
        code, jt, jf, k = prog[pc]
        if code == sb.LD_W_ABS:
            acc, pc = data[k], pc + 1
        elif code == sb.JEQ_K:
            pc += 1 + (jt if acc == k else jf)
        elif code == sb.JGE_K:
            pc += 1 + (jt if acc >= k else jf)
        elif code == sb.RET_K:
            return k
        else:
            raise AssertionError(f"unknown instruction {code:#x}")


ALLOW, EACCES, ENOSYS = sb.RET_ALLOW, sb.RET_ERRNO | sb.EACCES, sb.RET_ERRNO | sb.ENOSYS


def test_sockets_io_uring_and_the_rest():
    assert run(sb.NR_SOCKET, sb.AF_UNIX) == ALLOW and run(sb.NR_SOCKET, AF_INET) == EACCES
    assert run(sb.NR_IO_URING_SETUP) == ENOSYS
    for nr in (0, 1, 2, 3, 9, 59, 231):                       # read, write, open, close, mmap, execve, exit_group
        assert run(nr) == ALLOW
    assert run(0, arch=0x40000003) == sb.RET_KILL               # (another architecture)


def test_x32_numbers_dont_slip_past():
    assert run(sb.X32_SYSCALL_BIT | sb.NR_SOCKET, AF_INET) == ENOSYS
    assert run(sb.X32_SYSCALL_BIT | 29) == ENOSYS
    assert run(sb.X32_SYSCALL_BIT) == ENOSYS


def test_sysv_and_mqueue_ipc_refused():
    for nr in (29, 30, 64, 65, 68, 69, 70, 220, 240, 242, 243):   # shmget shmat semget semop msgget msgsnd msgrcv semtimedop mq_open mq_timedsend mq_timedreceive
        assert run(nr) == EACCES, nr


def test_the_kernel_agrees():
    """The filter itself, installed in a child process (only where seccomp may be: skipped elsewhere)."""
    code = f"""
import ctypes, sys
sys.path.insert(0, {str(ROOT)!r})
import sandbox as sb
libc = ctypes.CDLL(None, use_errno=True)
libc.syscall.restype = ctypes.c_long
if libc.prctl(sb.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0:
    print("SKIP"); sys.exit(0)
try:
    sb._seccomp()
except OSError:
    print("SKIP"); sys.exit(0)
def err(nr, *a):
    ctypes.set_errno(0)
    r = libc.syscall(nr, *a)
    return 0 if r >= 0 else ctypes.get_errno()
print(err(68, 1234, 0o1666), err(29, 0, 4096, 0o1666), err(0x40000000 | 41, 2, 2, 0), err(41, 2, 2, 0))
"""
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
    out = p.stdout.strip()
    if out == "SKIP":
        pytest.skip("seccomp isn't available here")
    assert p.returncode == 0 and out, p.stderr                             # (a crash of the child is a failure, not a skip)
    assert out.split() == [str(sb.EACCES), str(sb.EACCES), str(sb.ENOSYS), str(sb.EACCES)]

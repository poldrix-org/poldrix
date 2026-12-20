# Run at kernel start (IPython exec_files, /etc/ipython/ipython_kernel_config.py). The image sets
# PYTHONSAFEPATH, so the kernel's folder isn't first on sys.path: a module planted in the
# persistent work volume can't shadow pandas, Poldrix or anything installed. A private notebook in a
# sub-folder of the work volume still imports its neighbouring .py files: that folder goes at the
# END of sys.path. The volume's top level (every shared notebook's kernel starts there) is left out.
import os as _os
import sys as _sys

_root = "/home/jovyan/work"
_here = _os.getcwd()
if _here.startswith(_root + "/") and _here not in _sys.path:
    _sys.path.append(_here)
del _os, _sys, _root, _here

"""Kernelspecs for the three notebook kernels (poldrix.kernel_mode). They're the same ipykernel;
POLDRIX_KERNEL_MODE picks what the kernel predefines. python3 stays the PySpark one (every existing
notebook names it), renamed for the kernel picker."""
import json
import os
import sys

ROOT = os.path.join(sys.prefix, "share", "jupyter", "kernels")
base = json.load(open(os.path.join(ROOT, "python3", "kernel.json")))
base["display_name"] = "PySpark (Python)"
json.dump(base, open(os.path.join(ROOT, "python3", "kernel.json"), "w"), indent=1)
for name, title, mode in (("poldrix-python", "Python (no Spark)", "python"), ("poldrix-sql", "Spark SQL", "sql")):
    d = os.path.join(ROOT, name)
    os.makedirs(d, exist_ok=True)
    spec = dict(base, display_name=title, env={**base.get("env", {}), "POLDRIX_KERNEL_MODE": mode})
    json.dump(spec, open(os.path.join(d, "kernel.json"), "w"), indent=1)
    for logo in ("logo-32x32.png", "logo-64x64.png", "logo-svg.svg"):
        src = os.path.join(ROOT, "python3", logo)
        if os.path.exists(src):
            with open(src, "rb") as f, open(os.path.join(d, logo), "wb") as g:
                g.write(f.read())
print("kernels:", sorted(os.listdir(ROOT)))

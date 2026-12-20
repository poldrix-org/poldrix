# Run at kernel start (IPython exec_files, see the Dockerfile): `lh` and `spark` stand ready for the
# notebook's default lakehouse (attached on first use, nothing happens until then) and `%%sql` works
# without a setup cell. Never fails the kernel start.
try:
    import poldrix as _poldrix
    _poldrix.kernel_defaults()
    del _poldrix
except Exception as _e:                       # noqa: BLE001
    print(f"(Poldrix defaults not set up: {_e})")
    del _e

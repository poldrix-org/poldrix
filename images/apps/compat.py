"""Apps written for Streamlit 1.40 on 1.56: there, width=None or height=None meant "the default" for most elements
(st.dataframe(..., height=None), st.container(height=None), st.map(height=None)…); 1.56 refuses None ("Invalid height
value: None"). Such a None is left out, so the element gets 1.56's default. Only where 1.56's own default isn't None, and
for every element function (st.x, st.sidebar.x, a column's or container's x). Installed before any app code (runner LOCK).
"""
import functools
import inspect
import types

SIZES = ("width", "height")


def _wrap(f, drop):
    @functools.wraps(f)
    def g(*a, **k):
        for p in drop:
            if p in k and k[p] is None:
                del k[p]
        return f(*a, **k)
    g.__poldrix_compat__ = True
    return g


def install():
    import streamlit as st
    from streamlit.delta_generator import DeltaGenerator
    done = {}
    for name in dir(DeltaGenerator):
        if name.startswith("_"):
            continue
        f = inspect.getattr_static(DeltaGenerator, name, None)
        if not callable(f) or getattr(f, "__poldrix_compat__", False):
            continue
        try:
            params = inspect.signature(f).parameters
        except (TypeError, ValueError):
            continue
        drop = tuple(p for p in SIZES if p in params and params[p].default is not None)
        if drop:
            g = _wrap(f, drop)
            setattr(DeltaGenerator, name, g)
            done[name] = g
    for name, g in done.items():                       # (st.dataframe & co. were bound to the main area at import)
        m = getattr(st, name, None)
        if isinstance(m, types.MethodType) and isinstance(m.__self__, DeltaGenerator):
            setattr(st, name, types.MethodType(g, m.__self__))
    return sorted(done)

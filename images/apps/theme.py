"""Styles every app gets on top of Streamlit's own, put in its page while the image is built (python theme.py).

A headline number (st.metric) is one line that Streamlit cuts with an ellipsis when its column is narrow, so "$55,476,120"
reads "$55,476,…". Here it shrinks with its column, and wraps when that isn't enough: a number is never cut."""
from pathlib import Path

CSS = """
[data-testid="stColumn"] { container-type: inline-size; }
[data-testid="stMetricValue"] { font-size: clamp(1.05rem, 11cqi, 2.25rem) !important; }
[data-testid="stMetricValue"], [data-testid="stMetricValue"] * { white-space: normal !important; overflow: visible !important; text-overflow: clip !important; overflow-wrap: anywhere; }
[data-testid="stMetricDelta"], [data-testid="stMetricDelta"] * { white-space: normal !important; overflow: visible !important; text-overflow: clip !important; }
[data-testid="stMetricLabel"] { height: auto !important; max-height: none !important; } [data-testid="stMetricLabel"] * { white-space: normal !important; overflow: visible !important; text-overflow: clip !important; overflow-wrap: break-word; }
"""
MARK = '<style id="poldrix-apps">'


def patched(html: str) -> str:
    """Streamlit's index.html with the styles (once)."""
    if MARK in html:
        return html
    if html.count("</head>") != 1:
        raise SystemExit("Streamlit's index.html changed: where do the styles go?")
    return html.replace("</head>", f"{MARK}{CSS}</style></head>")


if __name__ == "__main__":
    import streamlit
    page = Path(streamlit.__file__).parent / "static" / "index.html"
    page.write_text(patched(page.read_text()))

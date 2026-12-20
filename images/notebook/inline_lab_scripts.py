"""Inline poldrix's small page scripts (poldrix-tips.js) into JupyterLab's page template,
right before </head>. Idempotent. Used by the notebook image's Dockerfile."""
import pathlib, sys
page = pathlib.Path(sys.argv[1])
html = page.read_text()
marker = "<!-- poldrix scripts -->"
if marker in html:
    html = html[:html.index(marker)] + html[html.index("<!-- /poldrix scripts -->") + 28:]
js = "".join(pathlib.Path(p).read_text() for p in sys.argv[2:])
block = f"{marker}{{% raw %}}<script>{js}</script>{{% endraw %}}<!-- /poldrix scripts -->"
if "</head>" not in html:
    sys.exit("no </head> in " + str(page))
page.write_text(html.replace("</head>", block + "</head>", 1))
print("inlined", ", ".join(sys.argv[2:]), "into", page)

# Map outlines for apps (`poldrix_app.geo`)

Apps have no network, so outlines to draw under points ship with the image. TopoJSON, used as they are.

| Name | File | Objects | Source | Licence |
|---|---|---|---|---|
| `us-states` | us-states.json | `states`, `nation` | us-atlas 3.0.1 `states-10m.json` (US Census Bureau cartographic boundaries, 1:10m) | ISC (us-atlas, Mike Bostock); the Census data is public domain |
| `world-countries` | world-countries.json | `countries`, `land` | world-atlas 2.0.2 `countries-110m.json` (Natural Earth, 1:110m) | ISC (world-atlas, Mike Bostock); Natural Earth is public domain |

Downloaded 2026-11-29 from the npm registry (cdn.jsdelivr.net/npm/us-atlas@3.0.1, /npm/world-atlas@2.0.2).

ISC licence (us-atlas and world-atlas): Copyright 2013-2019 Michael Bostock. Permission to use, copy, modify, and/or distribute this
software for any purpose with or without fee is hereby granted, provided that the above copyright notice and this permission notice
appear in all copies. THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES WITH REGARD TO THIS SOFTWARE INCLUDING
ALL IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY SPECIAL, DIRECT, INDIRECT, OR
CONSEQUENTIAL DAMAGES OR ANY DAMAGES WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN ACTION OF CONTRACT,
NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.

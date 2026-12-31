# Third-party software

Poldrix's own code is under the GNU Affero General Public License v3.0 ([LICENSE](LICENSE)). It runs, and builds its
images on, the open-source projects below, each under its own license. The services run as programs of their own,
reached over the network or a command line; the Python packages in the images are imported unchanged as libraries; the
browser libraries and map data are shipped as files. Every license here is OSI-approved open source, with one
exception: RisingWave's secret management (below).

This list is kept by hand.

## Services the stack runs (upstream images, unchanged)

| Component | Version | License | Role |
|---|---|---|---|
| Traefik | 3.7 | MIT | the edge: TLS, routing |
| Keycloak | 26.8 | Apache-2.0 | sign-in |
| OAuth2 Proxy | 7.15 | MIT | sign-in gate for the tools |
| PostgreSQL | 17 | PostgreSQL License | Poldrix's databases |
| SeaweedFS | 4.58 | Apache-2.0 | object storage (S3) |
| Lakekeeper | 0.15 | Apache-2.0 | Iceberg catalog |
| OpenFGA | 1.22 | Apache-2.0 | the catalog's permissions |
| Open Policy Agent | 1.22 | Apache-2.0 | SQL permissions |
| Trino | 484 | Apache-2.0 | SQL endpoint |
| Apache Kafka | 4.4 | Apache-2.0 | event streams |
| RisingWave | 3.1 | Apache-2.0, except its secret management (see below) | eventhouse (streaming SQL) |
| OpenMetadata | 2.0.9 | Apache-2.0 | catalog (a copy of Studio's governance) |
| OpenSearch | 3.9 | Apache-2.0 | OpenMetadata's search |
| curl (image) | 8.17 | curl License (MIT-style) | small setup steps |

### The exception: RisingWave's secret management

The eventhouse keeps each connection's credentials with RisingWave's `CREATE SECRET`. That is one of RisingWave's
premium features, which are not under Apache-2.0: they run under the free licence key built into RisingWave itself,
on RisingWave Labs' own terms, for a cluster of at most 4 CPU cores and 20 GiB of memory. Poldrix runs RisingWave
within those limits (4 cores at most, 3.5 GB). A later RisingWave release may change those terms; Poldrix pins the
version it was tested with. RisingWave's documentation on its premium features has the terms.

## Built into Poldrix's images

| Image | Based on | Main packages (license) |
|---|---|---|
| studio | Python 3.13 (PSF) | FastAPI (MIT), Jinja2 (BSD-3), httpx (BSD-3), Trino client (Apache-2.0), nbconvert (BSD-3), confluent-kafka with librdkafka (Apache-2.0, BSD-2), PyMySQL (MIT), pymssql (LGPL-2.1), MCP SDK (MIT), sqlglot (MIT), Anthropic SDK (MIT), openpyxl (MIT), PyYAML (MIT); the SeaweedFS binary (Apache-2.0) |
| notebook, notebook-collab, models | Jupyter Docker Stacks pyspark-notebook (BSD-3) | Apache Spark 4.1, Apache Iceberg, Hadoop AWS, AWS SDK, Kafka clients, OpenLineage (all Apache-2.0); PyIceberg (Apache-2.0), DuckDB (MIT), Polars (MIT), MLflow (Apache-2.0), LightGBM (MIT), XGBoost (Apache-2.0), FLAML (MIT), skops (MIT), psycopg (LGPL-3.0), jupyter-server-proxy (BSD-3), jupyter-collaboration (BSD-3), code-server (MIT); code-server's VS Code extensions ms-python.python, ms-python.debugpy and ms-toolsai.jupyter from Open VSX (MIT) |
| jupyterhub | JupyterHub 6.3 (BSD-3) | OAuthenticator, DockerSpawner, idle culler (BSD-3) |
| pipelines | the notebook image | papermill (BSD-3), psycopg (LGPL-3.0), PyMySQL (MIT), pymssql (LGPL-2.1), python-mysql-replication (Apache-2.0), confluent-kafka (Apache-2.0), paho-mqtt (EPL-2.0 or EDL-1.0), pika (BSD-3), boto3 (Apache-2.0), paramiko (LGPL-2.1), Playwright (Apache-2.0) with Chromium (BSD-3 and others) |
| superset | Apache Superset 6.1 (Apache-2.0) | Trino client (Apache-2.0), psycopg2 (LGPL-3.0), Authlib (BSD-3) |
| mlflow | Python | MLflow (Apache-2.0), psycopg2 (LGPL-3.0), boto3 (Apache-2.0) |
| apps | Python | Streamlit (Apache-2.0), Plotly (MIT), PyArrow (Apache-2.0) |
| functions | Python | pandas, NumPy (BSD-3), pydantic (MIT) |
| filesql | Python | DuckDB (MIT), PyArrow (Apache-2.0) |
| metadata | Python | OpenMetadata ingestion (Apache-2.0) |
| sysmon, docker-guard | Python | aiohttp (Apache-2.0) |
| directory-sim | Python | FastAPI (MIT), uvicorn (BSD-3), httpx (BSD-3), PyJWT (MIT), cryptography (Apache-2.0 / BSD-3), python-multipart (Apache-2.0) |
| tools | Alpine Linux | OpenSSL (Apache-2.0), jq (MIT), curl, PostgreSQL client (PostgreSQL License) |

## Shipped as files

| Component | Version | License | Where |
|---|---|---|---|
| three.js | 0.170.0 | MIT | Studio's Observatory (`studio/app/static/vendor/three/`, see its `SOURCE.txt` and `LICENSE`) |
| Ace (ace-builds) | 1.36.5 | BSD-3-Clause | Studio's code editor for apps and the SQL editors (Query Studio) (`studio/app/static/vendor/ace/`, see its `VERSION` and `LICENSE`) |
| htmx | 2.0.4 | 0BSD | every Studio page (`studio/app/static/vendor/htmx/`, see its `SOURCE.txt` and `LICENSE`) |
| d3-format | 3.1.0 | ISC | number formats on report charts (`studio/app/static/vendor/d3-format/`, see its `SOURCE.txt` and `LICENSE`) |
| Apache ECharts | 5.6.0 | Apache-2.0 | native report visualizations (`studio/app/static/vendor/echarts/`, see its `SOURCE.txt` and `LICENSE`) |
| Lakekeeper's OPA bridge policies | 0.15.1 (commit 10c251c) | Apache-2.0 | Trino's permission checks (`deploy/opa-policies-lakekeeper.sh`, its licence in `deploy/opa-policies-lakekeeper.LICENSE`); `deploy/opa-policies.sh` changes four of them when it installs them |
| us-atlas, world-atlas (TopoJSON map outlines) | 3.0.1, 2.0.2 | ISC; the underlying US Census and Natural Earth data are public domain | the apps image (`images/apps/geo/`, see its [README](images/apps/geo/README.md)) |

The images' operating system layers (Debian, Ubuntu, Alpine) carry their own packages under their own licenses, some
of them GPL; their sources are those distributions' own source archives.

The LGPL libraries above are used as Python packages, unchanged; anyone can replace them in an image with their own
build.

## Adapted code and text (Microsoft's Fabric tutorials)

The guided tours (`studio/app/tours/`), the tutorial guides ([docs/tutorials/](docs/tutorials/README.md) and
`docs/tutorials/mcp/`) and the agent skill's tutorials (`skills/poldrix/tutorials.md`) follow Microsoft's Fabric
tutorials: their steps, sample data and notebook code, adapted to Poldrix. Each of those files says so at its top.

Code, under the MIT License:

- [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples): Copyright (c) Microsoft Corporation.
- [MicrosoftLearning/mslearn-fabric](https://github.com/MicrosoftLearning/mslearn-fabric): Copyright (c) 2023 Microsoft.

Text, under the Creative Commons Attribution 4.0 International licence (CC BY 4.0,
https://creativecommons.org/licenses/by/4.0/): the Microsoft Fabric documentation on Microsoft Learn
(https://learn.microsoft.com/fabric/, source https://github.com/MicrosoftDocs/fabric-docs), Copyright (c) Microsoft
Corporation. Poldrix's versions are adapted (shortened, reworded, and changed to Poldrix's pages and names); Microsoft
does not endorse them.

The MIT License's terms:

> Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated
> documentation files (the "Software"), to deal in the Software without restriction, including without limitation the
> rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit
> persons to whom the Software is furnished to do so, subject to the following conditions:
>
> The above copyright notice and this permission notice shall be included in all copies or substantial portions of the
> Software.
>
> THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE
> WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
> COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR
> OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

## Sample data

Poldrix ships no sample datasets of its own beyond the few rows below; the tours download theirs when they run.

- **London bike points** (the *Bicycles* sample, `studio/app/samples.py`): 20 bike point names and locations from
  Transport for London's open data, as in Fabric's real-time tutorial. Powered by TfL Open Data.
- **Wide World Importers**: Microsoft's sample company, downloaded from Microsoft's Fabric tutorial storage.
- **Credit card fraud** (the fraud detection tour): the Credit Card Fraud Detection dataset of the Machine Learning
  Group of the Université Libre de Bruxelles, downloaded from Microsoft's Fabric tutorial storage.
- **Bank customer churn** (the data science tour): a public copy on Hugging Face, marked MIT there; its origin isn't
  stated, so use it for trying the tour only.

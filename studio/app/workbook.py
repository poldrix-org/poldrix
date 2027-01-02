"""Open in Excel: a small .xlsx with Power Query queries in it, each loaded to a sheet's table and refreshed when it opens
(docs/excel.md). It holds no data: Excel reads the OData feed (odata.py) as the person, with their token, when it opens.

The queries live in the workbook's DataMashup part ([MS-QDEFF]): a base64 blob in customXml/item1.xml holding a small
package (Formulas/Section1.m, the M code), the permissions, and metadata that tells Excel which table each query fills.
connections.xml, a queryTable and a table on each sheet tie a query to where its rows go.
"""
import base64
import datetime as dt
import io
import re
import struct
import uuid
import zipfile
from dataclasses import dataclass
from xml.sax.saxutils import escape, quoteattr

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PKG_REL = "http://schemas.openxmlformats.org/package/2006/relationships"
CT = "application/vnd.openxmlformats-officedocument.spreadsheetml"
MAX_QUERIES = 50


@dataclass
class Query:
    name: str                    # the query's name in Power Query (and the sheet's, the table's)
    m: str                       # its M expression
    columns: list[str]           # what it gives, for the table's header before the first refresh
    formats: list[str] | None = None    # an Excel number format per column ("" = General): dates arrive as numbers without one


# Excel number formats for the feed's types that arrive as numbers (the add-in uses the same, addin.js FMT)
FORMATS = {"Edm.Date": "yyyy-mm-dd", "Edm.DateTimeOffset": "yyyy-mm-dd hh:mm:ss", "Edm.TimeOfDay": "hh:mm:ss"}


_D3 = re.compile(r"^[-+( ]?(\$)?0?\d*,?(?:\.(\d+))?~?([dfe%])?$")


def number_format(d3: str) -> str:
    """A semantic model's number format (d3: "$,.0f", ".1%", ",.1f") as Excel's ("[$$-409]#,##0", "0.0%", "#,##0.0"); "" when
    it can't be said (".3s"). Dollars carry their locale: a plain "$" is Excel's local currency, £ in a British Excel. The
    add-in makes the same from the feed's annotations (addin.js excelFormat)."""
    m = _D3.match((d3 or "").strip())
    if not m or not (m[1] or m[2] or m[3]) or m[3] == "e":
        return ""
    scale = 0 if m[3] == "d" else int(m[2]) if m[2] else 0
    dec = "." + "0" * min(scale, 10) if scale else ""
    return "0" + dec + "%" if m[3] == "%" else ("[$$-409]" if m[1] else "") + "#,##0" + dec


def m_string(s: str) -> str:
    return '"' + s.replace('"', '""') + '"'


def m_name(s: str) -> str:
    return "#" + m_string(s)


def odata_query(name: str, feed: str, entity_set: str, columns: list[str], types: list[str] | None = None, d3: list[str] | None = None,
                labels: list[str] | None = None) -> Query:
    """A query that reads one entity set of a feed, without the feed's _row key; d3: a model's format per column (number_format);
    labels: a display name per column ("" none: its own name), a header the query renames it to."""
    ren = [(c, h) for c, h in zip(columns, labels or []) if h and h != c]
    m = (f"let\n    Source = OData.Feed({m_string(feed)}, null, [Implementation=\"2.0\"]),\n"
         f"    Data = Source{{[Name={m_string(entity_set)},Signature=\"table\"]}}[Data],\n"
         f"    Rows = Table.RemoveColumns(Data, {{\"_row\"}}, MissingField.Ignore)" +
         (f",\n    Named = Table.RenameColumns(Rows, {{{', '.join(f'{{{m_string(c)}, {m_string(h)}}}' for c, h in ren)}}}, MissingField.Ignore)\nin\n    Named"
          if ren else "\nin\n    Rows"))
    if ren:
        columns = [h or c for c, h in zip(columns, list(labels or []) + [""] * len(columns))]
    if not types:
        return Query(name, m, columns, None)
    return Query(name, m, columns, [number_format((d3 or [])[i] if i < len(d3 or []) else "") or FORMATS.get(t, "") for i, t in enumerate(types)])


def query_names(wanted: list[str]) -> list[str]:
    """Names Power Query, sheets and tables all take: letters, digits and _, at most 31, not like a cell (A1, R1C1), unique."""
    out: list[str] = []
    for w in wanted:
        s = re.sub(r"[^A-Za-z0-9_]", "_", w)[:28] or "Query"
        if not re.match(r"[A-Za-z_]", s) or re.fullmatch(r"(?i)[a-z]{1,3}\d+|r\d*c\d*|r|c", s):
            s = "q_" + s
        n, k = s, 2
        while n.lower() in {o.lower() for o in out}:
            n, k = f"{s}_{k}", k + 1
        out.append(n)
    return out


def _col(i: int) -> str:
    s = ""
    i += 1
    while i:
        i, r = divmod(i - 1, 26)
        s = chr(65 + r) + s
    return s


def _xml(body: str) -> bytes:
    return ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n' + body).encode()


def section(queries: list[Query]) -> str:
    return "section Section1;\r\n" + "".join(f"\r\nshared {m_name(q.name)} = {q.m.replace(chr(10), chr(13) + chr(10))};\r\n" for q in queries)


def _zip(parts: dict[str, bytes]) -> bytes:
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED) as z:
        for n, data in parts.items():
            z.writestr(n, data)
    return b.getvalue()


def _entries(q: Query, now: str) -> str:
    cols = "[" + ",".join('"' + c.replace("\\", "\\\\").replace('"', '\\"') + '"' for c in q.columns) + "]"
    e = [("IsPrivate", "l0"), ("FillEnabled", "l1"), ("FillObjectType", "sTable"), ("FillToDataModelEnabled", "l0"),
         ("BufferNextRefresh", "l1"), ("ResultType", "sTable"), ("NameUpdatedAfterFill", "l0"), ("NavigationStepName", "sNavigation"),
         ("FillTarget", "s" + q.name), ("FilledCompleteResultToWorksheet", "l1"), ("AddedToDataModel", "l0"), ("FillCount", "l0"),
         ("FillErrorCode", "sUnknown"), ("FillErrorCount", "l0"), ("FillLastUpdated", "d" + now), ("FillColumnNames", "s" + cols),
         ("FillStatus", "sWaitingForExcelRefresh"), ("QueryID", "s" + str(uuid.uuid4()))]
    return "".join(f"<Entry Type={quoteattr(t)} Value={quoteattr(v)} />" for t, v in e)


# What Excel itself writes in Config/Package.xml (Power Query's version, and the oldest that may read the package). An
# older Version makes Excel refuse the queries as made by an old Power Query ("compatibility error"), so these are copied
# from a workbook Excel saved, as EPPlus does.
PQ_VERSION, PQ_MIN_VERSION = "2.147.503.0", "2.21.0.0"
EMPTY_ZIP = b"PK\x05\x06" + b"\x00" * 18          # (a zip with nothing in it: the metadata's content part, as Excel writes it)


def mashup(queries: list[Query]) -> bytes:
    """The DataMashup blob [MS-QDEFF 2.2]: little-endian lengths, then the package, permissions, metadata (its XML and an
    empty content zip) and empty permission bindings (one zero byte), which Excel takes as default permissions."""
    package = _zip({
        "[Content_Types].xml": ('<?xml version="1.0" encoding="utf-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                                '<Default Extension="xml" ContentType="text/xml" /><Default Extension="m" ContentType="application/x-ms-m" /></Types>').encode(),
        "Config/Package.xml": (f'<?xml version="1.0" encoding="utf-8"?><Package xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
                               f'xmlns:xsd="http://www.w3.org/2001/XMLSchema"><Version>{PQ_VERSION}</Version><MinVersion>{PQ_MIN_VERSION}</MinVersion>'
                               '<Culture>en-US</Culture></Package>').encode(),
        "Formulas/Section1.m": section(queries).encode(),
    })
    permissions = ('﻿<?xml version="1.0" encoding="utf-8"?><PermissionList xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
                   'xmlns:xsd="http://www.w3.org/2001/XMLSchema"><CanEvaluateFuturePackages>false</CanEvaluateFuturePackages>'
                   '<FirewallEnabled>true</FirewallEnabled><WorkbookGroupType xsi:nil="true" /></PermissionList>').encode()
    now = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.0000000Z")
    items = ('<Item><ItemLocation><ItemType>AllFormulas</ItemType><ItemPath /></ItemLocation>'
             '<StableEntries><Entry Type="Relationships" Value="sAAAAAA==" /></StableEntries></Item>')
    for q in queries:
        path = "Section1/" + escape(q.name)
        items += (f"<Item><ItemLocation><ItemType>Formula</ItemType><ItemPath>{path}</ItemPath></ItemLocation><StableEntries>{_entries(q, now)}</StableEntries></Item>"
                  f"<Item><ItemLocation><ItemType>Formula</ItemType><ItemPath>{path}/Source</ItemPath></ItemLocation><StableEntries /></Item>")
    meta_xml = ('﻿<?xml version="1.0" encoding="utf-8"?><LocalPackageMetadataFile xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
                f'xmlns:xsd="http://www.w3.org/2001/XMLSchema"><Items>{items}</Items></LocalPackageMetadataFile>').encode()
    metadata = struct.pack("<II", 0, len(meta_xml)) + meta_xml + struct.pack("<I", len(EMPTY_ZIP)) + EMPTY_ZIP
    out = struct.pack("<I", 0)
    for part in (package, permissions, metadata, b"\x00"):
        out += struct.pack("<I", len(part)) + part
    return out


def read_mashup(blob: bytes) -> dict:
    """The parts of a DataMashup blob (for tests, and to look at one Excel made)."""
    ver, = struct.unpack_from("<I", blob, 0)
    pos, parts = 4, []
    for _ in range(4):
        n, = struct.unpack_from("<I", blob, pos)
        parts.append(blob[pos + 4:pos + 4 + n])
        pos += 4 + n
    package, permissions, metadata, bindings = parts
    _, n = struct.unpack_from("<II", metadata, 0)
    with zipfile.ZipFile(io.BytesIO(package)) as z:
        files = {i: z.read(i) for i in z.namelist()}
    return {"version": ver, "files": files, "permissions": permissions, "metadata": metadata[8:8 + n], "bindings": bindings, "rest": blob[pos:]}


def build(queries: list[Query], title: str = "") -> bytes:
    """The workbook: a sheet per query, each with a table its query fills when the workbook opens."""
    if not queries or len(queries) > MAX_QUERIES:
        raise ValueError(f"a workbook has 1 to {MAX_QUERIES} queries")
    names = query_names([q.name for q in queries])
    queries = [Query(n, q.m, q.columns or ["Column1"], q.formats) for n, q in zip(names, queries)]
    # a format per column: a cell style (the column's, so the rows Excel adds take it) and a differential format (the table
    # column's data format), as Excel keeps a loaded query's date columns; queryTable applyNumberFormats="0" keeps them
    fmts = sorted({f for q in queries for f in (q.formats or []) if f})
    xf = {f: i for i, f in enumerate(fmts, 1)}             # cellXfs index (0 is General)
    dxf = {f: i for i, f in enumerate(fmts)}               # dxfs index
    p: dict[str, bytes] = {}
    ct = ['<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>',
          '<Default Extension="xml" ContentType="application/xml"/>',
          f'<Override PartName="/xl/workbook.xml" ContentType="{CT}.sheet.main+xml"/>',
          f'<Override PartName="/xl/styles.xml" ContentType="{CT}.styles+xml"/>',
          f'<Override PartName="/xl/connections.xml" ContentType="{CT}.connections+xml"/>',
          '<Override PartName="/customXml/itemProps1.xml" ContentType="application/vnd.openxmlformats-officedocument.customXmlProperties+xml"/>',
          '<Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-package.core-properties+xml"/>']
    wb_rels, sheets, defined, conns = [], [], [], []
    for i, q in enumerate(queries, 1):
        cols = q.columns
        qf = (q.formats or []) + [""] * len(cols)
        widths = "".join(f'<col min="{j}" max="{j}" width="{20 if "h" in qf[j - 1] else 12}" style="{xf[qf[j - 1]]}" customWidth="1"/>'
                         for j in range(1, len(cols) + 1) if qf[j - 1])
        ref = f"A1:{_col(len(cols) - 1)}2"
        header = "".join(f'<c r="{_col(j)}1" t="inlineStr"><is><t>{escape(c)}</t></is></c>' for j, c in enumerate(cols))
        p[f"xl/worksheets/sheet{i}.xml"] = _xml(
            f'<worksheet xmlns="{MAIN}" xmlns:r="{REL}"><dimension ref="{ref}"/><sheetViews><sheetView workbookViewId="0"{" tabSelected=\"1\"" if i == 1 else ""}/></sheetViews>'
            f'<sheetFormatPr defaultRowHeight="15"/>{f"<cols>{widths}</cols>" if widths else ""}<sheetData><row r="1">{header}</row></sheetData>'
            f'<pageMargins left="0.7" right="0.7" top="0.75" bottom="0.75" header="0.3" footer="0.3"/><tableParts count="1"><tablePart r:id="rId1"/></tableParts></worksheet>')
        p[f"xl/worksheets/_rels/sheet{i}.xml.rels"] = _xml(
            f'<Relationships xmlns="{PKG_REL}"><Relationship Id="rId1" Type="{REL}/table" Target="../tables/table{i}.xml"/></Relationships>')
        tcols = "".join(f'<tableColumn id="{j}" uniqueName="{j}" name={quoteattr(c)} queryTableFieldId="{j}"'
                        + (f' dataDxfId="{dxf[qf[j - 1]]}"' if qf[j - 1] else "") + "/>" for j, c in enumerate(cols, 1))
        p[f"xl/tables/table{i}.xml"] = _xml(
            f'<table xmlns="{MAIN}" id="{i}" name="{q.name}" displayName="{q.name}" ref="{ref}" tableType="queryTable" totalsRowShown="0">'
            f'<autoFilter ref="{ref}"/><tableColumns count="{len(cols)}">{tcols}</tableColumns>'
            '<tableStyleInfo name="TableStyleMedium2" showFirstColumn="0" showLastColumn="0" showRowStripes="1" showColumnStripes="0"/></table>')
        p[f"xl/tables/_rels/table{i}.xml.rels"] = _xml(
            f'<Relationships xmlns="{PKG_REL}"><Relationship Id="rId1" Type="{REL}/queryTable" Target="../queryTables/queryTable{i}.xml"/></Relationships>')
        fields = "".join(f'<queryTableField id="{j}" name={quoteattr(c)} tableColumnId="{j}"/>' for j, c in enumerate(cols, 1))
        p[f"xl/queryTables/queryTable{i}.xml"] = _xml(
            f'<queryTable xmlns="{MAIN}" name="ExternalData_{i}" connectionId="{i}" autoFormatId="16" applyNumberFormats="0" applyBorderFormats="0" '
            f'applyFontFormats="0" applyPatternFormats="0" applyAlignmentFormats="0" applyWidthHeightFormats="0" refreshOnLoad="1">'
            f'<queryTableRefresh nextId="{len(cols) + 1}"><queryTableFields count="{len(cols)}">{fields}</queryTableFields></queryTableRefresh></queryTable>')
        ct += [f'<Override PartName="/xl/worksheets/sheet{i}.xml" ContentType="{CT}.worksheet+xml"/>',
               f'<Override PartName="/xl/tables/table{i}.xml" ContentType="{CT}.table+xml"/>',
               f'<Override PartName="/xl/queryTables/queryTable{i}.xml" ContentType="{CT}.queryTable+xml"/>']
        wb_rels.append(f'<Relationship Id="rId{i}" Type="{REL}/worksheet" Target="worksheets/sheet{i}.xml"/>')
        sheets.append(f'<sheet name="{q.name}" sheetId="{i}" r:id="rId{i}"/>')
        defined.append(f'<definedName name="ExternalData_{i}" localSheetId="{i - 1}" hidden="1">{q.name}!{_abs(ref)}</definedName>')
        conns.append(f'<connection id="{i}" keepAlive="1" name={quoteattr("Query - " + q.name)} description={quoteattr(f"Connection to the '{q.name}' query in the workbook.")} '
                     f'type="5" refreshedVersion="8" background="1" saveData="1" refreshOnLoad="1">'
                     f'<dbPr connection={quoteattr(f"Provider=Microsoft.Mashup.OleDb.1;Data Source=$Workbook$;Location={q.name};Extended Properties=" + chr(34) * 2)} '
                     f'command={quoteattr(f"SELECT * FROM [{q.name}]")}/></connection>')
    n = len(queries)
    wb_rels += [f'<Relationship Id="rId{n + 1}" Type="{REL}/styles" Target="styles.xml"/>',
                f'<Relationship Id="rId{n + 2}" Type="{REL}/connections" Target="connections.xml"/>',
                f'<Relationship Id="rId{n + 3}" Type="{REL}/customXml" Target="../customXml/item1.xml"/>']
    p["xl/workbook.xml"] = _xml(f'<workbook xmlns="{MAIN}" xmlns:r="{REL}"><bookViews><workbookView/></bookViews><sheets>{"".join(sheets)}</sheets>'
                                f'<definedNames>{"".join(defined)}</definedNames><calcPr calcId="191029"/></workbook>')
    p["xl/_rels/workbook.xml.rels"] = _xml(f'<Relationships xmlns="{PKG_REL}">{"".join(wb_rels)}</Relationships>')
    p["xl/connections.xml"] = _xml(f'<connections xmlns="{MAIN}">{"".join(conns)}</connections>')
    numfmts = "".join(f'<numFmt numFmtId="{163 + i}" formatCode={quoteattr(f)}/>' for f, i in xf.items())
    p["xl/styles.xml"] = _xml(
        f'<styleSheet xmlns="{MAIN}">' + (f'<numFmts count="{len(fmts)}">{numfmts}</numFmts>' if fmts else "") + '<fonts count="1"><font><sz val="11"/><name val="Calibri"/><family val="2"/></font></fonts>'
        '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>'
        '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        f'<cellXfs count="{1 + len(fmts)}"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
        + "".join(f'<xf numFmtId="{163 + i}" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>' for f, i in xf.items()) + '</cellXfs>'
        '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
        + (f'<dxfs count="{len(fmts)}">' + "".join(f'<dxf><numFmt numFmtId="{163 + xf[f]}" formatCode={quoteattr(f)}/></dxf>' for f in fmts) + '</dxfs>' if fmts else "")
        + '</styleSheet>')
    carrier = ('﻿<?xml version="1.0" encoding="utf-16"?><DataMashup xmlns="http://schemas.microsoft.com/DataMashup">'
               + base64.b64encode(mashup(queries)).decode() + "</DataMashup>")
    p["customXml/item1.xml"] = carrier.encode("utf-16-le")
    p["customXml/itemProps1.xml"] = _xml(
        f'<ds:datastoreItem ds:itemID="{{{str(uuid.uuid4()).upper()}}}" xmlns:ds="http://schemas.openxmlformats.org/officeDocument/2006/customXml"><ds:schemaRefs/></ds:datastoreItem>')
    p["customXml/_rels/item1.xml.rels"] = _xml(
        f'<Relationships xmlns="{PKG_REL}"><Relationship Id="rId1" Type="{REL}/customXmlProps" Target="itemProps1.xml"/></Relationships>')
    now = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    p["docProps/core.xml"] = _xml(
        '<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" xmlns:dc="http://purl.org/dc/elements/1.1/" '
        'xmlns:dcterms="http://purl.org/dc/terms/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
        f'<dc:title>{escape(title)}</dc:title><dc:creator>Poldrix</dc:creator>'
        f'<dcterms:created xsi:type="dcterms:W3CDTF">{now}</dcterms:created></cp:coreProperties>')
    p["_rels/.rels"] = _xml(
        f'<Relationships xmlns="{PKG_REL}"><Relationship Id="rId1" Type="{REL}/officeDocument" Target="xl/workbook.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/></Relationships>')
    p["[Content_Types].xml"] = _xml(f'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">{"".join(ct)}</Types>')
    order = ["[Content_Types].xml", "_rels/.rels"] + sorted(k for k in p if k not in ("[Content_Types].xml", "_rels/.rels"))
    return _zip({k: p[k] for k in order})


def _abs(ref: str) -> str:
    a, b = ref.split(":")
    sp = lambda c: re.sub(r"(?<![A-Z])([A-Z]+)(\d+)", r"$\1$\2", c)          # noqa: E731
    return f"{sp(a)}:{sp(b)}"

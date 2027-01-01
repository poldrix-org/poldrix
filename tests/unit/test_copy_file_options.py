"""The Copy step's file options: what Studio accepts, and how the run reads compressed and messy files
(images/pipelines/poldrix_pipelines/fileoptions.py) with the DuckDB it uses."""
import gzip
import importlib.util
import json
import zipfile

import duckdb
import pytest
from app import pipelines as pl
from app.services import ApiError
from support import repo_path, runner_functions

spec = importlib.util.spec_from_file_location("fileoptions", repo_path("images/pipelines/poldrix_pipelines/fileoptions.py"))
fo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fo)


def read(path, name="x.csv", tmp=None, **opts):
    files, inner = fo.unpacked(str(path), name, str(tmp or path.parent), opts.get("file", ""))
    args, prm = fo.csv_args(fo.topped(files, opts), files[0], inner)
    rel = duckdb.sql(f"select * from read_csv($p, {args}{', all_varchar = true' if opts.get('all_text') else ''})", params={**prm, "p": files})
    return rel.columns, rel.fetchall()


def test_a_catalog_with_its_names_on_a_comment_line(tmp_path):
    f = tmp_path / "satcat.tsv"
    f.write_text("#JCAT\tName\tMass\n# Updated 2026 Dec 31\nS1\tSputnik\t83.6\nS2\tVanguard\t-\n")
    assert read(f, "satcat.tsv", comment="#", null="-") == (["JCAT", "Name", "Mass"], [("S1", "Sputnik", 83.6), ("S2", "Vanguard", None)])


def test_no_row_is_lost_whatever_is_skipped(tmp_path):
    """(DuckDB loses rows when lines are skipped in a file with comments: one of GCAT's 69,999 objects)"""
    import itertools
    f = tmp_path / "x.csv"
    for junk, before, named, after, rows in itertools.product(range(3), range(3), ("comment", "line", "none"), range(3), (1, 2, 5)):
        names = {"comment": ["#a,b"], "line": ["a,b"], "none": []}[named]
        if named == "comment" and before:                  # (names are on the first line after what's skipped)
            continue
        lines = ["junk"] * junk + ["# note"] * before + names + ["# note"] * after + [f"x{i},{i}" for i in range(rows)]
        for text in (False, True):
            f.write_text("\n".join(lines) + "\n")
            _, got = read(f, comment="#", skip_rows=junk, header=named != "none", all_text=text)
            assert [str(r[1]) for r in got] == [str(i) for i in range(rows)], (lines, text)


def test_skipped_lines_no_names_and_text(tmp_path):
    f = tmp_path / "x.csv"
    f.write_text("made by hand\n\na|b\n01|NA\n2|x\n")
    assert read(f, delimiter="|", skip_rows=2, null=["NA", "-"], all_text=True) == (["a", "b"], [("01", None), ("2", "x")])
    f.write_bytes("junk\n#x;y\n1;caf\u00e9\n".encode("utf-16"))
    assert read(f, delimiter=";", comment="#", skip_rows=1, encoding="utf-16") == (["x", "y"], [(1, "caf\u00e9")])
    f.write_bytes("1;caf\u00e9\n".encode("latin-1"))
    assert read(f, delimiter=";", header=False, encoding="latin-1")[1] == [(1, "caf\u00e9")]


def test_plain_files_read_as_before(tmp_path):
    f = tmp_path / "x.csv"
    f.write_text("id,name\n1,a\n")
    assert fo.unpacked(str(f), "x.csv", str(tmp_path)) == ([str(f)], "x.csv")
    assert fo.csv_args({}, str(f), "x.csv") == ("delim = $d, header = true", {"d": ","})
    assert fo.csv_args({}, str(f), "x.tsv")[1] == {"d": "\t"}


def test_gz_and_zip(tmp_path):
    g = tmp_path / "x"
    g.write_bytes(gzip.compress(b"id,name\n1,a\n"))
    assert read(g, "x.csv.gz")[1] == [(1, "a")]
    g.write_bytes(gzip.compress(b"id,name\n1,a\n" * 50)[:-20])
    with pytest.raises(fo.Problem, match="cut off"):
        fo.unpacked(str(g), "x.csv.gz", str(tmp_path))
    z = tmp_path / "z"
    with zipfile.ZipFile(z, "w") as f:
        f.writestr("2025/jan.csv", "id,name\n1,a\n")
        f.writestr("readme.html", "x")
    assert read(z, "z.zip")[1] == [(1, "a")]
    with zipfile.ZipFile(z, "a") as f:
        f.writestr("2025/feb.csv", "id,name\n2,b\n")
    with pytest.raises(fo.Problem, match="2 data files.*2025/jan.csv"):
        fo.unpacked(str(z), "z.zip", str(tmp_path))
    assert sorted(read(z, "z.zip", file="*.csv")[1]) == [(1, "a"), (2, "b")]
    assert read(z, "z.zip", file="JAN.csv")[1] == [(1, "a")]
    with pytest.raises(fo.Problem, match="no file mar.csv"):
        fo.unpacked(str(z), "z.zip", str(tmp_path), "mar.csv")
    with zipfile.ZipFile(z, "w") as f:                                 # (an Excel workbook is a zip)
        f.writestr("[Content_Types].xml", "x")
    assert fo.unpacked(str(z), "book.xlsx", str(tmp_path)) == ([str(z)], "book.xlsx")


def test_leading_zeros_are_found_with_the_same_options(tmp_path):
    f = tmp_path / "x.csv"
    f.write_text("#code|n\n007|1\n010|2\n")
    args, prm = fo.csv_args({"delimiter": "|", "comment": "#"}, str(f), "x.csv")
    ns = runner_functions(["_padded_sql", "_sql_q"], {"NUMBERS": ("BIGINT", "INTEGER", "DOUBLE"), "AS_NUMBER": {}, "_col": str.lower})
    nums, sql = ns["_padded_sql"](["code", "n"], ["VARCHAR", "BIGINT"], None, args)
    assert dict(zip(nums, duckdb.execute(sql, {**prm, "p": [str(f)]}).fetchall()[0])) == {"code": True, "n": False}


def check(**s):
    s = {"kind": "copy", "lakehouse": "lh", "source_url": "https://x.org/a.zip", "target": "bronze_x.a", **s}
    pl._normalize(s, "Step 1")
    pl._check_copy_options("p", s, [])
    return s


def test_what_studio_accepts():
    got = check(file_options={"delimiter": "tab", "comment": "#", "skip_rows": 1, "null": ["-", "NA"], "file": "*.csv"}, headers={"User-Agent": "us"})
    assert json.loads(got["file_options"])["null"] == ["-", "NA"] and got["headers"] == '{"User-Agent": "us"}'
    sent = pl._launch_step(got, "c")
    assert sent["file_options"] == got["file_options"] and sent["headers"] == got["headers"]
    assert check(file_options={})["file_options"] == ""
    for bad, said in (({"delim": ","}, "no file option delim"), ({"delimiter": "||"}, "one character"), ({"skip_rows": -1}, "number of lines"),
                      ({"skip_rows": True}, "number of lines"), ({"all_text": "yes"}, "true or false"), ({"encoding": "ebcdic"}, "encoding"),
                      ({"null": [1]}, "null is"), ("[1]", "JSON object")):
        with pytest.raises(ApiError, match=said):
            check(file_options=bad)
    with pytest.raises(ApiError, match="loaded into a table"):
        check(file_options={"comment": "#"}, target="Files/raw")
    for h in ("Authorization", "X-Api-Key", "Cookie"):
        with pytest.raises(ApiError, match="credential"):
            check(headers={h: "x"})
    with pytest.raises(ApiError, match="JSON object of texts"):
        check(headers={"A": "b\r\nC: d"})

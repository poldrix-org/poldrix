# SPDX-License-Identifier: AGPL-3.0-only
"""How a Copy step reads files that aren't plain CSV: the step's file_options (a JSON object, checked by Studio:
pipelines.py, _check_file_options), and compressed files (.gz, .zip), unpacked to disk before they're read."""
import fnmatch
import gzip
import json
import os
import shutil
import zipfile

DATA = (".csv", ".tsv", ".txt", ".dat", ".json", ".jsonl", ".ndjson", ".parquet", ".xlsx")
CHUNK = 4 * 1024 * 1024
SPARE = 1024 ** 3                 # disk left free when unpacking


class Problem(Exception):
    """What's wrong with the file or the options, in words for the run's log."""


def options(text: str) -> dict:
    return json.loads(text) if (text or "").strip() else {}


def unpacked(path: str, name: str, tmp: str, pick: str = "") -> tuple[list[str], str]:
    """(the files to read, the name that tells their kind). A .gz or .zip is unpacked beside it; of a zip, the one data
    file in it, or those `pick` (a name or wildcard) matches. An Excel workbook is a zip too: left as it is."""
    with open(path, "rb") as f:
        magic = f.read(4)
    if magic[:2] == b"\x1f\x8b":
        out = os.path.join(tmp, "unpacked")
        try:
            with gzip.open(path, "rb") as src:
                _save(src, out, tmp)
        except (EOFError, gzip.BadGzipFile) as e:
            raise Problem(f"the .gz file is damaged or cut off ({e})") from None
        return [out], name[:-3] if name.lower().endswith(".gz") else name
    if magic != b"PK\x03\x04":
        return [path], name
    try:
        z = zipfile.ZipFile(path)
    except zipfile.BadZipFile as e:
        raise Problem(f"the .zip file is damaged or cut off ({e})") from None
    with z:
        names = [i for i in z.infolist() if not i.is_dir() and not i.filename.startswith("__MACOSX/")]
        if any(i.filename == "[Content_Types].xml" for i in names):
            return [path], name
        if pick:
            low = pick.lower()
            found = [i for i in names if fnmatch.fnmatchcase(i.filename.lower(), low)
                     or fnmatch.fnmatchcase(i.filename.rsplit("/", 1)[-1].lower(), low)]
        else:
            found = [i for i in names if i.filename.lower().endswith(DATA)]
        listed = ", ".join(i.filename for i in names[:12]) + (", …" if len(names) > 12 else "")
        if not found:
            raise Problem(f"no {'file ' + pick if pick else 'data file'} in the .zip; it holds {listed or 'nothing'}")
        if len(found) > 1 and not pick:
            raise Problem(f"the .zip holds {len(found)} data files: say which (file: a name, or a wildcard for several "
                          f"with the same columns); it holds {listed}")
        kinds = {os.path.splitext(i.filename.lower())[1] for i in found}
        if len(kinds) > 1:
            raise Problem(f"{pick} matches files of different kinds ({', '.join(sorted(kinds))}) in the .zip")
        if len(found) > 1 and kinds & {".json", ".jsonl", ".ndjson", ".xlsx"}:
            raise Problem(f"{pick} matches {len(found)} files: several at once work for CSV and Parquet")
        if any(i.flag_bits & 1 for i in found):
            raise Problem("the .zip is protected with a password")
        out = []
        for k, i in enumerate(sorted(found, key=lambda i: i.filename)):
            out.append(os.path.join(tmp, f"unpacked-{k}"))
            try:
                with z.open(i) as src:
                    _save(src, out[-1], tmp)
            except (zipfile.BadZipFile, EOFError, NotImplementedError) as e:
                raise Problem(f"{i.filename} in the .zip can't be read ({e})") from None
        return out, found[0].filename


def _save(src, path: str, tmp: str) -> None:
    with open(path, "wb") as f:
        while part := src.read(CHUNK):
            if shutil.disk_usage(tmp).free < SPARE:
                raise Problem("not enough disk space to unpack the file")
            f.write(part)


def _first_line(path: str, encoding: str) -> str:
    with open(path, encoding=encoding or "utf-8", errors="replace", newline=None) as f:
        return f.readline(1_000_000).rstrip("\r\n").removeprefix("\ufeff")


def topped(files: list[str], opts: dict) -> dict:
    """The options once the files' first lines are off, when there are comment lines too. DuckDB takes comment lines out
    first and then counts the lines to skip, so together they cost a data row, without a word: then the lines go here."""
    skip = int(opts.get("skip_rows") or 0)
    if not (skip and opts.get("comment")):
        return opts
    wide = opts.get("encoding") == "utf-16"                    # (its lines aren't ended by one byte: written again as UTF-8)
    for path in files:
        how = {"encoding": "utf-16", "newline": ""} if wide else {"mode": "rb"}
        with open(path, **how) as src, open(path + ".top", **({"mode": "w", "encoding": "utf-8", "newline": ""} if wide else {"mode": "wb"})) as out:
            for _ in range(skip):
                src.readline()
            shutil.copyfileobj(src, out, CHUNK)
        os.replace(path + ".top", path)
    return {k: v for k, v in opts.items() if k != "skip_rows"} | ({"encoding": "utf-8"} if wide else {})


def csv_args(opts: dict, path: str, name: str) -> tuple[str, dict]:
    """read_csv's arguments for the options (", key = $param" …) and their values. The first line gives the column
    names, also when it starts with the comment character (#id<tab>name, as astronomy catalogs write it). Of files that went through topped()."""
    mark = opts.get("comment") or ""
    d = opts.get("delimiter") or ("\t" if name.lower().endswith(".tsv") else ",")
    d = {"tab": "\t", "\\t": "\t"}.get(d, d)
    args, prm = ["delim = $d"], {"d": d}

    def add(key, arg, value):
        args.append(f"{arg} = ${key}")
        prm[key] = value
    skip = int(opts.get("skip_rows") or 0)
    header = opts.get("header", True)
    if header and mark:
        first = _first_line(path, opts.get("encoding") or "")
        if first.startswith(mark) and d in first:
            names, seen = [], set()
            for n in first[len(mark):].split(d):
                n = n.strip().strip(opts.get("quote") or '"') or "col"
                k, base = 2, n
                while n.lower() in seen:
                    n, k = f"{base}_{k}", k + 1
                seen.add(n.lower())
                names.append(n)
            header = False
            add("names", "names", names)
    args.append(f"header = {'true' if header else 'false'}")
    if skip:
        args.append(f"skip = {skip}")
    if mark:
        add("c", "comment", mark)
    if "quote" in opts:
        add("q", "quote", opts["quote"])
    if opts.get("null"):
        add("n", "nullstr", ["", *([opts["null"]] if isinstance(opts["null"], str) else opts["null"])])
    if opts.get("encoding"):
        add("e", "encoding", opts["encoding"])
    return ", ".join(args), prm

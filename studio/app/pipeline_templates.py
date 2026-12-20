"""Pipeline templates: {{ … }} in step fields, filled in by the run just before each step.

Context: the pipeline's parameters (this run's values, else the defaults), built-ins (run_date,
run_time, run_datetime, pipeline, trigger, workspace, run_id; trigger_file and trigger_files (trigger_event and trigger_events) when
files arriving started it), `steps.<name>.<output>` of steps
that ran before, `vars.<name>` (Set variable steps), `item` and `index` (inside a For each) and
`secret('<connection>')` (a secret connection's value; Web steps only). Sandboxed Jinja,
unknown names fail. Filters: `| sql` (a quoted SQL string literal), `| json`.

This one file serves both sides: Studio checks templates with it when a pipeline is saved (with stand-ins for what
only exists at run time), and the pipelines image gets it as poldrix_pipelines/templates.py at build time (its
Dockerfile copies it from the `studio-app` build context: .github/workflows/images.yml, scripts/build-on-host.sh).
"""
import json

import sys
import time

from jinja2 import StrictUndefined, TemplateError, meta, nodes
from jinja2.sandbox import ImmutableSandboxedEnvironment, SandboxedEnvironment, SecurityError

BUILTINS = ("run_date", "run_time", "run_datetime", "pipeline", "trigger", "workspace", "run_id",
            "trigger_file", "trigger_files", "trigger_event", "trigger_events")
RUNTIME = ("steps", "vars", "item", "index", "secret", "library")
TEMPLATED = ("sql", "source_url", "subject", "body", "headers", "value", "items", "condition")   # + notebook parameter values


class TemplateProblem(ValueError):
    pass


LONGEST = 10_000_000          # characters (or items) a `*` may make: a template can't fill the memory of what renders it


class _Env(ImmutableSandboxedEnvironment):
    """Immutable: a template can't change what it's given (`library.update({'k': secret('api')})` in one step would
    otherwise hand a secret to a later step that never calls secret(), past the check of where secrets may go).
    `row.items`, `row.keys`, `row.values` …: a dict's own key wins over its method of that name
    (a lookup column called `items` would otherwise render as "<built-in method items …>")."""
    intercepted_binops = frozenset({"*", "**"})

    def getattr(self, obj, attribute):
        if isinstance(obj, dict) and attribute in obj:
            return obj[attribute]
        return super().getattr(obj, attribute)

    def call_binop(self, context, operator, left, right):
        if operator == "**" and isinstance(right, (int, float)) and abs(right) > 100:
            raise SecurityError("a power above 100 isn't allowed in a template")
        if operator == "*":
            for seq, n in ((left, right), (right, left)):
                if isinstance(seq, (str, bytes, list, tuple)) and isinstance(n, int) and len(seq) * n > LONGEST:
                    raise SecurityError(f"a template can't make more than {LONGEST:,} characters or items")
        return super().call_binop(context, operator, left, right)


def env() -> SandboxedEnvironment:
    e = _Env(undefined=StrictUndefined, autoescape=False, keep_trailing_newline=True)
    e.filters["sql"] = lambda v: "NULL" if v is None else "'" + str(v).replace("'", "''") + "'"
    e.filters["json"] = lambda v: json.dumps(v, default=str)
    return e


_ENV = env()


def has_template(text) -> bool:
    return isinstance(text, str) and ("{{" in text or "{%" in text)


def names(text: str) -> set[str]:
    """The top-level names a template uses."""
    try:
        return meta.find_undeclared_variables(_ENV.parse(text))
    except TemplateError as e:
        raise TemplateProblem(str(e))


def secrets_used(text: str) -> set[str]:
    """Connection names given to secret('…') as literals (only literals are allowed)."""
    out = set()
    try:
        tree = _ENV.parse(text)
    except TemplateError as e:
        raise TemplateProblem(str(e))
    for call in tree.find_all(nodes.Call):
        if isinstance(call.node, nodes.Name) and call.node.name == "secret":
            if len(call.args) != 1 or not isinstance(call.args[0], nodes.Const) or not isinstance(call.args[0].value, str):
                raise TemplateProblem("secret('<connection name>') takes the connection's name as text")
            out.add(call.args[0].value)
    return out


def render(text, ctx: dict, where: str = "", seconds: float | None = None) -> str:
    """seconds: at most this long (Studio's check when a pipeline is saved: it renders in Studio's own process)."""
    if not has_template(text):
        return text
    try:
        if seconds is None:
            return _ENV.from_string(text).render(ctx)
        return _within(seconds, lambda: _ENV.from_string(text).render(ctx))
    except TemplateError as e:
        raise TemplateProblem(f"{where + ': ' if where else ''}{e}")


def _within(seconds: float, fn):
    """fn(), stopped once it has run longer than `seconds` (a template's loops are Python lines: they're counted)."""
    end = time.monotonic() + seconds
    old = sys.gettrace()

    def tick(frame, event, arg):
        if time.monotonic() > end:
            raise TemplateProblem(f"filling it in took longer than {seconds:g} s")
        return tick
    sys.settrace(tick)
    try:
        return fn()
    finally:
        sys.settrace(old)


def evaluate(expr: str, ctx: dict, where: str = ""):
    """An expression's value (If conditions, ForEach items): `{{ x }}` or a bare `x`."""
    e = expr.strip()
    if e.startswith("{{") and e.endswith("}}"):
        e = e[2:-2]
    try:
        return _ENV.compile_expression(e, undefined_to_none=False)(**ctx)
    except TemplateError as ex:
        raise TemplateProblem(f"{where + ': ' if where else ''}{ex}")


def render_step(step: dict, ctx: dict, label: str, seconds: float | None = None) -> dict:
    """A copy of the step with every templated field filled in (notebook parameter values too); seconds: as render()."""
    out = dict(step)
    for k in TEMPLATED:
        if k in ("items", "condition"):           # evaluated, not rendered (ForEach / If)
            continue
        if has_template(out.get(k)):
            out[k] = render(out[k], ctx, f"{label}, {k}", seconds)
    if out.get("parameters"):
        prm = json.loads(out["parameters"]) if isinstance(out["parameters"], str) else out["parameters"]
        out["parameters"] = json.dumps({k: render(v, ctx, f"{label}, parameter {k}", seconds) if isinstance(v, str) else v
                                        for k, v in prm.items()})
    return out


class Anything:
    """A stand-in for run-time values when checking a template at save time."""
    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return Anything()

    def __getitem__(self, key):
        return Anything()

    def __iter__(self):
        return iter([Anything()])

    def __call__(self, *a, **k):
        return Anything()

    def __str__(self):
        return "1"

    def __int__(self):
        return 1

    def __float__(self):
        return 1.0

    def __bool__(self):
        return True

    def __len__(self):
        return 1

    def __eq__(self, other):
        return True

    def __hash__(self):
        return 0

    def __lt__(self, other):
        return False

    __gt__ = __le__ = __ge__ = __lt__

    def __add__(self, other):
        return self

    __radd__ = __sub__ = __rsub__ = __mul__ = __rmul__ = __truediv__ = __mod__ = __add__


def check_context(params: dict) -> dict:
    """What a save-time check renders with: parameters and built-ins as samples, run-time names as stand-ins."""
    ctx = {b: "x" for b in BUILTINS}
    ctx.update({"run_date": "2026-01-01", "run_time": "00:00:00", "run_datetime": "2026-01-01T00:00:00",
                "trigger_file": "Files/x.csv", "trigger_files": ["Files/x.csv"], "trigger_event": Anything(), "trigger_events": [Anything()]})
    ctx.update(params)
    ctx.update({"steps": Anything(), "vars": Anything(), "item": Anything(), "index": 1, "secret": lambda name: "secret", "library": Anything()})
    return ctx

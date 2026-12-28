"""Compare the tables of the README and docs/ with the source code.

Uses only the standard library. It reads the source as text and as an AST and
imports none of it.
"""
import ast
import json
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "hivemind_http_protocol" / "__init__.py").read_text()
TREE = ast.parse(SOURCE)
DOCS = {p.name: p.read_text() for p in [ROOT / "README.md", *(ROOT / "docs").glob("*.md")]}
CONSTANTS = {n.targets[0].id: n.value.value for n in TREE.body
             if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant)}
# defaults that are not a literal in the source
COMPUTED = {
    "f'{xdg_data_home()}/hivemind'": "`<XDG data folder>/hivemind`",
    "gethostname()": "host name",
}
# keys that the code gives no default to in the expression that reads them
UNSET = {"session_redis_url": "none", "redis_url": "none",
         "session_prefix": "`hivemind-http`"}

errors = []


def check(what, documented, actual):
    if documented != actual:
        errors.append(f"{what}\n  docs: {documented}\n  code: {actual}")
    else:
        print(f"ok: {what} ({len(actual)} items)")


def rows(page, header):
    """The cells of each row of the table whose header starts with ``header``."""
    lines = DOCS[page].splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith(header))
    out = []
    for line in lines[start + 2:]:
        if not line.startswith("|"):
            break
        out.append([cell.strip() for cell in line.strip("|").split("|")])
    return out


def function(name, cls=None):
    scope = TREE if cls is None else next(
        n for n in TREE.body if isinstance(n, ast.ClassDef) and n.name == cls)
    return next(n for n in ast.walk(scope)
                if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name)


def calls(node, text):
    return [n for n in ast.walk(node) if isinstance(n, ast.Call) and ast.unparse(n.func) == text]


def shown(node):
    """The default as the README writes it."""
    if isinstance(node, ast.Name) and node.id in CONSTANTS:
        value = CONSTANTS[node.id]
    elif isinstance(node, ast.Constant):
        value = node.value
    else:
        return COMPUTED.get(ast.unparse(node), ast.unparse(node))
    if isinstance(value, bool):
        value = str(value).lower()
    elif isinstance(value, float):
        value = int(value)
    return f"`{value}`"


def config_keys():
    """key -> [default, environment variables], from run() and the session setup."""
    keys = {}
    for name, cls in (("run", "HiveMindHttpProtocol"),
                      ("configure_session_state", "HiveMindHttpHandler")):
        func = function(name, cls)
        gets = calls(func, "self.config.get") + calls(func, "config.get")
        for call in gets:
            key = call.args[0].value
            default = shown(call.args[1]) if len(call.args) > 1 else None
            keys.setdefault(key, [default, []])
        for node in ast.walk(func):
            if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
                read = [c for v in node.values for c in calls(v, "config.get") + calls(v, "self.config.get")]
                if not read:
                    continue
                key = read[0].args[0].value
                env = [f"`{c.args[0].value}`" for v in node.values for c in calls(v, "os.environ.get")]
                last = node.values[-1]
                for c in read:
                    keys[c.args[0].value] = [None, []]
                keys[key][1] = env
                is_source = calls(last, "os.environ.get") or calls(last, "config.get") \
                    or calls(last, "_redis_url_from_config")
                if not is_source and ast.unparse(last) != "''":
                    keys[key][0] = shown(last)
        for call in calls(func, "_as_int"):
            keys[call.args[0].args[0].value] = [shown(call.args[1]), []]
    return {k: [d if d is not None else UNSET.get(k, "?"), ", ".join(e)]
            for k, (d, e) in keys.items()}


check("README config keys, defaults and environment variables",
      {r[0].strip("`"): [r[1], r[2]] for r in rows("README.md", "| Key |")},
      config_keys())

routes = dict(re.findall(r'\(r"(/\w+)", (\w+)\)', SOURCE))
methods, arguments, answers = {}, {}, {}


def answers_of(cls, method):
    """Each (status, body) that a handler writes, with its arguments."""
    missing = calls(function("decode_auth", "HiveMindHttpHandler"), "self.set_status")[0].args[0].value
    found = set()

    def walk(statements):
        status = 200
        for node in statements:
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
                call = ast.unparse(node.value.func)
                if call == "self.set_status":
                    status = node.value.args[0].value
                elif call == "self.write":
                    body = node.value.args[0]
                    parts = []
                    for key, value in zip(body.keys, body.values):
                        text = json.dumps(value.value) if isinstance(value, ast.Constant) else "[...]"
                        parts.append(f'"{key.value}": {text}')
                    text = "{" + ", ".join(parts) + "}"
                    code = missing if "Missing authorization" in text else status
                    found.add((str(code), text))
            for field in ("body", "orelse", "finalbody"):
                walk(getattr(node, field, []))
            for handler in getattr(node, "handlers", []):
                walk(handler.body)

    walk(function(method, cls).body)
    return found


HTTP_VERBS = ("get", "head", "post", "put", "patch", "delete", "options")
for route, cls in routes.items():
    node = next(n for n in TREE.body if isinstance(n, ast.ClassDef) and n.name == cls)
    # The request method, not the first async helper of the handler.
    method = next(n.name for n in node.body
                  if isinstance(n, ast.AsyncFunctionDef) and n.name in HTTP_VERBS)
    methods[route] = method.upper()
    names = [c.args[0].value for c in calls(node, "self.get_argument")]
    arguments[route] = ", ".join(f"`{a}`" for a in ["authorization", *names])
    for status, body in answers_of(cls, method):
        answers.setdefault(route, set()).add((status, body))

check("api.md endpoints, methods and arguments",
      {r[0].strip("`"): [r[1], r[2]] for r in rows("api.md", "| Endpoint | Method |")},
      {route: [methods[route], arguments[route]] for route in routes})
documented = {}
for route, status, body in rows("api.md", "| Endpoint | Status |"):
    documented.setdefault(route.strip("`"), set()).add((status, body.strip("`")))
check("api.md status codes and bodies", documented, answers)

check("architecture.md permission fields",
      re.findall(r"`(\w+)`", next(line for line in DOCS["architecture.md"].splitlines()
                                  if line.startswith("- These permission fields"))),
      re.findall(r"client\.(\w+) = user\.\1", SOURCE))

project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
entry_point, = project["entry-points"]["hivemind.network.protocol"]
block = json.loads(re.search(r"```json\n(.*?)```", DOCS["README.md"], re.S).group(1))
check("README entry point name",
      sorted(k for k in block["network_protocol"] if "http" in k), [entry_point])
check("README port of the plugin block",
      [f"`{block['network_protocol'][entry_point]['port']}`"], [config_keys()["port"][0]])
check("operations.md extra name",
      re.findall(r'hivemind-http-protocol\[(\w+)\]', DOCS["operations.md"]),
      [e for e in project["optional-dependencies"] if e != "test"])
check("index.md links each page",
      sorted(re.findall(r"\]\((\w+\.md)\)", DOCS["index.md"])),
      sorted(p.name for p in (ROOT / "docs").glob("*.md") if p.name != "index.md"))

for error in errors:
    print(f"DIFFERENT: {error}", file=sys.stderr)
sys.exit(1 if errors else 0)

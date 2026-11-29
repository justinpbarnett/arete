"""Fast zero-dependency static checks for JavaScript smells and Arete Python security/architecture guardrails."""
from __future__ import annotations

import ast
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SKIP_DIRS = {"__pycache__", "node_modules", ".venv", ".git"}
FORBIDDEN_DB_IMPORTS = frozenset({"db", "tx", "reader", "one_read"})
SUBPROCESS_FUNCS = frozenset({"run", "Popen", "call", "check_call", "check_output"})
ENVIRON_OWNERS = frozenset({"arete/environment.py", "arete/scrub.py"})
# Only store/db.py owns the main DB; cohorts.py owns the separate owner-state cohorts.sqlite;
# serve_guard.py runs before the arete package loads during startup/rollback checks.
SQLITE_CONNECT_OWNERS = frozenset({"arete/store/db.py", "arete/cohorts.py", "arete/serve_guard.py"})
URLOPEN_OWNERS = frozenset({"arete/util.py"})
BOUNDED_DECOMPRESS_FILES = frozenset({
    "arete/run_streams.py",
    "arete/worker_listener.py",
    "arete/dashboard.py",
    "arete/api.py",
    "arete/exports.py",
})
SPLITLINES_FORBIDDEN_FILES = frozenset({"arete/run_streams.py", "arete/worker_listener.py"})
ASCII_DIGIT_GUARD_FILES = frozenset({
    "arete/api.py",
    "arete/devices.py",
    "arete/worker_listener.py",
    "arete/remote_worker.py",
    "arete/drafts.py",
    "arete/viewfilter.py",
    "arete/lines.py",
})
OS_SPAWN_FUNCS = frozenset({
    "system", "popen", "spawnl", "spawnle", "spawnlp", "spawnlpe",
    "spawnv", "spawnve", "spawnvp", "spawnvpe",
})
SENSITIVE_SECRET_SUBSTRINGS = (
    "secret", "signature", "hmac", "passcode", "pairing_code", "bearer",
    "api_key", "webhook_key", "signing_key", "capability",
    "auth_token", "access_token", "session_token", "refresh_token",
    "csrf_token", "pairing_token", "fence_token", "supplied_token", "client_token",
    "expected_sig", "expected_hmac", "expected_digest", "stored_digest",
    "expected_proof", "stored_proof",
)
SENSITIVE_PATH_SUFFIXES = ("_dir", "_path", "_file", "_url", "_header", "_name")
SENSITIVE_COMPARE_PARTNERS = frozenset({
    "expected", "stored", "supplied", "received", "candidate", "actual",
    "secret", "key", "token", "api_key", "value", "computed", "digest",
})
UNSAFE_DESER_CALLS = {
    "pickle": frozenset({"load", "loads"}),
    "marshal": frozenset({"load", "loads"}),
}
SAFE_YAML_LOADERS = frozenset({"SafeLoader", "CSafeLoader", "BaseLoader", "CBaseLoader"})
CONFLICT_MARKER = re.compile(r"^(?:<{7} |>{7} )")
RAW_FETCH_OWNERS = frozenset({
    "arete/web/ui-request.js",
    "arete/web/ui-write.js",
    "arete/web/browser-auth.js",
    "arete/web/sw.js",
})

REGEX_PRECEDERS = frozenset("=([{,;?:!&|~+-*%^<>")
REGEX_KEYWORDS = frozenset({
    "return", "case", "throw", "in", "of", "typeof", "void",
    "delete", "yield", "await", "else", "do", "new",
})

JS_RULES: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("JS001", re.compile(r"\bdebugger\b"), "Remove leftover `debugger` statement"),
    ("JS002", re.compile(r"(?<!\.)\beval\s*\("), "Avoid `eval()`"),
    ("JS003", re.compile(r"\bnew\s+Function\s*\("), "Avoid `new Function()`"),
    ("JS004", re.compile(r"(?:^|[;\s({])var\s+[A-Za-z_$]"), "Use `const` or `let` instead of `var`"),
    ("JS005", re.compile(r"(?<![=!<>])([=!]=)(?!=)(?!\s*null\b)"),
     "Use strict equality (`===`/`!==`); loose equality is only allowed for `== null`/`!= null`"),
    ("JS006", re.compile(r"\bdocument\.write\s*\("), "Avoid `document.write()`"),
    ("JS007", re.compile(r"(?<!\.)\bwith\s*\("), "Avoid `with (...)` statements"),
    ("JS008", re.compile(r"\b(?:innerHTML|outerHTML|insertAdjacentHTML|dangerouslySetInnerHTML)\b"),
     "Avoid raw DOM HTML sinks (`innerHTML`/`outerHTML`/`insertAdjacentHTML`/`dangerouslySetInnerHTML`); "
     "use `textContent` or DOM/Preact builders"),
)
JS_JAVASCRIPT_URL = re.compile(r"\bjavascript\s*:", re.IGNORECASE)
JS_NEW_URL = re.compile(r"\bnew\s+URL\s*\(")
JS_WINDOW_OPEN = re.compile(r"\b(?:window|globalThis)(?:\s*\?\.)?\s*\.\s*open(?:\s*\?\.)?\s*\(")
JS_TARGET_BLANK_TAG = re.compile(r"<[a-zA-Z][^>]*\btarget\s*=\s*(['\"])_blank\1[^>]*>", re.DOTALL)
JS_TARGET_BLANK_OBJ = re.compile(r"\btarget\s*:\s*(['\"])_blank\1")
JS_REL_NOOPENER = re.compile(r"\brel\b[^;\n>]*\bnoopener\b")
JS_INLINE_STYLE = re.compile(r"(?<![\w-])style\s*=")
JS_HTML_STYLE = re.compile(r"<[^>]*\sstyle\s*=")
JS_RAW_FETCH = re.compile(r"(?:(?<![.\w$])|(?:\b(?:globalThis|window|self)\s*\.\s*))fetch\s*\(")
JS_MUTATING_METHOD = re.compile(r"\bmethod\s*:\s*['\"](?:POST|PUT|DELETE|PATCH)['\"]", re.IGNORECASE)
JS_STALE_CLASSIC = re.compile(r"(?:\bin classic\b|href\s*=\s*['\"]/classic\b|/#incident/)", re.IGNORECASE)
JS_DECODE_URI_COMPONENT = re.compile(r"(?<![.\w$])decodeURIComponent\s*\(")
JS_LOCATION_NAV = re.compile(
    r"\b(?:(?:window|document|globalThis)\s*\.\s*)?location(?:\s*\?\.)?\s*\.\s*(?:href\s*=(?!=)|(?:assign|replace)\s*\()",
)
JS_SAFE_LOCATION_LITERAL = re.compile(
    r"\b(?:(?:window|document|globalThis)\s*\.\s*)?location(?:\s*\?\.)?\s*\.\s*"
    r"(?:href\s*=\s*(['\"])[/#][^\"'`${}\n]*\1|(?:assign|replace)\s*\(\s*(['\"])[/#][^\"'`${}\n]*\2\s*\))",
)


def _prev_token_allows_regex(out: list[str]) -> bool:
    """Return True if a `/` at the current position begins a regex literal rather than division."""
    text = "".join(out).rstrip()
    if not text:
        return True
    last = text[-1]
    if last in REGEX_PRECEDERS:
        return True
    m = re.search(r"([A-Za-z_$][A-Za-z0-9_$]*)$", text)
    return bool(m and m.group(1) in REGEX_KEYWORDS)


def _scan_js_segment(src: str, start: int, strings_out: list[tuple[int, str]], line_no: int, *,
                     stop_at_brace: bool = False) -> tuple[str, int, int]:
    """Replace comments, string/regex literals, and template text with spaces while preserving line numbers.

    Also records (lineno, text) for string and template literal chunks so `javascript:` URLs can be checked.
    """
    out: list[str] = []
    i = start
    n = len(src)
    brace_depth = 0
    while i < n:
        c = src[i]
        nxt = src[i + 1] if i + 1 < n else ""
        if stop_at_brace:
            if c == "{":
                brace_depth += 1
            elif c == "}":
                if brace_depth == 0:
                    return "".join(out), i, line_no
                brace_depth -= 1

        if c == "/" and nxt == "/":
            out.append("  ")
            i += 2
            while i < n and src[i] != "\n":
                out.append(" ")
                i += 1
        elif c == "/" and nxt == "*":
            out.append("  ")
            i += 2
            while i < n and not (src[i] == "*" and i + 1 < n and src[i + 1] == "/"):
                if src[i] == "\n":
                    out.append("\n")
                    line_no += 1
                else:
                    out.append(" ")
                i += 1
            if i < n:
                out.append("  ")
                i += 2
        elif c in ("'", '"'):
            quote = c
            out.append(quote)
            i += 1
            chunk_start_line = line_no
            chunk: list[str] = []
            while i < n and src[i] != quote:
                if src[i] == "\\" and i + 1 < n:
                    if src[i + 1] == "\n":
                        out.append("\n")
                        line_no += 1
                    else:
                        out.append("  ")
                        chunk.append(src[i + 1])
                    i += 2
                else:
                    if src[i] == "\n":
                        out.append("\n")
                        line_no += 1
                    else:
                        out.append(" ")
                        chunk.append(src[i])
                    i += 1
            if chunk:
                strings_out.append((chunk_start_line, "".join(chunk)))
            if i < n:
                out.append(quote)
                i += 1
        elif c == "`":
            out.append("`")
            i += 1
            chunk_start_line = line_no
            chunk = []
            while i < n and src[i] != "`":
                if src[i] == "\\" and i + 1 < n:
                    if src[i + 1] == "\n":
                        out.append("\n")
                        line_no += 1
                    else:
                        out.append("  ")
                        chunk.append(src[i + 1])
                    i += 2
                elif src[i] == "$" and i + 1 < n and src[i + 1] == "{":
                    if chunk:
                        strings_out.append((chunk_start_line, "".join(chunk)))
                        chunk = []
                    out.append("${")
                    expr, i, line_no = _scan_js_segment(src, i + 2, strings_out, line_no, stop_at_brace=True)
                    out.append(expr)
                    if i < n and src[i] == "}":
                        out.append("}")
                        i += 1
                    chunk_start_line = line_no
                else:
                    if src[i] == "\n":
                        if chunk:
                            strings_out.append((chunk_start_line, "".join(chunk)))
                            chunk = []
                        out.append("\n")
                        line_no += 1
                        chunk_start_line = line_no
                    else:
                        out.append(" ")
                        chunk.append(src[i])
                    i += 1
            if chunk:
                strings_out.append((chunk_start_line, "".join(chunk)))
            if i < n:
                out.append("`")
                i += 1
        elif c == "/" and _prev_token_allows_regex(out):
            out.append("/")
            i += 1
            in_class = False
            while i < n and (in_class or src[i] != "/") and src[i] != "\n":
                if src[i] == "\\" and i + 1 < n and src[i + 1] != "\n":
                    out.append("  ")
                    i += 2
                    continue
                if src[i] == "[":
                    in_class = True
                elif src[i] == "]":
                    in_class = False
                out.append(" ")
                i += 1
            if i < n and src[i] == "/":
                out.append("/")
                i += 1
        else:
            if c == "\n":
                line_no += 1
            out.append(c)
            i += 1
    return "".join(out), i, line_no


def strip_js(src: str) -> str:
    stripped, _, _ = _scan_js_segment(src, 0, [], 1)
    return stripped


def _check_web_html_and_js_sinks(rel: str, raw: str, stripped: str, strings: list[tuple[int, str]]) -> list[str]:
    errors: list[str] = []
    raw_lines = raw.splitlines()
    stripped_lines = stripped.splitlines()

    if rel != "arete/web/ui-safe.js":
        for lineno, line in enumerate(stripped_lines, 1):
            if JS_NEW_URL.search(line):
                raw_line = raw_lines[lineno - 1] if lineno <= len(raw_lines) else ""
                if rel == "arete/web/sw.js" and "self.location.origin" in raw_line:
                    continue
                errors.append(f"{rel}:{lineno}: JS009 Use `ui-safe.js` URL helpers instead of raw `new URL()`")

    for match in JS_TARGET_BLANK_TAG.finditer(raw):
        if not JS_REL_NOOPENER.search(match.group(0)):
            lineno = raw.count("\n", 0, match.start()) + 1
            errors.append(f"{rel}:{lineno}: JS010 `target=\"_blank\"` must include `rel=\"noopener ...\"`")

    for lineno, line in enumerate(raw_lines, 1):
        if JS_TARGET_BLANK_OBJ.search(line) and not JS_REL_NOOPENER.search(line):
            errors.append(f"{rel}:{lineno}: JS010 `target: \"_blank\"` must include `rel` with `noopener`")
        if JS_WINDOW_OPEN.search(line) and "noopener" not in line:
            errors.append(f"{rel}:{lineno}: JS010 `window.open()` must include `noopener` in window features")
        if JS_STALE_CLASSIC.search(line):
            errors.append(f"{rel}:{lineno}: JS013 Remove stale classic UI link or `/#incident/` reference")

    for lineno, text in strings:
        if JS_JAVASCRIPT_URL.search(text):
            errors.append(f"{rel}:{lineno}: JS008 Avoid `javascript:` URLs")
        if JS_INLINE_STYLE.search(text):
            errors.append(f"{rel}:{lineno}: JS011 Avoid inline `style=` attributes (violates CSP)")

    if rel not in RAW_FETCH_OWNERS:
        for lineno, line in enumerate(stripped_lines, 1):
            if JS_RAW_FETCH.search(line) and not re.search(r"\bfunction\s+fetch\s*\(", line):
                errors.append(
                    f"{rel}:{lineno}: JS012 Use `webFetch` from `ui-request.js` instead of raw `fetch()`",
                )
    elif rel == "arete/web/sw.js":
        for lineno, line in enumerate(raw_lines, 1):
            if JS_MUTATING_METHOD.search(line):
                errors.append(f"{rel}:{lineno}: JS012 `sw.js` may only perform GET `fetch()` requests")

    if rel != "arete/web/ui-safe.js":
        for lineno, line in enumerate(stripped_lines, 1):
            if JS_DECODE_URI_COMPONENT.search(line):
                errors.append(
                    f"{rel}:{lineno}: JS014 Use `safeDecodeURIComponent()` from `ui-safe.js` "
                    "instead of bare `decodeURIComponent()`",
                )
            if JS_LOCATION_NAV.search(line):
                raw_line = raw_lines[lineno - 1] if lineno <= len(raw_lines) else ""
                if not JS_SAFE_LOCATION_LITERAL.search(raw_line):
                    errors.append(
                        f"{rel}:{lineno}: JS015 Use `ui-safe.js` navigation helpers instead of direct `location` mutation",
                    )
    return errors


def check_html_source(rel: str, raw: str) -> list[str]:
    errors: list[str] = []
    for match in JS_TARGET_BLANK_TAG.finditer(raw):
        if not JS_REL_NOOPENER.search(match.group(0)):
            lineno = raw.count("\n", 0, match.start()) + 1
            errors.append(f"{rel}:{lineno}: JS010 `target=\"_blank\"` must include `rel=\"noopener ...\"`")
    for lineno, line in enumerate(raw.splitlines(), 1):
        if JS_HTML_STYLE.search(line):
            errors.append(f"{rel}:{lineno}: JS011 Avoid inline `style=` attributes in HTML (violates CSP)")
        if JS_STALE_CLASSIC.search(line):
            errors.append(f"{rel}:{lineno}: JS013 Remove stale classic UI link or `/#incident/` reference")
    return errors


def check_js_source(rel: str, raw: str) -> list[str]:
    errors: list[str] = []
    strings: list[tuple[int, str]] = []
    stripped, _, _ = _scan_js_segment(raw, 0, strings, 1)
    for lineno, line in enumerate(stripped.splitlines(), 1):
        for code, pattern, message in JS_RULES:
            for match in pattern.finditer(line):
                if code == "JS005" and re.search(r"\bnull\s*$", line[:match.start()]):
                    continue
                errors.append(f"{rel}:{lineno}: {code} {message}")
    if rel.startswith("arete/web/"):
        errors.extend(_check_web_html_and_js_sinks(rel, raw, stripped, strings))
    return errors


def check_js_files() -> list[str]:
    errors: list[str] = []
    web_js = sorted(p for p in (ROOT / "arete" / "web").glob("*.js") if not p.name.startswith("vendor"))
    web_html = sorted((ROOT / "arete" / "web").glob("*.html"))
    test_mjs = sorted((ROOT / "tests").glob("*.mjs"))

    for path in (*web_js, *test_mjs):
        rel = path.relative_to(ROOT).as_posix()
        errors.extend(check_js_source(rel, path.read_text(encoding="utf-8")))
    for path in web_html:
        rel = path.relative_to(ROOT).as_posix()
        errors.extend(check_html_source(rel, path.read_text(encoding="utf-8")))

    node = shutil.which("node")
    if node:
        for path in (*web_js, *test_mjs):
            proc = subprocess.run([node, "--check", str(path)], capture_output=True, text=True, check=False)
            if proc.returncode != 0:
                rel = path.relative_to(ROOT).as_posix()
                out = (proc.stderr or proc.stdout).strip()
                detail = out.splitlines()[0] if out else "syntax error"
                errors.append(f"{rel}:1: JS000 node --check failed: {detail}")
    return errors


def _iter_source_files(roots: tuple[str, ...], suffixes: frozenset[str]) -> list[Path]:
    found: list[Path] = []
    for name in roots:
        base = ROOT / name
        if not base.exists():
            continue
        for path in sorted(base.rglob("*")):
            if any(part in SKIP_DIRS for part in path.parts):
                continue
            if path.is_file() and path.suffix in suffixes and not path.name.startswith("vendor"):
                found.append(path)
    return found


def _is_os_environ(node: ast.AST, environ_aliases: set[str]) -> bool:
    if isinstance(node, ast.Name) and node.id in environ_aliases:
        return True
    return (isinstance(node, ast.Attribute) and node.attr == "environ"
            and isinstance(node.value, ast.Name) and node.value.id == "os")


def _safe_yaml_loader(node: ast.AST | None) -> bool:
    if node is None:
        return False
    if isinstance(node, ast.Name):
        return node.id in SAFE_YAML_LOADERS
    if isinstance(node, ast.Attribute):
        return node.attr in SAFE_YAML_LOADERS
    return False


def _requires_ascii_digit_guard(rel: str) -> bool:
    return rel in ASCII_DIGIT_GUARD_FILES or rel.startswith(("arete/store/", "arete/intake_"))


def _is_tar_filter_data(call: ast.Call) -> bool:
    for kw in call.keywords:
        if kw.arg == "filter" and isinstance(kw.value, ast.Constant) and kw.value.value == "data":
            return True
    return False


def _expr_calls_isascii(expr: ast.AST, target: ast.AST) -> bool:
    target_dump = ast.dump(target)
    target_name = target.id if isinstance(target, ast.Name) else None
    for sub in ast.walk(expr):
        if (isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute)
                and sub.func.attr == "isascii" and not sub.args and not sub.keywords):
            recv = sub.func.value
            if ast.dump(recv) == target_dump:
                return True
            if (target_name is not None and isinstance(recv, ast.NamedExpr)
                    and recv.target.id == target_name):
                return True
    return False


def _has_ascii_guard(call: ast.Call, parents: tuple[ast.AST, ...]) -> bool:
    assert isinstance(call.func, ast.Attribute)
    target = call.func.value
    for ancestor in reversed(parents):
        if isinstance(ancestor, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Module)):
            break
        if isinstance(ancestor, (ast.BoolOp, ast.IfExp, ast.comprehension, ast.Assert, ast.Assign, ast.Return)):
            if _expr_calls_isascii(ancestor, target):
                return True
        elif isinstance(ancestor, (ast.If, ast.While)):
            if _expr_calls_isascii(ancestor.test, target):
                return True
    return False


def _ident_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id.lower()
    if isinstance(node, ast.Attribute):
        return node.attr.lower()
    return None


def _is_hmac_digest_call(node: ast.AST) -> bool:
    return (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name) and node.func.value.id == "hmac"
            and node.func.attr == "digest")


def _is_sensitive_compare(left: ast.AST, right: ast.AST) -> bool:
    if isinstance(left, ast.Constant) or isinstance(right, ast.Constant):
        return False
    if _is_hmac_digest_call(left) or _is_hmac_digest_call(right):
        return True
    ln, rn = _ident_name(left), _ident_name(right)
    for name in (ln, rn):
        if name and not name.endswith(SENSITIVE_PATH_SUFFIXES) and any(s in name for s in SENSITIVE_SECRET_SUBSTRINGS):
            return True
    if ln == "token" and rn and not rn.endswith(SENSITIVE_PATH_SUFFIXES) and (
        rn in SENSITIVE_COMPARE_PARTNERS or any(p in rn for p in SENSITIVE_COMPARE_PARTNERS)
    ):
        return True
    return bool(
        rn == "token" and ln and not ln.endswith(SENSITIVE_PATH_SUFFIXES)
        and (ln in SENSITIVE_COMPARE_PARTNERS or any(p in ln for p in SENSITIVE_COMPARE_PARTNERS)),
    )


def check_python_source(rel: str, text: str) -> list[str]:
    errors: list[str] = []
    tree = ast.parse(text, filename=rel)
    parts = Path(rel).parts
    in_store = len(parts) >= 2 and parts[1] == "store"

    # Track direct imports so `from subprocess import run` / `from os import environ` / etc. are caught too.
    subproc_aliases: dict[str, str] = {}
    environ_aliases: set[str] = set()
    sqlite_connect_aliases: set[str] = set()
    unsafe_deser_aliases: dict[str, str] = {}
    yaml_load_aliases: set[str] = set()
    os_spawn_aliases: dict[str, str] = {}
    unpack_archive_aliases: set[str] = set()
    urlopen_aliases: set[str] = set()
    urllib_request_aliases: set[str] = set()
    decompress_aliases: dict[str, str] = {}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "urllib.request":
                    urllib_request_aliases.add(alias.asname or "urllib.request")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if not in_store and mod in ("store.db", "arete.store.db"):
                bad = [alias.name for alias in node.names if alias.name in FORBIDDEN_DB_IMPORTS]
                if bad:
                    names = ", ".join(bad)
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE002 Import `db` module (`from .store import db`) "
                        f"instead of binding `{names}` directly from `store.db`",
                    )
            if mod == "subprocess":
                for alias in node.names:
                    if alias.name in SUBPROCESS_FUNCS:
                        subproc_aliases[alias.asname or alias.name] = alias.name
            elif mod == "os":
                for alias in node.names:
                    if alias.name == "environ":
                        environ_aliases.add(alias.asname or alias.name)
                    elif alias.name in OS_SPAWN_FUNCS:
                        os_spawn_aliases[alias.asname or alias.name] = alias.name
            elif mod == "sqlite3":
                for alias in node.names:
                    if alias.name == "connect":
                        sqlite_connect_aliases.add(alias.asname or alias.name)
            elif mod == "shutil":
                for alias in node.names:
                    if alias.name == "unpack_archive":
                        unpack_archive_aliases.add(alias.asname or alias.name)
            elif mod == "urllib.request":
                for alias in node.names:
                    if alias.name == "urlopen":
                        urlopen_aliases.add(alias.asname or alias.name)
            elif mod == "urllib":
                for alias in node.names:
                    if alias.name == "request":
                        urllib_request_aliases.add(alias.asname or alias.name)
            elif mod in ("zlib", "gzip"):
                for alias in node.names:
                    if alias.name == "decompress":
                        decompress_aliases[alias.asname or alias.name] = f"{mod}.decompress"
            elif mod in UNSAFE_DESER_CALLS:
                for alias in node.names:
                    if alias.name in UNSAFE_DESER_CALLS[mod]:
                        unsafe_deser_aliases[alias.asname or alias.name] = f"{mod}.{alias.name}"
            elif mod == "yaml":
                for alias in node.names:
                    if alias.name == "load":
                        yaml_load_aliases.add(alias.asname or alias.name)

    ascii_guard_required = _requires_ascii_digit_guard(rel)
    decompress_bounded = rel in BOUNDED_DECOMPRESS_FILES
    splitlines_forbidden = rel in SPLITLINES_FORBIDDEN_FILES

    # Walk with enclosing function name and ancestor stack for contextual AST checks.
    def visit(node: ast.AST, func_name: str = "", parents: tuple[ast.AST, ...] = ()) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            func_name = node.name

        if isinstance(node, ast.Call):
            fn = node.func
            # ARETE003: subprocess.* must not use shell=True and must pass explicit env=
            subproc_name: str | None = None
            if (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                    and fn.value.id == "subprocess" and fn.attr in SUBPROCESS_FUNCS):
                subproc_name = f"subprocess.{fn.attr}"
            elif isinstance(fn, ast.Name) and fn.id in subproc_aliases:
                subproc_name = f"subprocess.{subproc_aliases[fn.id]}"
            if subproc_name:
                kws = {kw.arg: kw.value for kw in node.keywords if kw.arg is not None}
                has_starstar = any(kw.arg is None for kw in node.keywords)
                shell_val = kws.get("shell")
                if isinstance(shell_val, ast.Constant) and shell_val.value is True:
                    errors.append(f"{rel}:{node.lineno}: ARETE003 `{subproc_name}(..., shell=True)` is forbidden")
                if "env" not in kws and not (has_starstar and rel == "arete/scratch.py" and func_name == "spawn"):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE003 `{subproc_name}` must pass an explicit scoped `env=`",
                    )

            # ARETE004: os.environ.copy() / os.environ.items() / dict(os.environ) outside environment.py & scrub.py
            if rel not in ENVIRON_OWNERS:
                if (isinstance(fn, ast.Attribute) and fn.attr in ("copy", "items")
                        and _is_os_environ(fn.value, environ_aliases)):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE004 `os.environ.{fn.attr}()` is forbidden outside "
                        "`arete/environment.py` and `arete/scrub.py`; build a scoped env instead",
                    )
                elif (isinstance(fn, ast.Name) and fn.id == "dict"
                      and node.args and _is_os_environ(node.args[0], environ_aliases)):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE004 `dict(os.environ)` is forbidden outside "
                        "`arete/environment.py` and `arete/scrub.py`; build a scoped env instead",
                    )

            # ARETE005: sqlite3.connect outside store/db.py (and documented standalone owners)
            if rel not in SQLITE_CONNECT_OWNERS and (
                (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                 and fn.value.id == "sqlite3" and fn.attr == "connect")
                or (isinstance(fn, ast.Name) and fn.id in sqlite_connect_aliases)
            ):
                errors.append(
                    f"{rel}:{node.lineno}: ARETE005 Direct `sqlite3.connect()` is forbidden outside "
                    "`arete/store/db.py`; use `store.db.tx()` or `store.db.reader()`",
                )

            # ARETE006: pickle/marshal deserialization, eval(), exec(), unsafe yaml.load()
            if isinstance(fn, ast.Name) and fn.id in ("eval", "exec"):
                errors.append(f"{rel}:{node.lineno}: ARETE006 `{fn.id}()` is forbidden in `arete/`")
            elif isinstance(fn, ast.Name) and fn.id in unsafe_deser_aliases:
                errors.append(
                    f"{rel}:{node.lineno}: ARETE006 `{unsafe_deser_aliases[fn.id]}()` is forbidden in `arete/`",
                )
            elif (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                  and fn.value.id in UNSAFE_DESER_CALLS and fn.attr in UNSAFE_DESER_CALLS[fn.value.id]):
                errors.append(
                    f"{rel}:{node.lineno}: ARETE006 `{fn.value.id}.{fn.attr}()` is forbidden in `arete/`",
                )
            elif (
                (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                 and fn.value.id == "yaml" and fn.attr == "load")
                or (isinstance(fn, ast.Name) and fn.id in yaml_load_aliases)
            ):
                loader = next((kw.value for kw in node.keywords if kw.arg == "Loader"), None)
                if loader is None and len(node.args) >= 2:
                    loader = node.args[1]
                if not _safe_yaml_loader(loader):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE006 `yaml.load()` without `SafeLoader` is forbidden; "
                        "use `yaml.safe_load()`",
                    )

            # ARETE007: unsafe archive extraction
            if isinstance(fn, ast.Attribute) and fn.attr in ("extract", "extractall"):
                if not _is_tar_filter_data(node):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE007 Unsafe archive `.{fn.attr}()` without "
                        "`filter='data'` is forbidden",
                    )
            elif (
                (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                 and fn.value.id == "shutil" and fn.attr == "unpack_archive")
                or (isinstance(fn, ast.Name) and fn.id in unpack_archive_aliases)
            ):
                errors.append(f"{rel}:{node.lineno}: ARETE007 `shutil.unpack_archive()` is forbidden in `arete/`")

            # ARETE009: os.system / os.popen / os.spawn*
            if (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                    and fn.value.id == "os" and fn.attr in OS_SPAWN_FUNCS):
                errors.append(f"{rel}:{node.lineno}: ARETE009 `os.{fn.attr}()` is forbidden; use `subprocess`")
            elif isinstance(fn, ast.Name) and fn.id in os_spawn_aliases:
                errors.append(
                    f"{rel}:{node.lineno}: ARETE009 `os.{os_spawn_aliases[fn.id]}()` is forbidden; use `subprocess`",
                )

            # ARETE010: raw urllib.request.urlopen outside arete/util.py
            if rel not in URLOPEN_OWNERS:
                is_raw_urlopen = (
                    (isinstance(fn, ast.Name) and fn.id in urlopen_aliases)
                    or (isinstance(fn, ast.Attribute) and fn.attr == "urlopen" and (
                        (isinstance(fn.value, ast.Name) and fn.value.id in urllib_request_aliases)
                        or (isinstance(fn.value, ast.Attribute) and isinstance(fn.value.value, ast.Name)
                            and fn.value.value.id == "urllib" and fn.value.attr == "request")
                    ))
                )
                if is_raw_urlopen:
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE010 Raw `urlopen()` is forbidden outside `arete/util.py`; "
                        "use `util.urlopen_http()`",
                    )

            # ARETE011: unbounded zlib.decompress / gzip.decompress in streaming/boundary modules
            if decompress_bounded:
                unbounded_name: str | None = None
                if (isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                        and fn.value.id in ("zlib", "gzip") and fn.attr == "decompress"):
                    unbounded_name = f"{fn.value.id}.decompress"
                elif isinstance(fn, ast.Name) and fn.id in decompress_aliases:
                    unbounded_name = decompress_aliases[fn.id]
                if unbounded_name:
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE011 Unbounded `{unbounded_name}()` is forbidden in `{rel}`; "
                        "use `zlib.decompressobj(...).decompress(..., max_length=...)`",
                    )

            # ARETE012: .isdigit()/.isdecimal()/.isnumeric() without .isascii() guard
            if (ascii_guard_required and isinstance(fn, ast.Attribute)
                    and fn.attr in ("isdigit", "isdecimal", "isnumeric")
                    and not node.args and not node.keywords):
                if not _has_ascii_guard(node, parents):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE012 `.{fn.attr}()` in `{rel}` requires an `.isascii()` guard "
                        "(Unicode digits like `²` or `٣` pass `.isdigit()`)",
                    )

            # ARETE013: .splitlines() in streaming/JSONL line counters
            if splitlines_forbidden and isinstance(fn, ast.Attribute) and fn.attr == "splitlines":
                errors.append(
                    f"{rel}:{node.lineno}: ARETE013 `.splitlines()` is forbidden in `{rel}`; "
                    "split explicitly on `\\n`",
                )

        # ARETE008: timing-unsafe == / != on sensitive auth/secret/token/signature variables
        if isinstance(node, ast.Compare):
            vals = [node.left, *node.comparators]
            for idx, op in enumerate(node.ops):
                if isinstance(op, (ast.Eq, ast.NotEq)) and _is_sensitive_compare(vals[idx], vals[idx + 1]):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE008 Direct `==`/`!=` on sensitive auth/secret value; "
                        "use `hmac.compare_digest()` or `secrets.compare_digest()`",
                    )
                    break

        # ARETE004: {**os.environ, ...}
        if isinstance(node, ast.Dict) and rel not in ENVIRON_OWNERS:
            for key, value in zip(node.keys, node.values, strict=True):
                if key is None and _is_os_environ(value, environ_aliases):
                    errors.append(
                        f"{rel}:{node.lineno}: ARETE004 Unpacking `**os.environ` is forbidden outside "
                        "`arete/environment.py` and `arete/scrub.py`; build a scoped env instead",
                    )

        next_parents = (*parents, node)
        for child in ast.iter_child_nodes(node):
            visit(child, func_name, next_parents)

    visit(tree)
    return errors


def check_python_and_markers() -> list[str]:
    errors: list[str] = []
    for path in _iter_source_files(("arete", "tests", "tools"), frozenset({".py", ".js", ".mjs", ".css", ".html"})):
        rel = path.relative_to(ROOT).as_posix()
        text = path.read_text(encoding="utf-8", errors="replace")
        for lineno, line in enumerate(text.splitlines(), 1):
            if CONFLICT_MARKER.match(line):
                errors.append(f"{rel}:{lineno}: ARETE001 Unresolved merge conflict marker")

    for path in _iter_source_files(("arete",), frozenset({".py"})):
        rel = path.relative_to(ROOT).as_posix()
        errors.extend(check_python_source(rel, path.read_text(encoding="utf-8")))
    return errors


def main() -> int:
    errors = [*check_js_files(), *check_python_and_markers()]
    for err in errors:
        print(err)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())

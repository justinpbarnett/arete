from __future__ import annotations

import re
import shutil
import subprocess
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path
from types import SimpleNamespace

from arete import credential_http, dashboard, principals, tailnet
from arete.store import db, tokens
import support

ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = ROOT / "arete" / "web"

FORBIDDEN_SINKS = re.compile(
    r"\b(?:innerHTML|outerHTML|insertAdjacentHTML|dangerouslySetInnerHTML|document\.write)\b"
    r"|(?<!\.)\beval\s*\("
    r"|\bnew\s+Function\s*\("
)
INLINE_STYLE_ATTR = re.compile(r"""<\w+[^>]*\sstyle\s*=""", re.IGNORECASE)
STALE_CLASSIC = re.compile(r"""\bin classic\b|href\s*=\s*["']/?classic["']|/#incident/""", re.IGNORECASE)


class WebUiSecurityFuzzTests(unittest.TestCase):
    def test_node_fuzz_web_ui_harness(self) -> None:
        node = shutil.which("node")
        self.assertIsNotNone(node, "node binary is required for web UI fuzz tests")
        proc = subprocess.run(
            [node, str(ROOT / "tests" / "fuzz_web_ui.mjs")],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + proc.stderr)

    def test_all_web_js_and_mjs_syntax(self) -> None:
        node = shutil.which("node")
        self.assertIsNotNone(node, "node binary is required")
        files = [*sorted(WEB_DIR.glob("*.js")), *sorted((ROOT / "tests").glob("*.mjs"))]
        for path in files:
            proc = subprocess.run(
                [node, "--check", str(path)],
                cwd=str(ROOT),
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=f"{path.name}: {proc.stdout}{proc.stderr}")

    def test_static_web_security_and_sink_hygiene(self) -> None:
        non_vendor_js = sorted(p for p in WEB_DIR.glob("*.js") if not p.name.startswith("vendor-"))
        html_files = sorted(WEB_DIR.glob("*.html"))

        for path in (*non_vendor_js, *html_files):
            text = path.read_text(encoding="utf-8")
            rel = path.relative_to(ROOT).as_posix()

            self.assertIsNone(FORBIDDEN_SINKS.search(text), f"{rel}: forbidden DOM/eval sink found")
            self.assertIsNone(INLINE_STYLE_ATTR.search(text), f"{rel}: inline style= attribute violates CSP")
            self.assertIsNone(STALE_CLASSIC.search(text), f"{rel}: stale classic reference found")
            self.assertNotRegex(text, re.compile(r"\bjavascript\s*:", re.IGNORECASE), f"{rel}: javascript: literal")

            for match in re.finditer(r'target\s*=\s*["\']_blank["\']', text):
                window = text[max(0, match.start() - 120):match.end() + 120]
                self.assertRegex(
                    window,
                    re.compile(r'rel\s*=\s*["\'](?=[^"\']*noopener)(?=[^"\']*noreferrer)[^"\']*["\']'),
                    f"{rel}: target=_blank without rel=noopener noreferrer near {window!r}",
                )

            for match in re.finditer(r'\bopen\s*\([^)]*["_ \']_blank["_ \'][^)]*\)', text):
                call = match.group(0)
                self.assertIn("noopener", call, f"{rel}: window.open(_blank) missing noopener: {call}")
                self.assertIn("noreferrer", call, f"{rel}: window.open(_blank) missing noreferrer: {call}")

            if path.suffix == ".js" and path.name != "ui-safe.js":
                self.assertNotRegex(
                    text,
                    re.compile(r"\bnew\s+URL\s*\("),
                    f"{rel}: direct `new URL(` must go through arete/web/ui-safe.js",
                )

            if path.suffix == ".js" and path.name not in ("ui-request.js", "ui-write.js", "browser-auth.js", "sw.js"):
                self.assertNotRegex(
                    text,
                    re.compile(r"(?<![A-Za-z0-9_$.])fetch\s*\("),
                    f"{rel}: raw fetch() outside ui-request.js/ui-write.js",
                )
            if path.name == "sw.js":
                self.assertNotRegex(
                    text,
                    re.compile(r"""method\s*:\s*["'](?:POST|PUT|DELETE|PATCH)["']""", re.IGNORECASE),
                    f"{rel}: mutating fetch() not permitted in sw.js",
                )

    def test_dashboard_csp_and_security_headers_over_http(self) -> None:
        self.assertNotIn("unsafe-inline", dashboard.PAGE_POLICY)
        self.assertNotIn("unsafe-eval", dashboard.PAGE_POLICY)
        self.assertIn("frame-ancestors 'none'", dashboard.PAGE_POLICY)
        self.assertIn("base-uri 'none'", dashboard.PAGE_POLICY)
        self.assertIn("form-action 'none'", dashboard.PAGE_POLICY)

        _, served = dashboard.web_snapshot()
        self.assertIn("/ui-safe.js", served)
        ui_html = served["/ui.html"][0].decode("utf-8")
        self.assertIn('<link rel="modulepreload" href="/ui-safe.js">', ui_html)

        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(support.workspace_state(root))
        db.migrate()
        principals.seed_owner("owner@example.invalid")
        tokens.init_owner()
        node = SimpleNamespace(name="127.0.0.1", names={"127.0.0.1", "localhost"})
        logins = SimpleNamespace(of=lambda _: "owner@example.invalid", node_key=lambda _: "", credentials=credential_http.Traffic())
        server = tailnet.Server("127.0.0.1", 0, node, logins, False, dashboard.Handler, dashboard.Redirect)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        for route in ("/", "/pair", "/ui-safe.js"):
            conn = HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            try:
                conn.request("GET", route)
                resp = conn.getresponse()
                resp.read()
                hdrs = {k.lower(): v for k, v in resp.getheaders()}
            finally:
                conn.close()
            self.assertEqual(resp.status, 200, route)
            self.assertEqual(hdrs.get("content-security-policy"), dashboard.PAGE_POLICY)
            self.assertEqual(hdrs.get("x-content-type-options"), "nosniff")
            self.assertEqual(hdrs.get("x-frame-options"), "DENY")
            self.assertEqual(hdrs.get("referrer-policy"), "no-referrer")

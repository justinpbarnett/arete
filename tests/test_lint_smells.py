"""Unit tests for tools/lint-smells.py security and guardrail rules (ARETE007-013, JS009-015)."""
from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = importlib.util.spec_from_file_location("lint_smells", ROOT / "tools" / "lint-smells.py")
assert SPEC is not None and SPEC.loader is not None
LINT = importlib.util.module_from_spec(SPEC)
sys.modules["lint_smells"] = LINT
SPEC.loader.exec_module(LINT)


class LintSmellsPythonRuleTests(unittest.TestCase):
    def assertCodes(self, rel: str, code_src: str, expected_code: str) -> None:
        errs = LINT.check_python_source(rel, code_src)
        self.assertTrue(
            any(expected_code in err for err in errs),
            f"Expected {expected_code} in {errs!r} for:\n{code_src}",
        )

    def assertClean(self, rel: str, code_src: str) -> None:
        errs = LINT.check_python_source(rel, code_src)
        self.assertEqual(errs, [], f"Expected zero errors, got {errs!r} for:\n{code_src}")

    def test_arete007_archive_extraction(self):
        for bad in (
            "tf.extractall(dest)\n",
            "tf.extract(member, dest)\n",
            "zf.extractall(dest)\n",
            "import shutil\nshutil.unpack_archive(arc, dest)\n",
            "from shutil import unpack_archive\nunpack_archive(arc, dest)\n",
        ):
            with self.subTest(bad=bad):
                self.assertCodes("arete/engine_copy.py", bad, "ARETE007")
        self.assertClean("arete/engine_copy.py", 'tf.extractall(stage, filter="data")\ntf.extract(m, stage, filter="data")\n')

    def test_arete008_timing_unsafe_secret_comparisons(self):
        for bad in (
            "if token != expected:\n    pass\n",
            "if supplied == secret_key:\n    pass\n",
            "if signature == expected:\n    pass\n",
            "if api_key == token:\n    pass\n",
            'if hmac.digest(k, m, "sha256") == sig:\n    pass\n',
        ):
            with self.subTest(bad=bad):
                self.assertCodes("arete/configrepo.py", bad, "ARETE008")
        for safe in (
            "if hmac.compare_digest(token, expected):\n    pass\n",
            "if secrets.compare_digest(supplied, secret):\n    pass\n",
            'if token == "" or token is None or secret != "denied":\n    pass\n',
            "if paths.TOKEN_CLIENT_DIR == paths.DEFAULT_TOKEN_CLIENT_DIR:\n    pass\n",
            "if signature(os.fstat(fd)) == version:\n    pass\n",
        ):
            with self.subTest(safe=safe):
                self.assertClean("arete/configrepo.py", safe)

    def test_arete009_os_system_popen_spawn(self):
        for bad in (
            'os.system("id")\n',
            'os.popen("id")\n',
            'os.spawnlp(os.P_WAIT, "id")\n',
            'from os import system\nsystem("id")\n',
        ):
            with self.subTest(bad=bad):
                self.assertCodes("arete/cli.py", bad, "ARETE009")
        self.assertClean("arete/cli.py", 'subprocess.run(["id"], env={}, check=False)\n')

    def test_arete010_raw_urlopen_outside_util(self):
        for bad in (
            "import urllib.request\nurllib.request.urlopen(url, timeout=5)\n",
            "from urllib.request import urlopen\nurlopen(url, timeout=5)\n",
            "import urllib.request as ur\nur.urlopen(url, timeout=5)\n",
        ):
            with self.subTest(bad=bad):
                self.assertCodes("arete/pilot.py", bad, "ARETE010")
        self.assertClean("arete/util.py", "urllib.request.urlopen(target, timeout=timeout)\n")
        self.assertClean("arete/gh.py", "patched = urllib.request.urlopen is not _ORIG\nutil.urlopen_http(u, timeout=5)\n")

    def test_arete011_unbounded_decompress_in_scoped_modules(self):
        for bad in (
            "import zlib\nzlib.decompress(blob)\n",
            "import gzip\ngzip.decompress(blob)\n",
            "from zlib import decompress\ndecompress(blob)\n",
        ):
            with self.subTest(bad=bad):
                self.assertCodes("arete/run_streams.py", bad, "ARETE011")
        self.assertClean(
            "arete/run_streams.py",
            "dec = zlib.decompressobj(wbits=31)\ndec.decompress(blob, max_length=1024)\n",
        )

    def test_arete012_ascii_digit_guards(self):
        for bad in (
            "if raw.isdigit():\n    pass\n",
            "if raw.isdecimal():\n    pass\n",
            "if raw.isnumeric():\n    pass\n",
        ):
            with self.subTest(bad=bad):
                self.assertCodes("arete/api.py", bad, "ARETE012")
                self.assertCodes("arete/store/outbox.py", bad, "ARETE012")
                self.assertCodes("arete/intake_rules.py", bad, "ARETE012")
        for safe in (
            "if raw.isascii() and raw.isdigit():\n    pass\n",
            'if (s := str(row["id"])).isascii() and s.isdigit():\n    pass\n',
            "if raw.isascii():\n    ok = raw.isdecimal()\n",
        ):
            with self.subTest(safe=safe):
                self.assertClean("arete/api.py", safe)

    def test_arete013_splitlines_in_stream_counters(self):
        self.assertCodes("arete/run_streams.py", "lines = chunk.splitlines()\n", "ARETE013")
        self.assertCodes("arete/worker_listener.py", "lines = chunk.splitlines()\n", "ARETE013")
        self.assertClean("arete/run_streams.py", 'lines = chunk.split("\\n")\n')
        self.assertClean("arete/configrepo.py", "lines = text.splitlines()\n")


class LintSmellsWebRuleTests(unittest.TestCase):
    def assertJsCode(self, rel: str, src: str, expected_code: str) -> None:
        errs = LINT.check_js_source(rel, src)
        self.assertTrue(
            any(expected_code in err for err in errs),
            f"Expected {expected_code} in {errs!r} for:\n{src}",
        )

    def assertJsClean(self, rel: str, src: str) -> None:
        errs = LINT.check_js_source(rel, src)
        self.assertEqual(errs, [], f"Expected zero errors, got {errs!r} for:\n{src}")

    def test_js009_new_url_outside_ui_safe(self):
        self.assertJsCode("arete/web/ui-task.js", "const u = new URL(raw);\n", "JS009")
        self.assertJsClean("arete/web/ui-safe.js", "const u = new URL(raw);\n")
        self.assertJsClean("arete/web/sw.js", "const u = new URL(raw, self.location.origin);\n")

    def test_js010_noopener_on_blank_links_and_window_open(self):
        for bad in (
            'const v = html`<a href=${href} target="_blank">go</a>`;\n',
            'const v = html`<a href=${href}\n  target="_blank">go</a>`;\n',
            'const a = el("a", { href, target: "_blank" });\n',
            'window.open(url, "_blank");\n',
            'globalThis.open?.(url, "_blank");\n',
        ):
            with self.subTest(bad=bad):
                self.assertJsCode("arete/web/ui-task.js", bad, "JS010")
        for safe in (
            'const v = html`<a href=${href} target="_blank" rel="noopener noreferrer">go</a>`;\n',
            'const a = el("a", { href, rel: "noopener noreferrer", target: "_blank" });\n',
            'globalThis.open?.(url, "_blank", "noopener,noreferrer");\n',
        ):
            with self.subTest(safe=safe):
                self.assertJsClean("arete/web/ui-task.js", safe)

    def test_js011_inline_style_attributes(self):
        self.assertJsCode("arete/web/ui-task.js", 'const v = html`<div style="color:red">x</div>`;\n', "JS011")
        self.assertJsClean("arete/web/ui-task.js", 'const v = html`<div class="pill">style guide</div>`;\n')
        html_errs = LINT.check_html_source("arete/web/ui.html", '<div style="color:red"></div>\n')
        self.assertTrue(any("JS011" in e for e in html_errs))
        self.assertEqual(LINT.check_html_source("arete/web/ui.html", '<div class="shell"></div>\n'), [])

    def test_js012_raw_fetch_owners_and_sw_get_only(self):
        self.assertJsCode("arete/web/ui-task.js", 'fetch("/api/v1/tasks");\n', "JS012")
        self.assertJsCode("arete/web/ui-task.js", 'window.fetch("/api/v1/tasks");\n', "JS012")
        self.assertJsCode("arete/web/sw.js", 'fetch("/api/v1/tasks", { method: "POST" });\n', "JS012")
        self.assertJsClean("arete/web/ui-task.js", 'webFetch("/api/v1/tasks");\nclient.fetch("/x");\n')
        self.assertJsClean("arete/web/sw.js", 'fetch("/api/v1/inbox?priority=1", { cache: "no-store" });\n')
        self.assertJsClean("arete/web/ui-request.js", "const r = await fetch(url, opts);\n")

    def test_js013_stale_classic_and_incident_links(self):
        for bad in (
            'const label = "Open in classic";\n',
            'const v = html`<a href="/classic">go</a>`;\n',
            'const target = "/#incident/42";\n',
        ):
            with self.subTest(bad=bad):
                self.assertJsCode("arete/web/ui-inbox.js", bad, "JS013")
        html_errs = LINT.check_html_source("arete/web/ui.html", '<a href="/classic">classic</a>\n')
        self.assertTrue(any("JS013" in e for e in html_errs))
        self.assertJsClean("arete/web/ui-inbox.js", 'const target = "/#triage/TR-42";\n')

    def test_js014_decode_uri_component_centralized(self):
        self.assertJsCode("arete/web/ui-hooks.js", "const v = decodeURIComponent(raw);\n", "JS014")
        self.assertJsClean("arete/web/ui-hooks.js", "const v = safeDecodeURIComponent(raw);\n")
        self.assertJsClean("arete/web/ui-safe.js", "const v = decodeURIComponent(raw);\n")

    def test_js015_location_navigation_centralized(self):
        for bad in (
            "location.href = target;\n",
            "window.location.assign(target);\n",
            "location.replace(hash);\n",
        ):
            with self.subTest(bad=bad):
                self.assertJsCode("arete/web/ui-run.js", bad, "JS015")
        for safe in (
            "replaceHash(hash);\n",
            'location.replace("/");\n',
            'location.href = "#home";\n',
        ):
            with self.subTest(safe=safe):
                self.assertJsClean("arete/web/ui-run.js", safe)
        self.assertJsClean("arete/web/ui-safe.js", "location.replace(safe);\n")


if __name__ == "__main__":
    unittest.main()

"""CLI commands for instance export and offline bundle import."""
from __future__ import annotations

import base64
import hashlib
import json
import sys
from pathlib import Path
from urllib.parse import quote

from .. import client, exports, util


def cmd_export(args) -> int:
    body: dict[str, str] = {}
    if args.move:
        body["moved_to"] = args.move
    if args.label:
        body["label"] = args.label
    if args.runs_since:
        body["runs_since"] = args.runs_since

    created = client.call("POST", "/api/v1/exports", body)
    exp = client.field(created, "export")
    exp_id = client.field(exp, "id", "export.id", kind=str)
    subject = client.field(exp, "subject", "export.subject", kind=str)
    ver = int(exp.get("version") or 1)
    since = created.get("seq")

    path = f"/api/v1/exports/{quote(exp_id, safe='')}"
    current = client.field(client.call("GET", path), "export")
    if current.get("state") in ("queued", "running"):
        client.wait_ver(
            subject,
            after_ver=ver,
            since=since,
            done=lambda ev: (ev.get("data") or {}).get("state") in ("done", "failed"),
        )
        current = client.field(client.call("GET", path), "export")

    if current.get("state") != "done":
        err = current.get("error") or f"export {exp_id} ended in state {current.get('state')}"
        print(f"arete export: {err}", file=sys.stderr)
        return 1

    blob_sha = client.field(current, "blob", "export.blob", kind=str)
    manifest = client.field(current, "manifest", "export.manifest")
    blob_resp = client.call("GET", f"/api/v1/blobs/{quote(blob_sha, safe='')}")
    blob = client.field(blob_resp, "blob")
    data_str = client.field(blob, "data", "blob.data", kind=str)
    encoding = str(blob.get("encoding") or "utf-8")
    raw = base64.b64decode(data_str) if encoding == "base64" else data_str.encode("utf-8")
    if hashlib.sha256(raw).hexdigest() != blob_sha:
        print(f"arete export: downloaded blob {blob_sha} failed sha256 verification", file=sys.stderr)
        return 1

    tag = manifest.get("instance_tag") or "instance"
    out_path = Path(args.out).expanduser() if args.out else Path.cwd() / f"arete-{tag}-{exp_id}.tar"
    util.write_bytes_atomic(out_path, raw)

    summary = {k: v for k, v in manifest.items() if k != "parts"}
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


def cmd_import(args) -> int:
    mode = "move" if args.move else "copy"
    try:
        result = exports.import_bundle(Path(args.bundle).expanduser(), mode=mode)
    except exports.ImportRefused as err:
        print(f"arete import: {err}", file=sys.stderr)
        return 1
    except Exception as err:
        print(f"arete import: {type(err).__name__}: {util.first_line(str(err), 300)}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


def register(sub) -> None:
    p = sub.add_parser("export", help="export this instance to a scrubbed .tar bundle")
    p.add_argument("--move", default="", metavar="URL", help="fence this instance as moved to URL")
    p.add_argument("--label", default="", metavar="TEXT", help="optional label for this export")
    p.add_argument("--runs-since", default="", metavar="TIME", help="omit run folders started before TIME")
    p.add_argument("--out", default="", metavar="FILE", help="output bundle path")
    p.set_defaults(fn=cmd_export)

    p = sub.add_parser("import", help="import an instance bundle on a new host (offline, never through serve)")
    p.add_argument("bundle", metavar="BUNDLE", help="path to the exported .tar bundle")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--move", action="store_true", help="keep instance identity (requires bundle with moved_to)")
    mode.add_argument("--copy", action="store_true", help="mint a new instance identity and mark secrets missing")
    p.set_defaults(fn=cmd_import)

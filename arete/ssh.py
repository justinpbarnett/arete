from __future__ import annotations

import ipaddress
import re
import shlex
from collections.abc import Sequence
from dataclasses import dataclass

from . import paths, refusals, util

SSH_OPTIONS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "ServerAliveInterval=30", "-o", "ForwardAgent=no"]
REACHES = ("socket", "tcp", "tailnet")
SSH_FAILED = 255
SSH_FAILED_BEFORE_SENDING = re.compile(r"Could not resolve hostname|ssh: connect to host|kex_exchange_identification|"
                                       r"banner exchange|Host key verification failed|Permission denied \(")
HOME_DIR = re.compile(r"~([a-z_][a-z0-9_.-]*)?")
_SAFE_USER = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.+-]{0,63}$")
_SAFE_HOST = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._-]{0,254}$")
EXE_LOBBY = "exe.dev"
EXE_VM_DOMAIN = ".exe.xyz"
EXE_VMS_PRESENT_HOST_KEY_OF = EXE_LOBBY


@dataclass(frozen=True)
class Device:
    name: str
    kind: str = "local"
    host: str = ""
    dir: str = "~"
    port: int | None = None
    identity: str = ""
    jump: str = ""
    template: str = ""
    user: str = "root"
    egress: str = ""
    keep: bool = False
    exe_sandbox: bool = False
    note: str = ""
    via: Device | None = None
    known_hosts: str = ""
    turns: str = ""
    reach: str = ""

    @property
    def remote(self) -> bool:
        return self.kind != "local"

    @property
    def effective_reach(self) -> str:
        if self.reach:
            return self.reach
        if self.kind in ("proxmox", "exe") or self.exe_sandbox:
            return "socket"
        if self.kind == "ssh":
            return "tailnet"
        return ""

    def view(self) -> dict:
        return {"name": self.name, "kind": self.kind, "host": self.host, "dir": self.dir if self.remote else "",
                "template": self.template, "note": self.note}


LOCAL = Device("local", note="this machine")


class DeviceError(refusals.Invalid, RuntimeError):
    pass


class NoAnswer(DeviceError):
    pass


class NeverSent(DeviceError):
    pass


def _has_control(text: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text)


def validate_user(user: str) -> str:
    if not isinstance(user, str) or not user or _has_control(user) or not _SAFE_USER.fullmatch(user):
        raise DeviceError(f"invalid ssh user: {user!r}")
    return user


def validate_port(port: object) -> int | None:
    if port is None or port == "":
        return None
    if isinstance(port, bool):
        raise DeviceError(f"invalid ssh port: {port!r}")
    if isinstance(port, str):
        if not (port.isascii() and port.isdigit()):
            raise DeviceError(f"invalid ssh port: {port!r}")
        value = int(port)
    elif type(port) is int:
        value = port
    else:
        raise DeviceError(f"invalid ssh port: {port!r}")
    if not 1 <= value <= 65535:
        raise DeviceError(f"ssh port out of range: {value}")
    return value


def _validate_host_part(dest: str) -> str:
    if not dest or dest.startswith("-") or _has_control(dest):
        raise DeviceError(f"invalid ssh host: {dest!r}")
    if dest.startswith("[") and dest.endswith("]"):
        inner = dest[1:-1]
        try:
            ipaddress.IPv6Address(inner)
        except ValueError:
            raise DeviceError(f"invalid ssh IPv6 host: {dest!r}") from None
        return dest
    try:
        ipaddress.ip_address(dest)
        return dest
    except ValueError:
        pass
    if not _SAFE_HOST.fullmatch(dest):
        raise DeviceError(f"invalid ssh host: {dest!r}")
    return dest


def validate_destination(host: str) -> str:
    if not isinstance(host, str) or not host or _has_control(host) or any(ch.isspace() for ch in host):
        raise DeviceError(f"invalid ssh destination: {host!r}")
    if host.startswith("-"):
        raise DeviceError(f"ssh destination cannot start with '-': {host!r}")
    if "@" in host:
        user, sep, dest = host.partition("@")
        if not sep or "@" in dest:
            raise DeviceError(f"invalid ssh destination: {host!r}")
        validate_user(user)
        _validate_host_part(dest)
        return host
    _validate_host_part(host)
    return host


def validate_jump(jump: str) -> str:
    if not isinstance(jump, str):
        raise DeviceError(f"invalid ssh jump: {jump!r}")
    if not jump:
        return ""
    if _has_control(jump) or any(ch.isspace() for ch in jump):
        raise DeviceError(f"invalid ssh jump: {jump!r}")
    for hop in jump.split(","):
        if not hop:
            raise DeviceError(f"empty ssh jump hop in {jump!r}")
        if hop.startswith("["):
            host_part, sep, port_part = hop.partition("]:")
            if sep:
                validate_destination(host_part + "]")
                validate_port(port_part)
            else:
                validate_destination(hop)
        elif ":" in hop and hop.count(":") == 1:
            host_part, _, port_part = hop.partition(":")
            validate_destination(host_part)
            validate_port(port_part)
        else:
            validate_destination(hop)
    return jump


def _validate_path_arg(value: str, label: str, *, forbid_quotes: bool = False) -> str:
    if not isinstance(value, str) or _has_control(value) or (forbid_quotes and '"' in value):
        raise DeviceError(f"invalid ssh {label}: {value!r}")
    return value


def validate_device(d: Device, *, _seen: set[int] | None = None) -> None:
    if not isinstance(d, Device):
        raise DeviceError("expected Device")
    seen = set() if _seen is None else set(_seen)
    obj_id = id(d)
    if obj_id in seen:
        raise DeviceError(f"device {d.name}: cyclic via hop")
    seen.add(obj_id)
    if not isinstance(d.dir, str) or "\x00" in d.dir:
        raise DeviceError(f"device {d.name}: invalid dir")
    if d.reach and d.reach not in REACHES:
        raise DeviceError(f"device {d.name}: invalid reach {d.reach!r}")
    if not d.remote:
        if d.user:
            validate_user(d.user)
        return
    validate_user(d.user)
    validate_destination(d.host)
    validate_port(d.port)
    if d.known_hosts:
        _validate_path_arg(d.known_hosts, "known_hosts", forbid_quotes=True)
    if d.identity:
        _validate_path_arg(d.identity, "identity")
    if d.jump:
        validate_jump(d.jump)
    if d.via is not None:
        if not isinstance(d.via, Device) or not d.via.remote:
            raise DeviceError(f"device {d.name}: invalid via hop")
        validate_device(d.via, _seen=seen)


def is_exe_vm(host: str) -> bool:
    return host.rpartition("@")[2].lower().endswith(EXE_VM_DOMAIN)


def ssh_argv(d: Device, *, before_options: Sequence[str] = (), _seen: set[int] | None = None) -> list[str]:
    validate_device(d, _seen=_seen)
    for opt in before_options:
        if not isinstance(opt, str) or _has_control(opt):
            raise DeviceError(f"invalid ssh option: {opt!r}")
    argv = ["ssh", *before_options, *SSH_OPTIONS]
    if d.known_hosts:
        argv += ["-o", "StrictHostKeyChecking=yes", "-o", "GlobalKnownHostsFile=/dev/null", "-o", "KnownHostsCommand=none",
                 "-o", f"UserKnownHostsFile=\"{d.known_hosts.replace('%', '%%')}\""]
    if is_exe_vm(d.host):
        argv += ["-o", f"HostKeyAlias={EXE_VMS_PRESENT_HOST_KEY_OF}"]
    if d.port:
        argv += ["-p", str(d.port)]
    if d.identity:
        argv += ["-i", str(paths.expand(d.identity))]
    if d.jump:
        argv += ["-J", d.jump]
    if d.via:
        next_seen = ({id(d)} if _seen is None else {*_seen, id(d)})
        argv += ["-o", f"ProxyCommand={proxy_command(d.via, _seen=next_seen)}"]
    return [*argv, d.host]


def proxy_command(hop: Device, *, _seen: set[int] | None = None) -> str:
    ssh, *reach_hop = ssh_argv(hop, _seen=_seen)
    return f"{ssh} -W '[%h]:%p' {shlex.join(reach_hop).replace('%', '%%')}"


def remote_dir(path) -> str:
    text = str(path)
    if "\x00" in text:
        raise DeviceError("remote path cannot contain null byte")
    home, slash, rest = text.partition("/")
    if not HOME_DIR.fullmatch(home):
        return shlex.quote(text)
    return home + slash + (shlex.quote(rest) if rest else "")


def failure(res) -> str:
    return util.first_line(res.stderr or res.stdout or f"exit {res.returncode}", 300)

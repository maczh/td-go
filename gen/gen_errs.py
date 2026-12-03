#!/usr/bin/env python3
"""Generate errs' code table from TDengine's error definitions.

Two files describe one error:

  include/util/taoserror.h    #define TSDB_CODE_X TAOS_DEF_ERROR_CODE(mod, code)
  source/util/src/terror.c    TAOS_DEFINE_ERROR(TSDB_CODE_X, "human readable text")

The macro is the number, the table is the text tstrerror returns, and the two are
kept in sync by hand upstream, so a code can exist without a message (and does).
This generator reads both, resolves the alias defines, and emits constants plus
the reverse map.

Usage:
    ./gen/gen_errs.py [--src ~/Work/go/src/github.com/taosdata/TDengine] [--out DIR]
"""

import argparse
import os
import re
import shutil
import subprocess
import sys

DEFAULT_SRC = os.path.expanduser("~/Work/go/src/github.com/taosdata/TDengine")
DEFAULT_OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "errs")

DEF_RE = re.compile(r"^\s*#\s*define\s+(TSDB_CODE_\w+)\s+TAOS_DEF_ERROR_CODE\(\s*"
                    r"([^,)]+)\s*,\s*([^,)]+)\s*\)")
ALIAS_RE = re.compile(r"^\s*#\s*define\s+(TSDB_CODE_\w+)\s+(TSDB_CODE_\w+)\s*(//.*)?$")
PLAIN_RE = re.compile(r"^\s*#\s*define\s+(TSDB_CODE_\w+)\s+(-?\d+)\s*(//.*)?$")
ERR_RE = re.compile(r"TAOS_DEFINE_ERROR\(\s*(TSDB_CODE_\w+)\s*,\s*\"((?:[^\"\\]|\\.)*)\"\s*\)")

# taoserror.h's first section defines the module numbers that TAOS_DEF_ERROR_CODE
# shifts into bits 16..23.
MOD_RE = re.compile(r"^\s*#\s*define\s+(\w*OFF)\s+\(?\s*(0x[0-9A-Fa-f]+|\d+)\s*\)?")


def to_int(expr, syms):
    expr = expr.strip().rstrip("/").strip()
    if expr.startswith("0x") or expr.startswith("0X"):
        return int(expr, 16)
    if re.fullmatch(r"-?\d+", expr):
        return int(expr)
    up = expr.upper()
    if up == "TD_ERROR_NO_MODULE":
        # Not a real symbol; callers guard before reaching here.
        raise KeyError(expr)
    if expr in syms:
        return syms[expr]
    if up in syms:
        return syms[up]
    raise KeyError(expr)


def as_i32(v):
    v &= 0xFFFFFFFF
    return v - 0x100000000 if v >= 0x80000000 else v


def parse_header(path):
    """Return (values, aliases, order) for the codes taoserror.h declares."""
    with open(path) as f:
        lines = f.read().split("\n")

    syms = {}          # module constants and plain defines, for resolution
    values = {}        # TSDB_CODE_X -> int32
    aliases = {}       # TSDB_CODE_X -> TSDB_CODE_Y
    order = []

    # Modules are declared before the codes that use them, but resolve twice so
    # an out-of-order reference still works.
    for pass_no in (0, 1):
        for line in lines:
            m = MOD_RE.match(line)
            if m:
                try:
                    syms[m.group(1)] = to_int(m.group(2), syms)
                except KeyError:
                    pass
                continue
            m = PLAIN_RE.match(line)
            if m:
                try:
                    syms[m.group(1)] = int(m.group(2))
                except ValueError:
                    pass
                continue
            m = DEF_RE.match(line)
            if m:
                name, mod, code = m.group(1), m.group(2), m.group(3)
                if "TD_ERROR_NO_MODULE" in mod or "/" in mod + code:
                    continue
                try:
                    mv = to_int(mod, syms)
                    cv = to_int(code, syms)
                except KeyError:
                    if pass_no == 1:
                        sys.stderr.write("gen_errs: cannot resolve %s(%s, %s)\n"
                                         % (name, mod, code))
                    continue
                v = as_i32(0x80000000 | (mv << 16) | cv)
                if name not in values:
                    order.append(name)
                values[name] = v
                continue
            m = ALIAS_RE.match(line)
            if m:
                aliases.setdefault(m.group(1), m.group(2))

    for alias, target in aliases.items():
        if target in values:
            if alias not in values:
                order.append(alias)
            values[alias] = values[target]

    return values, aliases, order


def parse_messages(path):
    with open(path) as f:
        text = f.read()
    msgs = {}
    for m in ERR_RE.finditer(text):
        msgs.setdefault(m.group(1), decode_c_string(m.group(2)))
    return msgs


def decode_c_string(s):
    out = []
    i = 0
    while i < len(s):
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            n = s[i + 1]
            out.append({"n": "\n", "t": "\t", '"': '"', "\\": "\\"}.get(n, n))
            i += 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


def go_name(ident):
    """TSDB_CODE_RPC_NETWORK_UNAVAIL -> RpcNetworkUnavail."""
    words = ident.split("_")
    if words[0] == "TSDB" and words[1] == "CODE":
        words = words[2:]
    return "".join(w[:1].upper() + w[1:].lower() for w in words)


def group_of(name):
    """The subsystem a macro belongs to, from its name.

    TDengine 3.x numbers every code in one flat space -- the mod argument of
    TAOS_DEF_ERROR_CODE is 0 in all 1213 declarations -- so the only grouping a
    reader can use is the prefix the C name carries.
    """
    parts = name.split("_")
    if len(parts) >= 3 and parts[0] == "TSDB" and parts[1] == "CODE":
        return parts[2]
    return "OTHER"


def emit(values, aliases, order, msgs):
    out = []
    out.append("// Code generated by gen/gen_errs.py from TDengine's include/util/"
               "taoserror.h and source/util/src/terror.c. DO NOT EDIT.")
    out.append("")
    out.append("package errs")
    out.append("")

    by_group = {}
    for name in order:
        if name in values:
            by_group.setdefault(group_of(name), []).append(name)

    out.append("// One flat number space: the mod argument of TAOS_DEF_ERROR_CODE is 0 in")
    out.append("// every declaration, so the groups below come from the macro names. Values")
    out.append("// are negative because 0x80000000 is ORed in; a frame carries them as")
    out.append("// uint32, which is why errs.FromWire is the conversion to make.")
    for group in sorted(by_group):
        out.append("")
        out.append("// TSDB_CODE_%s_*" % group)
        out.append("const (")
        for name in by_group[group]:
            v = values[name]
            note = ""
            if name in aliases:
                note = " // = %s" % aliases[name]
            elif not msgs.get(name):
                note = " // no message upstream"
            out.append("\t%-46s Code = %-12d%s" % (go_name(name), v, note))
        out.append(")")

    out.append("")
    out.append("// messagesByCode is tstrerror's table: the text terror.c pairs with each")
    out.append("// code. Aliases that terror.c does not list are absent, and Code.String")
    out.append("// falls back to the hex value for those.")
    out.append("var messagesByCode = map[Code]string{")
    seen = set()
    for name in order:
        v = values.get(name)
        if v is None or v in seen:
            continue
        msg = msgs.get(name)
        if not msg:
            continue
        seen.add(v)
        out.append('\t%s: "%s",' % (go_name(name), msg))
    out.append("}")

    out.append("")
    out.append("// namesByCode maps a code to the macro the server's own logs use, which is")
    out.append("// what makes a captured taosd log searchable by the value td-go reports.")
    out.append("var namesByCode = map[Code]string{")
    seen = set()
    for name in order:
        v = values.get(name)
        if v is None or v in seen or name in aliases:
            continue
        seen.add(v)
        out.append('\t%s: "%s",' % (go_name(name), name))
    out.append("}")
    out.append("")
    return "\n".join(out)


def oracle_c(values, order, header):
    """A C program printing the compiler's value for every code.

    The numbers are assembled from module macros, so this is the only cheap way
    to catch a module constant the resolver guessed at.
    """
    lines = ["#include <stdio.h>", '#include "%s"' % os.path.realpath(header), "",
             "int main(void) {"]
    for name in order:
        if name in values:
            lines.append('    printf("%%s %%d\\n", "%s", (int) %s);' % (name, name))
    lines += ["    return 0;", "}", ""]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default=DEFAULT_SRC)
    ap.add_argument("--out", default=os.path.realpath(DEFAULT_OUT))
    ap.add_argument("--dump", action="store_true")
    ap.add_argument("--oracle-c", metavar="PATH",
                    help="write a C program that prints the compiler's own values")
    args = ap.parse_args()

    header = os.path.join(args.src, "include", "util", "taoserror.h")
    table = os.path.join(args.src, "source", "util", "src", "terror.c")
    for p in (header, table):
        if not os.path.exists(p):
            sys.exit("gen_errs: missing %s" % p)

    values, aliases, order = parse_header(header)
    msgs = parse_messages(table)

    if args.oracle_c:
        with open(args.oracle_c, "w") as f:
            f.write(oracle_c(values, order, header))
        print("wrote %s; compile with -I%s" %
              (args.oracle_c, os.path.dirname(os.path.realpath(header))))
        return

    if args.dump:
        for name in order:
            print("%s %d %s" % (name, values[name], msgs.get(name, "")))
        return

    body = emit(values, aliases, order, msgs)
    os.makedirs(args.out, exist_ok=True)
    dest = os.path.join(args.out, "codes_gen.go")
    with open(dest, "w") as f:
        f.write(body)
    with_c = sum(1 for n in order if msgs.get(n))
    print("wrote %s (%d codes, %d with messages, %d aliases)"
          % (dest, len(values), with_c, len(aliases)))
    if shutil.which("gofmt"):
        subprocess.run(["gofmt", "-w", dest], check=False)


if __name__ == "__main__":
    main()

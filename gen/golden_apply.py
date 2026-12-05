#!/usr/bin/env python3
"""Paste the golden fixtures into the Go tests that assert against them.

Every `gen/golden_*.py` prints `const goldXxx = "..."` blocks. This runs all of them, then replaces
each constant that already exists in the target files, so refreshing a fixture is one command
instead of a round of copy-paste that has, twice, produced a hex string no test could explain.

A fixture with no home is an error rather than a silent omission: the constant was generated for a
reason, so either a test needs it or the generator has drifted.

Usage:
    ./gen/golden_apply.py [file.go ...]      # defaults to the proto tests
"""

import glob
import re
import subprocess
import sys
import os

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_TARGETS = ['proto/createtb_test.go', 'proto/tag_test.go', 'proto/tablemeta_test.go',
                   'proto/submit_test.go', 'proto/submit_decode_test.go', 'proto/usedb_test.go',
                   'proto/route_test.go', 'proto/heartbeat_test.go', 'proto/tmq_test.go',
                   'proto/tmqsub_test.go', 'proto/tmqmeta_test.go', 'proto/tmqpoll_test.go',
                   'proto/tmqoffset_test.go']

# A constant as the generators emit it: quoted hex pieces, one per line, joined by a trailing `+`,
# optionally ending in a byte-count comment. Allowing exactly one newline between pieces is what keeps
# a refresh from eating the declaration that follows it.
PIECE = r'"[0-9a-fA-F ]+"(?: \+)?'
CONST = r'(?m)^const %s = ' + PIECE + r'(?:[ \t]*\n[ \t]*' + PIECE + r')*(?: // \d+ bytes)?'


def fixtures():
    found = {}
    for script in sorted(glob.glob(os.path.join(HERE, 'golden_*.py'))):
        if script == os.path.abspath(__file__):
            continue
        out = subprocess.run([script], check=True, capture_output=True, text=True).stdout
        for m in re.finditer(CONST.replace('%s', r'(\w+)'), out):
            # Read the hex from the whole match: group 2 is the repeating piece, and a repeated capture
            # group keeps only its last iteration.
            body = ''.join(re.findall(r'"([0-9a-fA-F ]+)"', m.group(0)))
            name = m.group(1)
            if name in found and found[name][0] != body.replace(' ', ''):
                print('%s is generated twice with different bytes' % name, file=sys.stderr)
                return None
            found[name] = (body.replace(' ', ''), m.group(0))
    return found


def main(targets):
    fx = fixtures()
    if fx is None:
        return 1
    placed = set()
    for path in targets:
        full = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
        if not os.path.exists(full):
            continue
        s = open(full).read()
        hits = []
        for name, (_, block) in fx.items():
            pat = re.compile(CONST % re.escape(name))
            m = pat.search(s)
            if not m:
                continue
            old = ''.join(re.findall(r'"([0-9a-fA-F ]+)"', m.group(0))).replace(' ', '')
            new = fx[name][0]
            s = pat.sub(lambda _: block, s)
            hits.append(name)
            placed.add(name)
            if old != new:
                print('%s: %s refreshed (%d -> %d bytes)' % (path, name, len(old) // 2, len(new) // 2))
        open(full, 'w').write(s)
        if hits:
            print('%s: %d fixtures' % (path, len(hits)))

    missing = sorted(set(fx) - placed)
    if missing:
        print('no test asserts on: %s' % ' '.join(missing), file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:] or DEFAULT_TARGETS))

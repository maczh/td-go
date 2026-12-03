#!/usr/bin/env python3
"""A second transcription of TDengine's submit encoders, for the goldens in proto's tests.

The frames this writes are the ones the Go tests assert against, and they are derived from the C
source rather than from proto/submit.go, so a bug in the Go encoder cannot be matched by a matching
bug in a test. Sources: tEncodeSubmitReq (tmsg.c:24254), tEncodeSSubmitTbData (tmsg.c:24087),
tEncodeColDataVersion0/1/2 (tdataformat.c:6505, :6634, :6651).

Fixtures A through E and H are frames td-go itself writes: their bytes are spelled out, grouped by
field, inside the cases of TestSubmitEncodeGolden, so a reader can see which byte is which. F and G are
the layouts td-go only reads -- version 0 and 3.4's version 2 -- and are pasted as constants into
proto/submit_decode_test.go. Run ./gen/golden_apply.py to refresh those.

Usage:
    ./gen/golden_submit.py            # prints the constants and the hex of every fixture
    make golden                       # pastes the constants into the tests

"""

import struct


def uleb(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)

def zig32(v):
    return (v << 1) ^ (v >> 31)

def zig64(v):
    return (v << 1) ^ (v >> 63)

def i32v(v):
    return uleb(zig32(v))

def i16v(v):
    return i32v(v)

def u64v(v):
    return uleb(v)

HAS_NONE, HAS_NULL, HAS_VALUE = 1, 2, 4

def bit1_size(n):
    return 0 if n == 0 else ((n - 1) >> 3) + 1

def bit2_size(n):
    return 0 if n == 0 else ((n - 1) >> 2) + 1

def col(cid, type_id, size, varlen, cells, cflag=0, version=1):
    """cells: list of ('v', bytes) | ('n', None) | ('x', None) for value/null/none

    Version 0 is the only layout with no cflag byte: tEncodeColDataVersion0 (tdataformat.c:6505) ends
    with the values, and it is tEncodeColDataVersion1 (:6634) that adds the byte after them.
    """
    flag = 0
    for k, _ in cells:
        flag |= {'v': HAS_VALUE, 'n': HAS_NULL, 'x': HAS_NONE}[k]
    out = bytearray()
    out += i16v(cid)
    out += bytes([type_id])
    out += i32v(len(cells))
    out += bytes([flag])
    n = len(cells)
    if flag in (HAS_NULL | HAS_NONE, HAS_VALUE | HAS_NONE, HAS_VALUE | HAS_NULL):
        bm = bytearray(bit1_size(n))
        for i, (k, _) in enumerate(cells):
            if flag == HAS_NULL | HAS_NONE:
                set_ = (k == 'n')
            else:
                set_ = (k == 'v')
            if set_:
                bm[i >> 3] |= 1 << (i & 7)
        out += bm
    elif flag == (HAS_VALUE | HAS_NULL | HAS_NONE):
        bm = bytearray(bit2_size(n))
        for i, (k, _) in enumerate(cells):
            v = {'x': 0, 'n': 1, 'v': 2}[k]
            bm[i >> 2] |= v << ((i & 3) * 2)
        out += bm
    if flag & HAS_VALUE:
        if varlen:
            off = 0
            for k, b in cells:
                out += struct.pack('<i', off)
                if k == 'v':
                    off += len(b)
            out += i32v(off)
            for k, b in cells:
                if k == 'v':
                    out += b
        else:
            for k, b in cells:
                out += (b if k == 'v' else bytes(size))
    if version >= 1:
        out += bytes([cflag])
    return bytes(out)

def scope(body):
    return struct.pack('<I', len(body)) + body


def col_v2(cid, type_id, size, varlen, cells, cflag=0):
    """tEncodeColData version 2 (tdataformat.c:6651): an int32 over the version-1 encoding."""
    body = col(cid, type_id, size, varlen, cells, cflag)
    return struct.pack('<I', 4 + len(body)) + body

def table(suid, uid, sver, cols, ctime, version=1):
    body = bytearray()
    body += i32v(0x2 | (version << 8))
    body += struct.pack('<q', suid)
    body += struct.pack('<q', uid)
    body += i32v(sver)
    body += u64v(len(cols))
    for c in cols:
        body += c
    body += struct.pack('<q', ctime)
    return scope(bytes(body))

def req(tables, vg_id):
    body = scope(u64v(len(tables)) + b''.join(tables))
    head = struct.pack('>IIq', 16 + len(body), vg_id, 1)
    return head + body

TS = 9
INT = 4
VARCHAR = 8

def ts(ms):
    return struct.pack('<q', ms)

def i32(v):
    return struct.pack('<i', v)

def hx(b):
    return b.hex()


def goconst(name, b):
    """Emit a Go constant the way gen/golden_apply.py expects to find and refresh one."""
    h = hx(b)
    parts = [h[i:i + 64] for i in range(0, len(h), 64)]
    body = ' +\n\t'.join('"%s"' % p for p in parts)
    print('\nconst %s = %s // %d bytes\n' % (name, body, len(b)))

# fixture A: one child table, timestamp + int columns, three rows, one NULL int
colsA = [
    col(1, TS, 8, False, [('v', ts(1700000000000)), ('v', ts(1700000001000)), ('v', ts(1700000002000))], cflag=1),
    col(2, INT, 4, False, [('v', i32(7)), ('n', None), ('v', i32(9))]),
]
A = req([table(256, 512, 3, colsA, 0)], 7)
print("A", len(A), hx(A))

# fixture B: var-length column with a leading, middle and trailing NULL
colsB = [col(1, VARCHAR, 0, True, [('n', None), ('v', b'ab'), ('n', None), ('v', b'cde'), ('n', None)])]
B = req([table(0, 3, 1, colsB, 0)], 1)
print("B", len(B), hx(B))

# fixture C: three kinds present -> two bits per row, 5 rows
colsC = [col(1, INT, 4, False, [('v', i32(1)), ('x', None), ('n', None), ('v', i32(4)), ('x', None)])]
C = req([table(0, 4, 1, colsC, 0)], 1)
print("C", len(C), hx(C))

# fixture D: only NULLs, so flag 0x2 with neither a bitmap nor a value area (tdataformat.c:6514, :6530)
colsD = [col(1, INT, 4, False, [('n', None)] * 5, cflag=2)]
D = req([table(0, 6, 2, colsD, 0)], 1)
print("D", len(D), hx(D))

# fixture E: only NONEs on a variable-width column, i.e. flag 0x1 and nothing else
colsE = [col(2, VARCHAR, 0, True, [('x', None), ('x', None)])]
E = req([table(0, 7, 1, colsE, 0)], 1)
print("E", len(E), hx(E))

# fixture F: the version-0 layout, which has no cflag byte after the values (tdataformat.c:6505)
F = req([table(256, 512, 3, [
    col(1, TS, 8, False, [('v', ts(1700000000000)), ('v', ts(1700000001000))], version=0),
    col(2, INT, 4, False, [('v', i32(7)), ('n', None)], version=0),
], 0, version=0)], 4)
goconst("goldSubmitColVersion0", F)

# fixture G: 3.4's version-2 layout, every column prefixed with its own length (tdataformat.c:6651)
G = req([table(9, 9, 1, [
    col_v2(1, INT, 4, False, [('v', i32(-2)), ('v', i32(3))], cflag=1),
    col_v2(2, VARCHAR, 0, True, [('n', None), ('v', b'hi')]),
], 0, version=2)], 2)
goconst("goldSubmitColVersion2", G)

# fixture H: NCHAR is UCS-4, four bytes per character and no terminator (tdef.h:63, osString.h:30),
# with one row NULL so the offsets repeat.
def ucs4(s):
    return b''.join(struct.pack('<i', ord(c)) for c in s)


colsH = [col(1, 10, 0, True, [('v', ucs4('ab')), ('n', None), ('v', ucs4('c'))])]
H = req([table(0, 8, 1, colsH, 0)], 1)
print("H", len(H), hx(H))

# flags varint for version 1 (258) and version 2 (259... no: 0x2|2<<8 = 514)
print("flags v1", hx(i32v(0x2 | (1 << 8))), "v2", hx(i32v(0x2 | (2 << 8))))
print("bit1 sizes", [bit1_size(n) for n in (0, 1, 7, 8, 9, 16)])
print("bit2 sizes", [bit2_size(n) for n in (0, 1, 3, 4, 5, 8)])

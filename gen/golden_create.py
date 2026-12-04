#!/usr/bin/env python3
"""A second transcription of TDengine's tag, metadata and create-table encoders.

The constants this prints are what proto/tag_test.go, proto/tablemeta_test.go,
proto/createtb_test.go and proto/submit_test.go assert against. They come from the C source, not from
the Go code, so agreement means two transcriptions agree rather than that one bug matches another.
Nothing here reads the Go code.

Sources, all verified against the worktree (3.4.4.2) and the ver-3.3.6.0 tag:
    tEncodeSVCreateTbReq        tmsg.c:21642      tEncodeSVCreateTbRsp        tmsg.c:22102
    tEncodeSVCreateTbBatchReq   tmsg.c:22054      tEncodeSVCreateTbBatchRsp   tmsg.c:20641
    tEncodeSTableMetaRsp        tmsg.c:12766      tSerializeSTableMetaRsp     tmsg.c:13303
    tEncodeSSchema/Ext/SColRef  tmsg.h:1845, :1886, :1900
    tTagNew / tPutTagVal        tdataformat.c:3247, :2975
    tEncodeSSubmitTbData        tmsg.c:24087      tEncodeSSubmitRsp2          tmsg.c:24420
    tSerializeSTableInfoReq     tmsg.c:13509

Usage:
    ./gen/golden_create.py > /tmp/out.txt

Run ./gen/golden_apply.py afterwards to paste the constants into the test files. Retyping them by
hand has twice produced a fixture that a test then reported as a decoder bug.

"""

import struct

FIXED_BYTES = {0: 1, 1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 6: 4, 7: 8, 9: 8, 11: 1, 12: 2, 13: 4, 14: 8, 17: 16, 21: 8}
# include/client/taos.h:35-56: NULL0 BOOL1 TINYINT2 SMALLINT3 INT4 BIGINT5 FLOAT6 DOUBLE7
# VARCHAR8 TIMESTAMP9 NCHAR10 ... JSON15 VARBINARY16 DECIMAL17 BLOB18 MEDIUMBLOB19 GEOMETRY20.

# TAG_FIXED_BYTES is the same table as tPutTagVal sees it. The one entry that differs is NULL:
# tDataTypes[TSDB_DATA_TYPE_NULL].bytes is 2 (ttypes.c:48, and the same row at the ver-3.3.6.0 tag),
# where a block's NULL column is a byte wide, because the row count lives in the flag rather than in the
# value area. A tag blob therefore spends two bytes on a NULL tag -- tPutTagVal copies
# tDataTypes[type].bytes out of the int64 (tdataformat.c:2993-2995, tag :1553-1558), and tGetTagVal
# advances by the same amount, so the width is what keeps every entry behind it aligned.
TAG_FIXED_BYTES = {**FIXED_BYTES, 0: 2}


def uleb(n):
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def i32v(v):
    return uleb((v << 1) ^ (v >> 31))


def i16v(v):
    return uleb((v << 1) ^ (v >> 15))


def u64v(v):
    return uleb(v)


class Enc:
    def __init__(self):
        self.b = bytearray()
        self.stack = []

    def raw(self, x):
        self.b += x
        return self

    def u8(self, v):
        self.b.append(v & 0xFF)
        return self

    def i8(self, v):
        self.b.append(v & 0xFF)
        return self

    def i16(self, v):
        self.b += struct.pack('<h', v)
        return self

    def i32(self, v):
        self.b += struct.pack('<i', v)
        return self

    def u32(self, v):
        self.b += struct.pack('<I', v)
        return self

    def i64(self, v):
        self.b += struct.pack('<q', v)
        return self

    def u64(self, v):
        self.b += struct.pack('<Q', v)
        return self

    def i32v(self, v):
        self.b += i32v(v)
        return self

    def i16v(self, v):
        self.b += i16v(v)
        return self

    def u32v(self, v):
        self.b += uleb(v)
        return self

    def u64v(self, v):
        self.b += u64v(v)
        return self

    def cstr(self, s):
        b = s.encode() + b'\x00'
        self.u32v(len(b))
        self.b += b
        return self

    def binary(self, b):
        self.u32v(len(b))
        self.b += b
        return self

    def start(self):
        self.stack.append(len(self.b))
        self.b += b'\x00\x00\x00\x00'
        return self

    def end(self):
        i = self.stack.pop()
        self.b[i:i + 4] = struct.pack('<I', len(self.b) - i - 4)
        return self

    def out(self):
        return bytes(self.b)


def is_var(t):
    # IS_VAR_DATA_TYPE, include/common/ttypes.h:301-304.
    return t in (8, 10, 15, 16, 18, 19, 20)


# ---- STag (tdataformat.c:3247) -------------------------------------------------------------
def stag(vals, is_json=False, version=1):
    """vals: list of (cid, key, type, value_bytes)."""
    if is_json:
        vals = sorted(vals, key=lambda v: v[1].encode() + b'\x00')  # tTagValJsonCmprFn = strcmp
    else:
        vals = sorted(vals, key=lambda v: v[0])  # tTagValCmprFn compares cid

    entries = []
    for cid, key, t, v in vals:
        if not is_var(t):
            # A fixed-width tag value occupies exactly tDataTypes[type].bytes bytes; the C code copies
            # that many out of an int64 (tdataformat.c:2993-2995), so a short fixture would be a lie.
            assert len(v) == TAG_FIXED_BYTES[t], (t, len(v), TAG_FIXED_BYTES[t])
        e = Enc()
        if is_json:
            e.cstr(key)
        else:
            e.i16v(cid)
        e.i8(t)
        if is_var(t):
            e.binary(v)
        else:
            e.raw(v)
        entries.append(e.out())

    sz = sum(len(e) for e in entries)          # value bytes, before header and idx
    large = 0 if sz <= 127 else 1              # INT8_MAX test, tdataformat.c:3266
    idxw = 2 if large else 1
    flags = (0x40 if is_json else 0) | (0x20 if large else 0)
    total = 9 + idxw * len(entries) + sz       # sizeof(STag) == 9, packed
    assert total <= 32767, total

    out = bytearray()
    out.append(flags)
    out += struct.pack('<hhi', total, len(entries), version)
    off = 0
    for e in entries:
        if large:
            out += struct.pack('<h', off)
        else:
            out.append(off)
        off += len(e)
    for e in entries:
        out += e
    return bytes(out)


# ---- SSchema / SSchemaExt / SColRef --------------------------------------------------------
def schema(enc, t, flags, nbytes, cid, name):
    enc.u8(t).i8(flags)
    enc.b += i32v(nbytes)   # tEncodeI32v
    enc.b += i16v(cid)      # tEncodeI16v
    enc.cstr(name)


def schema_ext(enc, cid, compress, typemod):
    enc.b += i16v(cid)
    enc.u32(compress).i32(typemod)


def col_ref(enc, has_ref, cid, db='', tb='', col=''):
    enc.i8(1 if has_ref else 0).i16(cid)
    if has_ref:
        enc.cstr(db).cstr(tb).cstr(col)


WITH_EXT_SCHEMA = {1, 3, 2, 8, 9}   # SUPER, NORMAL, CHILD, VIRTUAL_NORMAL, VIRTUAL_CHILD


def meta_fields(enc, m, tail34=True, stop_at='tagrefs'):
    """m: dict of STableMetaRsp. stop_at in ('colrefs', 'tagrefs')."""
    enc.cstr(m['tb']).cstr(m['stb']).cstr(m['db'])
    enc.i64(m['dbid']).i32(m['numTags']).i32(m['numCols'])
    enc.i8(m['precision']).i8(m['ttype']).i32(m['sver']).i32(m['tver'])
    enc.u64(m['suid']).u64(m['tuid']).i32(m['vgid'])
    for c in m['cols']:
        schema(enc, *c)
    for t in m['tags']:
        schema(enc, *t)
    if m['ttype'] in WITH_EXT_SCHEMA and m['numCols'] > 0:
        for c in m['cols']:
            schema_ext(enc, c[3], 0x0100, 0)   # cid, compress, typeMod
    enc.i8(1 if m.get('virtualStb') else 0)
    enc.i32(len(m.get('colRefs', [])))
    if m['ttype'] in (8, 9):
        for r in m.get('colRefs', []):
            col_ref(enc, *r)
    if stop_at == 'colrefs':
        return
    enc.i32(m.get('rver', 0)).i64(m.get('owner', 0)).u8(m.get('flag', 0)).i8(m.get('secure', 0))
    enc.i32(len(m.get('tagRefs', [])))
    if m['ttype'] in (8, 9):
        for r in m.get('tagRefs', []):
            col_ref(enc, *r)
    if not tail34:
        return
    # The 3.4-only remainder td-go does not model: series, hasInheritors, the two extension counts.
    enc.i32(0).i8(0).i32(len(m.get('colRefs', []))).i32(len(m.get('tagRefs', [])))


def serialize_meta(m, **kw):
    e = Enc().start()
    meta_fields(e, m, **kw)
    e.end()
    return e.out()


# ---- SVCreateTbReq (child arm) -------------------------------------------------------------
def create_tb_req(name, stb, suid, tagblob, tag_names, ttl=0, tail34=True):
    e = Enc().start()
    e.i32v(0).cstr(name).i64(0).i64(0).i32(ttl).i8(2).i32(-1)
    e.cstr(stb).u8(len(tag_names)).i64(suid).binary(tagblob)
    e.i32(len(tag_names))
    for n in tag_names:
        e.cstr(n)
    e.i32(0).i8(0)     # sqlLen, hasExtSchemas
    if tail34:
        e.i64(0).i8(0)  # txnId, txnStatus (3.4)
    return e.end().out()


def create_tb_batch(reqs, source=0):
    e = Enc().start()
    e.i32v(len(reqs))
    for r in reqs:
        e.raw(r)
    e.i8(source)
    return e.end().out()


# ---- responses -----------------------------------------------------------------------------
def create_tb_rsp(code, index, meta=None, tail34=True, stop_at='tagrefs', index_field=True):
    """One SVCreateTbRsp scope. index_field is the generation difference the decoder has to know
    about: tEncodeSVCreateTbRsp writes index after the metadata at tmsg.c:22110, and the same
    function at ver-3.3.6.0's tmsg.c:11195 stops at the metadata, which has no scope of its own."""
    e = Enc().start()
    e.i32(code).i32(1 if meta else 0)
    if meta:
        meta_fields(e, meta, tail34=tail34, stop_at=stop_at)
    if index_field:
        e.i32(index)
    return e.end().out()


def create_tb_batch_rsp(rsps):
    e = Enc().start()
    e.i32v(len(rsps))
    for r in rsps:
        e.raw(r)
    return e.end().out()


# ---- submit --------------------------------------------------------------------------------
def col(cid, t, cells, cflag=0, version=1):
    """cells: list of ('v', bytes) | ('n', None) | ('x', None) (value/null/none)."""
    e = Enc()
    flag = 0
    for k, _ in cells:
        flag |= {'v': 4, 'n': 2, 'x': 1}[k]
    e.b += i16v(cid)
    e.i8(t)
    e.b += i32v(len(cells))
    e.i8(flag)
    kinds = [k for k, _ in cells]
    if flag == 7:                            # three kinds -> 2 bits per row
        bm = bytearray((len(cells) + 3) // 4)
        for i, k in enumerate(kinds):
            bm[i >> 2] |= {'x': 0, 'n': 1, 'v': 2}[k] << ((i & 3) * 2)
        e.raw(bytes(bm))
    elif flag in (3, 5, 6):                  # two kinds -> 1 bit per row
        bm = bytearray((len(cells) + 7) // 8)
        for i, k in enumerate(kinds):
            setbit = (k == 'n') if flag == 3 else (k == 'v')
            if setbit:
                bm[i >> 3] |= 1 << (i & 7)
        e.raw(bytes(bm))
    if flag & 4:
        if is_var(t):
            off = 0
            for k, v in cells:
                e.i32(off)
                if k == 'v':
                    off += len(v)
            e.b += i32v(off)
            for k, v in cells:
                if k == 'v':
                    e.raw(v)
        else:
            w = FIXED_BYTES[t]
            for k, v in cells:
                e.raw(v if k == 'v' else b'\x00' * w)
    e.i8(cflag)
    return e.out()


def submit_tb(suid, uid, sver, cols, ctime=0, create=None):
    e = Enc().start()
    flags = 0x2 | (1 << 8)
    if create:
        flags |= 0x1
    e.i32v(flags)
    if create:
        e.raw(create)
    e.i64(suid).i64(uid).b += i32v(sver)
    e.u64v(len(cols))
    for c in cols:
        e.raw(c)
    e.i64(ctime)
    return e.end().out()


def submit(vgid, tables):
    body = Enc().start()
    body.u64v(len(tables))
    for t in tables:
        body.raw(t)
    body.end()
    b = body.out()
    total = 16 + len(b)
    return struct.pack('>ii', total, vgid) + struct.pack('>q', 1) + b


def h(b):
    return ' '.join(b[i:i + 12].hex() for i in range(0, len(b), 12))


def table_info_req(db, tb, vgid, auto_create=False, txn=0):
    e = Enc().start()
    e.cstr(db).cstr(tb).u8(0).u8(1 if auto_create else 0).i64(txn)
    body = e.end().out()
    return struct.pack('>ii', len(body) + 8, vgid) + body


FIXTURES = {}


def emit_go():
    """Print the fixtures as Go constants so no hex is ever hand-copied."""
    for name in sorted(FIXTURES):
        hexs = FIXTURES[name]
        pieces = [hexs[i:i + 64] for i in range(0, len(hexs), 64)]
        if len(pieces) == 1:
            print(f'const {name} = "{pieces[0]}" // {len(hexs) // 2} bytes')
        else:
            print(f'const {name} = "{pieces[0]}" +')
            for q in pieces[1:-1]:
                print(f'\t"{q}" +')
            print(f'\t"{pieces[-1]}" // {len(hexs) // 2} bytes')
        print()


def put(name, b):
    FIXTURES[name] = b.hex()
    return b


if __name__ == '__main__':
    put('goldTableInfoMnode', table_info_req('d', 't1', 0))
    put('goldTableInfoVnode', table_info_req('d', 't1', 7, auto_create=True, txn=9))

    put('goldTagsTimestampVarChar', stag([(1, '', 9, struct.pack('<q', 1700000000000)), (2, '', 8, b'hey')]))
    put('goldTagsJSON', stag([(0, 'beta', 8, b'x'), (0, 'alpha', 5, struct.pack('<q', 7))], is_json=True))
    put('goldTagsLarge', stag([(1, '', 8, b'z' * 100), (2, '', 8, b'y' * 60)]))
    # A NULL between two values: the entry behind it starts where the NULL's two-byte slot ends, so this
    # fixture is the one that catches a driver that wrote one byte for it.
    put('goldTagsNull', stag([(1, '', 9, struct.pack('<q', 1700000000000)),
                             (2, '', 0, b'\x00\x00'),
                             (3, '', 4, struct.pack('<i', -7))]))

    meta = dict(tb='t1', stb='st', db='d', dbid=100, numTags=2, numCols=3,
                precision=0, ttype=2, sver=5, tver=1, suid=256, tuid=512, vgid=7,
                cols=[(9, 0, 8, 1, 'ts'), (6, 0, 4, 2, 'cur'), (8, 0, 16, 3, 'note')],
                tags=[(8, 1, 8, 4, 'gid'), (5, 1, 8, 5, 'loc')])
    put('goldMeta336', serialize_meta(meta, stop_at='colrefs'))
    put('goldMeta344', serialize_meta(meta))

    vmeta = dict(tb='v1', stb='vs', db='d', dbid=100, numTags=1, numCols=2, precision=1, ttype=9,
                 sver=1, tver=2, suid=7, tuid=8, vgid=3, virtualStb=True, rver=11, owner=99, flag=5, secure=1,
                 cols=[(9, 0, 8, 1, 'ts'), (6, 0, 4, 2, 'cur')], tags=[(8, 1, 8, 3, 'gid')],
                 colRefs=[(1, 1, 'src', 'st', 'ts'), (0, 2, '', '', '')],
                 tagRefs=[(1, 3, 'src', 'st', 'gid')])
    put('goldMetaVirtual', serialize_meta(vmeta))

    tags = stag([(4, '', 8, b'sf'), (5, '', 5, struct.pack('<q', 42))])
    put('goldTagsChild', tags)
    req = create_tb_req('t1', 'st', 256, tags, ['gid', 'loc'])
    put('goldCreateReq', req)
    put('goldCreateReq336', create_tb_req('t1', 'st', 256, tags, ['gid', 'loc'], tail34=False))
    put('goldCreateBatch', create_tb_batch([req, req]))

    rsp344 = create_tb_rsp(0, 3, meta)
    put('goldCreateRsp344', rsp344)
    rsp336 = create_tb_rsp(0, 3, meta, tail34=False, stop_at='colrefs', index_field=False)
    put('goldCreateRsp336', rsp336)
    noMeta = create_tb_rsp(513, 0)
    put('goldCreateRspNoMeta', noMeta)
    # A 3.3.6.0 refusal is 4 bytes shorter: the index is the field that generation does not write.
    noMeta336 = create_tb_rsp(513, 0, index_field=False)
    put('goldCreateRspNoMeta336', noMeta336)
    put('goldCreateBatchRsp', create_tb_batch_rsp([rsp344, noMeta]))

    c1 = col(1, 9, [('v', struct.pack('<q', 1700000000000)), ('v', struct.pack('<q', 1700000001000))], cflag=1)
    c2 = col(2, 4, [('v', struct.pack('<i', 7)), ('n', None)])
    put('goldSubmitAutoCreate', submit(9, [submit_tb(256, 0, 5, [c1, c2], create=req)]))

    # SSubmitRsp2 for a write that auto-created two tables: tEncodeSSubmitRsp2 (worktree tmsg.c:24420,
    # tag 12684 -- identical field order in both) writes the row count and then the SVCreateTbRsp list,
    # each entry carrying its own scope.
    e = Enc().start()
    e.i32v(2).u64v(2)
    e.raw(rsp344)
    e.raw(noMeta)
    put('goldSubmitRspAutoCreate', e.end().out())

    # The same answer from a 3.3.6.0 vnode: tEncodeSSubmitRsp2 is byte-identical across the two (compare
    # worktree tmsg.c:24420 with tag ver-3.3.6.0's tmsg.c:12684), so the whole difference sits inside each
    # SVCreateTbRsp -- no metadata tail fields and no index.
    e = Enc().start()
    e.i32v(2).u64v(2)
    e.raw(rsp336)
    e.raw(create_tb_rsp(513, 0, index_field=False))
    put('goldSubmitRspAutoCreate336', e.end().out())

    emit_go()

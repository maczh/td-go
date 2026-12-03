#!/usr/bin/env python3
"""A second transcription of TDengine's USE DB codecs and of the write-path routing hash.

The constants this prints are what proto/usedb_test.go and proto/route_test.go assert against. They
come from the C source, not from the Go code, so agreement means two transcriptions agree rather
than that one bug matches another. Nothing here reads the Go code.

Sources, all verified against the worktree (3.4.4.2) and the ver-3.3.6.0 tag:
    tSerializeSUseDbReq       tmsg.c:8344       tDeserializeSUseDbReq     tmsg.c:8369
    tSerializeSUseDbRspImp    tmsg.c:11024      tDeserializeSUseDbRspImp  tmsg.c:11124
    tEncodeSEpSet             tmsg.c:238        tEncodeCStrWithLen        tencode.h:248
    mndExtractDbInfo          mndDb.c:2480      mndProcessUseDbReq        mndDb.c:2508
    MurmurHash3_32            thashutil.c:76    taosGetTbHashVal          tutil.h:307 (tag :228)
    ctgGetHashFunction        ctgUtil.c:1286    ctgGetVgInfoFromHashValue ctgUtil.c:1383
    ctgVgInfoComp             ctgUtil.c:1358    ctgHashValueComp          ctgUtil.c:1370
    vnodeValidateTableHash    vnodeCfg.c:506    create-table hash check   vnodeSvr.c:1984
    mndCheckDbCfg hash bounds mndDb.c:571       mndCreateDb adjustment    mndDb.c:1131

Four things this transcription exists to keep honest:

  * 3.3.6.0 stops after stateTs, 3.4 appends `flags` and `precision` behind tDecodeIsEnd guards, so
    the difference must be a tail and nothing else -- exactly the property the 3.4 decoder relies on.
  * The hash input is the *full* table name, `acctId.db.tbname`. The vnode proves it: it hashes
    `config.dbname + "." + req->name` and refuses a write outside its own range with
    VND_HASH_MISMATCH (vnodeSvr.c:1984, vnodeCfg.c:516), and its dbname is the mnode's full db name
    (mndVgroup.c:391, vmHandle.c:320). Every client-side call site agrees (ctgUtil.c:1405-1415,
    dataInserter.c:3021). The database's hashPrefix/hashSuffix reach the wire already adjusted for
    that prefix -- mndCreateDb adds strlen(fullDbName)+1 to them (mndDb.c:1131-1139) -- so a client
    uses the response's values verbatim rather than counting from the table name.
  * `taosGetTbHashVal` takes a `method` argument and never reads it, and `ctgGetHashFunction` returns
    MurmurHash3_32 for every method (ctgUtil.c:1286-1293): routing is MurmurHash3_32 with seed
    0x12345678 whatever the database's hashMethod says. The reference form of the hash below is
    written from the published algorithm rather than from the C file, and the two must agree.
  * 3.3.6.0 and 3.4 differ inside the branch where both prefix and suffix are negative: 3.4 clamps to
    the buffer, 3.3 (tag tutil.h:236-246) does not and hashes an uninitialized tail when the name is
    shorter than -prefix - suffix. The vectors below avoid that corner because no answer is right.

Usage:
    ./gen/golden_usedb.py > /tmp/out.txt

Run ./gen/golden_apply.py afterwards to paste the constants into the test files.
"""

import struct

MAX_REPLICA = 5          # TSDB_MAX_REPLICA, tdef.h:546
FQDN_LEN = 128           # TSDB_FQDN_LEN -> TD_FQDN_LEN, tdef.h:440 / osDef.h:280
DB_FNAME_LEN = 11 + 65 + 1     # TSDB_DB_FNAME_LEN, tdef.h:316
TABLE_FNAME_LEN = DB_FNAME_LEN + 193 + 1  # TSDB_TABLE_FNAME_LEN, tdef.h:338


def uleb(n):
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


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

    def u16(self, v):
        self.b += struct.pack('<H', v)
        return self

    def u32(self, v):
        self.b += struct.pack('<I', v)
        return self

    def i64(self, v):
        self.b += struct.pack('<q', v)
        return self

    def u32v(self, v):
        self.b += uleb(v)
        return self

    def cstr(self, s):
        b = s.encode() + b'\x00'
        self.u32v(len(b))       # tEncodeCStr -> tEncodeCStrWithLen(strlen) -> tEncodeBinary (tencode.h:233)
        self.b += b
        return self

    def cstr_with_len(self, s, n):
        """tEncodeCStrWithLen over a fixed char array: the length says n + 1 and n + 1 bytes follow,
        so the terminator sits one past the array's own bytes (tencode.h:248-253)."""
        b = s.encode()
        assert len(b) < n, (s, n)     # a full n-byte array leaves no room for the NUL
        self.u32v(n + 1)
        self.b += b + b'\x00' * (n - len(b))
        self.b += b'\x00'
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


def epset(e, in_use, eps):
    """tEncodeSEpSet (tmsg.c:238): two counts, then all MAX_REPLICA slots whether used or not."""
    assert 0 <= in_use < MAX_REPLICA, in_use
    assert 0 < len(eps) <= MAX_REPLICA, eps
    assert in_use < len(eps), (in_use, eps)
    e.i8(in_use).i8(len(eps))
    at = len(e.b)
    for i in range(MAX_REPLICA):
        port, fqdn = eps[i] if i < len(eps) else (0, '')
        e.u16(port)
        e.cstr_with_len(fqdn, FQDN_LEN)
    # A vgroup's endpoints have a fixed size on the wire whatever is in them, which is what lets a
    # caller step over a set it has no use for.
    assert len(e.b) - at == EPSET_BYTES - 2, (len(e.b) - at, EPSET_BYTES)


EPSET_BYTES = 2 + MAX_REPLICA * (2 + 2 + FQDN_LEN + 1)   # transport.EpSetLen says the same number


# ---- MurmurHash3_32 ------------------------------------------------------------------------

MASK = 0xFFFFFFFF


def rotl32(x, r):
    return ((x << r) | (x >> (32 - r))) & MASK


def murmur_td(data):
    """thashutil.c:76, transcribed line for line."""
    nblocks = len(data) >> 2
    h1 = 0x12345678
    c1, c2 = 0xCC9E2D51, 0x1B873593

    for i in range(nblocks):
        k1 = struct.unpack_from('<I', data, i * 4)[0]
        k1 = (k1 * c1) & MASK
        k1 = rotl32(k1, 15)
        k1 = (k1 * c2) & MASK
        h1 ^= k1
        h1 = rotl32(h1, 13)
        h1 = (h1 * 5 + 0xE6546B64) & MASK

    tail = data[nblocks * 4:]
    k1 = 0
    rem = len(data) & 3
    if rem >= 3:
        k1 ^= tail[2] << 16
    if rem >= 2:
        k1 ^= tail[1] << 8
    if rem >= 1:
        k1 ^= tail[0]
        k1 = (k1 * c1) & MASK
        k1 = rotl32(k1, 15)
        k1 = (k1 * c2) & MASK
        h1 ^= k1

    h1 ^= len(data)
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & MASK
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & MASK
    h1 ^= h1 >> 16
    return h1


def murmur_ref(data, seed=0):
    """The published MurmurHash3_x86_32, written from the algorithm's canonical description rather
    than from the C file, used only to catch a transcription slip in murmur_td."""
    h1 = seed
    c1, c2 = 0xCC9E2D51, 0x1B873593
    length = len(data)
    nblocks = length // 4

    for i in range(nblocks):
        k1 = int.from_bytes(data[i * 4:i * 4 + 4], 'little')
        k1 = (k1 * c1) & MASK
        k1 = rotl32(k1, 15)
        k1 = (k1 * c2) & MASK
        h1 ^= k1
        h1 = rotl32(h1, 13)
        h1 = (h1 * 5 + 0xE6546B64) & MASK

    tail = data[nblocks * 4:]
    k1 = 0
    if len(tail) >= 3:
        k1 ^= tail[2] << 16
    if len(tail) >= 2:
        k1 ^= tail[1] << 8
    if len(tail) >= 1:
        k1 ^= tail[0]
        k1 = (k1 * c1) & MASK
        k1 = rotl32(k1, 15)
        k1 = (k1 * c2) & MASK
        h1 ^= k1

    h1 ^= length
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & MASK
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & MASK
    h1 ^= h1 >> 16
    return h1


def tb_hash_val(name, prefix=0, suffix=0):
    """taosGetTbHashVal (tutil.h:307), 3.4 branch with the clamping the 3.3 code lacks."""
    data = name.encode()
    tblen = len(data)
    if (prefix == 0 and suffix == 0) or tblen <= (prefix + suffix) or \
            tblen <= -1 * (prefix + suffix) or prefix * suffix < 0:
        return murmur_td(data)
    if prefix > 0 or suffix > 0:
        sliced = data[prefix:tblen - suffix]
        # C hashes exactly tblen - prefix - suffix bytes; a Python slice that comes up short would
        # silently disagree with the server, and the guards above are what keep it from happening.
        assert len(sliced) == tblen - prefix - suffix, (name, prefix, suffix)
        return murmur_td(sliced)

    buf = bytearray(TABLE_FNAME_LEN)
    offset = 0
    avail = TABLE_FNAME_LEN
    if prefix < 0:
        want = -prefix
        n = want if want < avail - 1 else avail - 1
        if n > 0:
            buf[0:n] = data[0:n]
            offset = n
            avail -= offset
        else:
            buf[0:avail - 1] = data[0:avail - 1]
    if suffix < 0 and avail > 0:
        want = -suffix
        n = want if want < avail - 1 else avail - 1
        if n > 0:
            buf[offset:offset + n] = data[tblen + suffix:tblen + suffix + n]
            offset += n
    return murmur_td(bytes(buf[:offset]))


# ---- messages ------------------------------------------------------------------------------

def use_db_req(db, db_id, vg_version, num_of_table=0, state_ts=0):
    e = Enc().start()
    e.cstr(db).i64(db_id).i32(vg_version).i32(num_of_table).i64(state_ts)
    return e.end().out()


def use_db_rsp(db, uid, vg_version, hash_prefix, hash_suffix, hash_method, vgs, err_code,
               state_ts, flags=None, precision=None):
    """vgs: list of (vgId, hashBegin, hashEnd, (inUse, [(port, fqdn), ...]), numOfTable)."""
    e = Enc().start()
    e.cstr(db).i64(uid).i32(vg_version).i32(len(vgs))
    e.i16(hash_prefix).i16(hash_suffix).i8(hash_method)
    for vg_id, hb, he, (in_use, eps), ntables in vgs:
        e.i32(vg_id).u32(hb).u32(he)
        epset(e, in_use, eps)
        e.i32(ntables)
    e.i32(err_code).i64(state_ts)
    if flags is not None:
        e.u8(flags)
    if precision is not None:
        e.i8(precision)
    return e.end().out()


FIXTURES = {}


def put(name, b):
    FIXTURES[name] = b.hex()
    return b


def emit_go():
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


if __name__ == '__main__':
    # The routing hash has to be right for both transcriptions, so compare the line-by-line port
    # against the canonical algorithm before either reaches a fixture.
    for probe in [b'', b'1.d.t1', b'1.d.a-very-long-child-table-name-0123456789', b'\x00\x01\x02']:
        assert murmur_td(probe) == murmur_ref(probe, 0x12345678), probe

    put('goldUseDbReq', use_db_req('1.d', 100, -1))
    put('goldUseDbReqStale', use_db_req('1.d', 100, 7, num_of_table=3, state_ts=1700000000000))

    # Each entry is (vgId, hashBegin, hashEnd, (inUse, [(port, fqdn), ...]), numOfTable). The three
    # ranges tile the whole 32-bit space, which is what makes the binary search in
    # ctgGetVgInfoFromHashValue well defined.
    vgs = [
        (3, 0, 1431655765, (0, [(6030, 'dnode1')]), 1),
        (4, 1431655766, 2863311531, (1, [(6030, 'dnode2'), (6030, 'dnode3')]), 2),
        (5, 2863311532, 4294967295, (4, [(6030, 'd%d' % i) for i in range(5)]), 0),
    ]
    # The two shapes td-go has to read as one: 3.3.6.0 stops after stateTs, 3.4 adds flags and
    # precision behind tDecodeIsEnd guards.
    put('goldUseDbRsp336', use_db_rsp('1.d', 100, 7, 0, 0, 0, vgs, 0, 1700000000000))
    put('goldUseDbRsp344', use_db_rsp('1.d', 100, 7, 0, 0, 0, vgs, 0, 1700000000000,
                                      flags=1, precision=1))
    # vgNum 0 is not an empty database: mndExtractDbInfo answers with no vgroups when the caller's
    # vgVersion, dbId, numOfTable and stateTs all still match.
    put('goldUseDbRspCurrent', use_db_rsp('1.d', 100, 7, 0, 0, 0, [], 0, 1700000000000,
                                          flags=0, precision=0))

    # Routing vectors, as records the test decodes rather than as prose: [u8 nameLen][name]
    # [i8 prefix][i8 suffix][u32le hash]. Covering the plain path, both prefix/suffix signs, the
    # degenerate slice that falls back to hashing the whole name, and names on either side of the
    # 4-byte block boundary the tail switch depends on.
    names = ['1.d.t1', '1.d.measurement_7', '1.d.a', '1.d.ab', '1.d.abc', '1.d.abcd', '1.d.abcde',
             'information_schema.m1', '1.d.t2']
    records = bytearray()
    cases = [(n, 0, 0) for n in names]
    cases += [('1.d.prefixme', 7, 0), ('1.d.suffixme', 0, -4), ('1.d.bothends', 5, -5),
              ('1.d.weird', -3, 4), ('1.d.negativeboth', -6, -6), ('1.d.overlapping', 9, -9),
              ('1.d.tailcut', 0, 3), ('1.d.bothpos', 2, 2), ('1.d.short', 5, 5), ('', 0, 0)]
    for name, p, s in cases:
        h = tb_hash_val(name, p, s)
        rec = bytes([len(name)]) + name.encode() + struct.pack('<bbI', p, s, h)
        records += rec
    put('goldHashVectors', bytes(records))

    emit_go()

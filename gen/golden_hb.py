#!/usr/bin/env python3
"""A second transcription of TDengine's heartbeat codecs.

The constants this prints are what proto/heartbeat_test.go asserts against. They come from the C source,
not from the Go code, so agreement means two transcriptions agree rather than that one bug matches another.
Nothing here reads the Go code.

Sources, all verified against the worktree (3.4.4.2) and the ver-3.3.6.0 tag:
    tSerializeSClientHbReq        tmsg.c:410          ver-3.3.6.0 tmsg.c:246
    tSerializeSClientHbBatchReq   tmsg.c:755          ver-3.3.6.0 tmsg.c:492
    tSerializeSClientHbRsp        tmsg.c:658          ver-3.3.6.0 tmsg.c:413
    tSerializeSClientHbBatchRsp   tmsg.c:821          ver-3.3.6.0 tmsg.c:558
    tSerializeSMonitorParas       tmsg.c:91
    tEncodeSKv                    tmsg.h:7040         tEncodeSClientHbKey tmsg.h:7067
    tSerializeIpRange             tmsg.c:4213         tEncodeSQueryNodeLoad tmsg.c:268
    tEncodeSEpSet                 tmsg.c:238

Three things this transcription exists to keep honest:

  *  A report is wrapped in its own length prefix on 3.4 and on 3.3.6.0 it is not (the tag's serializer has
     no tStartEncode). The two are not interchangeable, so both shapes are printed from one description of
     the same connection rather than typed twice.
  *  The application block is conditional on the connection type: 3.3.6.0 writes it for QUERY alone, 3.4 for
     QUERY and TMQ. A UDF report therefore carries a key, the kv count and the tail, and nothing between.
  *  SAppClusterSummary has ten fields and the encoder writes nine: numOfQueryReq never reaches the wire,
     so a transcription that followed the struct rather than the function would insert eight bytes no
     server expects.

Usage:
    ./gen/golden_hb.py > /tmp/out.txt

Run ./gen/golden_apply.py afterwards to paste the constants into the test files.
"""

import struct

FIXTURES = {}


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

    def i8(self, v):
        self.b.append(v & 0xFF)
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

    def u32v(self, v):
        self.b += uleb(v)
        return self

    def cstr(self, s):
        b = (s if isinstance(s, bytes) else s.encode()) + b'\x00'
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


def put(name, b):
    FIXTURES[name] = b.hex()
    return b


# ---- the pieces ---------------------------------------------------------------------------

# CONN_TYPE__* (tmsg.h:156-162)
QUERY, TMQ, UDF = 1, 2, 3

# HEARTBEAT_KEY_* (tmsg.h:165-174)
KEY_DBINFO, KEY_TMQ, KEY_TXN_KEEPALIVE = 2, 4, 8


# The char-array capacities the strings of a report are stored in (tmsg.h:6912-6930). The client fills each
# one with tstrncpy -- strncpy over the size, then a forced NUL at size-1 (osString.h:82-87) -- so the wire
# never carries more than size-1 characters, and the server's tDecodeCStrTo refuses anything longer than the
# destination once its terminator is counted (tencode.h:494-501).
USER_LEN, APP_LEN, TOKEN_LEN, VER_LEN = 24, 24, 32, 32       # TSDB_USER_LEN, TSDB_APP_NAME_LEN, TSDB_TOKEN_NAME_LEN, TSDB_VERSION_LEN
CINFO_LEN, SQL_LEN, FQDN_LEN, STATUS_LEN = 256, 2048, 128, 32  # CONNECTOR_INFO_LEN, TSDB_SHOW_SQL_LEN, TSDB_FQDN_LEN, TSDB_JOB_STATUS_LEN


def cut(s, size):
    """What tstrncpy(dst, src, sizeof(dst)) leaves in dst, as the bytes tEncodeCStr would write."""
    b = s.encode()
    return b[:size - 1]


def kv(key, val):
    """tEncodeSKv (tmsg.h:7040): the id, the byte count, then the bytes with a varint length of their own."""
    e = Enc()
    e.i32(key).i32(len(val)).binary(val)
    return e.out()


def sepset(in_use, eps):
    """tEncodeSEpSet (tmsg.c:238): all TSDB_MAX_REPLICA slots travel, only numOfEps of them mean anything."""
    e = Enc()
    e.i8(in_use).i8(len(eps))
    for i in range(5):  # TSDB_MAX_REPLICA (tdef.h:546, and the same 5 at ver-3.3.6.0's tdef.h:380)
        port, fqdn = eps[i] if i < len(eps) else (0, '')
        e.b += struct.pack('<H', port)
        # tEncodeCStrWithLen(x, TSDB_FQDN_LEN) writes the whole capacity plus a terminator, so an unused
        # slot is 128 zero bytes and a NUL rather than an empty string.
        e.u32v(129)
        e.b += fqdn.encode()[:128].ljust(128, b'\x00') + b'\x00'
    return e.out()


def app_section(a, tail):
    """The nine summary fields tSerializeSClientHbReq writes (tmsg.c:414-426); numOfQueryReq is not one of
    them, whatever the struct says."""
    e = Enc()
    e.i64(a['id']).i32(a['pid']).cstr(cut(a['name'], APP_LEN)).i64(a['start'])
    for v, signed in ((a['inserts'], False), (a['rows'], False), (a['insertUs'], True), (a['insertBytes'], True),
                      (a['fetchBytes'], False), (a['queryUs'], False), (a['slow'], False), (a['total'], False),
                      (a['current'], False)):
        (e.i64(v) if signed else e.u64(v))
    return e.out()


def query_block(q, tail):
    e = Enc()
    e.u32(q['connId']).i32(len(q['descs']))
    for d in q['descs']:
        e.cstr(cut(d['sql'], SQL_LEN)).u64(d['queryId']).i64(d['us']).i64(d['stime']).i64(d['rid'])
        e.i8(1 if d['stable'] else 0).i8(1 if d['sub'] else 0).cstr(cut(d['fqdn'], FQDN_LEN))
        e.i32(len(d['subs'])).i32(len(d['subs']))
        for s in d['subs']:
            e.i64(s['tid']).cstr(cut(s['status'], STATUS_LEN))
            if tail:
                e.i64(s['start'])
        if tail:
            e.i32(d['phase']).i64(d['phaseStart'])
    return e.out()


def ip_range(r):
    """tSerializeIpRange (tmsg.c:4213), read here with supportNeg=true as the heartbeat path calls it."""
    e = Enc()
    e.i8(1 if r['v6'] else 0).i8(1 if r['neg'] else 0)
    if r['v6']:
        e.u64(r['addr'][0]).u64(r['addr'][1]).u32(r['mask'])
    else:
        e.u32(r['ip']).u32(r['mask'])
    return e.out()


def hb_req(req, tail):
    """tSerializeSClientHbReq (tmsg.c:410) and its 3.3.6.0 twin (tag tmsg.c:246). The generation decides
    whether the report is scoped, whether a sub-task's start time exists, and where the strings stop."""
    body = Enc()
    body.i64(req['rid']).i8(req['conn'])
    if req['conn'] == QUERY or (tail and req['conn'] == TMQ):
        body.raw(app_section(req['app'], tail))
        if req['query'] is None:
            body.i32(0)
        else:
            body.i32(1).raw(query_block(req['query'], tail))
    body.i32(len(req['info']))
    for k, v in req['info']:
        body.raw(kv(k, v))
    body.u32(req['userIp']).cstr(cut(req['userApp'], APP_LEN))
    if not tail:
        return body.out()
    body.raw(ip_range(req['dualIp']))
    body.cstr(cut(req['sVer'], VER_LEN)).cstr(cut(req['cInfo'], CINFO_LEN))
    body.cstr(cut(req['user'], USER_LEN)).cstr(cut(req['token'], TOKEN_LEN)).i32(req['passVer'])
    return scope(body.out())


def scope(body):
    return struct.pack('<I', len(body)) + body


def batch_req(reqs, tail, req_id, white_ver):
    e = Enc().start()
    e.i64(req_id).i32(len(reqs))
    for r in reqs:
        e.raw(hb_req(r, tail))
    e.i64(white_ver)
    return e.end().out()


# ---- the connection being reported --------------------------------------------------------

REPORT = {
    'rid': 0x1234567890,
    'conn': QUERY,
    'app': {'id': 0xABCDEF, 'pid': 4242, 'name': 'td-go-demo', 'start': 1700000000123,
            'inserts': 17, 'rows': 34000, 'insertUs': 220, 'insertBytes': 912000, 'fetchBytes': 0,
            'queryUs': 15, 'slow': 1, 'total': 20, 'current': 2},
    'query': {'connId': 0x0A0B0C0D, 'descs': [
        {'sql': 'select * from meters', 'queryId': 999, 'us': 12345, 'stime': 1700000000200, 'rid': 55,
         'stable': True, 'sub': False, 'fqdn': 'node1', 'phase': 3, 'phaseStart': 1700000000260,
         'subs': [{'tid': 7, 'status': 'exec', 'start': 1700000000250}]}]},
    'info': [(KEY_DBINFO, b'\x01\x02\x03'), (KEY_TXN_KEEPALIVE, struct.pack('<q', 4242))],
    'userIp': 0x7F000001,
    'userApp': 'loader',
    'dualIp': {'v6': False, 'neg': False, 'ip': 0x0A000001, 'mask': 0xFFFFFF00},
    'sVer': '3.4.4.2',
    'cInfo': 'td-go 0.1.0 (linux amd64)',
    'user': 'root',
    'token': '',
    'passVer': 3,
}

TMQ_REPORT = dict(REPORT, conn=TMQ, info=[(KEY_TMQ, b'\x05tmq-hb-payload')])

# A UDF connection has no application block in either generation, which is the one place the report's shape
# depends on the connection type rather than on the server's version.
UDF_REPORT = dict(REPORT, conn=UDF, query=None, info=[])

V6_REPORT = dict(REPORT,
                 dualIp={'v6': True, 'neg': True, 'addr': [0xFE80000000000000, 0x0000000000000021],
                         'mask': 64},
                 userApp='', sVer='', cInfo='', user='', token='', passVer=-1, info=[])


# Every string of a QUERY report at more than twice the capacity of the array the server stores it in, which
# is what pins the truncation rule: the frame must carry the first size-1 characters, not be rejected.
LONG_REPORT = dict(
    REPORT,
    app=dict(REPORT['app'], name='app-' + 'x' * 60),
    userApp='loader-' + 'y' * 60,
    sVer='3.4.4.2-' + 'v' * 60,
    cInfo='td-go ' + 'c' * 600,
    user='root-' + 'u' * 60,
    token='tok-' + 't' * 60,
    query={'connId': REPORT['query']['connId'], 'descs': [dict(
        REPORT['query']['descs'][0],
        sql='select ' + 'q' * 4000,
        fqdn='node-' + 'f' * 300,
        subs=[dict(REPORT['query']['descs'][0]['subs'][0], status='running-' + 'r' * 90)])]})


def main():
    put('goldHbBatchOne344', batch_req([REPORT], True, 7777, 5))
    put('goldHbBatchOne336', batch_req([REPORT], False, 7777, 5))
    put('goldHbBatchEmpty', batch_req([], True, 99, 0))
    put('goldHbBatchTmq', batch_req([TMQ_REPORT], True, 7778, 0))
    put('goldHbBatchUdf344', batch_req([UDF_REPORT], True, 7779, 0))
    # The 3.3.6.0 shape of the same UDF report: no scope around it, and it stops after userApp.
    put('goldHbBatchUdf336', batch_req([UDF_REPORT], False, 7779, 0))
    put('goldHbBatchV6', batch_req([V6_REPORT], True, 7780, 0))

    # A TMQ connection of the older generation files no application block at all, which is the one place
    # where the shape of a report depends on the connection type as well as on the server's version.
    put('goldHbBatchTmq336', batch_req([TMQ_REPORT], False, 7781, 0))
    put('goldHbBatchLong', batch_req([LONG_REPORT], True, 7782, 0))

    put('goldHbRsp344', hb_batch_rsp(tail=True))
    put('goldHbRsp336', hb_batch_rsp(tail=False))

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


# ---- the response ---------------------------------------------------------------------------

def qnode_load(node_id, in_use, eps, load):
    """tEncodeSQueryNodeLoad (tmsg.c:268): the node address, then the load."""
    e = Enc()
    e.i32(node_id).raw(sepset(in_use, eps)).u64(load)
    return e.out()


def monitor_paras():
    """tSerializeSMonitorParas (tmsg.c:91). The order is the encoder's, not the struct's, and it includes
    the obsolete tsSlowLogThresholdTest that the reader still consumes."""
    e = Enc()
    e.i8(1).i32(500).i32(5).i32(60).i32(10).i32(0).cstr('information_schema')
    return e.out()


def hb_rsp():
    """tSerializeSClientHbRsp (tmsg.c:658), which 3.3.6.0 writes identically (tag tmsg.c:413) -- the only
    difference between the generations' replies sits one level up, in the audit tail."""
    e = Enc()
    e.i64(0x1234567890).i8(QUERY)
    e.i32(0)                      # status: the connection is fine
    e.i32(1)                      # a query block follows
    e.u32(0x0A0B0C0D)             # connId
    e.u64(0)                      # killRid
    e.i32(3).i32(3)               # totalDnodes, onlineDnodes
    e.i8(1)                       # killConnection = HB_KILL_CONN
    e.raw(sepset(0, [(6030, 'td-1')]))
    e.i32(1).raw(qnode_load(9, 0, [(6040, 'qnode-1')], 42))
    e.i32(1).raw(kv(KEY_TMQ, b'\x07assigned'))
    return e.out()


def hb_batch_rsp(tail):
    """tSerializeSClientHbBatchRsp (tmsg.c:821 with the tag's tmsg.c:558). 3.4 appends four audit bytes, an
    audit level and a flags varint; 3.3.6.0 stops after enableStrongPass."""
    e = Enc().start()
    e.i64(7777).i64(7778).i32(1700000000)
    e.i32(1).raw(hb_rsp())
    e.raw(monitor_paras())
    e.i8(0).i8(1)
    if tail:
        e.i8(0).i8(1).i8(2)
        e.u32v(0b101)
    return e.end().out()


if __name__ == '__main__':
    main()

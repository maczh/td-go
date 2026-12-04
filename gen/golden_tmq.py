#!/usr/bin/env python3
"""A second transcription of TDengine's TMQ codecs.

The constants this prints are what proto/tmq_test.go, proto/tmqsub_test.go, proto/tmqpoll_test.go,
proto/tmqmeta_test.go and proto/tmqoffset_test.go assert against. They come from the C source, not from the
Go code, so agreement means two transcriptions agree rather than that one bug matches another. Nothing here
reads the Go code.

Sources, all verified against the worktree (3.4.4.2) and the ver-3.3.6.0 tag:

    tSerializeSCMSubscribeReq   tmsg.h:6274         (legacy walker, no scope)
    tSerializeSMqAskEpReq       tmsg.c:17202        (tencode scope)
    tEncodeSMqAskEpRsp          tmsg.h:7880         ver-3.3.6.0 tmsg.h:4550   (legacy body, no code on 3.3)
    tEncodeMqSubTopicEp         tmsg.c:24526
    tEncodeSMqSubVgEp           tmsg.h:7783
    taosEncodeSEpSet            tmsg.c:286          (legacy: length-prefixed host, not a fixed array)
    tSerializeSMqPollReq        tmsg.c:20075        ver-3.3.6.0 tmsg.c:9674   (startTs is the 3.4 tail)
    tEncodeSTqOffsetVal         tmsg.c:23415
    tEncodeSTqOffset            tmsg.c:23541
    tEncodeMqVgOffset           tmsg.c:23553        (no scope: clientTmqCommit.c:97-118)
    tSerializeSMqHbReq          tmsg.c:17316        ver-3.3.6.0 identical
    tSerializeSMqHbRsp          tmsg.c:17247        ver-3.3.6.0 identical
    tEncodeMqDataRspCommon      tmsg.c:23725
    tEncodeMqDataRsp            tmsg.c:23755
    tEncodeMqMetaRsp            tmsg.c:23708
    tEncodeMqBatchMetaRsp       tmsg.c:25729
    tEncodeSTaosxRsp            tmsg.c:23878
    tEncodeSSchemaWrapper       tmsg.h:2022

Five things this transcription exists to keep honest:

  *  Two encoders coexist in one message flow. A subscribe is written with the legacy walker -- a string is a
     varint length and no NUL, a signed int is zigzag *and* fixed width -- while a poll is tencode, where a
     string carries its terminator and a signed int is plain little-endian. The ask-ep pair splits the
     difference: tencode request, legacy answer.
  *  A TMQ answer wears a second header, SMqRspHead, that is not encoded at all: it is a C struct cast onto
     the front of the buffer, so its integers are host order at fixed offsets. tmsg.h is inside
     #pragma pack(push, 1) from line 1255 to 8508 and the struct sits at 7745, so its size is the sum of its
     fields -- 33 bytes, type at 0, code at 1, epoch at 5, consumer id at 9, the WAL pair at 17 and 25, with
     no padding to skip. And unlike a request, the body behind it is not wrapped in a tencode scope either:
     the vnode reserves exactly tEncodeSize() bytes after the head (tqUtil.c:88-106), so the fields run to the
     end of the RPC content and a reader has no scope to lean on.
  *  Two of the consumer's own messages carry no records and take no scope either. A commit is an SMsgHead
     followed by tEncodeMqVgOffset written straight into the tail (clientTmqCommit.c:97-118), and the consumer
     heartbeat is an ordinary tencode scope (tSerializeSMqHbReq, tmsg.c:17316). Both are identical in 3.3.6.0,
     which is the only place in the TMQ flow where a codec does not differ between the generations.
  *  The block flags of a data answer are written only when blockNum is non-zero (tmsg.c:23732), so an empty
     answer is three fields long no matter what the consumer asked for.
  *  3.3.6.0 writes no trailing code in an endpoint answer and no startTs in a poll. Both shapes are printed
     from one description of the same message so the difference stays a difference of one field.

Usage:
    ./gen/golden_tmq.py > /tmp/out.txt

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


def zz32(v):
    return ((v << 1) ^ (v >> 31)) & 0xFFFFFFFF


def zz64(v):
    return ((v << 1) ^ (v >> 63)) & 0xFFFFFFFFFFFFFFFF


class Enc:
    """The tencode encoder (include/util/tencode.h)."""

    def __init__(self):
        self.b = bytearray()
        self.stack = []

    def raw(self, x):
        self.b += x
        return self

    def i8(self, v):
        self.b.append(v & 0xFF)
        return self

    def u16(self, v):
        self.b += struct.pack('<H', v)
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

    def i16(self, v):
        self.b += struct.pack('<h', v)
        return self

    def i32v(self, v):
        return self.u32v(zz32(v))

    def i16v(self, v):
        return self.i32v(v)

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


class Leg:
    """The legacy walker (include/util/tcoding.h), which is what a subscribe and an endpoint answer are
    still written with. Fixed ints are zigzagged then stored at full width; strings have no terminator."""

    def __init__(self):
        self.b = bytearray()

    def raw(self, x):
        self.b += x
        return self

    def i8(self, v):
        self.b.append(v & 0xFF)
        return self

    def u16(self, v):
        self.b += struct.pack('<H', v)
        return self

    def i32(self, v):
        self.b += struct.pack('<I', zz32(v))
        return self

    def i64(self, v):
        self.b += struct.pack('<Q', zz64(v))
        return self

    def str(self, s):
        b = s if isinstance(s, bytes) else s.encode()
        self.b += uleb(len(b))
        self.b += b
        return self

    def out(self):
        return bytes(self.b)


def put(name, b):
    FIXTURES[name] = b.hex()
    return b


# ---- the pieces ----------------------------------------------------------------------------

# TMQ_MSG_TYPE__* (tcommon.h:138-144)
POLL_DATA, POLL_META, EP_RSP, POLL_DATA_META, BATCH_META, POLL_RAW = 0, 1, 2, 3, 5, 6

# TMQ_OFFSET__* (tmsg.h:7283-7289) and TQ_OFFSET_VERSION (tmsg.h:7298)
RESET_NONE, RESET_EARLIEST, RESET_LATEST = -3, -2, -1
LOG, SNAP_DATA, SNAP_META = 1, 2, 3
OFF_VER = 1

# The varchar-ish types IS_VAR_DATA_TYPE counts (ttypes.h): a key of one of these travels as a binary.
TYPE_BIGINT, TYPE_VARCHAR, TYPE_TIMESTAMP = 5, 8, 9


def rsp_head(msg_type, code=0, epoch=7, consumer=0x0A0B0C0D0E0F1011, sver=0, ever=0):
    """SMqRspHead under tmsg.h's pack(push, 1): no padding, 33 bytes."""
    b = bytearray(33)
    b[0] = msg_type & 0xFF
    b[1:5] = struct.pack('<i', code)
    b[5:9] = struct.pack('<i', epoch)
    b[9:17] = struct.pack('<q', consumer)
    b[17:25] = struct.pack('<q', sver)
    b[25:33] = struct.pack('<q', ever)
    return bytes(b)


def offset(e, kind, version=0, uid=0, ts=0, pk_type=0, pk=None, pk_int=0):
    """tEncodeSTqOffsetVal (tmsg.c:23415). A negative type is written raw because packing it into the high
    nibble would collide with a positive type; a positive one carries the codec version there."""
    if kind < 0:
        e.i8(kind)
        return e
    e.i8((OFF_VER << 4) | kind)
    if kind in (SNAP_DATA, SNAP_META):
        e.i64(uid)
        e.i64(ts)
        e.i8(pk_type)
        if pk_type in (TYPE_VARCHAR,):
            e.binary(pk or b'')
        else:
            e.i64(pk_int)
    elif kind == LOG:
        e.i64(version)
    return e


def legacy_sepset(in_use, eps):
    """taosEncodeSEpSet (tmsg.c:286): the two counts, then all TSDB_MAX_REPLICA slots whether filled or not,
    each one a fixed port and a *length-prefixed* host -- not the fixed 128-byte array tEncodeSEpSet writes."""
    e = Leg()
    e.i8(in_use).i8(len(eps))
    for i in range(5):
        port, fqdn = eps[i] if i < len(eps) else (0, '')
        e.u16(port).str(fqdn)
    return e.out()


def schema_wrapper(cols, version=1):
    """tEncodeSSchemaWrapper (tmsg.h:2022): the column count and the schema version as varints, then the
    columns. numOfCols, the third field of the C struct, never reaches the wire."""
    e = Enc()
    e.i32v(len(cols)).i32v(version)
    for (t, flags, bytes_, cid, name) in cols:
        e.i8(t).i8(flags).i32v(bytes_).i16v(cid).cstr(name)
    return e.out()


# ---- the mnode side ------------------------------------------------------------------------

def subscribe(consumer=0x0A0B0C0D0E0F1011, group='readings', client='td-go-1', topics=('1.stb_read',),
              with_tb=1, auto_commit=1, interval=5000, reset=RESET_LATEST, replay=0, batch_meta=0,
              session=45000, max_poll=300000, user='root', fqdn='client-1'):
    """tSerializeSCMSubscribeReq (tmsg.h:6274). No scope: the message is the fields, and the RPC length is
    the message length. ownerId exists in the struct and is not written."""
    e = Leg()
    e.i64(consumer).str(group[:192]).str(client[:255])
    e.i32(len(topics))
    for t in topics:
        e.str(t)
    e.i8(with_tb).i8(auto_commit).i32(interval).i8(reset)
    e.i8(replay).i8(batch_meta).i32(session).i32(max_poll)
    e.str(user[:23]).str(fqdn[:127])
    return e.out()


def ask_ep_req(consumer=0x0A0B0C0D0E0F1011, epoch=7, group='readings'):
    """tSerializeSMqAskEpReq (tmsg.c:17202) -- a tencode scope, unlike the subscribe above."""
    e = Enc().start()
    e.i64(consumer).i32(epoch).cstr(group)
    return e.end().out()


def ask_ep_rsp(topics, code=0, tail=True, msg_type=EP_RSP, epoch=7):
    """SMqAskEpRsp with its header (tEncodeSMqAskEpRsp, tmsg.h:7880 with tEncodeMqSubTopicEp at
    tmsg.c:24526). The struct declares code first; the encoder writes it last, after the topics. 3.3.6.0
    writes no code at all (tag tmsg.h:4550)."""
    e = Leg()
    e.i32(len(topics))
    for (topic, db, vgs) in topics:
        e.str(topic).str(db)
        e.i32(len(vgs))
        for (vg, off, eps) in vgs:
            e.i32(vg).i64(off).raw(legacy_sepset(0, eps))
        if not tail:
            e.raw(bytes([0, 0]))  # empty legacy schema wrapper on 3.3
    if tail:
        e.i32(code)
    return rsp_head(msg_type, code=code, epoch=epoch) + e.out()


# ---- the vnode side ------------------------------------------------------------------------

def poll_req(sub_key='readings:1.stb_read', vg=3, with_tb=1, snapshot=0, epoch=7, req_id=4242,
             consumer=0x0A0B0C0D0E0F1011, timeout=1000, req_off=None, replay=0, excluded=0,
             batch_meta=0, raw=0, min_rows=4096, start_ts=0, tail=False):
    """tSerializeSMqPollReq (tmsg.c:20075). The inner SMsgHead wears contLen and vgId in network order; the
    scope behind it is ordinary tencode. 3.3.6.0 stops after minPollRows (tag tmsg.c:9699)."""
    e = Enc().start()
    e.cstr(sub_key).i8(with_tb).i8(snapshot).i32(epoch).u64(req_id).i64(consumer).i64(timeout)
    offset(e, **(req_off or dict(kind=LOG, version=99)))
    e.i8(replay).i8(excluded).i8(batch_meta).i8(raw).i32(min_rows)
    if tail:
        e.i64(start_ts)
    body = e.end().out()
    total = 8 + len(body)
    return struct.pack('>II', total, vg) + body


def data_rsp(blocks, req_off=None, rsp_off=None, with_tb=0, with_schema=0, sleep=None, timeout=None,
             msg_type=POLL_DATA, code=0, epoch=7):
    """tEncodeMqDataRsp (tmsg.c:23755) = tEncodeMqDataRspCommon (tmsg.c:23725) + the tail. The two flags are
    inside the blockNum != 0 branch, so an empty answer carries neither.

    No scope: tqDoSendDataRsp (tqUtil.c:68-118) reserves sizeof(SMqRspHead) + tEncodeSize(...) bytes and runs
    the encoder over that tail, so the body is the fields and nothing else. The RPC's own length is where the
    message ends, which is why the reader uses tDecodeIsEnd rather than a scope to find its optional tail."""
    e = Enc()
    offset(e, **(req_off or dict(kind=LOG, version=99)))
    offset(e, **(rsp_off or dict(kind=LOG, version=101)))
    e.i32(len(blocks))
    if blocks:
        e.i8(with_tb).i8(with_schema)
        for b in blocks:
            e.binary(b['data'])
            if with_schema:
                e.raw(schema_wrapper(b['cols']))
            if with_tb:
                e.cstr(b['tb'])
    if sleep is not None:
        e.i64(sleep)
    if timeout is not None:
        e.i8(timeout)
    return rsp_head(msg_type, code=code, epoch=epoch) + e.out()


def meta_rsp(meta, res_msg_type, rsp_off=None, code=0, epoch=7, head=None):
    """tEncodeMqMetaRsp (tmsg.c:23708): where the consumer is, what the message is, and the bytes of it.

    head is the SMqRspHead in front of the body. A standalone meta answer fills one in (tqSendMetaPollRsp,
    tqScan.c:3258); a batch element's is all zeros, because tqBuildBatchMeta callocs it and never writes it
    (tqScan.c:2778-2784)."""
    e = Enc()
    offset(e, **(rsp_off or dict(kind=LOG, version=101)))
    e.i16(res_msg_type)
    e.binary(meta)
    body = e.out()
    if head is None:
        return body
    return head + body


def batch_meta(metas, rsp_off=None, code=0, epoch=7):
    """tEncodeMqBatchMetaRsp (tmsg.c:25729): the offset, the count, then each element -- which is itself a
    zeroed SMqRspHead followed by a SMqMetaRsp body (tqBuildBatchMeta, tqScan.c:2758-2796). The client's own
    reader (tSemiDecodeMqBatchMetaRsp, tmsg.c:25782) stops after the offset and walks the rest as binaries."""
    e = Enc()
    offset(e, **(rsp_off or dict(kind=LOG, version=101)))
    e.i32(len(metas))
    for (res_type, meta) in metas:
        e.binary(meta_rsp(meta, res_type, head=bytes(33)))
    body = e.out()
    return rsp_head(BATCH_META, code=code, epoch=epoch) + body


def taosx_rsp(blocks, creates, req_off=None, rsp_off=None, with_tb=0, with_schema=0, timeout=1, code=0,
              epoch=7):
    """tEncodeSTaosxRsp (tmsg.c:23878): the common block list, then the auto-create requests in place of a
    sleep time, then the timeout flag -- always written, unlike the plain reader's optional tail."""
    e = Enc()
    offset(e, **(req_off or dict(kind=LOG, version=99)))
    offset(e, **(rsp_off or dict(kind=LOG, version=101)))
    e.i32(len(blocks))
    if blocks:
        e.i8(with_tb).i8(with_schema)
        for b in blocks:
            e.binary(b['data'])
            if with_schema:
                e.raw(schema_wrapper(b['cols']))
            if with_tb:
                e.cstr(b['tb'])
    e.i32(len(creates))
    for c in creates:
        e.binary(c)
    e.i8(timeout)
    return rsp_head(POLL_DATA_META, code=code, epoch=epoch) + e.out()


def raw_data_rsp(req_off, rsp_off, block_num, payload, code=0, epoch=7):
    """The raw answer's head (tDecodeMqRawDataRsp, tmsg.c:23847) followed by the stored blocks. The reader
    stops after the count and hands everything behind the SMqRspHead over untouched, so the payload is not
    length-prefixed here."""
    e = Enc()
    offset(e, **req_off)
    offset(e, **rsp_off)
    e.i32(block_num)
    return rsp_head(POLL_RAW, code=code, epoch=epoch) + e.out() + payload


def commit_req(sub_key='readings:1.stb_read', vg=3, consumer=0x0A0B0C0D0E0F1011, off=None):
    """tEncodeMqVgOffset (tmsg.c:23553) behind an inner SMsgHead: the offset, its subKey, the consumer, and
    nothing else -- markWal is commented out in the C. doSendCommitMsg (clientTmqCommit.c:97-118) reserves
    sizeof(SMsgHead) + tEncodeSize(...) and encodes into the tail with no tStartEncode, so unlike a poll there
    is no scope around the fields; the vnode decodes them straight off the same offset (tqInterface.c:58-63)."""
    e = Enc()
    offset(e, **(off or dict(kind=LOG, version=101)))
    e.cstr(sub_key)
    e.i64(consumer)
    body = e.out()
    return struct.pack('>II', 8 + len(body), vg) + body


def hb_req(topics, consumer=0x0A0B0C0D0E0F1011, epoch=7, poll_flag=1, tail=True):
    """tSerializeSMqHbReq (tmsg.c:17316): who the consumer is, and per topic the vgroups it holds with the
    position each reached. The offset comes first inside an element on the mnode side of the wire but second
    here -- rows, then offset, then the WAL end version the answer last reported (buildVgHeartbeatData,
    clientTmq.c around the hb timer). pollFlag is the last field and the reader treats it as an optional tail
    (tDeserializeSMqHbReq, tmsg.c:17394), so a frame without it decodes."""
    e = Enc().start()
    e.i64(consumer).i32(epoch)
    e.i32(len(topics))
    for (topic, rows) in topics:
        e.cstr(topic)
        e.i32(len(rows))
        for (vg, nrows, off, ever) in rows:
            e.i32(vg).i64(nrows)
            offset(e, **off)
            e.i64(ever)
    if tail:
        e.i8(poll_flag)
    return e.end().out()


def hb_rsp(privs, debug=0, tail=True):
    """tSerializeSMqHbRsp (tmsg.c:17247): one entry per topic the consumer holds, saying whether the user has
    lost the right to read it, then a debug flag the reader only takes if the scope still has bytes
    (tDeserializeSMqHbRsp, tmsg.c:17300)."""
    e = Enc().start()
    e.i32(len(privs))
    for (topic, no_priv) in privs:
        e.cstr(topic).i8(no_priv)
    if tail:
        e.i32(debug)
    return e.end().out()


def main():
    # A subscribe, the same shape in either generation, and its short forms.
    put('goldTmqSubscribe', subscribe())
    put('goldTmqSubscribeBatch', subscribe(topics=('1.a', '1.b', '1.c'), batch_meta=1, reset=RESET_EARLIEST,
                                           replay=1, with_tb=0, auto_commit=0, interval=1000))
    # An over-long group id is cut to TSDB_CGROUP_LEN-1 by the tstrncpy the client uses, exactly as the
    # heartbeat path clamps (clientTmqConf.c:133 with osString.h:82-87).
    put('goldTmqSubscribeClamp', subscribe(group='g' * 300, client='c' * 400, user='u' * 60,
                                           fqdn='f' * 300))

    put('goldTmqAskEpReq', ask_ep_req())

    EPS = [(6030, 'td-1'), (6031, 'td-2')]
    put('goldTmqAskEpRsp344', ask_ep_rsp([('1.stb_read', '1.readings', [(3, 101, EPS[:1]),
                                                                        (4, 0, EPS)])]))
    put('goldTmqAskEpRsp336', ask_ep_rsp([('1.stb_read', '1.readings', [(3, 101, EPS[:1])])], tail=False))
    put('goldTmqAskEpErr', ask_ep_rsp([], code=0x2301, tail=True))
    put('goldTmqAskEpEmpty', ask_ep_rsp([]))

    # Polls: the tail field is the only difference between the generations.
    put('goldTmqPoll336', poll_req())
    put('goldTmqPoll344', poll_req(tail=True, start_ts=1700000000000))
    put('goldTmqPollSnapshot', poll_req(snapshot=1, raw=0,
                                        req_off=dict(kind=SNAP_DATA, uid=1234, ts=1700000000000,
                                                     pk_type=TYPE_VARCHAR, pk=b'widget-7')))
    put('goldTmqPollReset', poll_req(req_off=dict(kind=RESET_LATEST)))
    put('goldTmqPollRaw', poll_req(raw=1, batch_meta=1, excluded=8, min_rows=1))

    # Data answers.
    BLK = b'\x01\x00\x02\x00' + b'\xAB' * 20
    COLS = [(TYPE_TIMESTAMP, 1, 8, 1, 'ts'), (TYPE_BIGINT, 0, 8, 2, 'v')]
    put('goldTmqDataEmpty', data_rsp([], sleep=500, timeout=0))
    # 3.3.6.0's tEncodeMqDataRsp stops after the sleep time (tag tmsg.c:12127), which is why the timeout is
    # read as optional rather than assumed.
    put('goldTmqData336', data_rsp([dict(data=BLK, tb='t1')], with_tb=1, sleep=500, timeout=None))
    # The shape no generation writes and every reader must survive: the body ends with the last block, so the
    # optional tail reads as absent instead of as a truncated message.
    put('goldTmqDataShort', data_rsp([]))
    put('goldTmqDataBlocks', data_rsp([dict(data=BLK, tb='t1'), dict(data=BLK, tb='t2')],
                                       with_tb=1, sleep=250, timeout=1))
    put('goldTmqDataSchema', data_rsp([dict(data=BLK, cols=COLS, tb='t1')], with_tb=1, with_schema=1,
                                      sleep=0, timeout=None))
    put('goldTmqDataSnap', data_rsp([dict(data=BLK, cols=COLS)], with_schema=1,
                                    req_off=dict(kind=SNAP_DATA, uid=7, ts=1700000000001,
                                                 pk_type=TYPE_BIGINT, pk_int=42),
                                    rsp_off=dict(kind=SNAP_DATA, uid=7, ts=1700000000002,
                                                 pk_type=TYPE_BIGINT, pk_int=43),
                                    sleep=0, timeout=1))
    put('goldTmqDataErr', data_rsp([], code=0x0606, sleep=None))

    put('goldTmqMeta', meta_rsp(b'\x00\x01\x02\x03', 0x0803,
                                head=rsp_head(POLL_META, code=0, epoch=7)))
    put('goldTmqBatchMeta', batch_meta([(0x0803, b'\x11\x22'), (0x0174, b'')]))
    put('goldTmqBatchMetaEmpty', batch_meta([]))
    put('goldTmqTaosx', taosx_rsp([dict(data=BLK, cols=COLS, tb='t1')], [b'create-table-req'],
                                  with_tb=1, with_schema=1))
    put('goldTmqTaosxNoCreate', taosx_rsp([], [], timeout=0))
    put('goldTmqRaw', raw_data_rsp(dict(kind=LOG, version=99), dict(kind=LOG, version=101), 2,
                                   b'\x78\x9c' + b'\x00' * 30))

    # The two record-free messages a consumer sends. Both are byte-identical in 3.3.6.0 and 3.4.
    put('goldTmqCommit', commit_req())
    put('goldTmqCommitSnap', commit_req(off=dict(kind=SNAP_DATA, uid=7, ts=1700000000002,
                                                pk_type=TYPE_VARCHAR, pk=b'widget-7')))
    put('goldTmqHbIdle', hb_req([]))
    put('goldTmqHbReport', hb_req([('1.stb_read', [(3, 120, dict(kind=LOG, version=101), 130),
                                                   (4, 0, dict(kind=LOG, version=7), -1)]),
                                  ('1.other', [(5, 9, dict(kind=SNAP_META, uid=7, ts=1700000000003,
                                                            pk_type=TYPE_BIGINT, pk_int=42), 0)])]))
    # A request that stops before pollFlag: no client sends one, every reader must take it (tmsg.c:17394).
    put('goldTmqHbNoPollFlag', hb_req([('1.stb_read', [(3, 1, dict(kind=LOG, version=2), 3)])], tail=False))
    put('goldTmqHbRspEmpty', hb_rsp([]))
    put('goldTmqHbRspPriv', hb_rsp([('1.stb_read', 0), ('1.gone', 1)], debug=0x5f))
    put('goldTmqHbRspNoDebug', hb_rsp([('1.stb_read', 0)], tail=False))

    # Offsets on their own, so the nibble packing is pinned separately from the messages that carry them.
    put('goldTmqOffsetLog', offset(Enc(), kind=LOG, version=101).out())
    put('goldTmqOffsetReset', offset(Enc(), kind=RESET_NONE).out() +
        offset(Enc(), kind=RESET_EARLIEST).out() + offset(Enc(), kind=RESET_LATEST).out())
    put('goldTmqOffsetSnapVar', offset(Enc(), kind=SNAP_META, uid=5, ts=1700000000000,
                                       pk_type=TYPE_VARCHAR, pk=b'abc').out())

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
    main()

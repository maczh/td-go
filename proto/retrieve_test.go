package proto

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func retrieveResponseFixture(compressed bool, encoded, raw []byte) []byte {
	body := make([]byte, retrieveHeaderLen+retrievePrefixLen+len(encoded))
	binary.BigEndian.PutUint64(body[0:8], 123)
	body[8], body[9] = 1, 2
	if compressed {
		body[10] = 1
	}
	binary.BigEndian.PutUint32(body[12:16], uint32(retrievePrefixLen+len(raw)))
	binary.BigEndian.PutUint32(body[16:20], uint32(retrievePrefixLen+len(encoded)))
	binary.BigEndian.PutUint32(body[20:24], 1)
	binary.BigEndian.PutUint64(body[24:32], 9)
	binary.BigEndian.PutUint32(body[32:36], 2)
	binary.LittleEndian.PutUint32(body[retrieveHeaderLen:retrieveHeaderLen+4], uint32(len(encoded)))
	binary.LittleEndian.PutUint32(body[retrieveHeaderLen+4:retrieveHeaderLen+8], uint32(len(raw)))
	copy(body[retrieveHeaderLen+8:], encoded)
	return body
}

func TestDecodeRetrieveTableRspUncompressed(t *testing.T) {
	want := []byte("raw native data block")
	rsp, err := DecodeRetrieveTableRsp(retrieveResponseFixture(false, want, want))
	if err != nil {
		t.Fatal(err)
	}
	if !rsp.Completed || rsp.Precision != 2 || rsp.NumRows != 9 || rsp.NumCols != 2 || len(rsp.Blocks) != 1 || !bytes.Equal(rsp.Blocks[0], want) {
		t.Fatalf("decoded response %+v blocks=%q", rsp, rsp.Blocks)
	}
}

func TestDecodeRetrieveTableRspCompressed(t *testing.T) {
	want := bytes.Repeat([]byte("repeated-result-block/"), 128)
	packed := make([]byte, lz4.CompressBlockBound(len(want)))
	n, err := lz4.CompressBlock(want, packed, nil)
	if err != nil || n == 0 || n+1 >= len(want) {
		t.Fatalf("fixture compression n=%d err=%v", n, err)
	}
	encoded := append([]byte{1}, packed[:n]...)
	rsp, err := DecodeRetrieveTableRsp(retrieveResponseFixture(true, encoded, want))
	if err != nil {
		t.Fatal(err)
	}
	if len(rsp.Blocks) != 1 || !bytes.Equal(rsp.Blocks[0], want) {
		t.Fatalf("decoded compressed block differs")
	}
}

func TestDecodeRetrieveTableRspRejectsTruncation(t *testing.T) {
	if _, err := DecodeRetrieveTableRsp(make([]byte, retrieveHeaderLen-1)); err == nil {
		t.Fatal("expected truncated header error")
	}
	want := []byte("block")
	body := retrieveResponseFixture(false, want, want)
	if _, err := DecodeRetrieveTableRsp(body[:len(body)-1]); err == nil {
		t.Fatal("expected truncated payload error")
	}
}

func TestDecodeRetrieveTableRspExtendedError(t *testing.T) {
	body := make([]byte, retrieveHeaderLen+len("qnode error\x00"))
	copy(body[retrieveHeaderLen:], "qnode error\x00")
	rsp, err := DecodeRetrieveTableRsp(body)
	if err != nil {
		t.Fatal(err)
	}
	if rsp.ExtendedError != "qnode error" || len(rsp.Blocks) != 0 {
		t.Fatalf("decoded error response %+v", rsp)
	}
}

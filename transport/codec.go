package transport

import (
	"fmt"
	"io"
)

// Frame appends a complete, sealed message to dst: the 62-byte header followed
// by the concatenation of parts. Version and MsgLen are filled in here so a
// caller cannot emit a header that disagrees with the bytes behind it.
//
// A request that carries the connection's user field passes it as the first
// part; that is the only shape the protocol needs.
func Frame(dst []byte, seal Seal, h Header, parts ...[]byte) []byte {
	size := HeaderLen
	for _, p := range parts {
		size += len(p)
	}
	h.Version = seal.Version()
	h.MsgLen = int32(size)

	start := len(dst)
	dst = h.Encode(dst)
	for _, p := range parts {
		dst = append(dst, p...)
	}
	seal.Fill(dst[start:])
	return dst
}

// WriteOne frames and writes one message, which is what a fake taosd needs to
// answer a client.
func WriteOne(w io.Writer, seal Seal, h Header, content []byte) error {
	return writeAll(w, Frame(nil, seal, h, content))
}

func writeAll(w io.Writer, b []byte) error {
	for off := 0; off < len(b); {
		n, err := w.Write(b[off:])
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		off += n
	}
	return nil
}

// ReadOne reads exactly one frame: the header, then however many bytes the
// length field promises, then verifies the seal. The returned content is
// everything after the header with nothing else removed, so a server
// implementation must account for user info and epsets itself.
func ReadOne(r io.Reader, seal Seal, maxLen int32) (Header, []byte, error) {
	return readOne(r, seal, maxLen, make([]byte, HeaderLen))
}

// readOne takes the header scratch buffer from the caller so a long-lived read
// loop does not allocate 62 bytes per frame.
func readOne(r io.Reader, seal Seal, maxLen int32, head []byte) (Header, []byte, error) {
	if _, err := io.ReadFull(r, head); err != nil {
		return Header{}, nil, err
	}
	h, err := DecodeHeader(head)
	if err != nil {
		return h, nil, err
	}
	if maxLen > 0 && h.MsgLen > maxLen {
		return h, nil, fmt.Errorf("%w: %d exceeds %d", ErrBadMsgLen, h.MsgLen, maxLen)
	}
	frame := make([]byte, h.MsgLen)
	copy(frame, head)
	if _, err := io.ReadFull(r, frame[HeaderLen:]); err != nil {
		return h, nil, err
	}
	if err := seal.Verify(frame); err != nil {
		return h, nil, err
	}
	return h, frame[HeaderLen:], nil
}

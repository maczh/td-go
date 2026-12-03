// Package errs holds TDengine's server error codes and their messages.
//
// The codes are what a response's header carries in its code field; a server
// rejects a request by setting that field and leaving the body empty. Codes are
// negative because TDengine sets bit 31 when it composes them from a module byte
// and a per-module number, so the uint32 on the wire must be read as int32.
//
// The numbers are one flat space: TDengine 3.x declares every code with module 0
// and partitions the low 16 bits instead, so "MND" and "VND" are visible in the
// macro name and nowhere in the value. See gen/gen_errs.py, which produces the
// codes and messages from taoserror.h and terror.c. The lookup semantics follow
// tstrerror, including its rule that a code with 0xff in bits 16..23 is an errno.
package errs

import (
	"fmt"
	"sync"
	"syscall"
)

// Code is a TDengine error code.
type Code int32

// Success and Failed are declared in taoserror.h as plain integers rather than
// TAOS_DEF_ERROR_CODE entries, so the generator does not emit them.
const (
	// Success means the operation worked; a response with this code carries no
	// error to report.
	Success Code = 0
	// Failed is the unspecified error the server uses when it has no more to say.
	Failed Code = -1
)

// FromWire converts a frame header's code field. The bit pattern is what matters:
// C compares the uint32 on the wire against negative int32 constants.
func FromWire(raw uint32) Code { return Code(int32(raw)) }

// Err returns nil for Success and the code itself otherwise, which keeps
// `return err` free of non-nil-nil interfaces at the call sites that check a
// header.
func (c Code) Err() error {
	if c == Success {
		return nil
	}
	return c
}

// Error implements error so a code can be wrapped with %w and recovered by
// errors.Is, which compares the value directly.
func (c Code) Error() string {
	if msg := c.Message(); msg != "" {
		return fmt.Sprintf("%s (%s %#08x)", msg, c.Name(), uint32(c))
	}
	return fmt.Sprintf("tdengine error %#08x", uint32(c))
}

// Message is tstrerror's text for the code, and "" when TDengine has none, which
// is also what tstrerror returns for an unknown code.
func (c Code) Message() string {
	if c.IsSystemErrno() {
		return syscall.Errno(c & 0xFFFF).Error()
	}
	if m, ok := messagesByCode[c]; ok {
		return m
	}
	return ""
}

// Name is the TSDB_CODE_* macro the server's own logs print, or the numeric value
// when the code is not one this table knows.
func (c Code) Name() string {
	if n, ok := namesByCode[c]; ok {
		return n
	}
	return fmt.Sprintf("%#08x", uint32(c))
}

// IsSystemErrno reports the code form tstrerror hands to strerror instead of
// looking up: module byte 0xff, errno in the low 16 bits. TAOS_SYSTEM_ERROR
// builds these on the client side, and a server can echo one back.
func (c Code) IsSystemErrno() bool { return int32(c)&0x00FF0000 == 0x00FF0000 }

// Eno returns the errno a system-errno code carries, and whether the code is of
// that form at all.
func (c Code) Eno() (syscall.Errno, bool) {
	if !c.IsSystemErrno() {
		return 0, false
	}
	return syscall.Errno(c & 0xFFFF), true
}

// Lookup names a raw header code for logs without deciding whether it is an
// error, so a caller can report 0 as "success" rather than an unknown code.
func Lookup(raw uint32) string {
	c := FromWire(raw)
	if c == Success {
		return "success"
	}
	return c.Name() + ": " + c.Message()
}

// AdapterCodeInternal is what taosadapter reports when the failure is its own
// rather than the server's, e.g. a request it could not decode. No TDengine code
// has 0xffff in its low 16 bits, which is why the number is free to mean that.
const AdapterCodeInternal uint32 = 0xFFFF

var (
	adapterOnce  sync.Once
	adapterByLow map[uint16]Code
)

// buildAdapterIndex indexes the code table by its low 16 bits, the part an
// adapter response keeps. A pair of codes that ever shared those bits would make
// the recovery a coin flip, so such an entry is dropped and the caller is left
// with the raw number.
func buildAdapterIndex() {
	adapterByLow = make(map[uint16]Code, len(namesByCode))
	ambiguous := make(map[uint16]bool)
	for c := range namesByCode {
		low := uint16(int32(c))
		if prev, ok := adapterByLow[low]; ok && prev != c {
			ambiguous[low] = true
		}
		adapterByLow[low] = c
	}
	for low := range ambiguous {
		delete(adapterByLow, low)
	}
}

// FromAdapter turns the code field of a taosadapter response into a Code.
//
// The WebSocket and REST protocols carry a code that has lost its top 16 bits:
// TSDB_CODE_MND_AUTH_FAILURE is 0x80000357 on the native protocol and 855 on
// those. Every code in TDengine 3.x is declared with module byte 0 and a
// distinct low 16 bits, so the table lookup recovers the value exactly and
// errors.Is keeps working across transports.
//
// ok is false for a number the table does not know, which is the case for
// adapter-internal failures; callers should report those with the adapter's own
// message rather than a TDengine name, and keep the raw number for the report.
// Failed is returned alongside false so that an ignored ok still yields an error
// rather than the success code. raw 0 is Success: the response worked.
func FromAdapter(raw uint32) (Code, bool) {
	if raw == 0 {
		return Success, true
	}
	// A peer that sends the full code needs no recovery, and trusting it first
	// keeps this correct if the adapter ever stops truncating.
	if full := FromWire(raw); full != Success {
		if _, known := namesByCode[full]; known {
			return full, true
		}
	}
	adapterOnce.Do(buildAdapterIndex)
	if c, known := adapterByLow[uint16(raw)]; known {
		return c, true
	}
	return Failed, false
}

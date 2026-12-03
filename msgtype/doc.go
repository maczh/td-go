// Package msgtype holds the TDMT_* message types that appear in a frame
// header's msgType field, generated from TDengine's tmsgdef.h.
//
// The table covers every type the server defines, not just the ones the driver
// sends, so that a reply can be named in an error even when it was not
// expected. Types are stable across the server versions this driver targets:
// msgtype_test.go pins the ones it uses against both 3.3.6.0 and 3.4.4.2.
package msgtype

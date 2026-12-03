// Package proto encodes and decodes the TDengine messages the driver speaks on
// its own, without a query planner.
//
// It sits above transport (frames) and wire (field codec) and below td. Every
// message type that needs no client-side execution plan belongs here: the
// CONNECT handshake, heartbeat, TMQ session messages, and the structured
// write/DDL requests. SQL is not this package's problem; it goes to
// taosadapter over WebSocket.
//
// The four places where TDengine 3.3 and 3.4 differ are all resolved in this
// package, so no other package has to know about them:
//
//  1. Frame seal: version 2 with a constant magic number up to 3.3, version 3
//     with a CRC32C from 3.4 (transport.Seal, chosen by Version.Seal).
//  2. CONNECT payload width: 3.3 reads eight fields, 3.4 reads thirteen and
//     verifies the signature. td-go always sends thirteen.
//  3. Version gate: the server refuses a CONNECT unless the reported version
//     matches its own in the first three segments and in the text after the
//     last dot, so the exact server version string is a required setting.
//  4. Submit request version: 3.4 introduced version 2; td-go sends version 1,
//     which both generations accept.
//
// Portions of this package are translated from TDengine (AGPLv3), which is
// copyright 2019 TAOS Data, Inc. See THIRD-PARTY-NOTICES.md.
package proto

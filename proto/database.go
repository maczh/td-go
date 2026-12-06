// Copyright (c) 2026 Macro Zhang
//
// This file ports the common native database DDL payloads from TDengine's tSerializeSCreateDbReq and
// tSerializeSDropDbReq (source/common/src/msg/tmsg.c). The 3.4-only CREATE DATABASE tail is version gated.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package proto

import "github.com/maczh/td-go/v3/wire"

// CreateDatabaseReq is the native mnode request generated from CREATE DATABASE.
type CreateDatabaseReq struct {
	Name        string
	Vgroups     int32
	IgnoreExist bool
	SQL         string
}

// Encode writes SCreateDbReq. Unspecified storage settings use the C parser's -1 sentinels, which the mnode
// maps to its version-specific defaults. extended is true for 3.4+, whose serializer appends six fields.
func (r CreateDatabaseReq) Encode(extended bool) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(r.Name)
	e.I32(r.Vgroups)
	// These values mirror createDefaultDatabaseOptions in both supported generations. The mnode rejects
	// negative values for fields whose C parser normally initializes before serialization.
	e.I32(0)           // numOfStables
	e.I32(256)         // buffer
	e.I32(4)           // pageSize
	e.I32(256)         // pages
	e.I32(1)           // cacheLastSize
	e.I32(10 * 1440)   // daysPerFile
	e.I32(3650 * 1440) // daysToKeep0
	e.I32(3650 * 1440) // daysToKeep1
	e.I32(3650 * 1440) // daysToKeep2
	e.I32(100)         // minRows
	e.I32(4096)        // maxRows
	e.I32(3000)        // walFsyncPeriod
	e.I8(1)            // walLevel
	e.I8(0)            // precision: milliseconds
	e.I8(2)            // compression
	e.I8(1)            // replications
	e.I8(1)            // strict
	e.I8(0)            // cacheLast
	e.I8(0)            // schemaless
	e.I32(3600)        // walRetentionPeriod
	e.I64(0)           // walRetentionSize
	e.I32(0)           // walRollPeriod
	e.I64(0)           // walSegmentSize
	e.I32(2)           // sstTrigger
	e.I16(0)           // hashPrefix
	e.I16(0)           // hashSuffix
	if r.IgnoreExist {
		e.I8(1)
	} else {
		e.I8(0)
	}
	e.I32(0) // numOfRetensions
	e.I32(4) // tsdbPageSize
	e.I32(0) // keepTimeOffset
	e.I32(int32(len(r.SQL)))
	if r.SQL != "" {
		e.Binary([]byte(r.SQL))
	}
	e.I8(0)           // withArbitrator
	e.I8(0)           // encryptAlgorithm
	e.I32(128 * 1024) // s3ChunkSize / ssChunkSize
	e.I32(365 * 1440) // s3KeepLocal / ssKeepLocal
	e.I8(1)           // s3Compact / ssCompact
	e.CStr("")
	e.I32v(0) // compactInterval
	e.I32v(0) // compactStartTime
	e.I32v(0) // compactEndTime
	e.I8(0)   // compactTimeOffset
	if extended {
		e.CStr("") // encryptAlgrName
		e.I8(0)    // isAudit
		e.I8(0)    // secureDelete
		e.I32(-1)  // cacheLastShardBits
		e.I8(-1)   // allowDrop
		e.I8(-1)   // securityLevel
	}
	e.End()
	return e.Bytes()
}

// DropDatabaseReq is SDropDbReq, sent to the mnode.
type DropDatabaseReq struct {
	Name           string
	IgnoreNotExist bool
	Force          bool
	SQL            string
}

func (r DropDatabaseReq) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(r.Name)
	if r.IgnoreNotExist {
		e.I8(1)
	} else {
		e.I8(0)
	}
	if r.Force {
		e.I8(1)
	} else {
		e.I8(0)
	}
	e.I32(int32(len(r.SQL)))
	if r.SQL != "" {
		e.Binary([]byte(r.SQL))
	}
	e.End()
	return e.Bytes()
}

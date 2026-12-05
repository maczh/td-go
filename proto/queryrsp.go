package proto

import (
	"fmt"

	"github.com/maczh/td-go/v2/wire"
)

// TableVersion is the table schema version a query node used while planning or
// executing one scan. The result is diagnostic/cache information to the client.
type TableVersion struct {
	Name             string
	SchemaVersion    int32
	TagVersion       int32
	RefSchemaVersion int32
}

// QueryTableRsp is the scheduler response to one physical subquery. Result rows
// arrive later in SRetrieveTableRsp fetch frames.
type QueryTableRsp struct {
	Code          int32
	AffectedRows  int64
	Tables        []TableVersion
	ExtendedError string
}

// DecodeQueryTableRsp ports the forward-compatible part of
// tDeserializeSQueryTableRsp. The optional structured pushdown diagnostic is
// skipped as an opaque tail because it does not affect ordinary table scans.
func DecodeQueryTableRsp(b []byte) (*QueryTableRsp, error) {
	d := wire.NewDecoder(b)
	d.Start()
	r := &QueryTableRsp{Code: d.I32(), AffectedRows: d.I64()}
	n := d.I32()
	if n < 0 || n > int32(d.Remaining()/4) {
		return nil, fmt.Errorf("proto: invalid query table count %d", n)
	}
	r.Tables = make([]TableVersion, n)
	for i := range r.Tables {
		r.Tables[i] = TableVersion{Name: d.CStr(), SchemaVersion: d.I32(), TagVersion: d.I32(), RefSchemaVersion: 1}
	}
	if d.Err() != nil {
		return nil, fmt.Errorf("proto: decode query response: %w", d.Err())
	}
	if d.Remaining() > 0 {
		hasRefVersions := n > 0 && d.Remaining() >= int(n)*4
		// The current format appends ref schema versions before the optional
		// diagnostic marker. Older formats end after table versions.
		if hasRefVersions {
			for i := range r.Tables {
				r.Tables[i].RefSchemaVersion = d.I32()
			}
		}
		if d.Remaining() > 0 {
			hasError := d.I8()
			if hasError != 0 {
				r.ExtendedError = d.CStr()
			}
		}
		// extPushdownDiag is optional and opaque here. Consume it without
		// mistaking it for malformed bytes; ordinary query dispatch uses Code.
		if d.Remaining() > 0 {
			_ = d.I8()
			if d.Remaining() > 0 {
				d.Skip(d.Remaining())
			}
		}
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: decode query response: %w", err)
	}
	return r, nil
}

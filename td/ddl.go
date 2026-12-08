package td

import (
	"context"
	"errors"
	"fmt"
	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
	"strings"
)

// DDLField is a structured DDL column; variable widths include their storage prefix.
type DDLField = proto.Field

// Stable is a supertable definition with no SQL parsing or text interpolation.
type Stable struct {
	Name          string
	Columns, Tags []DDLField
	IfNotExists   bool
}

func ddlName(s string) error {
	if s == "" || strings.ContainsAny(s, ".\x00") || len(s) > 192 {
		return fmt.Errorf("td: invalid DDL name %q", s)
	}
	return nil
}
func (c *Client) ddlSession(db string) (*nativeSession, string, error) {
	if c == nil || c.native == nil {
		return nil, "", ErrNoNative
	}
	if db == "" {
		db = c.DB()
	}
	if len(db) > 64 {
		return nil, "", fmt.Errorf("td: database name exceeds 64 bytes")
	}
	if e := ddlName(db); e != nil {
		return nil, "", e
	}
	return c.native, db, nil
}
func nativeResult(r *transport.Response, e error) error {
	if e != nil {
		return e
	}
	if code := errs.FromWire(r.Code); code != 0 {
		return code
	}
	return nil
}
func (c *Client) CreateStable(ctx context.Context, db string, s Stable) error {
	n, db, e := c.ddlSession(db)
	if e != nil {
		return e
	}
	if e = ddlName(s.Name); e != nil {
		return e
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if e = n.ensure(ctx); e != nil {
		return e
	}
	body, e := (proto.CreateStableReq{Name: proto.TableName(n.qualified(db), s.Name), Columns: s.Columns, Tags: s.Tags, IfNotExists: s.IfNotExists}).Encode()
	if e != nil {
		return e
	}
	e = nativeResult(n.mnodeDo(ctx, msgtype.MndCreateStb, body))
	delete(n.metas, proto.TableName(n.qualified(db), s.Name))
	return e
}

// CreateTable creates a normal table on the vgroup selected by the database's hash layout.
func (c *Client) CreateTable(ctx context.Context, db, table string, columns []DDLField, ifNotExists bool) error {
	n, db, e := c.ddlSession(db)
	if e != nil {
		return e
	}
	if e = ddlName(table); e != nil {
		return e
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if e = n.ensure(ctx); e != nil {
		return e
	}
	l, e := n.layout(ctx, db)
	if e != nil {
		return e
	}
	vg, e := l.Route(table, n.mgmt)
	if e != nil {
		return e
	}
	addr, e := epAddr(vg)
	if e != nil {
		return e
	}
	conn, e := n.connFor(ctx, addr)
	if e != nil {
		return e
	}
	body, e := (proto.CreateNormalTableReq{
		Name: table, Columns: columns, IfNotExists: ifNotExists,
	}).Encode()
	if e != nil {
		return e
	}
	r, e := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.VndCreateTable), Body: body})
	if e == nil && r == nil {
		return errors.New("td: missing create table response")
	}
	if e = nativeResult(r, e); e != nil {
		return e
	}
	if len(r.Body) == 0 {
		return errors.New("td: missing create table response")
	}
	rsps, e := proto.DecodeCreateTbBatchRsp(r.Body, n.version.AtLeast34())
	if e != nil {
		return e
	}
	if len(rsps) != 1 {
		return fmt.Errorf("td: expected one create table response, got %d", len(rsps))
	}
	if rsps[0].Code != 0 {
		return errs.FromWire(uint32(rsps[0].Code))
	}
	delete(n.metas, proto.TableName(l.DBFName, table))
	return nil
}

func (c *Client) CreateTagIndex(ctx context.Context, db, stable, column, index string) error {
	n, db, e := c.ddlSession(db)
	if e != nil {
		return e
	}
	if len(column) > 64 {
		return fmt.Errorf("td: tag column name exceeds 64 bytes")
	}
	for _, s := range []string{stable, column, index} {
		if e = ddlName(s); e != nil {
			return e
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if e = n.ensure(ctx); e != nil {
		return e
	}
	return nativeResult(n.mnodeDo(ctx, msgtype.MndCreateIndex, proto.EncodeCreateTagIndex(n.qualified(db), proto.TableName(n.qualified(db), stable), column, proto.TableName(n.qualified(db), index))))
}

// DropTable removes a normal, child or supertable through its native DDL route.
func (c *Client) DropTable(ctx context.Context, db, table string, ifExists bool) error {
	n, db, e := c.ddlSession(db)
	if e != nil {
		return e
	}
	if e = ddlName(table); e != nil {
		return e
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if e = n.ensure(ctx); e != nil {
		return e
	}
	l, e := n.layout(ctx, db)
	if e != nil {
		return e
	}
	m, e := n.metaOf(ctx, l, table)
	if e != nil {
		if ifExists && isMissingTable(e) {
			return nil
		}
		return e
	}
	defer func() { n.metas = make(map[string]*proto.TableMeta) }()
	if m.TableType == types.Super {
		return nativeResult(n.mnodeDo(ctx, msgtype.MndDropStb, proto.EncodeDropStable(proto.TableName(n.qualified(db), table), ifExists)))
	}
	vg, e := l.Route(table, n.mgmt)
	if e != nil {
		return e
	}
	addr, e := epAddr(vg)
	if e != nil {
		return e
	}
	conn, e := n.connFor(ctx, addr)
	if e != nil {
		return e
	}
	r, e := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.VndDropTable), Body: proto.EncodeDropTable(vg.VGID, table, m.TUID, m.SUID, ifExists, n.version.AtLeast34())})
	if e = nativeResult(r, e); e != nil {
		return e
	}
	if len(r.Body) == 0 {
		return errors.New("td: missing drop response")
	}
	return proto.DecodeDropTableRsp(r.Body)
}

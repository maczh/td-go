package td

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// Stmt2 is an insert statement prepared once and bound many times.
//
// The template comes from internal/par, td-go's own copy of TDengine's insert grammar, and the values go
// through the same valueEncoder WriteRows uses, so a prepared insert and a hand-built Batch cannot disagree
// about what a Go int64 means in a USMALLINT column or which column id a name resolves to.
//
// Preparing buys the parse, paid once, and the metadata lookup, cached on the session across binds -- not a
// server-side plan, because TDengine has no such thing for an insert.
//
// Bind is safe for concurrent use; Exec is not.
type Stmt2 struct {
	c    *Client
	tpl  *par.Template
	opts Stmt2Options

	mu     sync.Mutex
	binds  []Binding
	closed bool
}

// Binding is one set of values for the placeholders of a prepared template.
//
// The counts have to line up: Tags has one entry per '?' inside TAGS(...), and each Rows entry has one per
// '?' inside the VALUES groups -- `values (?, 1), (?, 2)` takes two values per entry, because one entry is
// one complete copy of the statement.
type Binding struct {
	// Table names the target, for a template prepared as `insert into ?`. Ignored otherwise.
	Table string
	// Tags fills the placeholders inside TAGS(...), in the order they are written.
	Tags []any
	// Rows holds one entry per copy of the statement to write.
	Rows [][]any
}

// PrepareInsert parses an insert template.
//
// Nothing is sent to the server: the C's taos_stmt2_prepare is local too, and the schema a bind needs is
// fetched at Exec, where the write would fetch it anyway. That is why there is no context here, and why a
// table that does not exist is an Exec error rather than a prepare error.
//
// The statement writes to Config.DB unless it names a database of its own, and it goes over the native
// route, so a Client without Config.Native reports ErrNoNative at Exec.
func (c *Client) PrepareInsert(sql string) (*Stmt2, error) {
	return c.PrepareInsertWithOptions(sql, Stmt2Options{})
}

// Stmt2Options selects the wire format and batching for a prepared insert.
type Stmt2Options struct {
	// BindRowFormat sends bound values as native SRow records.
	BindRowFormat bool
	// Interlace combines writes to different tables in one SRow submit per
	// vgroup. Binds for a repeated table are sent in their original order.
	Interlace bool
}

// PrepareInsertWithOptions prepares an insert with explicit native write options.
func (c *Client) PrepareInsertWithOptions(sql string, opts Stmt2Options) (*Stmt2, error) {
	tpl, err := par.ParseInsert(sql)
	if err != nil {
		return nil, err
	}
	return &Stmt2{c: c, tpl: tpl, opts: opts}, nil
}

// Columns is the template's column list as written, empty when the statement leaves the table's own order to
// apply. The word tbname, when the statement names it, is in the list.
func (st *Stmt2) Columns() []string { return st.tpl.Columns }

// Stable is the super table a USING clause names, empty when the statement does not create its table.
func (st *Stmt2) Stable() string { return st.tpl.Stable }

// NumParams is every '?' in the statement, including a placeholder table name.
func (st *Stmt2) NumParams() int { return st.tpl.NumParams() }

// Bind appends one set of values, to be written by the next Exec.
func (st *Stmt2) Bind(b Binding) error {
	return st.BindBatch(b)
}

// BindBatch appends all bindings in order, or leaves the statement unchanged
// when any binding fails validation.
func (st *Stmt2) BindBatch(bindings ...Binding) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return ErrClosed
	}
	for i, binding := range bindings {
		if err := st.validateBinding(binding); err != nil {
			return fmt.Errorf("binding %d: %w", i, err)
		}
	}
	st.binds = append(st.binds, bindings...)
	return nil
}

func (st *Stmt2) validateBinding(b Binding) error {
	if got, want := len(b.Tags), countKind(st.tpl.TagValues, par.FieldParam); got != want {
		return fmt.Errorf("td: Stmt2.Bind: the template has %d tag placeholders, %d values were given: %w",
			want, got, errs.ParInvalidColumnsNum)
	}
	switch {
	case !st.tpl.TableIsParam && b.Table != "":
		return fmt.Errorf("td: Stmt2.Bind: the template names its table %q, so Binding.Table must be empty: %w",
			st.tpl.Table, ErrColumn)
	case st.tpl.TableIsParam && b.Table == "":
		return fmt.Errorf("td: Stmt2.Bind: the template is `insert into ?`, so Binding.Table is required: %w",
			ErrColumn)
	}
	per := countParams(st.tpl)
	for i, row := range b.Rows {
		if got := len(row); got != per {
			return fmt.Errorf("td: Stmt2.Bind: row %d: the template has %d value placeholders, %d were given: %w",
				i, per, got, errs.ParInvalidColumnsNum)
		}
	}
	if len(b.Rows) == 0 {
		return fmt.Errorf("td: Stmt2.Bind: nothing to write: %w", ErrRowLength)
	}
	return nil
}

// countParams is the '?'s of one VALUES instance, which is the width of a Binding.Rows entry. The groups are
// already known to be the same width, which ParseInsert guarantees.
func countParams(tpl *par.Template) int {
	n := 0
	for _, group := range tpl.Rows {
		n += countKind(group, par.FieldParam)
	}
	return n
}

func countKind(fields []par.Field, k par.FieldKind) int {
	n := 0
	for _, f := range fields {
		if f.Kind == k {
			n++
		}
	}
	return n
}

// Exec writes every bound set and clears the bindings.
//
// The count is the server's answer summed over the submits, so it says what landed. A bind that cannot be
// turned into a row -- a placeholder with no value, a text that is not a timestamp -- fails before that set
// is sent, and the sets already written stay written: a partial count comes back with the error, which is
// the same deal WriteRows makes.
func (st *Stmt2) Exec(ctx context.Context) (int64, error) {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return 0, ErrClosed
	}
	binds := st.binds
	st.binds = nil
	st.mu.Unlock()

	if len(binds) == 0 {
		return 0, nil
	}
	if st.c.native == nil {
		return 0, ErrNoNative
	}
	db := st.tpl.Database
	if db == "" {
		db = st.c.DB()
	}
	if db == "" {
		return 0, errors.New("td: Stmt2 needs a database: qualify the table name, set Config.DB, or Use one")
	}

	if st.opts.Interlace {
		var batches []Batch
		for _, b := range binds {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			planned, err := st.plan(ctx, db, b)
			if err != nil {
				return 0, err
			}
			batches = append(batches, planned...)
		}
		return st.c.native.writeInterlaced(ctx, db, batches)
	}

	var total int64
	for _, b := range binds {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		batches, err := st.plan(ctx, db, b)
		if err != nil {
			return total, err
		}
		for _, batch := range batches {
			rows, err := st.c.native.writeFormat(ctx, db, batch, st.opts.BindRowFormat)
			total += rows
			if err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

// Close drops the pending binds. The Client owns the connections, so there is nothing else to release, and
// a second Close is not an error.
func (st *Stmt2) Close() error {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.closed = true
	st.binds = nil
	return nil
}

// target answers, for one bind, what the statement writes into and where tbname sits in its column list.
func (st *Stmt2) target(b Binding) (table string, tbname int, stable, child string) {
	table = b.Table
	if table == "" {
		table = st.tpl.Table
	}
	tbname = -1
	for i, c := range st.tpl.Columns {
		if strings.EqualFold(c, "tbname") {
			tbname = i
		}
	}
	// Two shapes name a super table: a tbname in the column list, and a USING clause. Only the first leaves
	// the target a super table, so only then is the child taken from the data rather than the statement.
	stable, child = st.tpl.Stable, table
	if tbname >= 0 && stable == "" {
		stable, child = table, ""
	}
	return table, tbname, stable, child
}

// pending is one value of one row: either given by a bind, in which case it reaches the encoder untouched,
// or still a piece of the statement, which the column's type turns into a value.
type pending struct {
	field par.Field
	bound any
}

// plan turns one binding into the batches to write, which is where a template becomes a schema question: the
// table's metadata decides the column ids, the timestamp unit, and what a piece of text means.
//
// A tbname statement takes the child from the data, so one instance can write several children, and a submit
// entry carries one table. The rows are therefore grouped by child, in the order the statement first names
// each, and read against that child's own metadata: a child of an altered schema gets the text of the schema
// it has rather than the one its parent was created with.
//
// Every lookup here is one WriteRows would do anyway, and it warms that cache, so the write costs no extra
// round trip.
func (st *Stmt2) plan(ctx context.Context, db string, b Binding) ([]Batch, error) {
	table, tbname, stable, child := st.target(b)
	// A bind whose values are already the row skips the walk through pending cells; see untouched.
	direct := st.untouched(tbname)

	var groups map[string][][]pending
	var order []string
	if direct {
		order = []string{table}
	} else {
		var serr error
		groups, order, serr = st.split(b, tbname, child)
		if serr != nil {
			return nil, serr
		}
	}

	var tagVals []any
	if stable != "" {
		// The create request is built against the super table, so its metadata is what orders the tags --
		// fetched whether or not the statement names any, because a child the write creates gets one slot
		// per tag in the schema.
		stb, serr := st.c.native.schema(ctx, db, stable, "")
		if serr != nil {
			return nil, serr
		}
		if st.tpl.TagValues != nil {
			var terr error
			if tagVals, terr = bindTags(stb, st.tpl, b.Tags); terr != nil {
				return nil, terr
			}
		} else {
			// No TAGS clause, as in `insert into st (tbname, ts) values ('d1', now)`: the children are
			// created with every tag absent, which is what both generations store -- an absent tag is a nil
			// entry, which the tag encoder leaves out of the blob rather than writing as a zero.
			tagVals = make([]any, len(stb.Tags))
		}
	}

	batches := make([]Batch, 0, len(order))
	for _, name := range order {
		// The child's metadata when the server knows it, the super table's when the write creates it --
		// the same order nativeSession.frame resolves in, so the two cannot disagree about a column id.
		meta, merr := st.c.native.schema(ctx, db, name, stable)
		if merr != nil {
			return nil, merr
		}
		cols, cerr := dataColumns(meta, st.tpl.Columns, tbname)
		if cerr != nil {
			return nil, fmt.Errorf("td: table %s: %w", name, cerr)
		}
		var rows []Row
		if direct {
			rows = make([]Row, len(b.Rows))
			for i, vals := range b.Rows {
				if len(vals) != len(cols) {
					return nil, fmt.Errorf("td: table %s: a row writes %d values, the write names %d columns: %w",
						name, len(vals), len(cols), errs.ParInvalidColumnsNum)
				}
				rows[i] = Row(vals)
			}
		} else {
			rows = make([]Row, 0, len(groups[name]))
			for _, cells := range groups[name] {
				if len(cells) != len(cols) {
					return nil, fmt.Errorf("td: table %s: a row writes %d values, the write names %d columns: %w",
						name, len(cells), len(cols), errs.ParInvalidColumnsNum)
				}
				now := time.Now()
				row := make(Row, len(cols))
				for i, p := range cells {
					if p.field.Kind == par.FieldParam {
						row[i] = p.bound
						continue
					}
					v, verr := literal(p.field, cols[i], meta.Precision, now)
					if verr != nil {
						return nil, fmt.Errorf("td: table %s, column %s: %w", name, cols[i].Name, verr)
					}
					row[i] = v
				}
				rows = append(rows, row)
			}
		}
		batches = append(batches, Batch{
			Table: name, Columns: columnNames(st.tpl.Columns, tbname), Rows: rows,
			Stable: stable, Tags: tagVals,
		})
	}
	return batches, nil
}

// untouched reports whether a bind's values reach the encoder exactly as given: one VALUES group, every
// field a placeholder, and no tbname to read a table name out of the data. Then the walk split does -- a
// pending cell per value, copied into a Row per row -- produces what the caller already handed over, and for
// a 1000-row bind that is 1000 slices and 4000 structs of garbage on the way to a submit that would have
// carried the same bytes. The values are aliased rather than copied, so a bind must not be mutated while its
// Exec is in flight.
func (st *Stmt2) untouched(tbname int) bool {
	if tbname >= 0 || len(st.tpl.Rows) != 1 {
		return false
	}
	for _, f := range st.tpl.Rows[0] {
		if f.Kind != par.FieldParam {
			return false
		}
	}
	return true
}

// split walks each VALUES instance, taking bound values in the order their placeholders appear and reading
// a child's name from the tbname field, and returns the rows grouped by table with the order the names were
// first seen in.
func (st *Stmt2) split(b Binding, tbname int, child string) (map[string][][]pending, []string, error) {
	groups := map[string][][]pending{}
	var order []string
	seen := map[string]bool{}
	for _, vals := range b.Rows {
		it := &paramIter{vals: vals}
		for _, fields := range st.tpl.Rows {
			cells := make([]pending, 0, len(fields))
			name := child
			for i, f := range fields {
				if i == tbname {
					switch f.Kind {
					case par.FieldParam:
						v, ok := it.next()
						if !ok {
							return nil, nil, st.tooFew()
						}
						s, isStr := v.(string)
						if !isStr || s == "" {
							return nil, nil, fmt.Errorf("td: tbname takes a table name, not %#v: %w", v, ErrValue)
						}
						name = s
					case par.FieldStr:
						name = unescapeString(f.Text, f.Quote)
					default:
						return nil, nil, fmt.Errorf("td: tbname must be a quoted name or a placeholder, not a %s: %w",
							f.Kind, ErrValue)
					}
					if name == "" {
						return nil, nil, fmt.Errorf("td: tbname is empty: %w", ErrValue)
					}
					continue
				}
				if f.Kind == par.FieldParam {
					v, ok := it.next()
					if !ok {
						return nil, nil, st.tooFew()
					}
					cells = append(cells, pending{field: f, bound: v})
					continue
				}
				cells = append(cells, pending{field: f})
			}
			if !seen[name] {
				seen[name] = true
				order = append(order, name)
			}
			groups[name] = append(groups[name], cells)
		}
		if it.i < len(it.vals) {
			// Bind checked the width, so this is a template whose groups differ in placeholders -- which
			// ParseInsert refuses -- or one built by hand.
			return nil, nil, fmt.Errorf("td: Stmt2: %d values for the %d placeholders of one row: %w",
				len(it.vals), it.i, errs.ParInvalidColumnsNum)
		}
	}
	return groups, order, nil
}

func (st *Stmt2) tooFew() error {
	return fmt.Errorf("td: Stmt2: a placeholder has no bound value: %w", errs.ParInvalidColumnsNum)
}

// paramIter walks one bind's values in the order the placeholders appear in the statement.
type paramIter struct {
	vals []any
	i    int
}

func (p *paramIter) next() (any, bool) {
	if p.i >= len(p.vals) {
		return nil, false
	}
	v := p.vals[p.i]
	p.i++
	return v, true
}

// dataColumns is the schema each field of a row lands in, with tbname left out: it names a table rather than
// a column, which is why the server accepts it in a column list at all.
func dataColumns(meta *proto.TableMeta, cols []string, tbname int) ([]proto.Schema, error) {
	if len(cols) == 0 {
		return meta.Columns, nil
	}
	out := make([]proto.Schema, 0, len(cols))
	for i, name := range cols {
		if i == tbname {
			continue
		}
		j := indexOfColumn(meta, name)
		if j < 0 {
			return nil, fmt.Errorf("has no column %s: %w", name, ErrColumn)
		}
		out = append(out, meta.Columns[j])
	}
	return out, nil
}

// columnNames is the Batch's column list, which is the template's with tbname removed. Empty in, empty out:
// the table's own order then applies on both sides.
func columnNames(cols []string, tbname int) []string {
	if tbname < 0 || len(cols) == 0 {
		return cols
	}
	out := make([]string, 0, len(cols)-1)
	for i, c := range cols {
		if i != tbname {
			out = append(out, c)
		}
	}
	return out
}

// bindTags places the tag values in the super table's own order, which is what the create request needs: a
// named list `(lv, loc)` says "the first value is lv", not "the first tag is lv".
func bindTags(stb *proto.TableMeta, tpl *par.Template, vals []any) ([]any, error) {
	if len(tpl.TagValues) > len(stb.Tags) {
		return nil, fmt.Errorf("td: the statement gives %d tags, super table %s has %d: %w",
			len(tpl.TagValues), tpl.Stable, len(stb.Tags), errs.ParInvalidColumnsNum)
	}
	at := make([]int, len(tpl.TagValues))
	for i := range at {
		at[i] = i
	}
	if len(tpl.TagNames) == len(tpl.TagValues) {
		for i, name := range tpl.TagNames {
			j := indexOfTag(stb, name)
			if j < 0 {
				return nil, fmt.Errorf("td: super table %s has no tag %s: %w", tpl.Stable, name, ErrColumn)
			}
			at[i] = j
		}
	}
	out := make([]any, len(stb.Tags))
	next := 0
	now := time.Now()
	for i, f := range tpl.TagValues {
		if f.Kind == par.FieldParam {
			out[at[i]] = vals[next]
			next++
			continue
		}
		v, err := literal(f, stb.Tags[at[i]], stb.Precision, now)
		if err != nil {
			return nil, fmt.Errorf("td: tag %s: %w", stb.Tags[at[i]].Name, err)
		}
		out[at[i]] = v
	}
	return out, nil
}

func indexOfTag(stb *proto.TableMeta, name string) int {
	if _, i, ok := stb.TagByName(name); ok {
		return i
	}
	for i := range stb.Tags {
		if strings.EqualFold(stb.Tags[i].Name, name) {
			return i
		}
	}
	return -1
}

// schema is the metadata a bind is written against, with the caches warmed for the write that follows.
//
// It resolves in the order nativeSession.frame does, so the two cannot pick different column ids: the
// table's own metadata when this session holds it, and for a write that names a super table the stable's
// without asking the server -- for the reason frame gives at td/native.go, that a metadata query for a child
// the vnode has never seen is answered by the mnode and costs more than the submit it prepares. A child
// whose schema really has diverged makes the submit fail on a version mismatch, which the retry that follows
// probes for.
func (n *nativeSession) schema(ctx context.Context, db, table, stable string) (*proto.TableMeta, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.ensure(ctx); err != nil {
		return nil, err
	}
	l, err := n.layout(ctx, db)
	if err != nil {
		return nil, err
	}
	if m := n.cachedMeta(l, table); m != nil {
		return m, nil
	}
	if stable != "" {
		return n.metaOf(ctx, l, stable)
	}
	return n.metaOf(ctx, l, table)
}

// literal is the statement's own text as a Go value, read against the column it lands in.
//
// The conversions both target generations allow are covered, and each was measured rather than assumed: a
// number, a bool or a duration written into a string column stores the letters as written (an INT column
// given `8` reads back "8", a VARCHAR given `true` reads back "true", a VARCHAR given `1s` reads back "1s"),
// numeric text written into a number column converts, and text written into a timestamp column is a
// timestamp. A duration reaching a number column is refused here because the servers refuse it ("invalid int
// data", "illegal float data", "invalid timestamp"); anything else that does not fit is left for
// valueEncoder, which reports the same mismatch the server would.
func literal(f par.Field, s proto.Schema, prec types.Precision, now time.Time) (any, error) {
	text := f.Text
	switch f.Kind {
	case par.FieldParam:
		return nil, errors.New("td: a placeholder reaches literal(), not the bind")
	case par.FieldNull:
		return nil, nil
	case par.FieldNow, par.FieldToday:
		if s.Type != types.Timestamp {
			return nil, fmt.Errorf("%s is a timestamp, the column is %s: %w", f.Kind, s.Type, ErrValue)
		}
		return stampTicks(f, prec, now)
	case par.FieldBool:
		if isTextColumn(s.Type) {
			return text, nil
		}
		return strings.EqualFold(text, "true"), nil
	case par.FieldInt:
		// An integer in a timestamp column is ticks in the database's unit, which is what valueEncoder does
		// with an int64 and what the scanner leaves in the token.
		if isTextColumn(s.Type) {
			return text, nil
		}
		return parseIntAuto(text)
	case par.FieldFloat:
		if isTextColumn(s.Type) {
			return text, nil
		}
		if s.Type == types.Timestamp {
			return nil, fmt.Errorf("%s is not ticks for a timestamp: %w", text, ErrValue)
		}
		return strconv.ParseFloat(text, 64)
	case par.FieldDur:
		if isTextColumn(s.Type) {
			return text, nil
		}
		return nil, fmt.Errorf("the duration %s is not a %s value: %w", text, s.Type, ErrValue)
	case par.FieldStr:
		str := unescapeString(text, f.Quote)
		switch {
		case isTextColumn(s.Type):
			return str, nil
		case s.Type == types.Timestamp:
			return timestampTicks(str, prec, now)
		case s.Type == types.Bool:
			if b, isBool := boolText(str); isBool {
				return b, nil
			}
			return nil, fmt.Errorf("%q is not a bool: %w", str, ErrValue)
		case s.Type == types.Null:
			return nil, fmt.Errorf("a NULL column holds no value: %w", ErrValue)
		}
		// A number written as text. The C tries the integer reading first and the float one after
		// (parseSimpleValData, taosStr2Int64 before TO_DOUBLE), and a text with a fraction or an exponent is
		// not an integer whatever the base prefix says.
		if !strings.ContainsAny(str, ".eE") {
			if i, err := parseIntAuto(str); err == nil {
				return i, nil
			}
		}
		f, ferr := strconv.ParseFloat(str, 64)
		if ferr != nil {
			return nil, fmt.Errorf("%q is neither a number nor a timestamp for a %s column: %w",
				str, s.Type, ErrValue)
		}
		return f, nil
	}
	return nil, fmt.Errorf("%s is not a value for a %s column: %w", f.Kind, s.Type, ErrValue)
}

func boolText(s string) (bool, bool) {
	if strings.EqualFold(s, "true") {
		return true, true
	}
	if strings.EqualFold(s, "false") {
		return false, true
	}
	return false, false
}

// isTextColumn is the set of columns that hold the caller's bytes: a value written as another type lands in
// them as its text, which both generations do and a live insert confirms column by column.
func isTextColumn(t types.Type) bool {
	switch t {
	case types.VarChar, types.NChar, types.VarBinary, types.JSON, types.Geometry, types.Blob, types.MediumBlob:
		return true
	default:
		return false
	}
}

// parseIntAuto reads an integer literal the way the scanner left it: a 0x or 0b prefix (lower case only,
// which is what the token's `case '0'` accepts), otherwise decimal -- including a decimal with a leading
// zero, which Go's base 0 would read as octal and TDengine does not.
func parseIntAuto(text string) (int64, error) {
	body, neg := text, false
	switch {
	case strings.HasPrefix(body, "-"):
		neg, body = true, body[1:]
	case strings.HasPrefix(body, "+"):
		body = body[1:]
	}
	base := 10
	switch {
	case strings.HasPrefix(body, "0x"):
		base, body = 16, body[2:]
	case strings.HasPrefix(body, "0b"):
		base, body = 2, body[2:]
	}
	if body == "" {
		return 0, fmt.Errorf("%w: %q has no digits", ErrValue, text)
	}
	if neg {
		body = "-" + body
	}
	i, err := strconv.ParseInt(body, base, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %q: %v", ErrValue, text, err)
	}
	return i, nil
}

// unescapeString is trimString (parUtil.c:540) over the inside of a quoted literal, whose delimiters the
// caller has already removed. The character the C looks at past the last one is the closing delimiter, and
// answering for it here is what keeps the two byte-for-byte equivalent.
func unescapeString(inner string, delim byte) string {
	at := func(i int) byte {
		if i >= len(inner) {
			return delim
		}
		return inner[i]
	}
	out := make([]byte, 0, len(inner))
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == delim && at(i+1) == delim {
			out = append(out, delim)
			i++
			continue
		}
		if c != '\\' {
			out = append(out, c)
			continue
		}
		switch n := at(i + 1); n {
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'f':
			out = append(out, '\f')
		case 'b':
			out = append(out, '\b')
		case '\\', '\'', '"':
			out = append(out, n)
		case '%', '_', 'x':
			// Kept as two characters: these are LIKE wildcards, and the C leaves the backslash so the pattern
			// still means a literal percent.
			out = append(out, '\\', n)
		case 0:
			out = append(out, '\\')
		default:
			out = append(out, n)
		}
		i++
	}
	return string(out)
}

// stampTicks is now or today in the database's unit, with the statement's offset applied.
//
// Both are evaluated when the rows are built rather than when the statement was parsed, and both reach the
// column as ticks before the offset is added, which is the order the C takes: taosGetTimestamp and
// taosGetTimestampToday return ticks, and parseTime adds an interval to them (parInsertSql.c:376-390).
func stampTicks(f par.Field, prec types.Precision, now time.Time) (int64, error) {
	base := ticksOf(now, prec)
	if f.Kind == par.FieldToday {
		// Local midnight, not UTC: taosGetTimestampToday is taosGetTodayMs over the process's own zone
		// (ttime.c), and a day is a legal offset unit, so today-1d is yesterday at the same instant.
		y, m, d := now.In(time.Local).Date()
		base = ticksOf(time.Date(y, m, d, 0, 0, 0, 0, time.Local), prec)
	}
	if f.Offset == "" {
		return base, nil
	}
	off, err := durationTicks(f.Offset, prec)
	if err != nil {
		return 0, err
	}
	return base + off, nil
}

// ticksOf is valueEncoder's reading of a time.Time, exported for the paths that hold an instant rather than
// a Go value.
func ticksOf(t time.Time, prec types.Precision) int64 {
	sec, ns := t.Unix(), int64(t.Nanosecond())
	switch prec {
	case types.Micro:
		return sec*1_000_000 + ns/1_000
	case types.Nano:
		return sec*1_000_000_000 + ns
	default:
		return sec*1_000 + ns/1_000_000
	}
}

// durationTicks is getDuration (ttime.c:1048) reached through parseAbsoluteDuration (:1235), which is the
// form an offset inside a values list takes -- and the reason `now-1n` and `now-1y` are refused while
// `now-1w` is not: a year, a quarter and a month are not a fixed number of seconds, which
// IS_CALENDAR_TIME_DURATION (ttime.h:50) decides from the unit letter before any arithmetic. A live insert
// of `values (now-1n, 1)` reports "invalid timestamp" on both generations.
func durationTicks(text string, prec types.Precision) (int64, error) {
	if text == "" {
		return 0, errors.New("td: empty duration")
	}
	sign, body := int64(1), text
	switch body[0] {
	case '-':
		sign, body = -1, body[1:]
	case '+':
		body = body[1:]
	}
	unit, digits := body[len(body)-1], body[:len(body)-1]
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a duration: %w", text, ErrValue)
	}
	n *= sign
	// The span is read in one of the fixed units and then converted, as the C does: s/m/h/d/w scale from
	// milliseconds, b and u arrive in their own unit, and a is a millisecond.
	var from types.Precision
	switch unit {
	case 'n', 'y', 'q', 'N', 'Y', 'Q':
		return 0, fmt.Errorf("%q is a calendar duration, which a timestamp offset is not: %w", text, ErrValue)
	case 'b':
		from = types.Nano
	case 'u':
		from = types.Micro
	case 'a':
		from = types.Milli
	case 's':
		n, err = span(n, 1e3)
		from = types.Milli
	case 'm':
		n, err = span(n, 6e4)
		from = types.Milli
	case 'h':
		n, err = span(n, 36e5)
		from = types.Milli
	case 'd':
		n, err = span(n, 864e5)
		from = types.Milli
	case 'w':
		n, err = span(n, 6048e5)
		from = types.Milli
	default:
		return 0, fmt.Errorf("%q has no unit this driver reads: %w", text, ErrValue)
	}
	if err != nil {
		return 0, err
	}
	return convertPrecision(n, from, prec), nil
}

func span(n, by int64) (int64, error) {
	if n > int64Max/by || n < -int64Max/by {
		return 0, fmt.Errorf("%d is too large a duration: %w", n, ErrRange)
	}
	return n * by, nil
}

const int64Max = int64(^uint64(0) >> 1)

// convertPrecision is convertTimePrecision (ttime.c:731): scaling up saturates at int64's max rather than
// wrapping, and scaling down divides, which truncates towards zero in both languages.
func convertPrecision(v int64, from, to types.Precision) int64 {
	if from == to {
		return v
	}
	switch from {
	case types.Milli:
		if to == types.Micro {
			return scaleUp(v, 1e3)
		}
		return scaleUp(v, 1e6)
	case types.Micro:
		if to == types.Milli {
			return v / 1e3
		}
		return scaleUp(v, 1e3)
	default:
		if to == types.Milli {
			return v / 1e6
		}
		return v / 1e3
	}
}

func scaleUp(v, by int64) int64 {
	if v > int64Max/by {
		return int64Max
	}
	if v < -int64Max/by {
		return -int64Max
	}
	return v * by
}

// timestampTicks is taosParseTime (ttime.c:76) for the shapes a values list reaches: ticks as digits, an
// ISO-8601 date, and a date with a time of day, an optional fraction and an optional Z or fixed offset.
//
// Two rules the C makes explicit are kept. A literal that carries an offset is read as UTC and then shifted
// (parseTimeWithTz, :605), so `+08:00` means eight hours east of Greenwich, and a literal without one is read
// in the client's zone -- time.Local here, the connection's timezone there. The fraction is truncated at the
// database's own digits rather than rounded (parseFraction, :140), and a day that the calendar does not have
// is refused rather than rolled into next month, which is what validateTm (:658) does.
func timestampTicks(text string, prec types.Precision, now time.Time) (int64, error) {
	s := strings.TrimSpace(text)
	if s == "" {
		return 0, fmt.Errorf("an empty value is not a timestamp: %w", ErrValue)
	}
	switch strings.ToLower(s) {
	case "now":
		return ticksOf(now, prec), nil
	case "today":
		y, m, d := now.In(time.Local).Date()
		return ticksOf(time.Date(y, m, d, 0, 0, 0, 0, time.Local), prec), nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, nil
	}
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return 0, fmt.Errorf("%q is not a timestamp: %w", text, ErrValue)
	}
	year, err := atoi(s[0:4])
	if err != nil {
		return 0, fmt.Errorf("%q is not a timestamp: %w", text, ErrValue)
	}
	month, err := atoi(s[5:7])
	if err != nil {
		return 0, fmt.Errorf("%q is not a timestamp: %w", text, ErrValue)
	}
	day, err := atoi(s[8:10])
	if err != nil {
		return 0, fmt.Errorf("%q is not a timestamp: %w", text, ErrValue)
	}

	rest, hour, min, sec := s[10:], 0, 0, 0
	if rest != "" {
		if len(rest) < 9 || rest[0] != ' ' && rest[0] != 'T' && rest[0] != 't' || rest[3] != ':' || rest[6] != ':' {
			return 0, fmt.Errorf("%q is not a timestamp: %w", text, ErrValue)
		}
		if hour, err = atoi(rest[1:3]); err != nil {
			return 0, fmt.Errorf("%q is not a time of day: %w", text, ErrValue)
		}
		if min, err = atoi(rest[4:6]); err != nil {
			return 0, fmt.Errorf("%q is not a time of day: %w", text, ErrValue)
		}
		if sec, err = atoi(rest[7:9]); err != nil {
			return 0, fmt.Errorf("%q is not a time of day: %w", text, ErrValue)
		}
		rest = rest[9:]
	}

	nsec := 0
	if rest != "" && rest[0] == '.' {
		digits := 1
		for digits < len(rest) && rest[digits] >= '0' && rest[digits] <= '9' {
			digits++
		}
		if digits == 1 {
			return 0, fmt.Errorf("%q has no fraction after the point: %w", text, ErrValue)
		}
		frac, ferr := atoi(rest[1:digits])
		if ferr != nil {
			return 0, fmt.Errorf("%q: %w", text, ErrValue)
		}
		nsec = frac * pow10[10-digits]
		rest = rest[digits:]
	}

	var zone *time.Location
	switch {
	case rest == "":
		zone = time.Local
	case rest[0] == 'Z' || rest[0] == 'z':
		if len(rest) != 1 {
			return 0, fmt.Errorf("%q: %w", text, ErrValue)
		}
		zone = time.UTC
	case rest[0] == '+' || rest[0] == '-':
		off, oerr := zoneOffset(rest)
		if oerr != nil {
			return 0, fmt.Errorf("%q: %w", text, oerr)
		}
		if rest[0] == '-' {
			off = -off
		}
		zone = time.FixedZone("", off)
	default:
		return 0, fmt.Errorf("%q has a timezone this driver does not read: %w", text, ErrValue)
	}

	t := time.Date(year, time.Month(month), day, hour, min, sec, nsec, zone)
	if t.Year() != year || int(t.Month()) != month || t.Day() != day || t.Hour() != hour ||
		t.Minute() != min || t.Second() != sec {
		return 0, fmt.Errorf("%q is not a date the calendar has: %w", text, ErrValue)
	}
	return ticksOf(t, prec), nil
}

// zoneOffset is parseTimezone (ttime.c:196): +HH, +HHMM or +HH:MM, with hours at most 14 and a 14-hour
// offset only ever exactly 14:00.
func zoneOffset(s string) (int, error) {
	if len(s) < 3 {
		return 0, errors.New("a timezone offset needs two digits")
	}
	h, err := atoi(s[1:3])
	if err != nil {
		return 0, errors.New("a timezone offset needs digits")
	}
	m := 0
	switch rest := s[3:]; {
	case rest == "":
	case rest[0] == ':':
		if len(rest) != 3 {
			return 0, errors.New("a timezone offset is +HH:MM")
		}
		if m, err = atoi(rest[1:]); err != nil {
			return 0, errors.New("a timezone offset needs digits")
		}
	default:
		if len(rest) != 2 {
			return 0, errors.New("a timezone offset is +HHMM")
		}
		if m, err = atoi(rest); err != nil {
			return 0, errors.New("a timezone offset needs digits")
		}
	}
	if h > 14 || m > 59 || h == 14 && m != 0 {
		return 0, errors.New("a timezone offset is at most 14 hours")
	}
	return h*3600 + m*60, nil
}

func atoi(s string) (int, error) {
	if s == "" {
		return 0, errors.New("no digits")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("not a number")
		}
	}
	return strconv.Atoi(s)
}

var pow10 = [10]int{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9}

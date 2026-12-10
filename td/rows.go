package td

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/maczh/td-go/v2/rawblock"
	"github.com/maczh/td-go/v2/types"
)

// Field is one result column, as the server described it before any rows arrived.
//
// Bytes is the declared width: for VARCHAR and VARBINARY the maximum number of value bytes,
// for NCHAR the number of characters, and for the fixed types the storage width. The
// distinction matters when sizing a buffer -- an NCHAR(10) column holds forty bytes of text.
type Field struct {
	Name  string
	Type  types.Type
	Bytes int64
	// Precision and Scale belong to DECIMAL: significant digits and digits after the point.
	// They are zero for every other type; a timestamp's unit is a property of the result set,
	// reported by Rows.Precision, not of the column.
	Precision int64
	Scale     int64
}

// blockSource supplies result blocks from taosadapter or a native cursor.
type blockSource interface {
	NextBlock(ctx context.Context) (block []byte, done bool, err error)
	Close() error
}

// Rows walks a result set: Next advances, the getters read the current row.
//
// The block under the cursor is read in place, so a getter costs a bounds check and a decode
// rather than an allocation -- which is the reason a columnar protocol is worth having. Values
// are copies where they come from the block's payload, so a string or a []byte outlasts the
// block it came from.
//
// Rows is not safe for concurrent use. It owns a server-side handle: Close, or reading to the
// end, is what frees it.
type Rows struct {
	src       blockSource
	fields    []Field
	precision types.Precision
	affected  int64
	isUpdate  bool
	limit     int64
	limitSet  bool
	emitted   int64

	// blk is the block under the cursor and row the row within it. The two are set together,
	// so blk == nil is the only honest signal that there is nothing to read.
	blk *rawblock.Block
	row int

	err    error
	closed bool
}

// Fields are the result's columns, in the order the values arrive.
func (r *Rows) Fields() []Field { return r.fields }

// Precision is the timestamp unit the server reported for this result. A block carries an
// offset-free count, so without this a microsecond result would be printed as a millisecond
// one, sixteen minutes wide per day of data.
func (r *Rows) Precision() types.Precision { return r.precision }

// Affected is the row count the server reported for a statement that wrote rather than read.
func (r *Rows) Affected() int64 { return r.affected }

// IsUpdate reports a statement that changed rows instead of producing them.
func (r *Rows) IsUpdate() bool { return r.isUpdate }

// Err is why iteration stopped: a transport fault, a block that did not decode, or nil once the
// result ended on its own. Next returns false for both an end and a failure, so Err is the only
// way to tell them apart -- and skipping that check is how a truncated result looks like a short
// one.
func (r *Rows) Err() error {
	if r.err != nil {
		return r.err
	}
	if r.closed {
		return ErrClosed
	}
	return nil
}

// Close frees the server-side handle. It is idempotent, and the error from a socket that died
// on its own is not reported: there is nothing left to close.
func (r *Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.blk = nil
	r.row = -1
	return r.release()
}

func (r *Rows) release() error {
	src := r.src
	r.src = nil
	if src == nil {
		return nil
	}
	err := src.Close()
	if errors.Is(err, ErrClosed) || errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// Next moves to the following row, fetching blocks as needed, and reports whether there is one.
//
// An empty block is skipped rather than ended on: a server can hand over a block with a header
// and no rows, and treating it as the end would drop the rows behind it.
func (r *Rows) Next(ctx context.Context) bool {
	if r.closed {
		if r.err == nil {
			r.err = ErrClosed
		}
		return false
	}
	if r.err != nil || r.src == nil {
		return false
	}
	if source, ok := r.src.(*nativeFetchSource); ok && source.activity != nil {
		if cause := context.Cause(source.activity.ctx); cause != nil {
			return r.finish(cause)
		}
	}
	if err := ctx.Err(); err != nil {
		return r.finish(err)
	}
	if r.limitSet && r.emitted >= r.limit {
		return r.finish(nil)
	}
	for {
		if r.blk != nil && r.row+1 < r.blk.Rows() {
			r.row++
			r.emitted++
			return true
		}
		b, done, err := r.src.NextBlock(ctx)
		if err != nil || done {
			return r.finish(err)
		}
		blk, err := rawblock.Parse(b)
		if err != nil {
			return r.finish(fmt.Errorf("td: result block: %w", err))
		}
		if n := blk.Cols(); n != len(r.fields) {
			return r.finish(fmt.Errorf("td: block has %d columns, result metadata said %d", n, len(r.fields)))
		}
		if blk.Rows() == 0 {
			continue
		}
		r.blk = blk
		r.row = 0
		r.emitted++
		return true
	}
}

// finish releases the handle and preserves the iteration error for Err.
func (r *Rows) finish(err error) bool {
	r.blk, r.row = nil, -1
	r.err = errors.Join(err, r.release())
	return false
}

// Index is the position of a named column, or -1. Names are compared as the server sent them,
// which for a bare column is its declared case and for an expression is its text.
func (r *Rows) Index(name string) int {
	for i, f := range r.fields {
		if f.Name == name {
			return i
		}
	}
	return -1
}

// Field returns one column's metadata.
func (r *Rows) Field(i int) (Field, error) {
	if i < 0 || i >= len(r.fields) {
		return Field{}, fmt.Errorf("%w: %d of %d", ErrColumn, i, len(r.fields))
	}
	return r.fields[i], nil
}

// Type is the column's declared type, which is what a getter's error message needs and what a
// caller choosing between Bytes and Str has to know.
func (r *Rows) Type(i int) (types.Type, error) {
	f, err := r.Field(i)
	if err != nil {
		return 0, err
	}
	return f.Type, nil
}

// IsNull reports a NULL in this row, which is the only question that can be answered about a
// missing value without inventing one.
func (r *Rows) IsNull(i int) bool {
	c, err := r.column(i)
	if err != nil {
		return false
	}
	return c.IsNull(r.row)
}

// Value returns the row's value in the Go type that matches the column: bool, the sized
// integers, float32/float64, int64 for a timestamp, string for VARCHAR, NCHAR, JSON and the
// decimals, []byte for VARBINARY, GEOMETRY and the blobs. A NULL is nil.
//
// It is the accessor for code that does not know the schema -- a CLI printing a result, a
// database/sql adapter. Where the type is known, one of the getters below is cheaper to read and
// refuses a type it cannot answer.
func (r *Rows) Value(i int) (any, error) {
	c, err := r.column(i)
	if err != nil {
		return nil, err
	}
	v, err := c.Value(r.row)
	if err != nil {
		return nil, fmt.Errorf("td: column %d (%s): %w", i, c.Type(), err)
	}
	return v, nil
}

// Values returns the whole row, in column order, with nil for a NULL. It allocates, which is
// what a caller scanning into a struct wants and what walking a wide result column by column
// does not.
func (r *Rows) Values() ([]any, error) {
	if r.blk == nil {
		return nil, r.notPositioned()
	}
	v, err := r.blk.Row(r.row)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (r *Rows) column(i int) (*rawblock.Column, error) {
	if r.closed {
		return nil, ErrClosed
	}
	if r.blk == nil {
		return nil, r.notPositioned()
	}
	c, err := r.blk.Col(i)
	if err != nil {
		return nil, fmt.Errorf("%w: %d of %d: %w", ErrColumn, i, r.blk.Cols(), err)
	}
	return c, nil
}

// notPositioned distinguishes the two reasons there is no row under the cursor: iteration ended
// normally, or it failed. Both are ErrRowRange-shaped to a caller, and only one of them is worth
// retrying.
func (r *Rows) notPositioned() error {
	if r.err != nil {
		return r.err
	}
	if r.closed {
		return ErrClosed
	}
	return errors.New("td: no row under the cursor; call Next first")
}

// scalar reads the value at column i and reports it as ErrNull when the cell is empty, which is
// what every getter below starts with.
func (r *Rows) scalar(i int) (any, error) {
	v, err := r.Value(i)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, fmt.Errorf("%w: column %d", ErrNull, i)
	}
	return v, nil
}

// Bool reads a BOOL, and any other type by whether its value is zero -- which is what TDengine's
// own casts do, so a 0/1 counter column and a flag column read the same way.
func (r *Rows) Bool(i int) (bool, error) {
	v, err := r.scalar(i)
	if err != nil {
		return false, err
	}
	switch x := v.(type) {
	case bool:
		return x, nil
	case int8:
		return x != 0, nil
	case int16:
		return x != 0, nil
	case int32:
		return x != 0, nil
	case int64:
		return x != 0, nil
	case uint8:
		return x != 0, nil
	case uint16:
		return x != 0, nil
	case uint32:
		return x != 0, nil
	case uint64:
		return x != 0, nil
	case float32:
		return x != 0, nil
	case float64:
		return x != 0, nil
	default:
		return false, r.reject(i, "Bool", v)
	}
}

// Int reads a signed integer. It accepts the unsigned types up to MaxInt64 and a timestamp,
// which is an integer count, and refuses a DOUBLE whose fraction would be silently dropped.
func (r *Rows) Int(i int) (int64, error) {
	v, err := r.scalar(i)
	if err != nil {
		return 0, err
	}
	switch x := v.(type) {
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int64:
		return x, nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return 0, fmt.Errorf("%w: column %d holds %d, past int64", ErrRange, i, x)
		}
		return int64(x), nil
	case float32:
		return integral(i, float64(x))
	case float64:
		return integral(i, x)
	default:
		return 0, r.reject(i, "Int", v)
	}
}

func integral(i int, f float64) (int64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("%w: column %d is %v", ErrRange, i, f)
	}
	if f != math.Trunc(f) {
		return 0, fmt.Errorf("%w: column %d is %v, which has a fraction", ErrRange, i, f)
	}
	if f > math.MaxInt64 || f < math.MinInt64 {
		return 0, fmt.Errorf("%w: column %d is %v, past int64", ErrRange, i, f)
	}
	return int64(f), nil
}

// UInt reads an unsigned integer, refusing a negative value rather than wrapping it into a huge
// positive one -- the failure mode that turns a counter underflow into plausible data.
func (r *Rows) UInt(i int) (uint64, error) {
	v, err := r.scalar(i)
	if err != nil {
		return 0, err
	}
	switch x := v.(type) {
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case int8:
		return nonNegative(i, int64(x))
	case int16:
		return nonNegative(i, int64(x))
	case int32:
		return nonNegative(i, int64(x))
	case int64:
		return nonNegative(i, x)
	case uint8:
		return uint64(x), nil
	case uint16:
		return uint64(x), nil
	case uint32:
		return uint64(x), nil
	case uint64:
		return x, nil
	case float32:
		n, err := integral(i, float64(x))
		if err != nil {
			return 0, err
		}
		return nonNegative(i, n)
	case float64:
		n, err := integral(i, x)
		if err != nil {
			return 0, err
		}
		return nonNegative(i, n)
	default:
		return 0, r.reject(i, "UInt", v)
	}
}

func nonNegative(i int, n int64) (uint64, error) {
	if n < 0 {
		return 0, fmt.Errorf("%w: column %d holds %d", ErrRange, i, n)
	}
	return uint64(n), nil
}

// Double reads a floating-point value. Every numeric type converts, so a DOUBLE column and an
// INT one both answer; beyond 2^53 an integer stops being representable, which is a property of
// float64 and not of this package.
func (r *Rows) Double(i int) (float64, error) {
	v, err := r.scalar(i)
	if err != nil {
		return 0, err
	}
	switch x := v.(type) {
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case int8:
		return float64(x), nil
	case int16:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case uint8:
		return float64(x), nil
	case uint16:
		return float64(x), nil
	case uint32:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	case float32:
		return float64(x), nil
	case float64:
		return x, nil
	case string:
		// A DECIMAL arrives as text, and it is the one string type a numeric caller means.
		f, err := strconv.ParseFloat(x, 64)
		if err != nil {
			return 0, fmt.Errorf("%w: column %d is %q", ErrType, i, x)
		}
		return f, nil
	default:
		return 0, r.reject(i, "Double", v)
	}
}

// Str reads text: VARCHAR, NCHAR, JSON and the decimals come back as the server sent them. The
// binary types are refused, because a GEOMETRY's WKB rendered as a string is mojibake that
// looks like data; read those with Bytes. Numbers are formatted in their shortest form.
func (r *Rows) Str(i int) (string, error) {
	v, err := r.scalar(i)
	if err != nil {
		return "", err
	}
	switch x := v.(type) {
	case string:
		return x, nil
	case []byte:
		return "", fmt.Errorf("td: column %d is %s, which holds bytes; use Bytes", i, r.typeAt(i))
	case bool:
		return strconv.FormatBool(x), nil
	case int8:
		return strconv.FormatInt(int64(x), 10), nil
	case int16:
		return strconv.FormatInt(int64(x), 10), nil
	case int32:
		return strconv.FormatInt(int64(x), 10), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case uint8:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(x), 10), nil
	case uint64:
		return strconv.FormatUint(x, 10), nil
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	default:
		return "", r.reject(i, "Str", v)
	}
}

// Bytes reads the column's raw bytes: VARBINARY, GEOMETRY and the blobs as stored, VARCHAR and
// NCHAR as their encoded text. It copies, so the result outlives the block.
func (r *Rows) Bytes(i int) ([]byte, error) {
	v, err := r.scalar(i)
	if err != nil {
		return nil, err
	}
	switch x := v.(type) {
	case []byte:
		return x, nil
	case string:
		return []byte(x), nil
	default:
		return nil, r.reject(i, "Bytes", v)
	}
}

// Time reads a TIMESTAMP as an instant, using the unit the result reported. The value is in the
// session's zone as the client sees it; the server sent an offset-free count.
//
// A BIGINT is refused on purpose: a nanosecond count printed in milliseconds is sixteen minutes
// of drift per day, and a caller that means an integer can say so with Int.
func (r *Rows) Time(i int) (time.Time, error) {
	c, err := r.column(i)
	if err != nil {
		return time.Time{}, err
	}
	if c.Type() != types.Timestamp {
		return time.Time{}, fmt.Errorf("%w: column %d is %s, not TIMESTAMP", ErrType, i, c.Type())
	}
	if c.IsNull(r.row) {
		return time.Time{}, fmt.Errorf("%w: column %d", ErrNull, i)
	}
	tm, err := c.Time(r.row, r.precision)
	if err != nil {
		return time.Time{}, fmt.Errorf("td: column %d: %w", i, err)
	}
	return tm, nil
}

// Decimal reads a DECIMAL or DECIMAL64 as the text the server's mantissa and scale describe,
// e.g. "123456.7891". It is a string because DECIMAL(38) does not fit an int64 and the whole
// point of the type is that no digit is rounded away on the way to a float64.
func (r *Rows) Decimal(i int) (string, error) {
	tp, err := r.Type(i)
	if err != nil {
		return "", err
	}
	if tp != types.Decimal && tp != types.Decimal64 {
		return "", fmt.Errorf("%w: column %d is %s, not DECIMAL", ErrType, i, tp)
	}
	return r.Str(i)
}

func (r *Rows) reject(i int, getter string, v any) error {
	return fmt.Errorf("%w: %s cannot read column %d (%s) holding %T", ErrType, getter, i, r.typeAt(i), v)
}

// typeAt is the declared type for an error message. A block's column count is what it says, so a
// mismatch is possible, and an error path that indexes the metadata must not panic over it.
func (r *Rows) typeAt(i int) types.Type {
	if i < 0 || i >= len(r.fields) {
		return 0
	}
	return r.fields[i].Type
}

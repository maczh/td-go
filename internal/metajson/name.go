// SPDX-License-Identifier: AGPL-3.0-or-later
// The two string rules the renderer borrows from the name layer: cut a decoded payload at its terminator,
// and strip a fully qualified name down to the bare table name a metadata record prints.

package metajson

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
)

// ErrBadName reports a name the C would refuse to parse, which makes tmq_get_json_meta abandon the
// record rather than print the string it was handed.
var ErrBadName = errors.New("metajson: name is not a qualified table name")

// Limits copied from include/util/tdef.h: TSDB_DB_NAME_LEN (:315) and TSDB_TABLE_NAME_LEN (:299). The
// comparison in tNameFromString is against the array size, so a legal segment is one shorter.
const (
	dbNameCap    = 65
	tableNameCap = 193
)

// nullTagBytes is tDataTypes[TSDB_DATA_TYPE_NULL].bytes, the width the tag reader copies into its
// int64 slot. It matters here only because the renderer's number path reads two bytes off a NULL tag,
// which is what a stored NULL's length word looks like.
const nullTagBytes = 2

// cutAtNUL is what strlen does to a buffer the C hands to cJSON: the value ends at the first terminator.
// A BINARY or NCHAR tag can hold one, and the difference is visible -- the closing quote the C wrote
// after it never reaches the output.
func cutAtNUL(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		return string(b[:i])
	}
	return string(b)
}

// bareTableName is tNameFromString with T_NAME_ACCT|T_NAME_DB|T_NAME_TABLE (tname.c:176), reduced to the
// field the renderer prints. The walk is deliberately literal, because its quirks survive into the
// output: a name with no separator is refused outright, so a metadata record that stores a bare table
// name fails instead of printing it, and a name with exactly one separator prints as the *whole* string.
// That second case falls out of the C reusing one cursor -- when the database segment finds no further
// separator it leaves the cursor NULL, and the table branch then restarts from the beginning. Only with
// two separators does the name come out stripped, and three of them leave the tail intact: "a.b.c.d"
// prints as "c.d".
func bareTableName(fqn string) (string, error) {
	if fqn == "" {
		return "", ErrBadName
	}
	first := strings.IndexByte(fqn, '.')
	if first < 0 {
		return "", ErrBadName
	}
	// The account segment is parsed for its number and, unlike the other two, is never validated.
	_, _ = strconv.Atoi(prefixDigits(fqn[:first]))

	rest := fqn[first+1:]
	table := fqn
	if second := strings.IndexByte(rest, '.'); second >= 0 {
		if len(rest[:second]) == 0 || len(rest[:second]) >= dbNameCap {
			return "", ErrBadName
		}
		table = rest[second+1:]
	} else if len(rest) == 0 || len(rest) >= dbNameCap {
		// The database segment still has to be a name the C would accept, and its cursor stays NULL.
		return "", ErrBadName
	}
	if len(table) == 0 || len(table) >= tableNameCap {
		return "", ErrBadName
	}
	return table, nil
}

// prefixDigits is what taosStr2Int32 sees before the first non-digit: leading spaces and a sign count,
// and anything else stops the scan. Only the length of the account segment is checked by the caller, so
// this value is walked for its bytes and dropped.
func prefixDigits(s string) string {
	i := 0
	for i < len(s) && (s[i] == ' ' || s[i] == '+' || s[i] == '-' || (s[i] >= '0' && s[i] <= '9')) {
		i++
	}
	return s[:i]
}

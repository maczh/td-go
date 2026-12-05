// SPDX-License-Identifier: AGPL-3.0-or-later
// Port of the cJSON 1.7.18 tree and printing subset that TDengine's
// clientRawBlockJson.c uses, so metadata JSON can be reproduced byte for byte.

// Package cjson builds JSON trees and prints them the way cJSON 1.7.18's
// cJSON_PrintUnformatted does.
//
// It exists because encoding/json cannot: it sorts object keys, which the
// server-side metadata renderer does not, and it renders a float64 with the
// shortest round-trip form, which is not the form cJSON writes. TMQ metadata JSON
// is compared byte for byte against what libtaos produces, so both order and
// number spelling are part of the contract rather than details.
//
// Only the pieces clientRawBlockJson.c touches are here. cJSON's own failure
// modes -- an allocation that returns NULL, a NULL item that silently refuses to
// be added -- become Go's nil *Value and the booleans that Add and Append return.
package cjson

// Kind is the cJSON type of a Value.
type Kind uint8

// The kinds cJSON distinguishes. cJSON_False, cJSON_True and cJSON_NULL are separate
// types upstream but differ only in what gets printed, so they are separate kinds
// here without a shared boolean type.
const (
	Null Kind = iota
	False
	True
	Number
	String
	Array
	Object
)

// Value is a cJSON node: a scalar, or an array or object whose members stay in the
// order they were added.
//
// A Value is not safe for concurrent use, exactly as a cJSON tree is not: the
// metadata renderer builds one, prints it, and drops it.
type Value struct {
	kind Kind
	// num is cJSON's valuedouble, the only number a tree carries. cJSON's valueint
	// is derived from it at print time, which is what makes an integral float print
	// as an integer; see appendNumber.
	num float64
	str string
	// keys holds an object member's name; it is empty for an array, where keys[i]
	// would be "" if it were consulted.
	keys []string
	kids []*Value
}

// NewObject returns an empty object, cJSON_CreateObject.
func NewObject() *Value { return &Value{kind: Object} }

// NewArray returns an empty array, cJSON_CreateArray.
func NewArray() *Value { return &Value{kind: Array} }

// NewString returns a JSON string, cJSON_CreateString.
func NewString(s string) *Value { return &Value{kind: String, str: s} }

// NewNumber returns a JSON number, cJSON_CreateNumber.
func NewNumber(f float64) *Value { return &Value{kind: Number, num: f} }

// NewBool returns true or false, cJSON_CreateBool.
func NewBool(b bool) *Value {
	if b {
		return &Value{kind: True}
	}
	return &Value{kind: False}
}

// NewNull returns JSON null, cJSON_CreateNull. Note that a null *Value is not the
// same as this: a nil pointer is cJSON's NULL, which refuses to be added, while
// NewNull is a value that prints as "null".
func NewNull() *Value { return &Value{kind: Null} }

// Kind reports what sort of node this is.
func (v *Value) Kind() Kind {
	if v == nil {
		return Null
	}
	return v.kind
}

// Len is the member count of an array or object, and zero for anything else --
// cJSON_GetArraySize's answer.
func (v *Value) Len() int {
	if v == nil {
		return 0
	}
	return len(v.kids)
}

// Add appends a member to an object, or an element to an array, as
// cJSON_AddItemToObject and cJSON_AddItemToArray do.
//
// A nil item is refused rather than added: upstream, a NULL item makes those
// functions return false and leaves the container untouched, which is how a failed
// sub-build silently drops a key instead of writing "null" for it. Add reports
// whether anything was added so the translation of a RAW_NULL_CHECK ladder still
// reads the same.
func (v *Value) Add(key string, item *Value) bool {
	if v == nil || item == nil {
		return false
	}
	if v.kind == Object {
		v.keys = append(v.keys, key)
	}
	v.kids = append(v.kids, item)
	return true
}

// Append adds an array element, cJSON_AddItemToArray.
func (v *Value) Append(item *Value) bool { return v.Add("", item) }

// AppendString adds a string element, the tmqAddStringToArray helper at
// clientRawBlockJson.c:43.
func (v *Value) AppendString(s string) { v.Append(NewString(s)) }

// AddString adds a string member, cJSON_AddStringToObject.
func (v *Value) AddString(key, s string) { v.Add(key, NewString(s)) }

// AddNumber adds a number member, cJSON_AddNumberToObject.
func (v *Value) AddNumber(key string, f float64) { v.Add(key, NewNumber(f)) }

// AddBool adds a boolean member, cJSON_AddBoolToObject.
func (v *Value) AddBool(key string, b bool) { v.Add(key, NewBool(b)) }

// AddNull adds an explicit null member, cJSON_AddNullToObject.
func (v *Value) AddNull(key string) { v.Add(key, NewNull()) }

// AddObject adds a new object member and returns it, the create-then-attach pair the
// renderer uses for "columns" and "tags". It returns nil, rather than panicking, if
// v is not an object, so a mis-ordered build shows up as a missing key the way a
// failed cJSON_CreateObject would.
func (v *Value) AddObject(key string) *Value {
	out := NewObject()
	if !v.Add(key, out) {
		return nil
	}
	return out
}

// AddArray adds a new array member and returns it; see AddObject.
func (v *Value) AddArray(key string) *Value {
	out := NewArray()
	if !v.Add(key, out) {
		return nil
	}
	return out
}

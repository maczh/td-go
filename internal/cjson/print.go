package cjson

// Print renders the tree as cJSON_PrintUnformatted does: no spaces, no newlines,
// members in insertion order.
//
// A nil tree is the C's NULL argument, which makes that function return NULL, so ok
// reports false and the caller is expected to fail the way the caller of
// tmq_get_json_meta expects a NULL -- with an error rather than an empty document.
func (v *Value) Print() (string, bool) {
	if v == nil {
		return "", false
	}
	return string(v.AppendTo(nil)), true
}

// AppendTo appends the rendering of v to dst, which lets a caller that assembles
// several documents into one buffer keep the capacity it already paid for. A nil
// receiver appends nothing.
func (v *Value) AppendTo(dst []byte) []byte {
	if v == nil {
		return dst
	}
	switch v.kind {
	case Null:
		return append(dst, "null"...)
	case True:
		return append(dst, "true"...)
	case False:
		return append(dst, "false"...)
	case Number:
		return appendNumber(dst, v.num)
	case String:
		return appendString(dst, v.str)
	case Array:
		dst = append(dst, '[')
		for i, kid := range v.kids {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = kid.AppendTo(dst)
		}
		return append(dst, ']')
	case Object:
		dst = append(dst, '{')
		for i, kid := range v.kids {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendString(dst, v.keys[i])
			dst = append(dst, ':')
			dst = kid.AppendTo(dst)
		}
		return append(dst, '}')
	}
	// Unreachable: kind only holds the values above. Printing nothing keeps a
	// hand-corrupted Value from producing invalid JSON, which is what an unknown
	// cJSON type does upstream too.
	return dst
}

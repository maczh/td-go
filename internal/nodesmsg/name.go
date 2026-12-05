package nodesmsg

const (
	NameCodeType      int16 = 1
	NameCodeAccountID int16 = 2
	NameCodeDatabase  int16 = 3
	NameCodeTable     int16 = 4
	NameTypeDatabase  int8  = 1
	NameTypeTable     int8  = 2
)

// Name is SName's non-node TLV object used by scans and table references.
type Name struct {
	Type      int8
	AccountID int32
	Database  string
	Table     string
}

func (n Name) Encode() ([]byte, error) {
	e := NewEncoder()
	if err := e.I8(NameCodeType, n.Type); err != nil {
		return nil, err
	}
	if err := e.I32(NameCodeAccountID, n.AccountID); err != nil {
		return nil, err
	}
	if err := e.CStr(NameCodeDatabase, n.Database); err != nil {
		return nil, err
	}
	if err := e.CStr(NameCodeTable, n.Table); err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

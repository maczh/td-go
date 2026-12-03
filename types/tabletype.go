package types

import "strconv"

// TableType is an ETableType value (include/common/taosdef.h:37-46), carried as one byte in the
// table metadata reply and in a create-table request. It is not the same thing as Type: Type says
// what a column holds, TableType says what a table is.
//
// The numbers are stable from 3.3.6.0 through 3.4.4.2 -- the same enum, in the same order, with the
// virtual table types already present in 3.3 -- so no version gate hangs off this type.
type TableType int8

const (
	// NoTable is the zero value, which no reply carries: ETableType starts at one, so a TableType
	// that was never filled in is distinguishable from every real table.
	NoTable   TableType = 0
	Super     TableType = 1 // a stable
	Child     TableType = 2 // a table created from a stable
	Normal    TableType = 3
	Temp      TableType = 4 // a table a nested query builds in memory
	System    TableType = 5 // information_schema and performance_schema
	TSMA      TableType = 6
	View      TableType = 7
	Virtual   TableType = 8 // a virtual normal table, backed by external series
	VirtualCh TableType = 9 // a virtual child table
	TableMax  TableType = 10
)

var tableNames = [...]string{
	Super:     "SUPER_TABLE",
	Child:     "CHILD_TABLE",
	Normal:    "NORMAL_TABLE",
	Temp:      "TEMP_TABLE",
	System:    "SYSTEM_TABLE",
	TSMA:      "TSMA_TABLE",
	View:      "VIEW_TABLE",
	Virtual:   "VIRTUAL_NORMAL_TABLE",
	VirtualCh: "VIRTUAL_CHILD_TABLE",
}

func (t TableType) String() string {
	if int(t) < len(tableNames) && tableNames[t] != "" {
		return tableNames[t]
	}
	return "TABLE_TYPE(" + strconv.Itoa(int(t)) + ")"
}

// Valid reports whether the server could have meant this type.
func (t TableType) Valid() bool { return t > NoTable && t < TableMax }

// IsVirtual reports the two types whose columns are read from another table rather than stored.
func (t TableType) IsVirtual() bool { return t == Virtual || t == VirtualCh }

package proto

// LegacyGroupPlan mirrors the 2.6 SGroupbyExpr consumed by
// createGroupbyExprFromMsg. It is deliberately separate from LegacyQueryInput
// so planner validation and local result merging can share one immutable shape.
type LegacyGroupPlan struct {
	TableIndex int16
	Columns    []LegacyGroupCol
	OrderType  int16
}

// Validate checks the same wire-facing invariants used by the legacy query
// encoder before a group plan is attached to a request.
func (p LegacyGroupPlan) Validate() error {
	if p.TableIndex < 0 {
		return ErrBadLegacyGroupColumn
	}
	if p.OrderType != 0 && p.OrderType != 1 && p.OrderType != 2 {
		return ErrBadLegacyGroupColumn
	}
	for _, col := range p.Columns {
		if col.ColID < 0 || col.ColIdx < 0 || len(col.Name) > 64 {
			return ErrBadLegacyGroupColumn
		}
	}
	return nil
}

// GroupPlan returns a validated immutable copy of the group columns carried by
// a query input. Callers can retain the result while the input is reused.
func (in LegacyQueryInput) GroupPlan() (LegacyGroupPlan, error) {
	p := LegacyGroupPlan{TableIndex: int16(in.TID), Columns: append([]LegacyGroupCol(nil), in.GroupCols...), OrderType: in.GroupOrderType}
	if err := p.Validate(); err != nil {
		return LegacyGroupPlan{}, err
	}
	return p, nil
}

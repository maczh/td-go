package td

import (
	"fmt"

	"github.com/maczh/td-go/v2/proto"
)

type legacy2xWindowRowRef struct {
	leg int
	row int
}

// legacy2xWindowMergeOrder mirrors the 2.6 tLoserTree ordering used before
// global window aggregate partials are merged. Preserving source order for
// equal window timestamps matters to FIRST_DST/LAST_DST, whose merge keeps
// the first partial on timestamp ties. Empty vgroup legs remain tree inputs.
func legacy2xWindowMergeOrder(legs [][]proto.LegacyTableRow) ([]legacy2xWindowRowRef, error) {
	n := len(legs)
	if n == 0 {
		return nil, nil
	}
	positions := make([]int, n)
	tree := make([]int, 2*n)
	for i := 0; i < n; i++ {
		tree[i] = -1
		tree[n+i] = i
		var previous int64
		for rowIdx, row := range legs[i] {
			if len(row) == 0 {
				return nil, fmt.Errorf("td: window merge leg %d row %d has no timestamp: %w", i, rowIdx, Err2xWireFormat)
			}
			ts, ok := row[0].(int64)
			if !ok {
				return nil, fmt.Errorf("td: window merge leg %d row %d has %T timestamp: %w", i, rowIdx, row[0], Err2xWireFormat)
			}
			if rowIdx > 0 && ts < previous {
				return nil, fmt.Errorf("td: window merge leg %d timestamps descend from %d to %d: %w", i, previous, ts, Err2xWireFormat)
			}
			previous = ts
		}
	}
	if n == 1 {
		out := make([]legacy2xWindowRowRef, len(legs[0]))
		for i := range out {
			out[i] = legacy2xWindowRowRef{leg: 0, row: i}
		}
		return out, nil
	}
	compare := func(left, right int) int {
		leftDone := positions[left] >= len(legs[left])
		rightDone := positions[right] >= len(legs[right])
		if leftDone {
			return 1
		}
		if rightDone {
			return -1
		}
		leftTS := legs[left][positions[left]][0].(int64)
		rightTS := legs[right][positions[right]][0].(int64)
		if leftTS < rightTS {
			return -1
		}
		if leftTS > rightTS {
			return 1
		}
		return 0
	}
	adjust := func(leaf int) {
		k := tree[leaf]
		parent := leaf >> 1
		for parent > 0 {
			current := tree[parent]
			if current == -1 {
				tree[parent] = k
				return
			}
			if compare(current, k) < 0 {
				tree[parent], k = k, current
			}
			parent >>= 1
		}
		if k != tree[1] {
			tree[0] = k
		}
	}
	for leaf := 2*n - 1; leaf >= n; leaf-- {
		adjust(leaf)
	}
	out := make([]legacy2xWindowRowRef, 0)
	for {
		winner := tree[0]
		if winner < 0 || positions[winner] >= len(legs[winner]) {
			break
		}
		out = append(out, legacy2xWindowRowRef{leg: winner, row: positions[winner]})
		positions[winner]++
		adjust(winner + n)
	}
	return out, nil
}

package caimandb

import "testing"

// TestMatchValue_ContainsArrayMembership covers the fix: CONTAINS/NOT
// CONTAINS against an array field ("etiquetas": ["a","b"]) must check
// element-by-element membership instead of collapsing the whole array to
// text with fmt.Sprint (which used to make "etiquetas" CONTAINS "a" match
// on the literal substring "a" appearing anywhere in "[a b]", including
// false positives like matching "b" against ["ab"] and false negatives
// like failing to match a target that only appears whole, e.g. "10" vs
// [1, 0]).
func TestMatchValue_ContainsArrayMembership(t *testing.T) {
	cases := []struct {
		name string
		val  any
		op   string
		want any
		ok   bool
	}{
		{"exact element match", []any{"a", "b", "c"}, "CONTAINS", "b", true},
		{"case-insensitive element match", []any{"Red", "Green"}, "CONTAINS", "red", true},
		{"no match when absent as element", []any{"ab", "cd"}, "CONTAINS", "a", false},
		{"numeric elements, exact value not substring", []any{1, 0, 5}, "CONTAINS", 10, false},
		{"numeric element present", []any{1, 10, 5}, "CONTAINS", 10, true},
		{"NOT CONTAINS present element", []any{"a", "b"}, "NOT CONTAINS", "a", false},
		{"NOT CONTAINS absent element", []any{"a", "b"}, "NOT CONTAINS", "z", true},
		// Scalar (non-array) values must keep the original substring
		// behavior -- this fix only changes the []any branch.
		{"scalar substring still works", "hello world", "CONTAINS", "wor", true},
		{"scalar substring miss", "hello world", "CONTAINS", "xyz", false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := matchValue(c.val, Filter{Op: c.op, Value: c.want})
			if got != c.ok {
				t.Errorf("matchValue(%#v, {Op: %q, Value: %#v}) = %v, want %v",
					c.val, c.op, c.want, got, c.ok)
			}
		})
	}
}

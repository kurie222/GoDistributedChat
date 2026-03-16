package snowflake

import "testing"

func TestGeneratorUniqueAscending(t *testing.T) {
	gen, err := New(1)
	if err != nil {
		t.Fatalf("new generator: %v", err)
	}
	seen := make(map[int64]struct{}, 2000)
	last := int64(0)
	for i := 0; i < 2000; i++ {
		id := gen.NextID()
		if id <= last {
			t.Fatalf("id not ascending: last=%d curr=%d", last, id)
		}
		if _, ok := seen[id]; ok {
			t.Fatalf("duplicate id detected: %d", id)
		}
		seen[id] = struct{}{}
		last = id
	}
}

func TestNodeIDRange(t *testing.T) {
	if _, err := New(-1); err == nil {
		t.Fatalf("expect invalid node id error")
	}
	if _, err := New(1 << 10); err == nil {
		t.Fatalf("expect invalid node id error")
	}
}

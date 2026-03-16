package scheduler

import "testing"

func TestToWSEndpoint(t *testing.T) {
	cases := []struct {
		in   string
		path string
		out  string
	}{
		{"http://127.0.0.1:8081", "/ws", "ws://127.0.0.1:8081/ws"},
		{"http://127.0.0.1:8081/", "/ws", "ws://127.0.0.1:8081/ws"},
		{"https://chat.example.com", "/socket", "wss://chat.example.com/socket"},
	}
	for _, c := range cases {
		got := toWSEndpoint(c.in, c.path)
		if got != c.out {
			t.Fatalf("toWSEndpoint(%s,%s)=%s want %s", c.in, c.path, got, c.out)
		}
	}
}

func TestNormalize(t *testing.T) {
	if v := normalizeInt64(10, 20); v != 0.5 {
		t.Fatalf("normalizeInt64 unexpected %v", v)
	}
	if v := normalizeInt64(10, 0); v != 0 {
		t.Fatalf("normalizeInt64 with zero max should be 0")
	}
	if v := normalizeFloat(3, 6); v != 0.5 {
		t.Fatalf("normalizeFloat unexpected %v", v)
	}
	if v := normalizeFloat(3, 0); v != 0 {
		t.Fatalf("normalizeFloat with zero max should be 0")
	}
}

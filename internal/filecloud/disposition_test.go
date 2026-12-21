package filecloud

import (
	"strings"
	"testing"
)

// TestAttachmentDisposition 覆盖 ASCII、非 ASCII、空文件名三种情况。
// TestAttachmentDisposition covers ASCII names, non-ASCII names, and the empty name.
func TestAttachmentDisposition(t *testing.T) {
	cases := []struct {
		name     string
		fallback string
		want     string
		prefix   string
	}{
		{name: "trainer_config.yaml", want: "attachment; filename=trainer_config.yaml"},
		{name: "", fallback: "run-abc", want: "attachment; filename=run-abc"},
		{name: "", want: "attachment"},
		{name: "训练日志.log", prefix: "attachment; filename*=utf-8''"},
	}
	for _, c := range cases {
		got := AttachmentDisposition(c.name, c.fallback)
		if c.prefix != "" {
			if !strings.HasPrefix(got, c.prefix) {
				t.Fatalf("name %q: got %q, want prefix %q", c.name, got, c.prefix)
			}
			continue
		}
		if got != c.want {
			t.Fatalf("name %q fallback %q: got %q, want %q", c.name, c.fallback, got, c.want)
		}
	}
}

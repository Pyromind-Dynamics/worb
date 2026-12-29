package alert

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"testing"
)

type offlineTransport struct{}

func (offlineTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("offline")
}

type feishuResponse struct {
	status int
	body   string
}

func (f feishuResponse) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: f.status, Body: io.NopCloser(strings.NewReader(f.body))}, nil
}

func TestNotifyChecksFeishuResponse(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		ok     bool
	}{
		{200, `{"code":0,"msg":"success"}`, true},
		{503, `{"code":0}`, false},
		{200, `{"code":9499,"msg":"private-details"}`, false},
		{200, `{}`, false},
		{200, `{"code":null}`, false},
		{200, `{"code":0}garbage`, false},
		{200, `not-json`, false},
	} {
		bot := &Feishu{url: "https://example.invalid/hidden", client: &http.Client{Transport: feishuResponse{tc.status, tc.body}}}
		err := bot.Notify(t.Context(), "test")
		if (err == nil) != tc.ok || err != nil && strings.Contains(err.Error(), "private-details") {
			t.Errorf("status=%d body=%s err=%v", tc.status, tc.body, err)
		}
	}
}

func TestNotifyErrorDoesNotLogWebhook(t *testing.T) {
	var logs bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logs)
	bot := &Feishu{url: "https://example.invalid/test-webhook-token", client: &http.Client{Transport: offlineTransport{}}}
	if err := bot.Notify(context.Background(), "test"); err == nil {
		t.Fatal("expected delivery error")
	}
	if logs.Len() == 0 || strings.Contains(logs.String(), "test-webhook-token") {
		t.Fatal("missing diagnostic or leaked webhook")
	}
}

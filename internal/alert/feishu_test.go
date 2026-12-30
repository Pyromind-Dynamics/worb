package alert

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

type offlineTransport struct{}

func (offlineTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return nil, errors.New("offline: " + req.URL.String())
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
		{200, `{"StatusCode":0,"StatusMessage":"success"}`, true},
		{200, `{"StatusCode":9499,"StatusMessage":"private-details"}`, false},
		{200, `{"code":0,"StatusCode":9499}`, true},
		{200, `{"code":0,"StatusCode":"ignored"}`, true},
		{200, `{"code":9499,"StatusCode":0}`, false},
		{200, `{"code":"invalid","StatusCode":0}`, false},
		{200, `{"code":null,"StatusCode":0}`, true},
		{200, `{"StatusCode":null}`, false},
		{200, `{"StatusCode":"0"}`, false},
		{200, ``, false},
		{201, `{"StatusCode":0}`, false},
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
	const webhook = "https://example.invalid/test-webhook-token"
	for name, url := range map[string]string{"transport": webhook, "malformed": webhook + "/%zz"} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			defer log.SetOutput(log.Writer())
			log.SetOutput(&logs)
			bot := &Feishu{url: url, client: &http.Client{Transport: offlineTransport{}}}
			err := bot.Notify(context.Background(), "test")
			if err == nil || strings.Contains(err.Error(), "test-webhook-token") {
				t.Fatal("expected a delivery error without the webhook")
			}
			if logs.Len() == 0 || strings.Contains(logs.String(), "test-webhook-token") {
				t.Fatal("missing diagnostic or leaked webhook")
			}
		})
	}
}

func TestWebhookRequestErrorPreservesContext(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		err := webhookRequestError(&url.Error{Op: "Post", URL: "https://example.invalid/hidden", Err: cause})
		if err != cause {
			t.Fatal("expected only the context error")
		}
	}
}

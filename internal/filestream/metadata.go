package filestream

import (
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
)

const maxPlatformIDBytes = 1 << 10

func requestMetadata(headers http.Header) map[string]any {
	metadata := make(map[string]any)
	remaining := 8 * 1024
	seen := make(map[string]bool)
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		key := strings.ToLower(name)
		if !strings.HasPrefix(key, "x-") {
			continue
		}
		key = strings.ReplaceAll(key[2:], "-", "_")
		if strings.Contains(name, "_") || !validKey(key) {
			continue
		}
		if seen[key] {
			delete(metadata, key)
			continue
		}
		seen[key] = true
		values := headers[name]
		if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
			continue
		}
		value := values[0]
		switch key {
		case "task_id", "node_code", "user_id":
			if len(value) <= maxPlatformIDBytes {
				metadata[key] = strings.Clone(value)
			}
			continue
		}
		size := len(name) + len(value) + 4
		if size > remaining || reservedHeader(key, value) {
			continue
		}
		if raw, ok := strings.CutPrefix(value, "json:"); ok {
			if !json.Valid([]byte(raw)) {
				continue
			}
			metadata[key] = json.RawMessage(raw)
		} else {
			metadata[key] = strings.Clone(value)
		}
		remaining -= size
	}
	return metadata
}

func validKey(key string) bool {
	for _, word := range strings.Split(key, "_") {
		if word == "" {
			return false
		}
		for _, c := range word {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
				return false
			}
		}
	}
	return true
}

func reservedHeader(key, value string) bool {
	switch key {
	case "real_ip", "request_id", "correlation_id", "trace_id", "cluster", "user_metadata", "cloud_trace_context",
		"forwarded", "original_forwarded_for", "request_start", "requested_with",
		"http_method_override", "client_ip", "remote_user", "scheme", "original_uri", "original_url":
		return true
	}
	for _, prefix := range []string{"forwarded_", "proxy_", "envoy_", "amz_", "amzn_", "wandb_", "b3_", "kafka_", "auth_"} {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	compact := strings.ReplaceAll(key, "_", "")
	if strings.HasSuffix(compact, "auth") || strings.Contains(key, "_auth_") || strings.HasSuffix(compact, "token") {
		return true
	}
	if strings.Contains(key, "token_") && !strings.HasSuffix(key, "token_count") {
		return true
	}
	for _, marker := range []string{"authorization", "authentication", "oauth", "authkey", "authtoken", "accesstoken",
		"cookie", "secret", "password", "passwd", "credential", "apikey",
		"accesskey", "privatekey", "clientkey", "securitykey", "signature", "session", "jwt", "csrf", "xsrf", "clientcert"} {
		if strings.Contains(compact, marker) {
			return true
		}
	}
	scheme, _, _ := strings.Cut(value, " ")
	return compact == "key" || strings.EqualFold(scheme, "Bearer") || strings.EqualFold(scheme, "Basic")
}

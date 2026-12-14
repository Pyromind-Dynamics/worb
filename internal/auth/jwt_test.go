package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// usePortalSecret writes web_secret_key into a temp secrets dir and loads it.
// It mirrors the /etc/secrets layout used by db_passwd.
func usePortalSecret(t *testing.T, secret string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, portalSecretFile), []byte(secret), 0600); err != nil {
		t.Fatalf("write portal secret: %v", err)
	}
	resetForTest()
	if err := InitDir(dir); err != nil {
		t.Fatalf("init portal secret: %v", err)
	}
	t.Cleanup(resetForTest)
}

func signPortalToken(t *testing.T, secret string, payload map[string]any) string {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	body := base64.RawURLEncoding.EncodeToString(raw)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(header + "." + body))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return header + "." + body + "." + signature
}

func TestVerifyPortalToken(t *testing.T) {
	usePortalSecret(t, "test-secret")

	token := signPortalToken(t, "test-secret", map[string]any{
		"uid": 1000000359,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	entity, err := VerifyPortalToken(token)
	if err != nil {
		t.Fatalf("verify token: %v", err)
	}
	if entity != "1000000359" {
		t.Fatalf("unexpected entity: %q", entity)
	}
}

func TestVerifyPortalTokenRejects(t *testing.T) {
	usePortalSecret(t, "test-secret")

	future := time.Now().Add(time.Hour).Unix()
	cases := []struct {
		name    string
		secret  string
		payload map[string]any
	}{
		{"wrong secret", "other-secret", map[string]any{"uid": 1, "exp": future}},
		{"expired", "test-secret", map[string]any{"uid": 1, "exp": time.Now().Add(-time.Minute).Unix()}},
		{"missing uid", "test-secret", map[string]any{"exp": future}},
		{"blocked type", "test-secret", map[string]any{"uid": 1, "exp": future, "type": "password_reset"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			token := signPortalToken(t, tc.secret, tc.payload)
			if _, err := VerifyPortalToken(token); err == nil {
				t.Fatal("expected verification to fail")
			}
		})
	}
}

func TestPortalSecretFileParsing(t *testing.T) {
	// 与 db_passwd 一致：只去掉末尾换行，保留其它字符（包括空格），不按逗号拆分。
	usePortalSecret(t, " first, second \n")
	secrets := portalJWTSecrets()
	if len(secrets) != 1 || secrets[0] != " first, second " {
		t.Fatalf("secrets=%q", secrets)
	}
	if !Enforced() {
		t.Fatal("expected portal JWT enforcement")
	}
}

func TestPortalSecretMissingFileIsOptional(t *testing.T) {
	// 文件读取规则与 db_passwd 一致；但 web_secret_key 允许未挂载：
	// lookup-only 部署仍需启动，控制台读接口由 RequirePortalSession 返回 503。
	resetForTest()
	t.Cleanup(resetForTest)
	if err := InitDir(t.TempDir()); err != nil {
		t.Fatalf("missing secret file should not fail: %v", err)
	}
	if Enforced() {
		t.Fatal("missing secret file must leave enforcement disabled")
	}
}

func TestPortalSecretIgnoresEnv(t *testing.T) {
	t.Setenv("PORTAL_JWT_SECRET", "env-secret")
	t.Setenv("PORTAL_JWT_SECRET_FILE", "/tmp/does-not-matter")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, portalSecretFile), []byte("file-secret\n"), 0600); err != nil {
		t.Fatalf("write portal secret: %v", err)
	}
	resetForTest()
	t.Cleanup(resetForTest)
	if err := InitDir(dir); err != nil {
		t.Fatalf("read file secret: %v", err)
	}
	secrets := portalJWTSecrets()
	if len(secrets) != 1 || secrets[0] != "file-secret" {
		t.Fatalf("secret = %v, want [file-secret]", secrets)
	}
}

func TestPortalSecretEmptyFileFails(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, portalSecretFile), []byte("\r\n"), 0600); err != nil {
		t.Fatalf("write empty portal secret: %v", err)
	}
	resetForTest()
	t.Cleanup(resetForTest)
	if err := InitDir(dir); err == nil {
		t.Fatal("empty secret file should fail startup")
	}
}

func TestVerifyPortalTokenSkipsEnvCheckByDefault(t *testing.T) {
	usePortalSecret(t, "test-secret")
	t.Setenv("APP_ENV", "prod")
	t.Setenv("WORB_TOKEN_ENVS", "")
	token := signPortalToken(t, "test-secret", map[string]any{
		"uid": 42,
		"exp": time.Now().Add(time.Hour).Unix(),
		"env": "pre2",
	})
	if _, err := VerifyPortalToken(token); err != nil {
		t.Fatalf("unset WORB_TOKEN_ENVS must accept any env: %v", err)
	}
}

func TestVerifyPortalTokenAcceptsConfiguredEnvironments(t *testing.T) {
	usePortalSecret(t, "test-secret")
	t.Setenv("APP_ENV", "prod")
	t.Setenv("WORB_TOKEN_ENVS", "prod, pre2")
	exp := time.Now().Add(time.Hour).Unix()

	for _, env := range []string{"prod", "pre2"} {
		token := signPortalToken(t, "test-secret", map[string]any{
			"uid": 42,
			"exp": exp,
			"env": env,
		})
		if _, err := VerifyPortalToken(token); err != nil {
			t.Fatalf("env %q should be accepted: %v", env, err)
		}
	}

	token := signPortalToken(t, "test-secret", map[string]any{"uid": 42, "exp": exp, "env": "dev"})
	if _, err := VerifyPortalToken(token); err == nil {
		t.Fatal("environment dev must be rejected")
	}
}

func TestVerifyPortalTokenAcceptsCommaSecret(t *testing.T) {
	// 门户对整个文件内容签名；逗号也是密钥的一部分，不能拆成两把。
	usePortalSecret(t, "old-secret,new-secret")
	token := signPortalToken(t, "old-secret,new-secret", map[string]any{
		"uid": 42,
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	entity, err := VerifyPortalToken(token)
	if err != nil {
		t.Fatalf("verify comma token: %v", err)
	}
	if entity != "42" {
		t.Fatalf("entity=%q", entity)
	}
}

func TestVerifyPortalTokenEnforcesEnvironment(t *testing.T) {
	usePortalSecret(t, "test-secret")
	t.Setenv("APP_ENV", "prod")
	t.Setenv("WORB_TOKEN_ENVS", "prod")
	exp := time.Now().Add(time.Hour).Unix()

	cases := []struct {
		name    string
		env     any
		wantErr bool
	}{
		{"same env", "prod", false},
		{"other env", "pre2", true},
		{"legacy token without env", nil, false},
		{"env with whitespace and case", " Prod ", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := map[string]any{"uid": 42, "exp": exp}
			if tc.env != nil {
				payload["env"] = tc.env
			}
			token := signPortalToken(t, "test-secret", payload)
			_, err := VerifyPortalToken(token)
			if tc.wantErr && err == nil {
				t.Fatal("expected environment mismatch")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

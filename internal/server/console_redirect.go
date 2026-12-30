package server

import (
	"net/url"
	"os"
	"strings"
)

// consoleWebBaseURL 返回当前环境的 Console 根地址；未配置时返回空串，调用方回退到 worb 内置页面。
// consoleWebBaseURL returns the Console origin for the current environment, or an empty string so callers can fall back to the built-in worb UI.
func consoleWebBaseURL() string {
	// Agent: 显式环境变量优先，便于不同集群按需覆盖 Console 域名。
	for _, key := range []string{"WORB_CONSOLE_BASE_URL", "CONSOLE_WEB_BASE_URL"} {
		if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
			// Agent: 显式配置不做 APP_ENV 兜底，避免错误配置被静默掩盖。
			return normalizeConsoleBaseURL(raw)
		}
	}
	// Agent: 未显式配置时按 APP_ENV 对齐 Portal 的 Console 域名映射。
	switch strings.ToLower(strings.TrimSpace(os.Getenv("APP_ENV"))) {
	case "prod":
		return "https://console.pyromind.ai"
	case "pre":
		return "https://pre-console.pyromind.ai"
	case "pre2":
		return "https://pre2-console.pyromind.ai"
	default:
		return ""
	}
}

// normalizeConsoleBaseURL 规范化 Console 根地址；非 http(s) 或缺少 host 时返回空串，防止错误配置造成开放重定向。
// normalizeConsoleBaseURL normalizes the Console origin and returns an empty string for non-http(s) or hostless values to prevent open redirects.
func normalizeConsoleBaseURL(raw string) string {
	// Agent: 去掉尾部斜杠，避免与后续路径拼接出双斜杠。
	raw = strings.TrimRight(strings.TrimSpace(raw), "/")
	// Agent: 只接受带 host 的 http(s) 绝对地址；配置来自环境变量而非请求参数。
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return ""
	}
	return raw
}

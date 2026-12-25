/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package naming

import "regexp"

type redactRule struct {
	re   *regexp.Regexp
	repl string
}

var secretRules = []redactRule{
	// PEM private key blocks (multi-line or single-line headers).
	{
		re: regexp.MustCompile(
			`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`,
		),
		repl: "[REDACTED_PRIVATE_KEY]",
	},
	{
		re: regexp.MustCompile(
			`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[^\r\n]*(?:\r?\n(?:(?:Proc-Type|DEK-Info):[^\r\n]*|))*(?:\r?\n)*` +
				`(?:[A-Za-z0-9+/=]{8,}(?:\r?\n[A-Za-z0-9+/=]{8,})*(?:\r?\n[A-Za-z0-9+/]{1,7}={0,2}(\r?\n|\.\.\.|$))?|` +
				`[A-Za-z0-9+/]{1,7}={0,2}(\r?\n|\.\.\.|$))?`,
		),
		repl: "[REDACTED_PRIVATE_KEY]${1}${2}",
	},
	// Authorization Bearer, Basic, Token, and ApiKey headers/credentials.
	{
		re: regexp.MustCompile(
			`(?i)\b(bearer\s+|basic\s+|authorization\s*:\s*(?:token|apikey|api-key)\s+)[A-Za-z0-9\-._~+/]+=*`,
		),
		repl: "${1}[REDACTED]",
	},
	// URL embedded credentials across any URI scheme: scheme://[user]:pass@host.
	{
		re: regexp.MustCompile(
			`(?i)\b([a-z][a-z0-9+.-]*://[^:\s/@]*:)([^@\s/]+)(@)`,
		),
		repl: "${1}[REDACTED]${3}",
	},
	// JSON Web Tokens (3 base64url segments starting with eyJ).
	{
		re:   regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`),
		repl: "[REDACTED]",
	},
	// Cloud & ML provider tokens (AWS, Aliyun, GCP, GitHub classic/fine-grained,
	// GitLab, OpenAI/Anthropic, HF, W&B, NVIDIA NGC, PyPI, Slack).
	{
		re: regexp.MustCompile(
			`\b(?:(?:AKIA|ASIA)[0-9A-Z]{16}|LTAI[0-9A-Za-z]{12,24}|AIza[0-9A-Za-z\-_]{35,}|` +
				`gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9\-_]{20,}|` +
				`sk-[A-Za-z0-9\-_]{20,}|hf_[A-Za-z0-9]{20,}|wandb_v1_[A-Za-z0-9_]{20,}|` +
				`nvapi-[A-Za-z0-9\-_]{20,}|pypi-[A-Za-z0-9\-_]{20,}|` +
				`xox[baprs]-[0-9A-Za-z\-]{10,})\b`,
		),
		repl: "[REDACTED]",
	},
	// Key-value, JSON, camelCase/prefixed env var, header & query-parameter secret assignments
	// (e.g. HF_TOKEN=..., {"api_key": "..."}, {"accessToken": "..."}, AWS_SECRET_ACCESS_KEY=..., X-Auth-Token: ...).
	{
		re: regexp.MustCompile(
			`(?i)(^|[\s?&;,{"'(\[])((?:[A-Za-z0-9_.-]*[_-])?(?:password|passwd|secret(?:[_-]?access[_-]?key|[_-]?key)?|` +
				`client[_-]?secret|token|api[_-]?key|access[_-]?key|private[_-]?key|` +
				`x-amz-signature|hmac[_-]?sig|signature)(?:\\?["'])?\s*[:=]\s*(?:\\?["'])?)([^\s"',;}{&)\x5d\\]+)`,
		),
		repl: "${1}${2}[REDACTED]",
	},
	// CamelCase secret fields without separators (e.g. accessToken, dbPassword, webhookSecret, clientApiKey).
	{
		re: regexp.MustCompile(
			`(^|[\s?&;,{"'(\[])([A-Za-z0-9.-]*(?:[a-z0-9](?:Password|Passwd|Secret(?:AccessKey|Key)?|` +
				`Token|ApiKey|AccessKey|PrivateKey|Signature))` +
				`(?:\\?["'])?\s*[:=]\s*(?:\\?["'])?)([^\s"',;}{&)\x5d\\]+)`,
		),
		repl: "${1}${2}[REDACTED]",
	},
	// Signed URL query-parameter ?sig=... / &sig=... (e.g. Azure SAS), without false-matching process exit "sig=11".
	{
		re:   regexp.MustCompile(`(?i)([?&]sig=)([^&\s"']+)`),
		repl: "${1}[REDACTED]",
	},
}

// RedactSecrets masks credential-like tokens from diagnostic strings before
// storing them in TrainTask status fields, events, or external fault reports.
func RedactSecrets(s string) string {
	if s == "" {
		return s
	}
	out := s
	for _, r := range secretRules {
		out = r.re.ReplaceAllString(out, r.repl)
	}
	return out
}

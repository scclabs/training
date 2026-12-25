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

import (
	"strings"
	"testing"
)

func TestRedactSecrets(t *testing.T) {
	in := "error: Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc " +
		"Basic dXNlcjpwYXNz " +
		"jwt=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U " +
		"url=https://admin:supersecret@db.internal/app?sig=abcdef123456 " +
		"amqp=amqps://mq:brokerpass@mq.internal/vhost " +
		"aws=AKIAIOSFODNN7EXAMPLE aliyun=LTAI5tAbCdEfGhIjKlMnOpQr " +
		"gcp=AIzaSyA1234567890abcdefghijklmnopqrstuvw " +
		"slack=xoxb-1234567890-abcdef123456 " +
		"hf=hf_abcdefghijklmnopqrstuvwxyz1234 " +
		"HF_TOKEN=myhftoken99 AWS_SECRET_ACCESS_KEY=awssec999 WANDB_API_KEY=wandbsec88 DB_PASSWORD=dbpass77 " +
		"X-Auth-Token: hdrtok66 " +
		"token=ghp_1234567890abcdefghij123456 password=mysecretpass " +
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\n-----END RSA PRIVATE KEY-----"
	out := RedactSecrets(in)
	leaks := []string{
		"eyJhbGciOiJIUzI1NiJ9",
		"dXNlcjpwYXNz",
		"dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
		"supersecret",
		"brokerpass",
		"abcdef123456",
		"AKIAIOSFODNN7EXAMPLE",
		"LTAI5tAbCdEfGhIjKlMnOpQr",
		"AIzaSyA1234567890abcdefghijklmnopqrstuvw",
		"xoxb-1234567890-abcdef123456",
		"hf_abcdefghijklmnopqrstuvwxyz1234",
		"myhftoken99",
		"awssec999",
		"wandbsec88",
		"dbpass77",
		"hdrtok66",
		"ghp_1234567890abcdefghij123456",
		"mysecretpass",
		"MIIEowIBAAKCAQEA",
	}
	for _, leaked := range leaks {
		if strings.Contains(out, leaked) {
			t.Fatalf("RedactSecrets leaked %q in %q", leaked, out)
		}
	}
	if !strings.Contains(out, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in %q", out)
	}
}

func TestRedactSecretsJSONNewPrefixesAndSignalPreservation(t *testing.T) {
	in := `{"api_key": "sk-json-secret-value", "token": "tok_json_999"} ` +
		`gh=github_pat_11ABCDEFGH0123456789abcdef ` +
		`ngc=nvapi-AbCdEf0123456789_xyz123456 ` +
		`py=pypi-AgEIcHlwaS5vcmcCJDEyMzQ1Njc4OTA ` +
		`Process terminated with sig=11`
	out := RedactSecrets(in)
	for _, leaked := range []string{
		"sk-json-secret-value",
		"tok_json_999",
		"github_pat_11ABCDEFGH0123456789abcdef",
		"nvapi-AbCdEf0123456789_xyz123456",
		"pypi-AgEIcHlwaS5vcmcCJDEyMzQ1Njc4OTA",
	} {
		if strings.Contains(out, leaked) {
			t.Fatalf("RedactSecrets leaked %q in %q", leaked, out)
		}
	}
	if !strings.Contains(out, "Process terminated with sig=11") {
		t.Fatalf("RedactSecrets falsely redacted process exit signal in %q", out)
	}
}

func TestRedactSecretsTruncatedPEMEmptyUserURLAndEscapedJSON(t *testing.T) {
	in := "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\nTruncatedSecretBodyBase64Line1234\n" +
		"redis://:redispass99@redis.internal:6379/0 " +
		"connect(password=parenpass77) [token=brackettok88] " +
		`nested={\"api_key\":\"escapedkey55\"}`
	out := RedactSecrets(in)
	for _, leaked := range []string{
		"MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw",
		"TruncatedSecretBodyBase64Line1234",
		"redispass99",
		"parenpass77",
		"brackettok88",
		"escapedkey55",
	} {
		if strings.Contains(out, leaked) {
			t.Fatalf("RedactSecrets leaked %q in %q", leaked, out)
		}
	}
}

func TestQualifiedNameSanitizeDisambiguation(t *testing.T) {
	a := QualifiedName("foo-bar", "r1-1")
	b := QualifiedName("foo.bar", "r1-1")
	c := QualifiedName("foo--bar", "r1-1")
	if a == b || a == c || b == c {
		t.Fatalf("QualifiedName collision across normalized names: a=%q b=%q c=%q", a, b, c)
	}
}

func TestUTF8TruncationAndSafeFilename(t *testing.T) {
	zh := strings.Repeat("显存溢出测试", 40)
	head := TruncateHeadUTF8(zh, 64)
	if len(head) > 64 || !strings.HasSuffix(head, "...") {
		t.Fatalf("TruncateHeadUTF8 invalid: len=%d val=%q", len(head), head)
	}
	tail := TruncateTailUTF8(zh, 64)
	if len(tail) > 67 || !strings.HasPrefix(tail, "...") {
		t.Fatalf("TruncateTailUTF8 invalid: len=%d val=%q", len(tail), tail)
	}
	for _, valid := range []string{"id_ed25519", "authorized_keys", "ssh_host_ecdsa_key.pub"} {
		if err := ValidateSafeFilename(valid); err != nil {
			t.Fatalf("ValidateSafeFilename(%q) unexpected error: %v", valid, err)
		}
	}
	for _, bad := range []string{"", ".", "..", "../id_rsa", "dir/key", "a b", "key;rm"} {
		if err := ValidateSafeFilename(bad); err == nil {
			t.Fatalf("ValidateSafeFilename(%q) succeeded, want error", bad)
		}
	}
}

func FuzzValidateMountPath(f *testing.F) {
	f.Add("/data")
	f.Add("/")
	f.Add("/dev/shm")
	f.Add("/data/../etc/passwd")
	f.Add("/data/$(id)")
	f.Add("relative/path")
	f.Fuzz(func(_ *testing.T, p string) {
		_ = ValidateMountPath(p)
		_ = ValidateSubPath(p)
		_ = PathOverlaps(p, "/dev/shm")
		_ = RedactSecrets(p)
	})
}

func TestRedactSecretsDeepReviewRegressions(t *testing.T) {
	in := "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,0123456789ABCDEF\n\n" +
		"EncryptedKeyBodyBase64Line1234567890\n" +
		`{"accessToken":"camelTok123","dbPassword":"camelPass456","webhookSecret":"camelSec789"} ` +
		"Authorization: Token tok_header_val11 Authorization: ApiKey key_header_val22"
	out := RedactSecrets(in)
	for _, leaked := range []string{
		"EncryptedKeyBodyBase64Line1234567890",
		"camelTok123",
		"camelPass456",
		"camelSec789",
		"tok_header_val11",
		"key_header_val22",
	} {
		if strings.Contains(out, leaked) {
			t.Fatalf("RedactSecrets leaked %q in %q", leaked, out)
		}
	}

	// Trailing 1-7 char truncated PEM tail (at EOF, before "...", or before newline) must be redacted.
	const shortTail = "ZXY9"
	for _, inTail := range []string{
		"-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\n" + shortTail,
		"-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\n" + shortTail + "...",
		"-----BEGIN PRIVATE KEY-----\n" + shortTail + "==",
	} {
		got := RedactSecrets(inTail)
		if strings.Contains(got, shortTail) {
			t.Fatalf("RedactSecrets(%q) leaked short tail %q in %q", inTail, shortTail, got)
		}
	}
}

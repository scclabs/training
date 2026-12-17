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

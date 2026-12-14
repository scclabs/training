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

import "testing"

func TestValidateMountPathRejectsUncleanRootAndShellMetachars(t *testing.T) {
	bad := []string{
		"/", "//", "///", "/.", "/./", "/.//",
		"/data/$(id)", "/data/`whoami`", `/data/"evil"`, "/data/'evil'",
		"/data;rm", "/data|cat", "/data&bg", "/data\x00null", "relative/path",
	}
	for _, p := range bad {
		if err := ValidateMountPath(p); err == nil {
			t.Errorf("ValidateMountPath(%q) succeeded, want rejection", p)
		}
	}
	for _, good := range []string{"/workspace/data", "/mnt/model-v1.0_alpha", "/data+1"} {
		if err := ValidateMountPath(good); err != nil {
			t.Errorf("ValidateMountPath(%q) unexpected error: %v", good, err)
		}
	}
}

func TestPathOverlapsRootAndNested(t *testing.T) {
	if !PathOverlaps("/", "/data") {
		t.Fatal("PathOverlaps('/', '/data') = false, want true")
	}
	if !PathOverlaps("/data", "/") {
		t.Fatal("PathOverlaps('/data', '/') = false, want true")
	}
	if !PathOverlaps("/data", "/data/sub") {
		t.Fatal("PathOverlaps('/data', '/data/sub') = false, want true")
	}
	if PathOverlaps("/data", "/data2") {
		t.Fatal("PathOverlaps('/data', '/data2') = true, want false")
	}
}

func TestShellSingleQuote(t *testing.T) {
	got := ShellSingleQuote("/data/a'b/$(id)")
	want := `'/data/a'\''b/$(id)'`
	if got != want {
		t.Fatalf("ShellSingleQuote = %q, want %q", got, want)
	}
}

func TestValidateDatasetURI(t *testing.T) {
	for _, good := range []string{"s3://bucket/prefix", "tos://ml-bucket/v1", "oss://b/p", "gs://b/p", "cos://b/p"} {
		if err := ValidateDatasetURI(good, nil); err != nil {
			t.Errorf("ValidateDatasetURI(%q) unexpected error: %v", good, err)
		}
	}
	for _, bad := range []string{
		"", "not-a-uri", "http://169.254.169.254/latest", "file:///etc/passwd",
		"s3://user:pass@bucket/prefix", "s3://bucket/path with space",
	} {
		if err := ValidateDatasetURI(bad, nil); err == nil {
			t.Errorf("ValidateDatasetURI(%q) succeeded, want rejection", bad)
		}
	}
}

func TestValidateRelativeKeyPath(t *testing.T) {
	if err := ValidateRelativeKeyPath("config.yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, bad := range []string{"", "/abs/path", "../escape", "a/../b", "has space", "a\x00b"} {
		if err := ValidateRelativeKeyPath(bad); err == nil {
			t.Errorf("ValidateRelativeKeyPath(%q) succeeded, want rejection", bad)
		}
	}
}

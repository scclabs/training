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

func TestValidateRelativeKeyPath(t *testing.T) {
	for _, good := range []string{"config.yaml", "nested/dir/app.conf"} {
		if err := ValidateRelativeKeyPath(good); err != nil {
			t.Fatalf("ValidateRelativeKeyPath(%q) unexpected error: %v", good, err)
		}
	}
	for _, bad := range []string{
		"", ".", "..", "dir/", "a//b", "a/./b", "./cfg",
		"/abs/path", "../escape", "a/../b", "has space", "a\x00b",
	} {
		if err := ValidateRelativeKeyPath(bad); err == nil {
			t.Errorf("ValidateRelativeKeyPath(%q) succeeded, want rejection", bad)
		}
	}
}

func TestQualifiedNameWithLimit(t *testing.T) {
	got := QualifiedNameWithLimit("very-long-traintask-name-that-would-exceed-dns1035-budget", "r1-1", 26)
	if len(got) > 26 {
		t.Fatalf("QualifiedNameWithLimit len=%d > 26: %q", len(got), got)
	}
	if !strings.HasSuffix(got, "-r1-1") {
		t.Fatalf("expected suffix -r1-1, got %q", got)
	}
	got2 := QualifiedNameWithLimit("very-long-traintask-name-that-would-exceed-dns1035-budget-2", "r1-1", 26)
	if got == got2 {
		t.Fatalf("distinct prefixes collided: %q", got)
	}
}

func TestValidateEnvNameWithScope(t *testing.T) {
	if err := ValidateEnvNameWithScope("MASTER_ADDR", false); err == nil {
		t.Fatal("expected MASTER_ADDR rejected when allowRendezvous=false")
	}
	if err := ValidateEnvNameWithScope("MASTER_ADDR", true); err != nil {
		t.Fatalf("expected MASTER_ADDR allowed when allowRendezvous=true, got %v", err)
	}
	if err := ValidateEnvNameWithScope("PET_MASTER_ADDR", true); err != nil {
		t.Fatalf("expected PET_MASTER_ADDR allowed when allowRendezvous=true, got %v", err)
	}
	if err := ValidateEnvNameWithScope("TASK_ID", true); err == nil {
		t.Fatal("expected TASK_ID always rejected even when allowRendezvous=true")
	}
	if err := ValidateEnvNameWithScope("TRAINING_HOSTFILE", true); err == nil {
		t.Fatal("expected TRAINING_HOSTFILE always rejected even when allowRendezvous=true")
	}
}

package orasstate

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestReleaseCompatibility executes code from local release tags. Run only
// with trusted tags in a full checkout, against a fresh loopback registry.
func TestReleaseCompatibility(t *testing.T) {
	if os.Getenv("TF_ORAS_COMPAT_TEST") != "1" {
		t.Skip("set TF_ORAS_COMPAT_TEST=1 with all release tags available")
	}
	driver, err := filepath.Abs("testdata/compat/main.go")
	if err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, dir, program string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), program, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOWORK=off")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v: %v\n%s", program, args, err, out)
		}
		return string(out)
	}
	stable := regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)
	var tags []string
	for _, tag := range strings.Fields(run(t, ".", "git", "tag", "--list", "--sort=version:refname")) {
		if stable.MatchString(tag) {
			tags = append(tags, tag)
		}
	}
	if len(tags) == 0 || tags[0] != "v0.1.0" {
		t.Fatal("missing release history; fetch all tags including v0.1.0")
	}
	build := func(t *testing.T, dir string) string {
		t.Helper()
		bin := filepath.Join(t.TempDir(), "driver")
		run(t, dir, "go", "build", "-mod=readonly", "-buildvcs=false", "-o", bin, driver)
		return bin
	}
	current := build(t, ".")
	port := freeLocalPort(t)
	startZot(t, port)
	host := "127.0.0.1:" + port
	waitForZot(t, host)
	t.Logf("testing %d stable tags, %d storage configurations", len(tags), len(tags)*8)
	for _, tag := range tags {
		t.Run(tag, func(t *testing.T) {
			dir := t.TempDir()
			archive := filepath.Join(t.TempDir(), "source.tar")
			run(t, ".", "git", "archive", "--output="+archive, "refs/tags/"+tag)
			run(t, dir, "tar", "-xf", archive)
			old := build(t, dir)
			steps := []struct{ bin, action string }{
				{old, "seed"},
				{current, "upgrade"},
				{old, "rollback"},
				{current, "reopen"},
				{old, "check-update"},
			}
			for _, layout := range []string{"hashed", "legacy"} {
				for _, compression := range []string{"plain", "gzip"} {
					for _, history := range []string{"current", "history"} {
						name := strings.Join([]string{layout, compression, history}, "-")
						t.Run(name, func(t *testing.T) {
							t.Parallel()
							repo := "compat/" + tag + "-" + name
							for _, step := range steps {
								run(t, ".", step.bin, host, repo, layout, compression, history, step.action)
							}
						})
					}
				}
			}
		})
	}
}

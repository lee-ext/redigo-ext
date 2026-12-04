package test

import (
	"embed"
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

//go:embed testdata/*_test.go
var whiteboxSources embed.FS

var whiteboxFlags []string
var whiteboxBench = flag.String("whitebox.bench", "", "run matching white-box benchmarks")

// The overlay puts the centrally stored tests in their production packages
// for compilation so they can exercise private implementation details.
func TestWhitebox(t *testing.T) {
	testDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(testDir)
	const sources = "testdata"
	entries, err := whiteboxSources.ReadDir(sources)
	if err != nil {
		t.Fatal(err)
	}
	files := make(map[string]string, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		pkg := "redigox"
		if respName, ok := strings.CutPrefix(name, "resp_"); ok {
			name = respName
			pkg = "internal/redistest/resp"
		}
		files[filepath.Join(root, pkg, name)] = filepath.Join(testDir, sources, entry.Name())
	}
	overlay, err := json.Marshal(struct {
		Replace map[string]string
	}{Replace: files})
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(t.TempDir(), "overlay.json")
	if err := os.WriteFile(filename, overlay, 0o600); err != nil {
		t.Fatal(err)
	}

	args := append([]string{"test", "-overlay", filename, "-count=1"}, whiteboxFlags...)
	if *whiteboxBench != "" {
		args = append(args, "-run=^$", "-bench="+*whiteboxBench)
	}
	if testing.Verbose() {
		args = append(args, "-v")
	}
	args = append(args, "./redigox", "./internal/redistest/resp")
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = root
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("white-box go test: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}

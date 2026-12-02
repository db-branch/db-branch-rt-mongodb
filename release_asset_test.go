package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type archiveEntry struct {
	hdr  tar.Header
	body []byte
}

func readReleaseArchive(t *testing.T, archivePath string) []archiveEntry {
	t.Helper()
	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatalf("open archive: %v", err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var entries []archiveEntry
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("tar next: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read tar entry %q: %v", hdr.Name, err)
		}
		entries = append(entries, archiveEntry{hdr: *hdr, body: data})
	}
	return entries
}

func runReleaseAsset(t *testing.T, version, arch, outDir, keyPath, keyID, epoch string) ([]byte, error) {
	t.Helper()
	cmd := exec.Command("scripts/release-asset.sh", version, arch, outDir)
	env := append([]string(nil), os.Environ()...)
	env = append(env, "SIGNING_KEY="+keyPath, "SIGNING_KEY_ID="+keyID)
	if epoch != "" {
		env = append(env, "SOURCE_DATE_EPOCH="+epoch)
	}
	cmd.Env = env
	return cmd.CombinedOutput()
}

func TestReleaseAsset_アーカイブ構造とマニフェストと署名と再現性を検証する(t *testing.T) {
	openssl := findOpenSSL3(t)
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not found")
	}
	stageDir := filepath.Join("dist", "stage-amd64")
	t.Cleanup(func() {
		_ = os.RemoveAll(stageDir)
		_ = os.Remove("dist")
	})

	keyDir := t.TempDir()
	privPath, wantPubText := generateTestKey(t, openssl, keyDir)

	const (
		version   = "0.1.0"
		arch      = "amd64"
		keyID     = "test-release-2026"
		epochStr  = "1700000000"
		epochInt  = int64(1700000000)
		installTo = "/usr/lib/db-branch/runtimes/mongodb"
		binName   = "db-branch-rt-mongodb"
	)

	out1 := t.TempDir()
	if out, err := runReleaseAsset(t, version, arch, out1, privPath, keyID, epochStr); err != nil {
		t.Fatalf("release-asset.sh (run 1) failed: %v\n%s", err, out)
	}

	archiveName := binName + "_" + version + "_linux_" + arch + ".tar.gz"
	archivePath1 := filepath.Join(out1, archiveName)
	entries := readReleaseArchive(t, archivePath1)

	allowed := map[string]int64{
		binName:             0o755,
		"manifest.json":     0o644,
		"manifest.json.sig": 0o644,
		"runtimes.json":     0o644,
		keyID + ".pub":      0o644,
	}
	byName := make(map[string]archiveEntry, len(entries))
	for _, e := range entries {
		name := e.hdr.Name
		if name == "" || strings.HasPrefix(name, ".") || strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) {
			t.Fatalf("unsafe tar entry name: %q", name)
		}
		if e.hdr.Typeflag != tar.TypeReg {
			t.Fatalf("entry %q: typeflag = %q, want regular file", name, e.hdr.Typeflag)
		}
		wantMode, ok := allowed[name]
		if !ok {
			t.Fatalf("unexpected archive entry %q", name)
		}
		if e.hdr.Mode&0o7000 != 0 || e.hdr.Mode&0o777 != wantMode {
			t.Fatalf("entry %q: unexpected mode %04o", name, e.hdr.Mode)
		}
		if e.hdr.Uid != 0 || e.hdr.Gid != 0 || e.hdr.ModTime.Unix() != epochInt {
			t.Fatalf("entry %q: unexpected metadata uid=%d gid=%d mtime=%d", name, e.hdr.Uid, e.hdr.Gid, e.hdr.ModTime.Unix())
		}
		byName[name] = e
	}
	if len(byName) != len(allowed) {
		t.Fatalf("archive entry count = %d, want %d", len(byName), len(allowed))
	}

	var manifest struct {
		Engine        string `json:"engine"`
		ModuleVersion string `json:"module_version"`
		Binary        string `json:"binary"`
		BinarySHA256  string `json:"binary_sha256"`
		Catalog       string `json:"catalog"`
		CatalogSHA256 string `json:"catalog_sha256"`
		RunAsUser     string `json:"run_as_user"`
	}
	if err := json.Unmarshal(byName["manifest.json"].body, &manifest); err != nil {
		t.Fatalf("unmarshal manifest.json: %v", err)
	}
	if manifest.Engine != "mongodb" || manifest.ModuleVersion != version ||
		manifest.Binary != installTo+"/"+binName || manifest.RunAsUser != "db-branch-rt-mongodb" {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	binBytes := byName[binName].body
	if !bytes.HasPrefix(binBytes, []byte{0x7f, 'E', 'L', 'F'}) {
		t.Fatalf("binary does not start with ELF magic")
	}
	binSum := sha256.Sum256(binBytes)
	if manifest.BinarySHA256 != hex.EncodeToString(binSum[:]) {
		t.Fatalf("binary_sha256 mismatch")
	}
	catSum := sha256.Sum256(byName["runtimes.json"].body)
	if manifest.Catalog != installTo+"/runtimes.json" || manifest.CatalogSHA256 != hex.EncodeToString(catSum[:]) {
		t.Fatalf("catalog / catalog_sha256 mismatch: got (%q, %q), want (%q, %q)",
			manifest.Catalog, manifest.CatalogSHA256, installTo+"/runtimes.json", hex.EncodeToString(catSum[:]))
	}
	if string(byName[keyID+".pub"].body) != wantPubText {
		t.Fatalf("bundled %s.pub mismatch", keyID)
	}

	verifyDir := t.TempDir()
	keysDir := filepath.Join(verifyDir, "keys")
	_ = os.MkdirAll(keysDir, 0o755)
	manPath := filepath.Join(verifyDir, "manifest.json")
	sigPath := filepath.Join(verifyDir, "manifest.json.sig")
	_ = os.WriteFile(manPath, byName["manifest.json"].body, 0o644)
	_ = os.WriteFile(sigPath, byName["manifest.json.sig"].body, 0o644)
	_ = os.WriteFile(filepath.Join(keysDir, keyID+".pub"), byName[keyID+".pub"].body, 0o644)
	if got := verifyLikeLoader(t, manPath, sigPath, keysDir); got != keyID {
		t.Fatalf("verified key_id = %q, want %q", got, keyID)
	}

	out2 := t.TempDir()
	if out, err := runReleaseAsset(t, version, arch, out2, privPath, keyID, epochStr); err != nil {
		t.Fatalf("release-asset.sh (run 2) failed: %v\n%s", err, out)
	}
	raw1, _ := os.ReadFile(archivePath1)
	raw2, _ := os.ReadFile(filepath.Join(out2, archiveName))
	if !bytes.Equal(raw1, raw2) {
		t.Fatalf("archive is not reproducible")
	}
}

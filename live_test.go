//go:build live

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLiveMongoDBFeed_カタログエントリとPGP署名が公式と一致する(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	v, err := newUpstreamVerifier(&http.Client{Timeout: 5 * time.Minute})
	if err != nil {
		t.Fatalf("newUpstreamVerifier: %v", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, DefaultMongoDBFeedURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := v.httpClient().Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", DefaultMongoDBFeedURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("feed status = %s", resp.Status)
	}
	var feed struct {
		Versions []mongoFeedVersion `json:"versions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&feed); err != nil {
		t.Fatalf("decode full.json: %v", err)
	}

	byVer := map[string]mongoFeedVersion{}
	for _, fv := range feed.Versions {
		byVer[fv.Version] = fv
	}

	// Verify metadata of every pinned catalog entry against live full.json.
	for _, entry := range releases {
		fv, ok := byVer[entry.Version]
		if !ok {
			t.Errorf("version %s not found in live full.json", entry.Version)
			continue
		}
		arch, distro, ok := strings.Cut(entry.Platform, "/")
		if !ok {
			t.Errorf("invalid platform %q", entry.Platform)
			continue
		}
		dl, ok := selectMongoDownload(fv.Downloads, arch, distro)
		if !ok {
			t.Errorf("%s %s: not found in live downloads", entry.Version, entry.Platform)
			continue
		}
		if dl.Archive.URL != entry.Url || dl.Archive.SHA256 != entry.Sha256 {
			t.Errorf("%s %s: live (%s, %s) != catalog (%s, %s)",
				entry.Version, entry.Platform, dl.Archive.URL, dl.Archive.SHA256, entry.Url, entry.Sha256)
		}
	}

	// Full tarball + PGP detached signature verification (all 3 pinned keys).
	targets := [][2]string{
		{"7.0.48", "amd64/ubuntu-24.04"},
		{"8.0.38", "amd64/ubuntu-24.04"},
		{"8.3.17", "amd64/ubuntu-24.04"},
		{"9.0.8", "amd64/ubuntu-24.04"},
	}
	if os.Getenv("DBB_LIVE_ALL") == "1" {
		targets = nil
		for _, entry := range releases {
			targets = append(targets, [2]string{entry.Version, entry.Platform})
		}
	}

	catByKey := map[string]int64{}
	shaByKey := map[string]string{}
	for _, entry := range releases {
		k := entry.Version + "@" + entry.Platform
		catByKey[k] = entry.Size
		shaByKey[k] = entry.Sha256
	}

	for _, tp := range targets {
		got, err := v.VerifyRelease(ctx, tp[0], tp[1])
		if err != nil {
			t.Errorf("VerifyRelease(%s, %s): %v", tp[0], tp[1], err)
			continue
		}
		k := tp[0] + "@" + tp[1]
		if got.Size != catByKey[k] || got.Sha256 != shaByKey[k] {
			t.Errorf("VerifyRelease(%s) = (size=%d sha=%s), catalog = (size=%d sha=%s)",
				k, got.Size, got.Sha256, catByKey[k], shaByKey[k])
		}
	}
}

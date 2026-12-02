package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	pgperrors "github.com/ProtonMail/go-crypto/openpgp/errors"
	"github.com/ProtonMail/go-crypto/openpgp/packet"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

// DefaultMongoDBFeedURL is the official MongoDB releases metadata JSON feed.
const DefaultMongoDBFeedURL = "https://downloads.mongodb.org/full.json"

// MongoDBFingerprints are MongoDB Release Signing Keys (7.0, 8.0/8.3, 9.0).
var MongoDBFingerprints = []string{
	"E58830201F7DD82CD808AA84160D26BB1785BA38",
	"4B0752C1BCA238C0B4EE14DC41DE058A4E7DCA05",
	"B3B42B6C39E5CDDEC0A27E3CF366D55B602E502D",
}

var defaultSeriesFingerprints = map[string]string{
	"7.0": MongoDBFingerprints[0],
	"8.0": MongoDBFingerprints[1],
	"8.3": MongoDBFingerprints[1],
	"9.0": MongoDBFingerprints[2],
}

var (
	//go:embed keys/mongodb-7.0.asc
	mongo70KeyAsc []byte
	//go:embed keys/mongodb-8.0.asc
	mongo80KeyAsc []byte
	//go:embed keys/mongodb-9.asc
	mongo90KeyAsc []byte
)

// MongoDBKeyring returns the embedded MongoDB Release Signing keyring verified
// against MongoDBFingerprints.
func MongoDBKeyring() (openpgp.EntityList, error) {
	return loadPinnedKeyring(
		[][]byte{mongo70KeyAsc, mongo80KeyAsc, mongo90KeyAsc},
		MongoDBFingerprints,
	)
}

func loadPinnedKeyring(armors [][]byte, want []string) (openpgp.EntityList, error) {
	var all openpgp.EntityList
	for i, raw := range armors {
		kr, err := openpgp.ReadArmoredKeyRing(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("read embedded PGP key %d: %w", i, err)
		}
		for _, ent := range kr {
			fpr := primaryFingerprint(ent)
			if i < len(want) && fpr != want[i] {
				return nil, fmt.Errorf("embedded PGP key %d fingerprint %s != %s", i, fpr, want[i])
			}
			if !slices.Contains(want, fpr) {
				return nil, fmt.Errorf("unexpected embedded PGP key fingerprint %s", fpr)
			}
			all = append(all, ent)
		}
	}
	if len(all) == 0 {
		return nil, errors.New("no embedded PGP keys loaded")
	}
	return all, nil
}

func primaryFingerprint(ent *openpgp.Entity) string {
	if ent == nil || ent.PrimaryKey == nil {
		return ""
	}
	return strings.ToUpper(hex.EncodeToString(ent.PrimaryKey.Fingerprint))
}

// VerifyDetachedArmored verifies an ASCII-armored detached PGP signature (.sig)
// over data against keyring and allowedFingerprints.
func VerifyDetachedArmored(keyring openpgp.EntityList, allowedFingerprints []string, data io.ReadSeeker, sigArmored []byte) (string, error) {
	sigTime, err := signatureCreationTime(sigArmored)
	if err != nil {
		return "", fmt.Errorf("invalid detached PGP signature: %w", err)
	}
	if sigTime.After(time.Now().Add(24 * time.Hour)) {
		return "", fmt.Errorf("PGP signature creation time %s is in the future", sigTime.UTC().Format(time.RFC3339))
	}
	if _, err := data.Seek(0, io.SeekStart); err != nil {
		return "", fmt.Errorf("seek signed file: %w", err)
	}
	ent, err := openpgp.CheckArmoredDetachedSignature(keyring, data, bytes.NewReader(sigArmored), &packet.Config{MinRSABits: 1024})
	if err != nil && isPGPExpiredErr(err) {
		if _, serr := data.Seek(0, io.SeekStart); serr != nil {
			return "", fmt.Errorf("seek signed file: %w", serr)
		}
		cfg := &packet.Config{
			Time:       func() time.Time { return sigTime },
			MinRSABits: 1024,
		}
		ent, err = openpgp.CheckArmoredDetachedSignature(keyring, data, bytes.NewReader(sigArmored), cfg)
	}
	if err != nil {
		return "", fmt.Errorf("PGP detached signature verification failed: %w", err)
	}
	fpr := primaryFingerprint(ent)
	if fpr == "" || !slices.Contains(allowedFingerprints, fpr) {
		return "", fmt.Errorf("PGP signer %s is not in the pinned allowlist", fpr)
	}
	return fpr, nil
}

func isPGPExpiredErr(err error) bool {
	return err == pgperrors.ErrSignatureExpired || err == pgperrors.ErrKeyExpired ||
		strings.Contains(err.Error(), "expired")
}

func signatureCreationTime(sigArmored []byte) (time.Time, error) {
	blk, err := armor.Decode(bytes.NewReader(sigArmored))
	if err != nil {
		return time.Time{}, err
	}
	if blk.Type != openpgp.SignatureType {
		return time.Time{}, fmt.Errorf("unexpected armor type %q", blk.Type)
	}
	pr := packet.NewReader(blk.Body)
	for {
		p, err := pr.Next()
		if err != nil {
			return time.Time{}, err
		}
		if sp, ok := p.(*packet.Signature); ok {
			if sp.CreationTime.IsZero() {
				return time.Time{}, errors.New("signature missing creation time")
			}
			return sp.CreationTime, nil
		}
	}
}

// SupportsMongoDBVersion reports whether version belongs to a supported MongoDB
// Community Server release series (7.0, 8.0, 8.3, 9.0) and is a GA release.
func SupportsMongoDBVersion(ver string) bool {
	if strings.Contains(ver, "-") {
		return false
	}
	parts := strings.Split(ver, ".")
	if len(parts) != 3 {
		return false
	}
	maj, err1 := strconv.Atoi(parts[0])
	min, err2 := strconv.Atoi(parts[1])
	patch, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil || maj < 0 || min < 0 || patch < 0 {
		return false
	}
	switch fmt.Sprintf("%d.%d", maj, min) {
	case "7.0", "8.0", "8.3", "9.0":
		return true
	default:
		return false
	}
}

func mongoSeriesOf(ver string) string {
	parts := strings.Split(ver, ".")
	if len(parts) < 2 {
		return ""
	}
	return parts[0] + "." + parts[1]
}

type mongoFeedArchive struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256"`
}

type mongoFeedDownload struct {
	Edition string           `json:"edition"`
	Arch    string           `json:"arch"`
	Target  string           `json:"target"`
	Archive mongoFeedArchive `json:"archive"`
}

type mongoFeedVersion struct {
	Version   string              `json:"version"`
	Downloads []mongoFeedDownload `json:"downloads"`
}

func decodeMongoFeed(r io.Reader) (map[string][]mongoFeedDownload, []string, error) {
	var feed struct {
		Versions []mongoFeedVersion `json:"versions"`
	}
	if err := json.NewDecoder(r).Decode(&feed); err != nil {
		return nil, nil, err
	}
	byVer := map[string][]mongoFeedDownload{}
	var versions []string
	for _, v := range feed.Versions {
		if !SupportsMongoDBVersion(v.Version) {
			continue
		}
		var keep []mongoFeedDownload
		for _, d := range v.Downloads {
			if isSupportedMongoDownload(d) {
				keep = append(keep, d)
			}
		}
		if len(keep) == 0 {
			continue
		}
		if _, exists := byVer[v.Version]; !exists {
			versions = append(versions, v.Version)
		}
		byVer[v.Version] = append(byVer[v.Version], keep...)
	}
	sort.Slice(versions, func(i, j int) bool { return compareVersions(versions[i], versions[j]) > 0 })
	return byVer, versions, nil
}

func isSupportedMongoDownload(d mongoFeedDownload) bool {
	if d.Edition != "targeted" && d.Edition != "base" {
		return false
	}
	if d.Archive.URL == "" || !strings.HasSuffix(d.Archive.URL, ".tgz") {
		return false
	}
	switch d.Arch {
	case "x86_64", "amd64", "aarch64", "arm64":
		return true
	default:
		return false
	}
}

func mongoArchMatch(dlArch, wantArch string) bool {
	if wantArch == "arm64" {
		return dlArch == "aarch64" || dlArch == "arm64"
	}
	return dlArch == "x86_64" || dlArch == "amd64"
}

func mongoTargetCandidates(distro string) []string {
	switch distro {
	case "ubuntu-24.04", "ubuntu2404":
		return []string{"ubuntu2404", "ubuntu2204"}
	case "ubuntu-26.04", "ubuntu2604":
		return []string{"ubuntu2604"}
	case "ubuntu-22.04", "ubuntu2204":
		return []string{"ubuntu2204"}
	case "debian-12", "debian12":
		return []string{"debian12"}
	case "debian-13", "debian13":
		return []string{"debian13", "debian12"}
	default:
		norm := strings.NewReplacer("-", "", ".", "").Replace(distro)
		if norm == "" {
			return nil
		}
		return []string{norm}
	}
}

func selectMongoDownload(dls []mongoFeedDownload, arch, distro string) (mongoFeedDownload, bool) {
	targets := mongoTargetCandidates(distro)
	editions := []string{"targeted", "base"}
	for _, target := range targets {
		for _, ed := range editions {
			for _, d := range dls {
				if mongoArchMatch(d.Arch, arch) && d.Target == target && d.Edition == ed {
					return d, true
				}
			}
		}
	}
	return mongoFeedDownload{}, false
}

type upstreamVerifier struct {
	FeedURL            string
	HTTP               *http.Client
	Keyring            openpgp.EntityList
	SeriesFingerprints map[string]string
}

func newUpstreamVerifier(httpClient *http.Client) (*upstreamVerifier, error) {
	kr, err := MongoDBKeyring()
	if err != nil {
		return nil, err
	}
	fprs := make(map[string]string, len(defaultSeriesFingerprints))
	for k, v := range defaultSeriesFingerprints {
		fprs[k] = v
	}
	return &upstreamVerifier{
		FeedURL:            DefaultMongoDBFeedURL,
		HTTP:               httpClient,
		Keyring:            kr,
		SeriesFingerprints: fprs,
	}, nil
}

func (v *upstreamVerifier) httpClient() *http.Client {
	if v.HTTP != nil {
		return v.HTTP
	}
	return http.DefaultClient
}

func (v *upstreamVerifier) VerifyRelease(ctx context.Context, version, platform string) (*pb.CatalogEntry, error) {
	if !SupportsMongoDBVersion(version) {
		return nil, fmt.Errorf("unsupported MongoDB version %q", version)
	}
	arch, distro, _ := strings.Cut(platform, "/")
	if arch != "amd64" && arch != "arm64" {
		return nil, fmt.Errorf("unsupported arch %q", arch)
	}
	feedURL := v.FeedURL
	if feedURL == "" {
		feedURL = DefaultMongoDBFeedURL
	}
	if !strings.HasPrefix(feedURL, "https://") {
		return nil, fmt.Errorf("refusing non-https feed url %q", feedURL)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, feedURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := v.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("feed %s returned HTTP %d", feedURL, resp.StatusCode)
	}
	byVer, _, err := decodeMongoFeed(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, err
	}
	dls, ok := byVer[version]
	if !ok {
		return nil, fmt.Errorf("mongodb %s not found in feed", version)
	}
	dl, ok := selectMongoDownload(dls, arch, distro)
	if !ok {
		return nil, fmt.Errorf("mongodb %s has no build for %s", version, platform)
	}
	return v.verifyDownload(ctx, version, platform, dl)
}

func (v *upstreamVerifier) verifyDownload(ctx context.Context, version, platform string, dl mongoFeedDownload) (*pb.CatalogEntry, error) {
	if !strings.HasPrefix(dl.Archive.URL, "https://") {
		return nil, fmt.Errorf("refusing non-https tarball url %q", dl.Archive.URL)
	}
	series := mongoSeriesOf(version)
	wantFpr := v.SeriesFingerprints[series]
	if wantFpr == "" {
		return nil, fmt.Errorf("no pinned PGP fingerprint for MongoDB %s", series)
	}
	sigReq, err := http.NewRequestWithContext(ctx, http.MethodGet, dl.Archive.URL+".sig", nil)
	if err != nil {
		return nil, err
	}
	sigResp, err := v.httpClient().Do(sigReq)
	if err != nil {
		return nil, err
	}
	defer sigResp.Body.Close()
	if sigResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("signature %s.sig returned HTTP %d", dl.Archive.URL, sigResp.StatusCode)
	}
	sigBytes, err := io.ReadAll(io.LimitReader(sigResp.Body, 1<<20))
	if err != nil {
		return nil, err
	}

	tmp, err := os.CreateTemp("", "mongodb-verify-*")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	defer tmp.Close()

	tarReq, err := http.NewRequestWithContext(ctx, http.MethodGet, dl.Archive.URL, nil)
	if err != nil {
		return nil, err
	}
	tarResp, err := v.httpClient().Do(tarReq)
	if err != nil {
		return nil, err
	}
	defer tarResp.Body.Close()
	if tarResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tarball %s returned HTTP %d", dl.Archive.URL, tarResp.StatusCode)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), tarResp.Body)
	if err != nil {
		return nil, err
	}
	if tarResp.ContentLength > 0 && n != tarResp.ContentLength {
		return nil, fmt.Errorf("truncated tarball %s: got %d, want %d", dl.Archive.URL, n, tarResp.ContentLength)
	}
	shaHex := hex.EncodeToString(h.Sum(nil))
	if wantSHA := strings.ToLower(strings.TrimSpace(dl.Archive.SHA256)); wantSHA != "" && shaHex != wantSHA {
		return nil, fmt.Errorf("SHA-256 mismatch for %s: got %s, feed lists %s", dl.Archive.URL, shaHex, wantSHA)
	}
	if _, err := VerifyDetachedArmored(v.Keyring, []string{wantFpr}, tmp, sigBytes); err != nil {
		return nil, err
	}
	return &pb.CatalogEntry{
		Version:  version,
		Platform: platform,
		Url:      dl.Archive.URL,
		Sha256:   shaHex,
		Size:     n,
	}, nil
}

func compareVersions(a, b string) int {
	aBase, aPre, _ := strings.Cut(a, "-")
	bBase, bPre, _ := strings.Cut(b, "-")
	pa, pb := strings.Split(aBase, "."), strings.Split(bBase, ".")
	for i := 0; i < len(pa) && i < len(pb); i++ {
		na, _ := strconv.Atoi(pa[i])
		nb, _ := strconv.Atoi(pb[i])
		if na != nb {
			if na < nb {
				return -1
			}
			return 1
		}
	}
	if len(pa) != len(pb) {
		if len(pa) < len(pb) {
			return -1
		}
		return 1
	}
	// Stable releases sort after pre-releases (e.g. 8.0.1-rc0 < 8.0.1).
	if aPre == bPre {
		return 0
	}
	if aPre == "" {
		return 1
	}
	if bPre == "" {
		return -1
	}
	return strings.Compare(aPre, bPre)
}

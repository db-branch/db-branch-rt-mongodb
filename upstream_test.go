package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/ProtonMail/go-crypto/openpgp/packet"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

func generateTestPGPKey(t *testing.T, name string, created time.Time, lifetimeSecs uint32) (*openpgp.Entity, string) {
	t.Helper()
	cfg := &packet.Config{
		DefaultHash:     crypto.SHA256,
		Time:            func() time.Time { return created },
		KeyLifetimeSecs: lifetimeSecs,
	}
	ent, err := openpgp.NewEntity(name, "test", name+"@example.test", cfg)
	if err != nil {
		t.Fatalf("NewEntity: %v", err)
	}
	return ent, strings.ToUpper(hex.EncodeToString(ent.PrimaryKey.Fingerprint))
}

func detachSignArmoredTest(t *testing.T, ent *openpgp.Entity, body []byte, sigTime time.Time) []byte {
	t.Helper()
	var buf bytes.Buffer
	cfg := &packet.Config{DefaultHash: crypto.SHA256, Time: func() time.Time { return sigTime }}
	if err := openpgp.ArmoredDetachSign(&buf, ent, bytes.NewReader(body), cfg); err != nil {
		t.Fatalf("ArmoredDetachSign: %v", err)
	}
	return buf.Bytes()
}

func TestMongoDBKeyring_埋め込み鍵が固定指紋と一致する(t *testing.T) {
	kr, err := MongoDBKeyring()
	if err != nil {
		t.Fatalf("MongoDBKeyring: %v", err)
	}
	if len(kr) != len(MongoDBFingerprints) {
		t.Fatalf("keyring len = %d, want %d", len(kr), len(MongoDBFingerprints))
	}
	for i, want := range MongoDBFingerprints {
		got := primaryFingerprint(kr[i])
		if got != want {
			t.Errorf("key[%d] fingerprint = %s, want %s", i, got, want)
		}
	}
}

func TestVerifyDetachedArmored_改ざんや別鍵や未来署名を拒否する(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	created := now.Add(-3 * 365 * 24 * time.Hour)
	histKey, histFPR := generateTestPGPKey(t, "hist", created, uint32((365 * 24 * time.Hour).Seconds()))
	other, otherFPR := generateTestPGPKey(t, "other", created, 0)
	kr := openpgp.EntityList{histKey, other}
	allowed := []string{histFPR}

	payload := []byte("mongodb-linux-archive-bytes")
	sig := detachSignArmoredTest(t, histKey, payload, created.Add(30*24*time.Hour))

	fpr, err := VerifyDetachedArmored(kr, allowed, bytes.NewReader(payload), sig)
	if err != nil || fpr != histFPR {
		t.Fatalf("valid sig failed: fpr=%s err=%v", fpr, err)
	}
	if _, err := VerifyDetachedArmored(kr, allowed, bytes.NewReader([]byte("tampered")), sig); err == nil {
		t.Error("tampered payload must fail")
	}
	wrongSig := detachSignArmoredTest(t, other, payload, created.Add(30*24*time.Hour))
	if _, err := VerifyDetachedArmored(kr, allowed, bytes.NewReader(payload), wrongSig); err == nil {
		t.Error("unallowed signer must fail")
	}
	futureSig := detachSignArmoredTest(t, other, payload, now.Add(48*time.Hour))
	if _, err := VerifyDetachedArmored(openpgp.EntityList{other}, []string{otherFPR}, bytes.NewReader(payload), futureSig); err == nil {
		t.Error("future signature must fail")
	}
	var nonSig bytes.Buffer
	aw, _ := armor.Encode(&nonSig, "PGP PUBLIC KEY BLOCK", nil)
	_, _ = aw.Write([]byte("nope"))
	_ = aw.Close()
	if _, err := VerifyDetachedArmored(kr, allowed, bytes.NewReader(payload), nonSig.Bytes()); err == nil {
		t.Error("non-signature armor must fail")
	}
}

func TestDecodeMongoFeed_testdataのサポート対象のみ抽出しOS別に選択する(t *testing.T) {
	raw, err := os.ReadFile("testdata/full.json")
	if err != nil {
		t.Fatal(err)
	}
	byVer, versions, err := decodeMongoFeed(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("decodeMongoFeed: %v", err)
	}
	if len(versions) != 3 {
		t.Fatalf("versions = %v, want [9.0.8 8.0.38 7.0.48]", versions)
	}
	if _, ok := byVer["8.2.12"]; ok {
		t.Error("EOL 8.2.12 must be filtered out")
	}
	if _, ok := byVer["8.0.39-rc0"]; ok {
		t.Error("RC version must be filtered out")
	}
	if dls := byVer["9.0.8"]; len(dls) != 2 {
		t.Fatalf("9.0.8 community downloads = %d, want 2 (enterprise excluded)", len(dls))
	}
	dl70, ok := selectMongoDownload(byVer["7.0.48"], "amd64", "ubuntu-24.04")
	if !ok || !strings.Contains(dl70.Archive.URL, "ubuntu2204-7.0.48") {
		t.Fatalf("7.0.48 ubuntu-24.04 fallback = %+v, ok=%v", dl70, ok)
	}
	dl90, ok := selectMongoDownload(byVer["9.0.8"], "arm64", "ubuntu-24.04")
	if !ok || !strings.Contains(dl90.Archive.URL, "aarch64-ubuntu2404-9.0.8") {
		t.Fatalf("9.0.8 arm64/ubuntu-24.04 = %+v, ok=%v", dl90, ok)
	}
}

func startMockUpstreamServer(t *testing.T, handler func(srvURL string, w http.ResponseWriter, r *http.Request)) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler(srv.URL, w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestUpstreamVerifier_署名とSHA256を検証してCatalogEntryを返す(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	k80, fpr80 := generateTestPGPKey(t, "mongo80", now.Add(-time.Hour), 0)
	rogue, _ := generateTestPGPKey(t, "rogue", now.Add(-time.Hour), 0)

	payloadGood := []byte("fake-mongodb-8.0.38-tgz")
	sumGood := sha256.Sum256(payloadGood)
	hexGood := hex.EncodeToString(sumGood[:])
	sigGood := detachSignArmoredTest(t, k80, payloadGood, now)

	payloadBad := []byte("fake-mongodb-8.0.37-bad-sig")
	sumBad := sha256.Sum256(payloadBad)
	hexBad := hex.EncodeToString(sumBad[:])
	sigBad := detachSignArmoredTest(t, rogue, payloadBad, now)

	srv := startMockUpstreamServer(t, func(srvURL string, w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/full.json":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"versions": []any{
					map[string]any{
						"version": "8.0.38",
						"downloads": []any{
							map[string]any{
								"edition": "targeted", "arch": "x86_64", "target": "ubuntu2404",
								"archive": map[string]any{"url": srvURL + "/mongodb-8.0.38.tgz", "sha256": hexGood},
							},
						},
					},
					map[string]any{
						"version": "8.0.37",
						"downloads": []any{
							map[string]any{
								"edition": "targeted", "arch": "x86_64", "target": "ubuntu2404",
								"archive": map[string]any{"url": srvURL + "/mongodb-8.0.37.tgz", "sha256": hexBad},
							},
						},
					},
				},
			})
		case "/mongodb-8.0.38.tgz":
			_, _ = w.Write(payloadGood)
		case "/mongodb-8.0.38.tgz.sig":
			_, _ = w.Write(sigGood)
		case "/mongodb-8.0.37.tgz":
			_, _ = w.Write(payloadBad)
		case "/mongodb-8.0.37.tgz.sig":
			_, _ = w.Write(sigBad)
		default:
			http.NotFound(w, r)
		}
	})
	srvURL := srv.URL

	v := &upstreamVerifier{
		FeedURL:            srvURL + "/full.json",
		HTTP:               srv.Client(),
		Keyring:            openpgp.EntityList{k80, rogue},
		SeriesFingerprints: map[string]string{"8.0": fpr80},
	}
	entry, err := v.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04")
	if err != nil {
		t.Fatalf("VerifyRelease(8.0.38): %v", err)
	}
	if entry.Version != "8.0.38" || entry.Platform != "amd64/ubuntu-24.04" || entry.Sha256 != hexGood || entry.Size != int64(len(payloadGood)) {
		t.Fatalf("unexpected entry: %+v", entry)
	}
	if _, err := v.VerifyRelease(context.Background(), "8.0.37", "amd64/ubuntu-24.04"); err == nil {
		t.Fatal("VerifyRelease(8.0.37) with rogue signature must fail")
	}
}

func TestCatalog_サポート中のシリーズと有効なSHA256を返す(t *testing.T) {
	resp, err := newModule().Catalog(context.Background(), &pb.CatalogRequest{})
	if err != nil {
		t.Fatalf("Catalog: %v", err)
	}
	if len(resp.Entries) == 0 {
		t.Fatal("Catalog returned no entries")
	}
	seenSeries := map[string]bool{}
	for _, e := range resp.Entries {
		if !SupportsMongoDBVersion(e.Version) {
			t.Errorf("unsupported version in catalog: %s", e.Version)
		}
		if !strings.HasPrefix(e.Url, "https://fastdl.mongodb.org/linux/") {
			t.Errorf("%s %s: unexpected URL %q", e.Version, e.Platform, e.Url)
		}
		if len(e.Sha256) != 64 || e.Size <= 0 {
			t.Errorf("%s %s: invalid sha256/size: %+v", e.Version, e.Platform, e)
		}
		seenSeries[mongoSeriesOf(e.Version)] = true
	}
	for _, s := range []string{"7.0", "8.0", "8.3", "9.0"} {
		if !seenSeries[s] {
			t.Errorf("catalog missing supported series %s", s)
		}
	}
}

type errSeeker struct{}

func (errSeeker) Read([]byte) (int, error)   { return 0, io.EOF }
func (errSeeker) Seek(int64, int) (int64, error) { return 0, errors.New("seek boom") }

func TestUpstream_PGP鍵ピン留めとフィード選択と異常系を網羅する(t *testing.T) {
	if got := primaryFingerprint(nil); got != "" {
		t.Errorf("primaryFingerprint(nil) = %q", got)
	}
	if got := mongoSeriesOf("8"); got != "" {
		t.Errorf("mongoSeriesOf(8) = %q", got)
	}
	if _, err := loadPinnedKeyring(nil, nil); err == nil {
		t.Error("empty keyring list must fail")
	}
	if _, err := loadPinnedKeyring([][]byte{[]byte("not-pgp")}, []string{"ABC"}); err == nil {
		t.Error("corrupt armor must fail")
	}
	if _, err := loadPinnedKeyring([][]byte{mongo70KeyAsc}, []string{strings.Repeat("0", 40)}); err == nil {
		t.Error("fingerprint mismatch must fail")
	}
	if _, err := loadPinnedKeyring([][]byte{mongo70KeyAsc}, nil); err == nil {
		t.Error("unexpected key without allowlist must fail")
	}

	now := time.Now().UTC().Truncate(time.Second)
	created := now.Add(-10 * 24 * time.Hour)
	k, fpr := generateTestPGPKey(t, "k", created, 3600) // expired 10d ago + 1h
	sig := detachSignArmoredTest(t, k, []byte("ok"), created.Add(30*time.Minute))
	if gotFpr, err := VerifyDetachedArmored(openpgp.EntityList{k}, []string{fpr}, bytes.NewReader([]byte("ok")), sig); err != nil || gotFpr != fpr {
		t.Fatalf("historical signature on expired key failed: %q, %v", gotFpr, err)
	}
	if _, err := VerifyDetachedArmored(openpgp.EntityList{k}, []string{fpr}, errSeeker{}, sig); err == nil {
		t.Error("seek error must fail")
	}
	if _, err := signatureCreationTime([]byte("plain text")); err == nil {
		t.Error("non-armored signature must fail")
	}
	var badPkt bytes.Buffer
	aw, _ := armor.Encode(&badPkt, openpgp.SignatureType, nil)
	_, _ = aw.Write([]byte{0xff, 0x00})
	_ = aw.Close()
	if _, err := signatureCreationTime(badPkt.Bytes()); err == nil {
		t.Error("invalid signature packet must fail")
	}

	// decodeMongoFeed & selectMongoDownload edge cases
	if _, _, err := decodeMongoFeed(strings.NewReader("{bad")); err == nil {
		t.Error("bad feed JSON must fail")
	}
	if dls, _, err := decodeMongoFeed(strings.NewReader(`{"versions":[{"version":"8.0.38","downloads":[{"edition":"enterprise","arch":"x86_64","target":"ubuntu2404","archive":{"url":"https://x/a.tgz"}},{"edition":"targeted","arch":"x86_64","target":"ubuntu2404","archive":{"url":"https://x/a.zip"}},{"edition":"targeted","arch":"s390x","target":"ubuntu2404","archive":{"url":"https://x/a.tgz"}}]}]}`)); err != nil || len(dls) != 0 {
		t.Errorf("unsupported downloads should be filtered out: %+v, %v", dls, err)
	}
	for _, distro := range []string{"ubuntu-26.04", "debian-12"} {
		if len(mongoTargetCandidates(distro)) == 0 {
			t.Errorf("empty targets for %s", distro)
		}
	}
	if mongoTargetCandidates("") != nil {
		t.Error("empty distro must return nil")
	}
	if _, ok := selectMongoDownload(nil, "amd64", "ubuntu-24.04"); ok {
		t.Error("empty download list must return ok=false")
	}
	if compareVersions("8.0", "8.0.1") >= 0 || compareVersions("8.0.1", "8.0") <= 0 || compareVersions("8.0.1", "8.0.1-rc0") <= 0 || compareVersions("8.0.1", "8.0.1") != 0 {
		t.Error("compareVersions ordering mismatch")
	}

	// VerifyRelease / verifyDownload HTTP error & mismatch branches
	var mode string
	srv := startMockUpstreamServer(t, func(srvURL string, w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/full.json":
			switch mode {
			case "http500":
				http.Error(w, "boom", http.StatusInternalServerError)
			case "badjson":
				_, _ = io.WriteString(w, "{bad")
			case "httpurl":
				_, _ = io.WriteString(w, `{"versions":[{"version":"8.0.38","downloads":[{"edition":"targeted","arch":"x86_64","target":"ubuntu2404","archive":{"url":"http://example.invalid/m.tgz"}}]}]}`)
			case "noplatform":
				_, _ = io.WriteString(w, `{"versions":[{"version":"8.0.38","downloads":[{"edition":"targeted","arch":"x86_64","target":"debian12","archive":{"url":"https://example.invalid/m.tgz"}}]}]}`)
			default:
				_, _ = io.WriteString(w, `{"versions":[{"version":"8.0.38","downloads":[{"edition":"targeted","arch":"x86_64","target":"ubuntu2404","archive":{"url":"`+srvURL+`/m.tgz"}}]}]}`)
			}
		case "/m.tgz.sig":
			if mode == "sig500" {
				http.Error(w, "sig boom", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write(sig)
		case "/m.tgz":
			switch mode {
			case "tar500":
				http.Error(w, "tar boom", http.StatusInternalServerError)
			case "trunc":
				w.Header().Set("Content-Length", "100")
				_, _ = w.Write([]byte("short"))
			default:
				_, _ = w.Write([]byte("ok"))
			}
		}
	})

	v := &upstreamVerifier{
		FeedURL:            srv.URL + "/full.json",
		HTTP:               srv.Client(),
		Keyring:            openpgp.EntityList{k},
		SeriesFingerprints: map[string]string{"8.0": fpr},
	}
	if _, err := v.VerifyRelease(context.Background(), "8.0.38", "386/ubuntu-24.04"); err == nil {
		t.Error("unsupported arch must fail")
	}
	for _, m := range []string{"http500", "badjson", "noplatform", "httpurl", "sig500", "tar500", "trunc"} {
		mode = m
		if _, err := v.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil {
			t.Errorf("mode %q should fail VerifyRelease", m)
		}
	}
	mode = "ok"
	v.SeriesFingerprints = map[string]string{}
	if _, err := v.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil {
		t.Error("missing series fingerprint must fail")
	}
	v.SeriesFingerprints = map[string]string{"8.0": fpr}
	// Hijacked truncated stream mid-body triggers io.Copy error
	hijackSrv := startMockUpstreamServer(t, func(srvURL string, w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/full.json":
			_, _ = io.WriteString(w, `{"versions":[{"version":"8.0.38","downloads":[{"edition":"targeted","arch":"x86_64","target":"ubuntu2404","archive":{"url":"`+srvURL+`/m.tgz"}}]}]}`)
		case "/m.tgz.sig":
			_, _ = w.Write(sig)
		case "/m.tgz":
			if hj, ok := w.(http.Hijacker); ok {
				conn, buf, err := hj.Hijack()
				if err == nil {
					_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npart")
					_ = buf.Flush()
					_ = conn.Close()
					return
				}
			}
			http.Error(w, "no hijack", http.StatusInternalServerError)
		}
	})
	vh := &upstreamVerifier{
		FeedURL:            hijackSrv.URL + "/full.json",
		HTTP:               hijackSrv.Client(),
		Keyring:            openpgp.EntityList{k},
		SeriesFingerprints: map[string]string{"8.0": fpr},
	}
	if _, err := vh.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil {
		t.Error("mid-body hijacked connection close must fail")
	}

	// Bad URL syntax / unreachable URLs in VerifyRelease and verifyDownload
	vBadURL := &upstreamVerifier{FeedURL: "https://[::1", HTTP: srv.Client(), Keyring: openpgp.EntityList{k}, SeriesFingerprints: map[string]string{"8.0": fpr}}
	if _, err := vBadURL.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil {
		t.Error("invalid feed URL syntax must fail")
	}
	if _, err := vh.verifyDownload(context.Background(), "8.0.38", "amd64/ubuntu-24.04", mongoFeedDownload{
		Archive: mongoFeedArchive{URL: "https://[::1/m.tgz"},
	}); err == nil {
		t.Error("invalid tarball URL syntax must fail")
	}
	if _, err := vh.verifyDownload(context.Background(), "8.0.38", "amd64/ubuntu-24.04", mongoFeedDownload{
		Archive: mongoFeedArchive{URL: "https://127.0.0.1:1/m.tgz"},
	}); err == nil {
		t.Error("unreachable sig URL must fail")
	}
}

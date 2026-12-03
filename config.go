package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

const (
	standaloneMarker  = ".db-branch-standalone"
	adminPasswordFile = ".db-branch-admin"
	logReadLimit      = 16 << 20
)

type configMode struct {
	standalone    bool
	authDisabled  bool
	bindLocalOnly bool
	// socketPath, when set, makes mongod listen on that UNIX socket only (no TCP).
	socketPath   string
	portOverride int
}

func replSetName(i *pb.InstanceSpec) string {
	id := strings.TrimSpace(i.GetId())
	if id == "" {
		return "rs0"
	}
	var b strings.Builder
	b.WriteString("rs-")
	for _, r := range id {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func mongoBinary(runtimeDir string) string {
	packaged := filepath.Join(runtimeDir, "bin", "mongod")
	if _, err := os.Stat(packaged); err == nil {
		return packaged
	}
	direct := filepath.Join(runtimeDir, "mongod")
	if _, err := os.Stat(direct); err == nil {
		return direct
	}
	return packaged
}

func isStandaloneDataDir(dataDir string) bool {
	if dataDir == "" {
		return false
	}
	_, err := os.Stat(filepath.Join(dataDir, standaloneMarker))
	return err == nil
}

func renderMongoConfig(i *pb.InstanceSpec, stateDir string, mode configMode) string {
	var memMB int32
	if i.GetLimits() != nil {
		memMB = i.GetLimits().GetMemoryMb()
	}
	cacheGB := math.Max(0.25, float64(memMB)/1024.0)
	port := int(i.GetPorts()["mongodb"])
	if mode.portOverride > 0 {
		port = mode.portOverride
	}
	bindIP := "127.0.0.1"
	bind := i.GetBind()
	if !i.GetMaintenance() && !mode.bindLocalOnly && bind != "" && bind != "127.0.0.1" {
		if bind == "0.0.0.0" || bind == "::" {
			bindIP = bind
		} else {
			bindIP = "127.0.0.1," + bind
		}
	}

	var b strings.Builder
	b.WriteString("# Written by db-branch-rt-mongodb. Changes are overwritten.\n")
	b.WriteString("storage:\n")
	b.WriteString("  dbPath: " + yamlString(i.GetDataDir()) + "\n")
	b.WriteString("  wiredTiger:\n")
	b.WriteString("    engineConfig:\n")
	fmt.Fprintf(&b, "      cacheSizeGB: %.2f\n", cacheGB)
	b.WriteString("net:\n")
	fmt.Fprintf(&b, "  port: %d\n", port)
	if mode.socketPath != "" {
		// Transient starts listen on a private UNIX socket only. bindIp holds the socket
		// path alone, so no TCP listener exists for other local OS users to reach.
		b.WriteString("  bindIp: " + yamlString(mode.socketPath) + "\n")
		b.WriteString("  unixDomainSocket:\n")
		b.WriteString("    enabled: true\n")
		b.WriteString("    pathPrefix: " + yamlString(filepath.Dir(mode.socketPath)) + "\n")
		b.WriteString("    filePermissions: 0700\n")
	} else {
		b.WriteString("  bindIp: " + yamlString(bindIP) + "\n")
		// The regular start keeps the UNIX domain socket off: a socket under
		// /run/db-branch-rt/<engine>/<id> can exceed the 107-byte sun_path limit for long
		// instance IDs, and clients connect over TCP (127.0.0.1 / Bind).
		b.WriteString("  unixDomainSocket:\n")
		b.WriteString("    enabled: false\n")
	}
	b.WriteString("systemLog:\n")
	b.WriteString("  destination: file\n")
	b.WriteString("  path: " + yamlString(filepath.Join(stateDir, "log", "mongod.log")) + "\n")
	b.WriteString("  logAppend: true\n")
	b.WriteString("security:\n")
	b.WriteString("  javascriptEnabled: false\n")
	if !mode.authDisabled {
		b.WriteString("  authorization: enabled\n")
		b.WriteString("  keyFile: " + yamlString(filepath.Join(stateDir, "keyfile")) + "\n")
	} else {
		b.WriteString("  authorization: disabled\n")
	}
	if !mode.standalone && !isStandaloneDataDir(i.GetDataDir()) {
		b.WriteString("replication:\n")
		b.WriteString("  replSetName: " + yamlString(replSetName(i)) + "\n")
	}
	for _, extra := range i.GetExtra() {
		if strings.IndexFunc(extra, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
			continue
		}
		b.WriteString(extra + "\n")
	}
	return b.String()
}

func yamlString(v string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(v) + `"`
}

func writeAtomicMode(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func genRandomPassword() (string, error) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, 28)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(alphabet))))
		if err != nil {
			return "", err
		}
		b[i] = alphabet[n.Int64()]
	}
	return string(b), nil
}

func ensureKeyFile(stateDir string) error {
	kf := filepath.Join(stateDir, "keyfile")
	if info, err := os.Stat(kf); err == nil && info.Mode().IsRegular() && info.Size() >= 6 {
		return os.Chmod(kf, 0o600)
	}
	raw := make([]byte, 512)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	encoded := base64.StdEncoding.EncodeToString(raw) + "\n"
	return writeAtomicMode(kf, []byte(encoded), 0o600)
}

func saveAdminPassword(stateDir, dataDir, pw string) error {
	if err := writeAtomicMode(filepath.Join(stateDir, "admin.pw"), []byte(pw+"\n"), 0o600); err != nil {
		return err
	}
	if dataDir != "" {
		if err := writeAtomicMode(filepath.Join(dataDir, adminPasswordFile), []byte(pw+"\n"), 0o600); err != nil {
			return err
		}
	}
	return nil
}

func loadAdminPassword(stateDir, dataDir string) string {
	for _, p := range []string{
		filepath.Join(stateDir, "admin.pw"),
		filepath.Join(dataDir, adminPasswordFile),
	} {
		if b, err := os.ReadFile(p); err == nil {
			if pw := strings.TrimSpace(string(b)); pw != "" {
				return pw
			}
		}
	}
	return ""
}

func formatMongoDSN(host string, port int, user, password string) string {
	if host == "" {
		host = "127.0.0.1"
	}
	u := &url.URL{
		Scheme:   "mongodb",
		User:     url.UserPassword(user, password),
		Host:     net.JoinHostPort(host, strconv.Itoa(port)),
		Path:     "/",
		RawQuery: "authSource=admin&directConnection=true",
	}
	return u.String()
}

func validateMongoLogin(user, password string) error {
	if user == "" {
		return errors.New("mongodb login user cannot be empty")
	}
	if strings.ContainsRune(user, 0) || strings.ContainsRune(password, 0) {
		return errors.New("mongodb login and password cannot contain NUL bytes")
	}
	return nil
}

func validateSourceHost(host string) error {
	if host == "" {
		return errors.New("source host is required")
	}
	for i := 0; i < len(host); i++ {
		c := host[i]
		if c <= 0x20 || c == 0x7f || c == '/' || c == '?' || c == '#' || c == '@' {
			return fmt.Errorf("source host %q is invalid", host)
		}
	}
	return nil
}

func parseThreePartVersion(v string) (maj, min, patch int, ok bool) {
	base, _, _ := strings.Cut(v, "-")
	parts := strings.Split(base, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, 0, 0, false
	}
	a, err := strconv.Atoi(parts[0])
	if err != nil || a < 0 {
		return 0, 0, 0, false
	}
	b, err := strconv.Atoi(parts[1])
	if err != nil || b < 0 {
		return 0, 0, 0, false
	}
	c := 0
	if len(parts) == 3 {
		c, err = strconv.Atoi(parts[2])
		if err != nil || c < 0 {
			return 0, 0, 0, false
		}
	}
	return a, b, c, true
}

func checkMongoUpgradePath(from, to string) error {
	fm, fn, fp, ok1 := parseThreePartVersion(from)
	if !ok1 {
		return fmt.Errorf("invalid from version %q", from)
	}
	tm, tn, tp, ok2 := parseThreePartVersion(to)
	if !ok2 {
		return fmt.Errorf("invalid to version %q", to)
	}
	if strings.Contains(from, "-") || strings.Contains(to, "-") {
		return fmt.Errorf("pre-release MongoDB upgrade %q -> %q is not supported", from, to)
	}
	if fm == tm && fn == tn && fp == tp {
		return fmt.Errorf("the branch already runs mongodb@%s", from)
	}
	if tm < fm || (tm == fm && tn < fn) || (tm == fm && tn == fn && tp < fp) {
		return fmt.Errorf("mongodb@%s to mongodb@%s is a downgrade, and downgrades are not supported; restore a checkpoint taken on the older version instead", from, to)
	}
	if fm != tm || fn != tn {
		return fmt.Errorf("mongodb@%s to mongodb@%s is not within the same major.minor series (MongoDB upgrades are supported within the same series, e.g. 8.0.x -> 8.0.y)", from, to)
	}
	return nil
}

func verifyCleanShutdownLog(logPath, lockPath string) error {
	if lockPath != "" {
		if fi, err := os.Stat(lockPath); err == nil && fi.Mode().IsRegular() && fi.Size() > 0 {
			return fmt.Errorf("non-empty mongod.lock remains after stop (%d bytes)", fi.Size())
		}
	}
	b, err := readFileBounded(logPath, logReadLimit)
	if err != nil {
		return fmt.Errorf("mongod.log unreadable: %w", err)
	}
	logStr := string(b)
	lastClean := strings.LastIndex(logStr, `"exitCode":0`)
	if lastClean < 0 {
		return fmt.Errorf("no clean exit marker in %s", logPath)
	}
	after := logStr[lastClean:]
	if strings.Contains(after, `"msg":"MongoDB starting"`) || (strings.Contains(after, `"c":"CONTROL"`) && strings.Contains(after, "starting")) {
		return errors.New("mongod restarted after last clean shutdown")
	}
	return nil
}

func readFileBounded(path string, limit int64) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	size := info.Size()
	if size == 0 {
		return nil, nil
	}
	offset := max(size-limit, 0)
	b := make([]byte, size-offset)
	n, err := f.ReadAt(b, offset)
	if err != nil && n == 0 {
		return nil, err
	}
	return b[:n], nil
}

type freezeState struct {
	Host     string `json:"host,omitempty"`
	Port     int32  `json:"port,omitempty"`
	RunDir   string `json:"run_dir,omitempty"`
	StateDir string `json:"state_dir,omitempty"`
	DataDir  string `json:"data_dir,omitempty"`
	ID       string `json:"id,omitempty"`
}

func encodeFreezeToken(st freezeState) string {
	b, _ := json.Marshal(st)
	return string(b)
}

func decodeFreezeToken(raw string) (freezeState, bool) {
	if raw == "" {
		return freezeState{}, false
	}
	var st freezeState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return freezeState{}, false
	}
	return st, true
}

func scrubSecret(s, secret string) string {
	if secret == "" {
		return s
	}
	return strings.ReplaceAll(s, secret, "***")
}

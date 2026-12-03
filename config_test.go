package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

func TestRenderConfig_RSとStandaloneとMaintenanceを正しく生成する(t *testing.T) {
	inst := &pb.InstanceSpec{
		Id:      "branch-app",
		DataDir: "/tank/db-branch/branches/app",
		RunDir:  "/run/db-branch-rt/mongodb/branch-app",
		Bind:    "0.0.0.0",
		Ports:   map[string]int32{"mongodb": 40001},
		Limits:  &pb.ResourceLimits{MemoryMb: 512},
	}
	cfg := renderMongoConfig(inst, "/var/lib/db-branch/instances/branch-app", configMode{})
	for _, want := range []string{
		`dbPath: "/tank/db-branch/branches/app"`,
		`cacheSizeGB: 0.50`,
		`port: 40001`,
		`bindIp: "0.0.0.0"`,
		"  unixDomainSocket:\n    enabled: false",
		`javascriptEnabled: false`,
		`authorization: enabled`,
		`replSetName: "rs-branch-app"`,
	} {
		if !strings.Contains(cfg, want) {
			t.Errorf("config missing %q:\n%s", want, cfg)
		}
	}

	maintInst := &pb.InstanceSpec{
		Id:          inst.Id,
		DataDir:     inst.DataDir,
		RunDir:      inst.RunDir,
		Bind:        inst.Bind,
		Ports:       inst.Ports,
		Limits:      inst.Limits,
		Maintenance: true,
	}
	maintCfg := renderMongoConfig(maintInst, "/var/lib/db-branch/instances/branch-app", configMode{standalone: true, bindLocalOnly: true, authDisabled: true})
	if !strings.Contains(maintCfg, `bindIp: "127.0.0.1"`) {
		t.Errorf("maintenance config must force 127.0.0.1:\n%s", maintCfg)
	}
	if !strings.Contains(maintCfg, "authorization: disabled") {
		t.Errorf("authDisabled config must set authorization: disabled:\n%s", maintCfg)
	}
	noLimitsCfg := renderMongoConfig(&pb.InstanceSpec{Id: "x", DataDir: "/d", Ports: map[string]int32{"mongodb": 27017}}, "/s", configMode{})
	if !strings.Contains(noLimitsCfg, "cacheSizeGB: 0.25") {
		t.Errorf("nil limits must clamp cacheSizeGB to 0.25:\n%s", noLimitsCfg)
	}
	if !strings.Contains(maintCfg, "unixDomainSocket:\n    enabled: false") {
		t.Errorf("bindLocalOnly transient config must disable unixDomainSocket:\n%s", maintCfg)
	}
	if strings.Contains(maintCfg, "replSetName") {
		t.Errorf("standalone config must omit replSetName:\n%s", maintCfg)
	}
}

func TestCheckMongoUpgradePath_同一シリーズ前進のみ許可する(t *testing.T) {
	okCases := [][2]string{
		{"8.0.37", "8.0.38"},
		{"7.0.45", "7.0.48"},
		{"9.0.7", "9.0.8"},
	}
	for _, tc := range okCases {
		if err := checkMongoUpgradePath(tc[0], tc[1]); err != nil {
			t.Errorf("%s -> %s: unexpected error %v", tc[0], tc[1], err)
		}
	}

	badCases := [][2]string{
		{"8.0.38", "8.0.38"},
		{"8.0.38", "8.0.37"},
		{"8.0.38", "8.3.17"},
		{"8.0.38", "9.0.8"},
		{"7.0.48", "8.0.38"},
		{"8.0.1-rc0", "8.0.2"},
		{"bad", "8.0.38"},
	}
	for _, tc := range badCases {
		if err := checkMongoUpgradePath(tc[0], tc[1]); err == nil {
			t.Errorf("%s -> %s: expected error, got nil", tc[0], tc[1])
		}
	}
	if compareVersions("8.0.1-rc0", "8.0.1") >= 0 || compareVersions("8.0.38-rc0", "8.0.1") <= 0 {
		t.Error("compareVersions misordered pre-release strings")
	}
}

func TestVerifyCleanShutdownLog_正常終了とクラッシュ後起動を判別する(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "mongod.log")

	if err := verifyCleanShutdownLog(logPath, ""); err == nil {
		t.Error("missing log file must fail")
	}

	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"MongoDB starting"}`+"\n"), 0o600)
	if err := verifyCleanShutdownLog(logPath, ""); err == nil {
		t.Error("log without clean exit marker must fail")
	}

	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"MongoDB starting"}
{"s":"I","msg":"now exiting","attr":{"exitCode":0}}
`), 0o600)
	if err := verifyCleanShutdownLog(logPath, ""); err != nil {
		t.Errorf("clean shutdown log failed: %v", err)
	}

	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"now exiting","attr":{"exitCode":0}}
{"s":"I","msg":"MongoDB starting"}
`), 0o600)
	if err := verifyCleanShutdownLog(logPath, ""); err == nil {
		t.Error("restarted after clean shutdown must fail")
	}

	lockPath := filepath.Join(dir, "mongod.lock")
	_ = os.WriteFile(lockPath, []byte("12345\n"), 0o600)
	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"now exiting","attr":{"exitCode":0}}`+"\n"), 0o600)
	if err := verifyCleanShutdownLog(logPath, lockPath); err == nil {
		t.Error("non-empty mongod.lock must fail")
	}

	_ = os.WriteFile(lockPath, nil, 0o600)
	if err := verifyCleanShutdownLog(logPath, lockPath); err != nil {
		t.Errorf("0-byte mongod.lock with clean log must succeed: %v", err)
	}

	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"now exiting","attr":{"exitCode":1}}`+"\n"), 0o600)
	if err := verifyCleanShutdownLog(logPath, lockPath); err == nil {
		t.Error("non-zero exitCode in now exiting must fail")
	}
}

func TestFormatMongoDSN_特殊文字をURLエンコードして返す(t *testing.T) {
	got := formatMongoDSN("db1.example.com", 40001, "br-1", "p@ss:w/ord")
	want := "mongodb://br-1:p%40ss%3Aw%2Ford@db1.example.com:40001/?authSource=admin&directConnection=true"
	if got != want {
		t.Fatalf("DSN = %q, want %q", got, want)
	}
	if def := formatMongoDSN("", 27017, "u", "p"); def != "mongodb://u:p@127.0.0.1:27017/?authSource=admin&directConnection=true" {
		t.Fatalf("default host DSN = %q", def)
	}
}

func TestConfig_境界条件とファイル読書きエラーを検証する(t *testing.T) {
	if got := replSetName(&pb.InstanceSpec{}); got != "rs0" {
		t.Errorf("empty id replSetName = %q, want rs0", got)
	}
	if got := replSetName(&pb.InstanceSpec{Id: "a/b:c"}); got != "rs-a-b-c" {
		t.Errorf("sanitized replSetName = %q, want rs-a-b-c", got)
	}
	if isStandaloneDataDir("") {
		t.Error("empty dataDir must not be standalone")
	}
	if scrubSecret("abc", "") != "abc" {
		t.Error("empty secret scrub must be no-op")
	}

	dir := t.TempDir()
	directBin := filepath.Join(dir, "mongod")
	_ = os.WriteFile(directBin, []byte("x"), 0o755)
	if got := mongoBinary(dir); got != directBin {
		t.Errorf("mongoBinary direct fallback = %q, want %q", got, directBin)
	}
	if got := mongoBinary(filepath.Join(dir, "missing")); !strings.HasSuffix(got, filepath.Join("bin", "mongod")) {
		t.Errorf("mongoBinary missing default = %q", got)
	}

	cfg := renderMongoConfig(&pb.InstanceSpec{
		Id:      "b1",
		DataDir: "/data",
		Bind:    "10.0.0.2",
		Ports:   map[string]int32{"mongodb": 27017},
		Extra:   []string{"bad\nline", "setParameter:", "  quiet: true"},
	}, "/state", configMode{})
	if !strings.Contains(cfg, `bindIp: "127.0.0.1,10.0.0.2"`) || strings.Contains(cfg, "bad\nline") || !strings.Contains(cfg, "setParameter:") {
		t.Errorf("unexpected renderMongoConfig output:\n%s", cfg)
	}

	// writeAtomicMode failure: parent is file, target is non-empty directory
	blocker := filepath.Join(dir, "file")
	_ = os.WriteFile(blocker, []byte("x"), 0o600)
	if err := writeAtomicMode(filepath.Join(blocker, "out"), []byte("x"), 0o600); err == nil {
		t.Error("writeAtomicMode under file must fail")
	}
	nonEmptyDir := filepath.Join(dir, "nonempty")
	_ = os.MkdirAll(filepath.Join(nonEmptyDir, "sub"), 0o755)
	if err := writeAtomicMode(nonEmptyDir, []byte("x"), 0o600); err == nil {
		t.Error("writeAtomicMode over non-empty dir must fail")
	}
	if err := saveAdminPassword(filepath.Join(blocker, "state"), "", "pw"); err == nil {
		t.Error("saveAdminPassword with bad stateDir must fail")
	}

	// readFileBounded: empty file, directory, symlink
	emptyFile := filepath.Join(dir, "empty")
	_ = os.WriteFile(emptyFile, nil, 0o600)
	if b, err := readFileBounded(emptyFile, 1024); err != nil || len(b) != 0 {
		t.Errorf("readFileBounded(empty) = %v, %v", b, err)
	}
	if _, err := readFileBounded(dir, 1024); err == nil {
		t.Error("readFileBounded(dir) must fail")
	}
	sym := filepath.Join(dir, "sym")
	_ = os.Symlink(emptyFile, sym)
	if _, err := readFileBounded(sym, 1024); err == nil {
		t.Error("readFileBounded(symlink) must fail")
	}
}

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

type fakeClient struct {
	hasRS        bool
	pingErr      error
	pingFailOnce bool
	pingCalls    int
	initCalls    int
	initRSName   string
	initHost     string
	initTarget   mongoTarget
	ensureCalls  int
	dropLocal    int
	dropNonAdmin int
	created      map[string]string
	locked       bool
	unlocks      int
	shutdowns    int
	dumped       []string
	dumpedDBs    [][]string
	loaded       []string
	failOp       string
	lastTarget   mongoTarget
}

func (c *fakeClient) errFor(op string) error {
	if c.failOp == op {
		return errors.New("client fail: " + op)
	}
	return nil
}

func (c *fakeClient) Ping(_ context.Context, t mongoTarget) error {
	c.lastTarget = t
	c.pingCalls++
	if c.pingFailOnce && c.pingCalls == 1 {
		return errors.New("connection refused")
	}
	return c.pingErr
}

func (c *fakeClient) Hello(_ context.Context, t mongoTarget) (helloResult, error) {
	c.lastTarget = t
	return helloResult{OK: true, SetName: "rs-test", IsWritablePrimary: true}, c.errFor("hello")
}

func (c *fakeClient) HasLocalReplSet(_ context.Context, t mongoTarget) (bool, error) {
	c.lastTarget = t
	return c.hasRS, c.errFor("hasrs")
}

func (c *fakeClient) DropLocal(_ context.Context, _ mongoTarget) error {
	c.dropLocal++
	return c.errFor("droplocal")
}

func (c *fakeClient) InitReplSet(_ context.Context, t mongoTarget, rsName, memberHost string) error {
	c.lastTarget = t
	c.initCalls++
	c.initRSName = rsName
	c.initHost = memberHost
	c.initTarget = t
	return c.errFor("initrs")
}

func (c *fakeClient) EnsureAdmin(_ context.Context, t mongoTarget, _, _ string) error {
	c.lastTarget = t
	c.ensureCalls++
	return c.errFor("ensureadmin")
}

func (c *fakeClient) CreateUser(_ context.Context, t mongoTarget, user, pw string) error {
	c.lastTarget = t
	if c.created == nil {
		c.created = map[string]string{}
	}
	c.created[user] = pw
	return c.errFor("createuser")
}

func (c *fakeClient) DropNonAdminUsers(_ context.Context, t mongoTarget, _ string) error {
	c.lastTarget = t
	c.dropNonAdmin++
	return c.errFor("dropnonadmin")
}

func (c *fakeClient) FsyncLock(_ context.Context, t mongoTarget) error {
	c.lastTarget = t
	if err := c.errFor("fsynclock"); err != nil {
		return err
	}
	c.locked = true
	return nil
}

func (c *fakeClient) FsyncUnlock(_ context.Context, t mongoTarget) error {
	c.lastTarget = t
	c.unlocks++
	c.locked = false
	return c.errFor("fsyncunlock")
}

func (c *fakeClient) Shutdown(_ context.Context, t mongoTarget) error {
	c.lastTarget = t
	c.shutdowns++
	return c.errFor("shutdown")
}

func (c *fakeClient) DumpArchive(_ context.Context, t mongoTarget, dbs []string, dstPath string, _ bool) error {
	c.lastTarget = t
	c.dumped = append(c.dumped, dstPath)
	c.dumpedDBs = append(c.dumpedDBs, dbs)
	if err := c.errFor("dump"); err != nil {
		return err
	}
	return os.WriteFile(dstPath, []byte("archive"), 0o600)
}

func (c *fakeClient) LoadArchive(_ context.Context, t mongoTarget, dumpPath string) error {
	c.lastTarget = t
	c.loaded = append(c.loaded, dumpPath)
	return c.errFor("load")
}

type fakeProc struct {
	argsHistory [][]string
	confHistory []string // mongod.init.conf contents captured at Start
	startErr    error
	waitErr     error
	stopped     int
}

func (p *fakeProc) Start(_ context.Context, _ string, args ...string) (runningProc, error) {
	p.argsHistory = append(p.argsHistory, args)
	for i, a := range args {
		if a == "--config" && i+1 < len(args) {
			b, _ := os.ReadFile(args[i+1])
			p.confHistory = append(p.confHistory, string(b))
		}
	}
	if p.startErr != nil {
		return nil, p.startErr
	}
	return &fakeRunningProc{owner: p}, nil
}

type fakeRunningProc struct{ owner *fakeProc }

func (r *fakeRunningProc) Wait() error { return r.owner.waitErr }
func (r *fakeRunningProc) Kill() error { r.owner.stopped++; return nil }

func testInstance(t *testing.T) (*pb.InstanceSpec, string) {
	t.Helper()
	root := t.TempDir()
	rtDir := filepath.Join(root, "runtimes", "mongodb", "8.0.38")
	if err := os.MkdirAll(filepath.Join(rtDir, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	mongod := filepath.Join(rtDir, "bin", "mongod")
	if err := os.WriteFile(mongod, []byte("#!/bin/sh\necho 'db version v8.0.38'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	inst := &pb.InstanceSpec{
		Id:         "branch-app",
		Engine:     "mongodb",
		Version:    "8.0.38",
		RuntimeDir: rtDir,
		DataDir:    filepath.Join(root, "data"),
		StateDir:   filepath.Join(root, "state"),
		RunDir:     filepath.Join(root, "run"),
		Bind:       "127.0.0.1",
		Ports:      map[string]int32{"mongodb": 40001},
		Limits:     &pb.ResourceLimits{MemoryMb: 512},
	}
	for _, d := range []string{inst.DataDir, inst.StateDir, inst.RunDir} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	return inst, root
}

func TestPrepareRuntime_バイナリ検査と実行確認を行う(t *testing.T) {
	inst, _ := testInstance(t)
	m := newModule()
	ctx := context.Background()

	if _, err := m.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{Version: "8.0.38", StagingDir: inst.RuntimeDir}); err != nil {
		t.Fatalf("PrepareRuntime: %v", err)
	}
	if _, err := m.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{Version: "8.0.38", StagingDir: t.TempDir()}); err == nil {
		t.Error("missing bin/mongod must fail")
	}
}

func TestInitializeとPrepareClone_RSとStandaloneを分離して初期化する(t *testing.T) {
	inst, _ := testInstance(t)
	fc := &fakeClient{hasRS: true}
	fp := &fakeProc{}
	m := &module{client: fc, proc: fp, pollInterval: time.Millisecond}
	ctx := context.Background()

	if _, err := m.Initialize(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if fc.initCalls != 1 || fc.initRSName != "rs-branch-app" || fc.initHost != "127.0.0.1:40001" {
		t.Fatalf("InitReplSet = calls:%d rs:%q host:%q", fc.initCalls, fc.initRSName, fc.initHost)
	}
	// Initialize creates the admin on a socket-only standalone start, then initiates the replica set.
	if fc.ensureCalls != 1 || fc.shutdowns != 2 || len(fp.argsHistory) != 2 {
		t.Fatalf("ensure=%d shutdown=%d procs=%d", fc.ensureCalls, fc.shutdowns, len(fp.argsHistory))
	}
	if _, err := os.Stat(filepath.Join(inst.StateDir, "admin.pw")); err != nil {
		t.Fatalf("admin.pw missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(inst.DataDir, adminPasswordFile)); err != nil {
		t.Fatalf("%s missing: %v", adminPasswordFile, err)
	}

	// Simulate cloned DataDir with stale lock and log; PrepareClone must reset RS & rotate password.
	oldPW := loadAdminPassword(inst.StateDir, inst.DataDir)
	_ = os.WriteFile(filepath.Join(inst.DataDir, "mongod.lock"), []byte("999\n"), 0o600)
	_ = os.MkdirAll(filepath.Join(inst.StateDir, "log"), 0o750)
	_ = os.WriteFile(filepath.Join(inst.StateDir, "log", "mongod.log"), []byte("inherited\n"), 0o600)
	_ = os.Remove(filepath.Join(inst.StateDir, "admin.pw"))

	fc.initCalls = 0
	fc.shutdowns = 0
	fp.argsHistory = nil
	if _, err := m.PrepareClone(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatalf("PrepareClone(RS): %v", err)
	}
	newPW := loadAdminPassword(inst.StateDir, inst.DataDir)
	if newPW == "" || newPW == oldPW {
		t.Fatalf("admin password was not rotated: old=%q new=%q", oldPW, newPW)
	}
	if fc.dropLocal != 1 || fc.dropNonAdmin != 1 || fc.initCalls != 1 || fc.shutdowns != 2 || len(fp.argsHistory) != 2 {
		t.Fatalf("PrepareClone(RS) counts: dropLocal=%d dropNonAdmin=%d init=%d shutdown=%d procs=%d",
			fc.dropLocal, fc.dropNonAdmin, fc.initCalls, fc.shutdowns, len(fp.argsHistory))
	}
	if _, err := os.Stat(filepath.Join(inst.DataDir, "mongod.lock")); !os.IsNotExist(err) {
		t.Error("mongod.lock should be removed by PrepareClone")
	}

	// Standalone clone: HasLocalReplSet=false writes marker and omits replSetName in PrepareStart.
	fc.hasRS = false
	fc.initCalls = 0
	if _, err := m.PrepareClone(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatalf("PrepareClone(standalone): %v", err)
	}
	if fc.initCalls != 0 {
		t.Fatalf("standalone clone must not call InitReplSet, got %d", fc.initCalls)
	}
	if !isStandaloneDataDir(inst.DataDir) {
		t.Error("expected standalone marker after standalone PrepareClone")
	}

	// Zero allocated port must be rejected on RS Initialize and RS PrepareClone.
	rsNoPort, _ := testInstance(t)
	rsNoPort.Ports = nil
	if _, err := m.Initialize(ctx, &pb.InstanceRequest{Instance: rsNoPort}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Initialize(RS no port) = %v, want InvalidArgument", status.Code(err))
	}
	fcRS := &fakeClient{hasRS: true}
	if _, err := (&module{client: fcRS, proc: fp, pollInterval: time.Millisecond}).PrepareClone(ctx, &pb.InstanceRequest{Instance: rsNoPort}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("PrepareClone(RS no port) = %v, want InvalidArgument", status.Code(err))
	}
	plan, err := m.PrepareStart(ctx, &pb.InstanceRequest{Instance: inst})
	if err != nil {
		t.Fatalf("PrepareStart: %v", err)
	}
	if plan.Command != filepath.Join(inst.RuntimeDir, "bin", "mongod") || plan.KillMode != "mixed" || plan.KillSignal != "SIGTERM" {
		t.Fatalf("unexpected LaunchPlan: %+v", plan)
	}
	cfgBytes, _ := os.ReadFile(filepath.Join(inst.StateDir, "mongod.conf"))
	if strings.Contains(string(cfgBytes), "replSetName") {
		t.Errorf("standalone mongod.conf must not contain replSetName:\n%s", cfgBytes)
	}
}

func TestCreateUser_起動中と停止中の両方で冪等にユーザーを作成できる(t *testing.T) {
	inst, _ := testInstance(t)
	_ = saveAdminPassword(inst.StateDir, inst.DataDir, "adminpw")
	_ = ensureKeyFile(inst.StateDir)

	// Case 1: running server (Ping succeeds)
	fc := &fakeClient{}
	fp := &fakeProc{}
	m := &module{client: fc, proc: fp, pollInterval: time.Millisecond}
	ctx := context.Background()

	if _, err := m.CreateUser(ctx, &pb.CreateUserRequest{Instance: inst, User: "app", Password: "pw1"}); err != nil {
		t.Fatalf("CreateUser(running): %v", err)
	}
	if fc.created["app"] != "pw1" || len(fp.argsHistory) != 0 {
		t.Fatalf("expected direct CreateUser without transient proc: created=%v procs=%d", fc.created, len(fp.argsHistory))
	}

	// Case 2: stopped server (first Ping fails, e.g. conformance --lifecycle before Start)
	fc2 := &fakeClient{pingFailOnce: true}
	fp2 := &fakeProc{}
	m2 := &module{client: fc2, proc: fp2, pollInterval: time.Millisecond}
	if _, err := m2.CreateUser(ctx, &pb.CreateUserRequest{Instance: inst, User: "conformance", Password: "pw2"}); err != nil {
		t.Fatalf("CreateUser(stopped): %v", err)
	}
	if fc2.created["conformance"] != "pw2" || len(fp2.argsHistory) != 1 || fc2.shutdowns != 1 {
		t.Fatalf("expected transient proc for stopped CreateUser: created=%v procs=%d shutdowns=%d",
			fc2.created, len(fp2.argsHistory), fc2.shutdowns)
	}

	// Case 3: cannot overwrite internal admin user or empty user
	for _, bad := range []string{"", adminUser} {
		if _, err := m.CreateUser(ctx, &pb.CreateUserRequest{Instance: inst, User: bad, Password: "x"}); err == nil {
			t.Errorf("CreateUser(%q) must fail", bad)
		}
	}
}

func TestUnsupportedFeatures_契約どおりUnimplementedを返す(t *testing.T) {
	inst, _ := testInstance(t)
	m := newModule()
	ctx := context.Background()

	if _, err := m.Query(ctx, &pb.QueryRequest{Instance: inst, Sql: "select 1"}); status.Code(err) != codes.Unimplemented {
		t.Errorf("Query code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := m.ExecAs(ctx, &pb.ExecAsRequest{Instance: inst, Sql: "select 1"}); status.Code(err) != codes.Unimplemented {
		t.Errorf("ExecAs code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := m.UpdateStats(ctx, &pb.InstanceRequest{Instance: inst}); status.Code(err) != codes.Unimplemented {
		t.Errorf("UpdateStats code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := m.InstanceMetrics(ctx, &pb.InstanceRequest{Instance: inst}); status.Code(err) != codes.Unimplemented {
		t.Errorf("InstanceMetrics code = %v, want Unimplemented", status.Code(err))
	}
}

func TestLifecycle_HealthQuiesceVerifyFreezeUpgradeDumpLoad(t *testing.T) {
	inst, root := testInstance(t)
	_ = saveAdminPassword(inst.StateDir, inst.DataDir, "adminpw")
	fc := &fakeClient{}
	m := &module{client: fc, proc: &fakeProc{}, pollInterval: time.Millisecond}
	ctx := context.Background()

	// Health
	h, err := m.Health(ctx, &pb.InstanceRequest{Instance: inst})
	if err != nil || h.State != pb.HealthState_HEALTH_STATE_READY {
		t.Fatalf("Health(up) = %v, %v", h, err)
	}
	fc.pingErr = errors.New("down")
	h, err = m.Health(ctx, &pb.InstanceRequest{Instance: inst})
	if err != nil || h.State != pb.HealthState_HEALTH_STATE_STOPPED {
		t.Fatalf("Health(down) = %v, %v", h, err)
	}
	fc.pingErr = nil

	// Quiesce & VerifyCleanShutdown
	if _, err := m.Quiesce(ctx, &pb.QuiesceRequest{Instance: inst, Mode: pb.StopMode_STOP_MODE_IMMEDIATE}); err != nil || fc.shutdowns != 0 {
		t.Fatalf("Quiesce(immediate): err=%v shutdowns=%d", err, fc.shutdowns)
	}
	if _, err := m.Quiesce(ctx, &pb.QuiesceRequest{Instance: inst, Mode: pb.StopMode_STOP_MODE_CLEAN}); err != nil || fc.shutdowns != 1 {
		t.Fatalf("Quiesce(clean): err=%v shutdowns=%d", err, fc.shutdowns)
	}
	_ = os.MkdirAll(filepath.Join(inst.StateDir, "log"), 0o750)
	logPath := filepath.Join(inst.StateDir, "log", "mongod.log")
	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"MongoDB starting"}`+"\n"), 0o600)
	if _, err := m.VerifyCleanShutdown(ctx, &pb.InstanceRequest{Instance: inst}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("VerifyCleanShutdown(unclean) code = %v, want FailedPrecondition", status.Code(err))
	}
	_ = os.WriteFile(logPath, []byte(`{"s":"I","msg":"now exiting","attr":{"exitCode":0}}`+"\n"), 0o600)
	if _, err := m.VerifyCleanShutdown(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatalf("VerifyCleanShutdown(clean): %v", err)
	}

	// TailLog, AdminAccess, FormatDSN
	tail, err := m.TailLog(ctx, &pb.TailLogRequest{Instance: inst, Lines: 5})
	if err != nil || !strings.Contains(tail.Text, "now exiting") {
		t.Fatalf("TailLog = %+v, err=%v", tail, err)
	}
	adm, err := m.AdminAccess(ctx, &pb.InstanceRequest{Instance: inst})
	if err != nil || adm.Engine != "mongodb" || adm.User != adminUser || adm.Port != 40001 {
		t.Fatalf("AdminAccess = %+v, err=%v", adm, err)
	}
	dsn, err := m.FormatDSN(ctx, &pb.FormatDSNRequest{Instance: inst, Host: "db.local", User: "u", Password: "p"})
	if err != nil || dsn.Dsn != "mongodb://u:p@db.local:40001/?authSource=admin&directConnection=true" {
		t.Fatalf("FormatDSN = %+v, err=%v", dsn, err)
	}

	// PreFreeze / PostFreeze (including token fallback with empty instance StateDir/DataDir/Ports)
	wantAdminPW := loadAdminPassword(inst.StateDir, inst.DataDir)
	tok, err := m.PreFreeze(ctx, &pb.InstanceRequest{Instance: inst})
	if err != nil || !fc.locked || tok.Data == "" {
		t.Fatalf("PreFreeze: tok=%+v locked=%v err=%v", tok, fc.locked, err)
	}
	fc.lastTarget = mongoTarget{}
	if _, err := m.PostFreeze(ctx, &pb.PostFreezeRequest{Instance: &pb.InstanceSpec{}, Token: tok}); err != nil || fc.locked {
		t.Fatalf("PostFreeze(token fallback): locked=%v err=%v", fc.locked, err)
	}
	if wantAdminPW == "" || fc.lastTarget.Password != wantAdminPW {
		t.Fatalf("PostFreeze(token fallback) lost admin password: got %q, want %q", fc.lastTarget.Password, wantAdminPW)
	}

	// Upgrade: CheckUpgradePath, CheckUpgrade, StartUpgraded
	if _, err := m.CheckUpgradePath(ctx, &pb.CheckUpgradePathRequest{FromVersion: "1.0", ToVersion: "2.0"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CheckUpgradePath(1.0->2.0) code = %v, want FailedPrecondition", status.Code(err))
	}
	if _, err := m.CheckUpgradePath(ctx, &pb.CheckUpgradePathRequest{FromVersion: "8.0.37", ToVersion: "8.0.38"}); err != nil {
		t.Fatalf("CheckUpgradePath(8.0.37->8.0.38): %v", err)
	}
	// Missing target binary gives error finding
	plan, err := m.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: inst, ToVersion: "8.0.39"})
	if err != nil || len(plan.Findings) == 0 {
		t.Fatalf("CheckUpgrade(missing target) = %+v, err=%v", plan, err)
	}
	hasErrFinding := slices.ContainsFunc(plan.Findings, func(f *pb.Finding) bool { return f.Level == "error" && f.Code == "runtime_not_installed" })
	if !hasErrFinding {
		t.Fatalf("expected runtime_not_installed error finding, got %+v", plan.Findings)
	}
	// Disallowed toVersion path traversal must never execute arbitrary binaries.
	if err := hasInstalledMongoBinary(ctx, inst.RuntimeDir, "../bin"); err == nil {
		t.Error("path traversal toVersion must be rejected")
	}
	if err := hasInstalledMongoBinary(ctx, inst.RuntimeDir, "8.0/39"); err == nil {
		t.Error("slash in toVersion must be rejected")
	}
	// Create 8.0.39 binary -> clean CheckUpgrade + StartUpgraded
	rt39 := filepath.Join(root, "runtimes", "mongodb", "8.0.39", "bin")
	_ = os.MkdirAll(rt39, 0o755)
	_ = os.WriteFile(filepath.Join(rt39, "mongod"), []byte("#!/bin/sh\necho 'db version v8.0.39'\n"), 0o755)
	planOK, err := m.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: inst, ToVersion: "8.0.39"})
	if err != nil {
		t.Fatalf("CheckUpgrade(8.0.39): %v", err)
	}
	for _, f := range planOK.Findings {
		if f.Level == "error" {
			t.Fatalf("unexpected error finding: %+v", f)
		}
	}
	upInst := &pb.InstanceSpec{
		Id:         inst.Id,
		Engine:     inst.Engine,
		Version:    "8.0.39",
		RuntimeDir: filepath.Join(root, "runtimes", "mongodb", "8.0.39"),
		DataDir:    inst.DataDir,
		StateDir:   inst.StateDir,
		RunDir:     inst.RunDir,
		Bind:       inst.Bind,
		Ports:      inst.Ports,
		Limits:     inst.Limits,
	}
	upResp, err := m.StartUpgraded(ctx, &pb.StartUpgradedRequest{Instance: upInst})
	if err != nil || upResp.Plan.Command != filepath.Join(rt39, "mongod") {
		t.Fatalf("StartUpgraded = %+v, err=%v", upResp, err)
	}

	// DumpSource & Load (and error scrubbing + invalid arg checks)
	if _, err := m.DumpSource(ctx, &pb.DumpSourceRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("DumpSource(empty) code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := m.DumpSource(ctx, &pb.DumpSourceRequest{
		Source:  &pb.RefreshSource{Host: "127.0.0.1", Port: 27017, Databases: []string{"admin"}},
		OutPath: filepath.Join(root, "bad.archive.gz"),
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("DumpSource(admin db) code = %v, want InvalidArgument", status.Code(err))
	}
	dumpFile := filepath.Join(root, "shop.archive.gz")
	if _, err := m.DumpSource(ctx, &pb.DumpSourceRequest{
		Source:  &pb.RefreshSource{Host: "127.0.0.1", Port: 27017, User: "u", Password: "secret", Databases: []string{"shop"}},
		OutPath: dumpFile,
	}); err != nil {
		t.Fatalf("DumpSource: %v", err)
	}
	if _, err := m.Load(ctx, &pb.LoadRequest{Instance: inst, DumpPath: dumpFile}); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, err := m.Load(ctx, &pb.LoadRequest{Instance: &pb.InstanceSpec{Id: "x"}, DumpPath: dumpFile}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Load(no port) code = %v, want InvalidArgument", status.Code(err))
	}
	fc.failOp = "dump"
	_, err = m.DumpSource(ctx, &pb.DumpSourceRequest{
		Source:  &pb.RefreshSource{Host: "127.0.0.1", Port: 27017, User: "u", Password: "secret-password-xyz", Databases: []string{"shop"}},
		OutPath: filepath.Join(root, "fail.archive.gz"),
	})
	if err == nil || strings.Contains(err.Error(), "secret-password-xyz") {
		t.Fatalf("DumpSource error must scrub password, got: %v", err)
	}

	// RemoveInstance cleans StateDir artifacts
	if _, err := m.RemoveInstance(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatalf("RemoveInstance: %v", err)
	}
	if _, err := os.Stat(filepath.Join(inst.StateDir, "mongod.conf")); !os.IsNotExist(err) {
		t.Error("mongod.conf should be removed by RemoveInstance")
	}
}

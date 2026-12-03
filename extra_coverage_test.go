package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

func TestExecProcessRunner_実プロセスのStartとWaitとKillができる(t *testing.T) {
	ctx := context.Background()
	runner := execProcessRunner{}

	proc, err := runner.Start(ctx, "/bin/sh", "-c", "exit 0")
	if err != nil {
		t.Fatalf("Start(/bin/sh exit 0): %v", err)
	}
	if err := proc.Wait(); err != nil {
		t.Fatalf("Wait(exit 0): %v", err)
	}

	sleeper, err := runner.Start(ctx, "/bin/sh", "-c", "sleep 30")
	if err != nil {
		t.Fatalf("Start(sleep 30): %v", err)
	}
	if err := sleeper.Kill(); err != nil {
		t.Fatalf("Kill: %v", err)
	}
	if err := sleeper.Wait(); err == nil {
		t.Error("killed process Wait should return non-nil error")
	}

	if _, err := runner.Start(ctx, filepath.Join(t.TempDir(), "missing-bin")); err == nil {
		t.Error("Start(missing-bin) must fail")
	}
}

func TestErrorClassifiers_コマンドエラーとシャットダウンエラーを判別する(t *testing.T) {
	if !isAlreadyInitialized(mongo.CommandError{Code: 23, Message: "x"}) {
		t.Error("code 23 must be AlreadyInitialized")
	}
	if !isAlreadyInitialized(errors.New("ReplicaSet already initialized")) {
		t.Error("message already initialized must match")
	}
	if !isNamespaceExists(mongo.CommandError{Code: 48, Message: "exists"}) {
		t.Error("code 48 must be NamespaceExists")
	}
	if !isUserNotFound(mongo.CommandError{Code: 11, Message: "no user"}) {
		t.Error("code 11 must be UserNotFound")
	}
	if !isExpectedShutdownErr(nil) ||
		!isExpectedShutdownErr(io.EOF) ||
		!isExpectedShutdownErr(mongo.CommandError{Code: 11600, Message: "interrupted"}) ||
		!isExpectedShutdownErr(mongo.CommandError{Code: 91, Message: "shutdown"}) {
		t.Error("expected shutdown errors must be recognized")
	}
	if isExpectedShutdownErr(errors.New("permission denied")) {
		t.Error("unrelated error must not be treated as expected shutdown")
	}
}

func TestDriverClient_View復元とDefaultsを検証する(t *testing.T) {
	var (
		mu      sync.Mutex
		created []bson.D
	)
	addr := startFakeMongoOPMsg(t, func(cmdName string, doc bson.Raw) bson.D {
		switch cmdName {
		case "hello", "isMaster":
			return bson.D{
				{Key: "ok", Value: 1.0},
				{Key: "isWritablePrimary", Value: true},
				{Key: "maxBsonObjectSize", Value: int32(16777216)},
				{Key: "maxMessageSizeBytes", Value: int32(48000000)},
				{Key: "maxWriteBatchSize", Value: int32(100000)},
				{Key: "minWireVersion", Value: int32(0)},
				{Key: "maxWireVersion", Value: int32(25)},
			}
		case "dropDatabase":
			return bson.D{{Key: "ok", Value: 1}}
		case "create":
			var m bson.D
			_ = bson.Unmarshal(doc, &m)
			mu.Lock()
			created = append(created, m)
			mu.Unlock()
			return bson.D{{Key: "ok", Value: 1}}
		default:
			return bson.D{{Key: "ok", Value: 1}}
		}
	})
	host, portStr, _ := net.SplitHostPort(addr)
	var port int
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}

	def := &DriverClient{}
	if def.timeout() != 5*time.Second || def.poll() != 100*time.Millisecond {
		t.Fatalf("unexpected defaults: %v %v", def.timeout(), def.poll())
	}

	cli := &DriverClient{Timeout: 500 * time.Millisecond, PollInterval: 5 * time.Millisecond}
	target := mongoTarget{Host: host, Port: port}

	if err := sleepCtx(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("sleepCtx: %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sleepCtx(cctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("sleepCtx canceled = %v", err)
	}

	viewPath := filepath.Join(t.TempDir(), "view.archive.gz")
	arch := &Archive{
		Header: ArchiveHeader{Version: "0.1"},
		Collections: []ArchiveCollection{{
			DB:         "analytics",
			Collection: "active_users",
			Type:       "view",
			Metadata:   `{"options":{"viewOn":"users","pipeline":[{"$match":{"active":true}}]},"indexes":[]}`,
		}},
	}
	if err := WriteArchiveFile(viewPath, arch, true); err != nil {
		t.Fatalf("WriteArchiveFile(view): %v", err)
	}
	if err := cli.LoadArchive(context.Background(), target, viewPath); err != nil {
		t.Fatalf("LoadArchive(view): %v", err)
	}
	mu.Lock()
	gotCreated := slices.Clone(created)
	mu.Unlock()
	if len(gotCreated) != 1 || gotCreated[0][0].Value != "active_users" {
		t.Fatalf("view create command = %+v", gotCreated)
	}
}

func TestConfigHelpers_境界条件とエスケープとFreezeTokenを検証する(t *testing.T) {
	if err := validateSourceHost(""); err == nil {
		t.Error("empty host must fail")
	}
	if err := validateSourceHost("user@host"); err == nil {
		t.Error("host with @ must fail")
	}
	if err := validateSourceHost("host with space"); err == nil {
		t.Error("whitespace host must fail")
	}
	if err := validateMongoLogin("", "pw"); err == nil {
		t.Error("empty username must fail")
	}
	if err := validateMongoLogin("bad\x00user", "pw"); err == nil {
		t.Error("NUL byte in username must fail")
	}
	if _, ok := decodeFreezeToken("not-json"); ok {
		t.Error("invalid JSON freeze token must return false")
	}
	tok := encodeFreezeToken(freezeState{Host: "127.0.0.1", Port: 27017, ID: "b1"})
	st, ok := decodeFreezeToken(tok)
	if !ok || st.Port != 27017 || st.ID != "b1" {
		t.Fatalf("decoded token = %+v, ok=%v", st, ok)
	}
	if got := scrubSecret("dial failed: mysecret! here", "mysecret!"); strings.Contains(got, "mysecret!") {
		t.Errorf("scrubSecret leaked password: %q", got)
	}
	if _, _, _, ok := parseThreePartVersion("8"); ok {
		t.Error("1-part version must fail")
	}
	if _, _, _, ok := parseThreePartVersion("8.0.x"); ok {
		t.Error("non-numeric patch version must fail")
	}
	if got := yamlString(`a"b\c`); got != `"a\"b\\c"` {
		t.Errorf("yamlString = %s", got)
	}
}

func TestUpstreamHelpers_OS候補リストとダウンロード検証エラーを検証する(t *testing.T) {
	if got := mongoTargetCandidates("ubuntu-22.04"); !slices.Equal(got, []string{"ubuntu2204"}) {
		t.Errorf("ubuntu-22.04 targets = %v", got)
	}
	if got := mongoTargetCandidates("debian-13"); !slices.Equal(got, []string{"debian13", "debian12"}) {
		t.Errorf("debian-13 targets = %v", got)
	}
	if got := mongoTargetCandidates("unknown-1.0"); len(got) == 0 {
		t.Error("fallback targets must not be empty")
	}
	if SupportsMongoDBVersion("6.0.15") || SupportsMongoDBVersion("invalid") {
		t.Error("6.0.15 and invalid version must not be supported")
	}

	now := time.Now().UTC().Truncate(time.Second)
	created := now.Add(-60 * 24 * time.Hour)
	k80, fpr80 := generateTestPGPKey(t, "k80", created, 0)
	payload := []byte("real tarball")
	sum := sha256.Sum256(payload)
	hexSum := hex.EncodeToString(sum[:])
	sig := detachSignArmoredTest(t, k80, payload, created.Add(time.Hour))

	var modeMu sync.Mutex
	var mode string
	srv := startMockUpstreamServer(t, func(srvURL string, w http.ResponseWriter, r *http.Request) {
		modeMu.Lock()
		curMode := mode
		modeMu.Unlock()
		switch r.URL.Path {
		case "/full.json":
			wantSHA := hexSum
			if curMode == "badsha" {
				wantSHA = strings.Repeat("0", 64)
			}
			feed := fmt.Sprintf(`{"versions":[{"version":"8.0.38","downloads":[{"edition":"targeted","arch":"x86_64","target":"ubuntu2404","archive":{"url":%q,"sha256":%q}}]}]}`, srvURL+"/pkg.tgz", wantSHA)
			_, _ = io.WriteString(w, feed)
		case "/pkg.tgz":
			if curMode == "empty" {
				return
			}
			_, _ = w.Write(payload)
		case "/pkg.tgz.sig":
			if curMode == "nosig" {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(sig)
		}
	})
	setMode := func(m string) {
		modeMu.Lock()
		mode = m
		modeMu.Unlock()
	}

	v := &upstreamVerifier{
		FeedURL:            srv.URL + "/full.json",
		HTTP:               srv.Client(),
		Keyring:            openpgp.EntityList{k80},
		SeriesFingerprints: map[string]string{"8.0": fpr80},
	}

	if _, err := v.VerifyRelease(context.Background(), "6.0.0", "amd64/ubuntu-24.04"); err == nil {
		t.Error("unsupported series must fail")
	}
	if _, err := v.VerifyRelease(context.Background(), "8.0.99", "amd64/ubuntu-24.04"); err == nil {
		t.Error("missing version must fail")
	}
	setMode("badsha")
	if _, err := v.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "sha-256") {
		t.Errorf("badsha error = %v", err)
	}
	setMode("nosig")
	if _, err := v.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil {
		t.Error("missing signature must fail")
	}
	setMode("empty")
	if _, err := v.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil {
		t.Error("empty archive must fail")
	}
	setMode("ok")
	vHTTP := &upstreamVerifier{FeedURL: "http://example.invalid/full.json", HTTP: srv.Client(), Keyring: openpgp.EntityList{k80}, SeriesFingerprints: map[string]string{"8.0": fpr80}}
	if _, err := vHTTP.VerifyRelease(context.Background(), "8.0.38", "amd64/ubuntu-24.04"); err == nil || !strings.Contains(err.Error(), "https") {
		t.Errorf("non-https feed must fail, got: %v", err)
	}

	nv, err := newUpstreamVerifier(nil)
	if err != nil || len(nv.Keyring) == 0 || nv.httpClient() == nil {
		t.Fatalf("newUpstreamVerifier = %+v, err=%v", nv, err)
	}
}

func TestModule_異常系とPrepareRuntimeとTailLogとFreeze回復を検証する(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	inst := &pb.InstanceSpec{
		Id:         "b1",
		Engine:     "mongodb",
		Version:    "8.0.38",
		RuntimeDir: filepath.Join(root, "rt"),
		DataDir:    filepath.Join(root, "data"),
		StateDir:   filepath.Join(root, "state"),
		RunDir:     filepath.Join(root, "run"),
		Bind:       "127.0.0.1",
		Ports:      map[string]int32{"mongodb": 38001},
		Limits:     &pb.ResourceLimits{MemoryMb: 512},
	}
	_ = os.MkdirAll(inst.DataDir, 0o755)
	_ = os.MkdirAll(filepath.Join(inst.StateDir, "log"), 0o755)
	_ = os.MkdirAll(inst.RunDir, 0o755)

	m := &module{client: &fakeClient{}, proc: &fakeProc{}}

	// PrepareRuntime: missing bin fails; bad exec fails; valid script passes and chmods mongod/mongos
	stagingMissing := filepath.Join(root, "stage-missing")
	if _, err := m.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: stagingMissing}); status.Code(err) != codes.Internal {
		t.Fatalf("PrepareRuntime(missing) code = %v, want Internal", status.Code(err))
	}
	stagingBad := filepath.Join(root, "stage-bad")
	_ = os.MkdirAll(filepath.Join(stagingBad, "bin"), 0o755)
	_ = os.WriteFile(filepath.Join(stagingBad, "bin", "mongod"), []byte("#!/bin/sh\nexit 1\n"), 0o644)
	if _, err := m.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: stagingBad}); status.Code(err) != codes.Internal {
		t.Fatalf("PrepareRuntime(bad exec) code = %v, want Internal", status.Code(err))
	}
	_ = os.MkdirAll(filepath.Join(inst.RuntimeDir, "bin"), 0o755)
	_ = os.WriteFile(filepath.Join(inst.RuntimeDir, "bin", "mongod"), []byte("#!/bin/sh\necho 'db version v8.0.38'\n"), 0o644)
	_ = os.WriteFile(filepath.Join(inst.RuntimeDir, "bin", "mongos"), []byte("#!/bin/sh\necho 'mongos 8.0.38'\n"), 0o644)
	if _, err := m.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: inst.RuntimeDir}); err != nil {
		t.Fatalf("PrepareRuntime valid: %v", err)
	}

	// TailLog: missing -> error, existing -> last N lines
	if _, err := m.TailLog(ctx, &pb.TailLogRequest{Instance: inst, Lines: 2}); err == nil {
		t.Error("TailLog on missing file must fail")
	}
	_ = os.WriteFile(filepath.Join(inst.StateDir, "log", "mongod.log"), []byte("line1\nline2\nline3\n"), 0o600)
	tailResp, err := m.TailLog(ctx, &pb.TailLogRequest{Instance: inst, Lines: 2})
	if err != nil || tailResp.Text != "line2\nline3\n" {
		t.Fatalf("TailLog = %q, err=%v", tailResp.GetText(), err)
	}

	// PreFreeze / PostFreeze: missing port fails; PostFreeze recovers from token
	noPort := &pb.InstanceSpec{Id: "b1"}
	if _, err := m.PreFreeze(ctx, &pb.InstanceRequest{Instance: noPort}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("PreFreeze(no port) = %v", status.Code(err))
	}
	if _, err := m.PostFreeze(ctx, &pb.PostFreezeRequest{Instance: noPort}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("PostFreeze(no port, no token) = %v", status.Code(err))
	}
	tok, err := m.PreFreeze(ctx, &pb.InstanceRequest{Instance: inst})
	if err != nil {
		t.Fatalf("PreFreeze: %v", err)
	}
	if _, err := m.PostFreeze(ctx, &pb.PostFreezeRequest{Instance: noPort, Token: tok}); err != nil {
		t.Fatalf("PostFreeze(from token): %v", err)
	}

	// CheckUpgrade non-executable target binary & major jump -> error findings; unreachable -> Unavailable
	_ = os.MkdirAll(filepath.Join(root, "rtbase", "8.0.39", "bin"), 0o755)
	_ = os.WriteFile(filepath.Join(root, "rtbase", "8.0.39", "bin", "mongod"), []byte("#!/bin/sh\nexit 1\n"), 0o755)
	instBase := &pb.InstanceSpec{
		Id:         "b1",
		Version:    "8.0.38",
		RuntimeDir: filepath.Join(root, "rtbase", "8.0.38"),
		DataDir:    inst.DataDir,
		StateDir:   inst.StateDir,
		RunDir:     inst.RunDir,
		Ports:      inst.Ports,
	}
	planBadBin, err := m.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: instBase, ToVersion: "8.0.39"})
	if err != nil {
		t.Fatalf("CheckUpgrade(bad bin): %v", err)
	}
	if !slices.ContainsFunc(planBadBin.Findings, func(f *pb.Finding) bool { return f.Level == "error" && f.Code == "runtime_not_installed" }) {
		t.Errorf("expected runtime_not_installed finding, got %+v", planBadBin.Findings)
	}
	planJump, err := m.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: instBase, ToVersion: "9.0.8"})
	if err != nil {
		t.Fatalf("CheckUpgrade(major jump): %v", err)
	}
	if !slices.ContainsFunc(planJump.Findings, func(f *pb.Finding) bool { return f.Level == "error" && f.Code == "upgrade_path" }) {
		t.Errorf("expected upgrade_path error finding, got %+v", planJump.Findings)
	}
	if _, err := m.StartUpgraded(ctx, &pb.StartUpgradedRequest{Instance: &pb.InstanceSpec{Id: "b1", Version: "8.0.39", RuntimeDir: filepath.Join(root, "missing")}}); err == nil {
		t.Error("StartUpgraded with missing binary must fail")
	}

	// runTransient failure modes: early exit, callback error, shutdown error
	fc := &fakeClient{pingErr: errors.New("not listening")}
	earlyProc := &fakeProc{waitErr: errors.New("crashed immediately")}
	modFail := &module{
		client:           fc,
		proc:             earlyProc,
		transientTimeout: 100 * time.Millisecond,
		pollInterval:     5 * time.Millisecond,
	}
	err = modFail.runTransient(ctx, inst, configMode{standalone: true, authDisabled: true}, "", "", func(context.Context, mongoTarget) (mongoTarget, error) {
		return mongoTarget{}, nil
	})
	if err == nil || !strings.Contains(err.Error(), "exited before ready") || !strings.Contains(err.Error(), "line3") {
		t.Errorf("early exit error = %v", err)
	}

	fcOK := &fakeClient{}
	prKill := &fakeProc{}
	modFnFail := &module{
		client:           fcOK,
		proc:             prKill,
		transientTimeout: time.Second,
		pollInterval:     5 * time.Millisecond,
	}
	err = modFnFail.runTransient(ctx, inst, configMode{standalone: true, authDisabled: true}, "", "", func(context.Context, mongoTarget) (mongoTarget, error) {
		return mongoTarget{}, errors.New("fn boom")
	})
	if err == nil || !strings.Contains(err.Error(), "fn boom") || prKill.stopped == 0 {
		t.Errorf("fn fail = %v, stopped=%d", err, prKill.stopped)
	}

	fcShutFail := &fakeClient{failOp: "shutdown"}
	prKill2 := &fakeProc{}
	modShutFail := &module{
		client:           fcShutFail,
		proc:             prKill2,
		transientTimeout: time.Second,
		pollInterval:     5 * time.Millisecond,
	}
	err = modShutFail.runTransient(ctx, inst, configMode{standalone: true, authDisabled: true}, "", "", func(_ context.Context, base mongoTarget) (mongoTarget, error) {
		return base, nil
	})
	if err == nil || !strings.Contains(err.Error(), "shutdown transient") || prKill2.stopped == 0 {
		t.Errorf("shutdown fail = %v, stopped=%d", err, prKill2.stopped)
	}
}

type blockingProc struct {
	killed atomic.Bool
	done   chan struct{}
	once   sync.Once
}
type blockingProcRunner struct{ last *blockingProc }

func (r *blockingProcRunner) Start(context.Context, string, ...string) (runningProc, error) {
	p := &blockingProc{done: make(chan struct{})}
	r.last = p
	return p, nil
}
func (p *blockingProc) Wait() error {
	<-p.done
	return errors.New("killed")
}
func (p *blockingProc) Kill() error {
	p.killed.Store(true)
	p.once.Do(func() { close(p.done) })
	return nil
}

func TestModule_全メソッドの失敗経路と境界条件を網羅する(t *testing.T) {
	ctx := context.Background()

	// Zero-value module defaults & nil Process Kill
	zero := &module{}
	if zero.getClient() == nil || zero.getProc() == nil || zero.getPollInterval() != defaultPollInterval {
		t.Fatal("zero module defaults unexpected")
	}
	if err := (&execRunningProc{cmd: &exec.Cmd{}}).Kill(); err != nil {
		t.Errorf("Kill with nil Process = %v", err)
	}

	// Initialize failure paths & standalone mode
	inst, _ := testInstance(t)
	badM := &module{client: &fakeClient{}, proc: &fakeProc{}, pollInterval: time.Millisecond}
	if _, err := badM.Initialize(ctx, &pb.InstanceRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("Initialize(nil) = %v", status.Code(err))
	}
	fileState := filepath.Join(t.TempDir(), "statefile")
	_ = os.WriteFile(fileState, []byte("x"), 0o600)
	if _, err := badM.Initialize(ctx, &pb.InstanceRequest{Instance: &pb.InstanceSpec{DataDir: inst.DataDir, StateDir: fileState, Ports: inst.Ports}}); status.Code(err) != codes.Internal {
		t.Errorf("Initialize(file StateDir) = %v", status.Code(err))
	}
	for _, op := range []string{"initrs", "ensureadmin"} {
		i2, _ := testInstance(t)
		mOp := &module{client: &fakeClient{failOp: op}, proc: &fakeProc{}, pollInterval: time.Millisecond}
		if _, err := mOp.Initialize(ctx, &pb.InstanceRequest{Instance: i2}); status.Code(err) != codes.Internal {
			t.Errorf("Initialize(%s) = %v", op, status.Code(err))
		}
	}
	// Standalone Initialize skips InitReplSet and allows port 0
	iStand, _ := testInstance(t)
	iStand.Ports = nil
	_ = os.WriteFile(filepath.Join(iStand.DataDir, standaloneMarker), []byte("standalone\n"), 0o600)
	fcStand := &fakeClient{}
	if _, err := (&module{client: fcStand, proc: &fakeProc{}, pollInterval: time.Millisecond}).Initialize(ctx, &pb.InstanceRequest{Instance: iStand}); err != nil {
		t.Fatalf("Initialize(standalone): %v", err)
	}
	if fcStand.initCalls != 0 {
		t.Errorf("standalone Initialize called InitReplSet %d times", fcStand.initCalls)
	}
	// writeInstanceConfig failure when mongod.conf is a non-empty dir
	iBadCfg, _ := testInstance(t)
	_ = os.MkdirAll(filepath.Join(iBadCfg.StateDir, "mongod.conf", "sub"), 0o755)
	if _, err := badM.Initialize(ctx, &pb.InstanceRequest{Instance: iBadCfg}); status.Code(err) != codes.Internal {
		t.Errorf("Initialize(bad conf target) = %v", status.Code(err))
	}

	// PrepareClone failure paths
	if _, err := badM.PrepareClone(ctx, &pb.InstanceRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("PrepareClone(nil) = %v", status.Code(err))
	}
	iLockDir, _ := testInstance(t)
	_ = os.MkdirAll(filepath.Join(iLockDir.DataDir, "mongod.lock", "sub"), 0o755)
	if _, err := badM.PrepareClone(ctx, &pb.InstanceRequest{Instance: iLockDir}); status.Code(err) != codes.Internal {
		t.Errorf("PrepareClone(unremovable lock) = %v", status.Code(err))
	}
	for _, op := range []string{"hasrs", "ensureadmin", "dropnonadmin", "droplocal", "initrs"} {
		i3, _ := testInstance(t)
		mOp := &module{client: &fakeClient{hasRS: true, failOp: op}, proc: &fakeProc{}, pollInterval: time.Millisecond}
		if _, err := mOp.PrepareClone(ctx, &pb.InstanceRequest{Instance: i3}); status.Code(err) != codes.Internal {
			t.Errorf("PrepareClone(%s) = %v", op, status.Code(err))
		}
	}

	// PrepareStart, Quiesce, CreateUser, PreFreeze, PostFreeze failures
	if _, err := badM.PrepareStart(ctx, &pb.InstanceRequest{Instance: &pb.InstanceSpec{Id: "x"}}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("PrepareStart(no port) = %v", status.Code(err))
	}
	if _, err := (&module{client: &fakeClient{failOp: "shutdown"}}).Quiesce(ctx, &pb.QuiesceRequest{Instance: inst, Mode: pb.StopMode_STOP_MODE_CLEAN}); status.Code(err) != codes.Internal {
		t.Errorf("Quiesce(shutdown err) = %v", status.Code(err))
	}
	if _, err := (&module{client: &fakeClient{failOp: "createuser"}}).CreateUser(ctx, &pb.CreateUserRequest{Instance: inst, User: "u", Password: "p"}); status.Code(err) != codes.Internal {
		t.Errorf("CreateUser(running fail) = %v", status.Code(err))
	}
	// Stopped CreateUser with no admin.pw (authDisabled=true) and failure inside transient
	iNoAdmin, _ := testInstance(t)
	if _, err := (&module{client: &fakeClient{pingFailOnce: true}, proc: &fakeProc{}, pollInterval: time.Millisecond}).CreateUser(ctx, &pb.CreateUserRequest{Instance: iNoAdmin, User: "u", Password: "p"}); err != nil {
		t.Errorf("CreateUser(stopped no admin.pw) = %v", err)
	}
	if _, err := (&module{client: &fakeClient{pingFailOnce: true, failOp: "createuser"}, proc: &fakeProc{}, pollInterval: time.Millisecond}).CreateUser(ctx, &pb.CreateUserRequest{Instance: iNoAdmin, User: "u", Password: "p"}); status.Code(err) != codes.Internal {
		t.Errorf("CreateUser(stopped fail) = %v", status.Code(err))
	}
	if _, err := (&module{client: &fakeClient{failOp: "fsynclock"}}).PreFreeze(ctx, &pb.InstanceRequest{Instance: inst}); status.Code(err) != codes.Internal {
		t.Errorf("PreFreeze(err) = %v", status.Code(err))
	}
	if _, err := (&module{client: &fakeClient{failOp: "fsyncunlock"}}).PostFreeze(ctx, &pb.PostFreezeRequest{Instance: inst}); status.Code(err) != codes.Internal {
		t.Errorf("PostFreeze(err) = %v", status.Code(err))
	}

	// CheckUpgrade / StartUpgraded / hasInstalledMongoBinary validation
	if _, err := badM.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CheckUpgrade(nil) = %v", status.Code(err))
	}
	if _, err := badM.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: &pb.InstanceSpec{Id: "x"}, ToVersion: "8.0.39"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CheckUpgrade(no port) = %v", status.Code(err))
	}
	if _, err := badM.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: &pb.InstanceSpec{Id: "x", Ports: inst.Ports}, ToVersion: "8.0.39"}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CheckUpgrade(empty datadir) = %v", status.Code(err))
	}
	if _, err := badM.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: &pb.InstanceSpec{Id: "x", DataDir: filepath.Join(t.TempDir(), "missing"), Ports: inst.Ports}, ToVersion: "8.0.39"}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CheckUpgrade(unreadable datadir) = %v", status.Code(err))
	}
	if _, err := (&module{client: &fakeClient{pingErr: errors.New("down")}}).CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: inst, ToVersion: "8.0.39"}); status.Code(err) != codes.Unavailable {
		t.Errorf("CheckUpgrade(unreachable) = %v", status.Code(err))
	}
	// Empty i.Version uses "current" label
	instNoVer := &pb.InstanceSpec{Id: inst.Id, RuntimeDir: inst.RuntimeDir, DataDir: inst.DataDir, StateDir: inst.StateDir, Ports: inst.Ports}
	if plan, err := badM.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: instNoVer, ToVersion: "8.0.39"}); err != nil || len(plan.Findings) == 0 {
		t.Errorf("CheckUpgrade(empty version) = %+v, %v", plan, err)
	}
	if err := hasInstalledMongoBinary(ctx, "", "8.0.39"); err == nil {
		t.Error("empty runtimeDir must fail")
	}
	if _, err := badM.StartUpgraded(ctx, &pb.StartUpgradedRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("StartUpgraded(nil) = %v", status.Code(err))
	}
	if up, err := badM.StartUpgraded(ctx, &pb.StartUpgradedRequest{Instance: instNoVer}); err != nil || !strings.Contains(up.Findings[0].Message, "upgraded MongoDB") {
		t.Errorf("StartUpgraded(no version) = %+v, %v", up, err)
	}

	// DumpSource / Load validation
	if _, err := badM.DumpSource(ctx, &pb.DumpSourceRequest{Source: &pb.RefreshSource{Host: "bad host", Port: 27017}, OutPath: "/tmp/x"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("DumpSource(bad host) = %v", status.Code(err))
	}
	if _, err := badM.DumpSource(ctx, &pb.DumpSourceRequest{Source: &pb.RefreshSource{Host: "127.0.0.1", Port: 70000}, OutPath: "/tmp/x"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("DumpSource(bad port) = %v", status.Code(err))
	}
	if _, err := badM.Load(ctx, &pb.LoadRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("Load(nil) = %v", status.Code(err))
	}
	if _, err := (&module{client: &fakeClient{failOp: "load"}}).Load(ctx, &pb.LoadRequest{Instance: inst, DumpPath: "/tmp/x"}); status.Code(err) != codes.Internal {
		t.Errorf("Load(fail) = %v", status.Code(err))
	}

	// PrepareRuntime: non-regular bin/mongod (directory) fails
	dirBinStage := filepath.Join(t.TempDir(), "dirbin")
	_ = os.MkdirAll(filepath.Join(dirBinStage, "bin", "mongod"), 0o755)
	if _, err := zero.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: dirBinStage}); status.Code(err) != codes.Internal {
		t.Errorf("PrepareRuntime(dir bin) = %v", status.Code(err))
	}

	// ensureInstanceDirs / writeInstanceConfig / saveAdminPassword failure paths
	fData := filepath.Join(t.TempDir(), "datafile")
	_ = os.WriteFile(fData, []byte("x"), 0o600)
	if err := zero.ensureInstanceDirs(&pb.InstanceSpec{DataDir: fData, StateDir: t.TempDir()}); err == nil {
		t.Error("ensureInstanceDirs with file DataDir must fail")
	}
	if err := zero.ensureInstanceDirs(&pb.InstanceSpec{DataDir: t.TempDir(), StateDir: fData}); err == nil {
		t.Error("ensureInstanceDirs with file StateDir must fail")
	}
	badKeyState := t.TempDir()
	_ = os.MkdirAll(filepath.Join(badKeyState, "keyfile", "sub"), 0o755)
	if _, err := zero.writeInstanceConfig(&pb.InstanceSpec{DataDir: t.TempDir(), StateDir: badKeyState}, configMode{}); err == nil {
		t.Error("writeInstanceConfig with dir keyfile must fail")
	}
	// ensureKeyFile reuse existing keyfile
	reuseState := t.TempDir()
	if err := ensureKeyFile(reuseState); err != nil {
		t.Fatal(err)
	}
	firstKF, _ := os.ReadFile(filepath.Join(reuseState, "keyfile"))
	if err := ensureKeyFile(reuseState); err != nil {
		t.Fatal(err)
	}
	secondKF, _ := os.ReadFile(filepath.Join(reuseState, "keyfile"))
	if !slices.Equal(firstKF, secondKF) {
		t.Error("ensureKeyFile overwrote existing keyfile")
	}
	// saveAdminPassword failure on DataDir
	badSaveData := filepath.Join(t.TempDir(), "badsave")
	_ = os.MkdirAll(filepath.Join(badSaveData, adminPasswordFile, "sub"), 0o755)
	if err := saveAdminPassword(t.TempDir(), badSaveData, "pw"); err == nil {
		t.Error("saveAdminPassword with dir target in DataDir must fail")
	}

	// PrepareStart / StartUpgraded writeInstanceConfig failure, readTailLog empty file
	if _, err := zero.PrepareStart(ctx, &pb.InstanceRequest{Instance: &pb.InstanceSpec{DataDir: fData, StateDir: t.TempDir(), Ports: inst.Ports}}); status.Code(err) != codes.Internal {
		t.Errorf("PrepareStart(bad DataDir) = %v", status.Code(err))
	}
	if _, err := zero.StartUpgraded(ctx, &pb.StartUpgradedRequest{Instance: &pb.InstanceSpec{DataDir: fData, StateDir: t.TempDir(), Ports: inst.Ports}}); status.Code(err) != codes.Internal {
		t.Errorf("StartUpgraded(bad DataDir) = %v", status.Code(err))
	}
	emptyLogInst := &pb.InstanceSpec{StateDir: t.TempDir()}
	_ = os.MkdirAll(filepath.Join(emptyLogInst.StateDir, "log"), 0o755)
	_ = os.WriteFile(filepath.Join(emptyLogInst.StateDir, "log", "mongod.log"), nil, 0o600)
	if txt, err := zero.readTailLog(emptyLogInst, 10); err != nil || txt != "" {
		t.Errorf("readTailLog(empty) = %q, %v", txt, err)
	}

	// writeBSONDoc marshal error & StreamArchiveFile empty file
	if err := writeBSONDoc(io.Discard, make(chan int)); err == nil {
		t.Error("writeBSONDoc(chan) must fail")
	}
	emptyArch := filepath.Join(t.TempDir(), "empty.archive")
	_ = os.WriteFile(emptyArch, nil, 0o600)
	if _, err := ReadArchiveFile(emptyArch); err == nil {
		t.Error("ReadArchiveFile(empty) must fail")
	}

	// hasMongoCode with mongo.ServerError (WriteException)
	wex := mongo.WriteException{WriteErrors: []mongo.WriteError{{Code: 11000, Message: "dup"}}}
	if !hasMongoCode(wex, 11000) || hasMongoCode(wex, 999) {
		t.Error("hasMongoCode(WriteException) mismatch")
	}

	// readFileBounded truncation tail offset (size > limit) and StreamArchiveFile 1-byte file
	bigLog := filepath.Join(t.TempDir(), "big.log")
	_ = os.WriteFile(bigLog, []byte("0123456789abcdef"), 0o600)
	tailBytes, err := readFileBounded(bigLog, 6)
	if err != nil || string(tailBytes) != "abcdef" {
		t.Errorf("readFileBounded(limit=6) = %q, %v", tailBytes, err)
	}
	oneByteArch := filepath.Join(t.TempDir(), "one.archive")
	_ = os.WriteFile(oneByteArch, []byte{0x01}, 0o600)
	if _, err := ReadArchiveFile(oneByteArch); err == nil {
		t.Error("1-byte archive must fail")
	}

	// checkMongoUpgradePath pre-release in toVersion & negative/non-numeric SupportsMongoDBVersion
	if err := checkMongoUpgradePath("8.0.1", "8.0.2-rc0"); err == nil {
		t.Error("pre-release toVersion must fail")
	}
	for _, badVer := range []string{"8.0.-1", "8.0.abc"} {
		if SupportsMongoDBVersion(badVer) {
			t.Errorf("SupportsMongoDBVersion(%q) must be false", badVer)
		}
	}

	// PrepareClone failure in writeInstanceConfig and saveAdminPassword
	iCloneCfgFail, _ := testInstance(t)
	_ = os.MkdirAll(filepath.Join(iCloneCfgFail.StateDir, "mongod.conf", "sub"), 0o755)
	if _, err := (&module{client: &fakeClient{}, proc: &fakeProc{}, pollInterval: time.Millisecond}).PrepareClone(ctx, &pb.InstanceRequest{Instance: iCloneCfgFail}); status.Code(err) != codes.Internal {
		t.Errorf("PrepareClone(bad conf target) = %v", status.Code(err))
	}
	iClonePWFail, _ := testInstance(t)
	_ = os.MkdirAll(filepath.Join(iClonePWFail.DataDir, adminPasswordFile, "sub"), 0o755)
	if _, err := (&module{client: &fakeClient{}, proc: &fakeProc{}, pollInterval: time.Millisecond}).PrepareClone(ctx, &pb.InstanceRequest{Instance: iClonePWFail}); status.Code(err) != codes.Internal {
		t.Errorf("PrepareClone(bad admin.pw target) = %v", status.Code(err))
	}
	// runTransient writeAtomicMode failure (mongod.init.conf is dir) & ensureInstanceDirs failure
	iInitConfDir, _ := testInstance(t)
	_ = os.MkdirAll(filepath.Join(iInitConfDir.StateDir, "mongod.init.conf", "sub"), 0o755)
	if err := zero.runTransient(ctx, iInitConfDir, configMode{standalone: true, authDisabled: true}, "", "", nil); err == nil {
		t.Error("runTransient with dir mongod.init.conf must fail")
	}
	if err := zero.runTransient(ctx, &pb.InstanceSpec{DataDir: fData, StateDir: t.TempDir()}, configMode{standalone: true, authDisabled: true}, "", "", nil); err == nil {
		t.Error("runTransient with file DataDir must fail")
	}
	badRunKeyState := t.TempDir()
	_ = os.MkdirAll(filepath.Join(badRunKeyState, "keyfile", "sub"), 0o755)
	if err := zero.runTransient(ctx, &pb.InstanceSpec{DataDir: t.TempDir(), StateDir: badRunKeyState}, configMode{}, "", "", nil); err == nil {
		t.Error("runTransient with dir keyfile must fail")
	}
	badLogState := t.TempDir()
	_ = os.WriteFile(filepath.Join(badLogState, "log"), []byte("not a dir"), 0o600)
	if err := zero.ensureInstanceDirs(&pb.InstanceSpec{DataDir: t.TempDir(), StateDir: badLogState}); err == nil {
		t.Error("ensureInstanceDirs with file log path must fail")
	}

	// runTransient: start error, ping timeout -> forceKill, non-zero exit without clean log
	if err := (&module{client: &fakeClient{}, proc: &fakeProc{startErr: errors.New("exec fail")}}).runTransient(ctx, inst, configMode{standalone: true, authDisabled: true}, "", "", nil); err == nil {
		t.Error("runTransient startErr must fail")
	}
	bp := &blockingProcRunner{}
	mTimeout := &module{client: &fakeClient{pingErr: errors.New("not ready")}, proc: bp, transientTimeout: 15 * time.Millisecond, pollInterval: 2 * time.Millisecond}
	if err := mTimeout.runTransient(ctx, inst, configMode{standalone: true, authDisabled: true}, "", "", nil); err == nil || !bp.last.killed.Load() {
		t.Errorf("runTransient timeout = %v, killed=%v", err, bp.last != nil && bp.last.killed.Load())
	}
	_ = os.Remove(filepath.Join(inst.StateDir, "log", "mongod.log"))
	mBadExit := &module{client: &fakeClient{}, proc: &fakeProc{waitErr: errors.New("exit 2")}, pollInterval: time.Millisecond}
	if err := mBadExit.runTransient(ctx, inst, configMode{standalone: true, authDisabled: true}, "", "", func(_ context.Context, base mongoTarget) (mongoTarget, error) {
		return base, nil
	}); err == nil || !strings.Contains(err.Error(), "transient mongod exit") {
		t.Errorf("runTransient unclean exit = %v", err)
	}
}

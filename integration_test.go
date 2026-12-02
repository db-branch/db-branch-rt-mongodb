//go:build integration

package main

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	goplugin "github.com/hashicorp/go-plugin"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
	"github.com/db-branch/db-branch/pkg/ext/runtimeplugin"
)

func TestRealMongoDB_ライフサイクルと分岐隔離とDumpLoadとアップグレードを検証する(t *testing.T) {
	mongodBin := os.Getenv("DBB_MONGO_BINARY")
	if mongodBin == "" {
		t.Skip("set DBB_MONGO_BINARY=/path/to/mongod to run real mongod integration test")
	}
	modBin := ensureModuleBinary(t)
	rt, stopMod := dialModulePlugin(t, modBin)
	defer stopMod()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	// Use a short base directory so UNIX domain socket paths stay well under Linux's 107-byte sun_path limit.
	root, err := os.MkdirTemp("", "dbbm-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	rtRoot := filepath.Join(root, "runtimes", "mongodb")
	rt8038 := linkRuntimeDir(t, rtRoot, "8.0.38", mongodBin)

	desc, err := rt.Describe(ctx, &pb.DescribeRequest{})
	if err != nil {
		t.Fatalf("Describe: %v", err)
	}
	if desc.Engine != "mongodb" || desc.RunAsUser != "db-branch-rt-mongodb" || !desc.Capabilities.Checkpoints || !desc.Capabilities.SourceDump {
		t.Fatalf("unexpected Describe: %+v", desc)
	}
	if _, err := rt.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: rt8038}); err != nil {
		t.Fatalf("PrepareRuntime: %v", err)
	}

	baseInst := newIntegrationInstance(t, root, "base-main", "8.0.38", rt8038)
	testBaseLifecycleAndTransactions(t, ctx, rt, baseInst)
	testCrashDetection(t, ctx, rt, root, rt8038)
	testCloneIsolation(t, ctx, rt, root, rt8038, baseInst)
	testStandaloneBaseAndClone(t, ctx, rt, root, rt8038, mongodBin)
	testDumpAndLoadReplacement(t, ctx, rt, root, rt8038, baseInst)

	if fromBin := os.Getenv("DBB_MONGO_BINARY_UPGRADE_FROM"); fromBin != "" {
		testMinorUpgrade(t, ctx, rt, root, rtRoot, fromBin, rt8038)
	} else {
		t.Log("DBB_MONGO_BINARY_UPGRADE_FROM not set; skipping 8.0.37 -> 8.0.38 real binary upgrade subcheck")
	}
	if bin70 := os.Getenv("DBB_MONGO_BINARY_70"); bin70 != "" {
		testLegacy70CreateAndConnect(t, ctx, rt, root, rtRoot, bin70)
	} else {
		t.Log("DBB_MONGO_BINARY_70 not set; skipping 7.0.48 real binary subcheck")
	}
}

func ensureModuleBinary(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("DBB_MONGO_MODULE"); p != "" {
		return p
	}
	out := filepath.Join(t.TempDir(), "db-branch-rt-mongodb")
	cmd := exec.Command("go", "build", "-o", out, ".")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build module: %v\n%s", err, b)
	}
	return out
}

func dialModulePlugin(t *testing.T, modBin string) (pb.RuntimeClient, func()) {
	t.Helper()
	client := goplugin.NewClient(&goplugin.ClientConfig{
		HandshakeConfig:  runtimeplugin.Handshake,
		Plugins:          goplugin.PluginSet{runtimeplugin.Name: &runtimeplugin.Plugin{}},
		Cmd:              exec.Command(modBin),
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
	})
	rpcClient, err := client.Client()
	if err != nil {
		client.Kill()
		t.Fatalf("plugin Client(): %v", err)
	}
	raw, err := rpcClient.Dispense(runtimeplugin.Name)
	if err != nil {
		client.Kill()
		t.Fatalf("plugin Dispense: %v", err)
	}
	return pb.NewRuntimeClient(raw.(grpc.ClientConnInterface)), client.Kill
}

func linkRuntimeDir(t *testing.T, rtRoot, version, mongodBin string) string {
	t.Helper()
	binDir := filepath.Join(rtRoot, version, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(binDir, "mongod")
	_ = os.Remove(dst)
	if err := os.Symlink(mongodBin, dst); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(rtRoot, version)
}

func newIntegrationInstance(t *testing.T, root, id, version, rtDir string) *pb.InstanceSpec {
	t.Helper()
	port, err := pickFreePort()
	if err != nil {
		t.Fatal(err)
	}
	inst := &pb.InstanceSpec{
		Id:         id,
		Engine:     "mongodb",
		Version:    version,
		RuntimeDir: rtDir,
		DataDir:    filepath.Join(root, "instances", id, "data"),
		StateDir:   filepath.Join(root, "instances", id, "state"),
		RunDir:     filepath.Join(root, "instances", id, "run"),
		Bind:       "127.0.0.1",
		Ports:      map[string]int32{"mongodb": int32(port)},
		Limits:     &pb.ResourceLimits{MemoryMb: 256},
	}
	for _, dir := range []string{inst.DataDir, inst.StateDir, inst.RunDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return inst
}

type trackedProc struct {
	proc   runningProc
	done   chan struct{}
	err    error
	killMu sync.Mutex
}

func startTrackedProc(t *testing.T, ctx context.Context, bin string, args ...string) *trackedProc {
	t.Helper()
	proc, err := (execProcessRunner{}).Start(ctx, bin, args...)
	if err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	tp := &trackedProc{proc: proc, done: make(chan struct{})}
	go func() {
		tp.err = proc.Wait()
		close(tp.done)
	}()
	t.Cleanup(func() { tp.KillAndWait() })
	return tp
}

func (tp *trackedProc) Wait() error {
	<-tp.done
	return tp.err
}

func (tp *trackedProc) Kill() error {
	tp.killMu.Lock()
	defer tp.killMu.Unlock()
	select {
	case <-tp.done:
		return nil
	default:
		return tp.proc.Kill()
	}
}

func (tp *trackedProc) KillAndWait() {
	_ = tp.Kill()
	<-tp.done
}

func startInstance(t *testing.T, ctx context.Context, rt pb.RuntimeClient, inst *pb.InstanceSpec, upgrade bool) *trackedProc {
	t.Helper()
	var plan *pb.LaunchPlan
	if upgrade {
		resp, err := rt.StartUpgraded(ctx, &pb.StartUpgradedRequest{Instance: inst})
		if err != nil {
			t.Fatalf("StartUpgraded(%s): %v", inst.Id, err)
		}
		plan = resp.Plan
	} else {
		var err error
		plan, err = rt.PrepareStart(ctx, &pb.InstanceRequest{Instance: inst})
		if err != nil {
			t.Fatalf("PrepareStart(%s): %v", inst.Id, err)
		}
	}
	tp := startTrackedProc(t, ctx, plan.Command, plan.Args...)
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-tp.done:
			tail, _ := rt.TailLog(ctx, &pb.TailLogRequest{Instance: inst, Lines: 40})
			t.Fatalf("mongod(%s) exited during startup (%v); log:\n%s", inst.Id, tp.err, tail.GetText())
		default:
		}
		h, herr := rt.Health(ctx, &pb.InstanceRequest{Instance: inst})
		if herr == nil && h.State == pb.HealthState_HEALTH_STATE_READY {
			return tp
		}
		time.Sleep(150 * time.Millisecond)
	}
	tp.KillAndWait()
	tail, _ := rt.TailLog(ctx, &pb.TailLogRequest{Instance: inst, Lines: 40})
	t.Fatalf("mongod(%s) failed health check; log:\n%s", inst.Id, tail.GetText())
	return nil
}

func stopInstance(t *testing.T, ctx context.Context, rt pb.RuntimeClient, inst *pb.InstanceSpec, tp *trackedProc) {
	t.Helper()
	if _, err := rt.Quiesce(ctx, &pb.QuiesceRequest{Instance: inst}); err != nil {
		t.Fatalf("Quiesce(%s): %v", inst.Id, err)
	}
	if err := tp.Wait(); err != nil {
		t.Logf("proc.Wait(%s): %v", inst.Id, err)
	}
}

func dialMongoURI(t *testing.T, ctx context.Context, dsn string) (*mongo.Client, func()) {
	t.Helper()
	cli, err := mongo.Connect(options.Client().ApplyURI(dsn))
	if err != nil {
		t.Fatalf("mongo.Connect: %v", err)
	}
	if err := cli.Ping(ctx, nil); err != nil {
		_ = cli.Disconnect(ctx)
		t.Fatalf("mongo.Ping: %v", err)
	}
	return cli, func() { _ = cli.Disconnect(context.Background()) }
}

func testBaseLifecycleAndTransactions(t *testing.T, ctx context.Context, rt pb.RuntimeClient, base *pb.InstanceSpec) {
	t.Helper()
	if _, err := rt.Initialize(ctx, &pb.InstanceRequest{Instance: base}); err != nil {
		t.Fatalf("Initialize(base): %v", err)
	}
	// Match conformance order: CreateUser while instance is still stopped.
	if _, err := rt.CreateUser(ctx, &pb.CreateUserRequest{Instance: base, User: "base_user", Password: "BaseUserPw!123"}); err != nil {
		t.Fatalf("CreateUser(stopped base): %v", err)
	}
	proc := startInstance(t, ctx, rt, base, false)

	dsnResp, err := rt.FormatDSN(ctx, &pb.FormatDSNRequest{
		Instance: base, Host: "127.0.0.1", User: "base_user", Password: "BaseUserPw!123",
	})
	if err != nil {
		t.Fatalf("FormatDSN: %v", err)
	}
	cli, disconnect := dialMongoURI(t, ctx, dsnResp.Dsn)
	defer disconnect()

	// Non-admin check: createUser on admin DB must be refused.
	if err := cli.Database("admin").RunCommand(ctx, bson.D{
		{Key: "createUser", Value: "rogue"}, {Key: "pwd", Value: "x"}, {Key: "roles", Value: bson.A{"root"}},
	}).Err(); err == nil {
		t.Fatal("branch non-admin user must not be allowed to create admin users")
	}

	// Single-node replica set must support multi-document transactions.
	sess, err := cli.StartSession()
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	_, err = sess.WithTransaction(ctx, func(sc context.Context) (any, error) {
		if _, err := cli.Database("shop").Collection("orders").InsertOne(sc, bson.D{
			{Key: "_id", Value: int32(1)}, {Key: "sku", Value: "A-100"}, {Key: "status", Value: "paid"},
		}); err != nil {
			return nil, err
		}
		return cli.Database("shop").Collection("audit").InsertOne(sc, bson.D{{Key: "order_id", Value: int32(1)}})
	})
	sess.EndSession(ctx)
	if err != nil {
		t.Fatalf("replica set transaction failed: %v", err)
	}

	// Create unique index + view to verify archive round-trip later.
	if err := cli.Database("shop").RunCommand(ctx, bson.D{
		{Key: "createIndexes", Value: "orders"},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}}, {Key: "name", Value: "sku_1"}, {Key: "unique", Value: true}}}},
	}).Err(); err != nil {
		t.Fatalf("createIndexes: %v", err)
	}
	if err := cli.Database("shop").RunCommand(ctx, bson.D{
		{Key: "create", Value: "paid_orders"},
		{Key: "viewOn", Value: "orders"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{{Key: "status", Value: "paid"}}}}}},
	}).Err(); err != nil {
		t.Fatalf("create view: %v", err)
	}

	// Live snapshot freeze / unfreeze + verify writes resume afterwards.
	tok, err := rt.PreFreeze(ctx, &pb.InstanceRequest{Instance: base})
	if err != nil {
		t.Fatalf("PreFreeze: %v", err)
	}
	if _, err := rt.PostFreeze(ctx, &pb.PostFreezeRequest{Instance: base, Token: tok}); err != nil {
		t.Fatalf("PostFreeze: %v", err)
	}
	if _, err := cli.Database("shop").Collection("orders").InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(2)}, {Key: "sku", Value: "B-200"}, {Key: "status", Value: "open"},
	}); err != nil {
		t.Fatalf("write after PostFreeze: %v", err)
	}
	// Seed an unrelated database to verify DumpSource DB selection filters accurately.
	if _, err := cli.Database("other").Collection("items").InsertOne(ctx, bson.D{{Key: "k", Value: "excluded"}}); err != nil {
		t.Fatalf("seed other db: %v", err)
	}

	disconnect()
	stopInstance(t, ctx, rt, base, proc)
	if _, err := rt.VerifyCleanShutdown(ctx, &pb.InstanceRequest{Instance: base}); err != nil {
		t.Fatalf("VerifyCleanShutdown(base after stop): %v", err)
	}
}

func testCrashDetection(t *testing.T, ctx context.Context, rt pb.RuntimeClient, root, rtDir string) {
	t.Helper()
	crashInst := newIntegrationInstance(t, root, "crash-test", "8.0.38", rtDir)
	if _, err := rt.Initialize(ctx, &pb.InstanceRequest{Instance: crashInst}); err != nil {
		t.Fatalf("Initialize(crash-test): %v", err)
	}
	proc := startInstance(t, ctx, rt, crashInst, false)
	if err := proc.Kill(); err != nil {
		t.Fatalf("Kill(crash-test): %v", err)
	}
	_ = proc.Wait()
	_, err := rt.VerifyCleanShutdown(ctx, &pb.InstanceRequest{Instance: crashInst})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("VerifyCleanShutdown after SIGKILL = %v, want FailedPrecondition", err)
	}
}

func testCloneIsolation(t *testing.T, ctx context.Context, rt pb.RuntimeClient, root, rtDir string, base *pb.InstanceSpec) {
	t.Helper()
	clone := newIntegrationInstance(t, root, "branch-1", "8.0.38", rtDir)
	copyDir(t, base.DataDir, clone.DataDir)

	if _, err := rt.PrepareClone(ctx, &pb.InstanceRequest{Instance: clone}); err != nil {
		t.Fatalf("PrepareClone: %v", err)
	}
	if _, err := rt.CreateUser(ctx, &pb.CreateUserRequest{Instance: clone, User: "branch_user", Password: "BranchPw!456"}); err != nil {
		t.Fatalf("CreateUser(clone): %v", err)
	}
	proc := startInstance(t, ctx, rt, clone, false)
	defer func() {
		stopInstance(t, ctx, rt, clone, proc)
		if _, err := rt.VerifyCleanShutdown(ctx, &pb.InstanceRequest{Instance: clone}); err != nil {
			t.Fatalf("VerifyCleanShutdown(clone): %v", err)
		}
	}()

	dsn, err := rt.FormatDSN(ctx, &pb.FormatDSNRequest{
		Instance: clone, Host: "127.0.0.1", User: "branch_user", Password: "BranchPw!456",
	})
	if err != nil {
		t.Fatal(err)
	}
	cli, disconnect := dialMongoURI(t, ctx, dsn.Dsn)
	defer disconnect()

	var hello bson.M
	if err := cli.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatal(err)
	}
	if setName, _ := hello["setName"].(string); setName != "rs-branch-1" {
		t.Fatalf("clone replSet setName = %q, want rs-branch-1", setName)
	}
	// Inherited base_user must be dropped on the clone (specifically reject with auth error).
	oldDSN, _ := rt.FormatDSN(ctx, &pb.FormatDSNRequest{
		Instance: clone, Host: "127.0.0.1", User: "base_user", Password: "BaseUserPw!123",
	})
	oldCli, _ := mongo.Connect(options.Client().ApplyURI(oldDSN.Dsn))
	if oldCli != nil {
		err := oldCli.Ping(ctx, nil)
		_ = oldCli.Disconnect(ctx)
		if err == nil || (!hasMongoCode(err, 18) && !strings.Contains(strings.ToLower(err.Error()), "auth")) {
			t.Fatalf("inherited base_user must fail auth on clone, got: %v", err)
		}
	}
	// Clone branch_user must also be non-admin (refused createUser on admin).
	if err := cli.Database("admin").RunCommand(ctx, bson.D{
		{Key: "createUser", Value: "rogue2"}, {Key: "pwd", Value: "x"}, {Key: "roles", Value: bson.A{"root"}},
	}).Err(); err == nil {
		t.Fatal("clone non-admin user must not be allowed to create admin users")
	}

	if _, err := cli.Database("shop").Collection("orders").InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(99)}, {Key: "sku", Value: "CLONE-99"}, {Key: "status", Value: "paid"},
	}); err != nil {
		t.Fatalf("insert on clone: %v", err)
	}
	cnt, err := cli.Database("shop").Collection("orders").CountDocuments(ctx, bson.D{})
	if err != nil || cnt != 3 {
		t.Fatalf("clone orders count = %d, err=%v (want 3)", cnt, err)
	}
}

func testStandaloneBaseAndClone(t *testing.T, ctx context.Context, rt pb.RuntimeClient, root, rtDir, mongodBin string) {
	t.Helper()
	srcData := filepath.Join(root, "standalone-src-data")
	srcLog := filepath.Join(root, "standalone-src.log")
	if err := os.MkdirAll(srcData, 0o755); err != nil {
		t.Fatal(err)
	}
	port, err := pickFreePort()
	if err != nil {
		t.Fatal(err)
	}
	proc := startTrackedProc(t, ctx, mongodBin,
		"--dbpath", srcData, "--port", fmt.Sprintf("%d", port), "--bind_ip", "127.0.0.1", "--logpath", srcLog)
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true", port)
	cli, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		proc.KillAndWait()
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		if cli.Ping(ctx, nil) == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, err := cli.Database("legacy").Collection("items").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(7)}, {Key: "name", Value: "standalone"}}); err != nil {
		proc.KillAndWait()
		t.Fatalf("seed standalone: %v", err)
	}
	_ = cli.Database("admin").RunCommand(ctx, bson.D{{Key: "shutdown", Value: 1}})
	_ = cli.Disconnect(ctx)
	_ = proc.Wait()

	saClone := newIntegrationInstance(t, root, "sa-branch", "8.0.38", rtDir)
	copyDir(t, srcData, saClone.DataDir)
	if _, err := rt.PrepareClone(ctx, &pb.InstanceRequest{Instance: saClone}); err != nil {
		t.Fatalf("PrepareClone(standalone): %v", err)
	}
	if _, err := rt.CreateUser(ctx, &pb.CreateUserRequest{Instance: saClone, User: "sa_user", Password: "StandalonePw!789"}); err != nil {
		t.Fatalf("CreateUser(standalone): %v", err)
	}
	if _, err := os.Stat(filepath.Join(saClone.DataDir, standaloneMarker)); err != nil {
		t.Fatalf("standalone marker missing: %v", err)
	}
	saProc := startInstance(t, ctx, rt, saClone, false)
	defer stopInstance(t, ctx, rt, saClone, saProc)

	dsn, _ := rt.FormatDSN(ctx, &pb.FormatDSNRequest{
		Instance: saClone, Host: "127.0.0.1", User: "sa_user", Password: "StandalonePw!789",
	})
	saCli, disconnect := dialMongoURI(t, ctx, dsn.Dsn)
	defer disconnect()
	var hello bson.M
	if err := saCli.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatal(err)
	}
	if _, hasSet := hello["setName"]; hasSet {
		t.Fatalf("standalone clone unexpectedly has setName: %+v", hello)
	}
	cnt, err := saCli.Database("legacy").Collection("items").CountDocuments(ctx, bson.D{{Key: "name", Value: "standalone"}})
	if err != nil || cnt != 1 {
		t.Fatalf("standalone clone items count = %d, err=%v", cnt, err)
	}
}

func testDumpAndLoadReplacement(t *testing.T, ctx context.Context, rt pb.RuntimeClient, root, rtDir string, base *pb.InstanceSpec) {
	t.Helper()
	srcProc := startInstance(t, ctx, rt, base, false)
	admResp, err := rt.AdminAccess(ctx, &pb.InstanceRequest{Instance: base})
	if err != nil {
		t.Fatal(err)
	}
	admPW := loadAdminPassword(base.StateDir, base.DataDir)
	dumpPath := filepath.Join(root, "shop.archive.gz")
	if _, err := rt.DumpSource(ctx, &pb.DumpSourceRequest{
		Source: &pb.RefreshSource{
			Host:      admResp.Host,
			Port:      admResp.Port,
			User:      admResp.User,
			Password:  admPW,
			Databases: []string{"shop"},
		},
		OutPath: dumpPath,
	}); err != nil {
		_ = srcProc.Kill()
		t.Fatalf("DumpSource: %v", err)
	}
	stopInstance(t, ctx, rt, base, srcProc)

	target := newIntegrationInstance(t, root, "load-target", "8.0.38", rtDir)
	if _, err := rt.Initialize(ctx, &pb.InstanceRequest{Instance: target}); err != nil {
		t.Fatal(err)
	}
	tProc := startInstance(t, ctx, rt, target, false)
	defer stopInstance(t, ctx, rt, target, tProc)

	if _, err := rt.Load(ctx, &pb.LoadRequest{Instance: target, DumpPath: dumpPath}); err != nil {
		t.Fatalf("Load #1: %v", err)
	}
	tAdm, _ := rt.AdminAccess(ctx, &pb.InstanceRequest{Instance: target})
	tPW := loadAdminPassword(target.StateDir, target.DataDir)
	tURI := fmt.Sprintf("mongodb://%s:%s@%s:%d/admin?authSource=admin&directConnection=true",
		url.QueryEscape(tAdm.User), url.QueryEscape(tPW), tAdm.Host, tAdm.Port)
	cli, disconnect := dialMongoURI(t, ctx, tURI)
	defer disconnect()

	if cnt, err := cli.Database("other").Collection("items").CountDocuments(ctx, bson.D{}); err != nil || cnt != 0 {
		t.Fatalf("unselected DB other.items should not be dumped/loaded, got cnt=%d err=%v", cnt, err)
	}
	assertShopRestored := func(label string) {
		t.Helper()
		if cnt, err := cli.Database("shop").Collection("orders").CountDocuments(ctx, bson.D{}); err != nil || cnt != 2 {
			t.Fatalf("%s orders count = %d, err=%v (want 2)", label, cnt, err)
		}
		if viewCnt, err := cli.Database("shop").Collection("paid_orders").CountDocuments(ctx, bson.D{}); err != nil || viewCnt != 1 {
			t.Fatalf("%s view paid_orders count = %d, err=%v", label, viewCnt, err)
		}
		idxs, err := cli.Database("shop").Collection("orders").Indexes().ListSpecifications(ctx)
		if err != nil || !slices.ContainsFunc(idxs, func(s mongo.IndexSpecification) bool { return s.Name == "sku_1" && s.Unique != nil && *s.Unique }) {
			t.Fatalf("%s unique index sku_1 missing: %+v, err=%v", label, idxs, err)
		}
	}
	assertShopRestored("Load #1")

	_, _ = cli.Database("shop").Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(999)}, {Key: "sku", Value: "EXTRA"}})
	if _, err := rt.Load(ctx, &pb.LoadRequest{Instance: target, DumpPath: dumpPath}); err != nil {
		t.Fatalf("Load #2: %v", err)
	}
	assertShopRestored("Load #2")
	if extraCnt, err := cli.Database("shop").Collection("orders").CountDocuments(ctx, bson.D{{Key: "_id", Value: int32(999)}}); err != nil || extraCnt != 0 {
		t.Fatalf("Load #2 did not wipe extra doc _id=999: cnt=%d err=%v", extraCnt, err)
	}
}

func testMinorUpgrade(t *testing.T, ctx context.Context, rt pb.RuntimeClient, root, rtRoot, fromBin, toRTDir string) {
	t.Helper()
	rt37 := linkRuntimeDir(t, rtRoot, "8.0.37", fromBin)
	if _, err := rt.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: rt37}); err != nil {
		t.Fatalf("PrepareRuntime(8.0.37): %v", err)
	}
	if _, err := rt.CheckUpgradePath(ctx, &pb.CheckUpgradePathRequest{FromVersion: "8.0.37", ToVersion: "8.0.38"}); err != nil {
		t.Fatalf("CheckUpgradePath(8.0.37->8.0.38): %v", err)
	}
	if _, err := rt.CheckUpgradePath(ctx, &pb.CheckUpgradePathRequest{FromVersion: "8.0.38", ToVersion: "8.0.37"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CheckUpgradePath downgrade code = %v, want FailedPrecondition", status.Code(err))
	}
	if _, err := rt.CheckUpgradePath(ctx, &pb.CheckUpgradePathRequest{FromVersion: "8.0.38", ToVersion: "9.0.8"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CheckUpgradePath major jump code = %v, want FailedPrecondition", status.Code(err))
	}

	inst := newIntegrationInstance(t, root, "upg-inst", "8.0.37", rt37)
	if _, err := rt.Initialize(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.CreateUser(ctx, &pb.CreateUserRequest{Instance: inst, User: "upg_user", Password: "UpgPw!123"}); err != nil {
		t.Fatal(err)
	}
	proc := startInstance(t, ctx, rt, inst, false)
	dsn, _ := rt.FormatDSN(ctx, &pb.FormatDSNRequest{Instance: inst, Host: "127.0.0.1", User: "upg_user", Password: "UpgPw!123"})
	cli, disconnect := dialMongoURI(t, ctx, dsn.Dsn)
	_, _ = cli.Database("app").Collection("k").InsertOne(ctx, bson.D{{Key: "_id", Value: "before"}})
	disconnect()

	plan, err := rt.CheckUpgrade(ctx, &pb.CheckUpgradeRequest{Instance: inst, ToVersion: "8.0.38"})
	if err != nil {
		_ = proc.Kill()
		t.Fatalf("CheckUpgrade: %v", err)
	}
	for _, f := range plan.Findings {
		if f.Level == "error" {
			_ = proc.Kill()
			t.Fatalf("unexpected upgrade error finding: %+v", f)
		}
	}
	stopInstance(t, ctx, rt, inst, proc)

	inst.Version = "8.0.38"
	inst.RuntimeDir = toRTDir
	procUp := startInstance(t, ctx, rt, inst, true)
	defer stopInstance(t, ctx, rt, inst, procUp)

	cli2, disconnect2 := dialMongoURI(t, ctx, dsn.Dsn)
	defer disconnect2()
	var bi bson.M
	if err := cli2.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&bi); err != nil {
		t.Fatal(err)
	}
	if bi["version"] != "8.0.38" {
		t.Fatalf("upgraded version = %v, want 8.0.38", bi["version"])
	}
	if cnt, err := cli2.Database("app").Collection("k").CountDocuments(ctx, bson.D{{Key: "_id", Value: "before"}}); err != nil || cnt != 1 {
		t.Fatalf("upgraded doc missing: cnt=%d err=%v", cnt, err)
	}
}

func testLegacy70CreateAndConnect(t *testing.T, ctx context.Context, rt pb.RuntimeClient, root, rtRoot, bin70 string) {
	t.Helper()
	rt70 := linkRuntimeDir(t, rtRoot, "7.0.48", bin70)
	if _, err := rt.PrepareRuntime(ctx, &pb.PrepareRuntimeRequest{StagingDir: rt70}); err != nil {
		t.Fatalf("PrepareRuntime(7.0.48): %v", err)
	}
	inst := newIntegrationInstance(t, root, "mongo70", "7.0.48", rt70)
	if _, err := rt.Initialize(ctx, &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.CreateUser(ctx, &pb.CreateUserRequest{Instance: inst, User: "u70", Password: "Legacy70Pw!123"}); err != nil {
		t.Fatal(err)
	}
	proc := startInstance(t, ctx, rt, inst, false)
	defer stopInstance(t, ctx, rt, inst, proc)

	dsn, _ := rt.FormatDSN(ctx, &pb.FormatDSNRequest{Instance: inst, Host: "127.0.0.1", User: "u70", Password: "Legacy70Pw!123"})
	cli, disconnect := dialMongoURI(t, ctx, dsn.Dsn)
	defer disconnect()
	if _, err := cli.Database("db70").Collection("c").InsertOne(ctx, bson.D{{Key: "ok", Value: true}}); err != nil {
		t.Fatalf("write on 7.0.48: %v", err)
	}
}

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	if err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode().Perm())
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	}); err != nil {
		t.Fatalf("copyDir %s -> %s: %v", src, dst, err)
	}
}

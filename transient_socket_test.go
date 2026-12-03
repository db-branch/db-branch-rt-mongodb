package main

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

// tcpBindIP matches a bindIp that lets other local users reach mongod over TCP.
var tcpBindIP = regexp.MustCompile(`bindIp: "[^"]*(127\.|0\.0\.0\.0|::|localhost)`)

func TestRenderConfig_ソケット指定の一時起動はTCPのbindIpを出さない(t *testing.T) {
	inst := &pb.InstanceSpec{Id: "b", DataDir: "/d", Bind: "0.0.0.0", Ports: map[string]int32{"mongodb": 40001}}
	cfg := renderMongoConfig(inst, "/s", configMode{standalone: true, authDisabled: true, bindLocalOnly: true, socketPath: "/run/x/.s1/m.sock"})
	if tcpBindIP.MatchString(cfg) {
		t.Fatalf("transient config must not bind TCP:\n%s", cfg)
	}
	if !strings.Contains(cfg, `bindIp: "/run/x/.s1/m.sock"`) {
		t.Errorf("bindIp must be the socket path only:\n%s", cfg)
	}
	if !strings.Contains(cfg, "filePermissions: 0700") {
		t.Errorf("socket file must be owner-only:\n%s", cfg)
	}
}

func TestRunTransient_全ての一時起動がTCPに出ずプライベートなソケットを使う(t *testing.T) {
	cases := map[string]configMode{
		"authDisabled(PrepareClone手順1)":   {standalone: true, authDisabled: true},
		"auth有効standalone(Initialize手順1)": {standalone: true},
	}
	for name, mode := range cases {
		t.Run(name, func(t *testing.T) {
			inst, _ := testInstance(t)
			_ = os.Chmod(inst.RunDir, 0o755) // core #148: RunDir is traversable by other users
			fc := &fakeClient{}
			fp := &fakeProc{}
			m := &module{client: fc, proc: fp, pollInterval: time.Millisecond}
			var sock string
			err := m.runTransient(context.Background(), inst, mode, "", "", func(_ context.Context, base mongoTarget) (mongoTarget, error) {
				sock = base.Socket
				if base.Host != "" || base.Port != 0 || sock == "" {
					t.Errorf("driver must connect over the UNIX socket only: %+v", base)
				}
				fi, err := os.Stat(filepath.Dir(sock))
				if err != nil {
					t.Fatalf("socket dir missing during run: %v", err)
				}
				// Attack shape: the directory holding the socket must not be enterable by another OS user.
				if fi.Mode().Perm()&0o077 != 0 {
					t.Errorf("socket dir mode = %v, must be 0700", fi.Mode().Perm())
				}
				return base, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(fp.confHistory) != 1 {
				t.Fatalf("configs = %d", len(fp.confHistory))
			}
			if tcpBindIP.MatchString(fp.confHistory[0]) {
				t.Errorf("transient mongod bound to TCP:\n%s", fp.confHistory[0])
			}
			if !strings.Contains(fp.confHistory[0], `bindIp: "`+sock+`"`) {
				t.Errorf("config must bind only %s:\n%s", sock, fp.confHistory[0])
			}
			if len(sock) > 104 {
				t.Errorf("socket path %d bytes exceeds sun_path", len(sock))
			}
			if fc.lastTarget.Socket != sock || fc.lastTarget.Host != "" {
				t.Errorf("ping/shutdown used TCP: %+v", fc.lastTarget)
			}
			if _, err := os.Stat(filepath.Dir(sock)); !os.IsNotExist(err) {
				t.Errorf("socket dir must be removed afterwards: %v", err)
			}
		})
	}
}

func TestRunTransient_長いRunDirでもsun_path上限内の非公開ディレクトリを使う(t *testing.T) {
	inst, _ := testInstance(t)
	inst.RunDir = filepath.Join(t.TempDir(), strings.Repeat("a", 90))
	if err := os.MkdirAll(inst.RunDir, 0o755); err != nil {
		t.Fatal(err)
	}
	m := &module{client: &fakeClient{}, proc: &fakeProc{}, pollInterval: time.Millisecond}
	err := m.runTransient(context.Background(), inst, configMode{standalone: true, authDisabled: true}, "", "", func(_ context.Context, base mongoTarget) (mongoTarget, error) {
		if len(base.Socket) > 104 {
			t.Errorf("socket path %d bytes", len(base.Socket))
		}
		if fi, err := os.Stat(filepath.Dir(base.Socket)); err != nil || fi.Mode().Perm()&0o077 != 0 {
			t.Errorf("dir = %v, %v", fi, err)
		}
		return base, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRunTransient_認証なしのレプリカセット起動はTCPに出さず拒否する(t *testing.T) {
	inst, _ := testInstance(t)
	fp := &fakeProc{}
	m := &module{client: &fakeClient{}, proc: fp, pollInterval: time.Millisecond}
	err := m.runTransient(context.Background(), inst, configMode{authDisabled: true, portOverride: 40001}, "", "", func(context.Context, mongoTarget) (mongoTarget, error) {
		return mongoTarget{}, nil
	})
	if err == nil || len(fp.argsHistory) != 0 {
		t.Fatalf("auth-less replica set transient must be refused: err=%v procs=%d", err, len(fp.argsHistory))
	}
}

func TestInitialize_ユーザー0人の間はソケットだけで待ち受けレプリカ初期化は管理者作成後に行う(t *testing.T) {
	inst, _ := testInstance(t)
	fc := &fakeClient{}
	fp := &fakeProc{}
	m := &module{client: fc, proc: fp, pollInterval: time.Millisecond}
	if _, err := m.Initialize(context.Background(), &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatal(err)
	}
	if len(fp.confHistory) != 2 {
		t.Fatalf("procs = %d", len(fp.confHistory))
	}
	// Stage 1 (no users yet, localhost exception open): no TCP.
	if tcpBindIP.MatchString(fp.confHistory[0]) {
		t.Errorf("stage 1 must not bind TCP:\n%s", fp.confHistory[0])
	}
	// Stage 2 initiates the replica set; TCP is needed but an admin already exists and auth is enforced.
	if !strings.Contains(fp.confHistory[1], "authorization: enabled") || !strings.Contains(fp.confHistory[1], `replSetName`) {
		t.Errorf("stage 2:\n%s", fp.confHistory[1])
	}
	if fc.initHost != "127.0.0.1:40001" {
		t.Errorf("replica member host must match the real start config: %q", fc.initHost)
	}
	if fc.initTarget.User != adminUser {
		t.Errorf("replSetInitiate must authenticate: %+v", fc.initTarget)
	}
}

func TestPrepareClone_認証なし手順1はソケットのみ(t *testing.T) {
	inst, _ := testInstance(t)
	fp := &fakeProc{}
	m := &module{client: &fakeClient{hasRS: true}, proc: fp, pollInterval: time.Millisecond}
	if _, err := m.PrepareClone(context.Background(), &pb.InstanceRequest{Instance: inst}); err != nil {
		t.Fatal(err)
	}
	if len(fp.confHistory) != 2 {
		t.Fatalf("procs = %d", len(fp.confHistory))
	}
	if !strings.Contains(fp.confHistory[0], "authorization: disabled") || tcpBindIP.MatchString(fp.confHistory[0]) {
		t.Errorf("authDisabled step must be socket-only:\n%s", fp.confHistory[0])
	}
	if !strings.Contains(fp.confHistory[1], "authorization: enabled") {
		t.Errorf("TCP step must enforce auth:\n%s", fp.confHistory[1])
	}
}

func TestTransientSocketDir_RunDirがなければStateDirそれもなければ一時ディレクトリを使う(t *testing.T) {
	root := shortTempDir(t)
	state := filepath.Join(root, "state")
	_ = os.MkdirAll(state, 0o750)
	dir, err := transientSocketDir(&pb.InstanceSpec{RunDir: filepath.Join(root, "missing"), StateDir: state})
	if err != nil || filepath.Dir(dir) != state {
		t.Fatalf("want a dir under StateDir, got %q, %v", dir, err)
	}
	_ = os.RemoveAll(dir)

	t.Setenv("TMPDIR", root)
	dir, err = transientSocketDir(&pb.InstanceSpec{RunDir: filepath.Join(root, "missing"), StateDir: filepath.Join(root, "missing2")})
	if err != nil || filepath.Dir(dir) != filepath.Clean(root) {
		t.Fatalf("want a dir under TMPDIR, got %q, %v", dir, err)
	}
	if fi, _ := os.Stat(dir); fi.Mode().Perm() != 0o700 {
		t.Errorf("mode = %v", fi.Mode().Perm())
	}
}

func TestTransientSocketDir_作れなければ失敗しTCPへフォールバックしない(t *testing.T) {
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "nope"))
	if _, err := transientSocketDir(&pb.InstanceSpec{}); err == nil {
		t.Fatal("must fail rather than fall back to TCP")
	}
	inst, _ := testInstance(t)
	inst.RunDir = ""
	inst.StateDir = filepath.Join(shortTempDir(t), "st")
	fp := &fakeProc{}
	m := &module{client: &fakeClient{}, proc: fp, pollInterval: time.Millisecond}
	// StateDir is usable, so this still starts (on a socket).
	if err := m.runTransient(context.Background(), inst, configMode{standalone: true, authDisabled: true}, "", "", func(_ context.Context, b mongoTarget) (mongoTarget, error) { return b, nil }); err != nil {
		t.Fatal(err)
	}
	// Nowhere to put the socket: no process is started.
	inst2, _ := testInstance(t)
	inst2.RunDir = ""
	longState := filepath.Join(t.TempDir(), strings.Repeat("s", 100))
	_ = os.MkdirAll(longState, 0o750)
	inst2.StateDir = longState
	fp2 := &fakeProc{}
	m2 := &module{client: &fakeClient{}, proc: fp2, pollInterval: time.Millisecond}
	if err := m2.runTransient(context.Background(), inst2, configMode{standalone: true, authDisabled: true}, "", "", func(_ context.Context, b mongoTarget) (mongoTarget, error) { return b, nil }); err == nil || len(fp2.argsHistory) != 0 {
		t.Fatalf("err=%v procs=%d", err, len(fp2.argsHistory))
	}
}

// shortTempDir returns a temp dir whose path is short enough to host a UNIX socket.
func shortTempDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "dbbt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	r, _ := filepath.EvalSymlinks(d)
	return r
}

func TestRunTransient_レプリカセット起動は認証必須でループバックの空きポートを使う(t *testing.T) {
	inst, _ := testInstance(t)
	fp := &fakeProc{}
	m := &module{client: &fakeClient{}, proc: fp, pollInterval: time.Millisecond}
	var got mongoTarget
	err := m.runTransient(context.Background(), inst, configMode{}, adminUser, "pw", func(_ context.Context, b mongoTarget) (mongoTarget, error) {
		got = b
		return b, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Host != "127.0.0.1" || got.Port == 0 || got.Socket != "" {
		t.Errorf("target = %+v", got)
	}
	cfg := fp.confHistory[0]
	if !strings.Contains(cfg, `bindIp: "127.0.0.1"`) || !strings.Contains(cfg, "authorization: enabled") || !strings.Contains(cfg, "enabled: false") {
		t.Errorf("replica-set transient config:\n%s", cfg)
	}
}

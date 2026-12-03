package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

const (
	engineName = "mongodb"
	osUser     = "db-branch-rt-mongodb"

	defaultTransientTimeout = 60 * time.Second
	defaultPollInterval     = 100 * time.Millisecond
)

type module struct {
	pb.UnimplementedRuntimeServer
	client           mongoClient
	proc             processRunner
	transientTimeout time.Duration
	pollInterval     time.Duration
}

func newModule() *module {
	return &module{
		client:           &DriverClient{},
		proc:             execProcessRunner{},
		transientTimeout: defaultTransientTimeout,
		pollInterval:     defaultPollInterval,
	}
}

func internal(err error) error { return status.Error(codes.Internal, err.Error()) }
func ok() (*pb.Empty, error)   { return &pb.Empty{}, nil }

func (m *module) getClient() mongoClient {
	if m.client != nil {
		return m.client
	}
	return &DriverClient{}
}

func (m *module) getProc() processRunner {
	if m.proc != nil {
		return m.proc
	}
	return execProcessRunner{}
}

func (m *module) getTransientTimeout() time.Duration {
	if m.transientTimeout > 0 {
		return m.transientTimeout
	}
	return defaultTransientTimeout
}

func (m *module) getPollInterval() time.Duration {
	if m.pollInterval > 0 {
		return m.pollInterval
	}
	return defaultPollInterval
}

func (m *module) Describe(context.Context, *pb.DescribeRequest) (*pb.EngineSpec, error) {
	return &pb.EngineSpec{
		Engine:         engineName,
		DisplayName:    "MongoDB",
		VersionPattern: `^[0-9]+\.[0-9]+(\.[0-9]+)*$`,
		RunAsUser:      osUser,
		ZfsProps:       map[string]string{"recordsize": "16K", "compression": "lz4"},
		Protocols:      []*pb.ProtocolPort{{Name: "mongodb", Primary: true}},
		Capabilities: &pb.Capabilities{
			Checkpoints: true,
			LiveFreeze:  true,
			Upgrade:     true,
			SourceDump:  true,
		},
	}, nil
}

func (m *module) Catalog(context.Context, *pb.CatalogRequest) (*pb.CatalogResponse, error) {
	return &pb.CatalogResponse{Entries: releases}, nil
}

func (m *module) PrepareRuntime(ctx context.Context, r *pb.PrepareRuntimeRequest) (*pb.Empty, error) {
	bin := mongoBinary(r.GetStagingDir())
	info, err := os.Stat(bin)
	if err != nil {
		return nil, internal(fmt.Errorf("mongodb runtime: missing bin/mongod: %w", err))
	}
	if !info.Mode().IsRegular() {
		return nil, internal(fmt.Errorf("mongodb runtime: %s is not a regular file", bin))
	}
	// db-branch extracts staging directories as root while the module runs as
	// db-branch-rt-mongodb, so skip chmod when the tarball binary is already 0755/rx.
	if info.Mode().Perm()&0o005 != 0o005 {
		if err := os.Chmod(bin, 0o755); err != nil {
			return nil, internal(err)
		}
	}
	mongos := filepath.Join(r.GetStagingDir(), "bin", "mongos")
	if mongosInfo, err := os.Stat(mongos); err == nil && mongosInfo.Mode().IsRegular() && mongosInfo.Mode().Perm()&0o005 != 0o005 {
		_ = os.Chmod(mongos, 0o755)
	}
	if out, err := exec.CommandContext(ctx, bin, "--version").CombinedOutput(); err != nil {
		return nil, internal(fmt.Errorf("%s does not run: %v: %.200s", bin, err, out))
	}
	return ok()
}

func (m *module) adminTarget(i *pb.InstanceSpec, pw string) mongoTarget {
	t := mongoTarget{
		Host:     "127.0.0.1",
		Port:     int(i.GetPorts()["mongodb"]),
		User:     adminUser,
		Password: pw,
	}
	if pw == "" {
		t.User = ""
	}
	return t
}

func (m *module) ensureInstanceDirs(i *pb.InstanceSpec) error {
	if i.GetDataDir() != "" {
		if err := os.MkdirAll(i.GetDataDir(), 0o700); err != nil {
			return err
		}
		if err := os.Chmod(i.GetDataDir(), 0o700); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(i.GetStateDir(), 0o750); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(i.GetStateDir(), "log"), 0o750); err != nil {
		return err
	}
	return nil
}

func (m *module) writeInstanceConfig(i *pb.InstanceSpec, mode configMode) (string, error) {
	if err := m.ensureInstanceDirs(i); err != nil {
		return "", err
	}
	if !mode.authDisabled {
		if err := ensureKeyFile(i.GetStateDir()); err != nil {
			return "", err
		}
	}
	cfgPath := filepath.Join(i.GetStateDir(), "mongod.conf")
	cfg := renderMongoConfig(i, i.GetStateDir(), mode)
	if err := writeAtomicMode(cfgPath, []byte(cfg), 0o640); err != nil {
		return "", err
	}
	return cfgPath, nil
}

func withCreds(t mongoTarget, user, pw string) mongoTarget {
	t.User, t.Password = user, pw
	return t
}

// transientSocketDir creates a private (0700) directory for the transient mongod's
// UNIX socket. It prefers the instance run directory (then the state directory) and
// falls back to the system temp directory when the socket path would exceed sun_path.
func transientSocketDir(i *pb.InstanceSpec) (string, error) {
	const sockName = "m.sock"
	const maxSockPath = 100
	for _, base := range []string{i.GetRunDir(), i.GetStateDir(), ""} {
		if base != "" {
			if _, err := os.Stat(base); err != nil {
				continue
			}
			if len(base)+len("/.s0123456789/")+len(sockName) > maxSockPath {
				continue
			}
		}
		dir, err := os.MkdirTemp(base, ".s")
		if err != nil {
			continue
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			_ = os.RemoveAll(dir)
			continue
		}
		return dir, nil
	}
	return "", errors.New("cannot create a private directory for the transient mongod socket")
}

// runTransient starts a short-lived mongod for setup work. A standalone start listens on a
// private UNIX socket only. A replica-set start needs TCP (replSetInitiate checks the
// member host), so it is refused unless authentication is enforced; callers create the
// admin user first over the socket.
func (m *module) runTransient(ctx context.Context, i *pb.InstanceSpec, mode configMode, pingUser, pingPW string, fn func(ctx context.Context, base mongoTarget) (stopTarget mongoTarget, err error)) error {
	if err := m.ensureInstanceDirs(i); err != nil {
		return err
	}
	replMode := !mode.standalone && !isStandaloneDataDir(i.GetDataDir())
	if replMode && mode.authDisabled {
		return errors.New("refusing to start a transient replica-set mongod on TCP without authentication")
	}
	if !mode.authDisabled {
		if err := ensureKeyFile(i.GetStateDir()); err != nil {
			return err
		}
	}
	var base mongoTarget
	if replMode {
		port := mode.portOverride
		if port == 0 {
			var err error
			port, err = pickFreePort()
			if err != nil {
				return err
			}
		}
		mode.portOverride = port
		mode.bindLocalOnly = true
		base = mongoTarget{Host: "127.0.0.1", Port: port}
	} else {
		dir, err := transientSocketDir(i)
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		mode.socketPath = filepath.Join(dir, "m.sock")
		base = mongoTarget{Socket: mode.socketPath}
	}

	initConf := filepath.Join(i.GetStateDir(), "mongod.init.conf")
	if err := writeAtomicMode(initConf, []byte(renderMongoConfig(i, i.GetStateDir(), mode)), 0o640); err != nil {
		return err
	}
	defer os.Remove(initConf)

	tctx, cancel := context.WithTimeout(ctx, m.getTransientTimeout())
	defer cancel()

	proc, err := m.getProc().Start(tctx, mongoBinary(i.GetRuntimeDir()), "--config", initConf)
	if err != nil {
		return fmt.Errorf("start transient mongod: %w", err)
	}
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- proc.Wait()
	}()

	killed := false
	forceKill := func() {
		if !killed {
			killed = true
			_ = proc.Kill()
			<-waitCh
		}
	}

	pingTarget := withCreds(base, pingUser, pingPW)
	for {
		if err := m.getClient().Ping(tctx, pingTarget); err == nil {
			break
		}
		select {
		case werr := <-waitCh:
			killed = true
			return fmt.Errorf("transient mongod exited before ready: %v (%s)", werr, m.tailLogText(i, 40))
		default:
		}
		if err := sleepCtx(tctx, m.getPollInterval()); err != nil {
			forceKill()
			return fmt.Errorf("transient mongod did not become ready: %w (%s)", err, m.tailLogText(i, 40))
		}
	}

	stopTarget, fnErr := fn(tctx, base)
	if fnErr != nil {
		forceKill()
		return fnErr
	}

	stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer stopCancel()
	if err := m.getClient().Shutdown(stopCtx, stopTarget); err != nil {
		forceKill()
		return fmt.Errorf("shutdown transient mongod: %w", err)
	}
	select {
	case werr := <-waitCh:
		if werr != nil {
			// Check log: mongod may return non-zero only on error.
			if verifyCleanShutdownLog(filepath.Join(i.GetStateDir(), "log", "mongod.log"), filepath.Join(i.GetDataDir(), "mongod.lock")) != nil {
				return fmt.Errorf("transient mongod exit: %w", werr)
			}
		}
		return nil
	case <-stopCtx.Done():
		forceKill()
		return fmt.Errorf("timed out waiting for transient mongod shutdown")
	}
}

func (m *module) Initialize(ctx context.Context, r *pb.InstanceRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	if i == nil || i.GetDataDir() == "" || i.GetStateDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "instance data_dir and state_dir are required")
	}
	pw, err := genRandomPassword()
	if err != nil {
		return nil, internal(err)
	}
	if err := saveAdminPassword(i.GetStateDir(), i.GetDataDir(), pw); err != nil {
		return nil, internal(err)
	}
	standalone := isStandaloneDataDir(i.GetDataDir())
	port := int(i.GetPorts()["mongodb"])
	if !standalone && port == 0 {
		return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
	}
	// Stage 1 creates the admin user. While no user exists MongoDB's localhost exception
	// lets any local client create the first user, so this start listens on a private
	// UNIX socket only.
	if err := m.runTransient(ctx, i, configMode{standalone: true}, "", "", func(ctx context.Context, base mongoTarget) (mongoTarget, error) {
		if err := m.getClient().EnsureAdmin(ctx, base, adminUser, pw); err != nil {
			return base, fmt.Errorf("create internal admin %s: %w", i.GetId(), err)
		}
		return withCreds(base, adminUser, pw), nil
	}); err != nil {
		return nil, internal(err)
	}
	// Stage 2 initiates the replica set. It needs TCP (the member host is 127.0.0.1:<port>,
	// the same as the regular start), but the admin exists and authorization is enforced.
	if !standalone {
		if err := m.runTransient(ctx, i, configMode{portOverride: port}, adminUser, pw, func(ctx context.Context, base mongoTarget) (mongoTarget, error) {
			t := withCreds(base, adminUser, pw)
			memberHost := net.JoinHostPort("127.0.0.1", strconv.Itoa(base.Port))
			if err := m.getClient().InitReplSet(ctx, t, replSetName(i), memberHost); err != nil {
				return t, fmt.Errorf("init replica set %s: %w", i.GetId(), err)
			}
			return t, nil
		}); err != nil {
			return nil, internal(err)
		}
	}
	if _, err := m.writeInstanceConfig(i, configMode{standalone: standalone}); err != nil {
		return nil, internal(err)
	}
	return ok()
}

func (m *module) PrepareClone(ctx context.Context, r *pb.InstanceRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	if i == nil || i.GetDataDir() == "" || i.GetStateDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "instance data_dir and state_dir are required")
	}
	for _, p := range []string{
		filepath.Join(i.GetDataDir(), "mongod.lock"),
		filepath.Join(i.GetDataDir(), standaloneMarker),
		filepath.Join(i.GetStateDir(), "log", "mongod.log"),
	} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, internal(err)
		}
	}

	// Step 1 runs standalone with authorization disabled on a private UNIX socket (no TCP) so we
	// can clear internal local.* collections (including local.system.* / oplog)
	// and rotate __db_branch_admin even when cloning externally populated data.
	var hasRS bool
	var newPW string
	if err := m.runTransient(ctx, i, configMode{standalone: true, authDisabled: true}, "", "", func(ctx context.Context, t mongoTarget) (mongoTarget, error) {
		var err error
		hasRS, err = m.getClient().HasLocalReplSet(ctx, t)
		if err != nil {
			return t, fmt.Errorf("inspect cloned replica set %s: %w", i.GetId(), err)
		}
		newPW, err = genRandomPassword()
		if err != nil {
			return t, err
		}
		if err := m.getClient().EnsureAdmin(ctx, t, adminUser, newPW); err != nil {
			return t, fmt.Errorf("rotate internal admin %s: %w", i.GetId(), err)
		}
		if err := saveAdminPassword(i.GetStateDir(), i.GetDataDir(), newPW); err != nil {
			return t, err
		}
		if err := m.getClient().DropNonAdminUsers(ctx, t, adminUser); err != nil {
			return t, fmt.Errorf("clear inherited branch users %s: %w", i.GetId(), err)
		}
		if hasRS {
			if err := m.getClient().DropLocal(ctx, t); err != nil {
				return t, fmt.Errorf("clear cloned local db %s: %w", i.GetId(), err)
			}
		} else {
			if err := writeAtomicMode(filepath.Join(i.GetDataDir(), standaloneMarker), []byte("standalone\n"), 0o600); err != nil {
				return t, err
			}
		}
		return t, nil
	}); err != nil {
		return nil, internal(err)
	}

	if hasRS {
		port := int(i.GetPorts()["mongodb"])
		if port == 0 {
			return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
		}
		if err := m.runTransient(ctx, i, configMode{portOverride: port}, adminUser, newPW, func(ctx context.Context, base mongoTarget) (mongoTarget, error) {
			t := withCreds(base, adminUser, newPW)
			memberHost := net.JoinHostPort("127.0.0.1", strconv.Itoa(base.Port))
			if err := m.getClient().InitReplSet(ctx, t, replSetName(i), memberHost); err != nil {
				return t, fmt.Errorf("reinit replica set %s: %w", i.GetId(), err)
			}
			return t, nil
		}); err != nil {
			return nil, internal(err)
		}
	}

	if _, err := m.writeInstanceConfig(i, configMode{standalone: !hasRS}); err != nil {
		return nil, internal(err)
	}
	return ok()
}

func (m *module) PrepareStart(_ context.Context, r *pb.InstanceRequest) (*pb.LaunchPlan, error) {
	i := r.GetInstance()
	if i == nil || i.GetPorts()["mongodb"] == 0 {
		return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
	}
	cfg, err := m.writeInstanceConfig(i, configMode{})
	if err != nil {
		return nil, internal(err)
	}
	return &pb.LaunchPlan{
		Command:        mongoBinary(i.GetRuntimeDir()),
		Args:           []string{"--config", cfg},
		ServiceType:    "simple",
		KillSignal:     "SIGTERM",
		KillMode:       "mixed",
		TimeoutStopSec: 120,
	}, nil
}

func (m *module) Health(ctx context.Context, r *pb.InstanceRequest) (*pb.HealthResponse, error) {
	i := r.GetInstance()
	hctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	pw := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	if err := m.getClient().Ping(hctx, m.adminTarget(i, pw)); err == nil {
		return &pb.HealthResponse{State: pb.HealthState_HEALTH_STATE_READY}, nil
	}
	return &pb.HealthResponse{State: pb.HealthState_HEALTH_STATE_STOPPED}, nil
}

func (m *module) Quiesce(ctx context.Context, r *pb.QuiesceRequest) (*pb.Empty, error) {
	if r.GetMode() == pb.StopMode_STOP_MODE_IMMEDIATE {
		return ok()
	}
	i := r.GetInstance()
	pw := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	if err := m.getClient().Shutdown(ctx, m.adminTarget(i, pw)); err != nil {
		return nil, internal(err)
	}
	return ok()
}

func (m *module) VerifyCleanShutdown(_ context.Context, r *pb.InstanceRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	logPath := filepath.Join(i.GetStateDir(), "log", "mongod.log")
	lockPath := filepath.Join(i.GetDataDir(), "mongod.lock")
	if err := verifyCleanShutdownLog(logPath, lockPath); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return ok()
}

func (m *module) RemoveInstance(_ context.Context, r *pb.InstanceRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	for _, f := range []string{"mongod.conf", "mongod.init.conf", "keyfile", "admin.pw"} {
		_ = os.Remove(filepath.Join(i.GetStateDir(), f))
	}
	_ = os.RemoveAll(filepath.Join(i.GetStateDir(), "log"))
	return ok()
}

func (m *module) CreateUser(ctx context.Context, r *pb.CreateUserRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	user := r.GetUser()
	pw := r.GetPassword()
	if err := validateMongoLogin(user, pw); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if user == adminUser {
		return nil, status.Error(codes.InvalidArgument, "mongodb cannot overwrite internal admin login")
	}

	adminPW := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	pctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	pingErr := m.getClient().Ping(pctx, m.adminTarget(i, adminPW))
	cancel()
	if pingErr == nil {
		if err := m.getClient().CreateUser(ctx, m.adminTarget(i, adminPW), user, pw); err != nil {
			return nil, internal(err)
		}
		return ok()
	}

	// Instance is currently stopped (e.g. db-branch-conformance CreateUser before Start).
	authDisabled := adminPW == ""
	pingUser := ""
	if !authDisabled {
		pingUser = adminUser
	}
	if err := m.runTransient(ctx, i, configMode{standalone: true, authDisabled: authDisabled}, pingUser, adminPW, func(ctx context.Context, base mongoTarget) (mongoTarget, error) {
		t := withCreds(base, pingUser, adminPW)
		if err := m.getClient().CreateUser(ctx, t, user, pw); err != nil {
			return t, err
		}
		return t, nil
	}); err != nil {
		return nil, internal(err)
	}
	return ok()
}

func (m *module) ExecAs(context.Context, *pb.ExecAsRequest) (*pb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "mongodb does not support SQL execution")
}

func (m *module) AdminAccess(_ context.Context, r *pb.InstanceRequest) (*pb.AdminAccessInfo, error) {
	i := r.GetInstance()
	port := i.GetPorts()["mongodb"]
	return &pb.AdminAccessInfo{
		Engine: engineName,
		Host:   "127.0.0.1",
		Port:   port,
		User:   adminUser,
		BinDir: filepath.Join(i.GetRuntimeDir(), "bin"),
		Endpoints: map[string]*pb.Endpoint{
			"mongodb": {Host: "127.0.0.1", Port: port},
		},
	}, nil
}

func (m *module) FormatDSN(_ context.Context, r *pb.FormatDSNRequest) (*pb.FormatDSNResponse, error) {
	port := int(r.GetInstance().GetPorts()["mongodb"])
	return &pb.FormatDSNResponse{
		Dsn: formatMongoDSN(r.GetHost(), port, r.GetUser(), r.GetPassword()),
	}, nil
}

func (m *module) Query(context.Context, *pb.QueryRequest) (*pb.QueryResponse, error) {
	return nil, status.Error(codes.Unimplemented, "mongodb does not support SQL queries")
}

func (m *module) readTailLog(i *pb.InstanceSpec, lines int) (string, error) {
	b, err := readFileBounded(filepath.Join(i.GetStateDir(), "log", "mongod.log"), logReadLimit)
	if err != nil {
		return "", err
	}
	if len(b) == 0 {
		return "", nil
	}
	all := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if lines > 0 && len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n") + "\n", nil
}

func (m *module) tailLogText(i *pb.InstanceSpec, lines int) string {
	text, err := m.readTailLog(i, lines)
	if err != nil {
		return ""
	}
	return text
}

func (m *module) TailLog(_ context.Context, r *pb.TailLogRequest) (*pb.TailLogResponse, error) {
	text, err := m.readTailLog(r.GetInstance(), int(r.GetLines()))
	if err != nil {
		return nil, internal(err)
	}
	return &pb.TailLogResponse{Text: text}, nil
}

func (m *module) PreFreeze(ctx context.Context, r *pb.InstanceRequest) (*pb.FreezeToken, error) {
	i := r.GetInstance()
	if i == nil || i.GetPorts()["mongodb"] == 0 {
		return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
	}
	pw := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	if err := m.getClient().FsyncLock(ctx, m.adminTarget(i, pw)); err != nil {
		return nil, internal(err)
	}
	return &pb.FreezeToken{
		Data: encodeFreezeToken(freezeState{
			Host:     "127.0.0.1",
			Port:     i.GetPorts()["mongodb"],
			RunDir:   i.GetRunDir(),
			StateDir: i.GetStateDir(),
			DataDir:  i.GetDataDir(),
			ID:       i.GetId(),
		}),
	}, nil
}

func (m *module) PostFreeze(ctx context.Context, r *pb.PostFreezeRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	if i == nil || i.GetPorts()["mongodb"] == 0 {
		if st, ok := decodeFreezeToken(r.GetToken().GetData()); ok && st.Port != 0 {
			i = &pb.InstanceSpec{
				Id:       st.ID,
				RunDir:   st.RunDir,
				StateDir: st.StateDir,
				DataDir:  st.DataDir,
				Ports:    map[string]int32{"mongodb": st.Port},
			}
		} else {
			return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
		}
	}
	pw := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	if err := m.getClient().FsyncUnlock(ctx, m.adminTarget(i, pw)); err != nil {
		return nil, internal(err)
	}
	return ok()
}

func (m *module) CheckUpgradePath(_ context.Context, r *pb.CheckUpgradePathRequest) (*pb.Empty, error) {
	if err := checkMongoUpgradePath(r.GetFromVersion(), r.GetToVersion()); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return ok()
}

func hasInstalledMongoBinary(ctx context.Context, currentRuntimeDir, toVersion string) error {
	if currentRuntimeDir == "" {
		return errors.New("runtime directory is empty")
	}
	if _, _, _, ok := parseThreePartVersion(toVersion); !ok || strings.ContainsAny(toVersion, `/\`) || strings.Contains(toVersion, "..") {
		return fmt.Errorf("invalid target MongoDB version %q", toVersion)
	}
	targetDir := filepath.Join(filepath.Dir(filepath.Clean(currentRuntimeDir)), toVersion)
	bin := mongoBinary(targetDir)
	fi, err := os.Stat(bin)
	if err != nil || fi.IsDir() || fi.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("MongoDB %s runtime binary is not installed", toVersion)
	}
	if out, err := exec.CommandContext(ctx, bin, "--version").CombinedOutput(); err != nil {
		return fmt.Errorf("mongod %s binary cannot run on this host: %v: %.200s", toVersion, err, out)
	}
	return nil
}

func (m *module) CheckUpgrade(ctx context.Context, r *pb.CheckUpgradeRequest) (*pb.UpgradePlan, error) {
	i := r.GetInstance()
	to := r.GetToVersion()
	if i == nil || to == "" {
		return nil, status.Error(codes.InvalidArgument, "instance and to_version are required")
	}
	if i.GetPorts()["mongodb"] == 0 {
		return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
	}
	if i.GetDataDir() == "" {
		return nil, status.Error(codes.FailedPrecondition, "data directory is empty")
	}
	if _, err := os.ReadDir(i.GetDataDir()); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "data directory %s is not readable: %v", i.GetDataDir(), err)
	}
	pw := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	if err := m.getClient().Ping(ctx, m.adminTarget(i, pw)); err != nil {
		return nil, status.Errorf(codes.Unavailable, "mongodb instance is not reachable: %v", err)
	}

	plan := &pb.UpgradePlan{}
	if i.GetVersion() != "" {
		if err := checkMongoUpgradePath(i.GetVersion(), to); err != nil {
			plan.Findings = append(plan.Findings, &pb.Finding{
				Level: "error", Code: "upgrade_path", Message: err.Error(),
			})
		}
	}
	if err := hasInstalledMongoBinary(ctx, i.GetRuntimeDir(), to); err != nil {
		plan.Findings = append(plan.Findings, &pb.Finding{
			Level: "error", Code: "runtime_not_installed", Message: err.Error(),
		})
	}
	fromLabel := i.GetVersion()
	if fromLabel == "" {
		fromLabel = "current"
	}
	plan.Findings = append(plan.Findings, &pb.Finding{
		Level:   "info",
		Code:    "upgrade_path",
		Message: fmt.Sprintf("MongoDB %s to %s (same-series binary upgrade)", fromLabel, to),
	})
	return plan, nil
}

func (m *module) StartUpgraded(ctx context.Context, r *pb.StartUpgradedRequest) (*pb.StartUpgradedResponse, error) {
	i := r.GetInstance()
	if i == nil || i.GetPorts()["mongodb"] == 0 {
		return nil, status.Error(codes.InvalidArgument, "instance and mongodb port are required")
	}
	plan, err := m.PrepareStart(ctx, &pb.InstanceRequest{Instance: i})
	if err != nil {
		return nil, err
	}
	msg := fmt.Sprintf("starting upgraded MongoDB with %s", plan.Command)
	if i.GetVersion() != "" {
		msg = fmt.Sprintf("starting MongoDB %s with %s", i.GetVersion(), plan.Command)
	}
	return &pb.StartUpgradedResponse{
		Plan: plan,
		Findings: []*pb.Finding{{
			Level: "info", Code: "log_upgrade", Message: msg,
		}},
	}, nil
}

func (m *module) DumpSource(ctx context.Context, r *pb.DumpSourceRequest) (*pb.Empty, error) {
	src := r.GetSource()
	outPath := r.GetOutPath()
	if src == nil || outPath == "" {
		return nil, status.Error(codes.InvalidArgument, "source and out_path are required")
	}
	if err := validateSourceHost(src.GetHost()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if src.GetPort() < 1 || src.GetPort() > 65535 {
		return nil, status.Errorf(codes.InvalidArgument, "source port %d is out of range", src.GetPort())
	}
	for _, db := range src.GetDatabases() {
		if db == "" || strings.ContainsRune(db, 0) || isSystemDB(db) {
			return nil, status.Errorf(codes.InvalidArgument, "database %q cannot be dumped", db)
		}
	}
	err := m.getClient().DumpArchive(ctx, mongoTarget{
		Host:     src.GetHost(),
		Port:     int(src.GetPort()),
		User:     src.GetUser(),
		Password: src.GetPassword(),
	}, src.GetDatabases(), outPath, true)
	if err != nil {
		return nil, status.Error(codes.Internal, scrubSecret(err.Error(), src.GetPassword()))
	}
	return ok()
}

func (m *module) Load(ctx context.Context, r *pb.LoadRequest) (*pb.Empty, error) {
	i := r.GetInstance()
	if i == nil || r.GetDumpPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "instance and dump_path are required")
	}
	if i.GetPorts()["mongodb"] == 0 {
		return nil, status.Error(codes.InvalidArgument, "no mongodb port was allocated")
	}
	pw := loadAdminPassword(i.GetStateDir(), i.GetDataDir())
	if err := m.getClient().LoadArchive(ctx, m.adminTarget(i, pw), r.GetDumpPath()); err != nil {
		return nil, internal(err)
	}
	return ok()
}

func (m *module) UpdateStats(context.Context, *pb.InstanceRequest) (*pb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "mongodb does not require update_stats")
}

func (m *module) InstanceMetrics(context.Context, *pb.InstanceRequest) (*pb.MetricsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "instance_metrics is not supported")
}

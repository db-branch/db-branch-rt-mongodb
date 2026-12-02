package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const adminUser = "__db_branch_admin"

type mongoTarget struct {
	Socket   string
	Host     string
	Port     int
	User     string
	Password string
}

func (t mongoTarget) Endpoint() string {
	if t.Socket != "" {
		return t.Socket
	}
	host := t.Host
	if host == "" {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, strconv.Itoa(t.Port))
}

type helloResult struct {
	OK                bool   `bson:"ok"`
	SetName           string `bson:"setName"`
	IsWritablePrimary bool   `bson:"isWritablePrimary"`
	Me                string `bson:"me"`
	Secondary         bool   `bson:"secondary"`
}

type mongoClient interface {
	Ping(ctx context.Context, t mongoTarget) error
	Hello(ctx context.Context, t mongoTarget) (helloResult, error)
	HasLocalReplSet(ctx context.Context, t mongoTarget) (bool, error)
	DropLocal(ctx context.Context, t mongoTarget) error
	InitReplSet(ctx context.Context, t mongoTarget, rsName, memberHost string) error
	EnsureAdmin(ctx context.Context, t mongoTarget, user, password string) error
	CreateUser(ctx context.Context, t mongoTarget, user, password string) error
	DropNonAdminUsers(ctx context.Context, t mongoTarget, keepUser string) error
	FsyncLock(ctx context.Context, t mongoTarget) error
	FsyncUnlock(ctx context.Context, t mongoTarget) error
	Shutdown(ctx context.Context, t mongoTarget) error
	DumpArchive(ctx context.Context, t mongoTarget, dbs []string, dstPath string, gzipped bool) error
	LoadArchive(ctx context.Context, t mongoTarget, dumpPath string) error
}

// DriverClient implements mongoClient using go.mongodb.org/mongo-driver/v2.
type DriverClient struct {
	Timeout      time.Duration
	PollInterval time.Duration
}

var _ mongoClient = (*DriverClient)(nil)

func (c *DriverClient) timeout() time.Duration {
	if c.Timeout > 0 {
		return c.Timeout
	}
	return 5 * time.Second
}

func (c *DriverClient) poll() time.Duration {
	if c.PollInterval > 0 {
		return c.PollInterval
	}
	return 100 * time.Millisecond
}

func (c *DriverClient) withClient(ctx context.Context, t mongoTarget, fn func(context.Context, *mongo.Client) error) error {
	ep := t.Endpoint()
	opts := options.Client().
		SetHosts([]string{ep}).
		SetDirect(true).
		SetConnectTimeout(c.timeout()).
		SetServerSelectionTimeout(c.timeout())
	if t.User != "" {
		opts.SetAuth(options.Credential{
			AuthSource:  "admin",
			Username:    t.User,
			Password:    t.Password,
			PasswordSet: true,
		})
	}
	mc, err := mongo.Connect(opts)
	if err != nil {
		return fmt.Errorf("connect mongodb %s: %w", ep, err)
	}
	defer func() {
		dctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mc.Disconnect(dctx)
	}()
	return fn(ctx, mc)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *DriverClient) Ping(ctx context.Context, t mongoTarget) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		return mc.Ping(ctx, readpref.PrimaryPreferred())
	})
}

func (c *DriverClient) Hello(ctx context.Context, t mongoTarget) (helloResult, error) {
	var out helloResult
	err := c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		var raw struct {
			OK                float64 `bson:"ok"`
			SetName           string  `bson:"setName"`
			IsWritablePrimary bool    `bson:"isWritablePrimary"`
			Me                string  `bson:"me"`
			Secondary         bool    `bson:"secondary"`
		}
		if err := mc.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&raw); err != nil {
			return err
		}
		out = helloResult{
			OK:                raw.OK == 1,
			SetName:           raw.SetName,
			IsWritablePrimary: raw.IsWritablePrimary,
			Me:                raw.Me,
			Secondary:         raw.Secondary,
		}
		return nil
	})
	return out, err
}

func (c *DriverClient) HasLocalReplSet(ctx context.Context, t mongoTarget) (bool, error) {
	var has bool
	err := c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		n, err := mc.Database("local").Collection("system.replset").CountDocuments(ctx, bson.D{})
		if err != nil {
			return err
		}
		has = n > 0
		return nil
	})
	return has, err
}

func (c *DriverClient) DropLocal(ctx context.Context, t mongoTarget) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		return mc.Database("local").Drop(ctx)
	})
}

func (c *DriverClient) InitReplSet(ctx context.Context, t mongoTarget, rsName, memberHost string) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		cfg := bson.D{
			{Key: "_id", Value: rsName},
			{Key: "members", Value: bson.A{
				bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: memberHost}},
			}},
		}
		var lastInitErr error
		var err error
		for i := 0; i < 20; i++ {
			err = mc.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: cfg}}).Err()
			lastInitErr = err
			if err == nil || isAlreadyInitialized(err) {
				err = nil
				break
			}
			if rerr := sleepCtx(ctx, c.poll()); rerr != nil {
				return fmt.Errorf("replSetInitiate (last=%v): %w", err, rerr)
			}
		}
		if err != nil {
			return err
		}
		var lastHelloErr error
		var lastRaw bson.M
		for {
			var res helloResult
			lastRaw = nil
			herr := mc.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&lastRaw)
			if herr == nil {
				_ = mc.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&res)
				if res.IsWritablePrimary {
					return nil
				}
			}
			lastHelloErr = herr
			if rerr := sleepCtx(ctx, c.poll()); rerr != nil {
				return fmt.Errorf("wait writable primary (initErr=%v, helloErr=%v, hello=%v): %w", lastInitErr, lastHelloErr, lastRaw, rerr)
			}
		}
	})
}

var (
	adminUserRoles  = bson.A{bson.D{{Key: "role", Value: "root"}, {Key: "db", Value: "admin"}}}
	branchUserRoles = bson.A{
		bson.D{{Key: "role", Value: "readWriteAnyDatabase"}, {Key: "db", Value: "admin"}},
		bson.D{{Key: "role", Value: "dbAdminAnyDatabase"}, {Key: "db", Value: "admin"}},
	}
)

func (c *DriverClient) upsertUser(ctx context.Context, mc *mongo.Client, user, password string, roles bson.A) error {
	err := mc.Database("admin").RunCommand(ctx, bson.D{
		{Key: "createUser", Value: user},
		{Key: "pwd", Value: password},
		{Key: "roles", Value: roles},
	}).Err()
	if isAlreadyExists(err) {
		return mc.Database("admin").RunCommand(ctx, bson.D{
			{Key: "updateUser", Value: user},
			{Key: "pwd", Value: password},
			{Key: "roles", Value: roles},
		}).Err()
	}
	return err
}

func (c *DriverClient) EnsureAdmin(ctx context.Context, t mongoTarget, user, password string) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		return c.upsertUser(ctx, mc, user, password, adminUserRoles)
	})
}

func (c *DriverClient) CreateUser(ctx context.Context, t mongoTarget, user, password string) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		return c.upsertUser(ctx, mc, user, password, branchUserRoles)
	})
}

func (c *DriverClient) DropNonAdminUsers(ctx context.Context, t mongoTarget, keepUser string) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		var res struct {
			Users []struct {
				User string `bson:"user"`
				DB   string `bson:"db"`
			} `bson:"users"`
		}
		if err := mc.Database("admin").RunCommand(ctx, bson.D{{Key: "usersInfo", Value: bson.D{{Key: "forAllDBs", Value: true}}}}).Decode(&res); err != nil {
			return err
		}
		for _, u := range res.Users {
			db := u.DB
			if db == "" {
				db = "admin"
			}
			if u.User == "" || (db == "admin" && u.User == keepUser) {
				continue
			}
			err := mc.Database(db).RunCommand(ctx, bson.D{{Key: "dropUser", Value: u.User}}).Err()
			if err != nil && !isUserNotFound(err) {
				return err
			}
		}
		return nil
	})
}

func (c *DriverClient) FsyncLock(ctx context.Context, t mongoTarget) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		return mc.Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}, {Key: "lock", Value: true}}).Err()
	})
}

func (c *DriverClient) FsyncUnlock(ctx context.Context, t mongoTarget) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		err := mc.Database("admin").RunCommand(ctx, bson.D{{Key: "fsyncUnlock", Value: 1}}).Err()
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "not locked") {
			return nil
		}
		return err
	})
}

func (c *DriverClient) Shutdown(ctx context.Context, t mongoTarget) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		err := mc.Database("admin").RunCommand(ctx, bson.D{{Key: "shutdown", Value: 1}, {Key: "timeoutSecs", Value: 30}}).Err()
		if err == nil || isExpectedShutdownErr(err) {
			return nil
		}
		return err
	})
}

func isSystemDB(dbName string) bool {
	return dbName == "admin" || dbName == "local" || dbName == "config"
}

func (c *DriverClient) DumpArchive(ctx context.Context, t mongoTarget, dbs []string, dstPath string, gzipped bool) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		var buildInfo struct {
			Version string `bson:"version"`
		}
		_ = mc.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&buildInfo)

		dbNames := dbs
		if len(dbNames) == 0 {
			var err error
			dbNames, err = mc.ListDatabaseNames(ctx, bson.D{})
			if err != nil {
				return err
			}
		}

		hdr := ArchiveHeader{
			ConcurrentCollections: 1,
			Version:               "0.1",
			ServerVersion:         buildInfo.Version,
			ToolVersion:           "db-branch-rt-mongodb",
		}
		var cols []ArchiveCollection
		for _, dbName := range dbNames {
			if isSystemDB(dbName) {
				continue
			}
			db := mc.Database(dbName)
			specs, err := db.ListCollectionSpecifications(ctx, bson.D{})
			if err != nil {
				return err
			}
			for _, sp := range specs {
				if strings.HasPrefix(sp.Name, "system.") {
					continue
				}
				var optsD bson.D
				if len(sp.Options) > 0 {
					if err := bson.Unmarshal(sp.Options, &optsD); err != nil {
						return err
					}
				}
				if optsD == nil {
					optsD = bson.D{}
				}
				typ := sp.Type
				if typ == "" {
					typ = "collection"
				}
				var indexes []bson.D
				var estSize int64
				col := db.Collection(sp.Name)
				if typ != "view" {
					idxCur, err := col.Indexes().List(ctx)
					if err != nil {
						return err
					}
					if err := idxCur.All(ctx, &indexes); err != nil {
						return err
					}
					if cnt, err := col.EstimatedDocumentCount(ctx); err == nil {
						estSize = cnt
					}
				}
				metaBytes, err := bson.MarshalExtJSON(CollectionMetadataJSON{
					Options: optsD,
					Indexes: indexes,
				}, false, false)
				if err != nil {
					return err
				}
				cols = append(cols, ArchiveCollection{
					DB:         dbName,
					Collection: sp.Name,
					Metadata:   string(metaBytes),
					Size:       estSize,
					Type:       typ,
				})
			}
		}

		return writeArchiveFileFunc(dstPath, gzipped, func(w io.Writer) error {
			if err := writeArchivePrelude(w, hdr, cols); err != nil {
				return err
			}
			for _, colSpec := range cols {
				if colSpec.Type == "view" {
					continue
				}
				cur, err := mc.Database(colSpec.DB).Collection(colSpec.Collection).Find(ctx, bson.D{})
				if err != nil {
					return err
				}
				nw := newArchiveNSWriter(w, colSpec.DB, colSpec.Collection)
				for cur.Next(ctx) {
					if err := nw.WriteDoc(cur.Current); err != nil {
						_ = cur.Close(ctx)
						return err
					}
				}
				if err := cur.Err(); err != nil {
					_ = cur.Close(ctx)
					return err
				}
				if err := cur.Close(ctx); err != nil {
					return err
				}
				if err := nw.Close(); err != nil {
					return err
				}
			}
			return writeArchiveTerminator(w)
		})
	})
}

func (c *DriverClient) LoadArchive(ctx context.Context, t mongoTarget, dumpPath string) error {
	return c.withClient(ctx, t, func(ctx context.Context, mc *mongo.Client) error {
		const batchSize = 500
		type nsKey struct{ db, col string }
		metaByNS := map[nsKey]CollectionMetadataJSON{}
		var colOrder []nsKey
		indexedNS := map[nsKey]bool{}
		droppedDB := map[string]bool{}
		batches := map[nsKey][]any{}

		flushBatch := func(dbName, colName string) error {
			key := nsKey{db: dbName, col: colName}
			batch := batches[key]
			if len(batch) == 0 {
				return nil
			}
			if _, err := mc.Database(dbName).Collection(colName).InsertMany(ctx, batch, options.InsertMany().SetOrdered(true)); err != nil {
				return fmt.Errorf("insert into %s.%s: %w", dbName, colName, err)
			}
			batches[key] = batch[:0]
			return nil
		}

		ensureIndexes := func(dbName, colName string) error {
			key := nsKey{db: dbName, col: colName}
			if indexedNS[key] {
				return nil
			}
			indexedNS[key] = true
			if idxs := filterCustomIndexes(metaByNS[key].Indexes); len(idxs) > 0 {
				cmd := bson.D{
					{Key: "createIndexes", Value: colName},
					{Key: "indexes", Value: idxs},
				}
				if err := mc.Database(dbName).RunCommand(ctx, cmd).Err(); err != nil {
					return fmt.Errorf("createIndexes on %s.%s: %w", dbName, colName, err)
				}
			}
			return nil
		}

		if err := StreamArchiveFile(dumpPath, archiveStreamHandler{
			OnPrelude: func(_ ArchiveHeader, cols []ArchiveCollection) error {
				for _, colSpec := range cols {
					if isSystemDB(colSpec.DB) || strings.HasPrefix(colSpec.Collection, "system.") {
						continue
					}
					db := mc.Database(colSpec.DB)
					if !droppedDB[colSpec.DB] {
						if err := db.Drop(ctx); err != nil {
							return fmt.Errorf("drop database %s: %w", colSpec.DB, err)
						}
						droppedDB[colSpec.DB] = true
					}
					meta, err := colSpec.ParsedMetadata()
					if err != nil {
						return fmt.Errorf("parse metadata for %s.%s: %w", colSpec.DB, colSpec.Collection, err)
					}
					createCmd := buildCreateCollectionCmd(colSpec.Collection, meta.Options)
					if err := db.RunCommand(ctx, createCmd).Err(); err != nil && !isNamespaceExists(err) {
						return fmt.Errorf("create collection %s.%s: %w", colSpec.DB, colSpec.Collection, err)
					}
					if colSpec.Type != "view" {
						key := nsKey{db: colSpec.DB, col: colSpec.Collection}
						metaByNS[key] = meta
						colOrder = append(colOrder, key)
					}
				}
				return nil
			},
			OnDoc: func(dbName, colName string, doc bson.Raw) error {
				if isSystemDB(dbName) || strings.HasPrefix(colName, "system.") {
					return nil
				}
				key := nsKey{db: dbName, col: colName}
				batches[key] = append(batches[key], doc)
				if len(batches[key]) >= batchSize {
					return flushBatch(dbName, colName)
				}
				return nil
			},
			OnEndNS: func(dbName, colName string) error {
				if isSystemDB(dbName) || strings.HasPrefix(colName, "system.") {
					return nil
				}
				if err := flushBatch(dbName, colName); err != nil {
					return err
				}
				delete(batches, nsKey{db: dbName, col: colName})
				return ensureIndexes(dbName, colName)
			},
		}); err != nil {
			return err
		}

		for _, key := range colOrder {
			if indexedNS[key] {
				continue
			}
			if err := ensureIndexes(key.db, key.col); err != nil {
				return err
			}
		}
		return nil
	})
}

func buildCreateCollectionCmd(name string, opts bson.D) bson.D {
	cmd := bson.D{{Key: "create", Value: name}}
	for _, el := range opts {
		if el.Key == "create" || el.Key == "idIndex" || el.Key == "info" || el.Key == "name" {
			continue
		}
		cmd = append(cmd, el)
	}
	return cmd
}

func filterCustomIndexes(idxs []bson.D) bson.A {
	var out bson.A
	for _, idx := range idxs {
		var name string
		var cleaned bson.D
		for _, el := range idx {
			if el.Key == "name" {
				name, _ = el.Value.(string)
			}
			if el.Key == "v" || el.Key == "ns" {
				continue
			}
			cleaned = append(cleaned, el)
		}
		if name == "_id_" {
			continue
		}
		if len(cleaned) > 0 {
			out = append(out, cleaned)
		}
	}
	return out
}

func isAlreadyInitialized(err error) bool {
	return hasMongoCode(err, 23) || strings.Contains(strings.ToLower(err.Error()), "already initialized")
}

func isAlreadyExists(err error) bool {
	return err != nil && (hasMongoCode(err, 51003) || hasMongoCode(err, 11000) || strings.Contains(err.Error(), "already exists"))
}

func isNamespaceExists(err error) bool {
	return err != nil && (hasMongoCode(err, 48) || strings.Contains(strings.ToLower(err.Error()), "already exists"))
}

func isUserNotFound(err error) bool {
	return err != nil && (hasMongoCode(err, 11) || strings.Contains(err.Error(), "UserNotFound") || strings.Contains(strings.ToLower(err.Error()), "not found"))
}

func isExpectedShutdownErr(err error) bool {
	if err == nil {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "eof") ||
		strings.Contains(s, "connection reset") ||
		strings.Contains(s, "broken pipe") ||
		strings.Contains(s, "connection refused") ||
		strings.Contains(s, "interruptedatshutdown") ||
		hasMongoCode(err, 11600) ||
		hasMongoCode(err, 91)
}

func hasMongoCode(err error, code int) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && int(cmdErr.Code) == code {
		return true
	}
	var srvErr mongo.ServerError
	if errors.As(err, &srvErr) && srvErr.HasErrorCode(code) {
		return true
	}
	return false
}

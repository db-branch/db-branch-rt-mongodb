package main

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func startFakeMongoOPMsg(t *testing.T, handler func(cmdName string, doc bson.Raw) bson.D) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		connsMu sync.Mutex
		conns   []net.Conn
	)
	t.Cleanup(func() {
		_ = ln.Close()
		connsMu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		connsMu.Unlock()
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			connsMu.Lock()
			conns = append(conns, conn)
			connsMu.Unlock()
			go serveOPMsgConn(conn, handler)
		}
	}()
	return ln.Addr().String()
}

func serveOPMsgConn(conn net.Conn, handler func(cmdName string, doc bson.Raw) bson.D) {
	defer conn.Close()
	for {
		var hdr [16]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
		reqID := int32(binary.LittleEndian.Uint32(hdr[4:8]))
		opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
		if msgLen < 16 {
			return
		}
		body := make([]byte, msgLen-16)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		if opCode == 2004 {
			if len(body) < 13 {
				return
			}
			pos := 4
			for pos < len(body) && body[pos] != 0 {
				pos++
			}
			pos += 1 + 8
			if pos >= len(body) {
				return
			}
			docBytes := body[pos:]
			elems, _ := bson.Raw(docBytes).Elements()
			cmdName := ""
			if len(elems) > 0 {
				cmdName = elems[0].Key()
			}
			replyRaw, _ := bson.Marshal(handler(cmdName, bson.Raw(docBytes)))
			respLen := 16 + 20 + len(replyRaw)
			resp := make([]byte, respLen)
			binary.LittleEndian.PutUint32(resp[0:4], uint32(respLen))
			binary.LittleEndian.PutUint32(resp[4:8], uint32(reqID+1))
			binary.LittleEndian.PutUint32(resp[8:12], uint32(reqID))
			binary.LittleEndian.PutUint32(resp[12:16], 1)
			binary.LittleEndian.PutUint32(resp[32:36], 1)
			copy(resp[36:], replyRaw)
			_, _ = conn.Write(resp)
			continue
		}
		if opCode != 2013 || len(body) < 10 {
			return
		}
		var docBytes []byte
		if body[4] == 0 {
			docLen := int(int32(binary.LittleEndian.Uint32(body[5:9])))
			if docLen < 5 || 5+docLen > len(body) {
				return
			}
			docBytes = body[5 : 5+docLen]
			// Merge any Kind 1 document sequence (e.g. insert "documents") so handlers can inspect it.
			if pos := 5 + docLen; pos < len(body) && body[pos] == 1 && pos+5 <= len(body) {
				seqLen := int(int32(binary.LittleEndian.Uint32(body[pos+1 : pos+5])))
				if pos+1+seqLen <= len(body) {
					seqBody := body[pos+5 : pos+1+seqLen]
					idx := 0
					for idx < len(seqBody) && seqBody[idx] != 0 {
						idx++
					}
					seqKey := string(seqBody[:idx])
					idx++
					var seqDocs bson.A
					for idx+4 <= len(seqBody) {
						dl := int(int32(binary.LittleEndian.Uint32(seqBody[idx : idx+4])))
						if dl < 5 || idx+dl > len(seqBody) {
							break
						}
						seqDocs = append(seqDocs, bson.Raw(seqBody[idx:idx+dl]))
						idx += dl
					}
					var baseD bson.D
					if bson.Unmarshal(docBytes, &baseD) == nil && seqKey != "" {
						baseD = append(baseD, bson.E{Key: seqKey, Value: seqDocs})
						if merged, err := bson.Marshal(baseD); err == nil {
							docBytes = merged
						}
					}
				}
			}
		} else {
			docBytes = body[5:]
		}
		elems, _ := bson.Raw(docBytes).Elements()
		cmdName := ""
		if len(elems) > 0 {
			cmdName = elems[0].Key()
		}
		replyRaw, _ := bson.Marshal(handler(cmdName, bson.Raw(docBytes)))
		respLen := 16 + 4 + 1 + len(replyRaw)
		resp := make([]byte, respLen)
		binary.LittleEndian.PutUint32(resp[0:4], uint32(respLen))
		binary.LittleEndian.PutUint32(resp[4:8], uint32(reqID+1))
		binary.LittleEndian.PutUint32(resp[8:12], uint32(reqID))
		binary.LittleEndian.PutUint32(resp[12:16], 2013)
		resp[20] = 0
		copy(resp[21:], replyRaw)
		_, _ = conn.Write(resp)
	}
}

func TestDriverClient_実ドライバ経由で制御コマンドとDumpLoadを実行できる(t *testing.T) {
	var (
		mu             sync.Mutex
		seen           []string
		droppedDBs     []string
		droppedUsers   []string
		insertedSKUs   []string
		createdIndexes []string
	)
	addr := startFakeMongoOPMsg(t, func(cmd string, doc bson.Raw) bson.D {
		mu.Lock()
		seen = append(seen, cmd)
		mu.Unlock()
		switch cmd {
		case "hello", "isMaster":
			return bson.D{
				{Key: "isWritablePrimary", Value: true},
				{Key: "maxWireVersion", Value: int32(25)},
				{Key: "minWireVersion", Value: int32(0)},
				{Key: "maxBsonObjectSize", Value: int32(16777216)},
				{Key: "maxMessageSizeBytes", Value: int32(48000000)},
				{Key: "maxWriteBatchSize", Value: int32(100000)},
				{Key: "setName", Value: "rs-test"},
				{Key: "ok", Value: 1.0},
			}
		case "buildInfo":
			return bson.D{{Key: "version", Value: "8.0.38"}, {Key: "ok", Value: 1.0}}
		case "count", "aggregate":
			return bson.D{
				{Key: "cursor", Value: bson.D{
					{Key: "firstBatch", Value: bson.A{bson.D{{Key: "n", Value: int64(1)}}}},
					{Key: "id", Value: int64(0)},
					{Key: "ns", Value: "local.$cmd"},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "usersInfo":
			return bson.D{
				{Key: "users", Value: bson.A{
					bson.D{{Key: "user", Value: adminUser}, {Key: "db", Value: "admin"}},
					bson.D{{Key: "user", Value: "old-branch-user"}, {Key: "db", Value: "admin"}},
					bson.D{{Key: "user", Value: "app-user"}, {Key: "db", Value: "app"}},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "dropUser":
			user, _ := doc.Lookup("dropUser").StringValueOK()
			dbName, _ := doc.Lookup("$db").StringValueOK()
			mu.Lock()
			droppedUsers = append(droppedUsers, dbName+":"+user)
			mu.Unlock()
			return bson.D{{Key: "ok", Value: 1.0}}
		case "dropDatabase":
			if dbName, ok := doc.Lookup("$db").StringValueOK(); ok {
				mu.Lock()
				droppedDBs = append(droppedDBs, dbName)
				mu.Unlock()
			}
			return bson.D{{Key: "ok", Value: 1.0}}
		case "listDatabases":
			return bson.D{
				{Key: "databases", Value: bson.A{
					bson.D{{Key: "name", Value: "admin"}},
					bson.D{{Key: "name", Value: "shop"}},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "listCollections":
			return bson.D{
				{Key: "cursor", Value: bson.D{
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "name", Value: "orders"}, {Key: "type", Value: "collection"}, {Key: "options", Value: bson.D{}}},
					}},
					{Key: "id", Value: int64(0)},
					{Key: "ns", Value: "shop.$cmd"},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "listIndexes":
			return bson.D{
				{Key: "cursor", Value: bson.D{
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "v", Value: int32(2)}, {Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}}, {Key: "name", Value: "_id_"}},
						bson.D{{Key: "v", Value: int32(2)}, {Key: "key", Value: bson.D{{Key: "sku", Value: int32(1)}}}, {Key: "name", Value: "sku_1"}},
					}},
					{Key: "id", Value: int64(0)},
					{Key: "ns", Value: "shop.orders"},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "find":
			return bson.D{
				{Key: "cursor", Value: bson.D{
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "_id", Value: int32(10)}, {Key: "sku", Value: "A-1"}},
					}},
					{Key: "id", Value: int64(0)},
					{Key: "ns", Value: "shop.orders"},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "insert":
			var ins struct {
				Documents []struct {
					SKU string `bson:"sku"`
				} `bson:"documents"`
			}
			if bson.Unmarshal(doc, &ins) == nil {
				mu.Lock()
				for _, d := range ins.Documents {
					insertedSKUs = append(insertedSKUs, d.SKU)
				}
				mu.Unlock()
			}
			return bson.D{{Key: "n", Value: int32(1)}, {Key: "ok", Value: 1.0}}
		case "createIndexes":
			var ci struct {
				Indexes []struct {
					Name string `bson:"name"`
				} `bson:"indexes"`
			}
			if bson.Unmarshal(doc, &ci) == nil {
				mu.Lock()
				for _, ix := range ci.Indexes {
					createdIndexes = append(createdIndexes, ix.Name)
				}
				mu.Unlock()
			}
			return bson.D{{Key: "ok", Value: 1.0}}
		default:
			return bson.D{{Key: "ok", Value: 1.0}}
		}
	})

	host, portStr, _ := net.SplitHostPort(addr)
	var port int
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}
	cli := &DriverClient{Timeout: 3 * time.Second, PollInterval: 5 * time.Millisecond}
	ctx := context.Background()
	tNoAuth := mongoTarget{Host: host, Port: port}

	if err := cli.Ping(ctx, tNoAuth); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	h, err := cli.Hello(ctx, tNoAuth)
	if err != nil || !h.OK || h.SetName != "rs-test" || !h.IsWritablePrimary {
		t.Fatalf("Hello = %+v, err=%v", h, err)
	}
	hasRS, err := cli.HasLocalReplSet(ctx, tNoAuth)
	if err != nil || !hasRS {
		t.Fatalf("HasLocalReplSet = %v, %v", hasRS, err)
	}
	if err := cli.DropLocal(ctx, tNoAuth); err != nil {
		t.Fatalf("DropLocal: %v", err)
	}
	if err := cli.InitReplSet(ctx, tNoAuth, "rs-test", addr); err != nil {
		t.Fatalf("InitReplSet: %v", err)
	}
	if err := cli.EnsureAdmin(ctx, tNoAuth, adminUser, "pw"); err != nil {
		t.Fatalf("EnsureAdmin: %v", err)
	}
	if err := cli.CreateUser(ctx, tNoAuth, "branch1", "pw1"); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if err := cli.DropNonAdminUsers(ctx, tNoAuth, adminUser); err != nil {
		t.Fatalf("DropNonAdminUsers: %v", err)
	}
	mu.Lock()
	gotDroppedUsers := slices.Clone(droppedUsers)
	mu.Unlock()
	if !slices.Equal(gotDroppedUsers, []string{"admin:old-branch-user", "app:app-user"}) {
		t.Fatalf("droppedUsers = %v, want [admin:old-branch-user app:app-user]", gotDroppedUsers)
	}
	if err := cli.FsyncLock(ctx, tNoAuth); err != nil {
		t.Fatalf("FsyncLock: %v", err)
	}
	if err := cli.FsyncUnlock(ctx, tNoAuth); err != nil {
		t.Fatalf("FsyncUnlock: %v", err)
	}
	if err := cli.Shutdown(ctx, tNoAuth); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	dumpPath := filepath.Join(t.TempDir(), "shop.archive.gz")
	if err := cli.DumpArchive(ctx, tNoAuth, []string{"shop"}, dumpPath, true); err != nil {
		t.Fatalf("DumpArchive: %v", err)
	}
	if err := cli.LoadArchive(ctx, tNoAuth, dumpPath); err != nil {
		t.Fatalf("LoadArchive: %v", err)
	}
	mu.Lock()
	gotDroppedDBs := slices.Clone(droppedDBs)
	gotSeen := slices.Clone(seen)
	gotSKUs := slices.Clone(insertedSKUs)
	gotIndexes := slices.Clone(createdIndexes)
	mu.Unlock()
	if !slices.Contains(gotDroppedDBs, "shop") {
		t.Fatalf("LoadArchive must drop target database before restoring, droppedDBs=%v", gotDroppedDBs)
	}
	if !slices.Equal(gotSKUs, []string{"A-1"}) {
		t.Fatalf("LoadArchive inserted SKUs = %v, want [A-1]", gotSKUs)
	}
	if !slices.Equal(gotIndexes, []string{"sku_1"}) {
		t.Fatalf("LoadArchive created indexes = %v, want [sku_1]", gotIndexes)
	}
	for _, want := range []string{"replSetInitiate", "createUser", "fsync", "fsyncUnlock", "shutdown", "create", "insert", "createIndexes"} {
		if !slices.Contains(gotSeen, want) {
			t.Errorf("expected command %q in %v", want, gotSeen)
		}
	}
}

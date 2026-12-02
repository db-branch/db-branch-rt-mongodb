package main

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"hash/crc64"
	"os"
	"path/filepath"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func mustMarshalRaw(t *testing.T, v any) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return bson.Raw(b)
}

func TestArchive_ラウンドトリップでBSONとメタデータを保持する(t *testing.T) {
	in := &Archive{
		Header: ArchiveHeader{
			ConcurrentCollections: 1,
			Version:               "0.1",
			ServerVersion:         "8.0.38",
			ToolVersion:           "db-branch-rt-mongodb",
		},
		Collections: []ArchiveCollection{
			{
				DB:         "app",
				Collection: "users",
				Metadata:   `{"options":{},"indexes":[{"v":2,"key":{"_id":1},"name":"_id_"},{"v":2,"key":{"email":1},"name":"email_1","unique":true}]}`,
				Type:       "collection",
				Docs: []bson.Raw{
					mustMarshalRaw(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "email", Value: "a@example.com"}}),
					mustMarshalRaw(t, bson.D{{Key: "_id", Value: int32(2)}, {Key: "email", Value: "b@example.com"}}),
				},
			},
			{
				DB:         "app",
				Collection: "empty_col",
				Metadata:   `{"options":{"capped":true,"size":4096},"indexes":[{"v":2,"key":{"_id":1},"name":"_id_"}]}`,
				Type:       "collection",
			},
		},
	}

	var buf bytes.Buffer
	if err := WriteArchive(&buf, in); err != nil {
		t.Fatalf("WriteArchive: %v", err)
	}
	raw := buf.Bytes()
	if gotMagic := binary.LittleEndian.Uint32(raw[:4]); gotMagic != ArchiveMagic {
		t.Fatalf("magic = %#x, want %#x", gotMagic, ArchiveMagic)
	}

	out, err := ReadArchive(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ReadArchive: %v", err)
	}
	if out.Header.Version != "0.1" || out.Header.ServerVersion != "8.0.38" {
		t.Fatalf("header = %+v", out.Header)
	}
	if len(out.Collections) != 2 || len(out.Collections[0].Docs) != 2 {
		t.Fatalf("collections = %+v", out.Collections)
	}
	var doc bson.M
	if err := bson.Unmarshal(out.Collections[0].Docs[1], &doc); err != nil {
		t.Fatalf("unmarshal doc: %v", err)
	}
	if doc["email"] != "b@example.com" {
		t.Fatalf("doc = %+v", doc)
	}
	if len(out.Collections[1].Docs) != 0 || out.Collections[1].Metadata != in.Collections[1].Metadata {
		t.Fatalf("col[1] = %+v", out.Collections[1])
	}
}

func TestArchiveFile_PlainとGzipを自動判別し0600で読み書きできる(t *testing.T) {
	in := &Archive{
		Header: ArchiveHeader{Version: "0.1"},
		Collections: []ArchiveCollection{{
			DB:         "mydb",
			Collection: "items",
			Metadata:   `{"options":{},"indexes":[]}`,
			Type:       "collection",
			Docs:       []bson.Raw{mustMarshalRaw(t, bson.D{{Key: "k", Value: "v"}})},
		}},
	}

	dir := t.TempDir()
	gzPath := filepath.Join(dir, "dump.archive.gz")
	if err := WriteArchiveFile(gzPath, in, true); err != nil {
		t.Fatalf("WriteArchiveFile(gz): %v", err)
	}
	fi, err := os.Stat(gzPath)
	if err != nil {
		t.Fatalf("os.Stat(%s): %v", gzPath, err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want 0600", fi.Mode().Perm())
	}
	gotGZ, err := ReadArchiveFile(gzPath)
	if err != nil || len(gotGZ.Collections) != 1 || len(gotGZ.Collections[0].Docs) != 1 {
		t.Fatalf("ReadArchiveFile(gz) = %+v, %v", gotGZ, err)
	}

	plainPath := filepath.Join(dir, "plain.archive")
	if err := WriteArchiveFile(plainPath, in, false); err != nil {
		t.Fatalf("WriteArchiveFile(plain): %v", err)
	}
	gotPlain, err := ReadArchiveFile(plainPath)
	if err != nil || len(gotPlain.Collections[0].Docs) != 1 {
		t.Fatalf("ReadArchiveFile(plain) = %+v, %v", gotPlain, err)
	}

	noExtPath := filepath.Join(dir, "dump.bin")
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_ = WriteArchive(zw, in)
	_ = zw.Close()
	_ = os.WriteFile(noExtPath, gzBuf.Bytes(), 0o600)
	if got, err := ReadArchiveFile(noExtPath); err != nil || len(got.Collections) != 1 {
		t.Fatalf("ReadArchiveFile(noExt) = %+v, %v", got, err)
	}
}

func TestArchive_不正なフレームとCRC破損を拒否する(t *testing.T) {
	if _, err := ReadArchive(bytes.NewReader([]byte("bad"))); err == nil {
		t.Error("expected bad magic error")
	}
	in := &Archive{
		Header: ArchiveHeader{Version: "0.1"},
		Collections: []ArchiveCollection{{
			DB:         "d",
			Collection: "c",
			Docs: []bson.Raw{
				mustMarshalRaw(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "db", Value: "x"}, {Key: "collection", Value: "payload_marker"}}),
			},
		}},
	}
	var buf bytes.Buffer
	if err := WriteArchive(&buf, in); err != nil {
		t.Fatal(err)
	}
	dec, err := ReadArchive(bytes.NewReader(buf.Bytes()))
	if err != nil || len(dec.Collections[0].Docs) != 1 {
		t.Fatalf("doc with db+collection fields lost: %+v, %v", dec, err)
	}

	// Corrupt a byte inside the doc payload to trigger CRC mismatch.
	raw := append([]byte(nil), buf.Bytes()...)
	idx := bytes.Index(raw, []byte("payload_marker"))
	if idx < 0 {
		t.Fatal("marker not found")
	}
	raw[idx] = 'X'
	if _, err := ReadArchive(bytes.NewReader(raw)); err == nil {
		t.Error("expected CRC mismatch error")
	}

	// Truncated streams and corrupt gzip / invalid frame sizes must fail cleanly.
	for _, n := range []int{6, len(buf.Bytes()) - 8} {
		if _, err := ReadArchive(bytes.NewReader(buf.Bytes()[:n])); err == nil {
			t.Errorf("truncated archive (len=%d) must fail", n)
		}
	}
	badLen := make([]byte, 12)
	binary.LittleEndian.PutUint32(badLen[:4], ArchiveMagic)
	binary.LittleEndian.PutUint32(badLen[4:8], uint32(maxArchiveDocSize+1))
	if _, err := ReadArchive(bytes.NewReader(badLen)); err == nil {
		t.Error("oversized frame must fail")
	}
	badGz := filepath.Join(t.TempDir(), "corrupt.archive.gz")
	_ = os.WriteFile(badGz, []byte{0x1f, 0x8b, 0x08, 0x00, 0xff, 0xff}, 0o600)
	if _, err := ReadArchiveFile(badGz); err == nil {
		t.Error("corrupt gzip archive file must fail")
	}
}

func TestArchive_ExtendedJSON複合インデックス順序とインターリーブとDBフィールドを保持する(t *testing.T) {
	// Verify compound index key order {b:1, a:-1} survives Extended JSON round-trip.
	metaBytes, err := bson.MarshalExtJSON(CollectionMetadataJSON{
		Options: bson.D{{Key: "capped", Value: true}, {Key: "size", Value: int64(4096)}},
		Indexes: []bson.D{{
			{Key: "v", Value: int32(2)},
			{Key: "key", Value: bson.D{{Key: "b", Value: int32(1)}, {Key: "a", Value: int32(-1)}}},
			{Key: "name", Value: "b_1_a_-1"},
		}},
	}, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON: %v", err)
	}
	parsed, err := (ArchiveCollection{DB: "app", Collection: "t", Metadata: string(metaBytes)}).ParsedMetadata()
	if err != nil {
		t.Fatalf("ParsedMetadata: %v", err)
	}
	idxs := filterCustomIndexes(parsed.Indexes)
	if len(idxs) != 1 {
		t.Fatalf("custom indexes len = %d, want 1", len(idxs))
	}
	idxDoc := idxs[0].(bson.D)
	var keyDoc bson.D
	for _, el := range idxDoc {
		if el.Key == "key" {
			keyDoc = el.Value.(bson.D)
		}
	}
	if len(keyDoc) != 2 || keyDoc[0].Key != "b" || keyDoc[1].Key != "a" {
		t.Fatalf("compound index key order corrupted: %+v", keyDoc)
	}

	// Verify sequential stream treats a document containing {db, collection} as data.
	trickyDoc := mustMarshalRaw(t, bson.D{{Key: "db", Value: "other"}, {Key: "collection", Value: "fake"}})
	seqArchive := &Archive{
		Header: ArchiveHeader{Version: "0.1", ConcurrentCollections: 1},
		Collections: []ArchiveCollection{{
			DB:         "app",
			Collection: "logs",
			Docs:       []bson.Raw{trickyDoc},
		}},
	}
	var seqBuf bytes.Buffer
	if err := WriteArchive(&seqBuf, seqArchive); err != nil {
		t.Fatalf("WriteArchive(seq): %v", err)
	}
	gotSeq, err := ReadArchive(bytes.NewReader(seqBuf.Bytes()))
	if err != nil || len(gotSeq.Collections) != 1 || len(gotSeq.Collections[0].Docs) != 1 {
		t.Fatalf("ReadArchive(seq tricky doc) = %+v, err=%v", gotSeq, err)
	}

	// Verify ConcurrentCollections > 1 interleaved namespaces track separate CRCs cleanly.
	var interBuf bytes.Buffer
	_ = writeArchivePrelude(&interBuf, ArchiveHeader{Version: "0.1", ConcurrentCollections: 2}, []ArchiveCollection{
		{DB: "d1", Collection: "c1"},
		{DB: "d2", Collection: "c2"},
	})
	doc1a := mustMarshalRaw(t, bson.D{{Key: "x", Value: int32(1)}})
	doc1b := mustMarshalRaw(t, bson.D{{Key: "x", Value: int32(2)}})
	doc2 := mustMarshalRaw(t, bson.D{{Key: "y", Value: int32(3)}})
	_ = writeBSONDoc(&interBuf, NamespaceHeader{DB: "d1", Collection: "c1"})
	_, _ = interBuf.Write(doc1a)
	_ = writeBSONDoc(&interBuf, NamespaceHeader{DB: "d2", Collection: "c2"})
	_, _ = interBuf.Write(doc2)
	// Resume already-open d1.c1 without resetting its accumulated CRC or buffered batch.
	_ = writeBSONDoc(&interBuf, NamespaceHeader{DB: "d1", Collection: "c1"})
	_, _ = interBuf.Write(doc1b)
	crc1 := crc64.Update(crc64.Update(0, archiveCRCTable, doc1a), archiveCRCTable, doc1b)
	crc2 := crc64.Update(0, archiveCRCTable, doc2)
	_ = writeBSONDoc(&interBuf, NamespaceHeader{DB: "d1", Collection: "c1", EOF: true, CRC: int64(crc1)})
	_ = writeBSONDoc(&interBuf, NamespaceHeader{DB: "d2", Collection: "c2", EOF: true, CRC: int64(crc2)})
	_ = writeArchiveTerminator(&interBuf)

	gotInter, err := ReadArchive(bytes.NewReader(interBuf.Bytes()))
	if err != nil {
		t.Fatalf("ReadArchive(interleaved): %v", err)
	}
	if len(gotInter.Collections[0].Docs) != 2 || len(gotInter.Collections[1].Docs) != 1 {
		t.Fatalf("interleaved docs mismatch: %+v", gotInter.Collections)
	}
}

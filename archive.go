package main

import (
	"bufio"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"os"
	"path/filepath"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	// ArchiveMagic is the 4-byte little-endian header of a mongodump --archive stream.
	ArchiveMagic uint32 = 0x8199e26d
	// archiveTerminator marks the end of the prelude block and the end of the data section.
	archiveTerminator uint32 = 0xffffffff
	// maxArchiveDocSize matches MongoDB's 16 MiB BSON document ceiling plus framing overhead.
	maxArchiveDocSize = 32 << 20
)

var archiveCRCTable = crc64.MakeTable(crc64.ECMA)

// ArchiveHeader is the first BSON document in a mongodump --archive prelude.
type ArchiveHeader struct {
	ConcurrentCollections int32  `bson:"concurrent_collections"`
	Version               string `bson:"version"`
	ServerVersion         string `bson:"server_version,omitempty"`
	ToolVersion           string `bson:"tool_version,omitempty"`
}

// CollectionMetadata describes one collection in the archive prelude.
type CollectionMetadata struct {
	DB         string `bson:"db"`
	Collection string `bson:"collection"`
	Metadata   string `bson:"metadata"`
	Size       int64  `bson:"size"`
	Type       string `bson:"type"`
}

// NamespaceHeader switches the active namespace or terminates it (EOF=true) in the data stream.
type NamespaceHeader struct {
	DB         string `bson:"db"`
	Collection string `bson:"collection"`
	EOF        bool   `bson:"EOF,omitempty"`
	CRC        int64  `bson:"CRC,omitempty"`
}

// CollectionMetadataJSON mirrors the JSON string stored in CollectionMetadata.Metadata.
// Using bson.D preserves compound index key ordering and BSON types via Extended JSON.
type CollectionMetadataJSON struct {
	Options bson.D   `bson:"options"`
	Indexes []bson.D `bson:"indexes"`
}

// ArchiveCollection pairs a collection's metadata with its raw BSON documents.
type ArchiveCollection struct {
	DB         string
	Collection string
	Metadata   string
	Size       int64
	Type       string
	Docs       []bson.Raw
}

// ParsedMetadata unmarshals Metadata Extended JSON (options + indexes).
func (c ArchiveCollection) ParsedMetadata() (CollectionMetadataJSON, error) {
	var out CollectionMetadataJSON
	if c.Metadata == "" {
		return out, nil
	}
	if err := bson.UnmarshalExtJSON([]byte(c.Metadata), false, &out); err != nil {
		return out, err
	}
	return out, nil
}

// Archive is an in-memory representation of a mongodump --archive stream.
type Archive struct {
	Header      ArchiveHeader
	Collections []ArchiveCollection
}

// StreamArchiveFile decodes a mongodump --archive file incrementally without loading all documents into memory.
func StreamArchiveFile(path string, h archiveStreamHandler) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	br := bufio.NewReader(f)
	hdr, err := br.Peek(2)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read %s: %w", path, err)
	}
	var r io.Reader = br
	if len(hdr) == 2 && hdr[0] == 0x1f && hdr[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return fmt.Errorf("gunzip %s: %w", path, err)
		}
		defer gz.Close()
		r = gz
	}
	return StreamArchive(r, h)
}

// ReadArchiveFile reads an entire archive from disk, auto-detecting gzip compression.
func ReadArchiveFile(path string) (*Archive, error) {
	var out *Archive
	err := StreamArchiveFile(path, collectArchiveHandler(&out))
	if err != nil {
		return nil, err
	}
	return out, nil
}

// WriteArchiveFile writes an archive atomically as a 0600 file, optionally gzip-compressed.
func WriteArchiveFile(path string, a *Archive, gzipped bool) error {
	return writeArchiveFileFunc(path, gzipped, func(w io.Writer) error {
		return WriteArchive(w, a)
	})
}

func writeArchiveFileFunc(path string, gzipped bool, writeFn func(io.Writer) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".archive-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	bw := bufio.NewWriterSize(tmp, 64*1024)
	var dst io.Writer = bw
	var gz *gzip.Writer
	if gzipped {
		gz = gzip.NewWriter(bw)
		dst = gz
	}
	err = writeFn(dst)
	if gz != nil {
		err = errors.Join(err, gz.Close())
	}
	err = errors.Join(err, bw.Flush(), tmp.Sync(), tmp.Close())
	if err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

type archiveStreamHandler struct {
	OnPrelude func(hdr ArchiveHeader, cols []ArchiveCollection) error
	OnStartNS func(db, collection string) error
	OnDoc     func(db, collection string, doc bson.Raw) error
	OnEndNS   func(db, collection string) error
}

func collectArchiveHandler(out **Archive) archiveStreamHandler {
	var a Archive
	colIndex := map[string]int{}
	ensureIdx := func(db, collection string) int {
		key := db + "." + collection
		if idx, ok := colIndex[key]; ok {
			return idx
		}
		idx := len(a.Collections)
		colIndex[key] = idx
		a.Collections = append(a.Collections, ArchiveCollection{
			DB:         db,
			Collection: collection,
			Type:       "collection",
		})
		return idx
	}
	return archiveStreamHandler{
		OnPrelude: func(hdr ArchiveHeader, cols []ArchiveCollection) error {
			a.Header = hdr
			a.Collections = make([]ArchiveCollection, len(cols))
			copy(a.Collections, cols)
			for idx, c := range a.Collections {
				colIndex[c.DB+"."+c.Collection] = idx
			}
			*out = &a
			return nil
		},
		OnStartNS: func(db, collection string) error {
			ensureIdx(db, collection)
			return nil
		},
		OnDoc: func(db, collection string, doc bson.Raw) error {
			idx := ensureIdx(db, collection)
			a.Collections[idx].Docs = append(a.Collections[idx].Docs, doc)
			return nil
		},
	}
}

// ReadArchive decodes an entire mongodump --archive stream from r.
func ReadArchive(r io.Reader) (*Archive, error) {
	var out *Archive
	if err := StreamArchive(r, collectArchiveHandler(&out)); err != nil {
		return nil, err
	}
	return out, nil
}

// StreamArchive decodes a mongodump --archive stream incrementally from r.
func StreamArchive(r io.Reader, h archiveStreamHandler) error {
	var magicBuf [4]byte
	if _, err := io.ReadFull(r, magicBuf[:]); err != nil {
		return fmt.Errorf("read archive magic: %w", err)
	}
	if got := binary.LittleEndian.Uint32(magicBuf[:]); got != ArchiveMagic {
		return fmt.Errorf("invalid archive magic %#x (want %#x)", got, ArchiveMagic)
	}

	hdrDoc, eof, err := readBSONFrame(r)
	if err != nil {
		return fmt.Errorf("read archive header: %w", err)
	}
	if eof {
		return errors.New("archive prelude terminated before header")
	}
	var hdr ArchiveHeader
	if err := bson.Unmarshal(hdrDoc, &hdr); err != nil {
		return fmt.Errorf("decode archive header: %w", err)
	}

	var cols []ArchiveCollection
	for {
		doc, done, err := readBSONFrame(r)
		if err != nil {
			return fmt.Errorf("read archive prelude: %w", err)
		}
		if done {
			break
		}
		var cm CollectionMetadata
		if err := bson.Unmarshal(doc, &cm); err != nil {
			return fmt.Errorf("decode collection metadata: %w", err)
		}
		cols = append(cols, ArchiveCollection{
			DB:         cm.DB,
			Collection: cm.Collection,
			Metadata:   cm.Metadata,
			Size:       cm.Size,
			Type:       cm.Type,
		})
	}
	if h.OnPrelude != nil {
		if err := h.OnPrelude(hdr, cols); err != nil {
			return err
		}
	}

	type nsKey struct{ db, col string }
	openCRC := map[nsKey]uint64{}
	var activeKey nsKey
	hasActive := false
	allowInterleaved := hdr.ConcurrentCollections > 1
	for {
		doc, done, err := readBSONFrame(r)
		if err != nil {
			return fmt.Errorf("read archive data: %w", err)
		}
		if done {
			break
		}
		isHeaderCandidate := !hasActive || looksLikeNamespaceHeader(doc)
		if isHeaderCandidate {
			var nh NamespaceHeader
			if err := bson.Unmarshal(doc, &nh); err == nil && nh.DB != "" && nh.Collection != "" {
				key := nsKey{db: nh.DB, col: nh.Collection}
				if hasActive && !allowInterleaved {
					// In sequential mode, only an EOF header for the active namespace can end it;
					// user documents containing {db, collection} are treated as normal data.
					if !nh.EOF || key != activeKey {
						goto handleDoc
					}
				}
				if nh.EOF {
					curCRC, isOpen := openCRC[key]
					if !isOpen {
						return fmt.Errorf("archive EOF for unopened namespace %s.%s", nh.DB, nh.Collection)
					}
					if nh.CRC != 0 && curCRC != uint64(nh.CRC) {
						return fmt.Errorf("archive CRC mismatch for %s.%s", nh.DB, nh.Collection)
					}
					delete(openCRC, key)
					if h.OnEndNS != nil {
						if err := h.OnEndNS(nh.DB, nh.Collection); err != nil {
							return err
						}
					}
					if hasActive && activeKey == key {
						hasActive = false
						activeKey = nsKey{}
					}
				} else {
					_, alreadyOpen := openCRC[key]
					if !alreadyOpen {
						openCRC[key] = 0
						if h.OnStartNS != nil {
							if err := h.OnStartNS(nh.DB, nh.Collection); err != nil {
								return err
							}
						}
					}
					hasActive = true
					activeKey = key
				}
				continue
			}
		}
	handleDoc:
		if !hasActive {
			return errors.New("archive document encountered before namespace header")
		}
		openCRC[activeKey] = crc64.Update(openCRC[activeKey], archiveCRCTable, doc)
		if h.OnDoc != nil {
			if err := h.OnDoc(activeKey.db, activeKey.col, bson.Raw(doc)); err != nil {
				return err
			}
		}
	}
	if len(openCRC) > 0 {
		for k := range openCRC {
			return fmt.Errorf("archive ended cleanly without namespace EOF for %s.%s", k.db, k.col)
		}
	}
	return nil
}

func looksLikeNamespaceHeader(raw []byte) bool {
	elems, err := bson.Raw(raw).Elements()
	if err != nil || len(elems) < 2 || len(elems) > 4 {
		return false
	}
	var hasDB, hasCol bool
	for _, el := range elems {
		switch el.Key() {
		case "db":
			if el.Value().Type != bson.TypeString {
				return false
			}
			hasDB = true
		case "collection":
			if el.Value().Type != bson.TypeString {
				return false
			}
			hasCol = true
		case "EOF":
			if el.Value().Type != bson.TypeBoolean {
				return false
			}
		case "CRC":
			if el.Value().Type != bson.TypeInt64 && el.Value().Type != bson.TypeInt32 {
				return false
			}
		default:
			return false
		}
	}
	return hasDB && hasCol
}

func writeArchiveTerminator(w io.Writer) error {
	var termBuf [4]byte
	binary.LittleEndian.PutUint32(termBuf[:], archiveTerminator)
	_, err := w.Write(termBuf[:])
	return err
}

func writeArchivePrelude(w io.Writer, hdr ArchiveHeader, cols []ArchiveCollection) error {
	var magicBuf [4]byte
	binary.LittleEndian.PutUint32(magicBuf[:], ArchiveMagic)
	if _, err := w.Write(magicBuf[:]); err != nil {
		return err
	}

	if hdr.Version == "" {
		hdr.Version = "0.1"
	}
	if hdr.ConcurrentCollections == 0 {
		hdr.ConcurrentCollections = 1
	}
	if err := writeBSONDoc(w, hdr); err != nil {
		return err
	}
	for _, col := range cols {
		meta := col.Metadata
		if meta == "" {
			meta = `{"options":{},"indexes":[]}`
		}
		typ := col.Type
		if typ == "" {
			typ = "collection"
		}
		cm := CollectionMetadata{
			DB:         col.DB,
			Collection: col.Collection,
			Metadata:   meta,
			Size:       col.Size,
			Type:       typ,
		}
		if err := writeBSONDoc(w, cm); err != nil {
			return err
		}
	}
	return writeArchiveTerminator(w)
}

type archiveNSWriter struct {
	w          io.Writer
	db         string
	collection string
	started    bool
	crc        uint64
}

func newArchiveNSWriter(w io.Writer, db, collection string) *archiveNSWriter {
	return &archiveNSWriter{w: w, db: db, collection: collection}
}

func (nw *archiveNSWriter) WriteDoc(raw []byte) error {
	if !nw.started {
		if err := writeBSONDoc(nw.w, NamespaceHeader{DB: nw.db, Collection: nw.collection}); err != nil {
			return err
		}
		nw.started = true
	}
	nw.crc = crc64.Update(nw.crc, archiveCRCTable, raw)
	_, err := nw.w.Write(raw)
	return err
}

func (nw *archiveNSWriter) Close() error {
	if !nw.started {
		return nil
	}
	return writeBSONDoc(nw.w, NamespaceHeader{
		DB:         nw.db,
		Collection: nw.collection,
		EOF:        true,
		CRC:        int64(nw.crc),
	})
}

// WriteArchive encodes a into a mongodump --archive stream written to w.
func WriteArchive(w io.Writer, a *Archive) error {
	if a == nil {
		a = &Archive{}
	}
	if err := writeArchivePrelude(w, a.Header, a.Collections); err != nil {
		return err
	}
	for _, col := range a.Collections {
		if len(col.Docs) == 0 {
			continue
		}
		nw := newArchiveNSWriter(w, col.DB, col.Collection)
		for _, doc := range col.Docs {
			if err := nw.WriteDoc(doc); err != nil {
				return err
			}
		}
		if err := nw.Close(); err != nil {
			return err
		}
	}
	return writeArchiveTerminator(w)
}

func readBSONFrame(r io.Reader) ([]byte, bool, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, false, err
	}
	u := binary.LittleEndian.Uint32(lenBuf[:])
	if u == archiveTerminator {
		return nil, true, nil
	}
	size := int(int32(u))
	if size < 5 || size > maxArchiveDocSize {
		return nil, false, fmt.Errorf("invalid BSON document size %d", size)
	}
	buf := make([]byte, size)
	copy(buf[:4], lenBuf[:])
	if _, err := io.ReadFull(r, buf[4:]); err != nil {
		return nil, false, err
	}
	if buf[size-1] != 0 {
		return nil, false, errors.New("malformed BSON document: missing NUL terminator")
	}
	return buf, false, nil
}

func writeBSONDoc(w io.Writer, v any) error {
	raw, err := bson.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

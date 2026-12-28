package store

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/qdrant/go-client/qdrant"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// sanitizeUTF8 ensures the string contains only valid UTF-8 characters.
// Invalid sequences are replaced with the Unicode replacement character.
func sanitizeUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

// qdrantMinPrefixVersion is the first Qdrant release whose MatchPrefix filter
// Search relies on; older servers reject it with InvalidArgument.
const qdrantMinPrefixVersion = "1.19.0"

type QdrantStore struct {
	client         *qdrant.Client
	collectionName string
	dimensions     int
	apiKey         string
}

// qdrantScrollPageSize is the number of points requested per Scroll page in
// scrollPages. Pages after the first are requested with the next-page offset
// returned by the server, so the page size bounds only the size of one gRPC
// response, not how many points are visited.
const qdrantScrollPageSize = 10000

// scrollPages visits every point of the collection (or of the filtered set
// when filter is non-nil) by paging Scroll with the server-returned next-page
// offset, handing each page to visit as it arrives. The high-level client
// Scroll method returns only one page's points and hides NextPageOffset;
// ScrollAndOffset exposes it so listings can stop when the server returns a
// nil offset (end of the collection) or an empty page instead of mistaking
// one page for the whole collection.
//
// Pages are not retained: visit must copy whatever it needs out of the
// points before returning. Collections can hold millions of points, so
// accumulating them would cost hundreds of megabytes per listing.
// payloadFields selects the payload projection; it must include "file_path".
// A non-nil error from visit stops the scroll and is returned unchanged.
func (s *QdrantStore) scrollPages(ctx context.Context, filter *qdrant.Filter, payloadFields []string, visit func(points []*qdrant.RetrievedPoint) error) error {
	var offset *qdrant.PointId
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		points, next, err := s.client.ScrollAndOffset(ctx, &qdrant.ScrollPoints{
			CollectionName: s.collectionName,
			Filter:         filter,
			Offset:         offset,
			Limit:          qdrant.PtrOf(uint32(qdrantScrollPageSize)),
			WithPayload:    qdrant.NewWithPayloadInclude(payloadFields...),
		})
		if err != nil {
			return fmt.Errorf("failed to scroll points: %w", err)
		}
		if len(points) > 0 {
			if err := visit(points); err != nil {
				return err
			}
		}
		if len(points) == 0 || next == nil {
			return nil
		}
		offset = next
	}
}

func parseHost(endpoint string) string {
	host := strings.TrimPrefix(endpoint, "http://")
	host = strings.TrimPrefix(host, "https://")

	if idx := strings.Index(host, ":"); idx != -1 {
		host = host[:idx]
	}

	if idx := strings.Index(host, "/"); idx != -1 {
		host = host[:idx]
	}

	return host
}

func NewQdrantStore(ctx context.Context, endpoint string, port int, useTLS bool, collection, apiKey string, dimensions int) (*QdrantStore, error) {
	host := parseHost(endpoint)

	if port <= 0 {
		port = 6334
	}

	client, err := qdrant.NewClient(&qdrant.Config{
		Host:   host,
		Port:   port,
		UseTLS: useTLS,
		APIKey: apiKey,
		GrpcOptions: []grpc.DialOption{
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64 * 1024 * 1024)),
			// No TXT service-config lookup per connect: WSL's DNS drops TXT
			// queries, which cost 10 s on every client open.
			grpc.WithDisableServiceConfig(),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create Qdrant client: %w", err)
	}

	store := &QdrantStore{
		client:         client,
		collectionName: collection,
		dimensions:     dimensions,
		apiKey:         apiKey,
	}

	if err := store.ensureCollection(ctx); err != nil {
		_ = client.Close()
		return nil, err
	}

	return store, nil
}

func (s *QdrantStore) ensureCollection(ctx context.Context) error {
	exists, err := s.client.CollectionExists(ctx, s.collectionName)
	if err != nil {
		return fmt.Errorf("failed to check collection existence: %w", err)
	}

	if !exists {
		if s.dimensions <= 0 {
			return fmt.Errorf("dimensions must be positive, got: %d", s.dimensions)
		}
		err = s.client.CreateCollection(ctx, &qdrant.CreateCollection{
			CollectionName: s.collectionName,
			VectorsConfig: qdrant.NewVectorsConfig(&qdrant.VectorParams{
				Size:     uint64(s.dimensions),
				Distance: qdrant.Distance_Cosine,
			}),
		})
		if err != nil {
			return fmt.Errorf("failed to create collection: %w", err)
		}
	}

	info, err := s.client.GetCollectionInfo(ctx, s.collectionName)
	if err != nil {
		log.Printf("Warning: failed to read Qdrant payload indexes: %v", err)
		return nil
	}
	for _, field := range []string{"content_hash", "file_path"} {
		index := info.GetPayloadSchema()[field]
		params := index.GetParams().GetKeywordIndexParams()
		if index != nil && index.GetDataType() == qdrant.PayloadSchemaType_Keyword &&
			(field != "file_path" || params.GetPrefix() != nil) {
			continue
		}
		if index != nil && index.GetDataType() != qdrant.PayloadSchemaType_Keyword {
			log.Printf("Warning: Qdrant payload index %s is %s; leaving it unchanged", field, index.GetDataType())
			continue
		}
		// Upgrade in place: prefix keyword indexes retain exact-match lookups.
		keyword := &qdrant.KeywordIndexParams{}
		if params != nil {
			keyword = proto.Clone(params).(*qdrant.KeywordIndexParams)
		}
		if field == "file_path" {
			keyword.Prefix = &qdrant.KeywordPrefixParams{}
		}
		_, err := s.client.CreateFieldIndex(ctx, &qdrant.CreateFieldIndexCollection{
			CollectionName: s.collectionName,
			FieldName:      field,
			FieldType:      qdrant.PtrOf(qdrant.FieldType_FieldTypeKeyword),
			FieldIndexParams: &qdrant.PayloadIndexParams{
				IndexParams: &qdrant.PayloadIndexParams_KeywordIndexParams{KeywordIndexParams: keyword},
			},
			Wait: qdrant.PtrOf(!exists || field != "file_path"),
		})
		if err != nil {
			log.Printf("Warning: failed to ensure Qdrant %s keyword index: %v", field, err)
		}
	}

	return nil
}

func sanitizeCollectionName(path string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '\\', ':', '/':
			return '_'
		}
		return r
	}, path)
}

func SanitizeCollectionName(path string) string {
	return sanitizeCollectionName(path)
}

func (s *QdrantStore) getUUIDForChunk(chunkID string) uuid.UUID {
	namespace := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	return uuid.NewSHA1(namespace, []byte(chunkID))
}

// qdrantUpsertBatchSize bounds the number of points sent in one Upsert so a
// cross-file batch of chunks stays within a reasonable gRPC message size.
const qdrantUpsertBatchSize = 512

func (s *QdrantStore) SaveChunks(ctx context.Context, chunks []Chunk) error {
	for start := 0; start < len(chunks); start += qdrantUpsertBatchSize {
		end := start + qdrantUpsertBatchSize
		if end > len(chunks) {
			end = len(chunks)
		}
		if err := s.upsertChunks(ctx, chunks[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (s *QdrantStore) upsertChunks(ctx context.Context, chunks []Chunk) error {
	if len(chunks) == 0 {
		return nil
	}

	points := make([]*qdrant.PointStruct, 0, len(chunks))
	for _, chunk := range chunks {
		payload, err := s.buildChunkPayload(chunk)
		if err != nil {
			return fmt.Errorf("failed to build payload: %w", err)
		}

		pointID := s.getUUIDForChunk(chunk.ID)

		points = append(points, &qdrant.PointStruct{
			Id:      qdrant.NewID(pointID.String()),
			Vectors: qdrant.NewVectors(chunk.Vector...),
			Payload: payload,
		})
	}

	_, err := s.client.Upsert(ctx, &qdrant.UpsertPoints{
		CollectionName: s.collectionName,
		Points:         points,
	})
	if err != nil {
		return fmt.Errorf("failed to upsert points: %w", err)
	}

	return nil
}

func (s *QdrantStore) buildChunkPayload(chunk Chunk) (map[string]*qdrant.Value, error) {
	payload := make(map[string]*qdrant.Value)

	filePathVal, err := qdrant.NewValue(chunk.FilePath)
	if err != nil {
		return nil, fmt.Errorf("failed to create file_path value: %w", err)
	}

	startLineVal, err := qdrant.NewValue(int64(chunk.StartLine))
	if err != nil {
		return nil, fmt.Errorf("failed to create start_line value: %w", err)
	}

	endLineVal, err := qdrant.NewValue(int64(chunk.EndLine))
	if err != nil {
		return nil, fmt.Errorf("failed to create end_line value: %w", err)
	}

	contentVal, err := qdrant.NewValue(sanitizeUTF8(chunk.Content))
	if err != nil {
		return nil, fmt.Errorf("failed to create content value: %w", err)
	}

	hashVal, err := qdrant.NewValue(chunk.Hash)
	if err != nil {
		return nil, fmt.Errorf("failed to create hash value: %w", err)
	}

	updatedAtVal, err := qdrant.NewValue(chunk.UpdatedAt.Format(time.RFC3339))
	if err != nil {
		return nil, fmt.Errorf("failed to create updated_at value: %w", err)
	}

	payload["file_path"] = filePathVal
	payload["start_line"] = startLineVal
	payload["end_line"] = endLineVal
	payload["content"] = contentVal
	payload["hash"] = hashVal
	payload["updated_at"] = updatedAtVal

	if chunk.FileHash != "" {
		fileHashVal, err := qdrant.NewValue(chunk.FileHash)
		if err != nil {
			return nil, fmt.Errorf("failed to create file_hash value: %w", err)
		}
		payload["file_hash"] = fileHashVal
	}

	if chunk.ContentHash != "" {
		contentHashVal, err := qdrant.NewValue(chunk.ContentHash)
		if err != nil {
			return nil, fmt.Errorf("failed to create content_hash value: %w", err)
		}
		payload["content_hash"] = contentHashVal
	}

	return payload, nil
}

func (s *QdrantStore) DeleteByFile(ctx context.Context, filePath string) error {
	filter := &qdrant.Filter{
		Must: []*qdrant.Condition{
			qdrant.NewMatch("file_path", filePath),
		},
	}

	_, err := s.client.Delete(ctx, &qdrant.DeletePoints{
		CollectionName: s.collectionName,
		Points:         qdrant.NewPointsSelectorFilter(filter),
	})
	if err != nil {
		return fmt.Errorf("failed to delete points: %w", err)
	}

	return nil
}

func (s *QdrantStore) Search(ctx context.Context, queryVector []float32, limit int, opts SearchOptions) ([]SearchResult, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be positive, got: %d", limit)
	}

	// Filter before ranking so unrelated projects cannot consume the limit.
	var filter *qdrant.Filter
	// A bare workspace prefix already spans its dedicated collection. Keep
	// its client guard, but avoid a substring scan of every point.
	wholeWorkspace := strings.HasPrefix(s.collectionName, "workspace_") && opts.PathPrefix == strings.TrimPrefix(s.collectionName, "workspace_")+"/"
	if opts.PathPrefix != "" && !wholeWorkspace {
		filter = &qdrant.Filter{Must: []*qdrant.Condition{qdrant.NewMatchPrefix("file_path", opts.PathPrefix)}}
	}
	fetchLimit := limit
	if opts.PathPrefix != "" {
		// Fetch 2x the limit to allow for filtering
		maxInt := int(^uint(0) >> 1)
		if limit > maxInt/2 {
			fetchLimit = maxInt
		} else {
			fetchLimit = limit * 2
		}
	}
	if fetchLimit < 0 {
		return nil, fmt.Errorf("invalid fetch limit: %d", fetchLimit)
	}
	fetchLimitU64 := uint64(fetchLimit)

	request := &qdrant.QueryPoints{
		CollectionName: s.collectionName,
		Query:          qdrant.NewQuery(queryVector...),
		Filter:         filter,
		Limit:          qdrant.PtrOf(fetchLimitU64),
		WithPayload:    qdrant.NewWithPayloadInclude("file_path", "start_line", "end_line", "content", "hash", "updated_at"),
	}
	searchResult, err := s.client.Query(ctx, request)
	if err != nil {
		if filter != nil {
			// Never fall back to an unfiltered query: on a large collection it
			// scans the whole HNSW graph from disk and returns hits outside the
			// requested path (or none), while hiding that the scope was dropped.
			return nil, fmt.Errorf("failed to search within path %q: %w (the server rejected the path filter; path-scoped search needs Qdrant %s or later with a prefix keyword index on file_path)", opts.PathPrefix, err, qdrantMinPrefixVersion)
		}
		return nil, fmt.Errorf("failed to search: %w", err)
	}

	results := make([]SearchResult, 0, len(searchResult))
	for _, point := range searchResult {
		chunk := s.parseChunkPayload(point.Payload)

		// Filter by path prefix if provided
		if opts.PathPrefix != "" && !strings.HasPrefix(chunk.FilePath, opts.PathPrefix) {
			continue
		}

		results = append(results, SearchResult{
			Chunk: *chunk,
			Score: point.Score,
		})

		// Stop once we have enough results
		if len(results) >= limit {
			break
		}
	}

	return results, nil
}

func (s *QdrantStore) parseChunkPayload(payload map[string]*qdrant.Value) *Chunk {
	chunk := &Chunk{}
	if val, ok := payload["file_path"]; ok {
		chunk.FilePath = val.GetStringValue()
	}
	if val, ok := payload["start_line"]; ok {
		chunk.StartLine = int(val.GetIntegerValue())
	}
	if val, ok := payload["end_line"]; ok {
		chunk.EndLine = int(val.GetIntegerValue())
	}
	if val, ok := payload["content"]; ok {
		chunk.Content = val.GetStringValue()
	}
	if val, ok := payload["hash"]; ok {
		chunk.Hash = val.GetStringValue()
	}
	if val, ok := payload["updated_at"]; ok {
		t, err := time.Parse(time.RFC3339, val.GetStringValue())
		if err == nil {
			chunk.UpdatedAt = t
		}
	}
	if val, ok := payload["file_hash"]; ok {
		chunk.FileHash = val.GetStringValue()
	}
	if val, ok := payload["content_hash"]; ok {
		chunk.ContentHash = val.GetStringValue()
	}

	return chunk
}

func (s *QdrantStore) GetDocument(ctx context.Context, filePath string) (*Document, error) {
	filter := &qdrant.Filter{
		Must: []*qdrant.Condition{
			qdrant.NewMatch("file_path", filePath),
		},
	}

	scrollResult, err := s.client.Scroll(ctx, &qdrant.ScrollPoints{
		CollectionName: s.collectionName,
		Filter:         filter,
		Limit:          qdrant.PtrOf(uint32(1000)),
		WithPayload:    qdrant.NewWithPayloadInclude("file_path", "file_hash"),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get document: %w", err)
	}

	if len(scrollResult) == 0 {
		return nil, nil
	}

	// Document metadata lives on chunks. For files with more than 1000
	// chunks, ChunkIDs length is a lower bound, sufficient for skip decisions.
	doc := &Document{
		Path:     filePath,
		ChunkIDs: make([]string, len(scrollResult)),
	}
	for i, point := range scrollResult {
		doc.ChunkIDs[i] = point.GetId().String()
		if doc.Hash == "" {
			// Older points have no file_hash; keep Hash empty so the hash
			// comparison requests re-indexing rather than using a chunk hash.
			doc.Hash = point.GetPayload()["file_hash"].GetStringValue()
		}
	}

	return doc, nil
}

// SaveDocument is a no-op: document metadata is stored in chunk payloads by SaveChunks.
func (s *QdrantStore) SaveDocument(ctx context.Context, doc Document) error {
	return nil
}

// DeleteDocument is a no-op: DeleteByFile removes the chunks and their document metadata.
func (s *QdrantStore) DeleteDocument(ctx context.Context, filePath string) error {
	return nil
}

func (s *QdrantStore) ListDocuments(ctx context.Context) ([]string, error) {
	pathsMap := make(map[string]struct{})
	err := s.scrollPages(ctx, nil, []string{"file_path"}, func(points []*qdrant.RetrievedPoint) error {
		for _, point := range points {
			if val, ok := point.Payload["file_path"]; ok {
				pathsMap[val.GetStringValue()] = struct{}{}
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list documents: %w", err)
	}

	paths := make([]string, 0, len(pathsMap))
	for path := range pathsMap {
		paths = append(paths, path)
	}

	return paths, nil
}

func (s *QdrantStore) Load(ctx context.Context) error {
	return nil
}

func (s *QdrantStore) Persist(ctx context.Context) error {
	return nil
}

func (s *QdrantStore) Close() error {
	return nil
}

func (s *QdrantStore) GetStats(ctx context.Context) (*IndexStats, error) {
	collectionInfo, err := s.client.GetCollectionInfo(ctx, s.collectionName)
	if err != nil {
		return nil, fmt.Errorf("failed to get collection info: %w", err)
	}

	pointsCount := *collectionInfo.PointsCount
	if pointsCount > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("points count %d exceeds maximum int value", pointsCount)
	}

	stats := &IndexStats{
		TotalFiles:  0,
		TotalChunks: int(pointsCount),
		IndexSize:   0,
		LastUpdated: time.Now(),
	}

	return stats, nil
}

func (s *QdrantStore) ListFilesWithStats(ctx context.Context) ([]FileStats, error) {
	fileStats := make(map[string]*FileStats)
	err := s.scrollPages(ctx, nil, []string{"file_path", "start_line", "end_line"}, func(points []*qdrant.RetrievedPoint) error {
		for _, point := range points {
			filePath := ""
			if val, ok := point.Payload["file_path"]; ok {
				filePath = val.GetStringValue()
			}
			if filePath == "" {
				continue
			}
			stat, exists := fileStats[filePath]
			if !exists {
				stat = &FileStats{
					Path:       filePath,
					ChunkCount: 0,
					ModTime:    time.Now(),
				}
				fileStats[filePath] = stat
			}
			stat.ChunkCount++
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list files: %w", err)
	}

	result := make([]FileStats, 0, len(fileStats))
	for _, stat := range fileStats {
		result = append(result, *stat)
	}

	return result, nil
}

func (s *QdrantStore) GetChunksForFile(ctx context.Context, filePath string) ([]Chunk, error) {
	filter := &qdrant.Filter{
		Must: []*qdrant.Condition{
			qdrant.NewMatch("file_path", filePath),
		},
	}

	scrollResult, err := s.client.Scroll(ctx, &qdrant.ScrollPoints{
		CollectionName: s.collectionName,
		Filter:         filter,
		Limit:          qdrant.PtrOf(uint32(10000)),
		WithPayload:    qdrant.NewWithPayloadInclude("file_path", "start_line", "end_line", "content", "hash", "updated_at"),
		WithVectors:    qdrant.NewWithVectors(true),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get chunks: %w", err)
	}

	chunks := make([]Chunk, 0, len(scrollResult))
	for _, point := range scrollResult {
		chunk := s.parseChunkPayload(point.Payload)
		if point.Vectors != nil && point.Vectors.GetVector() != nil {
			if dense := point.Vectors.GetVector().GetDense(); dense != nil {
				chunk.Vector = dense.GetData()
			}
		}
		chunks = append(chunks, *chunk)
	}

	return chunks, nil
}

func (s *QdrantStore) GetAllChunks(ctx context.Context) ([]Chunk, error) {
	scrollResult, err := s.client.Scroll(ctx, &qdrant.ScrollPoints{
		CollectionName: s.collectionName,
		Limit:          qdrant.PtrOf(uint32(100000)),
		WithPayload:    qdrant.NewWithPayloadInclude("file_path", "start_line", "end_line", "content", "hash", "updated_at"),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get all chunks: %w", err)
	}

	chunks := make([]Chunk, 0, len(scrollResult))
	for _, point := range scrollResult {
		chunk := s.parseChunkPayload(point.Payload)
		if point.Vectors != nil && point.Vectors.GetVector() != nil {
			if dense := point.Vectors.GetVector().GetDense(); dense != nil {
				chunk.Vector = dense.GetData()
			}
		}
		chunks = append(chunks, *chunk)
	}

	return chunks, nil
}

// LookupByContentHash searches Qdrant for a point matching the content hash.
func (s *QdrantStore) LookupByContentHash(ctx context.Context, contentHash string) ([]float32, bool, error) {
	if contentHash == "" {
		return nil, false, nil
	}

	filter := &qdrant.Filter{
		Must: []*qdrant.Condition{
			qdrant.NewMatch("content_hash", contentHash),
		},
	}

	scrollResult, err := s.client.Scroll(ctx, &qdrant.ScrollPoints{
		CollectionName: s.collectionName,
		Filter:         filter,
		Limit:          qdrant.PtrOf(uint32(1)),
		WithVectors:    qdrant.NewWithVectors(true),
	})
	if err != nil {
		return nil, false, fmt.Errorf("failed to lookup by content hash: %w", err)
	}

	if len(scrollResult) == 0 {
		return nil, false, nil
	}

	point := scrollResult[0]
	if point.Vectors != nil && point.Vectors.GetVector() != nil {
		if dense := point.Vectors.GetVector().GetDense(); dense != nil {
			return dense.GetData(), true, nil
		}
	}

	return nil, false, nil
}

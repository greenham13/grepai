package indexer

import (
	"context"
	"fmt"
	"log"
	"runtime"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/yoanbernabeu/grepai/embedder"
	"github.com/yoanbernabeu/grepai/framework"
	"github.com/yoanbernabeu/grepai/store"
)

type Indexer struct {
	root           string
	store          store.VectorStore
	embedder       embedder.Embedder
	chunker        *Chunker
	scanner        *Scanner
	processor      *framework.ProcessorRegistry
	lastIndexTime  time.Time
	snapshot       *scanSnapshot
	reconcileScope string
	scanMetadata   func(context.Context) ([]FileMeta, []string, error)
	pending        *pendingJournal
	coverage       *coverageRecord
}

type IndexStats struct {
	FilesIndexed  int
	FilesSkipped  int
	FilesFailed   int // could not be indexed (e.g. embedding failed); left for a later walk
	ChunksCreated int
	FilesRemoved  int
	Duration      time.Duration
	ScannedFiles  []FileMeta // All files found during scan (for reuse by callers)
}

// ProgressInfo contains progress information for indexing
type ProgressInfo struct {
	Current     int    // Current file number (1-indexed)
	Total       int    // Total number of files
	CurrentFile string // Path of current file being processed
}

// ProgressCallback is called for each file during indexing
type ProgressCallback func(info ProgressInfo)

// BatchProgressInfo contains progress information for batch embedding
type BatchProgressInfo struct {
	BatchIndex      int  // Current batch index (0-indexed)
	TotalBatches    int  // Total number of batches
	CompletedChunks int  // Number of chunks completed so far
	TotalChunks     int  // Total number of chunks to embed
	Retrying        bool // True if this is a retry attempt
	Attempt         int  // Retry attempt number (1-indexed, 0 if not retrying)
	StatusCode      int  // HTTP status code when retrying (429 = rate limited, 5xx = server error)
}

// BatchProgressCallback is called for batch embedding progress and retry visibility
type BatchProgressCallback func(info BatchProgressInfo)

func NewIndexer(
	root string,
	st store.VectorStore,
	emb embedder.Embedder,
	chunker *Chunker,
	scanner *Scanner,
	lastIndexTime time.Time,
	processors ...*framework.ProcessorRegistry,
) *Indexer {
	var processor *framework.ProcessorRegistry
	if len(processors) > 0 {
		processor = processors[0]
	}

	snapshot := loadScanSnapshot(root)
	pending := loadPendingJournal(root)
	snapshot.pending = pending
	coverage := loadCoverageRecord(root, snapshot.legacy.built, snapshot.legacy.scope, snapshot.legacy.modTime, pending.unresolved)
	if snapshot.legacy.built {
		// One-time carry-over from a build that kept its receipt and recheck
		// list in the snapshot. The old file is rewritten only after both
		// have a new durable home; until then every start retries.
		seedErr := pending.seed(snapshot.legacy.dirty)
		if seedErr != nil {
			log.Printf("Warning: could not carry over %d pending change(s) for %s: %v", len(snapshot.legacy.dirty), root, seedErr)
		}
		if seedErr == nil && (coverage.adoptedLegacy || coverage.get().Built) {
			snapshot.mu.Lock()
			snapshot.dirty = true
			snapshot.mu.Unlock()
			if err := snapshot.save(true); err != nil {
				log.Printf("Warning: could not rewrite scan snapshot for %s: %v", root, err)
			}
		}
	}
	return &Indexer{
		root:          root,
		store:         st,
		embedder:      emb,
		chunker:       chunker,
		scanner:       scanner,
		processor:     processor,
		lastIndexTime: lastIndexTime,
		snapshot:      snapshot,
		scanMetadata:  scanner.ScanMetadataContext,
		pending:       pending,
		coverage:      coverage,
	}
}

// IndexAll performs a full index of the project (no progress reporting)
func (idx *Indexer) IndexAll(ctx context.Context) (*IndexStats, error) {
	return idx.IndexAllWithProgress(ctx, nil)
}

// IndexAllWithProgress performs a full index with progress reporting
func (idx *Indexer) IndexAllWithProgress(ctx context.Context, onProgress ProgressCallback) (*IndexStats, error) {
	return idx.IndexAllWithBatchProgress(ctx, onProgress, nil)
}

// IndexAllWithBatchProgress performs a full index with both file and batch progress reporting.
// When the embedder implements BatchEmbedder, files are processed in parallel using cross-file batching.
func (idx *Indexer) IndexAllWithBatchProgress(ctx context.Context, onProgress ProgressCallback, onBatchProgress BatchProgressCallback) (*IndexStats, error) {
	start := time.Now()
	stats := &IndexStats{}

	// Scan all files (metadata-only first pass)
	fileMetas, skipped, err := idx.scanner.ScanMetadata()
	if err != nil {
		return nil, fmt.Errorf("failed to scan files: %w", err)
	}
	stats.FilesSkipped = len(skipped)
	stats.ScannedFiles = fileMetas

	// Get existing documents
	existingDocs, err := idx.store.ListDocuments(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list documents: %w", err)
	}

	existingMap := make(map[string]bool)
	for _, doc := range existingDocs {
		existingMap[doc] = true
	}

	idx.snapshot.reconcile(existingMap)

	// Every scanned file is accounted for exactly once: it either still exists
	// (and is removed from existingMap below) or it was deleted from disk and
	// stays in existingMap so it gets removed from the index further down.
	for _, fileMeta := range fileMetas {
		delete(existingMap, fileMeta.Path)
	}

	// Decide which files need (re)indexing. Each file's decision only depends
	// on that file's own document lookup + optional content hash, so this is
	// done concurrently across a bounded worker pool. On large repositories
	// (100k+ files) this phase — not embedding — is often the bottleneck,
	// especially right after a watcher restart or branch switch where every
	// file's mtime looks "new" and must be hashed to check for real changes.
	decisions := make([]fileScanDecision, len(fileMetas))
	var completed atomic.Int64

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(scanWorkerLimit())

	for i := range fileMetas {
		fileMeta := fileMetas[i]
		g.Go(func() error {
			decision, err := idx.decideFileScan(gctx, fileMeta)
			if err != nil {
				return fmt.Errorf("failed to get document %s: %w", fileMeta.Path, err)
			}
			decisions[i] = decision

			if onProgress != nil {
				n := completed.Add(1)
				onProgress(ProgressInfo{
					Current:     int(n),
					Total:       len(fileMetas),
					CurrentFile: fileMeta.Path,
				})
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	// Collect results in original scan order for deterministic output.
	filesToIndex := make([]FileInfo, 0, len(fileMetas))
	for _, decision := range decisions {
		if decision.countAsSkipped {
			stats.FilesSkipped++
		}
		if decision.file != nil {
			filesToIndex = append(filesToIndex, *decision.file)
		}
	}

	// Index files using batch processing if available, otherwise sequentially
	if batchEmbedder, ok := idx.embedder.(embedder.BatchEmbedder); ok && len(filesToIndex) > 0 {
		indexed, chunks, err := idx.indexFilesBatched(ctx, filesToIndex, batchEmbedder, onBatchProgress)
		if err != nil {
			return nil, err
		}
		stats.FilesIndexed = indexed
		stats.ChunksCreated = chunks
	} else if len(filesToIndex) > 0 {
		// Sequential indexing for non-batch embedders (e.g., Ollama)
		total := len(filesToIndex)
		for i, file := range filesToIndex {
			if onBatchProgress != nil {
				onBatchProgress(BatchProgressInfo{
					BatchIndex:      i,
					TotalBatches:    total,
					CompletedChunks: i,
					TotalChunks:     total,
				})
			}
			chunks, err := idx.IndexFile(ctx, file)
			if err != nil {
				log.Printf("Failed to index %s: %v", file.Path, err)
				stats.FilesFailed++
				continue
			}
			stats.FilesIndexed++
			stats.ChunksCreated += chunks
		}
		if onBatchProgress != nil {
			onBatchProgress(BatchProgressInfo{
				BatchIndex:      total,
				TotalBatches:    total,
				CompletedChunks: total,
				TotalChunks:     total,
			})
		}
	}

	// Validate every cleanup candidate before deleting any of them.
	for path := range existingMap {
		if _, err := idx.scanner.AllowsPath(path); err != nil {
			return nil, err
		}
	}
	// Remove deleted files
	for path := range existingMap {
		if _, err := idx.scanner.AllowsPath(path); err != nil {
			return nil, err
		}
		if err := idx.RemoveFile(ctx, path); err != nil {
			log.Printf("Failed to remove %s: %v", path, err)
			continue
		}
		stats.FilesRemoved++
	}

	if err := idx.PersistScanSnapshot(ctx, true); err != nil {
		log.Printf("Warning: %v", err)
	}
	stats.Duration = time.Since(start)
	return stats, nil
}

// fileScanDecision is the outcome of deciding whether a single scanned file
// needs (re)indexing.
type fileScanDecision struct {
	// file is non-nil when the file needs (re)indexing.
	file *FileInfo
	// countAsSkipped mirrors the original sequential bookkeeping: mtime-gated
	// skips and unreadable/binary/oversized files count toward
	// stats.FilesSkipped, but files that are unchanged (same content hash)
	// do not -- matching the pre-existing (sequential) behavior exactly.
	countAsSkipped bool
}

// decideFileScan fetches a file's existing document (if any) and determines
// whether it needs (re)indexing, following the same rules as the original
// sequential loop: an mtime fast-path gate, then a content-hash comparison
// for files that need a closer look. It is safe to call concurrently for
// different files -- snapshot updates are synchronized.
func (idx *Indexer) decideFileScan(ctx context.Context, fileMeta FileMeta) (fileScanDecision, error) {
	return idx.decideFileScanChecked(ctx, fileMeta, false)
}

func (idx *Indexer) decideFileScanChecked(ctx context.Context, fileMeta FileMeta, strict bool) (fileScanDecision, error) {
	allowed, policyErr := idx.scanner.AllowsPath(fileMeta.Path)
	if policyErr != nil {
		return fileScanDecision{}, policyErr
	}
	if !allowed {
		return fileScanDecision{countAsSkipped: true}, nil
	}
	entry, hadSnapshot := idx.snapshot.get(fileMeta.Path)
	// Alias targets can change without changing either link or target metadata.
	if !fileMeta.IsSymlink && hadSnapshot && entry.ModTime == fileMeta.ModTimeNano && entry.Size == fileMeta.Size && entry.Chunks > 0 {
		return fileScanDecision{countAsSkipped: true}, nil
	}

	// Fetch the document once -- used by both the mod-time gate and hash check.
	doc, err := idx.store.GetDocument(ctx, fileMeta.Path)
	if err != nil {
		return fileScanDecision{}, err
	}

	// Skip files modified before lastIndexTime -- but only if they have chunks.
	// Files with no chunks need re-indexing even if their mod_time is old
	// (e.g., a prior indexing run created the document but failed to embed).
	// A snapshot mismatch is evidence of a change, even when its mtime is
	// older than the cutoff (for example a checkout restoring timestamps).
	if !fileMeta.IsSymlink && !hadSnapshot && !idx.lastIndexTime.IsZero() && doc != nil && len(doc.ChunkIDs) > 0 {
		fileModTime := time.Unix(fileMeta.ModTime, 0)
		if fileModTime.Before(idx.lastIndexTime) || fileModTime.Equal(idx.lastIndexTime) {
			idx.snapshot.record(FileInfo{Path: fileMeta.Path, ModTimeNano: fileMeta.ModTimeNano, Size: fileMeta.Size, Hash: doc.Hash}, len(doc.ChunkIDs))
			return fileScanDecision{countAsSkipped: true}, nil
		}
	}

	// Load file content and hash only after metadata filtering.
	file, err := idx.scanner.ScanFile(fileMeta.Path)
	if err != nil {
		if strict || IsPathPolicyError(err) {
			return fileScanDecision{}, err
		}
		log.Printf("Failed to scan %s: %v", fileMeta.Path, err)
		return fileScanDecision{countAsSkipped: true}, nil
	}
	if file == nil {
		return fileScanDecision{countAsSkipped: true}, nil
	}

	if doc != nil && doc.Hash == file.Hash && len(doc.ChunkIDs) > 0 {
		idx.snapshot.record(*file, len(doc.ChunkIDs))
		return fileScanDecision{}, nil // File unchanged and has chunks
	}

	return fileScanDecision{file: file}, nil
}

// scanWorkerLimit returns the number of concurrent workers to use when
// deciding which files need (re)indexing (store lookups + optional hashing).
// This phase mixes store I/O (which may be a network round trip for remote
// backends like Postgres/Qdrant) with local file hashing, so it benefits from
// more concurrency than pure CPU-bound work would need.
func scanWorkerLimit() int {
	n := runtime.GOMAXPROCS(0) * 4
	if n < 8 {
		return 8
	}
	if n > 64 {
		return 64
	}
	return n
}

// fileChunkData holds chunking information for a single file during batch processing.
type fileChunkData struct {
	fileIndex  int // Index in the files slice (for result mapping)
	file       FileInfo
	chunkInfos []ChunkInfo
	lineMap    []int
	source     string
}

// prepareFileChunks processes files by deleting existing chunks and creating new chunks.
// Returns the file data for storage and the file chunks for embedding.
// preparedFileChunks holds the chunking outcome for a single file, produced
// concurrently by prepareFileChunks.
type preparedFileChunks struct {
	fd fileChunkData
	fc embedder.FileChunks
	ok bool // false if the file produced no chunks and should be dropped
}

// prepareFileChunks processes files by deleting existing chunks and creating new chunks.
// Returns the file data for storage and the file chunks for embedding.
//
// Each file is independent (its own store delete + chunk generation), so this
// runs concurrently across a bounded worker pool. On large repositories this
// overlaps per-file store round trips (relevant for remote backends like
// Postgres/Qdrant) with the CPU cost of chunking instead of paying both costs
// strictly one file at a time.
func (idx *Indexer) prepareFileChunks(
	ctx context.Context,
	files []FileInfo,
) ([]fileChunkData, []embedder.FileChunks, error) {
	results := make([]preparedFileChunks, len(files))

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(scanWorkerLimit())

	for i := range files {
		file := files[i]
		g.Go(func() error {
			idx.snapshot.remove(file.Path)
			if err := idx.store.DeleteByFile(gctx, file.Path); err != nil {
				return fmt.Errorf("failed to delete existing chunks for %s: %w", file.Path, err)
			}

			embedContent, lineMap := idx.embeddingContent(gctx, file)
			chunkInfos := idx.chunker.ChunkWithContext(file.Path, embedContent)
			if len(chunkInfos) == 0 {
				return nil
			}

			contents := make([]string, len(chunkInfos))
			for j, c := range chunkInfos {
				contents[j] = c.EmbedContent
			}

			results[i] = preparedFileChunks{
				fd: fileChunkData{
					fileIndex:  i,
					file:       file,
					chunkInfos: chunkInfos,
					lineMap:    lineMap,
					source:     file.Content,
				},
				fc: embedder.FileChunks{
					FileIndex: i,
					Chunks:    contents,
				},
				ok: true,
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, err
	}

	// Collect results in original file order for deterministic output.
	fileData := make([]fileChunkData, 0, len(files))
	fileChunks := make([]embedder.FileChunks, 0, len(files))
	for _, r := range results {
		if !r.ok {
			continue
		}
		fileData = append(fileData, r.fd)
		fileChunks = append(fileChunks, r.fc)
	}

	return fileData, fileChunks, nil
}

// createStoreChunks creates store.Chunk objects from chunk info and embeddings.
func createStoreChunks(chunkInfos []ChunkInfo, embeddings [][]float32, fileHash string, now time.Time) ([]store.Chunk, []string) {
	chunks := make([]store.Chunk, len(chunkInfos))
	chunkIDs := make([]string, len(chunkInfos))

	for i, info := range chunkInfos {
		chunks[i] = store.Chunk{
			ID:          info.ID,
			FilePath:    info.FilePath,
			StartLine:   info.StartLine,
			EndLine:     info.EndLine,
			Content:     info.Content,
			Vector:      embeddings[i],
			Hash:        info.Hash,
			FileHash:    fileHash,
			ContentHash: info.ContentHash,
			UpdatedAt:   now,
		}
		chunkIDs[i] = info.ID
	}

	return chunks, chunkIDs
}

// saveFileData saves chunks and document metadata for a single file.
func (idx *Indexer) saveFileData(ctx context.Context, fd fileChunkData, chunks []store.Chunk, chunkIDs []string) error {
	if err := idx.store.SaveChunks(ctx, chunks); err != nil {
		return fmt.Errorf("failed to save chunks for %s: %w", fd.file.Path, err)
	}

	doc := store.Document{
		Path:     fd.file.Path,
		Hash:     fd.file.Hash,
		ModTime:  time.Unix(fd.file.ModTime, 0),
		ChunkIDs: chunkIDs,
	}

	if err := idx.store.SaveDocument(ctx, doc); err != nil {
		return fmt.Errorf("failed to save document for %s: %w", fd.file.Path, err)
	}

	idx.snapshot.record(fd.file, len(chunkIDs))
	return nil
}

// storeChunkFlushSize is the number of chunks the batched indexing path
// accumulates across files before one SaveChunks call. One store write per
// file made a ~100k-file index do ~100k round trips; buffering across files
// cuts that by two orders of magnitude.
const storeChunkFlushSize = 512

// chunkWriteBuffer accumulates chunks and document records from several
// files and writes them to the store in batches of storeChunkFlushSize
// chunks. A flush saves the chunks first and the documents after, so the
// store never holds a document record whose chunks were not written: a run
// that fails mid-way leaves files without a document, and they are indexed
// again next time, exactly as the per-file path behaves.
type chunkWriteBuffer struct {
	store        store.VectorStore
	pendingChunk []store.Chunk
	pendingDocs  []store.Document
	onSaved      func(store.Document)
}

func (b *chunkWriteBuffer) add(ctx context.Context, chunks []store.Chunk, doc store.Document) error {
	b.pendingChunk = append(b.pendingChunk, chunks...)
	b.pendingDocs = append(b.pendingDocs, doc)
	if len(b.pendingChunk) >= storeChunkFlushSize {
		return b.flush(ctx)
	}
	return nil
}

func (b *chunkWriteBuffer) flush(ctx context.Context) error {
	if len(b.pendingChunk) == 0 && len(b.pendingDocs) == 0 {
		return nil
	}
	if len(b.pendingChunk) > 0 {
		if err := b.store.SaveChunks(ctx, b.pendingChunk); err != nil {
			return fmt.Errorf("failed to save %d chunks for %d files: %w", len(b.pendingChunk), len(b.pendingDocs), err)
		}
	}
	for _, doc := range b.pendingDocs {
		if err := b.store.SaveDocument(ctx, doc); err != nil {
			return fmt.Errorf("failed to save document for %s: %w", doc.Path, err)
		}
		if b.onSaved != nil {
			b.onSaved(doc)
		}
	}
	b.pendingChunk = b.pendingChunk[:0]
	b.pendingDocs = b.pendingDocs[:0]
	return nil
}

// saveFileDataBuffered queues a file's chunks and document record for the
// next batched store write.
func (idx *Indexer) saveFileDataBuffered(ctx context.Context, buf *chunkWriteBuffer, fd fileChunkData, chunks []store.Chunk, chunkIDs []string) error {
	doc := store.Document{
		Path:     fd.file.Path,
		Hash:     fd.file.Hash,
		ModTime:  time.Unix(fd.file.ModTime, 0),
		ChunkIDs: chunkIDs,
	}
	if err := buf.add(ctx, chunks, doc); err != nil {
		return fmt.Errorf("failed to save %s: %w", fd.file.Path, err)
	}
	return nil
}

// wrapBatchProgress creates an embedder.BatchProgress callback from BatchProgressCallback.
func wrapBatchProgress(onProgress BatchProgressCallback) embedder.BatchProgress {
	if onProgress == nil {
		return nil
	}
	return func(batchIndex, totalBatches, completedChunks, totalChunks int, retrying bool, attempt int, statusCode int) {
		onProgress(BatchProgressInfo{
			BatchIndex:      batchIndex,
			TotalBatches:    totalBatches,
			CompletedChunks: completedChunks,
			TotalChunks:     totalChunks,
			Retrying:        retrying,
			Attempt:         attempt,
			StatusCode:      statusCode,
		})
	}
}

// indexFilesBatched indexes multiple files using cross-file batch embedding.
// It collects chunks from all files, forms batches, embeds them in parallel,
// then maps results back and stores them.
func (idx *Indexer) indexFilesBatched(
	ctx context.Context,
	files []FileInfo,
	batchEmb embedder.BatchEmbedder,
	onProgress BatchProgressCallback,
) (filesIndexed int, chunksCreated int, err error) {
	fileData, fileChunks, err := idx.prepareFileChunks(ctx, files)
	if err != nil {
		return 0, 0, err
	}

	if len(fileChunks) == 0 {
		return 0, 0, nil
	}

	// Check embedding cache for content-addressed deduplication
	cache, hasCache := idx.store.(store.EmbeddingCache)
	var totalCacheHits int

	// Pre-fill cached embeddings and filter out fully-cached files
	type preFilled struct {
		fdIndex   int
		vectors   [][]float32
		allCached bool
	}

	var preFilledFiles []preFilled
	var remainingFileData []fileChunkData
	var remainingFileChunks []embedder.FileChunks

	for i, fd := range fileData {
		if !hasCache {
			remainingFileData = append(remainingFileData, fd)
			remainingFileChunks = append(remainingFileChunks, fileChunks[i])
			continue
		}

		vecs := make([][]float32, len(fd.chunkInfos))
		allCached := true
		for j, chunk := range fd.chunkInfos {
			if chunk.ContentHash == "" {
				allCached = false
				continue
			}
			vec, found, err := cache.LookupByContentHash(ctx, chunk.ContentHash)
			if err != nil {
				log.Printf("Warning: cache lookup failed: %v", err)
				allCached = false
				continue
			}
			if found {
				vecs[j] = vec
				totalCacheHits++
			} else {
				allCached = false
			}
		}

		if allCached {
			preFilledFiles = append(preFilledFiles, preFilled{fdIndex: i, vectors: vecs, allCached: true})
		} else {
			remainingFileData = append(remainingFileData, fd)
			remainingFileChunks = append(remainingFileChunks, fileChunks[i])
		}
	}

	if totalCacheHits > 0 {
		log.Printf("Reused %d cached embeddings across %d files", totalCacheHits, len(preFilledFiles))
	}

	// Save fully-cached files immediately
	now := time.Now()
	filesByPath := make(map[string]FileInfo, len(files))
	for _, file := range files {
		filesByPath[file.Path] = file
	}
	buf := &chunkWriteBuffer{store: idx.store, onSaved: func(doc store.Document) {
		idx.snapshot.record(filesByPath[doc.Path], len(doc.ChunkIDs))
	}}
	for _, pf := range preFilledFiles {
		fd := fileData[pf.fdIndex]
		idx.remapChunksToSource(fd.chunkInfos, fd.file.Path, fd.source, fd.lineMap)
		chunks, chunkIDs := createStoreChunks(fd.chunkInfos, pf.vectors, fd.file.Hash, now)
		if err := idx.saveFileDataBuffered(ctx, buf, fd, chunks, chunkIDs); err != nil {
			return filesIndexed, chunksCreated, err
		}
		filesIndexed++
		chunksCreated += len(chunks)
	}

	// Embed remaining (non-cached) files one window at a time and store each
	// window before embedding the next, so a failure late in a large first
	// index keeps everything before it and a restart resumes (F-112).
	windows := formEmbedWindows(remainingFileChunks)
	totalBatches, totalChunks := 0, 0
	for _, w := range windows {
		totalBatches += len(w.batches)
		totalChunks += w.chunks
	}
	batchOffset, chunkOffset := 0, 0
	for _, w := range windows {
		results, err := batchEmb.EmbedBatches(ctx, w.batches, windowBatchProgress(onProgress, batchOffset, totalBatches, chunkOffset, totalChunks))
		if err != nil {
			if flushErr := buf.flush(ctx); flushErr != nil {
				log.Printf("Warning: could not store files embedded before the failure: %v", flushErr)
			}
			return filesIndexed, chunksCreated, fmt.Errorf("failed to embed batches: %w", err)
		}

		fileEmbeddings := embedder.MapResultsToFiles(w.batches, results, len(files))

		for _, fd := range remainingFileData[w.start:w.end] {
			embeddings := fileEmbeddings[fd.fileIndex]
			if len(embeddings) != len(fd.chunkInfos) {
				log.Printf("Warning: embedding count mismatch for %s: got %d, expected %d",
					fd.file.Path, len(embeddings), len(fd.chunkInfos))
				continue
			}
			idx.remapChunksToSource(fd.chunkInfos, fd.file.Path, fd.source, fd.lineMap)
			chunks, chunkIDs := createStoreChunks(fd.chunkInfos, embeddings, fd.file.Hash, now)
			if err := idx.saveFileDataBuffered(ctx, buf, fd, chunks, chunkIDs); err != nil {
				return filesIndexed, chunksCreated, err
			}
			filesIndexed++
			chunksCreated += len(chunks)
		}
		if err := buf.flush(ctx); err != nil {
			return filesIndexed, chunksCreated, err
		}
		if err := idx.PersistScanSnapshot(ctx, false); err != nil {
			log.Printf("Warning: %v", err)
		}
		batchOffset += len(w.batches)
		chunkOffset += w.chunks
	}

	if err := buf.flush(ctx); err != nil {
		return filesIndexed, chunksCreated, err
	}

	return filesIndexed, chunksCreated, nil
}

// embedWindowChunks is the most chunks embedded before their files are
// stored. Small enough that a slow CPU embedder stores progress every few
// minutes, large enough to keep several full batches in flight.
var embedWindowChunks = 8 * embedder.MaxBatchSize

// embedWindow is a run of files, [start,end) in the file list passed to
// formEmbedWindows, embedded and stored together.
type embedWindow struct {
	start, end int
	chunks     int
	batches    []embedder.Batch
}

func formEmbedWindows(files []embedder.FileChunks) []embedWindow {
	var windows []embedWindow
	for start := 0; start < len(files); {
		end, chunks := start, 0
		for end < len(files) && (end == start || chunks+len(files[end].Chunks) <= embedWindowChunks) {
			chunks += len(files[end].Chunks)
			end++
		}
		windows = append(windows, embedWindow{start: start, end: end, chunks: chunks, batches: embedder.FormBatches(files[start:end])})
		start = end
	}
	return windows
}

// windowBatchProgress reports one window's batch progress against the totals
// of the whole run, so the bar does not restart at every window.
func windowBatchProgress(onProgress BatchProgressCallback, batchOffset, totalBatches, chunkOffset, totalChunks int) embedder.BatchProgress {
	report := wrapBatchProgress(onProgress)
	if report == nil {
		return nil
	}
	return func(batchIndex, _, completedChunks, _ int, retrying bool, attempt int, statusCode int) {
		report(batchOffset+batchIndex, totalBatches, chunkOffset+completedChunks, totalChunks, retrying, attempt, statusCode)
	}
}

// maxReChunkAttempts is the maximum number of times we'll try to re-chunk
// before giving up on a file.
const maxReChunkAttempts = 3

// IndexFile indexes a single file
func (idx *Indexer) IndexFile(ctx context.Context, file FileInfo) (int, error) {
	// Invalidate before deleting chunks, including failed re-index attempts.
	idx.snapshot.remove(file.Path)
	// Remove existing chunks for this file
	if err := idx.store.DeleteByFile(ctx, file.Path); err != nil {
		return 0, fmt.Errorf("failed to delete existing chunks: %w", err)
	}

	embedContent, lineMap := idx.embeddingContent(ctx, file)

	// Chunk the file
	chunkInfos := idx.chunker.ChunkWithContext(file.Path, embedContent)
	if len(chunkInfos) == 0 {
		return 0, nil
	}

	// Check embedding cache for content-addressed deduplication
	cachedVectors, cacheHits := idx.lookupCachedEmbeddings(ctx, chunkInfos)
	if cacheHits > 0 {
		log.Printf("Reused %d cached embeddings for %s", cacheHits, file.Path)
	}

	// Separate cached and uncached chunks
	var uncachedChunks []ChunkInfo
	for i, chunk := range chunkInfos {
		if _, ok := cachedVectors[i]; !ok {
			uncachedChunks = append(uncachedChunks, chunk)
		}
	}

	// Embed only uncached chunks
	var uncachedVectors [][]float32
	var finalUncachedChunks []ChunkInfo
	if len(uncachedChunks) > 0 {
		var err error
		uncachedVectors, finalUncachedChunks, err = idx.embedWithReChunking(ctx, uncachedChunks)
		if err != nil {
			return 0, fmt.Errorf("failed to embed chunks: %w", err)
		}
	}

	// Merge cached and freshly embedded results
	// If re-chunking happened, the final chunks may differ from original
	// In that case, we use the re-chunked results plus the cached ones
	var vectors [][]float32
	var finalChunks []ChunkInfo

	if cacheHits == 0 {
		// No cache hits - use embedding results directly
		vectors = uncachedVectors
		finalChunks = finalUncachedChunks
	} else if len(uncachedChunks) == 0 {
		// All cached - build vectors and chunks from cache
		vectors = make([][]float32, len(chunkInfos))
		for i := range chunkInfos {
			vectors[i] = cachedVectors[i]
		}
		finalChunks = chunkInfos
	} else {
		// Mix of cached and uncached - merge results
		// Note: if re-chunking changed uncached chunks, we can't easily merge
		// with the original indices. Fall back to simple merge.
		vectors = make([][]float32, 0, len(chunkInfos))
		finalChunks = make([]ChunkInfo, 0, len(chunkInfos))

		uncachedIdx := 0
		for i, chunk := range chunkInfos {
			if vec, ok := cachedVectors[i]; ok {
				vectors = append(vectors, vec)
				finalChunks = append(finalChunks, chunk)
			} else {
				// Check if re-chunking happened (uncachedVectors may have different length)
				if uncachedIdx < len(uncachedVectors) && uncachedIdx < len(finalUncachedChunks) {
					vectors = append(vectors, uncachedVectors[uncachedIdx])
					finalChunks = append(finalChunks, finalUncachedChunks[uncachedIdx])
					uncachedIdx++
				}
			}
		}
		// If re-chunking produced extra sub-chunks, append them
		for ; uncachedIdx < len(uncachedVectors); uncachedIdx++ {
			vectors = append(vectors, uncachedVectors[uncachedIdx])
			finalChunks = append(finalChunks, finalUncachedChunks[uncachedIdx])
		}
	}

	idx.remapChunksToSource(finalChunks, file.Path, file.Content, lineMap)

	// Create store chunks
	now := time.Now()
	chunks, chunkIDs := createStoreChunks(finalChunks, vectors, file.Hash, now)

	// Save chunks
	if err := idx.store.SaveChunks(ctx, chunks); err != nil {
		return 0, fmt.Errorf("failed to save chunks: %w", err)
	}

	// Save document metadata
	doc := store.Document{
		Path:     file.Path,
		Hash:     file.Hash,
		ModTime:  time.Unix(file.ModTime, 0),
		ChunkIDs: chunkIDs,
	}

	if err := idx.store.SaveDocument(ctx, doc); err != nil {
		return 0, fmt.Errorf("failed to save document: %w", err)
	}

	idx.snapshot.record(file, len(chunkIDs))
	return len(chunks), nil
}

// embedWithReChunking attempts to embed chunks, automatically re-chunking
// any chunks that exceed the embedder's context limit.
func (idx *Indexer) embedWithReChunking(ctx context.Context, chunks []ChunkInfo) ([][]float32, []ChunkInfo, error) {
	currentChunks := chunks
	var allVectors [][]float32
	var finalChunks []ChunkInfo

	for attempt := 0; attempt < maxReChunkAttempts; attempt++ {
		contents := make([]string, len(currentChunks))
		for i, c := range currentChunks {
			if c.EmbedContent != "" {
				contents[i] = c.EmbedContent
			} else {
				contents[i] = c.Content
			}
		}

		vectors, err := idx.embedder.EmbedBatch(ctx, contents)
		if err == nil {
			// Success! Append all results
			allVectors = append(allVectors, vectors...)
			finalChunks = append(finalChunks, currentChunks...)
			return allVectors, finalChunks, nil
		}

		// Check if it's a context length error
		ctxErr := embedder.AsContextLengthError(err)
		if ctxErr == nil {
			// Not a context length error, return the original error
			return nil, nil, err
		}

		// Re-chunk the problematic chunk
		failedIndex := ctxErr.ChunkIndex
		if failedIndex < 0 || failedIndex >= len(currentChunks) {
			return nil, nil, fmt.Errorf("invalid chunk index %d from context length error", failedIndex)
		}

		failedChunk := currentChunks[failedIndex]
		log.Printf("Re-chunking %s chunk %d (attempt %d/%d): context limit exceeded",
			failedChunk.FilePath, failedIndex, attempt+1, maxReChunkAttempts)

		// Embed all chunks before the failed one (they should work)
		if failedIndex > 0 {
			beforeContents := make([]string, failedIndex)
			for i := 0; i < failedIndex; i++ {
				if currentChunks[i].EmbedContent != "" {
					beforeContents[i] = currentChunks[i].EmbedContent
				} else {
					beforeContents[i] = currentChunks[i].Content
				}
			}
			beforeVectors, err := idx.embedder.EmbedBatch(ctx, beforeContents)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to embed chunks before failed index: %w", err)
			}
			allVectors = append(allVectors, beforeVectors...)
			finalChunks = append(finalChunks, currentChunks[:failedIndex]...)
		}

		// Re-chunk the failed chunk
		subChunks := idx.chunker.ReChunk(failedChunk, failedIndex)
		if len(subChunks) == 0 {
			return nil, nil, fmt.Errorf("re-chunking produced no chunks for %s", failedChunk.FilePath)
		}

		log.Printf("Split chunk into %d sub-chunks", len(subChunks))

		// Prepare for next iteration: sub-chunks + remaining chunks
		currentChunks = append(subChunks, currentChunks[failedIndex+1:]...)
	}

	return nil, nil, fmt.Errorf("exceeded maximum re-chunk attempts (%d) for file", maxReChunkAttempts)
}

func (idx *Indexer) embeddingContent(ctx context.Context, file FileInfo) (string, []int) {
	if idx.processor == nil {
		return file.Content, nil
	}

	res, err := idx.processor.TransformForEmbedding(ctx, file.Path, file.Content)
	if err != nil {
		log.Printf("Warning: framework embedding transform failed for %s: %v", file.Path, err)
		return file.Content, nil
	}
	framework.LogWarningsOnce(res.Warnings)
	if res.Text == "" {
		return file.Content, nil
	}
	return res.Text, res.GeneratedToSourceLine
}

func (idx *Indexer) remapChunksToSource(chunks []ChunkInfo, filePath, source string, lineMap []int) {
	for i := range chunks {
		startLine, endLine := framework.RemapLineRange(lineMap, chunks[i].StartLine, chunks[i].EndLine)
		snippet := framework.SourceSnippet(source, startLine, endLine)
		if snippet == "" {
			continue
		}
		chunks[i].StartLine = startLine
		chunks[i].EndLine = endLine
		chunks[i].Content = fmt.Sprintf("File: %s\n\n%s", filePath, snippet)
	}
}

// lookupCachedEmbeddings checks if the store implements EmbeddingCache and returns
// cached vectors for chunks with matching content hashes. The returned map maps
// chunk index to cached vector. Chunks not in the map need fresh embedding.
func (idx *Indexer) lookupCachedEmbeddings(ctx context.Context, chunks []ChunkInfo) (map[int][]float32, int) {
	cache, ok := idx.store.(store.EmbeddingCache)
	if !ok {
		return nil, 0
	}

	cached := make(map[int][]float32)
	for i, chunk := range chunks {
		if chunk.ContentHash == "" {
			continue
		}
		vec, found, err := cache.LookupByContentHash(ctx, chunk.ContentHash)
		if err != nil {
			log.Printf("Warning: cache lookup failed for content hash %s: %v", chunk.ContentHash[:8], err)
			continue
		}
		if found {
			cached[i] = vec
		}
	}

	return cached, len(cached)
}

// RemoveFile removes a file from the index
func (idx *Indexer) RemoveFile(ctx context.Context, path string) error {
	idx.snapshot.remove(path)
	if err := idx.store.DeleteByFile(ctx, path); err != nil {
		return fmt.Errorf("failed to delete chunks: %w", err)
	}

	if err := idx.store.DeleteDocument(ctx, path); err != nil {
		return fmt.Errorf("failed to delete document: %w", err)
	}

	return nil
}

// NeedsReindex checks if a file needs reindexing
func (idx *Indexer) NeedsReindex(ctx context.Context, path string, hash string) (bool, error) {
	return idx.needsReindex(ctx, path, hash, nil)
}

// FileNeedsReindex also records verified unchanged content in the scan snapshot.
func (idx *Indexer) FileNeedsReindex(ctx context.Context, file FileInfo) (bool, error) {
	return idx.needsReindex(ctx, file.Path, file.Hash, &file)
}

func (idx *Indexer) needsReindex(ctx context.Context, path string, hash string, file *FileInfo) (bool, error) {
	doc, err := idx.store.GetDocument(ctx, path)
	if err != nil {
		return false, err
	}

	if doc == nil {
		return true, nil
	}

	// Reindex if hash changed OR if document has no chunks (prior indexing failed)
	if doc.Hash != hash || len(doc.ChunkIDs) == 0 {
		return true, nil
	}

	if file != nil {
		idx.snapshot.record(*file, len(doc.ChunkIDs))
	}
	return false, nil
}

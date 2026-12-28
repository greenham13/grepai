package store

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/qdrant/go-client/qdrant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pathSearchServer struct {
	qdrant.UnimplementedPointsServer
	query func(*qdrant.QueryPoints) (*qdrant.QueryResponse, error)
}

func (s *pathSearchServer) Query(_ context.Context, request *qdrant.QueryPoints) (*qdrant.QueryResponse, error) {
	return s.query(request)
}

func TestQdrantSearchPathFilter(t *testing.T) {
	for _, tc := range []struct {
		prefix, collection string
		filter             bool
	}{
		{"", "test_path_filter", false},
		{"ws/", "workspace_ws", false},
		{"ws/", "shared_collection", true},
		{"src/", "folder_collection", true},
		{"ws/project/src", "workspace_ws", true},
		{"ws/project/with space", "workspace_ws", true},
		{"ws/project/日本語", "workspace_ws", true},
	} {
		prefix := tc.prefix
		t.Run(tc.collection+"/"+prefix, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			fail := false
			unsupported := false
			calls := 0
			qdrant.RegisterPointsServer(server, &pathSearchServer{query: func(request *qdrant.QueryPoints) (*qdrant.QueryResponse, error) {
				calls++
				if tc.filter && unsupported && request.GetFilter() == nil {
					t.Errorf("unfiltered whole-collection query after the scoped query was rejected: %v", request)
				}
				if !tc.filter || (fail && request.GetFilter() == nil) {
					wantLimit := uint64(2)
					if prefix != "" {
						wantLimit = 4
					}
					if request.GetFilter() != nil || request.GetLimit() != wantLimit {
						t.Errorf("unscoped request: %v", request)
					}
				} else {
					must := request.GetFilter().GetMust()
					if len(must) != 1 || must[0].GetField().GetKey() != "file_path" || must[0].GetField().GetMatch().GetPrefix() != prefix || request.GetLimit() != 4 {
						t.Errorf("scoped request: %v", request)
					}
				}
				if unsupported && request.GetFilter() != nil {
					return nil, status.Error(codes.InvalidArgument, "prefix unsupported")
				}
				if fail {
					return nil, status.Error(codes.Unavailable, "query failed")
				}
				paths := []string{prefix + "/a.go", prefix + "/b.go"}
				if prefix != "" {
					paths = append([]string{"other/" + prefix + "/wrong.go"}, paths...)
				}
				var points []*qdrant.ScoredPoint
				for _, p := range paths {
					points = append(points, &qdrant.ScoredPoint{Payload: map[string]*qdrant.Value{"file_path": mustCreateValue(t, p)}})
				}
				return &qdrant.QueryResponse{Result: points}, nil
			}})
			t.Cleanup(server.Stop)
			go func() {
				if err := server.Serve(listener); err != nil {
					t.Error(err)
				}
			}()
			client, err := qdrant.NewClient(&qdrant.Config{Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port, SkipCompatibilityCheck: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := client.Close(); err != nil {
					t.Error(err)
				}
			})
			s := &QdrantStore{client: client, collectionName: tc.collection}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			results, err := s.Search(ctx, []float32{1, 0}, 2, SearchOptions{PathPrefix: prefix})
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 2 || results[0].Chunk.FilePath != prefix+"/a.go" || results[1].Chunk.FilePath != prefix+"/b.go" {
				t.Fatalf("wrong results: %+v", results)
			}
			if tc.filter {
				// An old server (before 1.19) rejects MatchPrefix. The scope must
				// not be dropped silently: one call, a visible error naming the path.
				unsupported = true
				calls = 0
				results, err = s.Search(ctx, []float32{1, 0}, 2, SearchOptions{PathPrefix: prefix})
				if err == nil || results != nil || calls != 1 {
					t.Fatalf("rejected scope: calls=%d results=%+v error=%v", calls, results, err)
				}
				for _, want := range []string{"prefix unsupported", prefix, "1.19.0"} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("rejected scope error %q lacks %q", err, want)
					}
				}
				unsupported = false
			}
			fail = true
			calls = 0
			if _, err := s.Search(ctx, []float32{1, 0}, 2, SearchOptions{PathPrefix: prefix}); err == nil || !strings.Contains(err.Error(), "query failed") {
				t.Fatalf("lost query error: %v", err)
			}
			if calls != 1 {
				t.Fatalf("calls=%d want 1: a failed query is never retried without its filter", calls)
			}
		})
	}
}

// Opt in against a local Qdrant; only this unique collection is ever written.
// GREPAI_TEST_QDRANT_PORT selects the gRPC port (default 6334).
func TestQdrantSearchPathFilterLive(t *testing.T) {
	if os.Getenv("GREPAI_TEST_QDRANT") != "1" {
		t.Skip("set GREPAI_TEST_QDRANT=1 for local Qdrant on port 6334")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := "test_grepai_path_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	s, err := NewQdrantStore(ctx, "127.0.0.1", liveQdrantPort(t), false, name, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.client.DeleteCollection(ctx, name); err != nil {
			t.Error(err)
		}
		if err := s.client.Close(); err != nil {
			t.Error(err)
		}
	})
	var points []*qdrant.PointStruct
	add := func(p string, v []float32) {
		payload, err := s.buildChunkPayload(Chunk{FilePath: p})
		if err != nil {
			t.Fatal(err)
		}
		points = append(points, &qdrant.PointStruct{Id: qdrant.NewIDNum(uint64(len(points) + 1)), Vectors: qdrant.NewVectors(v...), Payload: payload})
	}
	for i := 0; i < 100; i++ {
		add(fmt.Sprintf("ws/other/%d.go", i), []float32{1, 0})
	}
	prefixes := []string{"ws/project/src", "ws/project/with space", "ws/project/日本語"}
	for _, prefix := range prefixes {
		add("other/"+prefix+"/wrong.go", []float32{1, 0})
		add(prefix+"/best.go", []float32{0.8, 0.2})
		add(prefix+"/next.go", []float32{0.6, 0.4})
	}
	_, err = s.client.Upsert(ctx, &qdrant.UpsertPoints{CollectionName: name, Wait: qdrant.PtrOf(true), Points: points})
	if err != nil {
		t.Fatal(err)
	}
	// Model an existing collection with the old plain keyword index.
	_, err = s.client.CreateFieldIndex(ctx, &qdrant.CreateFieldIndexCollection{
		CollectionName: name, FieldName: "file_path",
		FieldType: qdrant.PtrOf(qdrant.FieldType_FieldTypeKeyword), Wait: qdrant.PtrOf(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Reopen existing data: no embedding or payload migration is needed.
	if err := s.ensureCollection(ctx); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range append(prefixes, "ws/missing") {
		results, err := s.Search(ctx, []float32{1, 0}, 2, SearchOptions{PathPrefix: prefix})
		if err != nil {
			t.Fatal(err)
		}
		if prefix == "ws/missing" {
			if len(results) != 0 {
				t.Fatalf("missing path returned %+v", results)
			}
			continue
		}
		if len(results) != 2 || results[0].Chunk.FilePath != prefix+"/best.go" || results[1].Chunk.FilePath != prefix+"/next.go" {
			t.Fatalf("%q returned %+v", prefix, results)
		}
	}
	// A partial final token must match; full-text word matching loses it.
	results, err := s.Search(ctx, []float32{1, 0}, 2, SearchOptions{PathPrefix: "ws/project/src/be"})
	if err != nil || len(results) != 1 || results[0].Chunk.FilePath != "ws/project/src/best.go" {
		t.Fatalf("partial filename: %+v %v", results, err)
	}
	pointsByPath, err := s.client.Scroll(ctx, &qdrant.ScrollPoints{
		CollectionName: name,
		Filter:         &qdrant.Filter{Must: []*qdrant.Condition{qdrant.NewMatch("file_path", "ws/project/src/best.go")}},
	})
	if err != nil || len(pointsByPath) != 1 {
		t.Fatalf("exact lookup after upgrade: %+v %v", pointsByPath, err)
	}
	if err := s.ensureCollection(ctx); err != nil {
		t.Fatalf("repeated open: %v", err)
	}
	results, err = s.Search(ctx, []float32{1, 0}, 2, SearchOptions{})
	if err != nil || len(results) != 2 || results[0].Score < 0.99 {
		t.Fatalf("unscoped: %+v %v", results, err)
	}
}

func liveQdrantPort(t *testing.T) int {
	t.Helper()
	port := 6334
	if raw := os.Getenv("GREPAI_TEST_QDRANT_PORT"); raw != "" {
		if _, err := fmt.Sscanf(raw, "%d", &port); err != nil || port <= 0 || port > 65535 {
			t.Fatalf("GREPAI_TEST_QDRANT_PORT=%q is not a port", raw)
		}
	}
	return port
}

// Opt in against a local Qdrant older than 1.19 (GREPAI_TEST_QDRANT_OLD=1):
// the scoped search must fail visibly instead of answering from the whole
// collection. Only this unique collection is ever written.
func TestQdrantSearchPathFilterLiveOldServer(t *testing.T) {
	if os.Getenv("GREPAI_TEST_QDRANT_OLD") != "1" {
		t.Skip("set GREPAI_TEST_QDRANT_OLD=1 for a local Qdrant before 1.19")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := "test_grepai_path_old_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	s, err := NewQdrantStore(ctx, "127.0.0.1", liveQdrantPort(t), false, name, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.client.DeleteCollection(ctx, name); err != nil {
			t.Error(err)
		}
		if err := s.client.Close(); err != nil {
			t.Error(err)
		}
	})
	var points []*qdrant.PointStruct
	for i, p := range []string{"ws/other/a.go", "ws/project/src/best.go"} {
		payload, err := s.buildChunkPayload(Chunk{FilePath: p})
		if err != nil {
			t.Fatal(err)
		}
		points = append(points, &qdrant.PointStruct{Id: qdrant.NewIDNum(uint64(i + 1)), Vectors: qdrant.NewVectors(1, 0), Payload: payload})
	}
	if _, err := s.client.Upsert(ctx, &qdrant.UpsertPoints{CollectionName: name, Wait: qdrant.PtrOf(true), Points: points}); err != nil {
		t.Fatal(err)
	}
	results, err := s.Search(ctx, []float32{1, 0}, 2, SearchOptions{PathPrefix: "ws/project/src"})
	if err == nil || results != nil || !strings.Contains(err.Error(), "1.19.0") {
		t.Fatalf("old server scoped search: results=%+v err=%v", results, err)
	}
	if results, err := s.Search(ctx, []float32{1, 0}, 2, SearchOptions{}); err != nil || len(results) != 2 {
		t.Fatalf("old server unscoped search: %+v %v", results, err)
	}
}

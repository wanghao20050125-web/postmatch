package openai

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/vector"
)

// fakeAPI emulates the subset of the OpenAI API we use.
type fakeAPI struct {
	chatReply  string // JSON content returned by the model
	embedDims  int
	status     int
	lastChat   atomic.Pointer[chatRequest]
	lastAuth   atomic.Pointer[string]
	embedCalls atomic.Int64
}

func (f *fakeAPI) handler(t *testing.T) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		f.lastAuth.Store(&auth)
		if f.status != 0 {
			http.Error(w, "boom", f.status)
			return
		}
		var req chatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("bad chat request: %v", err)
		}
		f.lastChat.Store(&req)
		resp := map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"content": f.chatReply}}},
			"usage":   map[string]any{"total_tokens": 42},
		}
		_ = json.NewEncoder(w).Encode(resp) // test server
	})
	mux.HandleFunc("POST /v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		f.embedCalls.Add(1)
		var req embedRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("bad embed request: %v", err)
		}
		if req.Dimensions != vector.Dim {
			t.Errorf("dimensions param = %d, want %d", req.Dimensions, vector.Dim)
		}
		var data []any
		for i := range req.Input {
			v := make([]float32, f.embedDims)
			v[i%f.embedDims] = 3 // not normalized on purpose
			data = append(data, map[string]any{"index": i, "embedding": v})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data, "usage": map[string]any{"total_tokens": 7}}) // test server
	})
	return mux
}

func newClient(t *testing.T, f *fakeAPI) *Client {
	t.Helper()
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	c, err := New(Config{BaseURL: srv.URL + "/v1/", APIKey: "sk-test", ChatModel: "chat", VisionModel: "vision", EmbedModel: "emb"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestModerateSendsImagesAndParses(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{chatReply: "```json\n{\"allowed\": false, \"labels\": [\"诈骗引流\"], \"reason\": \"引流\"}\n```", embedDims: vector.Dim}
	c := newClient(t, f)
	res, err := c.Moderate(context.Background(), domain.Post{Text: "加我", Images: []string{"https://x/a.jpg"}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Allowed || len(res.Labels) != 1 {
		t.Fatalf("parsed %+v", res)
	}
	req := f.lastChat.Load()
	if req.Model != "vision" || req.ResponseFormat["type"] != "json_object" {
		t.Fatalf("request %+v", req)
	}
	parts, _ := json.Marshal(req.Messages[1].Content) // re-encode to inspect parts
	if !strings.Contains(string(parts), `"image_url":{"url":"https://x/a.jpg"}`) {
		t.Fatalf("image not sent: %s", parts)
	}
	if *f.lastAuth.Load() != "Bearer sk-test" {
		t.Fatal("missing auth header")
	}
}

func TestModerateMissingAllowedIsRetryable(t *testing.T) {
	t.Parallel()
	c := newClient(t, &fakeAPI{chatReply: `{"labels": []}`, embedDims: vector.Dim})
	if _, err := c.Moderate(context.Background(), domain.Post{Text: "x"}); !errors.Is(err, domain.ErrRetryable) {
		t.Fatalf("want retryable, got %v", err)
	}
}

func TestUnderstandEmbedsAndNormalizes(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{chatReply: `{"caption": "一只猫", "tags": ["cat", "pet"]}`, embedDims: vector.Dim}
	c := newClient(t, f)
	u, err := c.Understand(context.Background(), domain.Post{Text: "my cat", Images: []string{"https://x/cat.jpg"}})
	if err != nil {
		t.Fatal(err)
	}
	if u.Caption != "一只猫" || len(u.Embedding) != vector.Dim || u.Tokens != 49 {
		t.Fatalf("got %+v", u)
	}
	if d := vector.Dot(u.Embedding, u.Embedding); d < 0.999 || d > 1.001 {
		t.Fatalf("embedding not normalized: |v|^2=%f", d)
	}
}

func TestWrongEmbeddingDimIsPermanent(t *testing.T) {
	t.Parallel()
	c := newClient(t, &fakeAPI{embedDims: 1536})
	_, err := c.EmbedTexts(context.Background(), []string{"a"})
	if !errors.Is(err, domain.ErrPermanent) || !strings.Contains(err.Error(), "1536") {
		t.Fatalf("want permanent dim error, got %v", err)
	}
}

func TestDecideValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		reply  string
		action domain.Action
		err    error
	}{
		{`{"action":"comment","comment":"好可爱的猫！"}`, domain.ActionComment, nil},
		{`{"action":"comment","comment":"  "}`, domain.ActionLike, nil},
		{`{"action":"ignore"}`, domain.ActionIgnore, nil},
		{`{"action":"repost"}`, "", domain.ErrRetryable},
		{`not json`, "", domain.ErrRetryable},
	}
	for _, tc := range cases {
		c := newClient(t, &fakeAPI{chatReply: tc.reply, embedDims: vector.Dim})
		d, err := c.Decide(context.Background(), domain.DecideRequest{
			Persona:  domain.Persona{Name: "小猫控", Style: "可爱", Interests: []string{"cat"}},
			Memories: []domain.Memory{{Summary: "点赞过作者的猫"}},
		})
		if tc.err != nil {
			if !errors.Is(err, tc.err) {
				t.Fatalf("%s: want %v got %v", tc.reply, tc.err, err)
			}
			continue
		}
		if err != nil || d.Action != tc.action {
			t.Fatalf("%s: got %+v %v", tc.reply, d, err)
		}
	}
}

func TestHTTPErrorClassification(t *testing.T) {
	t.Parallel()
	for status, want := range map[int]error{429: domain.ErrRetryable, 503: domain.ErrRetryable, 401: domain.ErrPermanent, 400: domain.ErrPermanent} {
		c := newClient(t, &fakeAPI{status: status, embedDims: vector.Dim})
		if _, err := c.Decide(context.Background(), domain.DecideRequest{}); !errors.Is(err, want) {
			t.Fatalf("status %d: want %v got %v", status, want, err)
		}
	}
}

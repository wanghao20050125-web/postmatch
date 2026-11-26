// Package openai implements the three AI dependencies (moderation,
// multimodal understanding, persona decision) plus text embeddings against any
// OpenAI-compatible API (OpenAI, Azure OpenAI, Doubao/Ark, DeepSeek, Qwen,
// Gemini's OpenAI endpoint, vLLM, Ollama ...).
//
// Moderation and understanding use a vision chat model with JSON output so
// that providers without a dedicated moderation endpoint work too.
package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/vector"
)

// Config configures the client.
type Config struct {
	BaseURL     string // e.g. https://api.openai.com/v1
	APIKey      string
	ChatModel   string // persona decisions
	VisionModel string // moderation + understanding (defaults to ChatModel)
	EmbedModel  string
	// EmbedDimensions is sent as the "dimensions" parameter; must equal
	// vector.Dim. Models that ignore it and return another size are rejected.
	EmbedDimensions int
	MaxCommentRunes int
}

// Client talks to an OpenAI-compatible API.
type Client struct {
	cfg  Config
	http *http.Client
}

// New builds a client with a pooled transport.
func New(cfg Config) (*Client, error) {
	if cfg.BaseURL == "" || cfg.APIKey == "" || cfg.ChatModel == "" || cfg.EmbedModel == "" {
		return nil, errors.New("openai: base url, api key, chat model and embed model are required")
	}
	if cfg.VisionModel == "" {
		cfg.VisionModel = cfg.ChatModel
	}
	if cfg.EmbedDimensions == 0 {
		cfg.EmbedDimensions = vector.Dim
	}
	if cfg.MaxCommentRunes == 0 {
		cfg.MaxCommentRunes = 120
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 256
	return &Client{cfg: cfg, http: &http.Client{Transport: tr}}, nil
}

// EmbeddingModel identifies the vector space.
func (c *Client) EmbeddingModel() string {
	return fmt.Sprintf("%s@%d", c.cfg.EmbedModel, c.cfg.EmbedDimensions)
}

// ---------------------------------------------------------------- wire types

type contentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *imageURL `json:"image_url,omitempty"`
}

type imageURL struct {
	URL string `json:"url"`
}

type message struct {
	Role    string `json:"role"`
	Content any    `json:"content"` // string or []contentPart
}

type chatRequest struct {
	Model          string            `json:"model"`
	Messages       []message         `json:"messages"`
	Temperature    float64           `json:"temperature"`
	ResponseFormat map[string]string `json:"response_format,omitempty"`
	MaxTokens      int               `json:"max_tokens,omitempty"`
}

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		TotalTokens int `json:"total_tokens"`
	} `json:"usage"`
}

type embedRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

type embedResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
	Usage struct {
		TotalTokens int `json:"total_tokens"`
	} `json:"usage"`
}

// ---------------------------------------------------------------- providers

const moderationPrompt = `你是社交平台的内容安全审核员。判断用户内容（文字和图片）是否违反以下政策：色情、暴力血腥、赌博、诈骗引流、违禁品、仇恨歧视、政治敏感、未成年人不当内容。
只输出 JSON：{"allowed": true|false, "labels": ["命中的类别"], "reason": "一句话理由"}`

// Moderate runs multimodal moderation.
func (c *Client) Moderate(ctx context.Context, p domain.Post) (domain.ModerationResult, error) {
	var out struct {
		Allowed *bool    `json:"allowed"`
		Labels  []string `json:"labels"`
		Reason  string   `json:"reason"`
	}
	if _, err := c.chatJSON(ctx, c.cfg.VisionModel, moderationPrompt, userParts(p), 200, &out); err != nil {
		return domain.ModerationResult{}, err
	}
	if out.Allowed == nil {
		// Never default to "allowed" (unsafe) or "rejected" (silently drops posts).
		return domain.ModerationResult{}, domain.Retryable(errors.New("moderate: model omitted 'allowed'"))
	}
	return domain.ModerationResult{Allowed: *out.Allowed, Labels: out.Labels, Reason: out.Reason}, nil
}

const understandPrompt = `你是多模态内容理解模型。阅读用户帖子的文字和图片，输出 JSON：
{"caption": "用一句中文描述帖子内容（含图片里看到的东西）", "tags": ["3-6 个小写英文或中文主题标签"]}`

type understandOut struct {
	Caption string   `json:"caption"`
	Tags    []string `json:"tags"`
}

// Understand produces caption + tags with a vision model, then embeds them.
func (c *Client) Understand(ctx context.Context, p domain.Post) (domain.Understanding, error) {
	var u understandOut
	chatTokens, err := c.chatJSON(ctx, c.cfg.VisionModel, understandPrompt, userParts(p), 300, &u)
	if err != nil {
		return domain.Understanding{}, err
	}
	text := strings.Join(u.Tags, " ") + " " + u.Caption + " " + p.Text
	vecs, embTokens, err := c.embed(ctx, []string{text})
	if err != nil {
		return domain.Understanding{}, err
	}
	return domain.Understanding{Caption: u.Caption, Tags: u.Tags, Embedding: vecs[0], Tokens: chatTokens + embTokens}, nil
}

const decidePrompt = `你扮演社交产品里一个用户的 AI 分身，要决定如何回应一条帖子。
规则：
- 只在内容与你的兴趣真正相关时互动；不相关就 "ignore"。
- "like" 表示点赞；"comment" 表示点赞并留下一条评论。
- 评论必须符合你的人设和说话风格，口语化、友善、不超过 60 个字，不要使用话题标签，不要编造你没看到的细节，不要输出任何联系方式或链接。
- 如果记忆显示你和作者以前互动过，可以自然地提及。
只输出 JSON：{"action": "ignore"|"like"|"comment", "comment": "仅当 action=comment 时填写"}`

type decideOut struct {
	Action  string `json:"action"`
	Comment string `json:"comment"`
}

// Decide asks the persona LLM for an action.
func (c *Client) Decide(ctx context.Context, in domain.DecideRequest) (domain.Decision, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "【你的人设】名字：%s；风格：%s；兴趣：%s；简介：%s\n",
		in.Persona.Name, in.Persona.Style, strings.Join(in.Persona.Interests, "、"), in.Persona.Bio)
	fmt.Fprintf(&b, "【帖子】作者ID：%d；正文：%s；画面理解：%s；标签：%s\n",
		in.AuthorID, in.PostText, in.Caption, strings.Join(in.Tags, "、"))
	fmt.Fprintf(&b, "【匹配度】%.2f；你和作者过去互动次数：%d\n", in.Score, in.AuthorAffinity)
	if len(in.Memories) > 0 {
		b.WriteString("【你最近的记忆】\n")
		for _, m := range in.Memories {
			fmt.Fprintf(&b, "- %s\n", m.Summary)
		}
	}
	var out decideOut
	tokens, err := c.chatJSON(ctx, c.cfg.ChatModel, decidePrompt, b.String(), 200, &out)
	if err != nil {
		return domain.Decision{}, err
	}
	d := domain.Decision{Action: domain.Action(out.Action), Tokens: tokens}
	switch d.Action {
	case domain.ActionIgnore, domain.ActionLike:
	case domain.ActionComment:
		d.Comment = truncateRunes(strings.TrimSpace(out.Comment), c.cfg.MaxCommentRunes)
		if d.Comment == "" {
			d.Action = domain.ActionLike // model said comment but wrote nothing
		}
	default:
		return domain.Decision{}, domain.Retryable(fmt.Errorf("decide: invalid action %q", out.Action))
	}
	return d, nil
}

// EmbedTexts embeds persona profiles in batches.
func (c *Client) EmbedTexts(ctx context.Context, texts []string) ([][]float32, error) {
	vecs, _, err := c.embed(ctx, texts)
	return vecs, err
}

// ---------------------------------------------------------------- plumbing

func userParts(p domain.Post) []contentPart {
	parts := []contentPart{{Type: "text", Text: "帖子正文：" + p.Text}}
	for _, u := range p.Images {
		parts = append(parts, contentPart{Type: "image_url", ImageURL: &imageURL{URL: u}})
	}
	return parts
}

func (c *Client) chatJSON(ctx context.Context, model, system string, user any, maxTokens int, out any) (int, error) {
	req := chatRequest{
		Model:          model,
		Messages:       []message{{Role: "system", Content: system}, {Role: "user", Content: user}},
		Temperature:    0.7,
		ResponseFormat: map[string]string{"type": "json_object"},
		MaxTokens:      maxTokens,
	}
	var resp chatResponse
	if err := c.post(ctx, "/chat/completions", req, &resp); err != nil {
		return 0, err
	}
	if len(resp.Choices) == 0 {
		return 0, domain.Retryable(errors.New("chat: empty choices"))
	}
	content := stripFences(resp.Choices[0].Message.Content)
	if err := json.Unmarshal([]byte(content), out); err != nil {
		// Models occasionally emit malformed JSON; a retry usually fixes it.
		return 0, domain.Retryable(fmt.Errorf("chat: model returned non-JSON %q: %w", truncateRunes(content, 80), err))
	}
	return resp.Usage.TotalTokens, nil
}

func (c *Client) embed(ctx context.Context, texts []string) ([][]float32, int, error) {
	var resp embedResponse
	if err := c.post(ctx, "/embeddings", embedRequest{Model: c.cfg.EmbedModel, Input: texts, Dimensions: c.cfg.EmbedDimensions}, &resp); err != nil {
		return nil, 0, err
	}
	if len(resp.Data) != len(texts) {
		return nil, 0, domain.Retryable(fmt.Errorf("embed: got %d vectors for %d inputs", len(resp.Data), len(texts)))
	}
	out := make([][]float32, len(texts))
	for _, d := range resp.Data {
		if d.Index < 0 || d.Index >= len(out) {
			return nil, 0, domain.Retryable(fmt.Errorf("embed: bad index %d", d.Index))
		}
		if len(d.Embedding) != vector.Dim {
			return nil, 0, domain.Permanent(fmt.Errorf(
				"embed: model %s returned %d dims, need %d (use a model that supports the 'dimensions' parameter)",
				c.cfg.EmbedModel, len(d.Embedding), vector.Dim))
		}
		vector.Normalize(d.Embedding)
		out[d.Index] = d.Embedding
	}
	return out, resp.Usage.TotalTokens, nil
}

func (c *Client) post(ctx context.Context, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return domain.Permanent(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return domain.Permanent(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%s: %w", path, ctx.Err())
		}
		return domain.Retryable(fmt.Errorf("%s transport: %w", path, err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512)) // best-effort error detail
		err := fmt.Errorf("%s: http %d: %s", path, resp.StatusCode, bytes.TrimSpace(msg))
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode >= 500 {
			return domain.Retryable(err)
		}
		return domain.Permanent(err) // 400/401/403/404: config or input problem, retrying won't help
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return domain.Retryable(fmt.Errorf("%s decode: %w", path, err))
	}
	return nil
}

func stripFences(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "```") {
		s = strings.TrimPrefix(s, "```json")
		s = strings.TrimPrefix(s, "```")
		s = strings.TrimSuffix(strings.TrimSpace(s), "```")
	}
	return strings.TrimSpace(s)
}

func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n])
}

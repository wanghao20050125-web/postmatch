// Package mock implements the external AI dependencies (multimodal
// moderation, multimodal understanding, persona LLM) as deterministic fakes
// with hot-swappable chaos injection (error rate, timeouts, latency).
package mock

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/resilience"
	"github.com/wanghao20050125-web/postmatch/internal/vector"
)

// ChaosConfig controls fault injection. Swapped atomically (copy-on-write).
type ChaosConfig struct {
	ErrorRate   float64       `json:"error_rate"`   // -> retryable 503
	TimeoutRate float64       `json:"timeout_rate"` // -> hang until caller deadline
	LatencyMin  time.Duration `json:"latency_min"`
	LatencyMax  time.Duration `json:"latency_max"`
}

// Chaos is a lock-free, race-free fault injector.
type Chaos struct {
	cfg atomic.Pointer[ChaosConfig]
}

// NewChaos creates a Chaos with cfg.
func NewChaos(cfg ChaosConfig) *Chaos {
	c := &Chaos{}
	c.Set(cfg)
	return c
}

// Set atomically replaces the config.
func (c *Chaos) Set(cfg ChaosConfig) { c.cfg.Store(&cfg) }

// Get returns a copy of the current config.
func (c *Chaos) Get() ChaosConfig { return *c.cfg.Load() }

// ErrInjected is the injected transient failure.
var ErrInjected = errors.New("injected upstream 503")

func (c *Chaos) inject(ctx context.Context) error {
	cfg := c.cfg.Load()
	lat := cfg.LatencyMin
	if span := cfg.LatencyMax - cfg.LatencyMin; span > 0 {
		lat += time.Duration(rand.Int64N(int64(span)))
	}
	if err := resilience.Sleep(ctx, lat); err != nil {
		return err
	}
	r := rand.Float64()
	switch {
	case r < cfg.TimeoutRate:
		<-ctx.Done() // simulate a hung upstream: only the caller's deadline frees us
		return ctx.Err()
	case r < cfg.TimeoutRate+cfg.ErrorRate:
		return domain.Retryable(ErrInjected)
	}
	return nil
}

// Counters records calls per provider and per post (to prove checkpointing).
type Counters struct {
	Moderate   atomic.Int64
	Understand atomic.Int64
	Decide     atomic.Int64
	CostMicros atomic.Int64 // simulated vendor cost in micro-USD

	mu        sync.Mutex
	perPostMU map[int64]int64 // understand calls per post
}

func (c *Counters) incUnderstand(postID int64) {
	c.Understand.Add(1)
	c.mu.Lock()
	if c.perPostMU == nil {
		c.perPostMU = map[int64]int64{}
	}
	c.perPostMU[postID]++
	c.mu.Unlock()
}

// Snapshot is a JSON-friendly view of Counters.
type Snapshot struct {
	Moderate          int64           `json:"moderate"`
	Understand        int64           `json:"understand"`
	Decide            int64           `json:"decide"`
	CostUSD           float64         `json:"cost_usd"`
	UnderstandPerPost map[int64]int64 `json:"understand_per_post"`
}

// Snapshot copies the counters.
func (c *Counters) Snapshot() Snapshot {
	c.mu.Lock()
	per := make(map[int64]int64, len(c.perPostMU))
	for k, v := range c.perPostMU {
		per[k] = v
	}
	c.mu.Unlock()
	return Snapshot{
		Moderate: c.Moderate.Load(), Understand: c.Understand.Load(), Decide: c.Decide.Load(),
		CostUSD: float64(c.CostMicros.Load()) / 1e6, UnderstandPerPost: per,
	}
}

// Simulated vendor prices (see docs/CAPACITY_COST.md).
const (
	costModerationMicros     = 200 // $0.0002 / call (text+image moderation)
	costUnderstandPerImgMic  = 1000
	costUnderstandBaseMicros = 300
	costLLMPer1kTokensMicros = 600 // blended in/out for a small chat model
)

// Suite bundles the three fake providers with independent chaos knobs.
type Suite struct {
	ModerationChaos *Chaos
	UnderstandChaos *Chaos
	DecideChaos     *Chaos
	Counters        *Counters
}

// NewSuite builds a suite with the given default chaos for every provider.
func NewSuite(mod, und, dec ChaosConfig) *Suite {
	return &Suite{
		ModerationChaos: NewChaos(mod), UnderstandChaos: NewChaos(und),
		DecideChaos: NewChaos(dec), Counters: &Counters{},
	}
}

// ChaosFor returns the chaos knob for a provider name.
func (s *Suite) ChaosFor(name string) (*Chaos, bool) {
	switch name {
	case "moderation":
		return s.ModerationChaos, true
	case "understand":
		return s.UnderstandChaos, true
	case "decide", "llm":
		return s.DecideChaos, true
	}
	return nil, false
}

var bannedWords = []string{"spam", "scam", "violence", "gamble", "赌博", "诈骗"}

// Moderate flags posts containing banned words in text or image names.
func (s *Suite) Moderate(ctx context.Context, p domain.Post) (domain.ModerationResult, error) {
	s.Counters.Moderate.Add(1)
	if err := s.ModerationChaos.inject(ctx); err != nil {
		return domain.ModerationResult{}, fmt.Errorf("moderation: %w", err)
	}
	s.Counters.CostMicros.Add(costModerationMicros)
	hay := strings.ToLower(p.Text + " " + strings.Join(p.Images, " "))
	var labels []string
	for _, w := range bannedWords {
		if strings.Contains(hay, w) {
			labels = append(labels, w)
		}
	}
	if len(labels) > 0 {
		return domain.ModerationResult{Allowed: false, Labels: labels, Reason: "policy violation"}, nil
	}
	return domain.ModerationResult{Allowed: true}, nil
}

// Topics is the closed vocabulary the fake vision/text model "recognises".
var Topics = []string{
	"cat", "dog", "travel", "food", "coffee", "coding", "golang", "music", "guitar",
	"football", "basketball", "movie", "anime", "photography", "hiking", "fitness",
	"fashion", "makeup", "finance", "stock", "gaming", "books", "art", "science",
	"space", "cooking", "baking", "car", "tech", "ai",
}

// Understand extracts tags from text and image URLs (the fake "vision" reads
// the topic encoded in the image path) and embeds them.
func (s *Suite) Understand(ctx context.Context, p domain.Post) (domain.Understanding, error) {
	s.Counters.incUnderstand(p.ID)
	if err := s.UnderstandChaos.inject(ctx); err != nil {
		return domain.Understanding{}, fmt.Errorf("understand: %w", err)
	}
	s.Counters.CostMicros.Add(costUnderstandBaseMicros + int64(len(p.Images))*costUnderstandPerImgMic)

	weights := map[string]float32{}
	for _, tok := range vector.Tokenize(p.Text) {
		if slices.Contains(Topics, tok) {
			weights[tok] += 1.0
		} else {
			weights[tok] += 0.15 // non-topic words add a little noise, like real embeddings
		}
	}
	var visual []string
	for _, img := range p.Images {
		for _, tok := range vector.Tokenize(img) {
			if slices.Contains(Topics, tok) {
				weights[tok] += 1.2 // visual evidence weighs more
				visual = append(visual, tok)
			}
		}
	}
	var tags []string
	for tok := range weights {
		if slices.Contains(Topics, tok) {
			tags = append(tags, tok)
		}
	}
	slices.Sort(tags)
	caption := "一条文字动态"
	if len(visual) > 0 {
		caption = fmt.Sprintf("图片中出现了 %s 相关内容", strings.Join(slices.Compact(slices.Sorted(slices.Values(visual))), "、"))
	}
	return domain.Understanding{
		Caption:   caption,
		Tags:      tags,
		Embedding: vector.Embed(weights),
		Tokens:    len(p.Text)/3 + 258*len(p.Images), // ~258 tokens/image is typical for VLMs
	}, nil
}

var styleTemplates = map[string]string{
	"热情": "哇！这条关于%s的分享太棒了，必须给你点个大大的赞！",
	"毒舌": "%s？行吧，这次勉强算你有点品味。",
	"文艺": "在%s里看见了生活的光，谢谢你的分享。",
	"理性": "关于%s，这个角度挺有意思，值得展开聊聊。",
	"可爱": "呜呜%s也太可爱了吧～(｡･ω･｡)",
}

// Styles lists persona speaking styles.
var Styles = []string{"热情", "毒舌", "文艺", "理性", "可爱"}

// Decide simulates the persona LLM: higher similarity and author affinity make
// liking/commenting more likely; comments reflect style and memory.
func (s *Suite) Decide(ctx context.Context, in domain.DecideRequest) (domain.Decision, error) {
	s.Counters.Decide.Add(1)
	if err := s.DecideChaos.inject(ctx); err != nil {
		return domain.Decision{}, fmt.Errorf("decide: %w", err)
	}
	tokens := 120 + len(in.Persona.Bio)/3 + len(in.Caption)/3 + 40*len(in.Memories)
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%d/%d", in.PostID, in.Persona.ID) // hash writes never fail
	jitter := float64(h.Sum64()%1000) / 1000 * 0.2

	p := in.Score + 0.05*float64(min(in.AuthorAffinity, 3))
	d := domain.Decision{Action: domain.ActionIgnore}
	switch {
	case p >= 0.80+jitter:
		topic := "这个"
		if len(in.Tags) > 0 {
			topic = in.Tags[0]
		}
		tpl, ok := styleTemplates[in.Persona.Style]
		if !ok {
			tpl = styleTemplates["理性"]
		}
		c := fmt.Sprintf(tpl, topic)
		if in.AuthorAffinity > 0 && len(in.Memories) > 0 {
			c += " 上次你的分享我也记得哦～"
		}
		d = domain.Decision{Action: domain.ActionComment, Comment: fmt.Sprintf("[%s] %s", in.Persona.Name, c)}
		tokens += 60
	case p >= 0.55+jitter:
		d.Action = domain.ActionLike
	}
	d.Tokens = tokens
	s.Counters.CostMicros.Add(int64(tokens) * costLLMPer1kTokensMicros / 1000)
	return d, nil
}

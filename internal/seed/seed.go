// Package seed generates deterministic demo data: personas and posts.
package seed

import (
	"fmt"
	"math/rand/v2"
	"strings"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
)

// Personas generates n personas; persona i belongs to user i (1-based).
// Embeddings are left empty: the app embeds ProfileText with the configured
// embedding model so personas and posts always share one vector space.
func Personas(n int, seed uint64) []domain.Persona {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([]domain.Persona, n)
	for i := range n {
		k := 2 + r.IntN(3)
		perm := r.Perm(len(mock.Topics))[:k]
		interests := make([]string, k)
		for j, idx := range perm {
			interests[j] = mock.Topics[idx]
		}
		style := mock.Styles[r.IntN(len(mock.Styles))]
		out[i] = domain.Persona{
			ID: int64(i + 1), OwnerID: int64(i + 1),
			Name:      fmt.Sprintf("分身%d", i+1),
			Bio:       fmt.Sprintf("一个%s风格的AI分身，喜欢%s", style, strings.Join(interests, "、")),
			Interests: interests, Style: style,
		}
	}
	return out
}

var fillers = []string{"今天", "周末", "终于", "分享一下", "超级开心", "随手拍", "大家觉得怎么样", "记录生活", "打卡"}

// Post generates a random multimodal post for author.
func Post(r *rand.Rand, author int64, key string, spamRate float64) domain.Post {
	k := 1 + r.IntN(2)
	var words []string
	var images []string
	for range k {
		t := mock.Topics[r.IntN(len(mock.Topics))]
		words = append(words, t)
		if r.IntN(2) == 0 {
			images = append(images, fmt.Sprintf("https://img.mock/%s/%d.jpg", t, r.IntN(1e6)))
		}
	}
	text := fmt.Sprintf("%s %s %s", fillers[r.IntN(len(fillers))], strings.Join(words, " "), fillers[r.IntN(len(fillers))])
	if r.Float64() < spamRate {
		text += " 加我领取福利 scam"
	}
	return domain.Post{IdempotencyKey: key, AuthorID: author, Text: text, Images: images}
}

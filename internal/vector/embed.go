// Package vector provides a deterministic feature-hashing embedder (stand-in
// for a real embedding model) and an in-memory sharded top-K cosine index.
package vector

import (
	"hash/fnv"
	"math"
	"strings"
	"unicode"
)

// Dim is the embedding dimension used across the system.
const Dim = 128

// Tokenize lower-cases and splits text on non-letter/digit runes.
func Tokenize(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

// Embed maps weighted tokens into a unit-length Dim vector using the hashing
// trick with a sign hash. Same tokens => same direction, so posts and personas
// sharing topics get high cosine similarity, which is all the demo needs.
func Embed(weighted map[string]float32) []float32 {
	v := make([]float32, Dim)
	for tok, w := range weighted {
		h := fnv.New64a()
		_, _ = h.Write([]byte(tok)) // hash.Hash.Write never returns an error
		sum := h.Sum64()
		idx := sum % Dim
		sign := float32(1)
		if (sum>>32)&1 == 1 {
			sign = -1
		}
		v[idx] += sign * w
	}
	Normalize(v)
	return v
}

// Normalize scales v to unit length in place (no-op for zero vectors).
func Normalize(v []float32) {
	var s float64
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	if s == 0 {
		return
	}
	inv := float32(1 / math.Sqrt(s))
	for i := range v {
		v[i] *= inv
	}
}

// Dot returns the dot product; for unit vectors it equals cosine similarity.
func Dot(a, b []float32) float32 {
	n := min(len(a), len(b))
	var s float32
	i := 0
	for ; i+4 <= n; i += 4 {
		s += a[i]*b[i] + a[i+1]*b[i+1] + a[i+2]*b[i+2] + a[i+3]*b[i+3]
	}
	for ; i < n; i++ {
		s += a[i] * b[i]
	}
	return s
}

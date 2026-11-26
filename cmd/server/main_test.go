package main

import (
	"flag"
	"testing"
)

func TestApplyEnv(t *testing.T) {
	t.Parallel()
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	addr := fs.String("addr", ":8080", "")
	key := fs.String("llm-api-key", "", "")
	n := fs.Int("topk", 5, "")
	if err := fs.Parse([]string{"-addr", ":9999"}); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"PM_ADDR": ":1111", "PM_LLM_API_KEY": "sk-x", "PM_TOPK": "3"}
	if err := applyEnv(fs, func(k string) (string, bool) { v, ok := env[k]; return v, ok }); err != nil {
		t.Fatal(err)
	}
	if *addr != ":9999" {
		t.Fatalf("explicit flag must win over env, got %s", *addr)
	}
	if *key != "sk-x" || *n != 3 {
		t.Fatalf("env not applied: key=%q topk=%d", *key, *n)
	}
	env["PM_TOPK"] = "abc"
	fs2 := flag.NewFlagSet("t2", flag.ContinueOnError)
	fs2.Int("topk", 5, "")
	if err := applyEnv(fs2, func(k string) (string, bool) { v, ok := env[k]; return v, ok }); err == nil {
		t.Fatal("invalid env value must error")
	}
}

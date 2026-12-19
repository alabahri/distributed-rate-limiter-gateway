package limiter

import "embed"

//go:embed scripts/*.lua
var luaScriptsFS embed.FS

// Script holds an embedded Redis Lua rate limiting script.
type Script struct {
	Name   string
	Source string
}

// LoadScripts returns all embedded atomic Redis Lua scripts keyed by Algorithm.
func LoadScripts() (map[Algorithm]Script, error) {
	files := map[Algorithm]string{
		AlgorithmGCRA:          "scripts/gcra.lua",
		AlgorithmTokenBucket:   "scripts/token_bucket.lua",
		AlgorithmSlidingWindow: "scripts/sliding_window.lua",
	}
	out := make(map[Algorithm]Script, len(files))
	for alg, path := range files {
		raw, err := luaScriptsFS.ReadFile(path)
		if err != nil {
			return nil, err
		}
		out[alg] = Script{Name: string(alg), Source: string(raw)}
	}
	return out, nil
}

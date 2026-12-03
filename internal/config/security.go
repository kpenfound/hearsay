package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
)

// SecurityDigest binds private authorization to the loaded configuration.
// Programmatic configurations receive a digest of their complete serialized value.
func (r Repo) SecurityDigest() (string, error) {
	if r.Digest != "" {
		return r.Digest, nil
	}
	r.Sources = slices.Clone(r.Sources)
	for i := range r.Sources {
		if len(r.Sources[i].Settings) == 0 {
			r.Sources[i].Settings = nil
		}
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return "", fmt.Errorf("encoding authorization configuration: %w", err)
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

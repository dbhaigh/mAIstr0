package shardgroup

import (
	"strings"

	"github.com/maistr0/maistr0/internal/shard"
)

// ModelMatches reports whether actual describes the weights that expected
// names. Name and architecture must match case-insensitively, and the layer
// count, hidden size, KV heads, and head dimension must be equal. File size,
// weights size, quantization, and vocabulary size are compared only when
// expected sets them, so the comparison is not symmetric.
func ModelMatches(expected, actual shard.ModelProfile) bool {
	if !strings.EqualFold(expected.Name, actual.Name) ||
		!strings.EqualFold(expected.Architecture, actual.Architecture) ||
		expected.LayerCount != actual.LayerCount || expected.HiddenSize != actual.HiddenSize ||
		expected.KVHeads != actual.KVHeads || expected.HeadDim != actual.HeadDim {
		return false
	}
	if expected.FileSizeBytes != 0 && expected.FileSizeBytes != actual.FileSizeBytes {
		return false
	}
	if expected.WeightsSizeBytes != 0 && expected.WeightsSizeBytes != actual.WeightsSizeBytes {
		return false
	}
	if expected.Quantization != "" && !strings.EqualFold(expected.Quantization, actual.Quantization) {
		return false
	}
	if expected.VocabSize != 0 && expected.VocabSize != actual.VocabSize {
		return false
	}
	return true
}

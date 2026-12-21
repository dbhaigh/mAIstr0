package syncpage

import "encoding/json"

// JSONSizer measures the length json.Marshal produces for a value without
// keeping the encoding. It reuses one encoder, so it is not safe for
// concurrent use; create one per paging operation.
type JSONSizer struct {
	encoder *json.Encoder
	written *byteCounter
}

type byteCounter int

func (c *byteCounter) Write(data []byte) (int, error) {
	*c += byteCounter(len(data))
	return len(data), nil
}

func NewJSONSizer() *JSONSizer {
	written := new(byteCounter)
	return &JSONSizer{encoder: json.NewEncoder(written), written: written}
}

// Size returns len(json.Marshal(value)).
func (s *JSONSizer) Size(value any) (int, error) {
	*s.written = 0
	if err := s.encoder.Encode(value); err != nil {
		return 0, err
	}
	// Encode appends a newline that json.Marshal does not.
	return int(*s.written) - 1, nil
}

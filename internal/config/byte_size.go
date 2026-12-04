package config

import (
	"fmt"
	"strconv"

	"github.com/dustin/go-humanize"
	"go.yaml.in/yaml/v3"
)

// ByteSize is a YAML byte count accepting integers or human-readable sizes.
type ByteSize struct {
	// Value is the parsed size in bytes.
	Value uint64
}

func (s *ByteSize) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("byte size must be a scalar")
	}

	var (
		value uint64
		err   error
	)
	if node.Tag == "!!int" {
		value, err = strconv.ParseUint(node.Value, 10, 64)
	} else {
		value, err = humanize.ParseBytes(node.Value)
	}
	if err != nil {
		return fmt.Errorf("parse byte size: %w", err)
	}

	s.Value = value

	return nil
}

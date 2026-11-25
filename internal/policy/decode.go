package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

const MaxDocument = 64 << 10

func ReadConfig(path string) (Config, error) {
	if path == "" {
		return Default(), nil
	}
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	return DecodeConfig(f)
}

func DecodeConfig(r io.Reader) (Config, error) {
	var cfg Config
	if err := Decode(r, &cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func DecodeUpdate(r io.Reader) (Update, error) {
	var update Update
	if err := Decode(r, &update); err != nil {
		return Update{}, err
	}
	if update.Expected == 0 {
		return Update{}, &Invalid{Field: "expected", Reason: "a current revision is required"}
	}
	if err := update.Config.Validate(); err != nil {
		return Update{}, err
	}
	return update, nil
}

func Decode(r io.Reader, value any) error {
	data, err := io.ReadAll(io.LimitReader(r, MaxDocument+1))
	if err != nil {
		return fmt.Errorf("read document: %w", err)
	}
	if len(data) > MaxDocument {
		return &Invalid{Field: "document", Reason: "size limit exceeded"}
	}
	if err := uniqueKeys(json.NewDecoder(bytes.NewReader(data))); err != nil {
		return fmt.Errorf("decode document: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("decode document: %w", err)
	}
	return nil
}

func uniqueKeys(decoder *json.Decoder) error {
	if err := walkValue(decoder, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return errors.New("trailing value")
	}
	return nil
}

func walkValue(decoder *json.Decoder, depth int) error {
	if depth >= 24 {
		return errors.New("document nesting limit exceeded")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		keys := make(map[string]struct{})
		for decoder.More() {
			raw, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := raw.(string)
			if !ok {
				return errors.New("expected an object key")
			}
			if _, exists := keys[key]; exists {
				return fmt.Errorf("duplicate object key %q", key)
			}
			keys[key] = struct{}{}
			if err := walkValue(decoder, depth+1); err != nil {
				return err
			}
		}
	case json.Delim('['):
		for decoder.More() {
			if err := walkValue(decoder, depth+1); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err = decoder.Token()
	return err
}

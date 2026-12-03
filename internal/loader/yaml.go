// Package loader implements generic YAML listing, loading, and validation functionality.
package loader

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/goccy/go-yaml"
)

func LoadYAMLBytes[T any](data []byte, target *T, validate bool) error {
	if err := yaml.UnmarshalWithOptions(data, target, yaml.DisallowUnknownField()); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}
	if validate {
		if err := validator.New().Struct(target); err != nil {
			return fmt.Errorf("validate: %w", err)
		}
	}
	return nil
}

func LoadYAMLFile[T any](path string, target *T, validate bool) error {
	data, err := os.ReadFile(path) //nolint:gosec // no file inclusion risk (G304)
	if err != nil {
		return err
	}
	if err := LoadYAMLBytes(data, target, validate); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func ListYAMLFiles(dir string) ([]string, error) {
	var yamls []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".yaml") {
			return nil
		}
		yamls = append(yamls, path)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(yamls) == 0 {
		return nil, fmt.Errorf("no .yaml files found in directory %s", dir)
	}
	return yamls, nil
}

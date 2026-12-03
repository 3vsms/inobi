package config

import (
	"path/filepath"
	"strings"
)

// resolvePaths makes relative paths relative to base, the config file's directory.
func resolvePaths(cfg *Config, base string) {
	paths := []*string{
		&cfg.Rules.Directory,
		&cfg.Functions.Directory,
		&cfg.Scopes.Directory,
		&cfg.State.Directory,
		&cfg.Logging.Path,
		&cfg.GeoIP.Path,
	}
	if f := cfg.Input.File; f != nil {
		paths = append(paths, &f.Path)
	}
	if s := cfg.Input.Socket; s != nil {
		paths = append(paths, &s.Path)
		if t := s.TLS; t != nil {
			paths = append(paths, &t.CertFile, &t.KeyFile, &t.CAFile)
		}
	}
	if k := cfg.Input.Kafka; k != nil {
		paths = append(paths, clientTLSPaths(k.TLS)...)
	}
	for i := range cfg.Outputs {
		o := &cfg.Outputs[i]
		if o.File != nil {
			paths = append(paths, &o.File.Path)
		}
		if o.Socket != nil {
			paths = append(paths, &o.Socket.Path)
			paths = append(paths, clientTLSPaths(o.Socket.TLS)...)
		}
		if o.Kafka != nil {
			paths = append(paths, clientTLSPaths(o.Kafka.TLS)...)
		}
		if o.HTTP != nil {
			paths = append(paths, clientTLSPaths(o.HTTP.TLS)...)
		}
	}
	for _, p := range paths {
		*p = resolvePath(*p, base)
	}
}

func clientTLSPaths(t *ClientTLSConfig) []*string {
	if t == nil {
		return nil
	}
	return []*string{&t.CertFile, &t.KeyFile, &t.CAFile}
}

func resolvePath(p, base string) string {
	// "@" is a Linux abstract unix socket, not a file.
	if p == "" || filepath.IsAbs(p) || strings.HasPrefix(p, "@") {
		return p
	}
	return filepath.Join(base, p)
}

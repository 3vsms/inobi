package config

import (
	"encoding/json"
	"time"
)

type jsonDuration time.Duration

func (d jsonDuration) MarshalText() ([]byte, error) {
	return []byte(time.Duration(d).String()), nil
}

func (c Config) MarshalJSON() ([]byte, error) {
	type plain Config
	type wire struct {
		plain

		ShutdownTimeout jsonDuration `json:"shutdown_timeout,omitempty"`
	}
	return json.Marshal(wire{plain(c), jsonDuration(c.ShutdownTimeout)})
}

func (s StateConfig) MarshalJSON() ([]byte, error) {
	type plain StateConfig
	type wire struct {
		plain

		FlushInterval jsonDuration `json:"flush_interval,omitempty"`
	}
	return json.Marshal(wire{plain(s), jsonDuration(s.FlushInterval)})
}

func (t ThrottleConfig) MarshalJSON() ([]byte, error) {
	type plain ThrottleConfig
	type wire struct {
		plain

		Period jsonDuration `json:"period,omitempty"`
	}
	return json.Marshal(wire{plain(t), jsonDuration(t.Period)})
}

func (h HTTPOutputConfig) MarshalJSON() ([]byte, error) {
	type plain HTTPOutputConfig
	type wire struct {
		plain

		Timeout jsonDuration `json:"timeout,omitempty"`
	}
	return json.Marshal(wire{plain(h), jsonDuration(h.Timeout)})
}

func (r RiskDefaults) MarshalJSON() ([]byte, error) {
	type plain RiskDefaults
	type wire struct {
		plain

		TTL jsonDuration `json:"ttl,omitempty"`
	}
	return json.Marshal(wire{plain(r), jsonDuration(r.TTL)})
}

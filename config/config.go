package config

import (
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/knadh/koanf/parsers/toml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/knadh/koanf/providers/structs"
	"github.com/knadh/koanf/v2"
)

const (
	ConfigTag = "config"
)

type Validate interface {
	Validate() error
}

func LoadBase(configFile string, defaultConfig []byte) (*koanf.Koanf, error) {
	k := koanf.New(".")
	parser := toml.Parser()

	if defaultConfig != nil {
		if err := k.Load(rawbytes.Provider(defaultConfig), parser); err != nil {
			return nil, fmt.Errorf("failed to load default config: %v", err)
		}
	}

	if err := k.Load(file.Provider(configFile), parser); err != nil {
		var pathError *fs.PathError
		if !errors.As(err, &pathError) {
			return nil, fmt.Errorf("failed to load config file: %v", err)
		}
	}

	envProvider := env.Provider("XEN", ".", func(s string) string {
		return strings.Replace(strings.ToLower(
			strings.TrimPrefix(s, "XEN_")), "__", ".", -1)
	})
	if err := k.Load(envProvider, nil); err != nil {
		return nil, fmt.Errorf("failed to load env config: %v", err)
	}

	return k, nil
}

func ApplyDefaultsFromStruct(k *koanf.Koanf, v any) (*koanf.Koanf, error) {
	res := koanf.New(".")
	if err := res.Load(structs.Provider(v, ConfigTag), nil); err != nil {
		return nil, fmt.Errorf("failed to load defaults: %v", err)
	}

	err := res.Merge(k)
	if err != nil {
		return nil, fmt.Errorf("failed to merge defaults: %v", err)
	}
	return res, nil
}

func Unmarshal[T Validate](k *koanf.Koanf) (T, error) {
	var res T
	if err := k.UnmarshalWithConf("", &res, koanf.UnmarshalConf{Tag: ConfigTag}); err != nil {
		return res, fmt.Errorf("failed to unmarshal full config: %v", err)
	}

	if err := res.Validate(); err != nil {
		return res, fmt.Errorf("failed to validate plugin config: %v", err)
	}

	return res, nil
}

func ConfigExists(configFile string) bool {
	_, err := os.Stat(configFile)
	return err == nil
}

package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"
)

type siteWrite struct {
	New    bool
	Before map[string]any
	Fields map[string]any
}

var siteWriteMu sync.Mutex
var pendingSiteWrites = map[string]*siteWrite{}

func stageSiteWrite(name string, before, after map[string]any, added bool) {
	change := pendingSiteWrites[name]
	if change == nil {
		change = &siteWrite{New: added, Before: before, Fields: map[string]any{}}
		pendingSiteWrites[name] = change
	}
	for key, value := range after {
		if !reflect.DeepEqual(value, change.Before[key]) {
			change.Fields[key] = value
		} else {
			delete(change.Fields, key)
		}
	}
	if !change.New && len(change.Fields) == 0 {
		delete(pendingSiteWrites, name)
	}
}

func fieldKey(values map[string]any, name string) string {
	for key := range values {
		if strings.EqualFold(key, name) {
			return key
		}
	}
	return name
}

func siteName(values map[string]any) string {
	if name, _ := values[fieldKey(values, "name")].(string); name != "" {
		return name
	}
	name, _ := values[fieldKey(values, "type")].(string)
	return name
}

// YAML/TOML and the typed config may represent the same number with different
// Go integer types. An omitted field is also equivalent to its typed zero value.
func sameConfigValue(a, b any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	if a == nil && b != nil && reflect.ValueOf(b).IsZero() {
		return true
	}
	if b == nil && a != nil && reflect.ValueOf(a).IsZero() {
		return true
	}
	x, xe := json.Marshal(a)
	y, ye := json.Marshal(b)
	return xe == nil && ye == nil && bytes.Equal(x, y)
}

// Called while holding the config file lock. Only changed fields are merged;
// conflicting edits to the same field require a fresh sync instead of winning
// by timing. Error messages deliberately never contain field values.
func writeSiteChanges(filename string, changes map[string]*siteWrite) error {
	info, err := os.Lstat(filename)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("configuration must be a regular file")
	}
	original, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	document := map[string]any{}
	ext := strings.ToLower(filepath.Ext(filename))
	switch ext {
	case ".toml":
		err = toml.Unmarshal(original, &document)
	case ".yaml", ".yml":
		err = yaml.Unmarshal(original, &document)
	default:
		return fmt.Errorf("unsupported configuration format")
	}
	if err != nil {
		return fmt.Errorf("cannot parse current configuration")
	}
	key := fieldKey(document, "sites")
	var rows []map[string]any
	switch values := document[key].(type) {
	case nil:
	case []any:
		for _, value := range values {
			row, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("invalid sites configuration")
			}
			rows = append(rows, row)
		}
	case []map[string]any:
		rows = values
	default:
		return fmt.Errorf("invalid sites configuration")
	}
	index := map[string]int{}
	for i, row := range rows {
		name := siteName(row)
		if _, found := index[name]; name == "" || found {
			return fmt.Errorf("ambiguous site identity in configuration")
		}
		index[name] = i
	}
	for name, change := range changes {
		i, exists := index[name]
		if change.New {
			if exists {
				return fmt.Errorf("site %s was added concurrently; refresh before saving", name)
			}
			row := map[string]any{}
			for k, v := range change.Fields {
				row[k] = v
			}
			rows = append(rows, row)
			index[name] = len(rows) - 1
			continue
		}
		if !exists {
			return fmt.Errorf("site %s was removed concurrently; refresh before saving", name)
		}
		row := rows[i]
		for field, value := range change.Fields {
			actual := fieldKey(row, field)
			current := row[actual]
			if !sameConfigValue(current, change.Before[field]) && !sameConfigValue(current, value) {
				return fmt.Errorf("site %s field %s changed concurrently; refresh before saving", name, field)
			}
			row[actual] = value
		}
	}
	document[key] = rows
	var encoded []byte
	if ext == ".toml" {
		encoded, err = toml.Marshal(document)
	} else {
		encoded, err = yaml.Marshal(document)
	}
	if err != nil {
		return fmt.Errorf("cannot encode updated configuration")
	}
	tmp, err := os.CreateTemp(filepath.Dir(filename), ".ptool-config-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err = tmp.Chmod(info.Mode().Perm()); err != nil {
		return err
	}
	if _, err = tmp.Write(encoded); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	// Cooperating writers hold the same lock. Also detect most external edits;
	// this comparison and rename are not atomic against writers ignoring it.
	latestInfo, err := os.Lstat(filename)
	if err != nil {
		return err
	}
	latest, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	if !os.SameFile(info, latestInfo) || !bytes.Equal(original, latest) {
		return fmt.Errorf("configuration changed during write; refresh before saving")
	}
	if err = os.Rename(tmp.Name(), filename); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(filename))
	if err != nil {
		return fmt.Errorf("configuration replaced but directory sync unavailable: %w", err)
	}
	defer dir.Close()
	if err = dir.Sync(); err != nil {
		return fmt.Errorf("configuration replaced but directory sync failed: %w", err)
	}
	return nil
}

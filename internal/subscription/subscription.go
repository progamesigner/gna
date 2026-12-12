// Package subscription reads what Gná should watch: one source (e.g. Gmail) on one
// account, narrowed by a source-specific filter, signalled to one Huginn trigger. A
// subscription grants no effect.
package subscription

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"
)

type Subscription struct {
	Identity string
	ID       string
	Source   string
	Account  string
	// What the source watches inside the account, e.g. a Gmail label id.
	Filter  string
	Trigger string
}

// ErrDisabled marks a valid record with `enabled: false`.
var ErrDisabled = errors.New("subscription is disabled")

var slug = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func ValidateIdentity(identity string) error {
	if !slug.MatchString(identity) {
		return fmt.Errorf("identity must match %s", slug)
	}
	return nil
}

func (s Subscription) Key() string { return s.Identity + ":" + s.ID }

var fields = []string{"id", "source", "account", "trigger", "enabled"}

// Keys that Obsidian or Muninn add to every note.
var ignored = []string{"title", "tags", "description", "created", "updated", "aliases"}

// FromMap validates decoded frontmatter. filterKeys maps each known source to the key
// that holds its filter, e.g. "gmail" to "label".
func FromMap(m map[string]any, filterKeys map[string]string) (Subscription, error) {
	var s Subscription
	var err error
	if s.Source, err = stringField(m, "source"); err != nil {
		return Subscription{}, err
	}
	filterKey, ok := filterKeys[s.Source]
	if !ok {
		return Subscription{}, fmt.Errorf("unknown source %s", s.Source)
	}
	var unknown []string
	for k := range m {
		if k != filterKey && !slices.Contains(fields, k) && !slices.Contains(ignored, k) {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return Subscription{}, fmt.Errorf("unknown keys: %s", strings.Join(unknown, ", "))
	}
	if s.ID, err = slugField(m, "id"); err != nil {
		return Subscription{}, err
	}
	if s.Account, err = stringField(m, "account"); err != nil {
		return Subscription{}, err
	}
	s.Account = strings.ToLower(s.Account)
	if s.Filter, err = stringField(m, filterKey); err != nil {
		return Subscription{}, err
	}
	if s.Trigger, err = slugField(m, "trigger"); err != nil {
		return Subscription{}, err
	}
	switch enabled := m["enabled"].(type) {
	case nil, bool:
		if enabled == false {
			return s, ErrDisabled
		}
	default:
		return Subscription{}, errors.New("enabled must be true or false")
	}
	return s, nil
}

func stringField(m map[string]any, key string) (string, error) {
	switch v := m[key].(type) {
	case nil:
		return "", fmt.Errorf("missing %s", key)
	case string:
		if v != "" {
			return v, nil
		}
	}
	return "", fmt.Errorf("%s must be a non-empty string", key)
}

func slugField(m map[string]any, key string) (string, error) {
	v, err := stringField(m, key)
	if err == nil && !slug.MatchString(v) {
		err = fmt.Errorf("%s must match %s", key, slug)
	}
	return v, err
}

var frontmatter = regexp.MustCompile(`(?s)\A---\r?\n(.*?)\r?\n---(?:\r?\n|\z)`)

// Frontmatter decodes the YAML block at the top of a Markdown note, the format Muninn
// and Obsidian use. The body is for people and is ignored.
func Frontmatter(text []byte) (map[string]any, error) {
	match := frontmatter.FindSubmatch(text)
	if match == nil {
		return nil, errors.New("no frontmatter block")
	}
	var node yaml.Node
	if err := yaml.NewDecoder(bytes.NewReader(match[1])).Decode(&node); err != nil {
		return nil, fmt.Errorf("invalid YAML: %w", err)
	}
	if len(node.Content) != 1 || node.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("frontmatter must be a mapping")
	}
	var m map[string]any
	if err := node.Decode(&m); err != nil {
		return nil, fmt.Errorf("invalid YAML: %w", err)
	}
	return m, nil
}

// Entry is one record a source found. Err is set when the record cannot be read.
type Entry struct {
	// Identity comes from the trusted source location, never from frontmatter.
	Identity string
	Ref      string
	Fields   map[string]any
	Err      error
}

// Source is a swappable home for subscriptions: a local directory, Muninn notes,
// Notion. An error from List means the source itself is unreachable.
type Source interface {
	List(ctx context.Context) ([]Entry, error)
}

// Directory keeps subscriptions as `*.md` files with frontmatter in one directory.
type Directory struct {
	Path     string
	Identity string
}

func (d Directory) List(context.Context) ([]Entry, error) {
	files, err := os.ReadDir(d.Path)
	if err != nil {
		return nil, err
	}
	var entries []Entry
	for _, f := range files {
		if f.IsDir() || !strings.HasSuffix(f.Name(), ".md") {
			continue
		}
		e := Entry{Identity: d.Identity, Ref: f.Name()}
		text, err := os.ReadFile(filepath.Join(d.Path, f.Name()))
		if err == nil {
			e.Fields, err = Frontmatter(text)
		} else {
			err = fmt.Errorf("cannot read: %w", err)
		}
		e.Err = err
		entries = append(entries, e)
	}
	return entries, nil
}

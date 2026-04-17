package flags

import (
	"context"
	"sync/atomic"
)

// InMemoryFlags — простая in-memory реализация FeatureFlags для dev/тестов.
// В продакшене замените на LaunchDarkly / Unleash / собственный сервис.
type InMemoryFlags struct {
	flags map[string]*atomic.Bool
}

func NewInMemoryFlags() *InMemoryFlags {
	return &InMemoryFlags{
		flags: make(map[string]*atomic.Bool),
	}
}

func (f *InMemoryFlags) Set(flag string, enabled bool) {
	if _, ok := f.flags[flag]; !ok {
		f.flags[flag] = &atomic.Bool{}
	}
	f.flags[flag].Store(enabled)
}

func (f *InMemoryFlags) IsEnabled(_ context.Context, flag string) bool {
	if b, ok := f.flags[flag]; ok {
		return b.Load()
	}
	return false
}

//go:build race

package engine

// The race detector makes the power-loss test about ten times slower, and
// every run without it goes through all the cuts.
const cutStep = 5

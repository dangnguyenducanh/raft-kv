//go:build mutants

package raft

import "os"

// Mutant selects one deliberately broken variant (M1..M10, see SPEC.md
// section 9). It exists only in builds with `-tags mutants`; the mutation
// tests prove that the safety tests notice each bug. Tests may assign it
// between sweeps; the value must not change while a run is in progress.
var Mutant = os.Getenv("RAFTKV_MUTANT")

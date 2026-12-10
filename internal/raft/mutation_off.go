//go:build !mutants

package raft

// Mutant is empty in a normal build: every `if Mutant == "Mx"` guard is a
// constant false and the compiler drops the deliberately broken branch.
const Mutant = ""

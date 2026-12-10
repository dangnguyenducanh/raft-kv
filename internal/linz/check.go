package linz

import (
	"time"

	"github.com/anishathalye/porcupine"
)

// Verdict is Porcupine's answer. Only Ok counts towards "histories checked
// linearizable"; Unknown means the checker timed out and proves nothing.
type Verdict string

const (
	Ok      Verdict = "Ok"
	Illegal Verdict = "Illegal"
	Unknown Verdict = "Unknown"
)

// Check runs Porcupine on a history. The timeout is wall-clock time (it only
// bounds the checker, never the simulation), so this file is the one place of
// the package that imports "time"; scripts/lint_determinism.sh exempts it.
func Check(h []porcupine.Operation, timeout time.Duration) (Verdict, porcupine.LinearizationInfo) {
	res, info := porcupine.CheckOperationsVerbose(Model, h, timeout)
	switch res {
	case porcupine.Ok:
		return Ok, info
	case porcupine.Illegal:
		return Illegal, info
	}
	return Unknown, info
}

// Visualize writes the HTML page that shows why a history is not linearizable.
func Visualize(info porcupine.LinearizationInfo, path string) error {
	return porcupine.VisualizePath(Model, info, path)
}

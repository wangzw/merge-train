// Package modcontract defines contracts between merge-train modules.
package modcontract

// TrainReady is provided by the train module and required by observe so speed
// constructs train before observe and stops observe before train.
type TrainReady interface{}

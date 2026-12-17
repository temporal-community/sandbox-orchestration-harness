//go:build contractnegative

package main

import support "github.com/temporal-community/sandbox-orchestration-harness/examples/native-runtime-support"

var wrongJob support.JobBinding = support.Binding{}
var wrongStop support.ComputeDeletion = support.ProcessStop[support.Binding]{}
var wrongOperation = support.ControlRequest{Operation: 42}
var wrongArtifact = support.Artifact{Bytes: "invalid"}

func main() {}

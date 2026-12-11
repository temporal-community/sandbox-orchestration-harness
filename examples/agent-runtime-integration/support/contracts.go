package nativesupport

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Binding identifies compute and its immutable native package.
type Binding struct {
	ContainerID         string `json:"container_id"`
	JobID               string `json:"job_id"`
	Queue               string `json:"queue"`
	ConfigurationDigest string `json:"configuration_digest"`
	ImageID             string `json:"image_id"`
	PackageSHA256       string `json:"package_sha256"`
}

// JobBinding also identifies the admitted caller package and input.
type JobBinding struct {
	Binding
	JobPackageSHA256 string `json:"job_package_sha256"`
	InputSHA256      string `json:"input_sha256"`
}

// ControlOperation lists the supported guest operations.
type ControlOperation string

const (
	// Identity assigns the provider binding before attachment.
	Identity ControlOperation = "identity"
	// Status reads the current binding and native process observation.
	Status ControlOperation = "status"
	// StopAndObserve stops native descendants without deleting compute.
	StopAndObserve ControlOperation = "stop-and-observe"
	// Launch attaches one new native launch.
	Launch ControlOperation = "launch"
)

// ProcessStop identifies a separately observed native stop.
type ProcessStop[B Binding | JobBinding] struct {
	Binding  B
	LaunchID string
}

// ComputeDeletion records absence of one exact compute resource.
type ComputeDeletion struct {
	ContainerID string
	Absent      bool
}

// Artifact identifies one bounded declared regular output.
type Artifact struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// ConfigurationDigest preserves the provider's original queue/configuration wire hash.
func ConfigurationDigest(queue string, config map[string]string) string {
	data, _ := json.Marshal(struct {
		Queue  string
		Config map[string]string
	}{queue, config})
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// ResourceBinding permits only the two admitted resource identity forms.
type ResourceBinding interface {
	nativeBinding()
}

func (Binding) nativeBinding() {}

// ControlRequest carries one existing guest control and its typed resource identity.
type ControlRequest struct {
	Operation ControlOperation `json:"op"`
	Binding   ResourceBinding  `json:"binding,omitempty"`
}

// Validate refuses operations outside the guest control contract.
func (request ControlRequest) Validate() error {
	switch request.Operation {
	case Identity:
		switch request.Binding.(type) {
		case Binding, JobBinding:
			return nil
		default:
			return fmt.Errorf("identity requires an admitted binding")
		}
	case Status, StopAndObserve:
		if request.Binding == nil {
			return nil
		}
	}
	return fmt.Errorf("unsupported guest control request")
}

// ControlCommand encodes existing guest requests without shell interpolation.
func ControlCommand(request ControlRequest) string {
	if err := request.Validate(); err != nil {
		panic(err)
	}
	data, _ := json.Marshal(request)
	return "/opt/native-demo/venv/bin/python /opt/native-demo/bin/control.py " + base64.StdEncoding.EncodeToString(data)
}

// VerifyStop requires matching resource and launch observations with no remaining processes.
func VerifyStop[B Binding | JobBinding](binding B, beforeText, afterText string) (ProcessStop[B], error) {
	var before, after B
	var first, last struct {
		LaunchID  string `json:"launch_id"`
		Processes []int  `json:"processes"`
	}
	if json.Unmarshal([]byte(beforeText), &before) != nil ||
		json.Unmarshal([]byte(afterText), &after) != nil ||
		json.Unmarshal([]byte(beforeText), &first) != nil ||
		json.Unmarshal([]byte(afterText), &last) != nil ||
		before != binding || after != binding || first.LaunchID != last.LaunchID ||
		last.Processes == nil || len(last.Processes) != 0 {
		return ProcessStop[B]{}, fmt.Errorf("process stop acknowledgement failed")
	}
	return ProcessStop[B]{Binding: binding, LaunchID: last.LaunchID}, nil
}

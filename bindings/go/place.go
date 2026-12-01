package meshcore

import "context"

type RunTaskInput struct {
	Task        RunTaskSpec `json:"task"`
	InputBase64 string      `json:"input_base64"`
	Mode        string      `json:"mode"`
}
type RunTaskSpec struct {
	TaskID      string `json:"task_id"`
	Class       string `json:"class"`
	DeadlineS   uint64 `json:"deadline_s"`
	MaxAttempts uint32 `json:"max_attempts"`
}
type TaskResult struct {
	Status       string `json:"status"`
	ResultBase64 string `json:"result_base64"`
	ServedBy     string `json:"served_by"`
}

type TaskSpec struct {
	TaskID         string         `json:"task_id"`
	Class          string         `json:"class"`
	Resources      Resources      `json:"resources"`
	Limits         Limits         `json:"limits"`
	InputRef       *string        `json:"input_ref,omitempty"`
	OriginDomainID *string        `json:"origin_domain_id,omitempty"`
	InputBytes     *uint64        `json:"input_bytes,omitempty"`
	OCR            *OCRDescriptor `json:"ocr,omitempty"`
}
type OCRDescriptor struct {
	InputType  string  `json:"input_type"`
	InputBytes uint64  `json:"input_bytes"`
	Width      *uint32 `json:"width,omitempty"`
	Height     *uint32 `json:"height,omitempty"`
}
type Resources struct {
	CPUCores            *uint32  `json:"cpu_cores,omitempty"`
	RAMMB               *uint64  `json:"ram_mb,omitempty"`
	GPUVRAMMB           *uint64  `json:"gpu_vram_mb,omitempty"`
	AcceleratorsAllowed []string `json:"accelerators_allowed"`
	DiskMB              *uint64  `json:"disk_mb,omitempty"`
}
type Limits struct {
	DeadlineS   uint64 `json:"deadline_s"`
	MaxAttempts uint32 `json:"max_attempts"`
}
type DeviceLoad struct {
	Accelerator string   `json:"accelerator"`
	Model       *string  `json:"model,omitempty"`
	VRAMFreeMB  *uint64  `json:"vram_free_mb,omitempty"`
	Util        *float64 `json:"util,omitempty"`
}
type PlacementNode struct {
	NodeID           string             `json:"node_id"`
	Name             string             `json:"name"`
	CPUIdle          *float64           `json:"cpu_idle,omitempty"`
	RAMFreeMB        *uint64            `json:"ram_free_mb,omitempty"`
	Accelerators     []DeviceLoad       `json:"accelerators,omitempty"`
	QueueLen         uint32             `json:"queue_len"`
	ClassesSupported []string           `json:"classes_supported,omitempty"`
	Path             string             `json:"path,omitempty"`
	Stale            bool               `json:"stale"`
	JobsPerSecond    map[string]float64 `json:"jobs_per_second,omitempty"`
}
type HopInfo struct {
	LocalHostID string `json:"local_host_id"`
	HopCount    uint8  `json:"hop_count"`
}
type PlaceInput struct {
	Task        TaskSpec        `json:"task"`
	Nodes       []PlacementNode `json:"nodes"`
	HopInfo     HopInfo         `json:"hop_info"`
	FailedNodes []string        `json:"failed_nodes,omitempty"`
}
type Ranked struct {
	NodeID  string   `json:"node_id"`
	Score   float64  `json:"score"`
	Reasons []string `json:"reasons"`
}
type NextAttempt struct {
	TaskID string `json:"task_id"`
	NodeID string `json:"node_id"`
}
type Placement struct {
	Ranked []Ranked     `json:"ranked"`
	Next   *NextAttempt `json:"next"`
}

func (c *Client) Place(ctx context.Context, input PlaceInput) (Placement, error) {
	var result Placement
	if input.Nodes == nil {
		input.Nodes = []PlacementNode{}
	}
	err := c.call(ctx, "/v1/place", input, &result)
	return result, err
}

func (c *Client) RunTask(ctx context.Context, input RunTaskInput) (TaskResult, error) {
	var result TaskResult
	err := c.call(ctx, "/v1/task/run", input, &result)
	return result, err
}

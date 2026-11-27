package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

type WorkflowAdapter struct{ Outbound }

type workflowStep struct {
	Tool      string         `json:"tool"`
	Arguments map[string]any `json:"arguments"`
}

type workflowOperation struct {
	ID          string          `json:"id"`
	Description string          `json:"description"`
	Input       json.RawMessage `json:"inputSchema"`
	Steps       []workflowStep  `json:"steps"`
}

func (w WorkflowAdapter) Describe(_ context.Context, s Service, raw []byte) ([]Tool, error) {
	var manifest struct {
		Operations []workflowOperation `json:"operations"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, err
	}
	if len(manifest.Operations) > 128 {
		return nil, errors.New("too many workflows")
	}
	tools := make([]Tool, 0, len(manifest.Operations))
	seen := make(map[string]bool)
	for _, op := range manifest.Operations {
		if !identifier.MatchString(op.ID) || seen[op.ID] || len(op.Steps) == 0 || len(op.Steps) > 8 {
			return nil, errors.New("invalid workflow identifier or step count")
		}
		if _, err := compileSchema(op.Input); err != nil {
			return nil, err
		}
		for _, step := range op.Steps {
			if len(step.Tool) == 0 || len(step.Tool) > 128 || strings.Contains(step.Tool, "/") {
				return nil, errors.New("invalid workflow step")
			}
		}
		steps, _ := json.Marshal(op.Steps)
		t := Tool{Service: s, Name: toolName(s, op.ID), Operation: op.ID, Description: op.Description, Input: op.Input,
			Path: op.ID, Shape: "unary", State: "disabled", Descriptor: steps}
		t.Digest = operationDigest(t)
		seen[op.ID] = true
		tools = append(tools, t)
	}
	return tools, nil
}

func (w WorkflowAdapter) Invoke(context.Context, Tool, map[string]any) Result {
	return failure("workflow", "GATEWAY_EXECUTOR_REQUIRED", false)
}

func (e *Engine) executeWorkflow(ctx context.Context, p Identity, snapshot *Snapshot, t Tool, input map[string]any) Result {
	var steps []workflowStep
	decoder := json.NewDecoder(strings.NewReader(string(t.Descriptor)))
	decoder.UseNumber()
	if err := decoder.Decode(&steps); err != nil {
		return failure("workflow", "INVALID_WORKFLOW", false)
	}
	history := []any{}
	for i, step := range steps {
		child, ok := snapshot.ToolFor(t.Service.Tenant+"/"+step.Tool, p)
		if !ok || child.Shape != "unary" || child.Service.Protocol == "workflow" {
			return Result{Protocol: "workflow", Code: "WORKFLOW_STEP_UNAVAILABLE", Details: map[string]int{"step": i}}
		}
		resolved, err := resolveMapping(step.Arguments, input, history)
		if err != nil {
			return Result{Protocol: "workflow", Code: "WORKFLOW_MAPPING_FAILED", Details: map[string]int{"step": i}}
		}
		args, _ := resolved.(map[string]any)
		out := e.Call(ctx, p, t.Service.Tenant, child.Name, args, CallOptions{ExpectedDigest: child.Digest})
		if out.Code != "" {
			return Result{Protocol: "workflow", Code: "WORKFLOW_STEP_FAILED", Details: map[string]any{"step": i, "code": out.Code}}
		}
		raw, err := json.Marshal(out.Data)
		if err != nil {
			return failure("workflow", "INVALID_WORKFLOW_RESULT", false)
		}
		var value any
		decode := json.NewDecoder(strings.NewReader(string(raw)))
		decode.UseNumber()
		if err := decode.Decode(&value); err != nil {
			return failure("workflow", "INVALID_WORKFLOW_RESULT", false)
		}
		history = append(history, value)
	}
	return Result{Protocol: "workflow", Data: history[len(history)-1]}
}

func resolveMapping(template, input any, outputs []any) (any, error) {
	switch x := template.(type) {
	case map[string]any:
		if len(x) == 1 {
			if ref, ok := x["$value"].(string); ok {
				return readPointer(map[string]any{"input": input, "outputs": outputs}, ref)
			}
		}
		result := make(map[string]any, len(x))
		for key, value := range x {
			node, err := resolveMapping(value, input, outputs)
			if err != nil {
				return nil, err
			}
			result[key] = node
		}
		return result, nil
	case []any:
		result := make([]any, len(x))
		for i, value := range x {
			node, err := resolveMapping(value, input, outputs)
			if err != nil {
				return nil, err
			}
			result[i] = node
		}
		return result, nil
	default:
		return template, nil
	}
}

func readPointer(value any, pointer string) (any, error) {
	if !strings.HasPrefix(pointer, "/") {
		return nil, errors.New("mapping requires JSON pointer")
	}
	for key := range strings.SplitSeq(pointer[1:], "/") {
		key = strings.NewReplacer("~1", "/", "~0", "~").Replace(key)
		switch node := value.(type) {
		case map[string]any:
			next, ok := node[key]
			if !ok {
				return nil, fmt.Errorf("missing mapping key %q", key)
			}
			value = next
		case []any:
			index, err := strconv.Atoi(key)
			if err != nil || index < 0 || index >= len(node) {
				return nil, errors.New("invalid mapping index")
			}
			value = node[index]
		default:
			return nil, errors.New("mapping traverses a scalar")
		}
	}
	return value, nil
}

package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
)

const (
	tagWorkflow string = "workflow"
	tagOptional string = "optional"
)

type VariablePool struct {
	values sync.Map
}

type VariableKey struct {
	NodeID string
	Key    string
}

func NewVariablePool(nodeConfigs map[string]*NodeConfig) *VariablePool {
	return &VariablePool{}
}

type VariableRecord struct {
	NodeID string          `json:"node_id"`
	Key    string          `json:"key"`
	Value  json.RawMessage `json:"value"`
}

func (p *VariablePool) Dump() (json.RawMessage, error) {
	var records []VariableRecord
	p.values.Range(func(key, value any) bool {
		// TODO: error handling.
		var (
			variableKey   = key.(VariableKey)
			variableBytes = value.(json.RawMessage)
		)
		records = append(records, VariableRecord{
			NodeID: variableKey.NodeID,
			Key:    variableKey.Key,
			Value:  variableBytes,
		})
		return true
	})
	return json.Marshal(records)
}

func (p *VariablePool) Load(data []byte) error {
	var records []VariableRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return err
	}
	p.values.Range(func(key, _ any) bool {
		p.values.Delete(key)
		return true
	})
	for _, record := range records {
		key := VariableKey{
			NodeID: record.NodeID,
			Key:    record.Key,
		}
		p.values.Store(key, record.Value)
	}
	return nil
}

func (p *VariablePool) Set(nodeID, key string, value json.RawMessage) {
	p.values.Store(VariableKey{NodeID: nodeID, Key: key}, value)
}

func Set(ctx context.Context, nodeID, key string, value any) error {
	workflowRun, err := extractWorkflowRun(ctx)
	if err != nil {
		return err
	}
	bytes, err := json.Marshal(value)
	if err != nil {
		return err
	}
	workflowRun.pool.Set(nodeID, key, bytes)
	return nil
}

func Get[T any](ctx context.Context, key string) (T, error) {
	var zero T
	workflowRun, err := extractWorkflowRun(ctx)
	if err != nil {
		return zero, err
	}
	nodeID, err := extractNodeID(ctx)
	if err != nil {
		return zero, err
	}

	config, ok := workflowRun.nodeConfigs[nodeID]
	if !ok {
		return zero, fmt.Errorf("failed to find input config for node %s", nodeID)
	}
	sourceNodeID, ok := config.Inputs[key]
	if !ok {
		return zero, fmt.Errorf("failed to find input %s for node %s", key, nodeID)
	}

	variableKey := VariableKey{
		NodeID: sourceNodeID,
		Key:    key,
	}
	bytes, ok := workflowRun.pool.values.Load(variableKey)
	if !ok {
		return zero, fmt.Errorf("failed to find value for workflow key %+v", variableKey)
	}
	raw, ok := bytes.(json.RawMessage)
	if !ok {
		return zero, errors.New("failed to convert variable bytes to json.RawMessage")
	}
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return zero, err
	}

	return value, nil
}

func Bind(ctx context.Context, input any) error {
	pointerValue := reflect.ValueOf(input)
	if pointerValue.Kind() != reflect.Pointer || pointerValue.Elem().Kind() != reflect.Struct {
		return errors.New("input must be a pointer to a struct")
	}

	workflowRun, err := extractWorkflowRun(ctx)
	if err != nil {
		return err
	}
	nodeID, err := extractNodeID(ctx)
	if err != nil {
		return err
	}

	nodeConfig, ok := workflowRun.nodeConfigs[nodeID]
	if !ok {
		return fmt.Errorf("failed to find input config for node %s", nodeID)
	}

	structValue := pointerValue.Elem()
	structType := structValue.Type()

	for i := 0; i < structType.NumField(); i++ {
		field := structType.Field(i)
		workflowTag := field.Tag.Get(tagWorkflow)
		if workflowTag == "" {
			continue
		}
		tagParts := strings.Split(workflowTag, ",")
		if len(tagParts) < 1 {
			return fmt.Errorf("invalid workflow tag %q", workflowTag)
		}
		variableName := tagParts[0]
		isOptional := len(tagParts) > 1 && tagParts[1] == tagOptional

		sourceNodeID, ok := nodeConfig.Inputs[variableName]
		if !ok {
			return fmt.Errorf("failed to find source node for variable %q", variableName)
		}

		variableKey := VariableKey{
			NodeID: sourceNodeID,
			Key:    variableName,
		}
		variable, ok := workflowRun.pool.values.Load(variableKey)
		if !ok {
			if isOptional {
				continue
			}
			return fmt.Errorf("failed to find value for variable key %+v", variableKey)
		}
		variableRaw, ok := variable.(json.RawMessage)
		if !ok {
			return errors.New("pool variable must be of type json.RawMessage")
		}

		fieldValue := structValue.Field(i)
		if !fieldValue.CanSet() {
			return fmt.Errorf("field %q cannot be set", field.Name)
		}

		if err := json.Unmarshal(variableRaw, fieldValue.Addr().Interface()); err != nil {
			return fmt.Errorf("failed to unmarshal raw variable %q to struct field: %w", variableName, err)
		}
	}

	return nil
}

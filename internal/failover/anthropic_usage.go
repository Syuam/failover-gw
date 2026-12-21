package failover

// All Messages counters are cumulative snapshots, not incremental deltas.
// Keep the signed wire values bounded before adding them in int64.
type anthropicUsage struct {
	Input   int32           `json:"input_tokens"`
	Output  int32           `json:"output_tokens"`
	Read    int32           `json:"cache_read_input_tokens"`
	Write   int32           `json:"cache_creation_input_tokens"`
	Five    int32           `json:"claude_cache_creation_5_m_tokens,omitempty"`
	Hour    int32           `json:"claude_cache_creation_1_h_tokens,omitempty"`
	Split   *anthropicCache `json:"cache_creation,omitempty"`
	Details *struct {
		Thinking int32 `json:"thinking_tokens"`
	} `json:"output_tokens_details,omitempty"`
}

type anthropicCache struct {
	Five int32 `json:"ephemeral_5m_input_tokens"`
	Hour int32 `json:"ephemeral_1h_input_tokens"`
}

func (u *anthropicUsage) merge(next anthropicUsage) {
	// Some compatibility providers include zero placeholders in message_delta.
	if next.Input > 0 {
		u.Input = next.Input
	}
	if next.Output > 0 {
		u.Output = next.Output
	}
	if next.Read > 0 {
		u.Read = next.Read
	}
	if next.Write > 0 {
		u.Write = next.Write
	}
	if next.Five > 0 {
		u.Five = next.Five
	}
	if next.Hour > 0 {
		u.Hour = next.Hour
	}
	if next.Split != nil {
		u.Split = next.Split
	}
	if next.Details != nil {
		u.Details = next.Details
	}
}

func (u anthropicUsage) openAI() map[string]any {
	if u.Split != nil {
		u.Five, u.Hour = u.Split.Five, u.Split.Hour
	}
	if min(u.Input, u.Output, u.Read, u.Write, u.Five, u.Hour) < 0 {
		return nil
	}
	write := max(int64(u.Write), int64(u.Five)+int64(u.Hour))
	input := int64(u.Input) + int64(u.Read) + write
	total := input + int64(u.Output)
	if total == 0 || total > 1<<31-1 {
		return nil
	}
	// PR defaults unsplit writes to 5m. Do not count the split twice.
	u.Write = int32(write)
	u.Five = u.Write - u.Hour
	u.Split = &anthropicCache{Five: u.Five, Hour: u.Hour}
	var thinking int32
	if u.Details != nil {
		thinking = min(max(u.Details.Thinking, 0), u.Output)
		u.Details.Thinking = thinking
	}
	// Chat counts cache in prompt_tokens. PR settles on the nested Messages
	// snapshot, whose input_tokens excludes both cache reads and cache writes.
	return map[string]any{
		"usage_semantic": "openai", "usage_source": "anthropic",
		"prompt_tokens": input, "input_tokens": input, "completion_tokens": u.Output, "output_tokens": u.Output, "total_tokens": total,
		"prompt_tokens_details":            map[string]any{"cached_tokens": u.Read, "cached_creation_tokens": write, "cache_write_tokens": write, "cache_creation_input_tokens": write},
		"completion_tokens_details":        map[string]any{"reasoning_tokens": thinking},
		"claude_cache_creation_5_m_tokens": u.Five, "claude_cache_creation_1_h_tokens": u.Hour,
		"billing_usage": map[string]any{"source": "claude_messages", "semantic": "anthropic", "claude_usage": u},
	}
}

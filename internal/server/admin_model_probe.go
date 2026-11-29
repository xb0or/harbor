package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"harbor/internal/provider"
)

// handleTestProviderModel POST /api/providers/{name}/models/test
// 管理台手动测试一个已声明的上游模型；只做一次真实请求，不写审计、不计入统计。
// NoPenalty=true 确保失败不会冷却/禁用生产凭证。
func (s *Server) handleTestProviderModel(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	p, ok := s.mgr.Get(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "provider not found"})
		return
	}
	var req struct {
		Model        string `json:"model"`
		System       string `json:"system"`
		Prompt       string `json:"prompt"`
		Stream       bool   `json:"stream"`
		Thinking     string `json:"thinking"`
		CredentialID string `json:"credential_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr(err.Error()))
		return
	}
	req.Model = strings.TrimSpace(req.Model)
	req.Prompt = strings.TrimSpace(req.Prompt)
	req.System = strings.TrimSpace(req.System)
	if req.Model == "" {
		s.writeError(w, s.newRequestID(), invalidRequestErr("model required"))
		return
	}
	if _, declared := p.ModelSpec(req.Model); !declared && !p.SupportsModel(req.Model) {
		s.writeError(w, s.newRequestID(), invalidRequestErr("model is not declared on this provider"))
		return
	}
	if len(req.Prompt) > 8000 || len(req.System) > 8000 {
		s.writeError(w, s.newRequestID(), invalidRequestErr("prompt too long"))
		return
	}
	if req.Prompt == "" {
		req.Prompt = "你好"
	}

	messages := make([]map[string]string, 0, 2)
	if req.System != "" {
		messages = append(messages, map[string]string{"role": "system", "content": req.System})
	}
	messages = append(messages, map[string]string{"role": "user", "content": req.Prompt})
	payload := map[string]any{
		"model":    req.Model,
		"messages": messages,
		"stream":   req.Stream,
	}
	if req.Stream {
		payload["stream_options"] = map[string]bool{"include_usage": true}
	}
	if effort := strings.TrimSpace(req.Thinking); effort != "" && effort != "auto" {
		payload["reasoning_effort"] = effort
	}
	body, err := json.Marshal(payload)
	if err != nil {
		s.writeError(w, s.newRequestID(), invalidRequestErr("build test request failed"))
		return
	}

	start := time.Now()
	resp, err := p.Execute(r.Context(), &provider.Request{
		Path:         "/v1/chat/completions",
		Body:         body,
		Stream:       req.Stream,
		CredentialID: req.CredentialID,
		NoPenalty:    true,
		Timeout:      90 * time.Second,
		TTFBTimeout:  30 * time.Second,
	})
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "provider": name, "model": req.Model,
			"latency_ms": time.Since(start).Milliseconds(), "error": err.Error(),
		})
		return
	}

	out := map[string]any{
		"ok": true, "provider": name, "model": req.Model,
		"status": resp.StatusCode, "latency_ms": time.Since(start).Milliseconds(),
		"upstream_content_type": resp.ContentType,
	}
	if req.Stream {
		content, reasoning, usage, err := readTestStream(r.Context(), resp.StreamBody, start)
		if resp.StreamBody != nil {
			_ = resp.StreamBody.Close()
		}
		if err != nil {
			out["ok"] = false
			out["error"] = err.Error()
			out["content"] = content
			out["reasoning"] = reasoning
			writeJSON(w, http.StatusOK, out)
			return
		}
		out["content"] = content
		out["reasoning"] = reasoning
		out["usage"] = usage
	} else {
		content, reasoning, usage, model, err := parseTestResponse(resp.Body)
		if err != nil {
			out["ok"] = false
			out["error"] = err.Error()
			out["raw"] = truncateString(string(resp.Body), 4000)
			writeJSON(w, http.StatusOK, out)
			return
		}
		out["content"] = content
		out["reasoning"] = reasoning
		out["usage"] = usage
		if model != "" {
			out["response_model"] = model
		}
	}
	writeJSON(w, http.StatusOK, out)
}

type testUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
	CachedTokens     int `json:"cached_tokens"`
}

type testDelta struct {
	Content          string `json:"content"`
	ReasoningContent string `json:"reasoning_content"`
	Reasoning        string `json:"reasoning"`
}

func parseTestResponse(body []byte) (content, reasoning string, usage testUsage, model string, err error) {
	var parsed struct {
		Model   string `json:"model"`
		Choices []struct {
			Message testDelta `json:"message"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens        int `json:"prompt_tokens"`
			CompletionTokens    int `json:"completion_tokens"`
			TotalTokens         int `json:"total_tokens"`
			PromptTokensDetails struct {
				CachedTokens int `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
		} `json:"usage"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", "", testUsage{}, "", fmt.Errorf("invalid upstream response")
	}
	if parsed.Error != nil && parsed.Error.Message != "" {
		return "", "", testUsage{}, "", fmt.Errorf("%s", parsed.Error.Message)
	}
	model = parsed.Model
	if len(parsed.Choices) > 0 {
		content = parsed.Choices[0].Message.Content
		reasoning = firstNonEmpty(parsed.Choices[0].Message.ReasoningContent, parsed.Choices[0].Message.Reasoning)
	}
	if parsed.Usage != nil {
		usage = testUsage{
			PromptTokens: parsed.Usage.PromptTokens, CompletionTokens: parsed.Usage.CompletionTokens,
			TotalTokens: parsed.Usage.TotalTokens, CachedTokens: parsed.Usage.PromptTokensDetails.CachedTokens,
		}
	}
	return content, reasoning, usage, model, nil
}

func readTestStream(ctx context.Context, body io.ReadCloser, start time.Time) (content, reasoning string, usage testUsage, err error) {
	if body == nil {
		return "", "", testUsage{}, fmt.Errorf("upstream returned empty stream")
	}
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 4096), 4<<20)
	var sbContent, sbReasoning bytes.Buffer
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			break
		}
		var chunk struct {
			Choices []struct {
				Delta testDelta `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens        int `json:"prompt_tokens"`
				CompletionTokens    int `json:"completion_tokens"`
				TotalTokens         int `json:"total_tokens"`
				PromptTokensDetails struct {
					CachedTokens int `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
			} `json:"usage"`
		}
		if json.Unmarshal([]byte(data), &chunk) != nil {
			continue
		}
		for _, choice := range chunk.Choices {
			sbContent.WriteString(choice.Delta.Content)
			if choice.Delta.ReasoningContent != "" {
				sbReasoning.WriteString(choice.Delta.ReasoningContent)
			} else {
				sbReasoning.WriteString(choice.Delta.Reasoning)
			}
		}
		if chunk.Usage != nil {
			usage = testUsage{
				PromptTokens: chunk.Usage.PromptTokens, CompletionTokens: chunk.Usage.CompletionTokens,
				TotalTokens: chunk.Usage.TotalTokens, CachedTokens: chunk.Usage.PromptTokensDetails.CachedTokens,
			}
		}
	}
	if err := sc.Err(); err != nil && ctx.Err() == nil {
		return sbContent.String(), sbReasoning.String(), usage, fmt.Errorf("read stream: %v", err)
	}
	if sbContent.Len() == 0 && sbReasoning.Len() == 0 {
		return "", "", usage, fmt.Errorf("no content returned in %.1fs", time.Since(start).Seconds())
	}
	return sbContent.String(), sbReasoning.String(), usage, nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func truncateString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "…"
}
